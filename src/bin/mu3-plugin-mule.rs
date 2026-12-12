//! mu3-plugin-mule: serves mu3's `host`, `link` and `workspace` seams (clean-slate
//! plugin protocol v1: JSON-RPC 2.0, one NDJSON request line on stdin, one
//! response line on stdout, then exit 0), over the `mule` binary installed
//! beside it. mu3 spawns a fresh process per call, so there is no state in
//! memory and no cancel plumbing: a timeout is mu3 killing our process group.
//!
//!   mu3 plugin add mule -- /abs/path/mu3-plugin-mule [--config PATH] [--mule PATH]
//!
//! `host_ref` is the name of a mule host profile (`[hosts.<name>]` in mule's
//! config). Every remote step is a `mule exec --no-detach --strict-codes`
//! child, so nothing here opens ssh itself or holds mule's one session channel
//! for longer than a bounded exec. Callers' argv and paths reach the remote
//! shell only as single-quoted literals ([`shell_quote`]); each remote script
//! is a fixed body below a block of `name='value'` assignments.
//!
//! Mutating methods (`workspace.prepare`, `workspace.remove`) are idempotent on
//! `effect_id` through a small atomic ledger (`<state>/mu3-effects/<id>.json`)
//! that `effect.reconcile` reads. When the outcome of a mutation is uncertain
//! (mule lost contact or was killed after dispatch) the plugin writes NO
//! response and exits non-zero: mu3 records a missing response as `unknown`
//! and offers `effect reconcile`, whereas a JSON-RPC error would be recorded
//! as `not_applied` while the remote may have changed.

use std::collections::HashMap;
use std::io::{BufRead, Read, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine;
use mule::config::{Config, Host};
use serde_json::{Map, Value, json};

const PROTOCOL: u64 = 1;
/// mu3 refuses a request line over 1 MiB; so does this.
const MAX_REQUEST: usize = 1024 * 1024;
/// mu3 refuses a response line over 4 MiB. `link.exec` clips each stream to
/// this many bytes AFTER JSON escaping, leaving room for the envelope.
const ENCODED_STREAM: usize = 1_500_000;
/// Read cap for a `mule` child's stream, before escaping.
const MAX_OUTPUT: usize = 4 * 1024 * 1024;
/// Read cap for a `link.fetch` pack (base64): mule's own default `max_log_bytes`
/// is 100 MiB, so a bigger reply cannot arrive un-truncated anyway.
const MAX_PACK_OUTPUT: usize = 160 * 1024 * 1024;
/// How many local commit tips `link.fetch` offers the remote as "already have".
const MAX_HAVES: usize = 256;

const WORKTREE_GONE: i64 = -32001;
const HUMAN_NEEDED: i64 = -32002;
const NOT_FOUND: i64 = -32003;
const HOST_UNREACHABLE: i64 = -32004;
const SERVER_ERROR: i64 = -32000;
const PARSE_ERROR: i64 = -32700;
const INVALID_REQUEST: i64 = -32600;
const METHOD_NOT_FOUND: i64 = -32601;
const INVALID_PARAMS: i64 = -32602;

// Exit codes the remote scripts use for their own conditions. Chosen outside
// mule's own (0-8, 124, 129, 130, 137, 143) so they cannot be mistaken for it.
const X_GONE: i32 = 41;
const X_NO_REPO: i32 = 42;
const X_NO_REV: i32 = 43;
const X_MISMATCH: i32 = 45;
const X_CONFLICT: i32 = 46;
const X_BAD_BRANCH: i32 = 47;
const X_REFUSED: i32 = 48;
const X_REMOVE_FAILED: i32 = 49;
const X_POST_CHECK: i32 = 50;

// ---------------------------------------------------------------------------
// Errors and replies
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct RpcError {
    code: i64,
    message: String,
    data: Value,
}

impl RpcError {
    fn new(code: i64, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            data: Value::Null,
        }
    }
    fn data(mut self, data: Value) -> Self {
        self.data = data;
        self
    }
    fn kind(self, kind: &str) -> Self {
        let mut d = match self.data.clone() {
            Value::Object(m) => m,
            _ => Map::new(),
        };
        d.insert("kind".into(), json!(kind));
        self.data(Value::Object(d))
    }
    fn invalid(message: impl Into<String>) -> Self {
        Self::new(INVALID_PARAMS, message)
    }
}

/// How a remote step failed. `Definite`: nothing the step does can have
/// happened. `Uncertain`: mule may have dispatched before it failed; carries
/// the error a read-only call reports.
#[derive(Debug)]
enum Remote {
    Definite(RpcError),
    Uncertain(RpcError),
}

impl Remote {
    fn into_error(self) -> RpcError {
        match self {
            Remote::Definite(e) | Remote::Uncertain(e) => e,
        }
    }
}

#[derive(Debug)]
enum Reply {
    Ok(Value),
    Err(RpcError),
    /// Outcome of a mutation is unknown: print this to stderr, send nothing.
    Crash(String),
}

impl From<RpcError> for Reply {
    fn from(e: RpcError) -> Self {
        Reply::Err(e)
    }
}

type Res<T> = Result<T, RpcError>;

// ---------------------------------------------------------------------------
// Small helpers
// ---------------------------------------------------------------------------

/// `'...'` with embedded quotes closed, escaped and reopened. The only way a
/// caller-supplied string reaches a remote shell. NUL cannot be represented.
fn shell_quote(value: &str) -> Res<String> {
    if value.contains('\0') {
        return Err(RpcError::invalid("string contains a NUL byte"));
    }
    Ok(format!("'{}'", value.replace('\'', "'\\''")))
}

/// `name='value'` lines. Names are the fixed ones below, never caller data.
fn assignments(vars: &[(&str, &str)]) -> Res<String> {
    let mut out = String::new();
    for (name, value) in vars {
        debug_assert!(name.bytes().all(|b| b.is_ascii_lowercase() || b == b'_'));
        out.push_str(&format!("{name}={}\n", shell_quote(value)?));
    }
    Ok(out)
}

fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

/// `YYYY-MM-DDTHH:MM:SS.sssZ`, the timestamp shape mu3 stores.
fn iso_utc(secs: u64, millis: u32) -> String {
    let (y, m, d) = civil_from_days((secs / 86_400) as i64);
    let rem = secs % 86_400;
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{millis:03}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

fn now_iso() -> String {
    let d = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    iso_utc(d.as_secs(), d.subsec_millis())
}

fn valid_effect_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        && !id.starts_with('.')
        && !id.ends_with('.')
        && !id.contains("..")
        && !id.ends_with(".lock")
}

fn valid_sha(s: &str) -> bool {
    matches!(s.len(), 40 | 64) && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Conservative branch grammar: a subset of what git accepts, with nothing a
/// shell or an option parser could mistake for syntax. Git has the last word
/// (`check-ref-format` on the remote).
fn valid_branch(b: &str) -> bool {
    !b.is_empty()
        && b.len() <= 200
        && b.bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'-' | b'/'))
        && !b.starts_with(['-', '/', '.'])
        && !b.ends_with(['/', '.'])
        && !b.contains("..")
        && !b.contains("//")
        && !b.contains("/.")
        && !b.ends_with(".lock")
}

fn req_str<'a>(p: &'a Value, key: &str) -> Res<&'a str> {
    match p.get(key) {
        Some(Value::String(s)) if !s.is_empty() => Ok(s),
        Some(Value::String(_)) => Err(RpcError::invalid(format!("'{key}' must not be empty"))),
        Some(_) => Err(RpcError::invalid(format!("'{key}' must be a string"))),
        None => Err(RpcError::invalid(format!("missing '{key}'"))),
    }
}

fn opt_str<'a>(p: &'a Value, key: &str) -> Res<Option<&'a str>> {
    match p.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) if !s.is_empty() => Ok(Some(s)),
        Some(_) => Err(RpcError::invalid(format!(
            "'{key}' must be a non-empty string"
        ))),
    }
}

fn first_line(s: &str) -> String {
    s.lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or("")
        .chars()
        .take(300)
        .collect()
}

/// Keep a prefix of `s` whose JSON encoding is at most `max` bytes (quotes
/// excluded), cut on a char boundary. Returns whether anything was dropped.
fn clip_encoded(s: String, max: usize) -> (String, bool) {
    let mut used = 0;
    for (i, c) in s.char_indices() {
        let w = match c {
            '"' | '\\' | '\n' | '\r' | '\t' | '\u{8}' | '\u{c}' => 2,
            c if (c as u32) < 0x20 => 6,
            c => c.len_utf8(),
        };
        if used + w > max {
            return (s[..i].to_string(), true);
        }
        used += w;
    }
    (s, false)
}

/// `key=value` lines of a remote script's reply.
fn parse_kv(text: &str) -> HashMap<String, String> {
    text.lines()
        .filter_map(|l| l.split_once('='))
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

// ---------------------------------------------------------------------------
// Effect ledger
// ---------------------------------------------------------------------------

/// One JSON file per effect, replaced atomically (tmp + fsync + rename), so a
/// reader sees the old record or the new one and a crash leaves one of them.
struct Ledger {
    dir: PathBuf,
}

#[derive(Debug, Clone, PartialEq)]
struct Record {
    method: String,
    state: String,
    host: String,
    params: Value,
    result: Value,
}

impl Ledger {
    /// `$MULE_STATE_DIR/mu3-effects`, else `$XDG_STATE_HOME/mule/mu3-effects`,
    /// else `~/.local/state/mule/mu3-effects`.
    fn default_dir() -> Res<PathBuf> {
        let env = |k: &str| {
            std::env::var_os(k)
                .filter(|v| !v.is_empty())
                .map(PathBuf::from)
        };
        let base = if let Some(d) = env("MULE_STATE_DIR") {
            d
        } else if let Some(d) = env("XDG_STATE_HOME") {
            d.join("mule")
        } else if let Some(h) = env("HOME") {
            h.join(".local/state/mule")
        } else {
            return Err(RpcError::new(
                SERVER_ERROR,
                "no state directory: set MULE_STATE_DIR, XDG_STATE_HOME or HOME",
            ));
        };
        Ok(base.join("mu3-effects"))
    }

    fn path(&self, id: &str) -> PathBuf {
        self.dir.join(format!("{id}.json"))
    }

    fn read(&self, id: &str) -> Res<Option<Record>> {
        let text = match std::fs::read_to_string(self.path(id)) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => {
                return Err(RpcError::new(SERVER_ERROR, format!("effect ledger: {e}")));
            }
        };
        let corrupt = || {
            RpcError::new(
                SERVER_ERROR,
                format!("effect ledger record {id} is corrupt"),
            )
        };
        let v: Value = serde_json::from_str(&text).map_err(|_| corrupt())?;
        let s = |k: &str| v.get(k).and_then(Value::as_str).map(str::to_string);
        Ok(Some(Record {
            method: s("method").ok_or_else(corrupt)?,
            state: s("state").ok_or_else(corrupt)?,
            host: s("host").unwrap_or_default(),
            params: v.get("params").cloned().unwrap_or(Value::Null),
            result: v.get("result").cloned().unwrap_or(Value::Null),
        }))
    }

    fn write(&self, id: &str, rec: &Record) -> Res<()> {
        let io = |e: std::io::Error| RpcError::new(SERVER_ERROR, format!("effect ledger: {e}"));
        if !self.dir.is_dir() {
            std::fs::create_dir_all(&self.dir).map_err(io)?;
            std::fs::set_permissions(&self.dir, std::fs::Permissions::from_mode(0o700))
                .map_err(io)?;
        }
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let tmp = self.dir.join(format!(
            ".{id}.{}.{}.tmp",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::SeqCst)
        ));
        let body = json!({
            "effect_id": id,
            "method": rec.method,
            "state": rec.state,
            "host": rec.host,
            "params": rec.params,
            "result": rec.result,
            "updated_at": now_iso(),
        });
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&tmp)
            .map_err(io)?;
        let done = f
            .write_all(body.to_string().as_bytes())
            .and_then(|()| f.sync_all())
            .and_then(|()| std::fs::rename(&tmp, self.path(id)));
        if let Err(e) = done {
            let _ = std::fs::remove_file(&tmp);
            return Err(io(e));
        }
        if let Ok(d) = std::fs::File::open(&self.dir) {
            let _ = d.sync_all(); // best effort: makes the rename durable
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Running mule
// ---------------------------------------------------------------------------

struct Ctx {
    /// `--mule PATH`; else the sibling of this binary; else PATH.
    mule: Option<PathBuf>,
    /// `--config PATH`; else mule's default config location.
    config: Option<PathBuf>,
    ledger: Option<PathBuf>,
}

struct Ran {
    code: Option<i32>,
    stdout: Vec<u8>,
    stderr: String,
    partial: bool,
    timed_out: bool,
}

fn drain(mut r: impl Read + Send + 'static, cap: usize) -> thread::JoinHandle<(Vec<u8>, bool)> {
    thread::spawn(move || {
        let (mut kept, mut cut) = (Vec::new(), false);
        let mut buf = [0u8; 16384];
        while let Ok(n) = r.read(&mut buf) {
            if n == 0 {
                break;
            }
            let room = cap - kept.len();
            cut |= n > room;
            kept.extend_from_slice(&buf[..n.min(room)]);
        }
        (kept, cut)
    })
}

fn signal(pid: i32, sig: i32) {
    // SAFETY: plain kill(2); a stale pid at worst fails with ESRCH.
    unsafe { libc::kill(pid, sig) };
}

impl Ctx {
    fn mule_path(&self) -> std::io::Result<PathBuf> {
        if let Some(p) = &self.mule {
            return Ok(p.clone());
        }
        let beside = std::env::current_exe()
            .ok()
            .and_then(|p| p.parent().map(|d| d.join("mule")))
            .filter(|p| p.is_file());
        match beside {
            Some(p) => Ok(p),
            None => mule::helper::MULE.path().map(Path::to_path_buf),
        }
    }

    fn config_path(&self) -> Res<PathBuf> {
        match &self.config {
            Some(p) => Ok(p.clone()),
            None => mule::config::default_path()
                .map_err(|e| RpcError::new(SERVER_ERROR, format!("{e:#}"))),
        }
    }

    fn ledger(&self) -> Res<Ledger> {
        Ok(Ledger {
            dir: match &self.ledger {
                Some(d) => d.clone(),
                None => Ledger::default_dir()?,
            },
        })
    }

    /// The configured mule host named `host_ref` (or the only one, for a method
    /// where it is optional and omitted).
    fn host(&self, host_ref: Option<&str>) -> Res<Host> {
        let path = self.config_path()?;
        let cfg = Config::load(&path).map_err(|e| {
            let missing = e
                .chain()
                .filter_map(|c| c.downcast_ref::<std::io::Error>())
                .any(|io| io.kind() == std::io::ErrorKind::NotFound);
            let message = format!("{e:#}");
            if missing {
                RpcError::new(NOT_FOUND, format!("mule config not found: {message}"))
                    .kind("config_missing")
            } else {
                RpcError::new(SERVER_ERROR, message).kind("config_invalid")
            }
        })?;
        cfg.host(host_ref).cloned().map_err(|e| {
            RpcError::new(NOT_FOUND, format!("{e:#}"))
                .data(json!({ "kind": "unknown_host", "host_ref": host_ref }))
        })
    }

    /// Run `mule <args>` to completion or to `wall`, then TERM, then KILL.
    fn run_mule(&self, args: &[String], wall: Duration, cap: usize) -> Result<Ran, Remote> {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let definite = |m: String| Remote::Definite(RpcError::new(SERVER_ERROR, m).kind("spawn"));
        let mule = self
            .mule_path()
            .map_err(|e| definite(format!("cannot find mule: {e}")))?;
        let config = self.config_path().map_err(Remote::Definite)?;
        // mule's own word that exec's output was cut (exit 7 and the stderr
        // note are ambiguous with the command's); see mule::exec.
        let partial_file = std::env::temp_dir().join(format!(
            "mu3-plugin-mule-{}-{}.partial",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = std::fs::remove_file(&partial_file);
        let mut child = Command::new(&mule)
            .arg("--quiet")
            .arg("--config")
            .arg(&config)
            .args(args)
            .env("MULE_PARTIAL_FILE", &partial_file)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| definite(format!("cannot run {}: {e}", mule.display())))?;
        let pid = child.id() as i32;
        let so = drain(child.stdout.take().expect("piped"), cap);
        let se = drain(child.stderr.take().expect("piped"), MAX_OUTPUT);
        let start = Instant::now();
        let mut stopping: Option<Instant> = None;
        let mut timed_out = false;
        let status = loop {
            match child.try_wait() {
                Ok(Some(s)) => break s,
                Ok(None) => {}
                Err(e) => {
                    return Err(Remote::Uncertain(RpcError::new(
                        SERVER_ERROR,
                        e.to_string(),
                    )));
                }
            }
            match stopping {
                None if start.elapsed() >= wall => {
                    timed_out = true;
                    stopping = Some(Instant::now());
                    signal(pid, libc::SIGTERM); // mule's --no-detach path runs its `rm`
                }
                Some(t) if t.elapsed() >= Duration::from_secs(3) => signal(pid, libc::SIGKILL),
                _ => {}
            }
            thread::sleep(Duration::from_millis(10));
        };
        let (out, cut_o) = so.join().unwrap_or_default();
        let (err, cut_e) = se.join().unwrap_or_default();
        let partial = cut_o || cut_e || partial_file.exists();
        let _ = std::fs::remove_file(&partial_file);
        Ok(Ran {
            code: status.code().filter(|_| status.signal().is_none()),
            stdout: out,
            stderr: String::from_utf8_lossy(&err).into_owned(),
            partial,
            timed_out,
        })
    }

    /// `mule exec` of one shell string, with mule's own failures mapped to the
    /// protocol's error codes. A returned `Ran` is the COMMAND's outcome.
    fn exec(
        &self,
        host: &Host,
        cwd: Option<&str>,
        script: &str,
        remote_secs: u64,
        cap: usize,
    ) -> Result<Ran, Remote> {
        let mut args: Vec<String> = ["exec", "--host", &host.name].map(String::from).into();
        if let Some(cwd) = cwd {
            args.extend(["--cwd".into(), cwd.into()]);
        }
        args.extend([
            "--max-secs".into(),
            remote_secs.to_string(),
            "--no-detach".into(),
            "--strict-codes".into(),
            "--".into(),
            script.into(),
        ]);
        let wall = Duration::from_secs(remote_secs + 5);
        let ran = self.run_mule(&args, wall, cap)?;
        classify_exec(&host.name, ran)
    }
}

/// mule's fatal-error texts, from the `mule: ...` line its `main` prints. Only
/// such lines count: the rest of stderr is the command's, which can say
/// anything.
fn classify_mule_stderr(stderr: &str) -> Option<(i64, &'static str)> {
    const AUTH: &[&str] = &[
        "keyboard-interactive",
        "ssh agent",
        "ssh-add",
        "control master",
        "one slot is held",
        "hardware key",
        "permission denied",
        "forward table",
    ];
    const NET: &[&str] = &[
        "lost contact",
        "could not resolve hostname",
        "connection refused",
        "connection timed out",
        "operation timed out",
        "network is unreachable",
        "no route to host",
        "connection closed",
        "connection reset",
        "broken pipe",
    ];
    let lines: Vec<String> = stderr
        .lines()
        .filter(|l| l.starts_with("mule: "))
        .map(str::to_ascii_lowercase)
        .collect();
    let any = |pats: &[&str]| lines.iter().any(|l| pats.iter().any(|p| l.contains(p)));
    if any(AUTH) {
        Some((HUMAN_NEEDED, "ssh_auth"))
    } else if any(NET) {
        Some((HOST_UNREACHABLE, "unreachable"))
    } else {
        None
    }
}

fn classify_exec(host: &str, ran: Ran) -> Result<Ran, Remote> {
    if ran.timed_out {
        return Err(Remote::Uncertain(
            RpcError::new(HOST_UNREACHABLE, format!("mule exec for {host} timed out"))
                .kind("timeout"),
        ));
    }
    match ran.code {
        // `--strict-codes`: 3 is only ever mule's hand-back (a command's own 3
        // arrives as 8). Nothing was dispatched.
        Some(3) => {
            let remedy = ran
                .stderr
                .lines()
                .find_map(|l| l.trim().strip_prefix("run: ").map(str::to_string))
                .unwrap_or_else(|| format!("open mule's ssh control master for {host}"));
            Err(Remote::Definite(
                RpcError::new(HUMAN_NEEDED, format!("no ssh control master for {host}"))
                    .data(json!({ "kind": "no_master", "remedy": remedy })),
            ))
        }
        None => Err(Remote::Uncertain(
            RpcError::new(
                HOST_UNREACHABLE,
                format!("mule exec for {host} was killed by a signal"),
            )
            .kind("killed"),
        )),
        Some(1 | 5 | 6) => match classify_mule_stderr(&ran.stderr) {
            Some((code, kind)) => Err(Remote::Uncertain(
                RpcError::new(code, first_line(&ran.stderr)).kind(kind),
            )),
            None => Ok(ran),
        },
        Some(_) => Ok(ran),
    }
}

fn exit_error(what: &str, ran: &Ran) -> Remote {
    let why = first_line(&ran.stderr);
    Remote::Definite(
        RpcError::new(SERVER_ERROR, format!("{what} failed (exit {:?}): {why}", ran.code))
            .data(json!({ "kind": "remote_failed", "exit_code": ran.code, "stderr": clip_encoded(ran.stderr.clone(), 4096).0 })),
    )
}

// ---------------------------------------------------------------------------
// Remote script bodies (fixed text; inputs arrive as `name='value'` lines)
// ---------------------------------------------------------------------------

/// Shared by every script: a clean git environment and path helpers.
const PRELUDE: &str = r#"
export GIT_TERMINAL_PROMPT=0 GIT_OPTIONAL_LOCKS=0
unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_OBJECT_DIRECTORY GIT_COMMON_DIR GIT_NAMESPACE
g() { command git -c core.fsmonitor=false -c core.hooksPath=/dev/null "$@"; }
abs() { (cd -- "$1" 2>/dev/null && pwd -P); }
gcd() { d=$(g -C "$1" rev-parse --git-common-dir 2>/dev/null) || return 1; case $d in /*) ;; *) d=$1/$d ;; esac; abs "$d"; }
home() { case "$1" in "~") printf '%s' "$HOME" ;; "~/"*) printf '%s' "$HOME/${1#"~/"}" ;; *) printf '%s' "$1" ;; esac; }
"#;

const STATUS_BODY: &str = r#"
path=$(home "$path")
[ -d "$path" ] || exit 41
here=$(abs "$path") || exit 41
top=$(g -C "$path" rev-parse --show-toplevel 2>/dev/null) || exit 41
top=$(abs "$top") || exit 41
[ "$top" = "$here" ] || exit 41
head=$(g -C "$path" rev-parse --verify HEAD 2>/dev/null) || { echo "mule: cannot read HEAD of $here" >&2; exit 1; }
branch=$(g -C "$path" symbolic-ref -q --short HEAD 2>/dev/null) || branch=
tracked=$(g -C "$path" status --porcelain=v1 --untracked-files=no) || { echo "mule: git status failed in $here" >&2; exit 1; }
untracked=$(g -C "$path" ls-files --others --exclude-standard) || { echo "mule: git ls-files failed in $here" >&2; exit 1; }
if [ -n "$tracked" ]; then dirty=1; else dirty=0; fi
if [ -z "$untracked" ]; then n=0; else n=$(printf '%s\n' "$untracked" | wc -l | tr -d ' '); fi
printf 'head=%s\nbranch=%s\ndirty=%s\nuntracked=%s\nobserved_at=%s\n' "$head" "$branch" "$dirty" "$n" "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
"#;

const PREPARE_BODY: &str = r#"
repo=$(home "$repo")
repo=$(abs "$repo") || exit 42
g -C "$repo" rev-parse --git-dir >/dev/null 2>&1 || exit 42
parent=$(dirname -- "$repo"); name=$(basename -- "$repo")
wt="$parent/.mu3-worktrees/$name/$effect"
if [ -e "$wt" ]; then
  here=$(abs "$wt") || exit 46
  top=$(g -C "$wt" rev-parse --show-toplevel 2>/dev/null) || exit 46
  top=$(abs "$top") || exit 46
  [ "$top" = "$here" ] || exit 46
  [ "$(gcd "$wt")" = "$(gcd "$repo")" ] || exit 46
  cur=$(g -C "$wt" symbolic-ref -q --short HEAD 2>/dev/null) || cur=
  [ "$cur" = "$branch" ] || exit 46
  head=$(g -C "$wt" rev-parse --verify HEAD 2>/dev/null) || exit 1
  printf 'exists=1\npath=%s\nbranch=%s\nhead=%s\n' "$here" "$branch" "$head"
  exit 0
fi
if [ "$mode" = check ]; then printf 'exists=0\n'; exit 0; fi
g -C "$repo" cat-file -e "$base^{commit}" 2>/dev/null || exit 43
g check-ref-format --branch "$branch" >/dev/null 2>&1 || exit 47
if g -C "$repo" show-ref --verify --quiet "refs/heads/$branch"; then exit 46; fi
mkdir -p -- "$parent/.mu3-worktrees/$name" || exit 1
g -C "$repo" worktree add -q -b "$branch" "$wt" "$base" >&2 || exit 1
here=$(abs "$wt") || exit 50
head=$(g -C "$wt" rev-parse --verify HEAD 2>/dev/null) || exit 50
[ "$head" = "$base" ] || exit 50
printf 'exists=1\npath=%s\nbranch=%s\nhead=%s\n' "$here" "$branch" "$head"
"#;

const REMOVE_BODY: &str = r#"
path=$(home "$path")
if [ ! -e "$path" ]; then printf 'exists=0\n'; exit 0; fi
here=$(abs "$path") || exit 48
case "$here" in */.mu3-worktrees/*/*) ;; *) echo "mule: refusing to remove $here: not created by mu3" >&2; exit 48 ;; esac
top=$(g -C "$path" rev-parse --show-toplevel 2>/dev/null) || { echo "mule: $here is not a git worktree" >&2; exit 48; }
top=$(abs "$top") || exit 48
[ "$top" = "$here" ] || { echo "mule: $here is not a worktree root" >&2; exit 48; }
common=$(gcd "$path") || exit 48
gd=$(g -C "$path" rev-parse --git-dir 2>/dev/null) || exit 48
case $gd in /*) ;; *) gd=$path/$gd ;; esac
gd=$(abs "$gd") || exit 48
[ "$gd" != "$common" ] || { echo "mule: $here is a main worktree" >&2; exit 48; }
[ "$(basename -- "$common")" = .git ] || { echo "mule: unsupported repository layout for $here" >&2; exit 48; }
if [ "$mode" = check ]; then printf 'exists=1\n'; exit 0; fi
if [ "$force" = 1 ]; then ff=--force; else ff=; fi
cd -- "$(dirname -- "$common")" || exit 1
g worktree remove $ff -- "$here" >&2 || exit 49
printf 'exists=0\n'
"#;

const FETCH_BODY: &str = r#"
repo=$(home "$repo")
repo=$(abs "$repo") || exit 42
g -C "$repo" rev-parse --git-dir >/dev/null 2>&1 || exit 42
sha=$(g -C "$repo" rev-parse --verify --quiet "$rev^{commit}" 2>/dev/null) || exit 43
if [ "$sha" != "$expected" ]; then printf 'resolved=%s\n' "$sha"; exit 45; fi
if [ "$have_local" = 1 ]; then printf 'sha=%s\npack=none\n' "$sha"; exit 0; fi
tmp=$(mktemp) || exit 1
trap 'rm -f "$tmp"' EXIT
{
  printf '%s\n' "$sha"
  for t in $haves; do
    if g -C "$repo" cat-file -e "$t^{commit}" 2>/dev/null; then printf '^%s\n' "$t"; fi
  done
} | g -C "$repo" pack-objects --revs --stdout -q > "$tmp" || exit 1
printf 'sha=%s\npack=base64\nb64:\n' "$sha"
base64 < "$tmp" | tr -d '\n'
"#;

fn script(vars: &[(&str, &str)], body: &str) -> Res<String> {
    Ok(format!("{}{PRELUDE}{body}", assignments(vars)?))
}

// ---------------------------------------------------------------------------
// Methods: core
// ---------------------------------------------------------------------------

fn hello() -> Value {
    let seam = json!({ "harnesses": ["*"], "idempotent_effects": true });
    json!({
        "protocol": PROTOCOL,
        "name": "mule",
        "version": env!("CARGO_PKG_VERSION"),
        "seams": { "host": seam, "link": seam, "workspace": seam },
    })
}

fn require_effect_id(p: &Value) -> Res<&str> {
    let id = req_str(p, "effect_id")?;
    if valid_effect_id(id) {
        Ok(id)
    } else {
        Err(RpcError::invalid(
            "'effect_id' must be 1-128 chars of [A-Za-z0-9._-], without '..' and not starting or ending with '.'",
        ))
    }
}

fn reconcile(ctx: &Ctx, p: &Value) -> Reply {
    let id = match require_effect_id(p) {
        Ok(id) => id,
        Err(e) => return e.into(),
    };
    let ledger = match ctx.ledger() {
        Ok(l) => l,
        Err(e) => return e.into(),
    };
    let rec = match ledger.read(id) {
        Ok(r) => r,
        Err(e) => return e.into(),
    };
    // Every mutation records `pending` BEFORE it touches the remote, so no
    // record means it never started.
    let Some(rec) = rec else {
        return Reply::Ok(
            json!({ "state": "not_applied", "result": { "reason": "no ledger record" } }),
        );
    };
    match rec.state.as_str() {
        "applied" => return Reply::Ok(json!({ "state": "applied", "result": rec.result })),
        "not_applied" => return Reply::Ok(json!({ "state": "not_applied", "result": rec.result })),
        _ => {}
    }
    // pending / unknown: look at the remote.
    let unknown = |why: &str| Reply::Ok(json!({ "state": "unknown", "result": { "reason": why } }));
    let host = match ctx.host(Some(rec.host.as_str()).filter(|h| !h.is_empty())) {
        Ok(h) => h,
        Err(e) => return unknown(&e.message),
    };
    let probed = match rec.method.as_str() {
        "workspace.prepare" => probe_prepare(ctx, &host, id, &rec.params),
        "workspace.remove" => probe_remove(ctx, &host, &rec.params),
        _ => return unknown("effect method has no remote probe"),
    };
    let (state, result) = match probed {
        Ok(v) => v,
        Err(e) => return unknown(&e.into_error().message),
    };
    let settled = Record {
        state: state.to_string(),
        result: result.clone(),
        ..rec
    };
    if let Err(e) = ledger.write(id, &settled) {
        eprintln!("mu3-plugin-mule: {}", e.message);
    }
    Reply::Ok(json!({ "state": state, "result": result }))
}

// ---------------------------------------------------------------------------
// Methods: host and link
// ---------------------------------------------------------------------------

/// `mule host info --host H --json`, as (row, elapsed).
fn host_info(ctx: &Ctx, host: &Host) -> Result<(Value, Duration), Remote> {
    let args: Vec<String> = ["host", "info", "--host", &host.name, "--json"]
        .map(String::from)
        .into();
    let t0 = Instant::now();
    let ran = ctx.run_mule(&args, Duration::from_secs(20), MAX_OUTPUT)?;
    let elapsed = t0.elapsed();
    if ran.timed_out {
        return Err(Remote::Uncertain(
            RpcError::new(
                HOST_UNREACHABLE,
                format!("host info for {} timed out", host.name),
            )
            .kind("timeout"),
        ));
    }
    if ran.code != Some(0) {
        let (code, kind) =
            classify_mule_stderr(&ran.stderr).unwrap_or((SERVER_ERROR, "probe_failed"));
        return Err(Remote::Definite(
            RpcError::new(code, first_line(&ran.stderr)).kind(kind),
        ));
    }
    let v: Value = serde_json::from_slice(&ran.stdout).unwrap_or(Value::Null);
    let row = v["items"][0].clone();
    if row.is_null() {
        return Err(Remote::Definite(
            RpcError::new(SERVER_ERROR, "mule host info returned no host row").kind("probe_failed"),
        ));
    }
    Ok((row, elapsed))
}

fn host_status(ctx: &Ctx, p: &Value) -> Reply {
    let host = match req_str(p, "host_ref").and_then(|h| ctx.host(Some(h))) {
        Ok(h) => h,
        Err(e) => return e.into(),
    };
    let meta = |row: &Value| {
        json!({
            "host": host.name,
            "target": host.target,
            "master": row["master"],
            "tmux": row["tmux"],
            "os": row["os"],
            "arch": row["arch"],
            "cores": row["cores"],
            "ram_gb": row["ram_gb"],
            "remedy": row["remedy"],
            "error": row["error"],
        })
    };
    match host_info(ctx, &host) {
        Ok((row, _)) => {
            let state = match (
                row["master"].as_bool(),
                row["tmux"].as_bool(),
                row.get("error"),
            ) {
                (Some(true), Some(true), None | Some(Value::Null)) => "ready",
                // Reachable but unusable for jobs, or down and waiting for a
                // person to open the master: known, not usable.
                (Some(_), _, _) => "degraded",
                _ => "unknown",
            };
            Reply::Ok(json!({ "state": state, "meta": meta(&row) }))
        }
        Err(Remote::Definite(e) | Remote::Uncertain(e)) if e.code != SERVER_ERROR => {
            // Could not even ask: a network or auth failure is the host's state.
            Reply::Ok(json!({
                "state": "degraded",
                "meta": { "host": host.name, "target": host.target, "error": e.message, "kind": e.data["kind"] },
            }))
        }
        Err(e) => Reply::Ok(json!({
            "state": "unknown",
            "meta": { "host": host.name, "target": host.target, "error": e.into_error().message },
        })),
    }
}

fn link_check(ctx: &Ctx, p: &Value) -> Reply {
    let host = match req_str(p, "host_ref").and_then(|h| ctx.host(Some(h))) {
        Ok(h) => h,
        Err(e) => return e.into(),
    };
    match host_info(ctx, &host) {
        Ok((row, elapsed)) => {
            let ms = elapsed.as_secs_f64() * 1000.0;
            match row["master"].as_bool() {
                Some(true) => Reply::Ok(json!({
                    "ok": true,
                    "latency_ms": ms,
                    "detail": format!("mule {}: master up, tmux {}", host.name,
                        match row["tmux"].as_bool() { Some(true) => "runs", Some(false) => "NOT runnable", None => "unchecked" }),
                })),
                _ => Reply::Ok(json!({
                    "ok": false,
                    "latency_ms": ms,
                    "detail": row["remedy"].as_str().filter(|r| !r.is_empty())
                        .unwrap_or("mule's ssh control master is down; a person must open it"),
                })),
            }
        }
        Err(e) => {
            let e = e.into_error();
            Reply::Ok(json!({ "ok": false, "latency_ms": null, "detail": e.message }))
        }
    }
}

fn parse_timeout_ms(p: &Value) -> Res<Option<u64>> {
    match p.get("timeout_ms") {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_u64()
            .filter(|ms| *ms > 0)
            .map(Some)
            .ok_or_else(|| RpcError::invalid("'timeout_ms' must be a positive integer")),
    }
}

fn link_exec(ctx: &Ctx, p: &Value) -> Reply {
    let go = || -> Res<Value> {
        let host = ctx.host(Some(req_str(p, "host_ref")?))?;
        let argv: Vec<&str> = p
            .get("argv")
            .and_then(Value::as_array)
            .ok_or_else(|| RpcError::invalid("'argv' must be a non-empty array of strings"))?
            .iter()
            .map(|v| {
                v.as_str()
                    .ok_or_else(|| RpcError::invalid("'argv' must hold only strings"))
            })
            .collect::<Res<_>>()?;
        if argv.is_empty() {
            return Err(RpcError::invalid("'argv' must not be empty"));
        }
        let cwd = opt_str(p, "cwd")?;
        // Always ONE shell word list, each element quoted: the remote shell
        // sees exactly these argv boundaries (even for a single element).
        let command = argv
            .iter()
            .map(|a| shell_quote(a))
            .collect::<Res<Vec<_>>>()?
            .join(" ");
        // mu3's own deadline is timeout_ms + 10s (>= 30s): stay inside it.
        let secs = parse_timeout_ms(p)?.map_or(20, |ms| ms.div_ceil(1000));
        let ran = ctx
            .exec(&host, cwd, &command, secs, MAX_OUTPUT)
            .map_err(Remote::into_error)?;
        let mut stderr = ran.stderr;
        let mut code = ran.code.unwrap_or(-1);
        // --strict-codes: the command's own 3 arrives as 8 with this first line.
        const NOTE: &str = "mule: command exited 3 (remapped to 8)\n";
        if code == 8
            && !ran.partial
            && let Some(rest) = stderr.strip_prefix(NOTE)
        {
            stderr = rest.to_string();
            code = 3;
        }
        let (stdout, cut_o) = clip_encoded(
            String::from_utf8_lossy(&ran.stdout).into_owned(),
            ENCODED_STREAM,
        );
        let (stderr, cut_e) = clip_encoded(stderr, ENCODED_STREAM);
        Ok(json!({
            "exit_code": code,
            "stdout": stdout,
            "stderr": stderr,
            "partial": ran.partial || cut_o || cut_e,
        }))
    };
    go().map_or_else(Reply::Err, Reply::Ok)
}

// ---------------------------------------------------------------------------
// Methods: link.fetch (read-only on the remote; writes one local ref)
// ---------------------------------------------------------------------------

/// A git child in `repo` with a clean environment: no `GIT_*` from the caller,
/// no hooks, no fsmonitor, no replace objects, no prompts.
fn lgit(
    repo: &str,
    args: &[&str],
    stdin: Option<Vec<u8>>,
) -> std::io::Result<(i32, Vec<u8>, String)> {
    let mut cmd = Command::new("git");
    for (k, _) in std::env::vars_os() {
        if k.to_string_lossy().starts_with("GIT_") {
            cmd.env_remove(k);
        }
    }
    cmd.env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .args([
            "--no-replace-objects",
            "-c",
            "core.fsmonitor=false",
            "-c",
            "core.hooksPath=/dev/null",
            "-C",
            repo,
        ])
        .args(args)
        .stdin(if stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = cmd.spawn()?;
    let writer = stdin.map(|bytes| {
        let mut w = child.stdin.take().expect("piped");
        thread::spawn(move || {
            let _ = w.write_all(&bytes);
        })
    });
    let out = child.wait_with_output()?;
    if let Some(w) = writer {
        let _ = w.join();
    }
    Ok((
        out.status.code().unwrap_or(-1),
        out.stdout,
        String::from_utf8_lossy(&out.stderr).into_owned(),
    ))
}

fn local_git_error(what: &str, e: impl std::fmt::Display) -> RpcError {
    RpcError::new(SERVER_ERROR, format!("{what}: {e}")).kind("local_git")
}

fn link_fetch(ctx: &Ctx, p: &Value) -> Reply {
    let go = || -> Res<Value> {
        let host = ctx.host(Some(req_str(p, "host_ref")?))?;
        let remote_repo = req_str(p, "remote_repo")?;
        let local_repo = req_str(p, "local_repo")?;
        let rev = req_str(p, "rev")?;
        let target_ref = req_str(p, "target_ref")?;
        let expected = req_str(p, "expected_sha")?;
        if !valid_sha(expected) {
            return Err(RpcError::invalid(
                "'expected_sha' must be a full lowercase hex object id",
            ));
        }
        // mu3 pins fetched work under refs/mu3/<run_id>; refuse to write
        // anywhere else (a branch, a tag, HEAD).
        let ref_ok = target_ref
            .strip_prefix("refs/mu3/")
            .is_some_and(|rest| !rest.is_empty() && valid_branch(rest) && !rest.ends_with(".lock"));
        if !ref_ok {
            return Err(RpcError::invalid("'target_ref' must be refs/mu3/<name>"));
        }
        if rev.starts_with('-') || rev.contains(['\0', '\n']) {
            return Err(RpcError::invalid("'rev' must be a revision, not an option"));
        }
        let lg = |args: &[&str], stdin| {
            lgit(local_repo, args, stdin).map_err(|e| local_git_error("cannot run git", e))
        };
        let (code, _, _) = lg(&["rev-parse", "--git-dir"], None)?;
        if code != 0 {
            return Err(RpcError::new(
                NOT_FOUND,
                format!("local repo {local_repo} is not a git repository"),
            )
            .kind("local_repo"));
        }
        let probe = format!("{expected}^{{commit}}");
        let have_local = lg(&["cat-file", "-e", &probe], None)?.0 == 0;
        let tips = {
            let (_, out, _) = lg(
                &[
                    "for-each-ref",
                    "--format=%(objectname) %(objecttype)",
                    "refs/heads",
                    "refs/remotes",
                    "refs/tags",
                    "refs/mu3",
                ],
                None,
            )?;
            let mut seen = std::collections::BTreeSet::new();
            String::from_utf8_lossy(&out)
                .lines()
                .filter_map(|l| l.strip_suffix(" commit"))
                .filter(|s| valid_sha(s))
                .filter(|s| seen.insert(s.to_string()))
                .take(MAX_HAVES)
                .collect::<Vec<_>>()
                .join(" ")
        };
        let src = script(
            &[
                ("repo", remote_repo),
                ("rev", rev),
                ("expected", expected),
                ("have_local", if have_local { "1" } else { "0" }),
                ("haves", &tips),
            ],
            FETCH_BODY,
        )?;
        let ran = ctx
            .exec(&host, None, &src, 240, MAX_PACK_OUTPUT)
            .map_err(Remote::into_error)?;
        let text_end = ran.stdout.windows(5).position(|w| w == b"b64:\n");
        let head_bytes = &ran.stdout[..text_end.unwrap_or(ran.stdout.len())];
        let kv = parse_kv(&String::from_utf8_lossy(head_bytes));
        match ran.code {
            Some(0) if !ran.partial => {}
            Some(0 | 7) if ran.partial => {
                return Err(RpcError::new(
                    SERVER_ERROR,
                    "the pack exceeded mule's max_log_bytes; fetch an older commit first or raise it",
                )
                .kind("too_large"));
            }
            Some(X_NO_REPO) => {
                return Err(RpcError::new(
                    NOT_FOUND,
                    format!("remote repo {remote_repo} not found on {}", host.name),
                )
                .kind("remote_repo"));
            }
            Some(X_NO_REV) => {
                return Err(RpcError::new(
                    NOT_FOUND,
                    format!("rev {rev} not found in {remote_repo} on {}", host.name),
                )
                .kind("rev"));
            }
            Some(X_MISMATCH) => {
                return Err(RpcError::new(
                    SERVER_ERROR,
                    format!(
                        "rev {rev} resolves to {} on {}, expected {expected}",
                        kv.get("resolved").map_or("?", String::as_str),
                        host.name
                    ),
                )
                .data(json!({ "kind": "sha_mismatch", "resolved": kv.get("resolved"), "expected": expected })));
            }
            _ => return Err(exit_error("remote fetch", &ran).into_error()),
        }
        if kv.get("sha").map(String::as_str) != Some(expected) {
            return Err(
                RpcError::new(SERVER_ERROR, "remote reply did not carry the expected sha")
                    .kind("bad_reply"),
            );
        }
        if let Some(start) =
            text_end.filter(|_| kv.get("pack").map(String::as_str) == Some("base64"))
        {
            let b64: Vec<u8> = ran.stdout[start + 5..]
                .iter()
                .copied()
                .filter(|b| !b.is_ascii_whitespace())
                .collect();
            let pack = base64::engine::general_purpose::STANDARD
                .decode(&b64)
                .map_err(|e| {
                    RpcError::new(SERVER_ERROR, format!("bad pack encoding: {e}")).kind("bad_pack")
                })?;
            let (code, _, err) = lg(&["index-pack", "--stdin"], Some(pack))?;
            if code != 0 {
                return Err(RpcError::new(
                    SERVER_ERROR,
                    format!("git index-pack failed: {}", first_line(&err)),
                )
                .kind("bad_pack"));
            }
        }
        // Connectivity: everything `expected` needs must now be present.
        let mut walk = vec!["rev-list", "--objects", "--quiet", expected];
        let local_tips: Vec<&str> = tips.split(' ').filter(|s| !s.is_empty()).collect();
        if !local_tips.is_empty() {
            walk.push("--not");
            walk.extend(local_tips.iter().copied());
        }
        let (code, _, err) = lg(&walk, None)?;
        if code != 0 {
            return Err(RpcError::new(
                SERVER_ERROR,
                format!("fetched history is incomplete: {}", first_line(&err)),
            )
            .kind("incomplete"));
        }
        let (code, _, err) = lg(&["update-ref", target_ref, expected], None)?;
        if code != 0 {
            return Err(local_git_error("git update-ref failed", first_line(&err)));
        }
        let verify = format!("{target_ref}^{{commit}}");
        let (code, out, _) = lg(&["rev-parse", "--verify", &verify], None)?;
        let got = String::from_utf8_lossy(&out).trim().to_string();
        if code != 0 || got != expected {
            return Err(RpcError::new(
                SERVER_ERROR,
                format!("{target_ref} is {got}, expected {expected}"),
            )
            .kind("sha_mismatch"));
        }
        Ok(json!({ "fetched_sha": got }))
    };
    go().map_or_else(Reply::Err, Reply::Ok)
}

// ---------------------------------------------------------------------------
// Methods: workspace
// ---------------------------------------------------------------------------

fn workspace_status(ctx: &Ctx, p: &Value) -> Reply {
    let go = || -> Res<Value> {
        let host = ctx.host(opt_str(p, "host_ref")?)?;
        let path = req_str(p, "path")?;
        let src = script(&[("path", path)], STATUS_BODY)?;
        let ran = ctx
            .exec(&host, None, &src, 20, MAX_OUTPUT)
            .map_err(Remote::into_error)?;
        match ran.code {
            Some(0) if !ran.partial => {}
            Some(X_GONE) => {
                return Err(RpcError::new(
                    WORKTREE_GONE,
                    format!("no worktree at {path} on {}", host.name),
                )
                .data(json!({ "path": path, "host_ref": host.name })));
            }
            _ => return Err(exit_error("workspace status", &ran).into_error()),
        }
        let kv = parse_kv(&String::from_utf8_lossy(&ran.stdout));
        let bad =
            || RpcError::new(SERVER_ERROR, "workspace status reply is malformed").kind("bad_reply");
        let head = kv.get("head").filter(|h| valid_sha(h)).ok_or_else(bad)?;
        let branch = kv.get("branch").filter(|b| !b.is_empty());
        // `dirty` is always an explicit boolean: an omitted value must never
        // read as clean.
        let dirty = match kv.get("dirty").map(String::as_str) {
            Some("1") => true,
            Some("0") => false,
            _ => return Err(bad()),
        };
        let untracked: u64 = kv
            .get("untracked")
            .and_then(|n| n.parse().ok())
            .ok_or_else(bad)?;
        Ok(json!({
            "head_sha": head,
            "branch": branch,
            "detached": branch.is_none(),
            "dirty": dirty,
            "untracked_count": untracked,
            "observed_at": kv.get("observed_at").cloned().unwrap_or_else(now_iso),
        }))
    };
    go().map_or_else(Reply::Err, Reply::Ok)
}

struct PrepareInputs {
    repo: String,
    base: String,
    branch: String,
}

fn prepare_inputs(params: &Value, effect_id: &str) -> Res<PrepareInputs> {
    let repo = req_str(params, "repo")?.to_string();
    let base = req_str(params, "base_sha")?.to_string();
    if !valid_sha(&base) {
        return Err(RpcError::invalid(
            "'base_sha' must be a full lowercase hex object id",
        ));
    }
    let branch =
        opt_str(params, "branch")?.map_or_else(|| format!("mu3/{effect_id}"), str::to_string);
    if !valid_branch(&branch) {
        return Err(RpcError::invalid(format!(
            "'branch' {branch:?} is not an acceptable branch name"
        )));
    }
    Ok(PrepareInputs { repo, base, branch })
}

fn prepare_script(i: &PrepareInputs, effect_id: &str, mode: &str) -> Res<String> {
    script(
        &[
            ("repo", &i.repo),
            ("base", &i.base),
            ("branch", &i.branch),
            ("effect", effect_id),
            ("mode", mode),
        ],
        PREPARE_BODY,
    )
}

/// Does the worktree this `workspace.prepare` would have made exist?
fn probe_prepare(
    ctx: &Ctx,
    host: &Host,
    effect_id: &str,
    params: &Value,
) -> Result<(&'static str, Value), Remote> {
    let inputs = prepare_inputs(params, effect_id).map_err(Remote::Definite)?;
    let src = prepare_script(&inputs, effect_id, "check").map_err(Remote::Definite)?;
    let ran = ctx.exec(host, None, &src, 20, MAX_OUTPUT)?;
    if ran.code != Some(0) {
        return Err(exit_error("prepare probe", &ran));
    }
    let kv = parse_kv(&String::from_utf8_lossy(&ran.stdout));
    Ok(match kv.get("exists").map(String::as_str) {
        Some("1") => ("applied", prepare_result(&kv, &inputs.base)),
        _ => ("not_applied", json!({})),
    })
}

fn prepare_result(kv: &HashMap<String, String>, base: &str) -> Value {
    json!({ "path": kv.get("path"), "branch": kv.get("branch"), "base_sha": base })
}

fn probe_remove(ctx: &Ctx, host: &Host, params: &Value) -> Result<(&'static str, Value), Remote> {
    let path = req_str(params, "path").map_err(Remote::Definite)?;
    let src = script(
        &[("path", path), ("mode", "check"), ("force", "0")],
        REMOVE_BODY,
    )
    .map_err(Remote::Definite)?;
    let ran = ctx.exec(host, None, &src, 20, MAX_OUTPUT)?;
    if ran.code != Some(0) {
        return Err(exit_error("remove probe", &ran));
    }
    let kv = parse_kv(&String::from_utf8_lossy(&ran.stdout));
    Ok(match kv.get("exists").map(String::as_str) {
        Some("0") => ("applied", json!({ "removed": true })),
        _ => ("not_applied", json!({})),
    })
}

/// The idempotency envelope of a mutating method: validate, consult the
/// ledger, record `pending`, run `step`, record the outcome.
fn mutate(
    ctx: &Ctx,
    method: &str,
    p: &Value,
    step: impl FnOnce(&Host, &str) -> Result<Value, Remote>,
) -> Reply {
    let go = || -> Result<Reply, RpcError> {
        let effect_id = require_effect_id(p)?;
        let host = ctx.host(opt_str(p, "host_ref")?)?;
        let mut params = p.as_object().cloned().unwrap_or_default();
        params.remove("effect_id");
        let params = Value::Object(params);
        let ledger = ctx.ledger()?;
        if let Some(prev) = ledger.read(effect_id)? {
            // A definite failure changed nothing, so a retry may differ (e.g.
            // add `force`); any other record may describe real remote state.
            if prev.method != method || (prev.params != params && prev.state != "not_applied") {
                return Err(RpcError::invalid(format!(
                    "effect_id {effect_id} was already used for a different {} request",
                    prev.method
                ))
                .kind("effect_id_reused"));
            }
            if prev.state == "applied" {
                return Ok(Reply::Ok(prev.result));
            }
        }
        let mut rec = Record {
            method: method.to_string(),
            state: "pending".into(),
            host: host.name.clone(),
            params,
            result: Value::Null,
        };
        ledger.write(effect_id, &rec)?; // write-ahead: before any remote change
        Ok(match step(&host, effect_id) {
            Ok(result) => {
                rec.state = "applied".into();
                rec.result = result.clone();
                if let Err(e) = ledger.write(effect_id, &rec) {
                    // It happened; `effect.reconcile` can still prove it.
                    eprintln!("mu3-plugin-mule: {}", e.message);
                }
                Reply::Ok(result)
            }
            Err(Remote::Definite(e)) => {
                rec.state = "not_applied".into();
                rec.result = json!({ "error": e.message });
                let _ = ledger.write(effect_id, &rec);
                Reply::Err(e)
            }
            Err(Remote::Uncertain(e)) => {
                rec.state = "unknown".into();
                rec.result = json!({ "error": e.message });
                let _ = ledger.write(effect_id, &rec);
                Reply::Crash(format!(
                    "{method} outcome unknown for effect {effect_id}: {} (code {}); run `mu3 effect reconcile`",
                    e.message, e.code
                ))
            }
        })
    };
    go().unwrap_or_else(Reply::Err)
}

fn workspace_prepare(ctx: &Ctx, p: &Value) -> Reply {
    // Validate before the ledger sees it: a malformed request is no effect.
    let id = match require_effect_id(p) {
        Ok(id) => id,
        Err(e) => return e.into(),
    };
    let inputs = match prepare_inputs(p, id) {
        Ok(i) => i,
        Err(e) => return e.into(),
    };
    mutate(ctx, "workspace.prepare", p, |host, effect_id| {
        let src = prepare_script(&inputs, effect_id, "create").map_err(Remote::Definite)?;
        let ran = ctx.exec(host, None, &src, 240, MAX_OUTPUT)?;
        let definite =
            |code, msg: String, kind| Remote::Definite(RpcError::new(code, msg).kind(kind));
        match ran.code {
            Some(0) if !ran.partial => {}
            Some(X_NO_REPO) => {
                return Err(definite(
                    NOT_FOUND,
                    format!("repo {} not found on {}", inputs.repo, host.name),
                    "repo",
                ));
            }
            Some(X_NO_REV) => {
                return Err(definite(
                    NOT_FOUND,
                    format!(
                        "commit {} not found in {} on {}",
                        inputs.base, inputs.repo, host.name
                    ),
                    "base_sha",
                ));
            }
            Some(X_CONFLICT) => {
                return Err(definite(
                    SERVER_ERROR,
                    format!(
                        "a branch or path for effect {effect_id} already exists and is not this worktree"
                    ),
                    "conflict",
                ));
            }
            Some(X_BAD_BRANCH) => {
                return Err(definite(
                    INVALID_PARAMS,
                    format!("git rejects branch name {:?}", inputs.branch),
                    "branch",
                ));
            }
            // The worktree may exist but failed its own post-check.
            Some(X_POST_CHECK) => {
                return Err(Remote::Uncertain(
                    RpcError::new(SERVER_ERROR, "worktree was created but failed verification")
                        .kind("post_check"),
                ));
            }
            _ => return Err(exit_error("workspace prepare", &ran)),
        }
        let kv = parse_kv(&String::from_utf8_lossy(&ran.stdout));
        let ok = kv.get("exists").map(String::as_str) == Some("1")
            && kv.get("path").is_some_and(|p| p.starts_with('/'))
            && kv.get("head").is_some_and(|h| *h == inputs.base)
            && kv.get("branch").map(String::as_str) == Some(inputs.branch.as_str());
        if !ok {
            return Err(Remote::Uncertain(
                RpcError::new(SERVER_ERROR, "workspace prepare reply is malformed")
                    .kind("bad_reply"),
            ));
        }
        Ok(prepare_result(&kv, &inputs.base))
    })
}

fn workspace_remove(ctx: &Ctx, p: &Value) -> Reply {
    let path = match req_str(p, "path") {
        Ok(p) => p,
        Err(e) => return e.into(),
    };
    let force = match p.get("force") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        Some(_) => return RpcError::invalid("'force' must be a boolean").into(),
    };
    mutate(ctx, "workspace.remove", p, |host, _| {
        let src = script(
            &[
                ("path", path),
                ("mode", "remove"),
                ("force", if force { "1" } else { "0" }),
            ],
            REMOVE_BODY,
        )
        .map_err(Remote::Definite)?;
        let ran = ctx.exec(host, None, &src, 60, MAX_OUTPUT)?;
        match ran.code {
            Some(0) if !ran.partial => {}
            Some(X_REFUSED) => {
                return Err(Remote::Definite(
                    RpcError::new(
                        INVALID_PARAMS,
                        format!("refusing to remove {path}: {}", first_line(&ran.stderr)),
                    )
                    .kind("refused"),
                ));
            }
            Some(X_REMOVE_FAILED) => {
                return Err(Remote::Definite(
                    RpcError::new(
                        SERVER_ERROR,
                        format!(
                            "git worktree remove failed (use force to discard changes): {}",
                            first_line(&ran.stderr)
                        ),
                    )
                    .kind("remove_failed"),
                ));
            }
            _ => return Err(exit_error("workspace remove", &ran)),
        }
        let kv = parse_kv(&String::from_utf8_lossy(&ran.stdout));
        if kv.get("exists").map(String::as_str) != Some("0") {
            return Err(Remote::Uncertain(
                RpcError::new(SERVER_ERROR, "workspace remove reply is malformed")
                    .kind("bad_reply"),
            ));
        }
        Ok(json!({ "removed": true }))
    })
}

// ---------------------------------------------------------------------------
// Dispatch and I/O
// ---------------------------------------------------------------------------

fn handle(ctx: &Ctx, method: &str, params: &Value) -> Reply {
    match method {
        "plugin.hello" => Reply::Ok(hello()),
        "effect.reconcile" => reconcile(ctx, params),
        "host.status" => host_status(ctx, params),
        "link.check" => link_check(ctx, params),
        "link.exec" => link_exec(ctx, params),
        "link.fetch" => link_fetch(ctx, params),
        "workspace.prepare" => workspace_prepare(ctx, params),
        "workspace.status" => workspace_status(ctx, params),
        "workspace.remove" => workspace_remove(ctx, params),
        m => RpcError::new(
            METHOD_NOT_FOUND,
            format!("mu3-plugin-mule has no method {m}"),
        )
        .into(),
    }
}

fn error_line(id: &Value, e: &RpcError) -> Value {
    let mut err = json!({ "code": e.code, "message": e.message });
    if !e.data.is_null() {
        err["data"] = e.data.clone();
    }
    json!({ "jsonrpc": "2.0", "id": id, "error": err })
}

/// One request line in, one response (or none: see [`Reply::Crash`]) out.
fn respond(ctx: &Ctx, line: &[u8]) -> Result<Value, String> {
    let null = Value::Null;
    let msg: Value = match serde_json::from_slice(line) {
        Ok(v) => v,
        Err(e) => {
            return Ok(error_line(
                &null,
                &RpcError::new(PARSE_ERROR, format!("parse error: {e}")),
            ));
        }
    };
    let id = msg.get("id").cloned().unwrap_or(Value::Null);
    let method = msg.get("method").and_then(Value::as_str);
    let valid = msg.is_object()
        && msg.get("jsonrpc").and_then(Value::as_str) == Some("2.0")
        && matches!(id, Value::Number(_) | Value::String(_));
    let Some(method) = method.filter(|_| valid) else {
        return Ok(error_line(
            &id,
            &RpcError::new(
                INVALID_REQUEST,
                "not a JSON-RPC 2.0 request with an id and a method",
            ),
        ));
    };
    let params = match msg.get("params") {
        None | Some(Value::Null) => json!({}),
        Some(p) if p.is_object() => p.clone(),
        Some(_) => {
            return Ok(error_line(
                &id,
                &RpcError::invalid("'params' must be an object"),
            ));
        }
    };
    match handle(ctx, method, &params) {
        Reply::Ok(result) => Ok(json!({ "jsonrpc": "2.0", "id": id, "result": result })),
        Reply::Err(e) => Ok(error_line(&id, &e)),
        Reply::Crash(why) => Err(why),
    }
}

fn main() {
    mule::helper::snapshot_path();
    let mut ctx = Ctx {
        mule: None,
        config: None,
        ledger: None,
    };
    let mut args = std::env::args_os().skip(1);
    while let Some(a) = args.next() {
        match (a.to_str(), args.next()) {
            (Some("--config"), Some(p)) => ctx.config = Some(PathBuf::from(p)),
            (Some("--mule"), Some(p)) => ctx.mule = Some(PathBuf::from(p)),
            _ => {
                eprintln!("usage: mu3-plugin-mule [--config PATH] [--mule PATH]");
                std::process::exit(2);
            }
        }
    }
    let mut line = Vec::new();
    let read = std::io::stdin()
        .lock()
        .take(MAX_REQUEST as u64 + 1)
        .read_until(b'\n', &mut line);
    let reply = match read {
        Ok(_) if line.len() > MAX_REQUEST => error_line(
            &Value::Null,
            &RpcError::new(INVALID_REQUEST, "request line exceeds 1 MiB"),
        ),
        Ok(_) => match respond(&ctx, &line) {
            Ok(v) => v,
            Err(why) => {
                eprintln!("mu3-plugin-mule: {why}");
                std::process::exit(70);
            }
        },
        Err(e) => error_line(
            &Value::Null,
            &RpcError::new(PARSE_ERROR, format!("cannot read request: {e}")),
        ),
    };
    let mut out = std::io::stdout().lock();
    let _ = writeln!(out, "{reply}");
    let _ = out.flush();
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ctx_with(dir: &Path) -> Ctx {
        Ctx {
            mule: None,
            config: Some(dir.join("none.toml")),
            ledger: Some(dir.join("fx")),
        }
    }

    fn tmp(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("mu3pm-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn shell_quote_survives_every_metacharacter() {
        assert_eq!(shell_quote("a b").unwrap(), "'a b'");
        assert_eq!(shell_quote("it's").unwrap(), r"'it'\''s'");
        assert_eq!(shell_quote("$(x);`y`\n").unwrap(), "'$(x);`y`\n'");
        assert!(shell_quote("a\0b").is_err());
    }

    #[test]
    fn iso_utc_is_the_mu3_timestamp_shape() {
        assert_eq!(iso_utc(0, 0), "1970-01-01T00:00:00.000Z");
        assert_eq!(iso_utc(1_700_000_000, 42), "2023-11-14T22:13:20.042Z");
        assert_eq!(iso_utc(951_782_400, 0), "2000-02-29T00:00:00.000Z");
    }

    #[test]
    fn ids_shas_and_branches_are_gated() {
        assert!(valid_effect_id("0b1c-2d.e_f"));
        for bad in [
            "",
            ".x",
            "x.",
            "a..b",
            "a/b",
            "a b",
            "x.lock",
            &"a".repeat(129),
        ] {
            assert!(!valid_effect_id(bad), "{bad:?}");
        }
        assert!(valid_sha(&"a".repeat(40)) && valid_sha(&"0".repeat(64)));
        assert!(!valid_sha(&"A".repeat(40)) && !valid_sha("abc"));
        assert!(
            valid_branch("mu3/abc-1")
                && !valid_branch("-x")
                && !valid_branch("a..b")
                && !valid_branch("a b")
        );
    }

    #[test]
    fn clip_encoded_counts_escapes() {
        assert_eq!(clip_encoded("abc".into(), 10), ("abc".into(), false));
        assert_eq!(clip_encoded("a\nb\nc".into(), 4), ("a\nb".into(), true));
        assert_eq!(clip_encoded("\0\0".into(), 6), ("\0".into(), true));
    }

    #[test]
    fn only_mule_lines_classify() {
        assert_eq!(
            classify_mule_stderr("mule: lost contact with h while waiting")
                .unwrap()
                .0,
            HOST_UNREACHABLE
        );
        assert_eq!(
            classify_mule_stderr("mule: keyboard-interactive authentication failed")
                .unwrap()
                .0,
            HUMAN_NEEDED
        );
        // A command's own stderr is not mule's word.
        assert!(classify_mule_stderr("curl: connection refused\n").is_none());
        assert!(classify_mule_stderr("mule: job x not found").is_none());
    }

    #[test]
    fn ledger_round_trips_and_replaces_atomically() {
        let d = tmp("ledger");
        let l = Ledger { dir: d.join("fx") };
        assert_eq!(l.read("e1").unwrap(), None);
        let mut r = Record {
            method: "workspace.remove".into(),
            state: "pending".into(),
            host: "box".into(),
            params: json!({"path": "/x"}),
            result: Value::Null,
        };
        l.write("e1", &r).unwrap();
        r.state = "applied".into();
        r.result = json!({"removed": true});
        l.write("e1", &r).unwrap();
        assert_eq!(l.read("e1").unwrap(), Some(r));
        let leftovers = std::fs::read_dir(d.join("fx")).unwrap().count();
        assert_eq!(leftovers, 1, "no tmp file may survive");
        std::fs::write(l.path("bad"), "{not json").unwrap();
        assert!(l.read("bad").is_err());
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn hello_declares_three_idempotent_seams() {
        let h = hello();
        assert_eq!(h["protocol"], 1);
        assert_eq!(h["name"], "mule");
        for seam in ["host", "link", "workspace"] {
            assert_eq!(h["seams"][seam]["harnesses"], json!(["*"]));
            assert_eq!(h["seams"][seam]["idempotent_effects"], true);
        }
        assert!(h["seams"].get("run").is_none());
    }

    #[test]
    fn framing_errors_carry_the_right_codes() {
        let d = tmp("frame");
        let ctx = ctx_with(&d);
        let code = |line: &str| respond(&ctx, line.as_bytes()).unwrap()["error"]["code"].clone();
        assert_eq!(code("{nope"), PARSE_ERROR);
        assert_eq!(
            code(r#"{"jsonrpc":"1.0","id":1,"method":"plugin.hello"}"#),
            INVALID_REQUEST
        );
        assert_eq!(code(r#"{"jsonrpc":"2.0","id":1}"#), INVALID_REQUEST);
        assert_eq!(
            code(r#"{"jsonrpc":"2.0","id":1,"method":"run.start"}"#),
            METHOD_NOT_FOUND
        );
        assert_eq!(
            code(r#"{"jsonrpc":"2.0","id":1,"method":"effect.reconcile","params":[]}"#),
            INVALID_PARAMS
        );
        let ok = respond(&ctx, br#"{"jsonrpc":"2.0","id":7,"method":"plugin.hello"}"#).unwrap();
        assert_eq!(ok["id"], 7);
        assert_eq!(ok["result"]["protocol"], 1);
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn exec_failures_map_to_protocol_codes() {
        let ran = |code: Option<i32>, stderr: &str, timed_out: bool| Ran {
            code,
            stdout: vec![],
            stderr: stderr.into(),
            partial: false,
            timed_out,
        };
        let code_of = |r: Ran| match classify_exec("h", r) {
            Ok(_) => 0,
            Err(e) => e.into_error().code,
        };
        assert_eq!(
            code_of(ran(
                Some(3),
                "mule: no control master\n  run: ssh -MNf x\n",
                false
            )),
            HUMAN_NEEDED
        );
        assert_eq!(
            code_of(ran(Some(1), "mule: lost contact with h", false)),
            HOST_UNREACHABLE
        );
        assert_eq!(
            code_of(ran(
                Some(1),
                "mule: Permission denied (keyboard-interactive)",
                false
            )),
            HUMAN_NEEDED
        );
        assert_eq!(code_of(ran(None, "", false)), HOST_UNREACHABLE);
        assert_eq!(code_of(ran(Some(0), "", true)), HOST_UNREACHABLE);
        // The command's own exit 1 with scary words is the command's.
        assert_eq!(
            code_of(ran(Some(1), "curl: (7) connection refused", false)),
            0
        );
        // A killed mule or a timeout is uncertain; a missing master is definite.
        assert!(matches!(
            classify_exec("h", ran(Some(3), "", false)),
            Err(Remote::Definite(_))
        ));
        assert!(matches!(
            classify_exec("h", ran(None, "", false)),
            Err(Remote::Uncertain(_))
        ));
    }
}
