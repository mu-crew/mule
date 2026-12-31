use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use base64::Engine;

use crate::config::{Config, Host};
use crate::probe::{Cause, State};
use crate::transport::{Output, Transport};
use crate::wrapper::{JOBS_ROOT, JobId, Token, state_dir};

/// How far back `ls` reaches for finished jobs, absent `--all`.
///
/// Long enough that a job you fired and forgot is still listed when you come
/// back to it, short enough that the default view does not become an archive.
/// Anything prune will eventually delete was therefore visible for its first
/// day.
const DEFAULT_LS_WINDOW_SECS: u64 = 24 * 60 * 60;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row {
    pub id: String,
    pub host: String,
    pub state: State,
    pub age_secs: u64,
    pub runtime_secs: Option<u64>,
    pub cmd: String,
    /// The caller key the job was dispatched with (`run --key`), if any.
    pub key: Option<String>,
    /// The job has a `key` file that could not be read: whether it holds a
    /// given key cannot be told.
    pub key_unreadable: bool,
    /// Why this job's state cannot be told (`state` is then not an answer).
    pub unknown: Option<String>,
}

/// Why a host could not be listed.
///
/// Kept as a typed discriminator so callers (and JSON consumers) never have to
/// parse prose or guess from an empty `remedy` whether a host had no control
/// master or was reached and failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnreachableKind {
    /// `-O check` saw no live control master (before or after the attempt).
    NoMaster,
    /// The master answered `-O check`, then listing failed (transport error,
    /// non-zero remote exit, or malformed reply).
    Failed,
}

impl UnreachableKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NoMaster => "no_master",
            Self::Failed => "failed",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unreachable {
    pub host: String,
    pub kind: UnreachableKind,
    pub why: String,
    /// The command or action that would fix it, when there is one.
    ///
    /// For `NoMaster`, this is the `ssh -MNf ...` handback command. For
    /// `Failed`, it carries any actionable follow-up lines from a classified
    /// `MuleError` (e.g. `ssh-add`, `ssh -O check`).
    pub remedy: Option<String>,
}

/// Most hosts asked at once: each costs a thread, an ssh and a few fds, and
/// macOS gives a process 256 of those by default.
const MAX_PARALLEL_HOSTS: usize = 16;

/// `visit` every host, in parallel, and return the answers in `hosts` order.
///
/// Hosts that share a control socket are visited one after another: they share
/// one master and its ticket lock ([`crate::lock::with_host_lock`]), so
/// visiting them in parallel would only queue threads on it.
pub(crate) fn visit_hosts<T: Send>(hosts: &[&Host], visit: impl Fn(&Host) -> T + Sync) -> Vec<T> {
    let keys: Vec<_> = hosts
        .iter()
        .map(|host| crate::lock::resolve_socket(&host.socket))
        .collect();
    let mut masters: Vec<Vec<usize>> = Vec::new();
    for (index, key) in keys.iter().enumerate() {
        match masters.iter_mut().find(|group| keys[group[0]] == *key) {
            Some(group) => group.push(index),
            None => masters.push(vec![index]),
        }
    }
    if masters.len() <= 1 {
        return hosts.iter().map(|host| visit(host)).collect();
    }

    let next = AtomicUsize::new(0);
    let worker = || {
        let mut answers = Vec::new();
        while let Some(group) = masters.get(next.fetch_add(1, Ordering::Relaxed)) {
            answers.extend(group.iter().map(|&index| (index, visit(hosts[index]))));
        }
        answers
    };
    let mut answers: Vec<(usize, T)> = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..masters.len().min(MAX_PARALLEL_HOSTS))
            .map(|_| scope.spawn(worker))
            .collect();
        workers
            .into_iter()
            .flat_map(|worker| {
                worker
                    .join()
                    .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
            })
            .collect()
    });
    answers.sort_unstable_by_key(|&(index, _)| index);
    answers.into_iter().map(|(_, answer)| answer).collect()
}

pub fn list(
    cfg: &Config,
    transport: &(dyn Transport + Sync),
    host_filter: Option<&str>,
    all: bool,
) -> Result<(Vec<Row>, Vec<Unreachable>, usize)> {
    let hosts: Vec<&Host> = match host_filter {
        Some(name) => vec![cfg.host(Some(name))?],
        None if cfg.hosts().is_empty() => return Err(cfg.host(None).unwrap_err()),
        None => cfg.hosts().iter().collect(),
    };
    let mut rows = Vec::new();
    let mut unreachable = Vec::new();
    let mut hidden = 0;

    // Asked in parallel, reported in config order. Each host has its own
    // per-host ticket lock (`{host}.lock`). Every host is visited so a failing
    // host never hides working ones; the CLI decides the exit code from
    // `UnreachableKind::Failed` (exit 1 on any post-check failure).
    for answer in visit_hosts(&hosts, |host| visit_host(transport, host, all)) {
        match answer {
            Ok((host_rows, host_hidden)) => {
                rows.extend(host_rows);
                hidden += host_hidden;
            }
            Err(why) => unreachable.push(why),
        }
    }
    Ok((rows, unreachable, hidden))
}

/// One host's part of [`list`]: its rows and hidden count, or why it has none.
fn visit_host(
    transport: &dyn Transport,
    host: &Host,
    all: bool,
) -> std::result::Result<(Vec<Row>, usize), Unreachable> {
    let no_master = || Unreachable {
        host: host.name.clone(),
        kind: UnreachableKind::NoMaster,
        why: "no control master".into(),
        remedy: Some(crate::errors::master_command(host)),
    };
    if !transport.master_alive(host) {
        return Err(no_master());
    }
    list_host(transport, host, all).map_err(|err| {
        if !transport.master_alive(host) {
            return no_master();
        }
        let (why, remedy) = crate::errors::split_error(&err);
        Unreachable {
            host: host.name.clone(),
            kind: UnreachableKind::Failed,
            why,
            remedy,
        }
    })
}

fn list_host(transport: &dyn Transport, host: &Host, all: bool) -> Result<(Vec<Row>, usize)> {
    let output = transport.run(host, &list_script(host, all))?;
    if output.code != 0 {
        bail!(
            "listing jobs on {} failed: {}",
            host.name,
            output.stderr.trim()
        );
    }
    let mut host_rows = Vec::new();
    let host_hidden = parse_rows(host, &output.text(), all, &mut host_rows)?;
    Ok((host_rows, host_hidden))
}

/// One round trip, and a bounded number of processes regardless of job count.
///
/// The previous version was a shell loop forking four processes PER JOB -- a
/// `cat` for `rc`, a `tmux has-session`, a `stat`, and a `base64` for `cmd`.
/// Measured at 300 jobs: **14.1s**, all of it inside the ticket lock, so
/// nothing else mule-related could run. That breaks mule's own rule against
/// holding a capped channel for more than about a second, and since `keep_days`
/// defaults to 14, a few hundred jobs is ordinary rather than pathological.
///
/// Now three processes total -- one `tmux list-sessions`, one `find -exec stat`,
/// one `awk` -- and **0.13s** for the same 300 jobs, a 108x improvement. What
/// each step bought, measured separately: dropping per-job `has-session` took
/// 14.1s to 5.8s (each was a separate tmux client connection), batching `stat`
/// took it to 2.4s, and moving the file reads into awk took it to 0.13s.
///
/// Two portability notes, both load-bearing rather than defensive:
///
/// `stat`'s flags are mutually exclusive between BSD and GNU -- `-c` is an
/// illegal option on macOS and `-f` means "file system" on Linux -- so the
/// `||` fallback is required, not belt-and-braces.
///
/// `cmd` is base64-encoded inside awk. A command may contain a tab or newline,
/// either of which would corrupt the row format. Keeping the encoder in the
/// existing awk process avoids restoring the per-job `base64` forks that made
/// listing take 14.1s. The encoder needs byte offsets even in a UTF-8
/// login locale (gawk otherwise counts characters). The same batched stat
/// includes `cmd` and `rc`: one stat per artifact would undo the improvement.
/// Skip old, definite completions before opening their commands. Encode
/// visible commands in blocks divisible by three to bound concatenation
/// inside awk and emit padding only at the end of the field.
///
/// The live session names reach awk through its environment, not `-v`:
/// BSD awk (macOS) refuses a `-v` value holding a newline (`awk: newline in
/// string`), so with two live jobs on a macOS host every `ls` failed.
/// `ENVIRON` is POSIX and takes the value as it is.
///
/// The clock is read before the mtimes, so a job made in between is newer
/// than `now`, as is one whose clock was ahead. Its age is 0, like its
/// runtime: a negative one failed to parse, and took every other row with it.
fn list_script(host: &Host, all: bool) -> String {
    format!(
        "{prelude}mule_socket={socket}; root={JOBS_ROOT}; \
         if mule_absent \"$root\" \"jobs root\"; then exit 0; fi; \
         [ -d \"$root\" ] || mule_u \"jobs root $root is not a directory\"; \
         mule_sessions; mule_now; now=$REPLY; \
         mule_stat_flavor; \
         listing=$(find \"$root\" -mindepth 1 -maxdepth 2 \\( \\( -type d ! -path \"$root/*/*\" \\) -o \\( -type f \\( -name cmd -o -name rc -o -name key -o -name pending \\) \\) \\) -exec stat $mule_sf \"$mule_sfmt\" {{}} +) \
           || mule_u \"cannot list the jobs under $root\"; \
         odd=$(find \"$root\" -mindepth 2 -maxdepth 2 \\( -name rc -o -name key \\) ! -type f) \
           || mule_u \"cannot list the jobs under $root\"; \
         printf '%s\\n' \"$listing\" | LC_ALL=C live=\"$SESSIONS\" odd=\"$odd\" awk -v now=\"$now\" -v window={window} '\
             BEGIN {{ \
               n = split(ENVIRON[\"live\"], L, \"\\n\"); \
               for (i = 1; i <= n; i++) if (sub(/^mule-/, \"\", L[i])) alive[L[i]] = 1; \
               n = split(ENVIRON[\"odd\"], O, \"\\n\"); \
               for (i = 1; i <= n; i++) if (O[i] != \"\") {{ \
                 p = O[i]; oid = p; sub(/\\/[^\\/]*$/, \"\", oid); sub(/.*\\//, \"\", oid); \
                 odd_why[oid] = p \" is not a regular file\"; \
                 if (p ~ /\\/key$/) odd_key[oid] = 1; \
               }} \
               alphabet = \"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/\"; \
               for (i = 0; i < 256; i++) ord[sprintf(\"%c\", i)] = i; \
             }} \
             function b64(s,   p, n) {{ \
               n = length(s); \
               for (p = 1; p <= n; p += 768) printf \"%s\", b64_block(substr(s, p, 768)); \
             }} \
             function b64_block(s,   out, i, n, a, b, c) {{ \
               for (i = 1; i <= length(s); i += 3) {{ \
                 n = length(s) - i + 1; \
                 a = ord[substr(s, i, 1)]; \
                 b = n > 1 ? ord[substr(s, i + 1, 1)] : 0; \
                 c = n > 2 ? ord[substr(s, i + 2, 1)] : 0; \
                 out = out substr(alphabet, int(a / 4) + 1, 1); \
                 out = out substr(alphabet, (a % 4) * 16 + int(b / 16) + 1, 1); \
                 out = out (n > 1 ? substr(alphabet, (b % 16) * 4 + int(c / 64) + 1, 1) : \"=\"); \
                 out = out (n > 2 ? substr(alphabet, c % 64 + 1, 1) : \"=\"); \
               }} \
               return out; \
             }} \
             NF == 0 {{ next }} \
             {{ \
               mtime = $1; path = substr($0, length($1) + 2); \
               dir = path; kind = \"dir\"; \
               if (sub(/\\/cmd$/, \"\", dir)) kind = \"cmd\"; \
               else if (sub(/\\/rc$/, \"\", dir)) kind = \"rc\"; \
               else if (sub(/\\/key$/, \"\", dir)) kind = \"key\"; \
               else if (sub(/\\/pending$/, \"\", dir)) kind = \"pending\"; \
               id = dir; sub(/.*\\//, \"\", id); \
               dirs[id] = dir; \
               if (kind == \"dir\") dir_mtime[id] = mtime; \
               else if (kind == \"cmd\") cmd_mtime[id] = mtime; \
               else if (kind == \"rc\") rc_mtime[id] = mtime; \
               else if (kind == \"key\") key_mtime[id] = mtime; \
               else pending[id] = 1; \
             }} \
             END {{ \
               for (id in dirs) {{ \
                 dir = dirs[id]; \
                 bad = (id in odd_why) ? odd_why[id] : \"\"; \
                 rc = \"\"; \
                 if (id in rc_mtime) {{ \
                   l = \"\"; if ((getline l < (dir \"/rc\")) > 0 && l ~ /^[0-9]+$/) rc = l; \
                   else if (l != \"\") bad = dir \"/rc is not a number\"; \
                   else bad = \"cannot read \" dir \"/rc\"; \
                   close(dir \"/rc\"); \
                 }} \
                 key = \"\"; keyok = (id in odd_key) ? 0 : 1; \
                 if (id in key_mtime) {{ \
                   l = \"\"; if ((getline l < (dir \"/key\")) > 0 && l != \"\") key = l; \
                   else {{ keyok = 0; bad = \"cannot read \" dir \"/key\"; }} \
                   close(dir \"/key\"); \
                 }} \
                 if (bad == \"\" && rc == \"\" && !(id in cmd_mtime) && !(id in alive)) \
                   bad = \"no cmd: reserved but not started\"; \
                 if (bad == \"\" && rc == \"\" && (id in pending)) \
                   bad = \"pending: the dispatch did not complete\"; \
                 age = now - dir_mtime[id]; if (age < 0) age = 0; \
                 if (window && age >= window && rc != \"\" && rc + 0 <= {max_exit_code} && bad == \"\") {{ \
                   hidden++; continue; \
                 }} \
                 cmd = \"\"; \
                 while ((getline l < (dir \"/cmd\")) > 0) cmd = (cmd == \"\") ? l : cmd \"\\n\" l; \
                 close(dir \"/cmd\"); \
                 runtime = \"\"; \
                 if (rc != \"\" && (id in cmd_mtime) && (id in rc_mtime)) \
                   runtime = rc_mtime[id] - cmd_mtime[id]; \
                 else if (rc == \"\" && (id in alive) && (id in cmd_mtime)) \
                   runtime = now - cmd_mtime[id]; \
                 if (runtime != \"\" && runtime < 0) runtime = 0; \
                 printf \"%s\\t%s\\t%s\\t%s\\t%s\\t\", id, age, runtime, rc, (id in alive) ? 1 : 0; \
                 b64(cmd); printf \"\\t\"; \
                 if (keyok) b64(key); else printf \"?\"; \
                 printf \"\\t\"; b64(bad); printf \"\\n\"; \
               }} \
               if (hidden) printf \"hidden\\t%d\\n\", hidden; \
             }}' || mule_u \"cannot list the jobs under $root\"",
        prelude = crate::remote::PRELUDE,
        socket = host.tmux_socket,
        window = if all { 0 } else { DEFAULT_LS_WINDOW_SECS },
        max_exit_code = i32::MAX,
    )
}

fn parse_rows(host: &Host, reply: &str, all: bool, rows: &mut Vec<Row>) -> Result<usize> {
    let mut hidden = 0usize;
    for line in reply.lines() {
        if let Some(count) = line.strip_prefix("hidden\t").filter(|s| !s.contains('\t')) {
            let count = count.parse().context("invalid hidden count in ls reply")?;
            hidden = hidden
                .checked_add(count)
                .context("hidden job count overflow")?;
            continue;
        }
        let mut fields = line.splitn(8, '\t');
        let id = fields.next().context("invalid ls reply: missing id")?;
        let age_secs = fields
            .next()
            .context("invalid ls reply: missing age")?
            .parse()
            .context("invalid age in ls reply")?;
        let runtime_text = fields.next().context("invalid ls reply: missing runtime")?;
        let runtime_secs = if runtime_text.is_empty() {
            None
        } else {
            Some(
                runtime_text
                    .parse()
                    .context("invalid runtime in ls reply")?,
            )
        };
        let rc_text = fields.next().context("invalid ls reply: missing rc")?;
        let alive = fields.next().context("invalid ls reply: missing alive")? == "1";
        let cmd = String::from_utf8_lossy(&decode_command(
            fields.next().context("invalid ls reply: missing cmd")?,
        )?)
        .into_owned();
        // Optional: a reply from before keys existed has six fields. Base64
        // in transit, like `cmd`, so a hand-edited `key` holding a tab cannot
        // shift a column. `?` (not in the base64 alphabet) is a key file that
        // exists but could not be read.
        let mut key_unreadable = false;
        let key = match fields.next() {
            Some("?") => {
                key_unreadable = true;
                None
            }
            Some(encoded) if !encoded.is_empty() => Some(
                String::from_utf8_lossy(&decode_command(encoded)?)
                    .trim_end()
                    .to_string(),
            ),
            _ => None,
        }
        .filter(|key| !key.is_empty());
        // Why the row's state cannot be told, if it cannot: an `rc` or `key`
        // that exists but would not read, or a claim with no `cmd`.
        let unknown = match fields.next() {
            Some(encoded) if !encoded.is_empty() => Some(
                String::from_utf8_lossy(&decode_command(encoded)?)
                    .trim_end()
                    .to_string(),
            ),
            _ => None,
        }
        .filter(|why| !why.is_empty());
        // One bad row never fails the listing: an `rc` that will not parse
        // (awk passes only digits; this catches one too large) makes that
        // row unknown, like the rows awk itself marks.
        let mut unknown = unknown;
        let rc = if rc_text.is_empty() {
            None
        } else {
            match rc_text.parse() {
                Ok(code) => Some(code),
                Err(_) => {
                    unknown.get_or_insert_with(|| format!("rc {rc_text:?} is not an exit code"));
                    None
                }
            }
        };
        let state = match rc {
            Some(code) => State::Done(code),
            None if alive => State::Running,
            None => State::Orphan,
        };
        // An orphan has no completion timestamp, so elapsed time since dispatch
        // is not its runtime. Keep the value absent rather than repeat AGE's
        // old mistake of giving one number two meanings.
        let runtime_secs = (!matches!(state, State::Orphan))
            .then_some(runtime_secs)
            .flatten();
        // Time-based, not state-based. Filtering on `done` treated finished
        // work as noise the caller had already seen -- true for a job watched
        // with `--wait`, false for every job dispatched and walked away from,
        // which is the mode this tool exists for. A short command is ALREADY
        // done when the user first looks, so a state filter made `ls` empty
        // exactly when it is the documented recovery path for a lost id.
        //
        // `running` and `orphan` are never hidden at any age: one is live, the
        // other is evidence.
        let recent = age_secs < DEFAULT_LS_WINDOW_SECS;
        if all || recent || unknown.is_some() || !matches!(state, State::Done(_)) {
            rows.push(Row {
                id: id.into(),
                host: host.name.clone(),
                state,
                age_secs,
                runtime_secs,
                cmd,
                key,
                key_unreadable,
                unknown,
            });
        } else {
            hidden += 1;
        }
    }
    Ok(hidden)
}

/// Run a fixed read-only job script for each validated ID on one channel. Its
/// own status, stdout and stderr are framed separately, so a failed probe
/// cannot turn a sibling's answer into an error or leak bytes into its log.
pub(crate) fn read_batch(
    transport: &dyn Transport,
    host: &Host,
    ids: &[JobId],
    body: &str,
) -> Result<Vec<Output>> {
    let count = ids.len();
    let ids = ids.iter().map(JobId::as_str).collect::<Vec<_>>().join(" ");
    let script = format!(
        r#"
mule_batch_dir=$(mktemp -d) || exit 1
trap 'rm -rf -- "$mule_batch_dir"' EXIT
mule_read_job() (
    {body}
)
i=0
set --
for id in {ids}; do
    item="$mule_batch_dir/$i"
    set -- "$@" "$item.frame"
    (
        mule_read_job "$id" >"$item.out" 2>"$item.err"
        rc=$?
        no=$(wc -c <"$item.out") || exit 1
        ne=0
        if [ -s "$item.err" ]; then ne=$(wc -c <"$item.err") || exit 1; fi
        # Match the single-job Pi buffer bound even for a TUI's saved screen.
        if [ "$no" -gt 131072 ] || [ "$ne" -gt 131072 ]; then
            printf '@@ %s 1 0 0 1 d\n' "$i" || exit 1
        else
            printf '@@ %s %s %d %d 0 d\n' "$i" "$rc" "$no" "$ne" &&
                cat "$item.out" "$item.err" || exit 1
        fi
        : >"$item.frame.ready"
    ) >"$item.frame" &
    i=$((i + 1))
done
wait
for frame in "$@"; do [ -f "$frame.ready" ] || exit 1; done
cat "$@" || exit 1
printf '@@ end\n'
"#
    );
    let output = transport.run(host, &script)?;
    anyhow::ensure!(
        output.code == 0,
        "reading job batch failed: {}",
        output.stderr.trim()
    );
    let frames =
        crate::serve::parse_frames(&output.stdout, count).context("invalid job batch reply")?;
    Ok(frames
        .into_iter()
        .map(|frame| Output {
            code: frame.rc,
            stdout: frame.stdout,
            stderr: if frame.truncated {
                "Mule job output exceeded its read limit".into()
            } else {
                String::from_utf8_lossy(&frame.stderr).into_owned()
            },
        })
        .collect())
}

pub fn kill(transport: &dyn Transport, host: &Host, id: &JobId) -> Result<i32> {
    crate::errors::require_master(transport, host)?;
    let dir = state_dir(id);
    // Destroy is best-effort: a finished job, a second kill, or a watchdog that
    // already tore the session down must still return rc. `&& cat` made
    // kill-session's failure hide that no-op. Cancel watch-{id} too, or a
    // capped job's sleeper lives until max_secs and can overwrite rc with 124.
    let script = format!(
        "d={dir}; if [ -d \"$d\" ]; then {record}; fi; \
         tmux -L {socket} kill-session -t mule-{id} 2>/dev/null; \
         tmux -L {socket} kill-session -t watch-{id} 2>/dev/null; \
         cat \"$d\"/rc",
        record = Cause::Killed.record("\"$d\""),
        socket = host.tmux_socket
    );
    let output = transport.run(host, &script)?;
    if output.code != 0 {
        bail!("kill failed: {}", output.stderr.trim());
    }
    output
        .text()
        .trim()
        .parse()
        .context("kill returned an invalid exit code")
}

/// What `rm` was asked to remove.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    One(JobId),
    /// The job only if its state dir is still the one this token made.
    Owned(JobId, Token),
    /// Every finished job, ignoring `keep_days`.
    ///
    /// Deliberately NOT "everything": `--all` never stops work. A running job
    /// is spared, and so is an orphan -- it has no `rc`, and it is the one
    /// state that cannot be reconstructed, so it is evidence rather than mud.
    /// That is what makes `--all` safe enough to need no confirmation. `rm
    /// <id>` ends the named job; only this bulk path is non-destructive.
    AllDone,
    /// The listed jobs that are provably finished and have no live session.
    ///
    /// Best-effort like `AllDone`, scoped to a caller's list: anything it
    /// cannot prove finished is skipped, never killed.
    Done(Vec<JobId>),
}

impl Target {
    /// `id`, or only `owner`'s job of that id.
    pub fn of(id: &JobId, owner: Option<&Token>) -> Self {
        match owner {
            Some(owner) => Self::Owned(id.clone(), owner.clone()),
            None => Self::One(id.clone()),
        }
    }
}

/// The remote script behind `rm --done <id>...`.
///
/// List completion records and pending markers in one checked inventory.
/// Awk reads each regular rc to EOF so a numeric first line cannot certify a
/// corrupt record. The session list is still taken lazily, before any delete.
/// Keep one rm status per id: a failed removal can delete part of a directory
/// or even remove it before failing, and a shared status cannot say which.
pub fn remove_done_script(host: &Host, ids: &[JobId]) -> String {
    let socket = &host.tmux_socket;
    let ids: Vec<&str> = ids.iter().map(JobId::as_str).collect();
    format!(
        r#"{prelude}mule_u_code=1; mule_socket={socket}; root={JOBS_ROOT}
if mule_absent "$root" "jobs root"; then exit 0; fi
set --
unlisted=
for id in {ids}; do
  d="$root/$id"
  [ -d "$d" ] && [ -x "$d" ] || continue
  if [ -r "$d" ]; then
    set -- "$@" "$d"
  else
    # A searchable directory may allow probing named files without listing it.
    unlisted="$unlisted $id"
  fi
done
inventory=
if [ "$#" -gt 0 ]; then
  inventory=$(find -H "$@" -mindepth 1 -maxdepth 1 \
    \( \( -name rc -type f \) -o -name pending \) -print) || mule_u "cannot list completion records"
fi
candidates=$(printf '%s\n' '{ids}' "$unlisted" "$inventory" | LC_ALL=C jobs_root="$root" awk '
  BEGIN {{ prefix = ENVIRON["jobs_root"] "/" }}
  function complete(file,   line, rc) {{
    rc = (getline line < file)
    if (rc != 1 || line !~ /^[0-9]+$/) {{
      close(file)
      return 0
    }}
    # Command substitution used to strip all trailing newlines.
    while ((rc = (getline line < file)) == 1 && line == "") {{}}
    close(file)
    return rc == 0
  }}
  NR == 1 {{ n = split($0, ids, " "); next }}
  NR == 2 {{
    count = split($0, unlisted, " ")
    for (i = 1; i <= count; i++) probe[unlisted[i]] = 1
    next
  }}
  NF {{
    if (index($0, prefix) != 1) exit 1
    nfields = split(substr($0, length(prefix) + 1), path, "/")
    if (nfields != 2) exit 1
    if (path[2] == "pending") pending[path[1]] = 1
    else if (path[2] == "rc" && complete($0)) done[path[1]] = 1
  }}
  END {{
    for (i = 1; i <= n; i++) {{
      id = ids[i]
      if (id in probe) print id, "check"
      else if ((id in done) && !(id in pending)) {{
        if (seen[id]++) print id, "check"
        else print id
      }}
    }}
  }}') || mule_u "cannot select finished jobs"
[ -n "$candidates" ] || exit 0
checked_sessions=
printf '%s\n' "$candidates" | while read -r id check; do
  d="$root/$id"
  if [ "$check" = check ]; then
    ( mule_read "$d/rc" rc && mule_digits rc && mule_absent "$d/pending" pending ) >/dev/null 2>&1 || continue
  fi
  if [ -z "$checked_sessions" ]; then mule_sessions; checked_sessions=1; fi
  if mule_has "mule-$id" || mule_has "watch-$id"; then continue; fi
  rm -rf "$d" >/dev/null 2>&1 && printf '%s\n' "$id" || :
done"#,
        prelude = crate::remote::PRELUDE,
        ids = ids.join(" "),
    )
}

/// The remote script behind `rm <id>`, exposed so layer 2 can drive it against
/// a private tmux server.
///
/// Exit 0 is a **proof**: neither `mule-<id>` nor `watch-<id>` exists, and the
/// state directory is gone. mu deletes its job handle and removes a worktree
/// only after this exits 0, so the old unconditional `exit 0` -- which ignored
/// a `kill-session` that did not take and an `rm -rf` that failed -- let a
/// still-running job lose its handle.
///
/// The caller named this job, so ending it is the intent; the check is what
/// makes that claim true. A missing job (no sessions, no directory) passes the
/// same checks and exits 0, so `rm` stays idempotent.
///
/// Failure keeps what is left. A surviving session is not killed a second
/// time, and the directory is not touched while it is alive: it is the live
/// job's log and the only way to find out why it would not die. A directory
/// that will not delete gets one `rm -rf` and no retry loop. The message names
/// which check failed; the exit is 1.
///
/// Absence has to be *seen*, not inferred from a failed command. `has-session`
/// exits 1 for "no such session", "no server" and also for a client/server
/// protocol mismatch or an unsafe socket directory -- the last two leave the
/// job running, so reading every non-zero as "gone" deleted a live job's
/// state (reproduced with a real session). So the check is `list-sessions`:
/// a successful list is authoritative for both names, and a failure counts as
/// absence only when tmux says there is no server (`no server running`, or a
/// missing or dead socket: `error connecting to ... (No such file or directory)`). Anything else exits 1.
///
/// The state directory gets the same treatment: `[ -d ]` is false for a
/// directory behind an unsearchable parent, so it cannot tell "missing" from
/// "cannot look". `ls -d` can, by its error (`LC_ALL=C` pins the text).
pub fn remove_one_script(host: &Host, id: &JobId) -> String {
    remove_script(host, id, None)
}

/// [`remove_script`]'s exit when the id is another job's now. Distinct from
/// [`crate::wrapper::ID_IN_USE`], [`crate::remote::CANNOT_TELL`] and `rm`'s 1.
const OTHER_OWNER: i32 = 87;

/// [`remove_one_script`], for `owner`'s job only when one is given.
///
/// For a stop nobody named the job to: a signal can land while a dispatch is
/// finding that its id is another job's, and that job is not ours to end.
/// `owner` goes into a state dir as it is made, before anything can run in it,
/// so no dir, no `owner` in it, or another one all mean the caller has no job
/// under this id, and nothing is touched: exit 0 for no dir, [`OTHER_OWNER`]
/// for a dir that is another job's. An `owner` that cannot be read proves
/// nothing, and is exit 1 like every other failed check.
fn remove_script(host: &Host, id: &JobId, owner: Option<&Token>) -> String {
    let dir = state_dir(id);
    let socket = &host.tmux_socket;
    // On the fail-closed prelude ([`crate::remote`]), with its stop status
    // set to 1, `rm`'s documented "not proven" exit. Each `kill-session`
    // must kill its session or prove it was not there; the sessions are
    // then seen gone in one list (a `case`, not a `grep` whose exit 2 once
    // read as "not listed"); the dir is seen gone with `ls -d` before and
    // after `rm -rf`.
    format!(
        "{prelude}mule_u_code=1; mule_socket={socket}; d={dir}; \
         {ours}{kill_mule}{kill_watch}\
         mule_sessions; alive=; \
         if mule_has mule-{id}; then alive=\"$alive mule-{id}\"; fi; \
         if mule_has watch-{id}; then alive=\"$alive watch-{id}\"; fi; \
         if [ -n \"$alive\" ]; then \
           echo \"session still alive after kill-session:$alive (state dir kept)\" >&2; exit 1; \
         fi; \
         if mule_absent \"$d\" \"state dir\"; then exit 0; fi; \
         rm -rf \"$d\" 2>/dev/null || {{ echo \"state dir $d could not be removed (kept)\" >&2; exit 1; }}; \
         if mule_absent \"$d\" \"state dir\"; then echo {id}; exit 0; fi; \
         echo \"state dir $d could not be removed (kept)\" >&2; exit 1",
        prelude = crate::remote::PRELUDE,
        ours = owner.map_or(String::new(), |owner| format!(
            "if mule_absent \"$d\" \"state dir\"; then exit 0; fi; \
             mule_regular \"$d/owner\" owner || exit {OTHER_OWNER}; \
             mule_read \"$d/owner\" owner; [ \"$REPLY\" = {owner} ] || exit {OTHER_OWNER}; "
        )),
        kill_mule = kill_session_proven(socket, &format!("mule-{id}")),
        kill_watch = kill_session_proven(socket, &format!("watch-{id}")),
    )
}

/// `kill-session` of `name`, which must kill it or prove it was not there
/// (`can't find session`, or tmux's own "no server"); anything else stops
/// the script, cannot tell. `server exited unexpectedly` (killing the last
/// session ends the server, which can drop the reply) proves nothing by
/// itself and is let through only because the session list that follows
/// must prove the session gone.
fn kill_session_proven(socket: &str, name: &str) -> String {
    format!(
        "e=$(tmux -L {socket} kill-session -t {name} 2>&1) || case $e in \
           *\"can't find session\"*|*'no server running'*|*'error connecting to'*'No such file or directory'*) ;; \
           *'server exited unexpectedly'*) ;; \
           *) mule_u \"cannot verify session state: cannot kill {name}: $e\";; \
         esac; "
    )
}

/// Remove job state. Returns the ids removed, so the caller can report them.
///
/// One round trip either way: enumeration and removal share a single remote
/// script, because a list-then-delete pair would take the lock twice and could
/// act on a job whose state changed in between.
///
/// A [`Target::Owned`] job whose id is another's now is nothing to remove.
pub fn remove(transport: &dyn Transport, host: &Host, target: &Target) -> Result<Vec<String>> {
    Ok(match remove_owned(transport, host, target)? {
        Removal::Removed(ids) => ids,
        Removal::OwnerMismatch => Vec::new(),
    })
}

/// What a removal came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Removal {
    /// The target is proven gone; the ids this call removed (empty: it
    /// already was).
    Removed(Vec<String>),
    /// The id is another job's now, which was left alone. That job may be
    /// running, so nothing kept for the id, its stop fence above all, may go.
    OwnerMismatch,
}

/// [`remove`], telling a job that is gone from one whose id another job has.
pub fn remove_owned(transport: &dyn Transport, host: &Host, target: &Target) -> Result<Removal> {
    crate::errors::require_master(transport, host)?;

    let script = match target {
        Target::One(id) => remove_one_script(host, id),
        Target::Owned(id, owner) => remove_script(host, id, Some(owner)),
        // Presence of `rc` IS the definition of finished, the same test prune
        // uses -- so this is "prune now, ignoring the horizon".
        Target::Done(ids) => remove_done_script(host, ids),
        Target::AllDone => format!(
            "root={JOBS_ROOT}; [ -d \"$root\" ] || exit 0; \
             for d in \"$root\"/*; do \
               [ -d \"$d\" ] && [ -f \"$d/rc\" ] || continue; \
               rm -rf \"$d\" && echo \"${{d##*/}}\"; \
             done; exit 0"
        ),
    };

    let output = transport.run(host, &script)?;
    if output.code == OTHER_OWNER && matches!(target, Target::Owned(..)) {
        return Ok(Removal::OwnerMismatch);
    }
    if output.code != 0 {
        bail!("rm failed on {}: {}", host.name, output.stderr.trim());
    }
    let text = output.text();
    let lines = text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_string);
    if matches!(target, Target::Done(_)) {
        // Only ids we asked about may come back; anything else is noise from
        // a faulted remote and must not be reported as removed.
        return lines
            .map(|line| match line.parse::<JobId>() {
                Ok(_) => Ok(line),
                Err(_) => bail!("rm --done on {}: unexpected output {line:?}", host.name),
            })
            .collect::<Result<_>>()
            .map(Removal::Removed);
    }
    Ok(Removal::Removed(lines.collect()))
}

/// How much longer an `orphan` is kept than a finished job.
///
/// An orphan is evidence -- the host rebooted, or something killed the session
/// -- and since `kill` writes rc 137, it means strictly "not mule's doing". So
/// it outlives ordinary output by a wide margin. But not forever: a disk-full
/// incident produces orphans holding the largest logs on the host, and those
/// were exactly the directories an unconditional exemption refused to touch,
/// leaving permanent residue only a human could clear.
const ORPHAN_KEEP_MULTIPLIER: u32 = 4;

pub fn prune(host: &Host) -> String {
    let orphan_days = host.keep_days.saturating_mul(ORPHAN_KEEP_MULTIPLIER);
    // Opted-in keys age from rc, so a long job still gets a full
    // recovery window. Ordinary keys never enter age-based cleanup. Probe
    // candidate files in a subshell so one unreadable record only spares
    // that job. A failed shared probe still stops the expiry pass.
    //
    // A `running` job has no `rc`, so the orphan pass would match it by age
    // alone. Skip live `mule-{id}` sessions: keep_days can be 1, which makes
    // the orphan horizon four days, and a multi-day job is legitimate work.
    //
    // Deleting is the one act here that cannot be undone, so every delete needs
    // a proof and anything less stops the whole prune, deleting nothing more
    // ([`crate::remote`]): in the ordinary passes a dir goes only with its
    // `key` seen not to exist, and either an `rc` read as a regular file
    // (done) or, for an orphan, `rc` seen absent, `cmd` present (or `owner`:
    // a lease that died before its dispatch) and neither session in a list
    // tmux gave. A `find -exec
    // test` that failed used to read as "no key" and delete a keyed job. Runs
    // in a subshell, so a stop ends the prune and never the dispatch it rides
    // in. Silenced on stdout as well: the dispatch's reply is its key hits and
    // its count, and an `rm` that printed `1` before failing turned that count
    // into `1\n0`, failing the dispatch of a job that had started (fault
    // injection).
    //
    // Exclude all known keys in the same inventory as the old directories.
    // Only the remaining candidates need an individual absence check.
    format!(
        "( {prelude}mule_socket={socket}; root={JOBS_ROOT}; \
           if mule_absent \"$root\" \"jobs root\"; then exit 0; fi; \
           ( expired=$(find \"$root\" -mindepth 2 -maxdepth 2 -name rc -type f -mmin +1439) \
             || mule_u \"cannot list expiring keys\"; \
           [ -n \"$expired\" ] || exit 0; \
           mule_now; now=$REPLY; cutoff=$((now - 86400)); \
           total=$(printf '%s\\n' \"$expired\" | wc -l) || mule_u \"cannot count expiring keys\"; \
           total=$((total + 0)); [ \"$total\" -gt 0 ] || exit 0; \
           skip=$((now % total)); checked_sessions=; probed=0; \
           printf '%s\\n' \"$expired\" | awk -v s=\"$skip\" \
             '{{ a[NR] = $0 }} END {{ for (i = s + 1; i <= NR; i++) print a[i]; for (i = 1; i <= s; i++) print a[i] }}' \
             | while IFS= read -r rc; do \
             [ -n \"$rc\" ] || continue; \
             d=${{rc%/rc}}; id=${{d##*/}}; marker=\"$d/expire-key\"; \
             [ -f \"$marker\" ] && [ ! -e \"$d/pending\" ] || continue; \
             if [ -z \"$checked_sessions\" ]; then mule_sessions; checked_sessions=1; fi; \
             if mule_has \"mule-$id\" || mule_has \"watch-$id\"; then continue; fi; \
             [ \"$probed\" -ge 3 ] && break; \
             probed=$((probed + 1)); \
             ( mule_regular \"$rc\" rc && mule_regular \"$marker\" \
               && mule_absent \"$d/pending\" || exit 1; \
               mule_mtime \"$rc\"; [ \"$REPLY\" -le \"$cutoff\" ] || exit 1; \
               mule_read \"$d/key\" key; mule_read \"$rc\" rc; mule_digits rc \
             ) || continue; \
             rm -rf \"$d\" || mule_u \"cannot remove $d\"; \
           done ) || :; \
           mule_unkeyed_old() {{ \
             [ -L \"$root\" ] && return 0; \
             paths=$(CDPATH= cd -P \"$root\" && find . -mindepth 1 -maxdepth 2 \
               \\( \\( -type d ! -path \"./*/*\" -mtime \"+$1\" \\) \
                  -o -path \"./*/key\" \\) -print) || mule_u \"cannot list old jobs and keys\"; \
             printf '%s\\n' \"$paths\" | LC_ALL=C jobs_root=\"$root\" awk '\
               BEGIN {{ prefix = ENVIRON[\"jobs_root\"] \"/\" }} \
               NF {{ \
                 if (substr($0, 1, 2) != \"./\") exit 1; \
                 path = substr($0, 3); \
                 if (sub(/\\/key$/, \"\", path)) keyed[path] = 1; \
                 else if (index(path, \"/\") == 0) old[++n] = path; \
               }} \
               END {{ for (i = 1; i <= n; i++) if (!(old[i] in keyed)) print prefix old[i] }}'; \
           }}; \
           old=$(mule_unkeyed_old {keep}) || mule_u \"cannot select old jobs\"; \
           [ -n \"$old\" ] || exit 0; \
           printf '%s\\n' \"$old\" | while IFS= read -r d; do \
             [ -n \"$d\" ] || continue; \
             mule_absent \"$d/key\" key || continue; \
             mule_regular \"$d/rc\" rc || continue; \
             rm -rf \"$d\" || mule_u \"cannot remove $d\"; \
           done || exit 0; \
           old=$(mule_unkeyed_old {orphan_days}) || mule_u \"cannot select old jobs\"; \
           [ -n \"$old\" ] || exit 0; \
           mule_sessions; \
           printf '%s\\n' \"$old\" | while IFS= read -r d; do \
             [ -n \"$d\" ] || continue; \
             id=\"${{d##*/}}\"; \
             mule_absent \"$d/key\" key || continue; \
             mule_regular \"$d/rc\" rc && continue; \
             mule_regular \"$d/cmd\" cmd || mule_regular \"$d/owner\" owner || continue; \
             mule_regular \"$d/pending\" pending && continue; \
             if mule_has \"mule-$id\" || mule_has \"watch-$id\"; then continue; fi; \
             rm -rf \"$d\" || mule_u \"cannot remove $d\"; \
           done ) >/dev/null 2>&1",
        prelude = crate::remote::PRELUDE,
        socket = host.tmux_socket,
        keep = host.keep_days,
    )
}

pub fn decode_command(input: &str) -> Result<Vec<u8>> {
    base64::engine::general_purpose::STANDARD
        .decode(input)
        .context("invalid command encoding in ls reply")
}

/// How often a stop child re-checks a missing master. `-O check` is lock-free,
/// opens no session and is killed after 2s, so polling it costs the capped
/// channel nothing.
pub const MASTER_POLL: Duration = Duration::from_secs(5);

/// The backoff between failed `rm` attempts: 5, 10, 20, then 30s from there.
/// It runs after the ticket is released, so it holds no queue slot.
const RETRY_BACKOFF: [Duration; 4] = [
    Duration::from_secs(5),
    Duration::from_secs(10),
    Duration::from_secs(20),
    Duration::from_secs(30),
];

/// The stop-failure record's cap (cross-repo contract § 2): mu shows it in
/// `agent list`, escaped and cut again on its side.
pub const RECORD_MAX_BYTES: usize = 512;

/// A retrying stop, as `rm --retry-for` runs it.
#[derive(Debug, Clone)]
pub struct RetryPolicy {
    /// Retry until this much monotonic time has passed. A soft deadline: no
    /// attempt starts once it has passed, but an attempt in flight has no
    /// bound (the ticket wait is unbounded by design, SPEC § Contention).
    pub retry_for: Duration,
    /// The generation the carrier owns (fixed before it owned the job, never
    /// read when signalled). `None` (exec's stop) is unfenced: nothing
    /// reattaches to an exec job.
    pub fence_gen: Option<u64>,
    /// Stop the job only if this token made it ([`Target::Owned`]).
    pub owner: Option<Token>,
    /// Where to write the stop-failure record on giving up, and what to remove
    /// on success.
    pub failed_file: Option<PathBuf>,
}

/// Time, injected so layer 1 can drive a ten-minute deadline in no time.
pub trait Clock {
    /// Monotonic time since some fixed start.
    fn now(&self) -> Duration;
    fn sleep(&self, duration: Duration);
    /// Wall-clock seconds, for the record's `at unix <t>` only.
    fn unix_now(&self) -> u64;
}

/// The real clock: `Instant` for the deadline, so a wall-clock step cannot
/// cut a stop short or stretch it.
pub struct RealClock(std::time::Instant);

impl RealClock {
    pub fn new() -> Self {
        Self(std::time::Instant::now())
    }
}

impl Default for RealClock {
    fn default() -> Self {
        Self::new()
    }
}

impl Clock for RealClock {
    fn now(&self) -> Duration {
        self.0.elapsed()
    }
    fn sleep(&self, duration: Duration) {
        std::thread::sleep(duration);
    }
    fn unix_now(&self) -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |t| t.as_secs())
    }
}

/// How a retrying stop ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StopOutcome {
    /// `rm` proved the job gone; the ids removed (empty: it already was).
    Removed(Vec<String>),
    /// The id is another job's now, so this stop's own job is gone. Nothing
    /// of the other's was touched, its stop fence included.
    OtherOwner,
    /// The fence generation moved: the job was reattached since this stop
    /// began. Nothing was removed, written or deleted.
    Fenced,
    /// The deadline passed. `line` is the record, written to `failed_file`
    /// when one was given; `code` is 3 if the master was never seen, else 1.
    GaveUp { line: String, code: i32 },
}

impl StopOutcome {
    /// `rm --retry-for`'s exit. Nobody reads a detached child's code, but a
    /// human running the flag by hand gets `rm`'s meanings: 0 the job is gone
    /// (or no longer this stop's to end), 3 no master, 1 anything else.
    pub fn exit_code(&self) -> i32 {
        match self {
            Self::Removed(_) | Self::OtherOwner | Self::Fenced => 0,
            Self::GaveUp { code, .. } => *code,
        }
    }
}

/// The lease's signal-path stop: retry `rm <id>` until it proves the job gone,
/// the fence says the job was reattached, or `policy.retry_for` runs out --
/// then record the failure rather than leave it silent.
///
/// An incident is why: a tmux restart hung up six lease
/// panes, and on the host whose master was down each detached `rm` failed once
/// in `require_master`, into `/dev/null`, and the jobs ran on unseen.
///
/// Master down: no `rm`, a lock-free check every [`MASTER_POLL`]. The child
/// never opens a master or prompts; it waits for the human the dead pane
/// already asked. Master up: one whole `rm` under the fence lock, through the
/// ticketed [`Transport::run`].
pub fn remove_with_retry(
    t: &dyn Transport,
    host: &Host,
    id: &JobId,
    policy: &RetryPolicy,
    clock: &dyn Clock,
    fence: &crate::stopfence::StopFence,
) -> Result<StopOutcome> {
    let target = Target::of(id, policy.owner.as_ref());
    let started = clock.now();
    let deadline = started + policy.retry_for;
    let mut attempts = 0u32;
    let mut last_reason: Option<String> = None;
    let mut failures = 0usize;
    loop {
        // Fenced or not, the lock is held for the whole attempt: a reattach
        // waits it out, and an attempt never starts on a stale generation.
        let mut held = match policy.fence_gen {
            Some(generation) => {
                let lock = fence.lock()?;
                if lock.generation()? != generation {
                    return Ok(StopOutcome::Fenced);
                }
                Some(lock)
            }
            None => None,
        };
        let wait = if !t.master_alive(host) {
            drop(held.take());
            MASTER_POLL
        } else {
            attempts += 1;
            match remove_owned(t, host, &target) {
                Ok(removal) => {
                    // Best effort, and only this job's own record.
                    if let Some(path) = &policy.failed_file {
                        let _ = std::fs::remove_file(path);
                    }
                    return Ok(match removal {
                        Removal::Removed(removed) => {
                            // Proven gone, so the fence can go: a waiter on
                            // the old inode then probes Missing, which is
                            // harmless.
                            if let Some(lock) = held {
                                let _ = lock.unlink();
                            }
                            StopOutcome::Removed(removed)
                        }
                        // The fence is the other job's too. Unlinked, it
                        // would let two holders in, and forget the generation
                        // that job's carrier owns.
                        Removal::OwnerMismatch => StopOutcome::OtherOwner,
                    });
                }
                Err(error) => {
                    drop(held.take());
                    last_reason = Some(first_line(&format!("{error:#}")));
                    let wait = RETRY_BACKOFF[failures.min(RETRY_BACKOFF.len() - 1)];
                    failures += 1;
                    wait
                }
            }
        };
        let now = clock.now();
        if now >= deadline {
            break;
        }
        clock.sleep(wait.min(deadline - now));
        // Again after the sleep, immediately before the next attempt: the
        // clamped last sleep lands on the deadline, and a sleep stretched by
        // scheduling or SIGSTOP can wake far past it (asked for 1s, woke at
        // 900s, and a new `rm` ran). The soft bound covers only an attempt
        // already in flight, never a new one.
        if clock.now() >= deadline {
            break;
        }
    }

    let code = if last_reason.is_none() {
        crate::errors::EXIT_NO_MASTER
    } else {
        1
    };
    let line = record_line(
        id,
        &host.name,
        last_reason.as_deref().unwrap_or("no control master"),
        attempts,
        (clock.now() - started).as_secs(),
        clock.unix_now(),
    );
    if let Some(path) = &policy.failed_file {
        // Under the fence and after one more look at it: a reattach that
        // landed during the last sleep must not get a record saying its job
        // was abandoned.
        let _held = match policy.fence_gen {
            Some(generation) => {
                let lock = fence.lock()?;
                if lock.generation()? != generation {
                    return Ok(StopOutcome::Fenced);
                }
                Some(lock)
            }
            None => None,
        };
        crate::jobfile::write_line_file(path, &line)
            .with_context(|| format!("cannot write stop record {}: {line}", path.display()))?;
    }
    Ok(StopOutcome::GaveUp { line, code })
}

fn first_line(text: &str) -> String {
    text.lines().next().unwrap_or("").trim().to_string()
}

/// `<id> on <host> not stopped: <reason> (gave up after <n> attempts, <s>s; at
/// unix <t>)`, at most [`RECORD_MAX_BYTES`].
///
/// The reason is shortened first, on a UTF-8 char boundary, so the id, the
/// host and the counts survive: mu matches the record by its leading id.
pub fn record_line(
    id: &JobId,
    host: &str,
    reason: &str,
    attempts: u32,
    secs: u64,
    unix: u64,
) -> String {
    let head = format!("{id} on {host} not stopped: ");
    let tail = format!(" (gave up after {attempts} attempts, {secs}s; at unix {unix})");
    let room = RECORD_MAX_BYTES.saturating_sub(head.len() + tail.len());
    let line = format!("{head}{}{tail}", cut_utf8(reason, room));
    // Only reachable with a host name of hundreds of bytes; the id leads, so
    // it still survives the cut.
    cut_utf8(&line, RECORD_MAX_BYTES).to_string()
}

fn cut_utf8(text: &str, max: usize) -> &str {
    if text.len() <= max {
        return text;
    }
    let mut end = max;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}
