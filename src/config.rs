//! Host configuration: a hand-edited TOML file, not a state database.
//!
//! This reverses an early instinct to copy murmur's `peers` table. murmur's
//! peers carry *discovered* state (snapshots, `fetched_at`, `last_error`),
//! which is why they need a store. mule's hosts are pure user intent, so a
//! file is editable, diffable, and needs no migration story.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, bail};
use serde::{Deserialize, Serialize};

/// Warn past this many running jobs on one host. Backpressure, not a queue.
const DEFAULT_MAX_RUNNING: u32 = 4;

/// Prune `done` jobs older than this. Generous on purpose: deleting a log
/// someone still wants costs more than the disk it saves.
const DEFAULT_KEEP_DAYS: u32 = 14;

/// Cap on a single job's log.
///
/// Nothing else bounds it: a verbose build was measured writing 35MB in 5s
/// (~400MB/min), and a runaway `while :; do echo; done` has no ceiling but the
/// disk. Filling the disk is worse than losing output, because the failing
/// `rc` write then leaves an `orphan` holding a large log. Orphans are kept
/// longer than finished jobs (4× `keep_days`), not forever.
const DEFAULT_MAX_LOG_BYTES: u64 = 100 * 1024 * 1024;

/// Jobs are unbounded unless the host or caller opts into a limit. A six-hour
/// build is legitimate work, and an arbitrary default would make mule the
/// process that unexpectedly kills it.
const DEFAULT_MAX_JOB_SECS: u64 = 0;

/// The private tmux server name. Jobs run under `tmux -L mule`, which does not
/// appear in the user's `tmux ls`.
const DEFAULT_TMUX_SOCKET: &str = "mule";

/// A configured host, after name-derived defaults have been applied.
///
/// Every field is resolved here so no downstream code has to know a default:
/// `socket` is `~`-expanded because it is handed to `ssh -S`, which does not
/// expand it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Host {
    /// The config section name, and the handle the user passes to `--host`.
    pub name: String,
    /// The ssh target. Defaults to `name`.
    pub target: String,
    /// mule's *private* `ControlPath`. Everything else on the machine uses the
    /// default `~/.ssh/control/...` and so cannot contend with it.
    pub socket: PathBuf,
    /// `tmux -L <this>`: a private server, invisible to the user's `tmux ls`.
    pub tmux_socket: String,
    /// Warn past this count; never block.
    pub max_running: u32,
    /// Where `run` starts, unless `--cwd`. `None` means the remote `$HOME`.
    pub default_cwd: Option<String>,
    /// Prune horizon for `done` jobs.
    pub keep_days: u32,
    /// Bytes of log kept per job; the rest is discarded and flagged.
    pub max_log_bytes: u64,
    /// Maximum remote runtime in seconds; zero means unbounded.
    pub max_job_secs: u64,
}

/// The raw `[hosts.<name>]` table. Everything is optional; `Host` fills in the
/// defaults that serde cannot, because serde cannot see the section name.
#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RawHost {
    target: Option<String>,
    socket: Option<String>,
    tmux_socket: Option<String>,
    max_running: Option<u32>,
    default_cwd: Option<String>,
    keep_days: Option<u32>,
    max_log_bytes: Option<u64>,
    max_job_secs: Option<u64>,
}

#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
    /// `BTreeMap` rather than `HashMap` so `mule host list` does not reshuffle
    /// between invocations.
    #[serde(default)]
    hosts: BTreeMap<String, RawHost>,
}

#[derive(Debug, Clone)]
pub struct Config {
    hosts: Vec<Host>,
    source: Option<PathBuf>,
}

/// Is `value` safe to use as one component of a filesystem path?
///
/// Conservative on purpose. Both a host name and a `tmux_socket` end up in a
/// path *and* unquoted in a remote shell script, so the grammar has to exclude
/// path separators, shell metacharacters and whitespace at once. `.` and `..`
/// are excluded separately: they satisfy the character rule while still
/// meaning "this directory" and "the parent".
fn is_filename_component(value: &str) -> bool {
    if value.is_empty() || value == "." || value == ".." {
        return false;
    }
    value
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.')
}

/// Expand a leading `~/` against the real home directory.
///
/// Only a leading `~/` (or a bare `~`): `~user` is deliberately unsupported,
/// since resolving another user's home is a different problem and silently
/// treating it as a literal path would be worse than refusing.
fn expand_tilde(raw: &str) -> Result<PathBuf> {
    let Some(rest) = raw.strip_prefix('~') else {
        return Ok(PathBuf::from(raw));
    };
    if !(rest.is_empty() || rest.starts_with('/')) {
        bail!("cannot expand {raw:?}: only a leading `~/` is supported, not `~user`");
    }
    let home = directories::BaseDirs::new()
        .ok_or_else(|| anyhow!("cannot locate the home directory to expand {raw:?}"))?
        .home_dir()
        .to_path_buf();
    Ok(home.join(rest.trim_start_matches('/')))
}

/// Written to the config path the first time mule runs without one.
///
/// Every host is commented out, so the file is a prompt rather than a guess:
/// mule cannot know a host name, and inventing one would produce confusing
/// failures against a target that does not exist.
pub const TEMPLATE: &str = "\
# mule hosts. Uncomment and edit -- the section name is what you pass to --host.
#
# One block per host. `target` is the only key worth setting by hand; every
# other line below shows its default and can stay commented out.
#
# [hosts.build]
# target      = \"build\"                    # ssh target (default: section name)
# socket      = \"~/.ssh/mule/build.sock\"   # mule's own ControlPath
# tmux_socket = \"mule\"                     # private tmux server
# max_running = 4                          # warn past this; not a queue
# default_cwd = \"~/work\"                   # where `run` starts, unless --cwd
# keep_days   = 14                         # prune finished jobs older than this
# max_log_bytes = 104857600                # 100MB; longer logs are truncated
# max_job_secs = 0                         # remote runtime cap; 0 is unbounded
#
# Then open the control master, once per ControlPersist window. This may ask
# you to touch a hardware key; mule cannot do it for you:
#
#   ssh -MNf -S ~/.ssh/mule/build.sock -o ControlPersist=8h -o StreamLocalBindUnlink=yes -o ServerAliveInterval=5 -o ServerAliveCountMax=3 build
";

/// Write [`TEMPLATE`] to `path` unless something is already there.
///
/// Returns whether it created the file. Uses `create_new`, so a race with
/// another mule process cannot clobber a real config.
pub fn seed(path: &Path) -> Result<bool> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("creating {}", parent.display()))?;
    }
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
    {
        Ok(mut file) => {
            use std::io::Write;
            file.write_all(TEMPLATE.as_bytes())
                .with_context(|| format!("writing {}", path.display()))?;
            Ok(true)
        }
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
        Err(e) => Err(e).with_context(|| format!("creating {}", path.display())),
    }
}

/// The private handoff from a plugin launcher's environment to its carrier.
pub const LEASE_CONFIG_ENV: &str = "MULE_LEASE_CONFIG";

impl Host {
    /// A view can outlive the plugin session that issued its command. Give it
    /// only its resolved host, not a reopen of the original config, a path to
    /// the plugin's temporary copy, or the raw file with other hosts/comments.
    pub fn lease_snapshot(&self) -> Result<String> {
        let socket = std::path::absolute(&self.socket)?;
        let host = RawHost {
            target: Some(self.target.clone()),
            socket: Some(socket.to_str().context("socket path is not UTF-8")?.into()),
            tmux_socket: Some(self.tmux_socket.clone()),
            max_running: Some(self.max_running),
            default_cwd: self.default_cwd.clone(),
            keep_days: Some(self.keep_days),
            max_log_bytes: Some(self.max_log_bytes),
            max_job_secs: Some(self.max_job_secs),
        };
        Ok(toml::to_string(&RawConfig {
            hosts: [(self.name.clone(), host)].into(),
        })?)
    }
}

pub fn default_path() -> Result<PathBuf> {
    let dirs =
        directories::BaseDirs::new().ok_or_else(|| anyhow!("cannot locate a home directory"))?;
    // `config_dir()` is `~/Library/Application Support` on macOS, which is not
    // where a hand-edited dotfile belongs. mule is a terminal tool, so it uses
    // the XDG layout on every platform and stays greppable.
    let base = std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| dirs.home_dir().join(".config"));
    Ok(base.join("mule").join("config.toml"))
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        Self::read(path, Self::parse)
    }

    fn read(path: &Path, parse: fn(&str) -> Result<Self>) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("reading config {}", path.display()))?;
        let mut cfg = parse(&text).with_context(|| format!("in config {}", path.display()))?;
        cfg.source = Some(path.to_path_buf());
        Ok(cfg)
    }

    pub fn parse(text: &str) -> Result<Self> {
        // Zero hosts is a valid config (a template with every block commented
        // out); host-targeting verbs fail later in `host()`.
        let raw: RawConfig = toml::from_str(text)?;
        Self::resolve(raw)
    }

    fn resolve(raw: RawConfig) -> Result<Self> {
        let hosts = raw
            .hosts
            .into_iter()
            .map(|(name, h)| {
                // The section name is not just a label: it is appended to
                // `{host}.lock` under the state dir and to the default
                // `~/.ssh/mule/{host}.sock`. TOML allows a quoted key, so
                // without this a name is arbitrary text reaching two paths.
                // Measured: `[hosts."../../../../tmp/mule-escape"]` parsed and
                // produced a socket outside the directory mule owns, and a `/`
                // nests the lock somewhere `create_dir_all` may not reach --
                // which lets two hosts share one lock and silently breaks the
                // per-host serialisation the fairness gate depends on.
                if !is_filename_component(&name) {
                    bail!(
                        "invalid host name {name:?}; use letters, digits, dot, \
                         dash or underscore, and not `.` or `..`"
                    );
                }
                let tmux_socket = h
                    .tmux_socket
                    .unwrap_or_else(|| DEFAULT_TMUX_SOCKET.to_string());
                // Interpolated unquoted into every remote script: shell syntax
                // here would be command injection from a config file.
                if !is_filename_component(&tmux_socket) {
                    bail!(
                        "host {name:?}: invalid tmux_socket {tmux_socket:?}; \
                         use letters, digits, dot, dash or underscore"
                    );
                }
                let socket = match h.socket {
                    Some(s) => expand_tilde(&s)?,
                    None => expand_tilde(&format!("~/.ssh/mule/{name}.sock"))?,
                };
                Ok(Host {
                    target: h.target.unwrap_or_else(|| name.clone()),
                    socket,
                    tmux_socket,
                    max_running: h.max_running.unwrap_or(DEFAULT_MAX_RUNNING),
                    default_cwd: h.default_cwd,
                    keep_days: h.keep_days.unwrap_or(DEFAULT_KEEP_DAYS),
                    max_log_bytes: h.max_log_bytes.unwrap_or(DEFAULT_MAX_LOG_BYTES),
                    max_job_secs: h.max_job_secs.unwrap_or(DEFAULT_MAX_JOB_SECS),
                    name,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            hosts,
            source: None,
        })
    }

    pub fn hosts(&self) -> &[Host] {
        &self.hosts
    }

    /// Resolve `--host`. `None` is the single configured host, or an error that
    /// names the choices — the fix is one flag away, so the user should never
    /// have to open the config to learn the names.
    pub fn host(&self, name: Option<&str>) -> Result<&Host> {
        let names = || {
            self.hosts
                .iter()
                .map(|h| h.name.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        };
        if self.hosts.is_empty() {
            const FIX: &str = "uncomment a block, or add:\n\n    [hosts.dev]\n    target = \"dev\"";
            let where_prefix = match &self.source {
                Some(path) => format!("in config {}: ", path.display()),
                None => String::new(),
            };
            return Err(match name {
                Some(n) => {
                    anyhow!("{where_prefix}unknown host {n:?}; no hosts configured\n  {FIX}")
                }
                None => anyhow!("{where_prefix}no hosts configured\n  {FIX}"),
            });
        }
        match name {
            Some(n) => self
                .hosts
                .iter()
                .find(|h| h.name == n)
                .ok_or_else(|| anyhow!("unknown host {n:?}; configured: {}", names())),
            None if self.hosts.len() == 1 => Ok(&self.hosts[0]),
            None => Err(anyhow!(
                "several hosts configured; pass --host <name>: {}",
                names()
            )),
        }
    }
}
