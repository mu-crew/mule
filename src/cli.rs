//! The command surface.

use std::collections::VecDeque;
use std::io::Write;

use anyhow::{Context, Result};
use clap::{ArgAction, Args, CommandFactory, Parser, Subcommand};
use serde::Serialize;

use crate::config::{Config, Host};
use crate::dispatch_warn::{DispatchWarning, dispatch_warnings};
use crate::errors::{EXIT_NO_MASTER, MuleError};
use crate::probe::{State, probe};
use crate::transport::{Ssh, Transport};

#[derive(Serialize)]
struct JsonItems<T> {
    items: T,
    count: usize,
}

#[derive(Serialize)]
struct HostListJson<'a> {
    name: &'a str,
    target: &'a str,
    socket: String,
    master: bool,
}

#[derive(Serialize)]
struct HostInfoJson<'a> {
    name: &'a str,
    target: &'a str,
    master: bool,
    os: &'a str,
    arch: &'a str,
    cores: Option<u64>,
    ram_gb: Option<u64>,
    /// Whether the remote shell can run `tmux`: null when the master is down
    /// (nothing was asked).
    tmux: Option<bool>,
    gpu: &'a str,
    socket: String,
    remedy: &'a str,
    /// Why probing this host failed after its master answered `-O check`.
    /// Absent when the probe succeeded or the master was down.
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<&'a str>,
}

#[derive(Serialize)]
struct JobJson<'a> {
    id: &'a str,
    host: &'a str,
    state: &'static str,
    rc: Option<i32>,
    age_secs: u64,
    runtime_secs: Option<u64>,
    cmd: &'a str,
    /// The caller key (`run --key`). Absent, not null, for a job dispatched
    /// without one, so an unkeyed row is byte-identical to what it was before
    /// keys existed.
    #[serde(skip_serializing_if = "Option::is_none")]
    key: Option<&'a str>,
    /// Why the state is `unknown`: an artifact that exists but would not
    /// read. Absent otherwise.
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<&'a str>,
}

/// `poll --json`: one of five states, always exit 0 (no master is still 3).
///
/// `missing` is proven the way `rm` proves a stop (no state dir, no session);
/// `unknown` is everything that could not be proven, with `reason`. A caller
/// that must never mistake "cannot tell" for "gone" -- mu reconciling a job
/// after a crash -- gets each as an answer to switch on, instead of exit 1,
/// which also meant a refused session or a dropped probe.
#[derive(Serialize, Default)]
struct PollJson {
    state: &'static str,
    rc: Option<i32>,
    runtime_secs: Option<u64>,
    log_size: Option<u64>,
    /// `done` only: whether the log pipeline finalized. `rc` is written by the
    /// left end of the log pipeline, so it can land while a process the command
    /// left behind still writes the log and before the `truncated` marker
    /// exists. Only `drained: true` says the log and that marker are final --
    /// exec waits on the same gap, and Pi's bash showed a capped job as
    /// uncapped with an empty log without it. It is the pipeline's own
    /// `drained` marker, not the session's absence: a `kill` in that gap ends
    /// the session with the pipeline cut, and Pi showed the capped prefix as a
    /// whole rc-0 result.
    #[serde(skip_serializing_if = "Option::is_none")]
    drained: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

#[derive(Serialize)]
struct UnreachableJson<'a> {
    host: &'a str,
    /// Machine-readable cause: `"no_master"` (down control master) or
    /// `"failed"` (master answered `-O check`, then listing failed).
    kind: &'static str,
    why: &'a str,
    remedy: &'a str,
}

#[derive(Serialize)]
struct JobsJson<'a> {
    items: Vec<JobJson<'a>>,
    unreachable: Vec<UnreachableJson<'a>>,
}

#[derive(Parser, Debug)]
#[command(
    name = "mule",
    // From Cargo.toml, so `mule --version` cannot drift from the published
    // crate. A released binary that cannot say which version it is makes a bug
    // report unactionable.
    version,
    about = "Fire remote jobs down a private ssh channel nothing else can take.",
    long_about = "\
Hand mule a command, get an id back, then poll, wait or tail against that id.
You never see ssh, never see tmux, and never hold a connection.

mule uses its OWN ssh ControlPath, so it cannot contend with git fetch, rsync or
anything else on the default socket. The mule channel is never lent to local
commands like rsync or git fetch.

Operational facts:

  * mule does NOT open the ssh master. `ssh -MNf` needs a TTY for a hardware
    token and cannot prompt from a background call. This costs one token tap per
    ControlPersist window.

    Exit 3 means the master is missing, and it needs a HUMAN: someone may have
    to touch a hardware key. If you are an agent or a script, STOP and ask the
    operator to run the printed command. Do not retry, do not run `ssh -MNf`
    yourself, and do not fall back to `ssh host command` -- that holds a session
    channel for the whole job, which is the failure mule exists to remove.
  * jobs run in a NON-login, NON-interactive shell, so login profiles do not
    run. Bash still sources ~/.bashrc over ssh, so a PATH set there does reach
    a job; ~/.bash_profile does not run, so a version manager's `activate` has
    not happened. Put its shims dir on PATH in ~/.bashrc, or source what you
    need in the command: mule run 'source ~/.zshrc && npm test'.
  * stdout and stderr are merged into one log, in the order the job wrote them;
    redirect inside your command to separate them.
  * poll and wait print NO job output; `mule tail <id>` is the output verb.
  * do NOT pipe your command into head or tail. `rc` becomes the pipe's, so a
    failed build reports 0 and every `&&` after it proceeds. mule already
    shapes the output for you: `mule tail <id> -n 3` instead of `| tail -3`.

Exit status:
  0   mule operation or job succeeded; poll --json answers every job state,
      unknown and missing included, with 0
  3   no ssh control master
  4   timed out waiting
  5   orphaned job (run --lease too)
  6   connection dropped while waiting
  7   exec only: output incomplete -- truncated at max_log_bytes, a process
      still holds the job's stdout, or the job's session ended before its log
      was written out; what was printed is partial
  8   only with --strict-codes: the command's 3, or its own 8 (ambiguous; 3 is
      always mule's handback)
  9   init only: mu is installed but plugin registration could not be completed
  129/130/143  exec and run --lease after SIGHUP/SIGINT/SIGTERM (not proof of cleanup)
  <n> wait/--wait/--lease return the job's own exit code; exec returns the
      command's; run --lease exits 3 only at startup"
)]
pub struct Cli {
    /// Config file (default: ~/.config/mule/config.toml)
    #[arg(long, global = true, value_name = "PATH")]
    pub config: Option<std::path::PathBuf>,

    #[arg(long, global = true, hide = true, conflicts_with = "config")]
    lease_config_env: bool,

    /// Suppress next-step hints on stderr. Warnings are still printed.
    ///
    /// A hint is convenience; a warning is correctness. They do not share a
    /// switch, because the caller most likely to pass `--quiet` is the one
    /// wanting a clean id -- and silencing their safety net at the same time
    /// is the opposite of what they asked for.
    #[arg(long, global = true)]
    pub quiet: bool,

    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Args, Debug)]
pub struct HostArg {
    /// Which configured host. Optional when exactly one is configured.
    #[arg(long, value_name = "H")]
    pub host: Option<String>,
}

#[derive(Subcommand, Debug)]
pub enum Commands {
    /// Set up the config, print master commands and register the plugin if mu is installed
    Init {
        /// Replace a differing mule registration in mu (e.g. migrating from npm/cargo to Nix)
        #[arg(long)]
        replace: bool,
    },
    /// Dispatch a command and print its job id
    Run {
        #[command(flatten)]
        host: HostArg,
        /// Directory to run in (default: the host's default_cwd, else $HOME)
        #[arg(long, value_name = "D")]
        cwd: Option<String>,
        /// Kill the remote job after S seconds (0 means unbounded)
        #[arg(long, value_name = "S")]
        max_secs: Option<u64>,
        /// Do not mark the job as a managed agent or forward MU_WORKSTREAM
        #[arg(long)]
        human: bool,
        /// Run an interactive/full-screen program on the remote tmux pane PTY
        ///
        /// Use this for `pi`, editors, REPLs, and other programs you plan
        /// to view or control through murmur/mu. Without --tui, mule pipes the
        /// command's output into its log artifact, so attaching reaches the
        /// right pane but there is no live TUI to render. After dispatch, mule
        /// prints pasteable screen, murmur jump, mu attach, and cleanup commands.
        #[arg(long, conflicts_with_all = ["wait", "no_tail"])]
        tui: bool,
        /// Hold the job for its life: name it in --job-file, forward sockets, exit with it
        ///
        /// For a local pane whose life must be the job's (a mu remote worker).
        /// Implies --tui. The id is written to --job-file (one line, 0600,
        /// atomic) BEFORE dispatch, so the job can always be stopped with
        /// `mule rm <id>`. Each --forward-unix is forwarded over mule's master
        /// and re-armed when it drifts. The lease mirrors the remote screen for
        /// 30s after the first forward, then prints it on state changes.
        ///
        /// Exits with the job's code when it ends; 1 if the job is missing; 5
        /// if orphaned; 3 only at startup (no master). A master that goes away
        /// later does NOT end the lease: it prints the command a human must run
        /// and keeps holding. SIGHUP/SIGINT/SIGTERM hand cleanup to a detached
        /// `mule rm` and exit 129/130/143, without proving removal. The child
        /// retries for up to 10 minutes and records failure in F.<id>.stop-failed.
        #[arg(long, requires = "job_file", conflicts_with_all = ["wait", "no_tail"])]
        lease: bool,
        /// With --lease: file the job id is written to before dispatch
        #[arg(long, value_name = "F", requires = "lease")]
        job_file: Option<std::path::PathBuf>,
        /// With --lease: hold a job that is already running instead of starting one
        ///
        /// For a new carrier pane after the old one died (mu's `agent
        /// reattach`). Exits 3 with no master, 1 if the job is not running or
        /// --job-file names another job, before holding or changing anything.
        /// The job file is written only if missing, never replaced. It then
        /// holds and handles signals like a lease. An old carrier's retrying
        /// cleanup is fenced off.
        #[arg(
            long,
            value_name = "ID",
            requires_all = ["lease", "job_file"],
            conflicts_with_all = ["cwd", "max_secs", "human", "cmd"]
        )]
        attach: Option<crate::wrapper::JobId>,
        /// Idempotency key: if a job with key K exists, print its id and start nothing
        ///
        /// For a caller that must survive its own crash without starting a
        /// job twice. K is stored as the job's `key` file and listed by
        /// `ls --json` (`--key-prefix` finds it); the id is still generated.
        /// The check and the start are one locked round trip. An ordinary job
        /// keeps its key until `rm`: a finished job's key returns that
        /// job, not a new one. With --lease, a job found by its key is held
        /// as `--attach` would hold it, whatever its state, and --job-file
        /// names it. K is 1-128 characters of A-Z a-z 0-9 . _ -.
        #[arg(long, value_name = "K", conflicts_with = "attach")]
        key: Option<crate::key::JobKey>,
        /// With --key: allow pruning the finished job and its key after 24 hours
        #[arg(long, requires = "key", conflicts_with = "lease")]
        expire_key: bool,
        /// With --lease: LOCAL:REMOTE unix sockets to forward; repeatable
        #[arg(long, value_name = "LOCAL:REMOTE", requires = "lease")]
        forward_unix: Vec<String>,
        /// Block locally until the job finishes; unlike --max-secs, this does not kill it
        #[arg(long, conflicts_with_all = ["tui", "lease"])]
        wait: bool,
        /// With --wait: report the command's own exit 3 as 8; see `exec --strict-codes`
        #[arg(long, requires = "wait")]
        strict_codes: bool,
        /// With --wait: print the log once at the end instead of streaming
        #[arg(long, requires = "wait", conflicts_with = "tui")]
        no_tail: bool,
        /// The command to run.
        ///
        /// Everything after the first word is part of the command, so mule's
        /// own flags go BEFORE it: `mule run --wait ls`, not
        /// `mule run ls --wait`. Use `--` when the command takes flags mule
        /// also has: `mule run -- other-tool --quiet`.
        ///
        /// stdout and stderr are merged into one log, in the order the job
        /// wrote them; redirect inside your command to separate them.
        ///
        /// Do NOT pipe the command into head or tail to keep the log small.
        /// `rc` becomes the pipe's -- measured: `sh -c 'echo x; exit 1' |
        /// tail -3` exits 0 -- so a failed job reports success and any `&&`
        /// after it runs anyway, and `rc` is the artifact mule's whole design
        /// rests on. Let the job be the work and let mule shape the output:
        /// `mule tail <id> -n 3`, or plain `mule tail <id>`, which already
        /// caps the read at 64KB. If your remote sh supports it,
        /// `set -o pipefail` keeps a genuine pipeline honest; it is not
        /// portable POSIX, so mule does not add it for you -- the command is
        /// yours.
        #[arg(trailing_var_arg = true, required_unless_present = "attach")]
        cmd: Vec<String>,
    },
    /// Print state, but no job output; prints nothing from the job; use mule tail <id>
    ///
    /// What `mule tail` gives you is one log: stdout and stderr are merged into
    /// one log, in the order the job wrote them; redirect inside your command
    /// to separate them.
    Poll {
        id: crate::wrapper::JobId,
        #[command(flatten)]
        host: HostArg,
        /// One JSON object, exit 0 for every state: running, done, orphan,
        /// missing (no state and no session, proven) or unknown (with a
        /// reason: mule could not tell; never read it as gone). Exit 3 is
        /// still no master.
        #[arg(long)]
        json: bool,
    },
    #[command(hide = true)]
    JobBatch {
        #[command(flatten)]
        host: HostArg,
        #[arg(value_enum)]
        operation: JobRead,
        #[arg(required = true, num_args = 1..=32)]
        ids: Vec<crate::wrapper::JobId>,
    },
    /// Block until done; prints nothing; use mule tail <id>
    ///
    /// What `mule tail` gives you is one log: stdout and stderr are merged into
    /// one log, in the order the job wrote them; redirect inside your command
    /// to separate them.
    Wait {
        id: crate::wrapper::JobId,
        #[command(flatten)]
        host: HostArg,
        /// Stop waiting locally after S seconds; the remote job keeps running
        #[arg(long, value_name = "S")]
        timeout: Option<u64>,
        /// Report a command's own exit 3 as 8, so 3 only ever means no master
        ///
        /// Opt-in. Without it a command's 3 and mule's handback are both 3.
        /// The original code is the first stderr line: `mule: command exited
        /// 3 (remapped to 8)`. Other codes are untouched.
        #[arg(long)]
        strict_codes: bool,
    },
    /// Print ordinary output, or a TUI job's current/final readable screen
    ///
    /// Use --transcript to read a TUI's raw terminal bytes. For ordinary jobs,
    /// stdout and stderr are merged into one log, in the order the job wrote
    /// them; redirect inside your command to separate them.
    Tail {
        /// The job whose log to print.
        id: crate::wrapper::JobId,
        #[command(flatten)]
        host: HostArg,
        /// Follow until the job finishes (TUI jobs must be viewed or attached instead)
        #[arg(short, long, conflicts_with = "transcript")]
        follow: bool,
        /// For a TUI job, print its raw terminal transcript instead of its screen
        #[arg(long, conflicts_with = "follow")]
        transcript: bool,
        /// Print the whole log instead of the last 64KB
        #[arg(long, conflicts_with_all = ["lines", "follow"])]
        all: bool,
        /// Print the last N lines instead of the last 64KB
        #[arg(short = 'n', value_name = "LINES", conflicts_with_all = ["all", "follow"])]
        lines: Option<u64>,
    },
    /// List jobs
    ///
    /// The human table collapses whitespace and truncates commands to keep one
    /// job on one scannable line. Use --full to read a long command, --json for
    /// the machine surface.
    Ls {
        #[command(flatten)]
        host: HostArg,
        /// Include finished jobs older than the default 24-hour window
        #[arg(long, conflicts_with = "running")]
        all: bool,
        /// Show only jobs whose remote tmux session is still alive
        ///
        /// Orphans are excluded: they have no rc, but their process is gone and
        /// no result will ever arrive. `--running` means work is running, not
        /// merely "not finished".
        #[arg(long, conflicts_with = "all")]
        running: bool,
        /// Emit machine-readable rows with complete, unmodified commands
        #[arg(long)]
        json: bool,
        /// Print each command in full instead of truncating it to fit one line
        ///
        /// The table shortens a long command so one job stays one scannable
        /// row. This prints the whole thing, for reading rather than
        /// scanning; `--json` remains the machine surface.
        #[arg(long, conflicts_with = "json")]
        full: bool,
        /// Only jobs whose key (`run --key`) starts with P, at any age
        ///
        /// For a caller looking up the jobs it started: the 24-hour window
        /// does not apply, because a lookup that missed an old finished job
        /// would start it again. A host listed under `unreachable` was not
        /// searched, so "not found" there means "cannot tell".
        #[arg(long, value_name = "P")]
        key_prefix: Option<crate::key::KeyPrefix>,
    },
    // The plugin needs exact lookup including claims made before the handle
    // file was published. No listing of commands (or prefix collisions).
    #[command(hide = true)]
    Lookup {
        #[command(flatten)]
        host: HostArg,
        /// Return one JSON result per requested key, in argument order.
        #[arg(long)]
        batch: bool,
        #[arg(required = true, num_args = 1..=64)]
        keys: Vec<crate::key::JobKey>,
    },
    /// Kill a running job
    Kill {
        id: crate::wrapper::JobId,
        #[command(flatten)]
        host: HostArg,
        /// Drop the job's state directory too, in the same round trip
        ///
        /// `kill` then `rm` is the common pair -- ending a job you did not
        /// mean to start usually means discarding its output as well. Doing
        /// both here costs one ssh call instead of two on a capped channel.
        #[arg(long)]
        rm: bool,
    },
    /// Stop a job and drop its state directory; exit 0 proves both
    Rm {
        /// The job to remove: exactly one, or one or more with --done. Omit with --all.
        ids: Vec<crate::wrapper::JobId>,
        /// Remove every FINISHED job, ignoring keep_days.
        ///
        /// Running jobs and orphans are kept: `--all` never stops work, and an
        /// orphan is evidence rather than mud. Use `mule rm <id>` or `mule kill`
        /// to end a named job.
        #[arg(long, conflicts_with = "ids")]
        all: bool,
        /// Best-effort removal of the listed jobs that are provably finished
        ///
        /// One round trip for any number of ids. A job goes only if its `rc`
        /// is a readable number, it has no `pending`, and neither `mule-<id>`
        /// nor `watch-<id>` is live; anything else (missing, running, pending,
        /// orphaned, unreadable) is skipped silently and never killed. Prints
        /// the ids removed. Exit 3 without a master, 1 if the jobs root or the
        /// session list cannot be verified (nothing deleted), else 0 -- unlike
        /// `rm <id>`, exit 0 does not prove every id is gone.
        #[arg(
            long,
            conflicts_with_all = ["all", "retry_for", "fence_gen", "owner", "failed_file"]
        )]
        done: bool,
        /// Retry for up to SECS (monotonic) until the job is proven gone
        ///
        /// For a lease's detached signal-path stop. A missing master is waited
        /// for (lock-free `-O check` every 5s, never opened); a failed `rm` is
        /// retried after 5, 10, 20, then every 30s. The deadline is soft: no
        /// attempt starts after it, but one in flight is not cut short. Without it, one attempt.
        #[arg(long, value_name = "SECS", conflicts_with = "all")]
        retry_for: Option<u64>,
        /// Stop only while the job's stop fence is at generation N
        ///
        /// A different generation means the job was reattached since this
        /// stop began: exit 0 at once, with nothing removed or recorded.
        #[arg(long, value_name = "N", requires = "retry_for", conflicts_with = "all")]
        fence_gen: Option<u64>,
        /// Stop only the job this token was dispatched under
        ///
        /// For a stop no user named the job to: ids are short, and the one it
        /// was given may be another job's. Exit 0 then, with nothing removed.
        #[arg(long, value_name = "TOKEN", conflicts_with = "all")]
        owner: Option<crate::wrapper::Token>,
        /// On giving up, write a one-line record here; on success, remove it
        #[arg(
            long,
            value_name = "PATH",
            requires = "retry_for",
            conflicts_with = "all"
        )]
        failed_file: Option<std::path::PathBuf>,
        #[command(flatten)]
        host: HostArg,
    },
    /// Run a command and wait: `ssh host cmd` over mule's private connection
    ///
    /// For a caller that needs a synchronous answer and must not hold the
    /// default master. The command is a normal detached job, polled every
    /// 100ms-1s; its stdout goes to stdout and its stderr to stderr, after it
    /// ends, and the job is removed. No id is printed and mule stays quiet on
    /// stderr, so stderr is the command's plus mule's fatal errors.
    ///
    /// Exits with the command's own code. Exit 7 means the output is
    /// incomplete -- truncated at max_log_bytes, a process the command left
    /// behind still holds the job's stdout, or the job's session ended before
    /// its log was written out -- so never parse it as complete.
    /// Exit 1 names a job that could not be removed (never the command's code). Exit 3 means
    /// no master: stop and ask a human. On SIGHUP/SIGINT/SIGTERM, exec hands
    /// cleanup to a detached `mule rm`; the exit does not prove removal.
    ///
    /// For control-sized output: the whole log comes back in one locked read.
    /// Flags go before the command, or after `--`.
    Exec {
        #[command(flatten)]
        host: HostArg,
        /// Directory to run in (default: the host's default_cwd, else $HOME)
        #[arg(long, value_name = "D")]
        cwd: Option<String>,
        /// Kill the remote command after S seconds (0 means unbounded); exits 124
        #[arg(long, value_name = "S")]
        max_secs: Option<u64>,
        /// On a signal, attempt cleanup in-process, never in a detached child
        ///
        /// For a caller that cancels by signalling exec's process group and
        /// then kills the group after a grace: everything mule starts stays in
        /// that group, so nothing outlives the kill. One `rm` attempt runs
        /// in-process before the exit; it can outlast the caller's grace (it
        /// queues on the ticket lock) or fail; the exit is not proof. Without
        /// this flag a detached, retrying `rm` survives the group.
        #[arg(long)]
        no_detach: bool,
        /// Report a command's own exit 3 as 8, so 3 only ever means no master
        ///
        /// Opt-in. Without it a command's 3 and mule's handback are both 3.
        /// The original code is the first stderr line: `mule: command exited
        /// 3 (remapped to 8)`. Other codes are untouched.
        #[arg(long)]
        strict_codes: bool,
        /// The command: one shell string, or an argv (quoted for you)
        #[arg(trailing_var_arg = true, required = true)]
        cmd: Vec<String>,
    },
    /// Bounded file ops (read, stat, write) for one caller over stdio
    ///
    /// JSON lines in, JSON lines out; one locked round trip per batch, every
    /// op under a hard 1s remote timeout. A child of its caller, not a
    /// daemon: it exits when stdin closes. No commands: those belong in `run`
    /// or `exec`. See docs/usage.md for the protocol.
    #[cfg(feature = "serve")]
    Serve {
        #[command(flatten)]
        host: HostArg,
        /// Speak JSON lines on stdin/stdout (the only mode)
        #[arg(long, required = true)]
        stdio: bool,
    },
    /// Forward a local unix socket to a remote one over mule's master
    ///
    /// For control-sized traffic only (a ctl socket, RPC). A forward is a
    /// channel on mule's connection, not a session, so it never takes the
    /// one MaxSessions slot. Unix sockets only: TCP and bulk forwards would
    /// share the connection with every poll, which mule rejects.
    ///
    /// Verified by connect(LOCAL), not by ssh's exit code, which proves
    /// nothing. Exit 3 means the master's forward table is wedged and a human
    /// must restart the master; stop and ask, do not retry.
    Forward {
        #[command(flatten)]
        host: HostArg,
        /// LOCAL:REMOTE socket paths; repeatable. Neither path may contain ':'
        #[arg(long = "unix", value_name = "LOCAL:REMOTE", required = true)]
        unix: Vec<String>,
    },
    /// Undo `mule forward`: cancel, unlink LOCAL, forget the record
    ///
    /// Idempotent, and works with no master.
    Unforward {
        #[command(flatten)]
        host: HostArg,
        /// LOCAL:REMOTE socket paths; repeatable
        #[arg(long = "unix", value_name = "LOCAL:REMOTE", required = true)]
        unix: Vec<String>,
    },
    /// Inspect configured hosts
    #[command(subcommand)]
    Host(HostCmd),
}

#[derive(Subcommand, Debug)]
pub enum HostCmd {
    /// List configured hosts and whether each has a control master
    List {
        #[arg(long)]
        json: bool,
    },
    /// Probe host OS, architecture, cores, memory, and GPU
    Info {
        /// Probe only this configured host
        #[arg(long, value_name = "H")]
        host: Option<String>,
        /// Emit every capability as machine-readable JSON
        #[arg(long)]
        json: bool,
    },
}

pub fn load_config(path: Option<&std::path::Path>) -> Result<Config> {
    // An explicit --config is the user asserting the file exists; a missing one
    // is their typo to see, not ours to paper over with a template.
    if let Some(p) = path {
        return Config::load(p);
    }

    let default = crate::config::default_path()?;
    if !default.exists() {
        // First run. A bare "No such file or directory" is a dead end: it names
        // a path but not what belongs in it. Seed a commented template so the
        // next step is to edit a file that already exists.
        crate::config::seed(&default)?;
        anyhow::bail!(
            "no hosts configured yet\n  \
             wrote a template to {}\n  \
             edit it to name a host, then run `mule host list`",
            default.display()
        );
    }
    Config::load(&default)
}

const EMPTY_ITEMS_JSON: &str = r#"{"count":0,"items":[]}"#;

/// `mule host list`.
///
/// A down master is *information* for this verb, not an error: "which of my
/// hosts can I use right now" is the question being asked, so it prints the
/// state and exits 0. Every other verb treats a down master as exit 3.
pub fn host_list(cfg: &Config, t: &(dyn Transport + Sync), json: bool) -> Result<()> {
    if cfg.hosts().is_empty() {
        if json {
            writeln!(std::io::stdout().lock(), "{EMPTY_ITEMS_JSON}")?;
        }
        return Ok(());
    }
    // In parallel: a wedged master holds its check for the full 2s timeout.
    let hosts: Vec<&Host> = cfg.hosts().iter().collect();
    let up = crate::jobs::visit_hosts(&hosts, |host| t.master_alive(host));
    let rows: Vec<(&Host, bool)> = hosts.into_iter().zip(up).collect();

    if json {
        // JSON is an agent-facing contract. Typed serialization makes escaping
        // mandatory instead of a convention each new field can forget.
        let items = rows
            .iter()
            .map(|(host, master)| HostListJson {
                name: &host.name,
                target: &host.target,
                socket: host.socket.to_string_lossy().into_owned(),
                master: *master,
            })
            .collect::<Vec<_>>();
        writeln!(
            std::io::stdout().lock(),
            "{}",
            serde_json::to_string(&JsonItems {
                count: items.len(),
                items,
            })?
        )?;
        return Ok(());
    }

    print_table(
        &["NAME", "MASTER", "TARGET", "SOCKET"],
        &rows
            .iter()
            .map(|(h, up)| {
                vec![
                    h.name.clone(),
                    if *up { "up" } else { "down" }.to_string(),
                    h.target.clone(),
                    h.socket.display().to_string(),
                ]
            })
            .collect::<Vec<_>>(),
    );
    if rows.iter().any(|(_, up)| !up) {
        let _ = writeln!(
            std::io::stderr(),
            "\nsome hosts have no control master. mule cannot open one \
             (ssh -MNf needs a TTY for a hardware token).\n\
             A human may need to tap a key; ask rather than retrying:"
        );
        for (h, up) in &rows {
            if !up {
                // Rendered by the same code every other verb uses, so the
                // socket directory is prepared here too: ssh cannot create it
                // and the printed command fails without it, after the 2FA
                // prompt.
                let _ = writeln!(std::io::stderr(), "  {}", crate::errors::master_command(h));
            }
        }
    }
    Ok(())
}

#[derive(Debug)]
struct HostInfo<'a> {
    host: &'a Host,
    master: bool,
    os: String,
    arch: String,
    cores: Option<u64>,
    ram_gb: Option<u64>,
    tmux: Option<bool>,
    gpu: String,
    remedy: Option<String>,
    error: Option<String>,
}

impl<'a> HostInfo<'a> {
    fn down(host: &'a Host) -> Self {
        Self {
            host,
            master: false,
            os: "unknown".into(),
            arch: "unknown".into(),
            cores: None,
            ram_gb: None,
            tmux: None,
            gpu: "unknown".into(),
            remedy: Some(crate::errors::master_command(host)),
            error: None,
        }
    }

    fn failed(host: &'a Host, error: String, remedy: Option<String>) -> Self {
        Self {
            host,
            master: true,
            os: "unknown".into(),
            arch: "unknown".into(),
            cores: None,
            ram_gb: None,
            tmux: None,
            gpu: "unknown".into(),
            remedy,
            error: Some(error),
        }
    }
}

fn probe_host<'a>(t: &dyn Transport, host: &'a Host) -> Result<HostInfo<'a>> {
    let output = t.run(host, host_info_script())?;
    if output.code != 0 {
        anyhow::bail!(
            "probing host {} failed: {}",
            host.name,
            output.stderr.trim()
        );
    }
    Ok(parse_host_info(host, &output.text()))
}

fn collect_host_info<'a>(
    cfg: &'a Config,
    t: &dyn Transport,
    host_filter: Option<&str>,
) -> Result<Vec<HostInfo<'a>>> {
    let hosts: Vec<&Host> = match host_filter {
        Some(name) => vec![cfg.host(Some(name))?],
        None => cfg.hosts().iter().collect(),
    };
    let mut rows = Vec::with_capacity(hosts.len());
    for host in hosts {
        if !t.master_alive(host) {
            rows.push(HostInfo::down(host));
            continue;
        }
        match probe_host(t, host) {
            Ok(info) => rows.push(info),
            Err(err) => {
                if !t.master_alive(host) {
                    rows.push(HostInfo::down(host));
                } else {
                    let (why, remedy) = crate::errors::split_error(&err);
                    rows.push(HostInfo::failed(host, why, remedy));
                }
            }
        }
    }
    Ok(rows)
}

fn render_host_info(
    rows: &[HostInfo<'_>],
    json: bool,
    out: &mut impl Write,
    err_out: &mut impl Write,
) -> Result<i32> {
    for row in rows {
        if !row.master {
            let _ = writeln!(
                err_out,
                "{}: unreachable (no control master)",
                row.host.name
            );
            if let Some(remedy) = &row.remedy {
                let _ = writeln!(err_out, "  {remedy}");
                let _ = writeln!(
                    err_out,
                    "  a human may need to tap a hardware key; ask rather than retrying"
                );
            }
        } else if let Some(err) = &row.error {
            let _ = writeln!(err_out, "{}: probe failed ({err})", row.host.name);
            if let Some(remedy) = &row.remedy {
                let _ = writeln!(err_out, "  {remedy}");
            }
        }
    }

    let failed = rows.iter().filter(|row| row.error.is_some()).count();
    // If every queried host failed post-check (including a single `--host H`),
    // print nothing to stdout and exit 1 so callers like `mu-plugin-mule` see a
    // clean refusal rather than a partial row.
    if failed > 0 && failed == rows.len() {
        return Ok(1);
    }

    if json {
        let items = rows
            .iter()
            .map(|row| HostInfoJson {
                name: &row.host.name,
                target: &row.host.target,
                master: row.master,
                os: &row.os,
                arch: &row.arch,
                cores: row.cores,
                ram_gb: row.ram_gb,
                tmux: row.tmux,
                gpu: &row.gpu,
                socket: row.host.socket.to_string_lossy().into_owned(),
                remedy: row.remedy.as_deref().unwrap_or(""),
                error: row.error.as_deref(),
            })
            .collect::<Vec<_>>();
        writeln!(
            out,
            "{}",
            serde_json::to_string(&JsonItems {
                count: items.len(),
                items,
            })?
        )?;
        return Ok(if failed > 0 { 1 } else { 0 });
    }

    write_table(
        out,
        &[
            "NAME", "MASTER", "OS", "ARCH", "CORES", "RAM", "GPU", "TARGET",
        ],
        &rows
            .iter()
            .map(|row| {
                vec![
                    row.host.name.clone(),
                    if row.master { "up" } else { "down" }.to_string(),
                    row.os.clone(),
                    row.arch.clone(),
                    row.cores
                        .map_or_else(|| "unknown".into(), |n| n.to_string()),
                    row.ram_gb
                        .map_or_else(|| "unknown".into(), |n| format!("{n}GB")),
                    row.gpu.clone(),
                    row.host.target.clone(),
                ]
            })
            .collect::<Vec<_>>(),
    )?;
    Ok(if failed > 0 { 1 } else { 0 })
}

/// Probe only on explicit `host info`: `host list` is a lock-exempt
/// `ssh -O check`, so adding a session there would make the reachability check
/// contend with jobs. The full probe measured 0.27s and stays one round trip.
fn host_info(
    cfg: &Config,
    t: &dyn Transport,
    host_filter: Option<&str>,
    json: bool,
) -> Result<i32> {
    if cfg.hosts().is_empty() {
        // `Some(name)` fails with "unknown host"; `None` is an empty listing.
        if host_filter.is_some() {
            cfg.host(host_filter)?;
        }
        if json {
            writeln!(std::io::stdout().lock(), "{EMPTY_ITEMS_JSON}")?;
        }
        return Ok(0);
    }
    let rows = collect_host_info(cfg, t, host_filter)?;
    let mut stdout = std::io::stdout().lock();
    let mut stderr = std::io::stderr().lock();
    render_host_info(&rows, json, &mut stdout, &mut stderr)
}

/// One aligned table with a header, for every human-readable listing.
///
/// Every column is padded to its widest cell, header included: a fixed-width
/// header over unpadded rows disagrees about where a column begins as soon as
/// a value is wider than its title, which is every real hostname.
///
/// The last column is never padded, so it can run long without trailing
/// whitespace on every line. Widths count CHARACTERS, not bytes: a command or
/// a hostname can be non-ASCII, and byte widths would misalign it.
fn print_table(head: &[&str], rows: &[Vec<String>]) {
    let mut stdout = std::io::stdout().lock();
    let _ = write_table(&mut stdout, head, rows);
}

fn write_table(out: &mut impl Write, head: &[&str], rows: &[Vec<String>]) -> std::io::Result<()> {
    let mut width: Vec<usize> = head.iter().map(|h| h.chars().count()).collect();
    for row in rows {
        for (w, cell) in width.iter_mut().zip(row) {
            *w = (*w).max(cell.chars().count());
        }
    }

    let render = |cells: &[String]| {
        let last = cells.len().saturating_sub(1);
        let mut line = String::new();
        for (i, cell) in cells.iter().enumerate() {
            if i == last {
                line.push_str(cell);
            } else {
                line.push_str(&format!("{cell:<width$}  ", width = width[i]));
            }
        }
        line
    };

    writeln!(
        out,
        "{}",
        render(&head.iter().map(|h| (*h).to_string()).collect::<Vec<_>>())
    )?;
    for row in rows {
        writeln!(out, "{}", render(row))?;
    }
    Ok(())
}

/// One portable best-effort script. Every platform-specific command falls
/// back, and `command -v` guards nvidia-smi because `missing | awk` succeeds.
fn host_info_script() -> &'static str {
    "os=$(uname -s 2>/dev/null || echo unknown); \
     arch=$(uname -m 2>/dev/null || echo unknown); \
     cores=$(nproc 2>/dev/null || sysctl -n hw.ncpu 2>/dev/null || echo unknown); \
     if [ -r /proc/meminfo ]; then \
       ram=$(awk '/MemTotal/{printf \"%.0f\", $2/1048576}' /proc/meminfo 2>/dev/null); \
     elif command -v sysctl >/dev/null 2>&1; then \
       bytes=$(sysctl -n hw.memsize 2>/dev/null); \
       case $bytes in *[!0-9]*|'') ram=unknown;; *) ram=$((bytes / 1073741824));; esac; \
     else ram=unknown; fi; \
     [ -n \"$ram\" ] || ram=unknown; \
     if tmux -V >/dev/null 2>&1; then tmux=yes; else tmux=no; fi; \
     if command -v nvidia-smi >/dev/null 2>&1; then \
       gpu=$(nvidia-smi --query-gpu=name,memory.total --format=csv,noheader 2>/dev/null | \
             awk 'NR <= 2 { if (NR > 1) printf \"; \"; printf \"%s\", $0 }'); \
     elif command -v system_profiler >/dev/null 2>&1; then \
       gpu=$(system_profiler SPDisplaysDataType 2>/dev/null | \
             awk -F: '/Chipset Model/{sub(/^[[:space:]]*/, \"\", $2); print $2; exit}'); \
     else gpu=none; fi; \
     [ -n \"$gpu\" ] || gpu=none; \
     printf '%s\\t%s\\t%s\\t%s\\t%s\\t%s\\n' \"$os\" \"$arch\" \"$cores\" \"$ram\" \"$tmux\" \"$gpu\""
}

fn parse_host_info<'a>(host: &'a Host, text: &str) -> HostInfo<'a> {
    let mut fields = text.trim_end().splitn(6, '\t');
    let os = fields
        .next()
        .filter(|s| !s.is_empty())
        .unwrap_or("unknown")
        .to_string();
    let arch = fields
        .next()
        .filter(|s| !s.is_empty())
        .unwrap_or("unknown")
        .to_string();
    let cores = fields.next().and_then(|s| s.parse().ok());
    let ram_gb = fields.next().and_then(|s| s.parse().ok());
    // Anything but a plain yes/no (an older reply) is "not asked", never "no".
    let tmux = match fields.next() {
        Some("yes") => Some(true),
        Some("no") => Some(false),
        _ => None,
    };
    let gpu = fields
        .next()
        .filter(|s| !s.is_empty())
        .unwrap_or("unknown")
        .to_string();
    HostInfo {
        host,
        master: true,
        os,
        arch,
        cores,
        ram_gb,
        tmux,
        gpu,
        remedy: None,
        error: None,
    }
}

pub fn poll(t: &dyn Transport, host: &Host, id: &crate::wrapper::JobId, json: bool) -> Result<i32> {
    poll_with_hint(t, host, id, json, true)
}

fn poll_with_hint(
    t: &dyn Transport,
    host: &Host,
    id: &crate::wrapper::JobId,
    json: bool,
    quiet: bool,
) -> Result<i32> {
    // State only: `poll` discards log bytes, so asking for them would transfer
    // the whole log -- potentially hundreds of MB -- while holding the single
    // session channel and the ticket lock. That is invariant 3 violated by the
    // cheapest verb in the tool.
    crate::errors::require_master(t, host)?;
    let probed = probe(t, host, id, crate::probe::Fetch::StateOnly);
    if json {
        return poll_json_verdict(id, probed, quiet);
    }
    let result = probed?;
    if result.state == State::Missing {
        return Err(crate::errors::MuleError::MissingJob { id: id.to_string() }.into());
    }
    match result.state {
        State::Running => println!("running"),
        State::Done(code) => println!("{code}"),
        State::Orphan => println!("orphan"),
        State::Missing => unreachable!("missing jobs return before output"),
    }
    if !quiet {
        match result.state {
            State::Running => {
                if let Some(runtime) = result.runtime_secs {
                    eprintln!(
                        "running for {}; next: mule wait {id} to block; mule tail {id} -f to follow",
                        format_age(runtime)
                    );
                } else {
                    eprintln!("next: mule wait {id} to block; mule tail {id} -f to follow");
                }
            }
            State::Done(_) => {
                eprintln!("next: mule tail {id} for output; mule rm {id} to drop its state")
            }
            State::Orphan => eprintln!(
                "orphan: no exit code will arrive\nnext: mule tail {id} for output; mule rm {id} to drop its state"
            ),
            State::Missing => unreachable!("missing jobs return before hints"),
        }
    }
    Ok(0)
}

#[derive(Clone, Copy, Debug, clap::ValueEnum)]
pub enum JobRead {
    Poll,
    Tail,
}

fn job_batch(
    t: &dyn Transport,
    host: &Host,
    operation: JobRead,
    ids: &[crate::wrapper::JobId],
) -> Result<i32> {
    use base64::{Engine, engine::general_purpose::STANDARD};
    crate::errors::require_master(t, host)?;
    let script = match operation {
        JobRead::Poll => crate::probe::probe_script(host, None, crate::probe::Fetch::StateOnly),
        JobRead::Tail => {
            crate::tail::mode_aware_script(host, None, crate::tail::Selection::LastBytes)
        }
    };
    let outputs = crate::jobs::read_batch(t, host, ids, &script).or_else(|error| {
        // A lost master needs handback even if the initial check passed.
        crate::errors::require_master(t, host)?;
        Err(error)
    })?;
    let replies: Vec<_> = ids
        .iter()
        .zip(outputs)
        .map(|(id, output)| match operation {
            JobRead::Poll => serde_json::json!(match crate::probe::parse_probe(id, output) {
                Ok(probe) => poll_reply(
                    &probe.state,
                    probe.runtime_secs,
                    probe.log_size,
                    probe.drained
                ),
                Err(error) => unknown_poll_reply(format!("{error:#}")),
            }),
            JobRead::Tail => match crate::tail::check_mode_aware_exit(id, &output)
                .and_then(|_| crate::tail::mode_aware_body(&output.stdout))
            {
                Ok((bytes, capped)) => serde_json::json!({
                    "data": STANDARD.encode(bytes),
                    "cappedAt": capped.then_some(host.max_log_bytes),
                }),
                Err(error) => serde_json::json!({ "error": format!("{error:#}") }),
            },
        })
        .collect();
    println!("{}", serde_json::to_string(&replies)?);
    Ok(0)
}

/// `poll --json`'s answer for one probe: one of five states, exit 0.
///
/// Every probe failure is `unknown`, not just the unverifiable checks: a
/// refused session, a dropped ssh or a malformed reply all leave the job's
/// state unproven, and a caller reconciling after a crash must not read any
/// of them as `missing`. The one exception, exit 3, is taken before the probe.
fn poll_json_verdict(
    id: &crate::wrapper::JobId,
    probed: Result<crate::probe::Probe>,
    quiet: bool,
) -> Result<i32> {
    let json = match &probed {
        Ok(result) => poll_json(
            &result.state,
            result.runtime_secs,
            result.log_size,
            result.drained,
        ),
        Err(error) => poll_json_unknown(&format!("{error:#}")),
    };
    println!("{json}");
    if !quiet {
        match &probed {
            Ok(result) if result.state == State::Missing => {
                eprintln!("job {id} not found: no state dir and no session")
            }
            Ok(_) => {}
            Err(error) => eprintln!("mule: {error:#}"),
        }
    }
    Ok(0)
}

fn poll_json(state: &State, runtime_secs: Option<u64>, log_size: u64, drained: bool) -> String {
    to_json(&poll_reply(state, runtime_secs, log_size, drained))
}

fn poll_reply(state: &State, runtime_secs: Option<u64>, log_size: u64, drained: bool) -> PollJson {
    let (label, rc) = match state {
        State::Running => ("running", None),
        State::Done(code) => ("done", Some(*code)),
        State::Orphan => ("orphan", None),
        // Nothing to measure: no log, no runtime.
        State::Missing => {
            return PollJson {
                state: "missing",
                ..PollJson::default()
            };
        }
    };
    PollJson {
        rc,
        runtime_secs,
        log_size: Some(log_size),
        drained: rc.is_some().then_some(drained),
        state: label,
        ..PollJson::default()
    }
}

fn poll_json_unknown(reason: &str) -> String {
    to_json(&unknown_poll_reply(reason.to_string()))
}

fn unknown_poll_reply(reason: String) -> PollJson {
    PollJson {
        reason: Some(reason),
        state: "unknown",
        ..PollJson::default()
    }
}

fn to_json(json: &PollJson) -> String {
    serde_json::to_string(json).expect("poll json is numbers and strings")
}

pub fn wait(
    t: &dyn Transport,
    host: &Host,
    id: &crate::wrapper::JobId,
    timeout: Option<u64>,
) -> Result<i32> {
    crate::errors::require_master(t, host)?;
    crate::tail::wait_only(t, host, id, timeout)
}

/// `eprintln!` for what `run` says beside its answer. It must not panic, as
/// `eprintln!` does on a closed pipe or a dead tty: the job has started by
/// then, and a panic turns its exit code into 101.
macro_rules! note {
    ($($arg:tt)*) => {{
        let _ = writeln!(std::io::stderr(), $($arg)*);
    }};
}

/// `--strict-codes` for a code a job produced (never mule's own handback, which
/// is an `Err` on these paths): remap 3 and say so on stderr.
fn strict_remap(code: i32, strict: bool) -> i32 {
    if !strict {
        return code;
    }
    if let Some(note) = crate::errors::strict_note(code) {
        note!("{note}");
    }
    crate::errors::strict_code(code)
}

pub fn dispatch(cli: Cli) -> Result<i32> {
    if let Commands::Init { replace } = cli.command {
        return crate::init::run(cli.config.as_deref(), cli.quiet, replace);
    }
    let (cfg, stop_config) = if cli.lease_config_env {
        let snapshot = std::env::var(crate::config::LEASE_CONFIG_ENV)
            .context("missing plugin lease configuration snapshot")?;
        let cfg =
            Config::parse(&snapshot).context("invalid plugin lease configuration snapshot")?;
        anyhow::ensure!(
            !cfg.hosts().is_empty(),
            "invalid plugin lease configuration snapshot: no hosts configured"
        );
        (cfg, crate::lease::StopConfig::Snapshot(snapshot))
    } else {
        let cfg = load_config(cli.config.as_deref())?;
        (cfg, crate::lease::StopConfig::Path(cli.config.clone()))
    };
    let quiet = cli.quiet;
    match cli.command {
        Commands::Init { .. } => unreachable!("init handles its own config"),
        Commands::Run {
            host,
            cwd,
            max_secs,
            human,
            tui,
            lease,
            job_file,
            attach,
            key,
            expire_key,
            forward_unix,
            wait,
            strict_codes,
            no_tail,
            cmd,
        } => {
            let host = cfg.host(host.host.as_deref())?;
            // Clap strips the explicit separator, so check the raw arguments.
            // As OS strings: a path flag may be any bytes, and `args` panics
            // on the ones that are not UTF-8.
            if !std::env::args_os().any(|a| a == "--") {
                warn_about_swallowed_flags(&cmd);
            }
            let command = command_from_args(&cmd);
            let workstream = (!human)
                .then(|| std::env::var("MU_WORKSTREAM").ok())
                .flatten()
                .filter(|value| !value.is_empty());
            let metadata = if human {
                crate::wrapper::JobMetadata::Human
            } else {
                crate::wrapper::JobMetadata::Managed {
                    workstream: workstream.clone(),
                }
            };
            if lease {
                let specs = crate::forward::Spec::parse_all(&forward_unix)?;
                let job_file = job_file
                    .as_deref()
                    .expect("clap requires --job-file with --lease");
                if let Some(id) = attach {
                    return crate::lease::attach_cli(host, stop_config, job_file, specs, &id);
                }
                return crate::lease::run_cli(
                    host,
                    stop_config,
                    job_file,
                    specs,
                    &crate::lease::Request {
                        cmd: &command,
                        cwd: cwd.as_deref(),
                        max_secs,
                        metadata,
                    },
                    key.as_ref(),
                );
            }
            let has_runtime_cap = max_secs.unwrap_or(host.max_job_secs) > 0;
            let mode = if tui {
                crate::wrapper::JobMode::Tui
            } else {
                crate::wrapper::JobMode::Pipe
            };
            let dispatched = crate::run::dispatch_new(
                &Ssh,
                host,
                crate::wrapper::Job {
                    id: crate::run::draw_id(),
                    cmd: command.clone(),
                    cwd,
                    max_secs: max_secs.unwrap_or(host.max_job_secs),
                    metadata,
                    mode,
                },
                key.as_ref(),
                expire_key,
                &mut std::io::stderr(),
            );
            match dispatched {
                Ok(dispatched) => {
                    let existing = matches!(dispatched, crate::run::Dispatched::Existing(_));
                    let id = dispatched.into_id();
                    println!("{id}");
                    std::io::stdout().flush()?;
                    // Not gated on `quiet`: the caller asked for a start and
                    // got an old job, which is a fact about the answer, not a
                    // hint.
                    if existing && let Some(key) = &key {
                        note!("mule: key {key} already names job {id}; nothing was dispatched");
                    }
                    // Warn AFTER dispatch, so the advice can name the job it
                    // is about. Warning first meant printing a literal
                    // `mule tail <id>` at the one moment a real id did not
                    // exist yet -- and the job starts regardless, so a reader
                    // was told something was wrong with no way to act on it.
                    // mule never blocks on a heuristic: the command belongs to
                    // the caller (AGENTS.md), and a pipeline may be deliberate.
                    // Not gated on `quiet`: see the flag's own docs. A
                    // caller piping mule through `tail -1` to get a bare id
                    // was already losing this warning to their own pipeline,
                    // so making `--quiet` the recommended alternative had to
                    // stop hiding it too.
                    warn_about_dispatch_patterns(&command, has_runtime_cap, &id);
                    if !wait {
                        if !quiet {
                            if tui {
                                note!(
                                    "{}",
                                    tui_hints(&id, &host.target, workstream.as_deref()).trim_end()
                                );
                            } else {
                                note!("next: mule wait {id} for the exit code");
                                note!("      mule tail {id} for output");
                            }
                        }
                        return Ok(0);
                    }
                    let stdout = std::io::stdout().lock();
                    let mut output = HintWriter::new(stdout);
                    let result = if no_tail {
                        crate::tail::follow_deferred(&Ssh, host, &id, &mut output)
                    } else {
                        crate::tail::follow(&Ssh, host, &id, 0, &mut output)
                    };
                    let result = result.map(|code| strict_remap(code, strict_codes));
                    if let Ok(code) = result {
                        // The exit code is the cheap gate. Only a failed job
                        // earns even the bounded log-tail scan below.
                        if code != 0 && !quiet {
                            missing_tool_hint(&output.tail());
                        }
                        if !quiet {
                            note!("next: mule rm {id} to drop its state");
                        }
                    }
                    result
                }
                Err(error)
                    if matches!(
                        error.downcast_ref::<MuleError>(),
                        Some(MuleError::NoMaster { .. })
                    ) =>
                {
                    note!("mule: {error}");
                    Ok(EXIT_NO_MASTER)
                }
                Err(error) => Err(error),
            }
        }
        Commands::Exec {
            host,
            cwd,
            max_secs,
            no_detach,
            strict_codes,
            cmd,
        } => {
            let host = cfg.host(host.host.as_deref())?;
            let command = command_from_args(&cmd);
            crate::exec::run_cli(
                host,
                cli.config.clone(),
                &crate::exec::Request {
                    cmd: &command,
                    cwd: cwd.as_deref(),
                    max_secs,
                },
                if no_detach {
                    crate::exec::Cancel::InProcess
                } else {
                    crate::exec::Cancel::Detach
                },
                strict_codes,
            )
        }
        #[cfg(feature = "serve")]
        Commands::Serve { host, stdio: _ } => {
            crate::serve::run_cli(cfg.host(host.host.as_deref())?)
        }
        Commands::Forward { host, unix } => {
            let host = cfg.host(host.host.as_deref())?;
            let specs = crate::forward::Spec::parse_all(&unix)?;
            crate::forward::forward(&Ssh, host, &specs)?;
            Ok(0)
        }
        Commands::Unforward { host, unix } => {
            let host = cfg.host(host.host.as_deref())?;
            let specs = crate::forward::Spec::parse_all(&unix)?;
            crate::forward::unforward(&Ssh, host, &specs)?;
            Ok(0)
        }
        Commands::Host(HostCmd::List { json }) => {
            host_list(&cfg, &Ssh, json)?;
            if !quiet && cfg.hosts().is_empty() {
                let _ = writeln!(
                    std::io::stderr(),
                    "next: no hosts configured; uncomment a block in the config, \
                     or add `[hosts.dev]` with `target = \"dev\"`"
                );
            } else if !quiet {
                // Mirror the surface the caller actually asked for. Handing
                // `--json` to someone who just read a table gives a human a
                // machine format, and dropping it for someone parsing JSON
                // gives a parser a table. Same verb either way.
                let next = if json {
                    "mule host info --json"
                } else {
                    "mule host info"
                };
                let _ = writeln!(
                    std::io::stderr(),
                    "next: {next} for OS, cores, RAM, and GPU"
                );
            }
            Ok(0)
        }
        Commands::Host(HostCmd::Info { host, json }) => {
            host_info(&cfg, &Ssh, host.as_deref(), json)
        }
        Commands::Poll { id, host, json } => {
            poll_with_hint(&Ssh, cfg.host(host.host.as_deref())?, &id, json, quiet)
        }
        Commands::JobBatch {
            host,
            operation,
            ids,
        } => job_batch(&Ssh, cfg.host(host.host.as_deref())?, operation, &ids),
        Commands::Wait {
            id,
            host,
            timeout,
            strict_codes,
        } => {
            let result = wait(&Ssh, cfg.host(host.host.as_deref())?, &id, timeout)
                .map(|code| strict_remap(code, strict_codes));
            if result.is_ok() && !quiet {
                eprintln!("next: mule tail {id} for output; mule rm {id} to drop its state");
            }
            result
        }
        Commands::Tail {
            id,
            host,
            follow,
            transcript,
            all,
            lines,
        } => {
            let host = cfg.host(host.host.as_deref())?;
            let mut stdout = std::io::stdout().lock();
            if follow {
                if crate::tail::is_tui(&Ssh, host, &id)? {
                    let mut message =
                        "cannot follow a TUI job; streaming redraw bytes is not useful".to_string();
                    if !quiet {
                        message.push_str(&format!(
                            "\n  view current screen: mule tail {id}\n  jump/interact:       {}",
                            crate::lease::attach_hint(&id)
                        ));
                    }
                    anyhow::bail!(message);
                }
                crate::tail::follow(&Ssh, host, &id, 0, &mut stdout)
            } else {
                let selection = match lines {
                    Some(lines) => crate::tail::Selection::Lines(lines),
                    None if all => crate::tail::Selection::All,
                    None => crate::tail::Selection::LastBytes,
                };
                if transcript {
                    crate::tail::once(&Ssh, host, &id, selection, &mut stdout)?;
                } else {
                    crate::tail::once_mode_aware(&Ssh, host, &id, selection, &mut stdout)?;
                }
                Ok(0)
            }
        }
        Commands::Ls {
            host,
            all,
            running,
            json,
            full,
            key_prefix,
        } => {
            // A key lookup ignores the 24-hour window: missing an old
            // finished job would make its caller start the effect again.
            let queried_hosts = if host.host.is_some() {
                1
            } else {
                cfg.hosts().len()
            };
            let (mut rows, unreachable, mut hidden) = crate::jobs::list(
                &cfg,
                &Ssh,
                host.host.as_deref(),
                all || key_prefix.is_some(),
            )?;
            let failed_count = unreachable
                .iter()
                .filter(|u| u.kind == crate::jobs::UnreachableKind::Failed)
                .count();
            if let Some(prefix) = &key_prefix {
                // `--key-prefix` is an authoritative lookup: a host that was
                // reached and failed, or a key that would not read, cannot be
                // answered with exit 0 or a printed JSON payload (SPEC § ls).
                if let Some(u) = unreachable
                    .iter()
                    .find(|u| u.kind == crate::jobs::UnreachableKind::Failed)
                {
                    match &u.remedy {
                        Some(remedy) => {
                            anyhow::bail!("{}: failed ({})\n  {remedy}", u.host, u.why)
                        }
                        None => anyhow::bail!("{}: failed ({})", u.host, u.why),
                    }
                }
                // A key that would not read may be the one asked for: "no
                // match" there is not an answer, and a caller acting on it
                // would start the effect again.
                if let Some(row) = rows.iter().find(|row| row.key_unreadable) {
                    anyhow::bail!(
                        "cannot read the key of job {} on {}, so the lookup cannot be answered\n  \
                         fix its permissions, or remove it: mule rm --host {} {}",
                        row.id,
                        row.host,
                        row.host,
                        row.id
                    );
                }
                rows.retain(|row| prefix.matches(row.key.as_deref()));
                hidden = 0;
            }
            // If every queried host failed post-check (including a single
            // `--host H`), print only stderr diagnostics and exit 1 so callers
            // see a clean refusal with nothing on stdout (SPEC § Remote
            // snippets fail closed).
            if failed_count > 0 && failed_count == queried_hosts {
                let mut stderr = std::io::stderr().lock();
                write_unreachable_diagnostics(&unreachable, &mut stderr);
                return Ok(1);
            }
            // Filters narrow an answer; they run after the guards that decide
            // whether there is one. `--running` first dropped the job whose key
            // would not read, and the guard above then saw nothing to refuse.
            if running {
                rows.retain(|row| row.unknown.is_none() && matches!(row.state, State::Running));
            }
            let mut stdout = std::io::stdout().lock();
            let mut stderr = std::io::stderr().lock();
            render_jobs(
                &rows,
                &unreachable,
                if running { 0 } else { hidden },
                json,
                full,
                quiet,
                running,
                &mut stdout,
                &mut stderr,
            );
            Ok(if failed_count > 0 { 1 } else { 0 })
        }
        Commands::Lookup { host, batch, keys } => {
            let host = cfg.host(host.host.as_deref())?;
            if batch {
                let found = crate::run::lookup_many(&Ssh, host, &keys)?;
                let replies: Vec<_> = found
                    .into_iter()
                    .map(|result| match result {
                        Ok(found) => {
                            serde_json::json!(found.as_ref().map(crate::wrapper::JobId::as_str))
                        }
                        Err(error) => serde_json::json!({ "error": format!("{error:#}") }),
                    })
                    .collect();
                println!("{}", serde_json::to_string(&replies)?);
            } else {
                anyhow::ensure!(keys.len() == 1, "multiple keys require --batch");
                let found = crate::run::lookup(&Ssh, host, &keys[0])?;
                println!(
                    "{}",
                    serde_json::to_string(&found.as_ref().map(crate::wrapper::JobId::as_str))?
                );
            }
            Ok(0)
        }
        Commands::Kill { id, host, rm } => {
            let host = cfg.host(host.host.as_deref())?;
            let rc = crate::jobs::kill(&Ssh, host, &id)?;
            if rm {
                // The kill already wrote `rc`, so the job is finished and
                // `remove` will take it. One more round trip is unavoidable --
                // the kill must land before the state can go -- but the caller
                // does not have to make the decision twice.
                let removed =
                    crate::jobs::remove(&Ssh, host, &crate::jobs::Target::One(id.clone()))?;
                if !quiet {
                    match removed.first() {
                        Some(id) => eprintln!("killed and removed {id} (was done {rc})"),
                        None => eprintln!("killed {id}, but its state was already gone"),
                    }
                }
                return Ok(0);
            }
            if !quiet {
                eprintln!("killed {id}; now done {rc}");
                eprintln!("next: mule rm {id} to drop its state, or kill --rm next time");
            }
            Ok(0)
        }
        Commands::Rm {
            ids,
            all,
            done,
            retry_for,
            fence_gen,
            owner,
            failed_file,
            host,
        } => {
            let host = cfg.host(host.host.as_deref())?;
            if let Some(secs) = retry_for {
                let [id] = <[_; 1]>::try_from(ids)
                    .map_err(|_| anyhow::anyhow!("--retry-for needs exactly one job id"))?;
                let policy = crate::jobs::RetryPolicy {
                    retry_for: std::time::Duration::from_secs(secs),
                    fence_gen,
                    owner,
                    failed_file,
                };
                let fence = crate::stopfence::StopFence::for_job(host, &id);
                let outcome = crate::jobs::remove_with_retry(
                    &Ssh,
                    host,
                    &id,
                    &policy,
                    &crate::jobs::RealClock::new(),
                    &fence,
                )?;
                match &outcome {
                    crate::jobs::StopOutcome::Removed(removed) => match removed.first() {
                        Some(id) => println!("{id}"),
                        None => eprintln!("mule: nothing to remove"),
                    },
                    crate::jobs::StopOutcome::OtherOwner => {
                        eprintln!("mule: nothing to remove; job {id} is another job now");
                    }
                    crate::jobs::StopOutcome::Fenced => {
                        eprintln!("mule: job {id} was reattached; this stop stands down");
                    }
                    crate::jobs::StopOutcome::GaveUp { line, .. } => eprintln!("mule: {line}"),
                }
                return Ok(outcome.exit_code());
            }
            // clap cannot express "one of these is required" across a
            // positional and a flag, so say what to do rather than
            // printing a bare usage error.
            let target = if done {
                if ids.is_empty() {
                    anyhow::bail!("--done needs at least one job id\n  mule rm --done <id>...");
                }
                crate::jobs::Target::Done(ids)
            } else if all {
                crate::jobs::Target::AllDone
            } else {
                match <[_; 1]>::try_from(ids) {
                    Ok([id]) => crate::jobs::Target::of(&id, owner.as_ref()),
                    Err(ids) if ids.is_empty() => anyhow::bail!(
                        "name a job, or pass --all to remove every finished one\n  \
                         mule rm <id>\n  mule rm --all"
                    ),
                    Err(_) => anyhow::bail!(
                        "name exactly one job, or pass --done to remove several\n  \
                         mule rm <id>\n  mule rm --done <id>..."
                    ),
                }
            };
            let removed = crate::jobs::remove(&Ssh, host, &target)?;
            // Report what happened: `--all` on a clean host is silent
            // otherwise, which reads as a failure.
            match removed.len() {
                0 => eprintln!("mule: nothing to remove"),
                1 => println!("{}", removed[0]),
                n => {
                    for id in &removed {
                        println!("{id}");
                    }
                    eprintln!("mule: removed {n} finished jobs");
                }
            }
            Ok(0)
        }
    }
}

pub fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

fn tui_hints(id: &crate::wrapper::JobId, target: &str, workstream: Option<&str>) -> String {
    let agent = format!("mule-{id}");
    let target = shell_quote(target);
    let workstream = workstream
        .map(|value| format!(" -w {}", shell_quote(value)))
        .unwrap_or_default();
    format!(
        "TUI job {id} is interactive\n\
           view current screen: mule tail {id}\n\
           jump/interact:       {attach}\n\
           control through mu:  mu agent spawn {agent}{workstream} --command \\\n\
             \"$(murmur jump-command --host {target} --agent {agent})\"\n\
           stop and remove:     mule kill --rm {id}\n",
        attach = crate::lease::attach_hint(id),
    )
}

const HINT_SCAN_BYTES: usize = 64 * 1024;

struct HintWriter<W> {
    inner: W,
    tail: VecDeque<u8>,
}

impl<W> HintWriter<W> {
    fn new(inner: W) -> Self {
        Self {
            inner,
            tail: VecDeque::with_capacity(HINT_SCAN_BYTES),
        }
    }

    fn tail(&self) -> Vec<u8> {
        self.tail.iter().copied().collect()
    }
}

impl<W: Write> Write for HintWriter<W> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let written = self.inner.write(bytes)?;
        self.tail.extend(&bytes[..written]);
        if self.tail.len() > HINT_SCAN_BYTES {
            self.tail.drain(..self.tail.len() - HINT_SCAN_BYTES);
        }
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

fn looks_like_missing_tool(log_tail: &[u8]) -> bool {
    let text = String::from_utf8_lossy(log_tail).to_ascii_lowercase();
    [
        "command not found",
        // dash, /bin/sh on Debian and Ubuntu: `sh: 1: lake: not found`.
        ": not found",
        "not found on path",
        "no such file or directory",
    ]
    .iter()
    .any(|pattern| text.contains(pattern))
}

fn missing_tool_hint(log_tail: &[u8]) {
    if looks_like_missing_tool(log_tail) {
        note!(
            "mule: the job's shell is non-login, so ~/.bash_profile did not run. If this is a missing tool, put its shims dir on PATH: mule run 'export PATH=$HOME/.elan/bin:$PATH; <cmd>'"
        );
    }
}

fn write_unreachable_diagnostics(
    unreachable: &[crate::jobs::Unreachable],
    err_out: &mut impl Write,
) {
    for host in unreachable {
        match host.kind {
            crate::jobs::UnreachableKind::NoMaster => {
                let _ = writeln!(err_out, "{}: unreachable ({})", host.host, host.why);
                if let Some(remedy) = &host.remedy {
                    let _ = writeln!(err_out, "  {remedy}");
                    let _ = writeln!(
                        err_out,
                        "  a human may need to tap a hardware key; ask rather than retrying"
                    );
                }
            }
            crate::jobs::UnreachableKind::Failed => {
                let _ = writeln!(err_out, "{}: failed ({})", host.host, host.why);
                if let Some(remedy) = &host.remedy {
                    let _ = writeln!(err_out, "  {remedy}");
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn render_jobs(
    rows: &[crate::jobs::Row],
    unreachable: &[crate::jobs::Unreachable],
    hidden: usize,
    json: bool,
    full: bool,
    quiet: bool,
    running_only: bool,
    out: &mut impl Write,
    err_out: &mut impl Write,
) {
    write_unreachable_diagnostics(unreachable, err_out);
    if json {
        let items = rows
            .iter()
            .map(|row| {
                let (state, rc) = match row.state {
                    _ if row.unknown.is_some() => ("unknown", None),
                    State::Running => ("running", None),
                    State::Done(code) => ("done", Some(code)),
                    State::Orphan => ("orphan", None),
                    State::Missing => ("missing", None),
                };
                JobJson {
                    reason: row.unknown.as_deref(),
                    id: &row.id,
                    host: &row.host,
                    state,
                    rc,
                    age_secs: row.age_secs,
                    runtime_secs: row.runtime_secs,
                    cmd: &row.cmd,
                    key: row.key.as_deref(),
                }
            })
            .collect();
        let down = unreachable
            .iter()
            .map(|host| UnreachableJson {
                host: &host.host,
                kind: host.kind.as_str(),
                why: &host.why,
                // Carry the remedy in JSON too: a script cannot parse the
                // stderr prose, and "unreachable" without the fix is not
                // actionable for an agent either.
                remedy: host.remedy.as_deref().unwrap_or(""),
            })
            .collect();
        let _ = writeln!(
            out,
            "{}",
            serde_json::to_string(&JobsJson {
                items,
                unreachable: down,
            })
            .expect("serializing string-backed job rows cannot fail")
        );
        if rows.is_empty() && hidden == 0 && !quiet {
            let _ = writeln!(err_out, "no jobs; next: mule run <cmd>");
        }
        return;
    }

    if rows.is_empty() {
        if !quiet {
            if running_only {
                let _ = writeln!(err_out, "no running jobs; next: mule run <cmd>");
            } else if hidden == 0 {
                let _ = writeln!(err_out, "no jobs; next: mule run <cmd>");
            } else {
                let _ = writeln!(
                    err_out,
                    "{hidden} older finished jobs hidden; next: mule ls --all"
                );
            }
        }
        return;
    }

    // Aligned columns with a header. Tab-separated output with no header left
    // the reader counting fields to work out which number was the exit code and
    // which the age -- and `--json` already covers the machine case, so this
    // one is for a person.
    // COMMAND is last so it can run long without padding every line -- which
    // is why `write_table` never pads its final column.
    let _ = write_table(
        out,
        &["ID", "HOST", "STATE", "RC", "RUNTIME", "COMMAND"],
        &rows
            .iter()
            .map(|row| {
                let (state, rc) = match row.state {
                    _ if row.unknown.is_some() => ("unknown", "-".to_string()),
                    State::Running => ("running", "-".to_string()),
                    State::Done(code) => ("done", code.to_string()),
                    State::Orphan => ("orphan", "-".to_string()),
                    State::Missing => ("missing", "-".to_string()),
                };
                vec![
                    row.id.clone(),
                    row.host.clone(),
                    state.to_string(),
                    rc,
                    row.runtime_secs
                        .map(format_age)
                        .unwrap_or_else(|| "-".into()),
                    if full {
                        collapse_whitespace(&row.cmd)
                    } else {
                        display_command(&row.cmd)
                    },
                ]
            })
            .collect::<Vec<_>>(),
    );
    if !quiet {
        let id = &rows[0].id;
        let _ = writeln!(err_out, "next: mule poll {id}; mule tail {id}");
        if hidden > 0 {
            let _ = writeln!(
                err_out,
                "{hidden} older finished jobs hidden; next: mule ls --all"
            );
        }
    }
}

/// Preserve the two documented command forms: one argument is a shell string;
/// multiple arguments are an argv-style command whose boundaries must survive
/// the remote shell. The local shell has already removed the caller's quoting,
/// so joining with spaces cannot distinguish `"a b"` from `a b`.
pub fn command_from_args(args: &[String]) -> String {
    match args {
        [command] => command.clone(),
        _ => args
            .iter()
            .map(|arg| shell_quote(arg))
            .collect::<Vec<_>>()
            .join(" "),
    }
}

/// The words after the command's first that are `run`'s own long flags.
///
/// Clap's automatic `--help` and `--version` are not among them: `mule run
/// tool --help` is a plain request for the tool's help, and no mule flag
/// placement would make it anything else.
fn swallowed_run_flags(cmd: &[String]) -> Vec<&str> {
    let mut cli = Cli::command();
    cli.build(); // Propagate global arguments (such as --quiet) to run.
    let run = cli.find_subcommand("run").expect("run is a subcommand");
    cmd.iter()
        .skip(1)
        .map(String::as_str)
        .filter(|arg| {
            let Some(name) = arg.strip_prefix("--") else {
                return false;
            };
            let name = name.split('=').next().unwrap_or(name);
            run.get_arguments().any(|arg| {
                !arg.is_hide_set()
                    && arg.get_long() == Some(name)
                    && !matches!(
                        arg.get_action(),
                        ArgAction::Help
                            | ArgAction::HelpShort
                            | ArgAction::HelpLong
                            | ArgAction::Version
                    )
            })
        })
        .collect()
}

/// Warn when the command contains something that looks like a mule flag.
///
/// `run` takes the command as trailing arguments, so `mule run ls --wait` sends
/// `--wait` to `ls` rather than to mule. That has to be true -- otherwise you
/// could not run a command that takes flags -- but it fails silently: the job
/// dispatches, no output appears because `--wait` never reached mule, and the
/// exit code is whatever the command made of the stray argument. `ls` exits 1
/// on an unknown flag, which reads as a mule bug.
///
/// So this warns rather than erroring: the command really might want the flag,
/// and refusing would break `mule run -- rsync --delete ...`.
fn warn_about_swallowed_flags(cmd: &[String]) {
    let found = swallowed_run_flags(cmd);
    let mut cli = Cli::command();
    cli.build(); // The correction check below needs the built command.
    if found.is_empty() {
        return;
    }
    note!(
        "mule: warning: {} went to the command, not to mule",
        found.join(", ")
    );
    // A swallowed option may need a value or another flag: do not suggest
    // an invocation Clap itself would reject.
    let corrected = ["mule", "run"]
        .into_iter()
        .chain(found.iter().copied())
        .chain([cmd[0].as_str()]);
    if cli.try_get_matches_from(corrected).is_ok() {
        note!(
            "  mule flags go before the command: mule run {} {}",
            found.join(" "),
            cmd[0]
        );
    } else {
        note!("  put mule flags and their values before the command");
    }
    note!(
        "  to silence this, separate them explicitly: mule run -- {}",
        command_from_args(cmd)
    );
}

/// Report dispatch-pattern warnings for a job that is already running.
///
/// Every warning names the job and how to end it. The job exists by the time
/// this runs -- mule warns rather than blocking, because the command belongs
/// to the caller and a final pipeline may be exactly what they meant -- so
/// "here is what looks wrong" without "here is how to stop it" leaves the
/// reader holding a running job and no next step. That is worse for the
/// unbounded-loop case than saying nothing, since an unbounded loop is
/// precisely the job that will not end on its own.
fn warn_about_dispatch_patterns(command: &str, has_max_secs: bool, id: &crate::wrapper::JobId) {
    for warning in dispatch_warnings(command, has_max_secs) {
        match warning {
            DispatchWarning::PipelineStatus => note!(
                "mule: warning: a final head/tail pipeline may hide the job's failure\n  \
                 rc will be the pipe's, so a failed command can report success\n  \
                 let mule shape the output instead: mule tail {id} -n 3\n  \
                 if intentional, set -o pipefail before the pipeline\n  \
                 to start over:  mule kill --rm {id}"
            ),
            DispatchWarning::UnboundedLoop => note!(
                "mule: warning: this looks like an unbounded loop, and nothing will stop it\n  \
                 it holds a tmux session and a growing log until the host reboots\n  \
                 stop it now:   mule kill --rm {id}\n  \
                 then bound it: mule run --max-secs <seconds> '<cmd>'"
            ),
        }
    }
}

/// Compact relative age: `45s`, `12m`, `3h`, `2d`.
///
/// Raw seconds made the reader do arithmetic to answer the only question they
/// were asking -- is this recent? -- and got worse the older the job was.
fn format_age(secs: u64) -> String {
    match secs {
        s if s < 60 => format!("{s}s"),
        s if s < 3600 => format!("{}m", s / 60),
        s if s < 86400 => format!("{}h", s / 3600),
        s => format!("{}d", s / 86400),
    }
}

fn display_command(command: &str) -> String {
    const WIDTH: usize = 80;

    let collapsed = collapse_whitespace(command);
    if collapsed.chars().count() <= WIDTH {
        return collapsed;
    }

    collapsed.chars().take(WIDTH - 1).chain(['…']).collect()
}

/// Whitespace collapsed, but nothing dropped.
///
/// Newlines and tabs still cannot reach the table -- an embedded newline would
/// break one job across several rows that look like separate jobs -- but the
/// text itself is complete. This is what `--full` prints.
fn collapse_whitespace(command: &str) -> String {
    command.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use super::{
        Cli, collapse_whitespace, collect_host_info, command_from_args, display_command, host_info,
        looks_like_missing_tool, poll_json, render_host_info, render_jobs, swallowed_run_flags,
        tui_hints,
    };
    use crate::config::{Config, Host};
    use crate::jobs::{Row, Unreachable, UnreachableKind};
    use crate::probe::State;
    use crate::transport::{Fake, MuxOp, Output, Transport};
    use clap::Parser;

    #[test]
    fn swallowed_flags_are_run_flags_and_never_the_commands_own_help() {
        let words = |args: &[&str]| args.iter().map(|a| a.to_string()).collect::<Vec<_>>();
        let found = |args: &[&str]| swallowed_run_flags(&words(args)).join(",");
        // `--help` is a flag of `run` to clap, but a request to the command here.
        assert_eq!(found(&["tool", "--help"]), "");
        assert_eq!(found(&["tool", "--version"]), "");
        // Flags that change idempotency or exit codes, with `=` values; ls-only
        // flags are not run's.
        assert_eq!(
            found(&["tool", "--key=once", "--strict-codes", "--all", "--json"]),
            "--key=once,--strict-codes"
        );
        assert_eq!(found(&["tool", "--wait", "--help"]), "--wait");
        // The command word itself is the command, whatever it looks like.
        assert_eq!(found(&["--wait"]), "");
    }

    #[test]
    fn tui_run_is_explicit_and_rejects_local_wait_modes() {
        assert!(Cli::try_parse_from(["mule", "run", "--tui", "true"]).is_ok());
        assert!(
            Cli::try_parse_from(["mule", "run", "--tui", "--human", "--max-secs", "5", "true"])
                .is_ok()
        );
        assert!(Cli::try_parse_from(["mule", "run", "--tui", "--wait", "true"]).is_err());
        assert!(Cli::try_parse_from(["mule", "run", "--tui", "--no-tail", "true"]).is_err());
    }

    #[test]
    fn lease_requires_a_job_file_implies_tui_and_rejects_local_wait_modes() {
        let ok = |args: &[&str]| Cli::try_parse_from(args).is_ok();
        assert!(ok(&[
            "mule",
            "run",
            "--lease",
            "--job-file",
            "/f",
            "--",
            "pi"
        ]));
        assert!(ok(&[
            "mule",
            "run",
            "--lease",
            "--job-file",
            "/f",
            "--forward-unix",
            "/l:/r",
            "--forward-unix",
            "/l2:/r2",
            "--human",
            "--cwd",
            "/w",
            "--max-secs",
            "9",
            "--",
            "pi",
        ]));
        // --tui is implied, so saying it too is harmless.
        assert!(ok(&[
            "mule",
            "run",
            "--lease",
            "--tui",
            "--job-file",
            "/f",
            "pi"
        ]));
        assert!(
            !ok(&["mule", "run", "--lease", "pi"]),
            "--job-file is required"
        );
        assert!(!ok(&[
            "mule",
            "run",
            "--lease",
            "--job-file",
            "/f",
            "--wait",
            "pi"
        ]));
        assert!(!ok(&[
            "mule",
            "run",
            "--lease",
            "--job-file",
            "/f",
            "--no-tail",
            "pi"
        ]));
        assert!(
            !ok(&["mule", "run", "--job-file", "/f", "pi"]),
            "only with --lease"
        );
        assert!(
            !ok(&["mule", "run", "--forward-unix", "/l:/r", "pi"]),
            "only with --lease"
        );
    }

    #[test]
    fn attach_needs_a_lease_and_a_job_file_and_takes_no_command() {
        let ok = |args: &[&str]| Cli::try_parse_from(args).is_ok();
        let lease = ["mule", "run", "--lease", "--job-file", "/f"];
        let with = |extra: &[&'static str]| {
            let mut args = lease.to_vec();
            args.extend_from_slice(extra);
            args
        };
        assert!(ok(&with(&["--attach", "abc123"])));
        assert!(ok(&with(&[
            "--attach",
            "abc123",
            "--forward-unix",
            "/l:/r"
        ])));
        assert!(!ok(&with(&[])), "a lease without --attach needs a command");
        assert!(
            !ok(&["mule", "run", "--job-file", "/f", "--attach", "abc123"]),
            "no --lease"
        );
        assert!(
            !ok(&["mule", "run", "--lease", "--attach", "abc123"]),
            "no --job-file"
        );
        assert!(!ok(&with(&["--attach", "abc123", "pi"])), "a command given");
        assert!(
            !ok(&with(&["--attach", "abc123", "--", "pi"])),
            "a command given after --"
        );
        for flag in [&["--cwd", "/w"][..], &["--max-secs", "9"], &["--human"]] {
            let mut args = with(&["--attach", "abc123"]);
            args.extend_from_slice(flag);
            assert!(!ok(&args), "{flag:?} belongs to the dispatch attach skips");
        }
        assert!(
            !ok(&with(&["--attach", "not/an id"])),
            "a job id is validated"
        );
    }

    #[test]
    fn tui_transcript_is_explicit_and_cannot_be_followed() {
        assert!(Cli::try_parse_from(["mule", "tail", "abc123", "--transcript"]).is_ok());
        assert!(Cli::try_parse_from(["mule", "tail", "abc123", "--transcript", "-n", "3"]).is_ok());
        assert!(Cli::try_parse_from(["mule", "tail", "abc123", "--transcript", "-f"]).is_err());
    }

    #[test]
    fn tui_hints_shell_quote_the_target_and_forwarded_workstream() {
        let id = "abc123".parse().unwrap();
        let hints = tui_hints(
            &id,
            "dev '$(touch /tmp/target)'",
            Some("crew '$(touch /tmp/workstream)'"),
        );

        assert!(hints.contains("mule tail abc123"), "{hints}");
        assert!(
            hints.contains("muster pick-and-connect --mode agents  # (tmux: prefix a) ctrl-g shows crew, select mule-abc123"),
            "{hints}"
        );
        assert!(
            hints.contains("--host 'dev '\\''$(touch /tmp/target)'\\'''"),
            "{hints}"
        );
        assert!(
            hints.contains("-w 'crew '\\''$(touch /tmp/workstream)'\\'''"),
            "{hints}"
        );
        assert!(
            hints.contains("--command \\\n\"$(murmur jump-command"),
            "{hints}"
        );
        assert!(hints.contains("mule kill --rm abc123"), "{hints}");
    }

    #[test]
    fn tui_hints_omit_workstream_when_none_was_forwarded() {
        let id = "abc123".parse().unwrap();
        let hints = tui_hints(&id, "dev", None);
        assert!(!hints.contains(" -w "), "{hints}");
    }

    #[test]
    fn host_info_uses_one_round_trip_per_reachable_host() {
        let cfg = Config::parse("[hosts.one]\n[hosts.two]\n").unwrap();
        let fake = Fake::new();
        fake.push(Output::ok("Linux\tx86_64\t8\t16\tnone\n"))
            .push(Output::ok("Darwin\tarm64\t10\t32\tApple GPU\n"));

        assert_eq!(host_info(&cfg, &fake, None, true).unwrap(), 0);

        assert_eq!(fake.scripts().len(), 2);
    }

    struct BusyThenOkFake;

    impl Transport for BusyThenOkFake {
        fn run_unlocked(&self, host: &Host, _script: &str) -> anyhow::Result<Output> {
            if host.name == "broken" {
                return Err(crate::errors::MuleError::SessionChannelBusy.into());
            }
            Ok(Output::ok("Linux\tx86_64\t8\t16\tyes\tRTX\n"))
        }

        fn mux_op(&self, _host: &Host, _op: MuxOp) -> anyhow::Result<Output> {
            Ok(Output::ok(""))
        }
    }

    #[test]
    fn host_info_keeps_working_hosts_when_another_host_probe_fails() {
        let cfg = Config::parse("[hosts.broken]\n[hosts.good]\n").unwrap();

        // Non-zero exit on broken, valid probe on good.
        let fake = Fake::new();
        fake.push(Output::fail(1, "remote probe failed"))
            .push(Output::ok("Linux\tx86_64\t8\t16\tyes\tRTX\n"));
        let rows = collect_host_info(&cfg, &fake, None).unwrap();
        assert_eq!(fake.scripts().len(), 2);

        let mut out = Vec::new();
        let mut err = Vec::new();
        let code = render_host_info(&rows, true, &mut out, &mut err).unwrap();
        assert_eq!(code, 1, "post-check probe failure must still exit 1");

        let json: serde_json::Value = serde_json::from_slice(&out).unwrap();
        let items = json["items"].as_array().unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0]["name"], "broken");
        assert_eq!(items[0]["master"], true);
        assert!(items[0]["tmux"].is_null());
        assert!(
            items[0]["error"]
                .as_str()
                .unwrap()
                .contains("remote probe failed")
        );
        assert_eq!(items[0]["remedy"], "");

        assert_eq!(items[1]["name"], "good");
        assert_eq!(items[1]["master"], true);
        assert_eq!(items[1]["os"], "Linux");
        assert_eq!(items[1]["arch"], "x86_64");
        assert_eq!(items[1]["cores"], 8);
        assert_eq!(items[1]["ram_gb"], 16);
        assert_eq!(items[1]["tmux"], true);
        assert_eq!(items[1]["gpu"], "RTX");
        assert!(
            items[1].get("error").is_none(),
            "healthy row must omit `error`"
        );

        let stderr = String::from_utf8(err).unwrap();
        assert!(stderr.contains("broken: probe failed"), "{stderr}");
        assert!(
            !stderr.contains("hardware key"),
            "probe failure must not print a handback message: {stderr}"
        );

        // Classified MuleError preserves its actionable 2nd line in `remedy`.
        let rows = collect_host_info(&cfg, &BusyThenOkFake, None).unwrap();
        let mut out = Vec::new();
        let mut err = Vec::new();
        assert_eq!(
            render_host_info(&rows, true, &mut out, &mut err).unwrap(),
            1
        );
        let json: serde_json::Value = serde_json::from_slice(&out).unwrap();
        assert!(
            json["items"][0]["remedy"]
                .as_str()
                .unwrap()
                .contains("ssh -O check")
        );
        assert!(String::from_utf8(err).unwrap().contains("ssh -O check"));
    }

    #[test]
    fn host_info_still_fails_when_the_only_requested_host_probe_fails() {
        let cfg = Config::parse("[hosts.broken]\n[hosts.good]\n").unwrap();
        let fake = Fake::new();
        fake.push(Output::fail(1, "remote probe failed"));

        let rows = collect_host_info(&cfg, &fake, Some("broken")).unwrap();
        let mut out = Vec::new();
        let mut err = Vec::new();
        let code = render_host_info(&rows, true, &mut out, &mut err).unwrap();

        assert_eq!(code, 1, "single-host probe failure must exit 1");
        assert!(
            out.is_empty(),
            "all-failed probe must print nothing to stdout: {:?}",
            String::from_utf8_lossy(&out)
        );
        let stderr = String::from_utf8(err).unwrap();
        assert!(stderr.contains("remote probe failed"), "{stderr}");
    }

    struct DyingProbeFake {
        alive: std::sync::atomic::AtomicBool,
    }

    impl Transport for DyingProbeFake {
        fn run_unlocked(&self, _host: &Host, _script: &str) -> anyhow::Result<Output> {
            self.alive.store(false, std::sync::atomic::Ordering::SeqCst);
            Ok(Output::fail(255, "Control socket connect failed"))
        }

        fn mux_op(&self, _host: &Host, _op: MuxOp) -> anyhow::Result<Output> {
            if self.alive.load(std::sync::atomic::Ordering::SeqCst) {
                Ok(Output::ok(""))
            } else {
                Ok(Output::fail(255, "no master"))
            }
        }
    }

    #[test]
    fn host_info_degrades_mid_call_master_death_to_down_with_remedy() {
        let cfg = Config::parse("[hosts.dying]\n").unwrap();
        let fake = DyingProbeFake {
            alive: std::sync::atomic::AtomicBool::new(true),
        };
        let rows = collect_host_info(&cfg, &fake, Some("dying")).unwrap();
        let mut out = Vec::new();
        let mut err = Vec::new();
        let code = render_host_info(&rows, true, &mut out, &mut err).unwrap();

        assert_eq!(code, 0, "mid-call master death is a handback, not exit 1");
        let json: serde_json::Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(json["items"][0]["master"], false);
        assert!(json["items"][0].get("error").is_none());
        assert!(
            json["items"][0]["remedy"]
                .as_str()
                .unwrap()
                .contains("ssh -MNf")
        );
        assert!(String::from_utf8(err).unwrap().contains("hardware key"));
    }

    #[test]
    fn render_jobs_distinguishes_no_master_from_failed_in_json_and_stderr() {
        let rows = vec![Row {
            id: "abc123".into(),
            host: "good".into(),
            state: State::Running,
            age_secs: 5,
            runtime_secs: Some(5),
            cmd: "sleep 10".into(),
            key: None,
            key_unreadable: false,
            unknown: None,
        }];
        let unreachable = vec![
            Unreachable {
                host: "down".into(),
                kind: UnreachableKind::NoMaster,
                why: "no control master".into(),
                remedy: Some("run: ssh -MNf -S /tmp/down.sock down".into()),
            },
            Unreachable {
                host: "broken".into(),
                kind: UnreachableKind::Failed,
                why: "the master is down or its one slot is held".into(),
                remedy: Some("run ssh -O check with mule's configured ControlPath".into()),
            },
        ];

        let mut out = Vec::new();
        let mut err = Vec::new();
        render_jobs(
            &rows,
            &unreachable,
            0,
            true,
            false,
            false,
            false,
            &mut out,
            &mut err,
        );

        let json: serde_json::Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(json["items"].as_array().unwrap().len(), 1);
        let down = json["unreachable"].as_array().unwrap();
        assert_eq!(down.len(), 2);
        assert_eq!(down[0]["host"], "down");
        assert_eq!(down[0]["kind"], "no_master");
        assert_eq!(down[1]["host"], "broken");
        assert_eq!(down[1]["kind"], "failed");
        assert!(down[1]["remedy"].as_str().unwrap().contains("ssh -O check"));

        let stderr = String::from_utf8(err).unwrap();
        assert!(stderr.contains("down: unreachable (no control master)"));
        assert!(stderr.contains("broken: failed (the master is down or its one slot is held)"));
        assert_eq!(
            stderr.matches("hardware key").count(),
            1,
            "only NoMaster gets the hardware-key handback line: {stderr}"
        );
    }

    #[test]
    fn poll_json_is_typed_like_the_other_surfaces() {
        // Hand-rolled concatenation would stay valid for these fields and then
        // regress the moment a string needed escaping. serde is the contract
        // the other emitters already use.
        assert_eq!(
            poll_json(&State::Running, Some(7), 12, false),
            r#"{"state":"running","rc":null,"runtime_secs":7,"log_size":12}"#
        );
        assert_eq!(
            poll_json(&State::Done(5), Some(3), 0, true),
            r#"{"state":"done","rc":5,"runtime_secs":3,"log_size":0,"drained":true}"#
        );
        assert_eq!(
            poll_json(&State::Done(7), Some(1), 4, false),
            r#"{"state":"done","rc":7,"runtime_secs":1,"log_size":4,"drained":false}"#
        );
        assert_eq!(
            poll_json(&State::Orphan, None, 99, false),
            r#"{"state":"orphan","rc":null,"runtime_secs":null,"log_size":99}"#
        );
    }

    #[test]
    fn command_arguments_are_shell_quoted_without_changing_shell_strings() {
        assert_eq!(
            command_from_args(&["printf '[%s]' 'a b' c; echo".into()]),
            "printf '[%s]' 'a b' c; echo"
        );
        assert_eq!(
            command_from_args(&[
                "printf".into(),
                "[%s]".into(),
                "a b".into(),
                "".into(),
                "it's".into(),
            ]),
            "'printf' '[%s]' 'a b' '' 'it'\\''s'"
        );
    }

    #[test]
    fn display_command_truncates_on_character_boundaries() {
        const LIMIT: usize = 80;
        let exact = "é".repeat(LIMIT);
        let over = "é".repeat(LIMIT + 1);

        assert_eq!(display_command(&exact), exact);
        assert_eq!(
            display_command(&over),
            format!("{}…", "é".repeat(LIMIT - 1))
        );
    }

    #[test]
    fn display_command_collapses_whitespace() {
        assert_eq!(display_command("one\n\ttwo   three"), "one two three");
        assert_eq!(display_command(""), "");
    }

    /// `--full` exists so a person can read a long command without JSON.
    ///
    /// The table truncates at 80 characters so one job stays one scannable
    /// row, which is right for scanning and wrong for "what did this actually
    /// run". Before this, the only way to recover the text was `--json`, so a
    /// human debugging their own command had to pipe mule through a parser.
    ///
    /// Both paths still collapse whitespace: an embedded newline would split
    /// one job across rows that look like separate jobs. `--full` keeps every
    /// character, it does not keep the layout.
    #[test]
    fn full_keeps_the_whole_command_while_the_default_truncates() {
        let long = format!("echo {}", "x".repeat(120));

        let truncated = display_command(&long);
        assert!(truncated.ends_with('\u{2026}'), "{truncated:?}");
        assert_eq!(truncated.chars().count(), 80);

        let complete = collapse_whitespace(&long);
        assert_eq!(complete, long, "--full must not drop anything");
        assert!(!complete.contains('\u{2026}'));

        // Whitespace still collapses on the full path.
        assert_eq!(collapse_whitespace("a\n\tb  c"), "a b c");
    }

    #[test]
    fn a_missing_tool_is_recognised_in_each_shells_wording() {
        // bash, and macOS's /bin/sh, which is bash.
        assert!(looks_like_missing_tool(
            b"bash: line 1: lake: command not found\n"
        ));
        // dash, /bin/sh on Debian and Ubuntu. First caught by CI on
        // ubuntu-latest: the hint never fired there.
        assert!(looks_like_missing_tool(b"sh: 1: lake: not found\n"));
        assert!(!looks_like_missing_tool(b"error: build failed\n"));
    }
}
