//! Test layer 2 for `mule exec`: the real wrapper and the real collect script,
//! on a private tmux server (`-L ... -f /dev/null`), with no ssh.
//!
//! `Fake` answers every script the same way, so it cannot see whether the
//! script exec builds actually splits the streams, caps the log, or removes the
//! job. Here the transport is `sh -c` on this machine and the host's job root
//! is a temp dir, so the scripts run for real.

mod common;

use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use common::local::{Local, LocalTmux, scratch, tmux_available, write_exec};
use mule::config::Host;
use mule::exec::{Request, finish, start};
use mule::transport::{MuxOp, Output, Transport};
use mule::wrapper::{JobId, Token};

/// Runs every script locally, with the job root pointed at `state`.
struct Timed {
    local: Local,
    /// The longest any one script ran. `Transport::run` holds the ticket for
    /// exactly this long, so it is the channel outage a caller can cause.
    longest: Mutex<Duration>,
    /// A `sleep` that logs each call to `sleeps` before sleeping, first on
    /// every locked script's PATH. A deliberate wait shows up here at its
    /// asked-for length, however loaded the machine is; wall time does not
    /// separate that from a slow fork.
    sleeps: PathBuf,
    /// The sleep the shim hands off to, for a job that must not be logged.
    real_sleep: PathBuf,
}

impl Timed {
    fn new(state: PathBuf) -> Self {
        let shim = state.join("shim");
        std::fs::create_dir_all(&shim).unwrap();
        let real = std::env::split_paths(&std::env::var_os("PATH").unwrap())
            .map(|dir| dir.join("sleep"))
            .find(|path| path.is_file())
            .expect("a sleep on PATH");
        let sleep = shim.join("sleep");
        let sleeps = state.join("sleeps");
        let quote = |path: &std::path::Path| mule::cli::shell_quote(path.to_str().unwrap());
        write_exec(
            &sleep,
            format!(
                "#!/bin/sh\necho \"$*\" >> {}\nexec {} \"$@\"\n",
                quote(&sleeps),
                quote(&real)
            ),
        )
        .unwrap();
        let mut local = Local::new(&state);
        local.path_prefix = Some(shim);
        Self {
            local,
            sleeps,
            longest: Mutex::new(Duration::ZERO),
            real_sleep: real,
        }
    }

    /// Every `sleep` a locked script asked for, as its arguments.
    fn sleeps(&self) -> Vec<String> {
        std::fs::read_to_string(&self.sleeps)
            .map(|s| s.lines().map(str::to_string).collect())
            .unwrap_or_default()
    }
}

impl Transport for Timed {
    fn run_unlocked(&self, host: &Host, script: &str) -> anyhow::Result<Output> {
        let started = Instant::now();
        let out = self.local.run_unlocked(host, script)?;
        let mut longest = self.longest.lock().unwrap();
        *longest = (*longest).max(started.elapsed());
        Ok(out)
    }

    fn mux_op(&self, host: &Host, op: MuxOp) -> anyhow::Result<Output> {
        self.local.mux_op(host, op)
    }
}

struct Server {
    host: Host,
    tmux: LocalTmux,
    transport: Timed,
    root: PathBuf,
}

impl Server {
    fn start(max_log_bytes: u64) -> Self {
        let root = scratch("exec-l2");
        let tmux = LocalTmux::new("exec");
        let mut host = tmux.host();
        host.name = tmux.socket.clone();
        host.max_log_bytes = max_log_bytes;
        Self {
            host,
            tmux,
            transport: Timed::new(root.clone()),
            root,
        }
    }

    /// The whole exec, as the CLI composes it, minus signals.
    fn exec(&self, id: &str, cmd: &str, cwd: Option<&str>) -> (i32, String, String) {
        let id: JobId = id.parse().unwrap();
        let request = Request {
            cmd,
            cwd,
            max_secs: None,
        };
        start(
            &self.transport,
            &self.host,
            id.clone(),
            &Token::new(),
            &request,
        )
        .unwrap();
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let code = finish(
            &self.transport,
            &self.host,
            &id,
            // The real pause: the settle bound is wall-clock.
            &std::thread::sleep,
            &mut out,
            &mut err,
        )
        .unwrap();
        (
            code,
            String::from_utf8(out).unwrap(),
            String::from_utf8(err).unwrap(),
        )
    }

    fn job_dir(&self, id: &str) -> PathBuf {
        self.root.join("mule/jobs").join(id)
    }

    fn has_session(&self, name: &str) -> bool {
        self.tmux.has_session(name)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self
            .tmux
            .command(&["kill-server"])
            .stderr(Stdio::null())
            .status();
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

#[test]
fn the_real_wrapper_splits_stdout_and_stderr_and_keeps_the_exit_code() {
    if !tmux_available() {
        eprintln!("skipping: tmux is not on PATH");
        return;
    }
    let server = Server::start(1 << 20);

    let (code, out, err) = server.exec("e20001", "echo to-out; echo to-err >&2; exit 3", None);

    assert_eq!(code, 3);
    assert_eq!(out, "to-out\n", "stdout carries only the command's stdout");
    assert_eq!(err, "to-err\n", "stderr carries only the command's stderr");
}

#[test]
fn the_job_and_its_sessions_are_gone_afterwards() {
    if !tmux_available() {
        return;
    }
    let server = Server::start(1 << 20);

    server.exec("e20002", "echo hi", None);

    assert!(
        !server.job_dir("e20002").exists(),
        "state dir must be removed"
    );
    assert!(!server.has_session("mule-e20002"));
    assert!(!server.has_session("watch-e20002"));
}

#[test]
fn a_bad_cwd_leaves_its_reason_on_the_first_line_of_stderr() {
    if !tmux_available() {
        return;
    }
    let server = Server::start(1 << 20);

    let (code, out, err) = server.exec("e20003", "echo must-not-run", Some("/mule/nonexistent"));

    assert_ne!(code, 0);
    assert!(out.is_empty(), "the command must not have run: {out:?}");
    // The reason, as `ssh host cmd` would give it, and nothing from mule first.
    let first = err.lines().next().unwrap_or_default();
    assert!(first.contains("nonexistent"), "{err:?}");
}

#[test]
fn a_log_past_the_cap_exits_seven_with_the_capped_prefix_on_stdout() {
    if !tmux_available() {
        return;
    }
    let server = Server::start(1024);

    let (code, out, err) = server.exec(
        "e20004",
        "i=0; while [ $i -lt 4000 ]; do echo 0123456789012345678901234567890123456789; i=$((i+1)); done; exit 4",
        None,
    );

    assert_eq!(code, 7, "truncated output must not report the job's code");
    assert_eq!(out.len(), 1024);
    assert!(err.contains("max_log_bytes"), "{err:?}");
    assert!(!server.job_dir("e20004").exists());
}

#[test]
fn an_error_stream_past_the_cap_is_also_truncated_and_exits_seven() {
    if !tmux_available() {
        return;
    }
    let server = Server::start(1024);

    let (code, _, err) = server.exec(
        "e20005",
        "i=0; while [ $i -lt 400 ]; do echo 0123456789012345678901234567890123456789 >&2; i=$((i+1)); done",
        None,
    );

    assert_eq!(code, 7);
    assert!(err.starts_with("0123456789"), "{err:?}");
    assert!(
        err.len() < 1024 + 200,
        "stderr is bounded: {} bytes",
        err.len()
    );
}

#[test]
fn env_prefixed_argv_reaches_the_remote_shell_with_the_env_applied() {
    if !tmux_available() {
        return;
    }
    let server = Server::start(1 << 20);
    let args = [
        "env",
        "K=v",
        "sh",
        "-c",
        "printf '%s|%s' \"$K\" \"$0\"",
        "a b",
    ]
    .map(String::from);
    let command = mule::cli::command_from_args(&args);

    let (code, out, _) = server.exec("e20006", &command, None);

    assert_eq!((code, out.as_str()), (0, "v|a b"));
}

#[test]
fn a_binary_log_survives_the_round_trip() {
    if !tmux_available() {
        return;
    }
    let server = Server::start(1 << 20);

    let id: JobId = "e20007".parse().unwrap();
    start(
        &server.transport,
        &server.host,
        id.clone(),
        &Token::new(),
        &Request {
            cmd: "printf '\\000\\377a\\n'",
            cwd: None,
            max_secs: None,
        },
    )
    .unwrap();
    let mut out = Vec::new();
    finish(
        &server.transport,
        &server.host,
        &id,
        &std::thread::sleep,
        &mut out,
        &mut Vec::new(),
    )
    .unwrap();

    assert_eq!(out, b"\x00\xffa\n");
}

#[test]
fn a_background_child_holding_stdout_is_exit_seven_without_sleeping_in_the_lock() {
    if !tmux_available() {
        return;
    }
    let server = Server::start(1 << 20);

    // The reviewer's repro: rc lands at once, but `sleep 30 &` keeps the log
    // pipeline -- and so the session -- open. This used to hold the ticket for
    // ~14s in the collect and then return rc 0 with an empty stdout.
    // Let the job sleep without recording it as a locked script's sleep.
    const CHILD: Duration = Duration::from_secs(30);
    let cmd = format!(
        "'{}' {} & echo hi",
        server.transport.real_sleep.display(),
        CHILD.as_secs()
    );
    let started = Instant::now();
    let (code, out, err) = server.exec("e20008", &cmd, None);

    assert_eq!(code, 7, "stdout may be incomplete, so not the job's rc 0");
    assert!(err.contains("output incomplete"), "{err:?}");
    assert!(
        out.is_empty() || out == "hi\n",
        "a prefix of the output, never garbage: {out:?}"
    );
    // A probe on a loaded machine exceeded 2s without sleeping. Check that
    // nothing sleeps under the ticket, not whether this machine forks quickly.
    let sleeps = server.transport.sleeps();
    assert!(sleeps.is_empty(), "a locked script slept: {sleeps:?}");
    // A wait with no `sleep` -- a blocking read of the pipeline, a spin on
    // the session -- holds the ticket for most of the child's life; a
    // waitless call, even on a loaded Mac, took 2.2s at most.
    let longest = *server.transport.longest.lock().unwrap();
    assert!(
        longest < CHILD / 2,
        "a locked call ran {longest:?}; the ticket is held for all of it"
    );
    // The settle bound is 5s of wall clock, probes included; the rest is one
    // collect. What this shows is that exec stops waiting well short of the
    // 30s child. Whether the bound is wall-clock rather than a pause count is
    // pinned deterministically, by probe count, in layer 1
    // (`the_settle_bound_counts_probe_time_not_just_requested_pauses`). A 6s
    // ceiling here measured the machine instead: 7.1s and 8.7s under 3
    // parallel layer-3 suites at load average 54-140.
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(20),
        "the settle bound is wall-clock: {elapsed:?}"
    );
    // Removed deliberately, background child included.
    assert!(!server.job_dir("e20008").exists());
    assert!(!server.has_session("mule-e20008"));
}

#[test]
fn a_removal_that_fails_is_a_fatal_error_not_the_commands_exit_code() {
    if !tmux_available() {
        return;
    }
    use std::os::unix::fs::PermissionsExt;
    let server = Server::start(1 << 20);
    let id: JobId = "e2000a".parse().unwrap();
    start(
        &server.transport,
        &server.host,
        id.clone(),
        &Token::new(),
        &Request {
            cmd: "true",
            cwd: None,
            max_secs: None,
        },
    )
    .unwrap();
    // A file inside a 0500 directory cannot be unlinked, so `rm -rf` fails
    // partway. (Root ignores modes, so this cannot bite as root.)
    let dir = server.job_dir("e2000a");
    let locked = dir.join("locked");
    std::fs::create_dir_all(&locked).unwrap();
    std::fs::write(locked.join("evidence"), "x").unwrap();
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o500)).unwrap();
    if std::fs::write(locked.join("probe"), "x").is_ok() {
        eprintln!("skipping: modes are not enforced for this user");
        return;
    }

    let result = finish(
        &server.transport,
        &server.host,
        &id,
        &std::thread::sleep,
        &mut Vec::new(),
        &mut Vec::new(),
    );

    // Restore so the fixture can clean up.
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o700)).unwrap();
    // Before: Ok(0) with only a stderr line -- mu would read success and
    // delete its handle while the job's state was still on the host.
    let error = result.expect_err("a failed removal must not report the command's rc");
    let text = format!("{error:#}");
    assert!(text.contains("could not remove"), "{text}");
    assert!(text.contains("could not be removed"), "{text}");
    assert_eq!(mule::errors::exit_code(&error), 1);
    assert!(locked.join("evidence").exists(), "evidence must be kept");
}

#[test]
fn an_ordinary_exec_holds_no_locked_call_past_a_second() {
    if !tmux_available() {
        return;
    }
    let server = Server::start(1 << 20);

    // A wall-clock bound of 1s around each locked call failed at load 86-173
    // (1.00-1.65s for scripts that do no waiting), so this proves "no locked
    // call waits" two ways, neither of which a loaded machine can trip:
    //
    // 1. No locked script sleeps. The job's own sleep names the real binary,
    //    so it bypasses the shim the job inherits through the tmux server.
    // 2. No locked call spans most of the job. A wait for the job by any
    //    means -- a polling loop, `tmux wait-for`, a blocking read -- holds the
    //    ticket for nearly all of JOB; the slowest waitless call seen under
    //    load was 1.65s, under half of it.
    const JOB: Duration = Duration::from_secs(4);
    let cmd = format!(
        "'{}' {}; echo late",
        server.transport.real_sleep.display(),
        JOB.as_secs()
    );

    let (code, out, _) = server.exec("e20009", &cmd, None);

    assert_eq!((code, out.as_str()), (0, "late\n"));
    let sleeps = server.transport.sleeps();
    assert!(sleeps.is_empty(), "a locked script slept: {sleeps:?}");
    let longest = *server.transport.longest.lock().unwrap();
    assert!(longest < JOB * 3 / 4, "a locked call ran {longest:?}");
}

#[test]
fn a_job_killed_while_its_log_drains_is_exit_seven() {
    if !tmux_available() {
        return;
    }
    // The command is done (rc 0) and past the cap, but a child it left holds
    // the pipeline open, so neither marker is written yet; then the session is
    // killed. Its absence used to read as a finished log.
    let server = Server::start(10);
    let id: JobId = "e2000a".parse().unwrap();
    let request = Request {
        cmd: "printf 0123456789abcdef; (sleep 30) & exit 0",
        cwd: None,
        max_secs: None,
    };
    start(
        &server.transport,
        &server.host,
        id.clone(),
        &Token::new(),
        &request,
    )
    .unwrap();
    let killed = std::cell::Cell::new(false);
    let (mut out, mut err) = (Vec::new(), Vec::new());

    let code = finish(
        &server.transport,
        &server.host,
        &id,
        &|pause| {
            std::thread::sleep(pause);
            if !killed.get() && server.job_dir("e2000a").join("rc").exists() {
                killed.set(true);
                mule::jobs::kill(&server.transport, &server.host, &id).unwrap();
            }
        },
        &mut out,
        &mut err,
    )
    .unwrap();

    assert!(killed.get());
    let err = String::from_utf8(err).unwrap();
    assert_eq!(code, 7, "{err}");
    assert!(err.contains("output incomplete"), "{err}");
}
