use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use mule::config::Host;
use mule::wrapper::{Job, JobMode, dispatch_script};

struct TmuxServer {
    socket: String,
    socket_path: PathBuf,
    root: PathBuf,
}

impl TmuxServer {
    fn start() -> Self {
        // A monotonic counter, not a timestamp. `cargo test` runs these tests
        // as parallel threads and three of them can enter this function inside
        // one clock tick, so a nanosecond suffix collided: two servers shared a
        // socket and the second `keeper` session failed as a duplicate. Which
        // test failed varied per run -- the signature of a shared resource
        // rather than a flaky assertion.
        static SEQ: AtomicU32 = AtomicU32::new(0);
        let suffix = format!(
            "{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        );
        // Per-TEST socket, not per-process: `cargo test` runs these in
        // parallel threads, so a pid-only name gave every test the same server
        // and the second `keeper` session failed as a duplicate. The nanosecond
        // suffix is already unique, so reuse it.
        let socket = format!("mule-test-{suffix}");
        let root = std::env::temp_dir().join(format!("mule-test-state-{suffix}"));
        fs::create_dir_all(&root).unwrap();

        let status = Command::new("tmux")
            .args([
                "-L",
                &socket,
                "-f",
                "/dev/null",
                "new-session",
                "-d",
                "-s",
                "keeper",
            ])
            .status()
            .unwrap();
        assert!(status.success());

        let output = Command::new("tmux")
            .args(["-L", &socket, "display-message", "-p", "#{socket_path}"])
            .output()
            .unwrap();
        assert!(output.status.success());
        let socket_path = PathBuf::from(String::from_utf8(output.stdout).unwrap().trim());

        Self {
            socket,
            socket_path,
            root,
        }
    }

    fn run(&self, id: &str, command: &str, cwd: Option<&str>) -> PathBuf {
        self.run_capped_inner(id, command, cwd, 100 * 1024 * 1024)
    }

    /// Same, with an explicit log cap so the truncation path is reachable.
    fn run_capped(&self, id: &str, command: &str, max_log_bytes: u64) -> PathBuf {
        self.run_capped_inner(id, command, None, max_log_bytes)
    }

    fn run_capped_inner(
        &self,
        id: &str,
        command: &str,
        cwd: Option<&str>,
        max_log_bytes: u64,
    ) -> PathBuf {
        let host = Host {
            name: "local".into(),
            target: "local".into(),
            socket: PathBuf::new(),
            tmux_socket: self.socket.clone(),
            max_running: 4,
            default_cwd: None,
            keep_days: 14,
            max_log_bytes,
            max_job_secs: 0,
        };
        let job = Job {
            id: id.parse().unwrap(),
            cmd: command.into(),
            cwd: cwd.map(str::to_owned),
            max_secs: 0,
            metadata: mule::wrapper::JobMetadata::Managed { workstream: None },
            mode: JobMode::Pipe,
        };
        let script = dispatch_script(&host, &job).replace(
            &format!("{}/{id}", mule::wrapper::JOBS_ROOT),
            &self.root.join(id).display().to_string(),
        );
        let status = Command::new("sh")
            .args(["-c", &script])
            .stdin(Stdio::null())
            .status()
            .unwrap();
        assert!(status.success(), "dispatch failed: {script}");

        let state = self.root.join(id);
        let deadline = Instant::now() + Duration::from_secs(5);
        while !state.join("rc").exists() {
            assert!(Instant::now() < deadline, "timed out waiting for {id}");
            thread::sleep(Duration::from_millis(10));
        }
        // `rc` is written by the left end of the log pipeline, the log by the
        // right end, so `rc` can land before the last bytes do. The session
        // ends only when the whole pipeline has: wait for that before reading
        // the log (a loaded gate read an empty log here once).
        let session = format!("mule-{id}");
        while has_session(self, &session) {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {id} to end"
            );
            thread::sleep(Duration::from_millis(10));
        }
        state
    }

    fn start_tui(&self, id: &str, command: &str, max_log_bytes: u64) -> PathBuf {
        let host = Host {
            name: "local".into(),
            target: "local".into(),
            socket: PathBuf::new(),
            tmux_socket: self.socket.clone(),
            max_running: 4,
            default_cwd: None,
            keep_days: 14,
            max_log_bytes,
            max_job_secs: 0,
        };
        let job = Job {
            id: id.parse().unwrap(),
            cmd: command.into(),
            cwd: None,
            max_secs: 0,
            metadata: mule::wrapper::JobMetadata::Managed { workstream: None },
            mode: JobMode::Tui,
        };
        let script = dispatch_script(&host, &job).replace(
            &format!("{}/{id}", mule::wrapper::JOBS_ROOT),
            &self.root.join(id).display().to_string(),
        );
        let output = Command::new("sh").args(["-c", &script]).output().unwrap();
        assert!(
            output.status.success(),
            "dispatch failed: {script}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        self.root.join(id)
    }

    fn wait_done(&self, id: &str) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !self.root.join(id).join("rc").exists()
            || Command::new("tmux")
                .args([
                    "-L",
                    &self.socket,
                    "has-session",
                    "-t",
                    &format!("mule-{id}"),
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .is_ok_and(|status| status.success())
        {
            assert!(Instant::now() < deadline, "timed out waiting for {id}");
            thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for TmuxServer {
    fn drop(&mut self) {
        let _ = Command::new("tmux")
            .args(["-L", &self.socket, "kill-server"])
            .status();
        let _ = fs::remove_file(&self.socket_path);
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn read(path: impl AsRef<Path>) -> String {
    fs::read_to_string(path).unwrap()
}

#[test]
fn only_tui_dispatch_enables_extended_keys_on_the_private_server() {
    if Command::new("tmux").arg("-V").output().is_err() {
        return;
    }

    let ordinary = TmuxServer::start();
    ordinary.run("000097", "true", None);
    let ordinary_option = Command::new("tmux")
        .args([
            "-L",
            &ordinary.socket,
            "show-options",
            "-gv",
            "extended-keys",
        ])
        .output()
        .unwrap();
    assert!(ordinary_option.status.success());
    assert_eq!(ordinary_option.stdout, b"off\n");

    let tui = TmuxServer::start();
    tui.start_tui("000096", "sleep 30", 1024);
    let tui_option = Command::new("tmux")
        .args(["-L", &tui.socket, "show-options", "-gv", "extended-keys"])
        .output()
        .unwrap();
    assert!(tui_option.status.success());
    assert_eq!(tui_option.stdout, b"on\n");

    // Pi uses CSI-u for modified keys. `extended-keys on` alone leaves tmux's
    // format at xterm, which a real pi TUI reported verbatim as a warning
    // on its first screen. The private `-f /dev/null` server can never inherit
    // the user's setting, so TUI dispatch owns both halves of the protocol.
    let tui_format = Command::new("tmux")
        .args([
            "-L",
            &tui.socket,
            "show-options",
            "-gv",
            "extended-keys-format",
        ])
        .output()
        .unwrap();
    assert!(tui_format.status.success());
    assert_eq!(tui_format.stdout, b"csi-u\n");
}

#[test]
fn tui_wrapper_keeps_all_streams_on_the_pty_and_captures_early_output_and_input() {
    if Command::new("tmux").arg("-V").output().is_err() {
        return;
    }
    let server = TmuxServer::start();
    let id = "000099";
    let dir = server.start_tui(
        id,
        "[ -t 0 ] && [ -t 1 ] && [ -t 2 ] || exit 9; printf 'early\\n'; IFS= read -r answer; printf 'got:%s\\n' \"$answer\"",
        1024,
    );

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let screen = Command::new("tmux")
            .args([
                "-L",
                &server.socket,
                "capture-pane",
                "-p",
                "-t",
                &format!("mule-{id}"),
            ])
            .output()
            .unwrap();
        if String::from_utf8_lossy(&screen.stdout).contains("early") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "early output never reached the pane"
        );
        thread::sleep(Duration::from_millis(10));
    }
    let status = Command::new("tmux")
        .args([
            "-L",
            &server.socket,
            "send-keys",
            "-t",
            &format!("mule-{id}"),
            "hello",
            "Enter",
        ])
        .status()
        .unwrap();
    assert!(status.success());
    server.wait_done(id);

    assert_eq!(read(dir.join("mode")).trim(), "tui");
    assert_eq!(read(dir.join("rc")).trim(), "0");
    let transcript = read(dir.join("log"));
    assert!(transcript.contains("early"), "{transcript:?}");
    assert!(transcript.contains("got:hello"), "{transcript:?}");
    assert!(read(dir.join("screen")).contains("got:hello"));
}

#[test]
fn tui_transcript_cap_drains_without_killing_the_process() {
    if Command::new("tmux").arg("-V").output().is_err() {
        return;
    }
    let server = TmuxServer::start();
    let id = "000098";
    let dir = server.start_tui(
        id,
        "i=0; while [ $i -lt 4000 ]; do printf 0123456789; i=$((i+1)); done; printf survived > \"$HOME/mule-tui-survived-000098\"; exit 4",
        1024,
    );
    server.wait_done(id);

    assert_eq!(read(dir.join("rc")).trim(), "4");
    assert_eq!(fs::metadata(dir.join("log")).unwrap().len(), 1024);
    assert!(dir.join("truncated").exists());
    assert!(
        std::path::Path::new(&std::env::var("HOME").unwrap())
            .join("mule-tui-survived-000098")
            .exists()
    );
    fs::remove_file(
        std::path::Path::new(&std::env::var("HOME").unwrap()).join("mule-tui-survived-000098"),
    )
    .ok();
}

#[test]
fn generated_wrapper_runs_jobs_on_a_real_private_tmux_server() {
    if Command::new("tmux").arg("-V").output().is_err() {
        eprintln!("skipping real tmux wrapper test: tmux is not on PATH");
        return;
    }

    let server = TmuxServer::start();

    let hello = server.run("000001", "echo hello", None);
    assert_eq!(read(hello.join("rc")).trim(), "0");
    assert_eq!(read(hello.join("log")).trim(), "hello");
    assert_eq!(read(hello.join("cmd")), "echo hello");

    let exit_three = server.run("000002", "exit 3", None);
    assert_eq!(read(exit_three.join("rc")).trim(), "3");

    let quoted = r#"VAR='value with spaces'; printf '%s\n' "\"quoted\" $VAR""#;
    let round_trip = server.run("000003", quoted, None);
    assert_eq!(
        read(round_trip.join("log")).trim(),
        "\"quoted\" value with spaces"
    );
    assert_eq!(read(round_trip.join("cmd")), quoted);

    let bad_cwd = server.run(
        "000004",
        "echo this-must-not-run",
        Some("/mule/nonexistent/directory"),
    );
    assert_ne!(read(bad_cwd.join("rc")).trim(), "0");
    assert!(
        !bad_cwd.join("log").exists() || !read(bad_cwd.join("log")).contains("this-must-not-run")
    );

    // A cwd containing a space, proven end to end rather than only on the
    // string. Unquoted interpolation splits it into two words, so `cd` either
    // fails or lands somewhere else entirely -- and landing somewhere else is
    // the silent one.
    let spaced = server.root.join("a dir with spaces");
    fs::create_dir_all(&spaced).unwrap();
    let in_spaced = server.run("000005", "pwd", Some(spaced.to_str().unwrap()));
    assert_eq!(read(in_spaced.join("rc")).trim(), "0");
    // Compare the trailing component rather than the whole path: on macOS the
    // temp dir lives under a `/var -> /private/var` symlink, so `pwd` (logical)
    // and `canonicalize()` (physical) legitimately disagree on the prefix. What
    // is being tested is that the spaced segment survived intact.
    let landed = read(in_spaced.join("log")).trim().to_string();
    assert!(
        landed.ends_with("/a dir with spaces"),
        "the job must run in the spaced directory, not a prefix of it: {landed}"
    );
}

#[test]
fn a_capped_log_truncates_without_killing_the_job() {
    if Command::new("tmux").arg("-V").output().is_err() {
        eprintln!("skipping capped-log test: tmux is not on PATH");
        return;
    }
    let server = TmuxServer::start();

    // Write far past the cap, then exit 4. Both must hold: the log is capped,
    // and `rc` is the JOB's code.
    //
    // Two shell traps live here, both measured. `sh` has no PIPESTATUS, so a
    // naive `cmd | head` reports head's 0 for every failing job. And `head`
    // alone closes the pipe, so the job dies of SIGPIPE -- rc 141 rather than 4.
    // A cap must truncate output, never terminate work.
    let dir = server.run_capped(
        "000010",
        "i=0; while [ $i -lt 4000 ]; do echo 0123456789012345678901234567890123456789; i=$((i+1)); done; exit 4",
        1024,
    );

    assert_eq!(read(dir.join("rc")).trim(), "4", "rc must be the job's own");
    // `rc` lands when the job exits; the capping pipeline writes `truncated`
    // after it drains the overflow, so the marker can trail `rc` under load.
    // Wait for it rather than racing it, or this fails only when the machine is
    // busy.
    let deadline = Instant::now() + Duration::from_secs(5);
    while !dir.join("truncated").exists() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    let log_len = fs::metadata(dir.join("log")).unwrap().len();
    assert_eq!(log_len, 1024, "log must be capped exactly");
    assert!(
        dir.join("truncated").exists(),
        "truncation must be recorded, not silent"
    );
}

/// Wait for `path`, which a job on the private server creates.
fn wait_for(path: &Path) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !path.exists() {
        assert!(Instant::now() < deadline, "no {}", path.display());
        thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn output_past_the_cap_never_reaches_the_disk() {
    if Command::new("tmux").arg("-V").output().is_err() {
        return;
    }
    let server = TmuxServer::start();
    // Look while the job still runs: `.overflow` is deleted when it ends, so
    // only a live job shows what a runaway one costs. Once `wrote` exists, all
    // but a pipe buffer of the 8MB has been read by the wrapper.
    let job = |tag: &str| {
        let gate = server.root.join(tag);
        let cmd = format!(
            "yes 0123456789 | head -c 8388608; : > '{0}.wrote'; \
             while [ ! -f '{0}.go' ]; do sleep 0.02; done; exit 4",
            gate.display()
        );
        (cmd, gate.with_extension("wrote"), gate.with_extension("go"))
    };
    let check = |dir: &Path| {
        wait_for(&dir.join(".overflow"));
        let len = |name: &str| fs::metadata(dir.join(name)).unwrap().len();
        assert_eq!(len("log"), 1024);
        assert!(len(".overflow") <= 1, "{} bytes spilled", len(".overflow"));
    };
    let ended = |dir: &Path| {
        assert_eq!(read(dir.join("rc")).trim(), "4", "rc must be the job's own");
        assert_eq!(fs::metadata(dir.join("log")).unwrap().len(), 1024);
        assert!(dir.join("truncated").exists());
        assert!(!dir.join(".overflow").exists());
    };

    let (cmd, wrote, go) = job("pipe");
    thread::scope(|scope| {
        let run = scope.spawn(|| server.run_capped("000013", &cmd, 1024));
        wait_for(&wrote);
        check(&server.root.join("000013"));
        fs::write(&go, "").unwrap();
        ended(&run.join().unwrap());
    });

    let (cmd, wrote, go) = job("tui");
    let dir = server.start_tui("000014", &cmd, 1024);
    wait_for(&wrote);
    check(&dir);
    fs::write(&go, "").unwrap();
    server.wait_done("000014");
    ended(&dir);
}

#[test]
fn only_output_past_the_cap_is_flagged() {
    if Command::new("tmux").arg("-V").output().is_err() {
        return;
    }
    let server = TmuxServer::start();
    let run = |id: &str, bytes: u32| {
        let cmd = format!("head -c {bytes} /dev/zero; exit 3");
        let dir = server.run_capped(id, &cmd, 1024);
        assert_eq!(read(dir.join("rc")).trim(), "3");
        assert_eq!(fs::metadata(dir.join("log")).unwrap().len(), 1024);
        assert!(!dir.join(".overflow").exists());
        dir.join("truncated").exists()
    };
    assert!(!run("000015", 1024), "output of exactly the cap is whole");
    assert!(run("000017", 1024 + 1024 * 1024));

    // One byte over is seen only if the first `head` leaves it in the pipe.
    // GNU head does; BSD (macOS) and busybox head read ahead through stdio, so
    // there an overrun smaller than that read is not flagged (SPEC § Log size).
    let left = Command::new("sh")
        .args([
            "-c",
            "head -c 1025 /dev/zero | { head -c 1024 >/dev/null; wc -c; }",
        ])
        .output()
        .unwrap();
    let head_is_exact = String::from_utf8_lossy(&left.stdout).trim() == "1";
    assert_eq!(run("000016", 1025), head_is_exact);
}

#[test]
fn home_relative_cwds_actually_land_in_the_home_directory() {
    if Command::new("tmux").arg("-V").output().is_err() {
        return;
    }
    let server = TmuxServer::start();

    // Executed, not inspected. The string-level test proves the script SHAPE;
    // this proves the shell agrees -- which is the half that was wrong before,
    // where `cd "~/"` looked reasonable and failed at runtime with rc 1 and an
    // empty log.
    let home = std::env::var("HOME").unwrap();
    for (i, cwd) in ["~", "~/", "$HOME", "${HOME}"].iter().enumerate() {
        let dir = server.run(&format!("00002{i}"), "pwd", Some(cwd));
        assert_eq!(
            read(dir.join("rc")).trim(),
            "0",
            "cwd {cwd:?} must not fail the job"
        );
        assert_eq!(
            read(dir.join("log")).trim(),
            home,
            "cwd {cwd:?} must land in the home directory"
        );
    }

    // A home-relative SUB-path, including one with a space: expansion and
    // quoting must both hold at once.
    let spaced = std::path::Path::new(&home).join("mule test dir");
    fs::create_dir_all(&spaced).unwrap();
    for (i, cwd) in ["~/mule test dir", "$HOME/mule test dir"]
        .iter()
        .enumerate()
    {
        let dir = server.run(&format!("00003{i}"), "pwd", Some(cwd));
        assert_eq!(read(dir.join("rc")).trim(), "0", "cwd {cwd:?} failed");
        assert!(
            read(dir.join("log")).trim().ends_with("/mule test dir"),
            "cwd {cwd:?} must land in the spaced sub-directory"
        );
    }
    fs::remove_dir_all(&spaced).ok();
}

#[test]
fn a_script_larger_than_a_tmux_command_still_runs() {
    if Command::new("tmux").arg("-V").output().is_err() {
        return;
    }
    // tmux refuses a `new-session` command over ~16KB ("command too long").
    // Inlining the encoded script into that command capped jobs at ~12KB, so a
    // real launcher script -- T3 Code's is ~20KB -- could not be dispatched.
    let server = TmuxServer::start();
    let padding = format!("# {}\n", "x".repeat(200)).repeat(200);
    let dir = server.run("000012", &format!("{padding}echo big; exit 5"), None);
    assert_eq!(read(dir.join("rc")).trim(), "5");
    assert_eq!(read(dir.join("log")).trim(), "big");
}

#[test]
fn a_short_log_is_untouched_and_unflagged() {
    if Command::new("tmux").arg("-V").output().is_err() {
        return;
    }
    let server = TmuxServer::start();
    let dir = server.run_capped("000011", "echo small; exit 0", 1024);
    assert_eq!(read(dir.join("rc")).trim(), "0");
    assert_eq!(read(dir.join("log")).trim(), "small");
    assert!(
        !dir.join("truncated").exists(),
        "an uncapped log must not be flagged"
    );
}

/// Does the private server still have `name`?
fn has_session(server: &TmuxServer, name: &str) -> bool {
    Command::new("tmux")
        .args(["-L", &server.socket, "has-session", "-t", name])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

/// Run the real `rm <id>` script against this server and its state root.
///
/// `path` lets a test put a shim ahead of the real `tmux`.
fn rm_one(server: &TmuxServer, id: &str, path: Option<&Path>) -> std::process::Output {
    let host = Host {
        name: "local".into(),
        target: "local".into(),
        socket: PathBuf::new(),
        tmux_socket: server.socket.clone(),
        max_running: 4,
        default_cwd: None,
        keep_days: 14,
        max_log_bytes: 1024,
        max_job_secs: 0,
    };
    let script = mule::jobs::remove_one_script(&host, &id.parse().unwrap()).replace(
        &format!("{}/{id}", mule::wrapper::JOBS_ROOT),
        &server.root.join(id).display().to_string(),
    );
    let mut cmd = Command::new("sh");
    cmd.args(["-c", &script]).stdin(Stdio::null());
    if let Some(dir) = path {
        let old = std::env::var("PATH").unwrap_or_default();
        cmd.env("PATH", format!("{}:{old}", dir.display()));
    }
    cmd.output().unwrap()
}

/// Dispatch a job that stays alive, with its watchdog session.
fn start_running(server: &TmuxServer, id: &str) {
    let host = Host {
        name: "local".into(),
        target: "local".into(),
        socket: PathBuf::new(),
        tmux_socket: server.socket.clone(),
        max_running: 4,
        default_cwd: None,
        keep_days: 14,
        max_log_bytes: 1024,
        max_job_secs: 120,
    };
    let job = Job {
        id: id.parse().unwrap(),
        cmd: "sleep 60".into(),
        cwd: None,
        max_secs: 120,
        metadata: mule::wrapper::JobMetadata::Managed { workstream: None },
        mode: JobMode::Pipe,
    };
    let script = dispatch_script(&host, &job).replace(
        &format!("{}/{id}", mule::wrapper::JOBS_ROOT),
        &server.root.join(id).display().to_string(),
    );
    let status = Command::new("sh")
        .args(["-c", &script])
        .stdin(Stdio::null())
        .status()
        .unwrap();
    assert!(status.success(), "dispatch failed: {script}");
    let deadline = Instant::now() + Duration::from_secs(5);
    while !(has_session(server, &format!("mule-{id}"))
        && has_session(server, &format!("watch-{id}")))
    {
        assert!(Instant::now() < deadline, "sessions for {id} never started");
        thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn rm_stops_a_running_job_and_removes_its_state() {
    if Command::new("tmux").arg("-V").output().is_err() {
        eprintln!("skipping real tmux rm test: tmux is not on PATH");
        return;
    }
    let server = TmuxServer::start();
    start_running(&server, "00000a");

    let out = rm_one(&server, "00000a", None);

    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "00000a");
    assert!(!has_session(&server, "mule-00000a"));
    assert!(!has_session(&server, "watch-00000a"));
    assert!(!server.root.join("00000a").exists());
}

#[test]
fn rm_of_a_missing_job_exits_zero() {
    if Command::new("tmux").arg("-V").output().is_err() {
        eprintln!("skipping real tmux rm test: tmux is not on PATH");
        return;
    }
    let server = TmuxServer::start();

    let out = rm_one(&server, "00000b", None);

    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out.stdout.is_empty());
}

#[test]
fn rm_with_an_unremovable_state_file_exits_one_and_keeps_the_evidence() {
    if Command::new("tmux").arg("-V").output().is_err() {
        eprintln!("skipping real tmux rm test: tmux is not on PATH");
        return;
    }
    use std::os::unix::fs::PermissionsExt;
    let server = TmuxServer::start();
    let id = "00000c";
    server.run(id, "echo done", None);
    // A file inside a 0500 directory cannot be unlinked, so `rm -rf` fails
    // partway. (Root ignores modes, so this test cannot bite as root.)
    let locked = server.root.join(id).join("locked");
    fs::create_dir_all(&locked).unwrap();
    fs::write(locked.join("evidence"), "x").unwrap();
    fs::set_permissions(&locked, fs::Permissions::from_mode(0o500)).unwrap();
    let rooted = fs::write(locked.join("probe"), "x").is_ok();

    let out = rm_one(&server, id, None);

    // Restore so TmuxServer::drop can clean up.
    fs::set_permissions(&locked, fs::Permissions::from_mode(0o700)).unwrap();
    if rooted {
        eprintln!("skipping: modes are not enforced for this user");
        return;
    }
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("could not be removed"), "{stderr}");
    assert!(out.stdout.is_empty(), "no id may be reported as removed");
    assert!(locked.join("evidence").exists(), "evidence must be kept");
}

#[test]
fn rm_with_a_session_that_survives_kill_exits_one_and_names_it() {
    let Ok(real) = Command::new("which").arg("tmux").output() else {
        eprintln!("skipping real tmux rm test: no `which`");
        return;
    };
    if !real.status.success() {
        eprintln!("skipping real tmux rm test: tmux is not on PATH");
        return;
    }
    let real = String::from_utf8(real.stdout).unwrap().trim().to_string();
    let server = TmuxServer::start();
    let id = "00000d";
    start_running(&server, id);

    // A shim that swallows kill-session for the job session only. The watchdog
    // is killed for real, so the failure message must name exactly one.
    let shim = server.root.join("shim");
    fs::create_dir_all(&shim).unwrap();
    let tmux = shim.join("tmux");
    fs::write(
        &tmux,
        format!(
            "#!/bin/sh\ncase \"$*\" in *kill-session*\"-t mule-{id}\"*) exit 0;; esac\nexec {real} \"$@\"\n"
        ),
    )
    .unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&tmux, fs::Permissions::from_mode(0o755)).unwrap();
    }

    let out = rm_one(&server, id, Some(&shim));

    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains(&format!("mule-{id}")), "{stderr}");
    assert!(!stderr.contains(&format!("watch-{id}")), "{stderr}");
    assert!(
        has_session(&server, &format!("mule-{id}")),
        "not killed again"
    );
    assert!(
        server.root.join(id).join("cmd").exists(),
        "a live job keeps its state dir"
    );
}

#[test]
fn rm_with_a_failing_tmux_client_exits_one_and_keeps_the_job() {
    if Command::new("tmux").arg("-V").output().is_err() {
        eprintln!("skipping real tmux rm test: tmux is not on PATH");
        return;
    }
    use std::os::unix::fs::PermissionsExt;
    let server = TmuxServer::start();
    let id = "00000d";
    start_running(&server, id);
    // A client that cannot talk to a live server (version skew, unsafe socket
    // directory) fails every command with exit 1 -- the same status as "no
    // such session". Reading that as absence deleted a live job's state.
    let shim = server.root.join("shim");
    fs::create_dir_all(&shim).unwrap();
    let tmux = shim.join("tmux");
    fs::write(
        &tmux,
        "#!/bin/sh\necho 'protocol version mismatch (client 8, server 7)' >&2\nexit 1\n",
    )
    .unwrap();
    fs::set_permissions(&tmux, fs::Permissions::from_mode(0o755)).unwrap();

    let out = rm_one(&server, id, Some(&shim));

    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("cannot verify session state"), "{stderr}");
    assert!(stderr.contains("protocol version mismatch"), "{stderr}");
    assert!(out.stdout.is_empty(), "no id may be reported as removed");
    assert!(has_session(&server, &format!("mule-{id}")), "job must live");
    assert!(server.root.join(id).join("cmd").exists(), "state kept");
}

#[test]
fn rm_with_an_unsearchable_state_parent_exits_one_and_keeps_the_evidence() {
    if Command::new("tmux").arg("-V").output().is_err() {
        eprintln!("skipping real tmux rm test: tmux is not on PATH");
        return;
    }
    use std::os::unix::fs::PermissionsExt;
    let server = TmuxServer::start();
    let id = "00000e";
    server.run(id, "echo done", None);
    let evidence = server.root.join(id).join("rc");
    assert!(evidence.exists());
    // With the parent at 0000, `[ -d <parent>/<id> ]` is false although the
    // directory exists. (Root ignores modes, so this cannot bite as root.)
    fs::set_permissions(&server.root, fs::Permissions::from_mode(0o000)).unwrap();
    let rooted = fs::read_dir(&server.root).is_ok();

    let out = rm_one(&server, id, None);

    fs::set_permissions(&server.root, fs::Permissions::from_mode(0o700)).unwrap();
    if rooted {
        eprintln!("skipping: modes are not enforced for this user");
        return;
    }
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("cannot verify state dir"), "{stderr}");
    assert!(out.stdout.is_empty(), "no id may be reported as removed");
    assert!(evidence.exists(), "evidence must be kept");
}

#[test]
fn rm_proves_absence_when_the_tmux_server_is_gone() {
    if Command::new("tmux").arg("-V").output().is_err() {
        eprintln!("skipping real tmux rm test: tmux is not on PATH");
        return;
    }
    // Both spellings of "no server" are the normal state after the last job
    // ends, so each must still prove absence: `no server running` (socket file
    // left behind) and `error connecting to ... No such file or directory`
    // (socket file gone).
    for (id, unlink_socket) in [("00000f", false), ("000010", true)] {
        let server = TmuxServer::start();
        server.run(id, "echo done", None);
        let kill = Command::new("tmux")
            .args(["-L", &server.socket, "kill-server"])
            .status()
            .unwrap();
        assert!(kill.success());
        if unlink_socket {
            let _ = fs::remove_file(&server.socket_path);
        }

        let out = rm_one(&server, id, None);

        assert!(
            out.status.success(),
            "unlink_socket={unlink_socket}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), id);
        assert!(!server.root.join(id).exists());
    }
}
