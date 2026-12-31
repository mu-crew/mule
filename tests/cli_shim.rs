//! Verbs of the real binary whose behaviour needs a real shell and a real
//! tmux, but no ssh connection of its own: layer 2, over [`ShimHost`]. What
//! only a session-capped `sshd` can show stays in `tests/local_sshd.rs` and
//! `tests/remote_verbs.rs`.

mod common;

use std::path::PathBuf;

use common::local::{ShimHost, stderr, stdout, tmux_available, wait_until};

fn skip() -> bool {
    if tmux_available() {
        return false;
    }
    eprintln!("skipping: tmux is not on PATH");
    true
}

fn is_id(text: &str) -> bool {
    text.len() == 6
        && text
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

fn dispatched(host: &ShimHost, args: &[&str]) -> String {
    let out = host.mule(args);
    assert!(out.status.success(), "{args:?}: {}", stderr(&out));
    let id = stdout(&out);
    assert!(is_id(&id), "{args:?}: {id:?}");
    id
}

fn artifact(host: &ShimHost, id: &str, name: &str) -> String {
    std::fs::read_to_string(host.jobs().join(id).join(name)).unwrap_or_default()
}

fn await_session(host: &ShimHost, id: &str) {
    wait_until("the session", 20, || {
        host.tmux.has_session(&format!("mule-{id}"))
    });
}

fn await_rc(host: &ShimHost, id: &str) {
    wait_until("rc", 20, || host.jobs().join(id).join("rc").exists());
}

/// A finished, running or orphaned job as files alone.
fn seed(host: &ShimHost, id: &str, rc: Option<&str>) -> PathBuf {
    let dir = host.jobs().join(id);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("cmd"), "true").unwrap();
    if let Some(rc) = rc {
        std::fs::write(dir.join("rc"), rc).unwrap();
    }
    dir
}

// -- no master ------------------------------------------------------------------

#[test]
fn without_a_master_every_verb_says_how_to_open_one_and_runs_nothing() {
    let host = ShimHost::new("cli-nomaster");
    host.master_down(true);
    let job_file = host.dir.join("lease.job");
    let job_file = job_file.to_str().unwrap();
    let spec = format!(
        "{}:{}",
        host.dir.join("l.sock").display(),
        host.dir.join("r.sock").display()
    );

    for verb in [
        &["run", "echo hi"][..],
        &["poll", "abc123"],
        &["poll", "abc123", "--json"],
        &["wait", "abc123"],
        &["tail", "abc123"],
        &["kill", "abc123"],
        &["rm", "abc123"],
        &["exec", "true"],
        &["forward", "--unix", &spec],
        &[
            "run",
            "--lease",
            "--job-file",
            job_file,
            "--human",
            "--",
            "sleep 60",
        ],
        &[
            "run",
            "--lease",
            "--attach",
            "abc123",
            "--job-file",
            job_file,
        ],
    ] {
        let out = host.mule(verb);
        let text = stderr(&out);
        assert_eq!(
            out.status.code(),
            Some(3),
            "{verb:?} must exit 3 without a master: {text}"
        );
        assert!(text.contains("ssh -MNf"), "{verb:?}: {text}");
        assert!(
            text.contains("tap a hardware key"),
            "{verb:?} must say a human is needed: {text}"
        );
        assert!(
            out.stdout.is_empty(),
            "{verb:?} must keep stdout clean for scripting"
        );
    }
    // No host claimed an id for the lease, so there is none to hand anyone.
    assert!(!std::path::Path::new(job_file).exists());
    assert!(!host.jobs().exists(), "no job state");

    // The exceptions, asserted rather than trusted: "which of my hosts can I
    // use right now" is the question these verbs answer, so a down master is
    // their ANSWER, not their failure. Exit 3 here would make `ls` useless in
    // exactly the situation a caller reaches for it.
    for verb in [&["ls"][..], &["host", "list"]] {
        let out = host.mule(verb);
        let text = stderr(&out);
        assert_eq!(
            out.status.code(),
            Some(0),
            "{verb:?} reports a down master rather than failing on it: {text}"
        );
        assert!(
            text.contains("ssh -MNf"),
            "{verb:?} must still name the fix: {text}"
        );
    }
    let out = host.mule(&["unforward", "--unix", &spec]);
    assert_eq!(out.status.code(), Some(0), "idempotent, master or not");

    assert_eq!(
        host.ssh_calls(),
        Vec::<String>::new(),
        "no session was tried"
    );
}

// -- run: what goes to stdout and stderr -------------------------------------------

#[test]
fn a_dispatch_prints_only_the_id_and_hints_that_can_be_pasted() {
    if skip() {
        return;
    }
    let host = ShimHost::new("cli-hints");

    let out = host.mule(&["run", "sleep 30"]);
    assert!(out.status.success(), "{}", stderr(&out));
    let text = String::from_utf8_lossy(&out.stdout);
    let id = text.trim();
    assert!(
        is_id(id) && text.len() == 7,
        "stdout must be six hex characters and a newline: {text:?}"
    );
    let hints = stderr(&out);
    assert!(hints.contains(&format!("mule wait {id}")), "{hints}");
    assert!(hints.contains(&format!("mule tail {id}")), "{hints}");

    let quiet = host.mule(&["--quiet", "run", "true"]);
    assert!(quiet.status.success());
    assert!(is_id(&stdout(&quiet)));
    assert_eq!(stderr(&quiet), "", "--quiet must suppress hints");

    // A TUI's hints carry the caller's workstream into a shell command.
    let sentinel = host.dir.join("hint-expanded-workstream");
    let workstream = format!("crew '$(touch {})'", sentinel.display());
    let tui = |args: &[&str]| {
        let out = host
            .command(args)
            .env("MU_WORKSTREAM", &workstream)
            .output()
            .unwrap();
        assert!(out.status.success(), "{args:?}: {}", stderr(&out));
        (stdout(&out), stderr(&out))
    };
    let (id, hints) = tui(&["run", "--tui", "sleep 30"]);
    for want in [
        format!("TUI job {id} is interactive"),
        format!("mule tail {id}"),
        format!("select mule-{id}"),
        "--host 'shim'".into(),
        format!("-w 'crew '\\''$(touch {})'\\'''", sentinel.display()),
        format!("--agent mule-{id})\""),
        format!("mule kill --rm {id}"),
    ] {
        assert!(hints.contains(&want), "no {want:?} in {hints}");
    }
    assert!(
        !sentinel.exists(),
        "rendering the hint executed workstream text"
    );
    let (id, hints) = tui(&["--quiet", "run", "--tui", "true"]);
    assert!(is_id(&id), "{id:?}");
    assert_eq!(hints, "", "--quiet must suppress TUI hints");
}

#[test]
fn a_mule_flag_after_the_command_warns_but_still_runs() {
    if skip() {
        return;
    }
    let host = ShimHost::new("cli-flagpos");

    // `mule run ls --wait` sends `--wait` to `ls`, which must stay true --
    // otherwise no command could take a flag mule also has. But it failed
    // silently: the job dispatched, no output appeared because `--wait` never
    // reached mule, and `ls` exited 1 on the unknown flag, which reads as a
    // mule bug rather than a usage mistake.
    let out = host.mule(&["run", "echo", "hi", "--wait"]);
    assert!(out.status.success(), "{}", stderr(&out));
    let warning = stderr(&out);
    assert!(
        warning.contains("--wait went to the command"),
        "must warn about the swallowed flag: {warning}"
    );
    assert!(
        warning.contains("mule run --wait echo"),
        "must show the corrected form: {warning}"
    );
    // The command really did receive it, so the warning is accurate.
    let id = stdout(&out);
    await_rc(&host, &id);
    assert_eq!(artifact(&host, &id, "cmd").trim(), "'echo' 'hi' '--wait'");

    for args in [
        // `--` is the caller asserting the flags are the command's. Without
        // this the escape hatch would nag on every use.
        &["run", "--", "echo", "hi", "--wait"][..],
        // Correct usage stays silent, and a flag mule does not own is not its
        // business.
        &["run", "--wait", "echo", "quiet"],
        &["run", "ls", "-la"],
    ] {
        let out = host.mule(args);
        assert!(out.status.success(), "{args:?}: {}", stderr(&out));
        assert!(
            !stderr(&out).contains("went to the command"),
            "{args:?} must not warn: {}",
            stderr(&out)
        );
    }
}

// -- a job's state and code ----------------------------------------------------------

#[test]
fn poll_prints_each_state_with_the_commands_that_follow_from_it() {
    if skip() {
        return;
    }
    let host = ShimHost::new("cli-poll");
    let poll = |id: &str| {
        let out = host.mule(&["poll", id]);
        (stdout(&out), stderr(&out))
    };
    let named = |hint: &str, wants: &[String]| {
        for want in wants {
            assert!(hint.contains(want), "no {want:?} in {hint}");
        }
    };

    // Running: no rc, session alive.
    let running = dispatched(&host, &["run", "sleep 30"]);
    await_session(&host, &running);
    let (state, hint) = poll(&running);
    assert_eq!(state, "running", "{hint}");
    named(
        &hint,
        &[
            format!("mule wait {running}"),
            format!("mule tail {running} -f"),
        ],
    );

    // Done: rc present, and the code is the job's.
    let done = dispatched(&host, &["run", "echo hi; exit 6"]);
    await_rc(&host, &done);
    let (state, hint) = poll(&done);
    assert_eq!(state, "6", "{hint}");
    named(
        &hint,
        &[format!("mule tail {done}"), format!("mule rm {done}")],
    );

    // Orphan: a command, no rc and no session, on a server that answers.
    let orphan = "0f0f01";
    seed(&host, orphan, None);
    let (state, hint) = poll(orphan);
    assert_eq!(state, "orphan", "{hint}");
    named(
        &hint,
        &[
            "no exit code will arrive".into(),
            format!("mule tail {orphan}"),
            format!("mule rm {orphan}"),
        ],
    );

    // rc wins over a live session: a job that finished between the two reads
    // is done, not running.
    let racing = dispatched(&host, &["run", "sleep 30"]);
    await_session(&host, &racing);
    std::fs::write(host.jobs().join(&racing).join("rc"), "3\n").unwrap();
    let (state, hint) = poll(&racing);
    assert!(host.tmux.has_session(&format!("mule-{racing}")));
    assert_eq!(state, "3", "rc must take precedence: {hint}");
}

#[test]
fn a_successful_job_reports_zero_and_kill_keeps_a_finished_jobs_code() {
    if skip() {
        return;
    }
    let host = ShimHost::new("cli-rc");

    // `mule run true` reported rc 1. The wrapper ended with
    // `[ -s .overflow ] && echo 1 > truncated`, and that test is the last
    // command in the pipeline, so an empty overflow file made it exit 1 -- which
    // became the job's status. Every successful job was affected.
    for cmd in ["true", "ls", "echo hi", "printf ''"] {
        let id = dispatched(&host, &["run", cmd]);
        await_rc(&host, &id);
        assert_eq!(artifact(&host, &id, "rc").trim(), "0", "`{cmd}`");
        assert_eq!(
            stdout(&host.mule(&["poll", &id])),
            "0",
            "`{cmd}` must report success, not the truncation check's status"
        );
    }

    // The job may finish between the decision to kill and the kill itself. The
    // `[ -f rc ] ||` guard is what stops mule replacing a real exit code with
    // 137 -- losing the actual result of completed work.
    let id = dispatched(&host, &["run", "echo done; exit 5"]);
    await_rc(&host, &id);
    assert_eq!(artifact(&host, &id, "rc").trim(), "5");
    let out = host.mule(&["kill", &id]);
    assert!(
        out.status.success(),
        "kill of a finished job must succeed: {}",
        stderr(&out)
    );
    assert_eq!(
        artifact(&host, &id, "rc").trim(),
        "5",
        "kill must not overwrite a completed job's rc with 137"
    );
}

#[test]
fn exec_exits_seven_when_the_log_is_capped() {
    if skip() {
        return;
    }
    let host = ShimHost::new("cli-exec-cap");
    let mut config = std::fs::read_to_string(&host.config).unwrap();
    config.push_str("max_log_bytes = 1024\n");
    std::fs::write(&host.config, config).unwrap();

    let line = "0123456789012345678901234567890123456789";
    let out = host.mule(&[
        "exec",
        &format!("i=0; while [ $i -lt 500 ]; do echo {line}; i=$((i+1)); done"),
    ]);

    assert_eq!(out.status.code(), Some(7), "{}", stderr(&out));
    let whole = format!("{line}\n").repeat(500);
    assert_eq!(
        String::from_utf8_lossy(&out.stdout),
        whole[..1024],
        "the first 1024 bytes, and no more"
    );
    assert!(stderr(&out).contains("max_log_bytes"), "{}", stderr(&out));
}

// -- a TUI job ---------------------------------------------------------------------------

#[test]
fn a_tui_job_takes_input_and_tail_reads_its_screen_or_its_transcript() {
    if skip() {
        return;
    }
    let host = ShimHost::new("cli-tui");
    let clears = |bytes: &[u8]| bytes.windows(4).any(|w| w == b"\x1b[2J");

    let id = dispatched(
        &host,
        &[
            "--quiet",
            "run",
            "--tui",
            "[ -t 0 ] && [ -t 1 ] && [ -t 2 ] || exit 9; printf 'first\\n'; \
             printf '\\033[2Jvisible\\n'; IFS= read -r answer; printf 'answer:%s\\n' \"$answer\"",
        ],
    );
    // Early output reaches the live screen, which is what `tail` reads.
    let mut live = Vec::new();
    wait_until("the running screen", 20, || {
        let out = host.mule(&["tail", &id]);
        live = out.stdout;
        out.status.success() && String::from_utf8_lossy(&live).contains("visible")
    });
    assert!(
        !clears(&live),
        "default TUI tail must be a readable screen snapshot: {live:?}"
    );

    // Following a screen makes no sense; the error says what does.
    let out = host.mule(&["tail", "-f", &id]);
    assert!(!out.status.success());
    assert!(out.stdout.is_empty());
    let error = stderr(&out);
    assert!(error.contains(&format!("mule tail {id}")), "{error}");
    assert!(
        error.contains("muster pick-and-connect --mode agents"),
        "{error}"
    );
    assert!(!error.contains("--transcript"), "{error}");

    let sent = host
        .tmux
        .command(&[
            "send-keys",
            "-t",
            &format!("mule-{id}"),
            "remote-input",
            "Enter",
        ])
        .status()
        .unwrap();
    assert!(sent.success());
    await_rc(&host, &id);
    wait_until("the saved screen and the session's end", 20, || {
        host.jobs().join(&id).join("screen").exists()
            && !host.tmux.has_session(&format!("mule-{id}"))
    });
    assert_eq!(stdout(&host.mule(&["poll", &id])), "0");
    assert_eq!(artifact(&host, &id, "mode").trim(), "tui");
    let log = artifact(&host, &id, "log");
    assert!(log.contains("first"), "{log:?}");
    assert!(log.contains("answer:remote-input"), "{log:?}");
    let screen = artifact(&host, &id, "screen");
    assert!(screen.contains("answer:remote-input"), "{screen:?}");

    let completed = host.mule(&["tail", &id]);
    assert!(completed.status.success());
    assert!(
        stdout(&completed).contains("answer:remote-input"),
        "completed tail must read the saved screen: {:?}",
        completed.stdout
    );
    assert!(!clears(&completed.stdout), "{:?}", completed.stdout);
    let transcript = host.mule(&["tail", "--transcript", "--all", &id]);
    assert!(transcript.status.success());
    assert!(
        clears(&transcript.stdout),
        "explicit transcript must preserve terminal bytes: {:?}",
        transcript.stdout
    );
}

// -- rm --done ------------------------------------------------------------------------------

#[test]
fn rm_done_removes_a_large_batch_in_request_order() {
    if skip() {
        return;
    }
    let host = ShimHost::new("cli-rmscale");
    let jobs: Vec<_> = (0..200)
        .rev()
        .map(|i| {
            let id = format!("{i:06x}");
            let dir = seed(&host, &id, Some("0\n\n"));
            (id, dir)
        })
        .collect();
    let pending = seed(&host, "ff0001", Some("0\n"));
    std::os::unix::fs::symlink("missing", pending.join("pending")).unwrap();
    let corrupt = seed(&host, "ff0002", Some("0\n1\n"));
    let live = seed(&host, "ff0003", Some("0\n"));
    let started = host
        .tmux
        .command(&[
            "-f",
            "/dev/null",
            "new-session",
            "-d",
            "-s",
            "watch-ff0003",
            "sleep 60",
        ])
        .status()
        .unwrap();
    assert!(started.success());

    let expected: Vec<_> = jobs.iter().map(|(id, _)| id.as_str()).collect();
    let mut args = vec!["rm", "--done", "ff0001", "ff0002"];
    args.extend(&expected[..100]);
    args.extend(["ff0003", "ff0004", expected[0]]);
    args.extend(&expected[100..]);
    let out = host.mule(&args);
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(
        String::from_utf8_lossy(&out.stdout)
            .lines()
            .collect::<Vec<_>>(),
        expected
    );
    assert!(jobs.iter().all(|(_, dir)| !dir.exists()));
    assert!(pending.exists() && corrupt.exists() && live.exists());
}
