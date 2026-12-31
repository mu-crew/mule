//! `mule rm --done <id>...`: best-effort batched removal of provably finished
//! jobs (spec 2026-12-11-pi-aggressive-job-pruning § 1).
//!
//! The remote script is run for real under `sh` against a scratch state dir
//! and a private tmux server (a `Fake` would return canned output whatever
//! script it was handed). The CLI's argument validation is driven through the
//! binary.

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use mule::config::Host;
use mule::jobs::{Target, remove, remove_done_script};
use mule::transport::{Fake, Output as Out};
use mule::wrapper::JobId;

fn scratch(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("mule-rmdone-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn host(tmux_socket: &str) -> Host {
    Host {
        name: "rmdone".into(),
        target: "dev".into(),
        socket: "/tmp/mule.sock".into(),
        tmux_socket: tmux_socket.into(),
        max_running: 4,
        default_cwd: None,
        keep_days: 14,
        max_log_bytes: 100 * 1024 * 1024,
        max_job_secs: 0,
    }
}

fn id(s: &str) -> JobId {
    s.parse().unwrap()
}

fn tmux_available() -> bool {
    Command::new("tmux")
        .arg("-V")
        .output()
        .is_ok_and(|o| o.status.success())
}

fn run_script(state: &Path, path: Option<&str>, script: &str) -> Output {
    let mut cmd = Command::new("sh");
    cmd.arg("-c").arg(script).env("XDG_STATE_HOME", state);
    if let Some(p) = path {
        cmd.env("PATH", p);
    }
    cmd.output().unwrap()
}

fn job(state: &Path, id: &str, rc: Option<&str>) -> PathBuf {
    let d = state.join("mule/jobs").join(id);
    std::fs::create_dir_all(&d).unwrap();
    if let Some(rc) = rc {
        std::fs::write(d.join("rc"), rc).unwrap();
    }
    d
}

#[test]
fn removes_only_provably_finished_jobs_and_spares_the_rest() {
    if !tmux_available() {
        eprintln!("skipping: tmux is not on PATH");
        return;
    }
    let state = scratch("mix");
    let sock = format!("mule-rmdone-{}", std::process::id());
    let tmux = |args: &[&str]| {
        Command::new("tmux")
            .args(["-L", &sock, "-f", "/dev/null"])
            .args(args)
            .status()
            .unwrap()
    };
    job(&state, "aaaaa1", Some("0\n")); // finished: goes
    job(&state, "aaaaa2", Some("137")); // finished: goes
    job(&state, "bbbbb1", None); // running / orphan: no rc
    job(&state, "bbbbb2", Some("")); // empty rc
    job(&state, "bbbbb3", Some("x1")); // not a number
    let pending = job(&state, "bbbbb4", Some("0"));
    std::fs::write(pending.join("pending"), "").unwrap();
    std::fs::create_dir_all(job(&state, "bbbbb5", None).join("rc")).unwrap(); // non-regular rc
    let rc = job(&state, "bbbbb6", Some("0")).join("rc");
    std::fs::set_permissions(&rc, std::fs::Permissions::from_mode(0o000)).unwrap();
    let unreadable = std::fs::File::open(&rc).is_err();
    if !unreadable {
        eprintln!("skipping unreadable rc case: modes are not enforced for this user");
        std::fs::remove_file(rc).unwrap();
        std::fs::remove_dir(state.join("mule/jobs/bbbbb6")).unwrap();
    }
    job(&state, "cccccc", Some("0")); // finished but mule-<id> alive
    job(&state, "dddddd", Some("0")); // finished but watch-<id> alive
    assert!(tmux(&["new-session", "-d", "-s", "mule-cccccc", "sleep 60"]).success());
    assert!(tmux(&["new-session", "-d", "-s", "watch-dddddd", "sleep 60"]).success());

    let ids = [
        "aaaaa1", "aaaaa2", "bbbbb1", "bbbbb2", "bbbbb3", "bbbbb4", "bbbbb5", "bbbbb6", "cccccc",
        "dddddd", "eeeeee", // never existed
    ]
    .map(id);
    let script = remove_done_script(&host(&sock), &ids);
    let out = run_script(&state, None, &script);
    tmux(&["kill-server"]);

    let stdout = String::from_utf8_lossy(&out.stdout);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(stdout.lines().collect::<Vec<_>>(), ["aaaaa1", "aaaaa2"]);
    let left: Vec<String> = {
        let mut v: Vec<_> = std::fs::read_dir(state.join("mule/jobs"))
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        v.sort();
        v
    };
    let mut expected = vec!["bbbbb1", "bbbbb2", "bbbbb3", "bbbbb4", "bbbbb5"];
    if unreadable {
        expected.push("bbbbb6");
    }
    expected.extend(["cccccc", "dddddd"]);
    assert_eq!(left, expected);
    let _ = std::fs::remove_dir_all(state);
}

#[test]
fn missing_jobs_root_exits_0() {
    let state = scratch("noroot");
    let script = remove_done_script(&host("mule-rmdone-none"), &[id("aaaaa1")]);
    let out = run_script(&state, None, &script);
    assert_eq!(out.status.code(), Some(0));
    assert!(out.stdout.is_empty());
}

#[test]
fn a_failed_session_list_exits_1_and_deletes_nothing() {
    let state = scratch("badtmux");
    let bin = state.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    let tmux = bin.join("tmux");
    std::fs::write(
        &tmux,
        "#!/bin/sh\necho 'protocol version mismatch' >&2\nexit 1\n",
    )
    .unwrap();
    std::fs::set_permissions(&tmux, std::fs::Permissions::from_mode(0o755)).unwrap();
    let d = job(&state, "aaaaa1", Some("0"));
    let script = remove_done_script(&host("mule"), &[id("aaaaa1")]);
    let path = format!("{}:/usr/bin:/bin", bin.display());
    let out = run_script(&state, Some(&path), &script);
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
    assert!(d.exists());
    let _ = std::fs::remove_dir_all(state);
}

#[test]
fn a_failed_inventory_cannot_certify_pending_absence() {
    let state = scratch("badfind");
    let bin = state.join("bin");
    std::fs::create_dir(&bin).unwrap();
    let find = bin.join("find");
    let d = job(&state, "aaaaa1", Some("0"));
    std::fs::write(d.join("pending"), "").unwrap();
    std::fs::write(&find, "#!/bin/sh\nprintf '%s/rc\\n' \"$2\"\nexit 1\n").unwrap();
    std::fs::set_permissions(&find, std::fs::Permissions::from_mode(0o755)).unwrap();

    let script = remove_done_script(&host("mule-rmdone-none"), &[id("aaaaa1")]);
    let path = format!("{}:/usr/bin:/bin", bin.display());
    let out = run_script(&state, Some(&path), &script);
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
    assert!(d.exists());
    std::fs::remove_dir_all(state).unwrap();
}

#[test]
fn done_validates_every_emitted_line_as_a_job_id() {
    let h = host("mule");
    let fake = Fake::new();
    fake.push(Out::ok("aaaaa1\nbbbbb2\n"));
    let got = remove(&fake, &h, &Target::Done(vec![id("aaaaa1"), id("bbbbb2")])).unwrap();
    assert_eq!(got, ["aaaaa1", "bbbbb2"]);

    let fake = Fake::new();
    fake.push(Out::ok("aaaaa1\n1\n"));
    assert!(remove(&fake, &h, &Target::Done(vec![id("aaaaa1")])).is_err());

    // `--all` keeps its unvalidated contract.
    let fake = Fake::new();
    fake.push(Out::ok("whatever\n"));
    assert_eq!(remove(&fake, &h, &Target::AllDone).unwrap(), ["whatever"]);
}

// -- binary-level argument validation ---------------------------------------------

fn mule(args: &[&str]) -> Output {
    let dir = scratch("cli");
    let config = dir.join("config.toml");
    std::fs::write(
        &config,
        "[hosts.dev]\ntarget = \"dev\"\nsocket = \"/tmp/mule-rmdone-none.sock\"\n",
    )
    .unwrap();
    // A stub ssh that fails loudly: validation must reject before any ssh.
    let ssh = dir.join("ssh");
    std::fs::write(&ssh, "#!/bin/sh\necho SSH-WAS-CALLED >&2\nexit 255\n").unwrap();
    std::fs::set_permissions(&ssh, std::fs::Permissions::from_mode(0o755)).unwrap();
    Command::new(env!("CARGO_BIN_EXE_mule"))
        .arg("--config")
        .arg(&config)
        .args(args)
        .env("PATH", format!("{}:/usr/bin:/bin", dir.display()))
        .env("XDG_STATE_HOME", &dir)
        .output()
        .unwrap()
}

fn rejected(args: &[&str]) -> String {
    let out = mule(args);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{args:?} was accepted");
    assert_ne!(
        out.status.code(),
        Some(3),
        "{args:?} reached the master check: {err}"
    );
    assert!(
        !err.contains("SSH-WAS-CALLED"),
        "{args:?} reached ssh: {err}"
    );
    err.into_owned()
}

#[test]
fn rm_rejects_malformed_forms_before_touching_ssh() {
    rejected(&["rm", "--done"]);
    rejected(&["rm", "aaaaa1", "bbbbb2"]);
    rejected(&["rm", "--retry-for", "5", "aaaaa1", "bbbbb2"]);
    rejected(&["rm", "--done", "--all"]);
    rejected(&["rm", "--done", "--retry-for", "5", "aaaaa1"]);
    rejected(&["rm", "--all", "aaaaa1"]);
    rejected(&["rm", "--done", "nothex"]);
    // clap cannot express "one of a positional or a flag is required", so
    // mule itself has to say what to do rather than dump a bare usage line.
    let err = rejected(&["rm"]);
    assert!(err.contains("mule rm <id>"), "{err}");
    assert!(err.contains("mule rm --all"), "{err}");
}
