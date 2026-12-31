//! Regressions in the remote scripts, driven for real (layer 2): a state root
//! with a space, an id that is already another job's, a watchdog or a log
//! write that fails, a cwd that ends in a newline, a job newer than the clock.

mod common;

use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::Command;

use common::local::{
    Local, LocalTmux, ShimHost, scratch, stderr, stdout, tmux_available, wait_until,
};
use mule::config::{Config, Host};
use mule::errors::MuleError;
use mule::jobs::{Removal, Target, kill, remove, remove_owned};
use mule::probe::{Cause, Fetch, Probe, State, probe};
use mule::run::{Dispatched, dispatch, dispatch_new};
use mule::tail::{Selection, follow, once, once_mode_aware};
use mule::wrapper::{Job, JobId, JobMetadata, JobMode, Token};

macro_rules! require_tmux {
    () => {
        if !tmux_available() {
            eprintln!("skipping: tmux is not on PATH");
            return;
        }
    };
}

fn id(id: &str) -> JobId {
    id.parse().unwrap()
}

fn job(id: &str, cmd: &str) -> Job {
    Job {
        id: id.parse().unwrap(),
        cmd: cmd.into(),
        cwd: None,
        max_secs: 0,
        metadata: JobMetadata::Human,
        mode: JobMode::Pipe,
    }
}

fn start(local: &Local, host: &Host, job: Job) -> anyhow::Result<Dispatched> {
    dispatch(local, host, job, None, false, &mut std::io::sink())
}

/// Wait for the job's session to end, then probe it.
fn ended(local: &Local, tmux: &LocalTmux, host: &Host, job: &str) -> Probe {
    wait_until("the job to end", 20, || {
        local.jobs().join(job).join("rc").exists() && !tmux.has_session(&format!("mule-{job}"))
    });
    probe(local, host, &id(job), Fetch::StateOnly).unwrap()
}

fn on_path(tool: &str) -> bool {
    find(tool).is_some()
}

fn find(tool: &str) -> Option<PathBuf> {
    std::env::split_paths(&std::env::var_os("PATH").unwrap())
        .map(|dir| dir.join(tool))
        .find(|path| path.is_file())
}

fn which(tool: &str) -> PathBuf {
    find(tool).unwrap_or_else(|| panic!("no {tool} on PATH"))
}

/// A directory with one executable `name` in it, to put first on `PATH`.
fn tool(dir: &Path, name: &str, body: &str) -> PathBuf {
    let bin = dir.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    common::local::write_exec(bin.join(name), body).unwrap();
    std::fs::set_permissions(bin.join(name), std::fs::Permissions::from_mode(0o755)).unwrap();
    bin
}

#[test]
fn every_verb_works_under_a_state_root_with_a_space_in_every_shell() {
    require_tmux!();
    for shell in ["sh", "bash", "dash", "zsh"] {
        if !on_path(shell) {
            eprintln!("skipping {shell}: not on PATH");
            continue;
        }
        let tmux = LocalTmux::new("space");
        let host = tmux.host();
        let mut local = Local::new(&scratch("core space").join("state root"));
        local.shell = shell;

        let capped = Job {
            max_secs: 60,
            ..job("aaaa01", "echo from-the-job")
        };
        start(&local, &host, capped).unwrap_or_else(|e| panic!("{shell}: {e:#}"));
        let done = ended(&local, &tmux, &host, "aaaa01");
        assert_eq!(
            (done.state, done.drained),
            (State::Done(0), true),
            "{shell}"
        );
        let mut log = Vec::new();
        once(&local, &host, &id("aaaa01"), Selection::All, &mut log).unwrap();
        assert_eq!(log, b"from-the-job\n", "{shell}");

        let go = local.state.join("go");
        let tui = Job {
            mode: JobMode::Tui,
            ..job(
                "aaaa02",
                &format!(
                    "echo from-the-pane; until [ -e '{}' ]; do sleep 0.1; done; exit 3",
                    go.display()
                ),
            )
        };
        start(&local, &host, tui).unwrap_or_else(|e| panic!("{shell}: {e:#}"));
        let screen = || {
            let mut screen = Vec::new();
            once_mode_aware(&local, &host, &id("aaaa02"), Selection::All, &mut screen).unwrap();
            String::from_utf8(screen).unwrap()
        };
        wait_until("the live screen", 20, || screen().contains("from-the-pane"));
        std::fs::write(&go, "").unwrap();
        let done = ended(&local, &tmux, &host, "aaaa02");
        assert_eq!(
            (done.state, done.drained),
            (State::Done(3), true),
            "{shell}"
        );
        assert_eq!(screen().trim_end(), "from-the-pane", "{shell}: saved");
        let mut transcript = Vec::new();
        once(
            &local,
            &host,
            &id("aaaa02"),
            Selection::All,
            &mut transcript,
        )
        .unwrap();
        assert_eq!(
            String::from_utf8_lossy(&transcript),
            "from-the-pane\r\n",
            "{shell}"
        );

        start(&local, &host, job("aaaa03", "sleep 60")).unwrap();
        assert_eq!(kill(&local, &host, &id("aaaa03")).unwrap(), 137, "{shell}");
        let killed = probe(&local, &host, &id("aaaa03"), Fetch::StateOnly).unwrap();
        assert_eq!(
            (killed.state, killed.cause),
            (State::Done(137), Some(Cause::Killed)),
            "{shell}"
        );
        for job in ["aaaa01", "aaaa02", "aaaa03"] {
            remove(&local, &host, &Target::One(id(job))).unwrap();
            assert!(!local.jobs().join(job).exists(), "{shell}");
        }
    }
}

#[test]
fn an_id_that_is_a_finished_jobs_leaves_that_job_alone() {
    require_tmux!();
    let tmux = LocalTmux::new("dupdone");
    let (host, local) = (tmux.host(), Local::new(&scratch("core-dupdone")));
    start(&local, &host, job("bbbb01", "echo old; exit 9")).unwrap();
    ended(&local, &tmux, &host, "bbbb01");

    let error = start(&local, &host, job("bbbb01", "echo new")).unwrap_err();

    assert!(mule::run::id_in_use(&error), "{error:#}");
    let dir = local.jobs().join("bbbb01");
    assert_eq!(std::fs::read_to_string(dir.join("rc")).unwrap(), "9\n");
    assert_eq!(std::fs::read_to_string(dir.join("log")).unwrap(), "old\n");

    // The caller that can, takes another id.
    let new = dispatch_new(
        &local,
        &host,
        job("bbbb01", "echo new"),
        None,
        false,
        &mut std::io::sink(),
    )
    .unwrap()
    .into_id();
    assert_ne!(new.as_str(), "bbbb01");
    assert_eq!(
        ended(&local, &tmux, &host, new.as_str()).state,
        State::Done(0)
    );
}

#[test]
fn an_id_that_is_a_running_jobs_leaves_that_job_running() {
    require_tmux!();
    let tmux = LocalTmux::new("duplive");
    let (host, local) = (tmux.host(), Local::new(&scratch("core-duplive")));
    start(&local, &host, job("bbbb02", "sleep 60")).unwrap();

    let error = start(&local, &host, job("bbbb02", "true")).unwrap_err();
    assert!(mule::run::id_in_use(&error), "{error:#}");
    assert!(tmux.has_session("mule-bbbb02"), "not ours to kill");
    assert!(local.jobs().join("bbbb02/cmd").exists());

    // The same session with its state elsewhere: `mkdir` cannot see it, tmux
    // does. Nothing is killed, and the dir this dispatch made goes.
    let other = Local::new(&scratch("core-duplive-other"));
    let error = start(&other, &host, job("bbbb02", "true")).unwrap_err();
    assert!(mule::run::id_in_use(&error), "{error:#}");
    assert!(tmux.has_session("mule-bbbb02"), "not ours to kill");
    assert!(!other.jobs().join("bbbb02").exists());
}

#[test]
fn a_key_held_under_the_id_just_drawn_is_that_job_not_this_ones_claim() {
    require_tmux!();
    let tmux = LocalTmux::new("dupkey");
    let (host, local) = (tmux.host(), Local::new(&scratch("core-dupkey")));
    let key = "k1".parse().unwrap();
    let keyed = |cmd| {
        dispatch(
            &local,
            &host,
            job("bbbb03", cmd),
            Some(&key),
            false,
            &mut std::io::sink(),
        )
    };
    assert_eq!(keyed("exit 4").unwrap(), Dispatched::New(id("bbbb03")));
    ended(&local, &tmux, &host, "bbbb03");

    assert_eq!(keyed("exit 5").unwrap(), Dispatched::Existing(id("bbbb03")));
    assert_eq!(
        ended(&local, &tmux, &host, "bbbb03").state,
        State::Done(4),
        "nothing was dispatched over it"
    );
}

fn claim(
    local: &Local,
    host: &Host,
    job: &str,
    key: Option<&str>,
) -> anyhow::Result<mule::run::Claim> {
    let key = key.map(|key| key.parse().unwrap());
    mule::run::claim(local, host, &id(job), &Token::new(), key.as_ref())
}

#[test]
fn a_keyed_claim_never_takes_another_jobs_dir() {
    require_tmux!();
    let tmux = LocalTmux::new("dupclaim");
    let (host, local) = (tmux.host(), Local::new(&scratch("core-dupclaim")));
    start(&local, &host, job("bbbb04", "true")).unwrap();
    ended(&local, &tmux, &host, "bbbb04");

    let error = claim(&local, &host, "bbbb04", Some("k2")).unwrap_err();

    assert!(
        matches!(
            error.downcast_ref::<MuleError>(),
            Some(MuleError::IdInUse { .. })
        ),
        "{error:#}"
    );
    assert!(mule::run::claimed_nothing(&error), "so its id is forgotten");
    assert!(!local.jobs().join("bbbb04/key").exists());
}

#[test]
fn a_job_whose_watchdog_cannot_start_does_not_run() {
    require_tmux!();
    for mode in [JobMode::Pipe, JobMode::Exec, JobMode::Tui] {
        let tmux = LocalTmux::new("nowatch");
        let (host, dir) = (tmux.host(), scratch("core-nowatch"));
        let mut local = Local::new(&dir);
        // A tmux that starts every session but the watchdog's. A job's pane
        // has the `PATH` its server started with.
        local.path_prefix = Some(tool(
            &dir,
            "tmux",
            &format!(
                "#!/bin/sh\nfor arg; do [ \"$arg\" = watch-cccc01 ] && exit 1; done\nexec '{}' \"$@\"\n",
                which("tmux").display()
            ),
        ));
        let ran = dir.join("ran");
        let capped = Job {
            max_secs: 60,
            mode,
            ..job("cccc01", &format!("touch '{}'", ran.display()))
        };
        start(&local, &host, capped).unwrap();

        let done = ended(&local, &tmux, &host, "cccc01");

        assert_eq!(done.state, State::Done(125), "{mode:?}");
        assert!(!ran.exists(), "{mode:?}: ran without its bound");
        let said = match mode {
            JobMode::Exec => "err",
            _ => "log",
        };
        let said = std::fs::read(local.jobs().join("cccc01").join(said)).unwrap();
        assert!(
            String::from_utf8_lossy(&said).contains("watchdog did not start"),
            "{mode:?}: {}",
            String::from_utf8_lossy(&said)
        );
    }
}

#[test]
fn an_id_whose_old_watchdog_still_sleeps_is_in_use() {
    require_tmux!();
    let tmux = LocalTmux::new("dupwatch");
    let (host, local) = (tmux.host(), Local::new(&scratch("core-dupwatch")));
    assert!(
        tmux.command(&["-f", "/dev/null", "new-session", "-d", "-s", "watch-cccc02"])
            .status()
            .unwrap()
            .success()
    );

    for mode in [JobMode::Pipe, JobMode::Exec, JobMode::Tui] {
        // Uncapped, so it would make no `watch-` session of its own.
        let new = Job {
            mode,
            ..job("cccc02", "true")
        };
        let error = start(&local, &host, new).unwrap_err();
        assert!(mule::run::id_in_use(&error), "{mode:?}: {error:#}");
        assert!(!local.jobs().join("cccc02").exists(), "{mode:?}");
    }
    let error = claim(&local, &host, "cccc02", None).unwrap_err();
    assert!(mule::run::id_in_use(&error), "{error:#}");
    assert!(mule::run::claimed_nothing(&error));
    assert!(!local.jobs().join("cccc02").exists());
    assert!(tmux.has_session("watch-cccc02"), "not ours to kill");
}

/// Put another caller's running job in `job`'s place, as when the first was
/// removed and its id drawn again.
fn replace(local: &Local, tmux: &LocalTmux, job: &str) {
    let dir = local.jobs().join(job);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("owner"), format!("{}\n", Token::new())).unwrap();
    std::fs::write(dir.join("cmd"), "replacement").unwrap();
    let session = format!("mule-{job}");
    if !tmux.has_session(&session) {
        assert!(
            tmux.command(&["-f", "/dev/null", "new-session", "-d", "-s", &session])
                .status()
                .unwrap()
                .success()
        );
    }
}

/// The job [`replace`] made is as it was made.
fn assert_untouched(local: &Local, tmux: &LocalTmux, job: &str) {
    let dir = local.jobs().join(job);
    let mut files: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    files.sort();
    assert_eq!(files, ["cmd", "owner"]);
    assert_eq!(
        std::fs::read_to_string(dir.join("cmd")).unwrap(),
        "replacement"
    );
    assert!(tmux.has_session(&format!("mule-{job}")));
}

#[test]
fn a_watchdog_leaves_a_job_that_has_its_ids_place() {
    require_tmux!();
    let tmux = LocalTmux::new("oldwatch");
    let (host, local) = (tmux.host(), Local::new(&scratch("core-oldwatch")));
    let capped = Job {
        max_secs: 2,
        ..job("cccc03", "sleep 60")
    };
    start(&local, &host, capped).unwrap();
    wait_until("the watchdog", 20, || tmux.has_session("watch-cccc03"));
    // Ended from outside, so the watchdog sleeps on.
    tmux.command(&["kill-session", "-t", "mule-cccc03"])
        .status()
        .unwrap();
    replace(&local, &tmux, "cccc03");

    wait_until("the watchdog to wake and go", 20, || {
        !tmux.has_session("watch-cccc03")
    });

    assert_untouched(&local, &tmux, "cccc03");
}

#[test]
fn a_capped_job_says_mule_ended_it() {
    require_tmux!();
    let tmux = LocalTmux::new("cause");
    let (host, local) = (tmux.host(), Local::new(&scratch("core-cause")));
    for (name, max_secs, cmd, cause) in [
        ("cccc04", 1, "sleep 60", Some(Cause::TimedOut)),
        ("cccc05", 60, "exit 124", None),
        ("cccc06", 0, "exit 137", None),
    ] {
        let capped = Job {
            max_secs,
            ..job(name, cmd)
        };
        start(&local, &host, capped).unwrap();
        let done = ended(&local, &tmux, &host, name);
        assert_eq!(done.cause, cause, "{cmd}");
    }
    // Too late to be why.
    kill(&local, &host, &id("cccc06")).unwrap();
    let done = probe(&local, &host, &id("cccc06"), Fetch::StateOnly).unwrap();
    assert_eq!((done.state, done.cause), (State::Done(137), None));
}

#[test]
fn a_kill_and_a_watchdog_that_overlap_agree_on_the_first() {
    require_tmux!();
    let tmux = LocalTmux::new("overlap");
    let (host, local) = (tmux.host(), Local::new(&scratch("core-overlap")));
    let files = |job: &str| {
        let mut names: Vec<_> = std::fs::read_dir(local.jobs().join(job))
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|name| name.starts_with("cause") || name.starts_with("rc"))
            .collect();
        names.sort();
        names
    };
    // Each finds the other between its two writes: a cause, and no rc yet.
    start(&local, &host, job("cccc07", "sleep 60")).unwrap();
    std::fs::write(local.jobs().join("cccc07/cause"), "timed_out\n").unwrap();
    assert_eq!(kill(&local, &host, &id("cccc07")).unwrap(), 124);
    let done = ended(&local, &tmux, &host, "cccc07");
    assert_eq!(
        (done.state, done.cause),
        (State::Done(124), Some(Cause::TimedOut))
    );
    assert_eq!(files("cccc07"), ["cause", "rc"]);

    let capped = Job {
        max_secs: 2,
        ..job("cccc08", "sleep 60")
    };
    start(&local, &host, capped).unwrap();
    std::fs::write(local.jobs().join("cccc08/cause"), "killed\n").unwrap();
    let done = ended(&local, &tmux, &host, "cccc08");
    assert_eq!(
        (done.state, done.cause),
        (State::Done(137), Some(Cause::Killed))
    );
    assert_eq!(files("cccc08"), ["cause", "rc"]);
}

#[test]
fn a_command_that_exits_137_with_its_log_cut_is_reported_as_cut() {
    require_tmux!();
    // Its session is ended from outside while a child still holds the log.
    let cut = |args: &[&str]| {
        let host = ShimHost::new("own137");
        let child = host.command(args).spawn().unwrap();
        let job = || {
            let dir = std::fs::read_dir(host.jobs()).ok()?.next()?.ok()?;
            dir.path().join("rc").exists().then(|| dir.file_name())
        };
        wait_until("the command to exit", 20, || job().is_some());
        let session = format!("mule-{}", job().unwrap().to_str().unwrap());
        host.tmux
            .command(&["kill-session", "-t", &session])
            .status()
            .unwrap();
        child.wait_with_output().unwrap()
    };
    let cmd = "echo part; (sleep 30) & exit 137";

    let out = cut(&["exec", "--", cmd]);
    assert_eq!(out.status.code(), Some(7), "{}", stderr(&out));

    let out = cut(&["run", "--wait", cmd]);
    assert_eq!(out.status.code(), Some(137));
    assert!(stderr(&out).contains("not finalized"), "{}", stderr(&out));
}

#[test]
fn a_lease_that_stalled_after_its_claim_leaves_the_job_now_there() {
    require_tmux!();
    for key in [None, Some("k5")] {
        let tmux = LocalTmux::new("stalled");
        let (host, dir) = (tmux.host(), scratch("core-stalled"));
        let local = Local::new(&dir);
        let file = dir.join("w.job");
        let claimed = std::cell::RefCell::new(None);

        let owned = mule::lease::start_keyed(
            &local,
            &host,
            &file,
            &dir.join("stopping"),
            &lease_request(),
            key.map(|key| key.parse().unwrap()).as_ref(),
            &|owned| {
                // The stall: past the claim and the job file, before the
                // dispatch, of the first id only.
                if let Some(owned) = owned
                    && file.exists()
                    && claimed.borrow().is_none()
                {
                    replace(&local, &tmux, owned.id.as_str());
                    *claimed.borrow_mut() = Some(owned.id.clone());
                    if let Some(key) = key {
                        let held = local.jobs().join(owned.id.as_str()).join("key");
                        std::fs::write(held, format!("{key}\n")).unwrap();
                    }
                }
            },
            &|| {},
            &mut std::io::sink(),
        )
        .unwrap();

        let claimed = claimed.into_inner().unwrap();
        let named = std::fs::read_to_string(&file).unwrap();
        assert_eq!(named, format!("{}\n", owned.id), "{key:?}");
        if key.is_some() {
            // The key is that job's now, and the lease holds whatever has it.
            assert_eq!(owned.id, claimed);
            std::fs::remove_file(local.jobs().join(claimed.as_str()).join("key")).unwrap();
        } else {
            assert_ne!(owned.id, claimed);
            assert!(tmux.has_session(&format!("mule-{}", owned.id)));
        }
        assert_untouched(&local, &tmux, claimed.as_str());
    }
}

#[test]
fn a_lease_whose_claim_was_removed_starts_nothing() {
    require_tmux!();
    // Whoever ran that `rm` was told the job is gone.
    let tmux = LocalTmux::new("unclaimed");
    let (host, dir) = (tmux.host(), scratch("core-unclaimed"));
    let local = Local::new(&dir);
    let file = dir.join("w.job");

    let error = mule::lease::start(
        &local,
        &host,
        &file,
        &dir.join("stopping"),
        &lease_request(),
        &|owned| {
            if let Some(owned) = owned
                && file.exists()
            {
                remove(&local, &host, &Target::One(owned.id.clone())).unwrap();
            }
        },
        &mut std::io::sink(),
    )
    .unwrap_err();

    assert!(format!("{error:#}").contains("was removed"), "{error:#}");
    assert_eq!(std::fs::read_dir(local.jobs()).unwrap().count(), 0);
}

#[test]
fn a_dispatch_overtaken_while_it_runs_neither_writes_nor_rolls_back() {
    require_tmux!();
    let tmux = LocalTmux::new("overtaken");
    let (host, dir) = (tmux.host(), scratch("core-overtaken"));
    let mut local = Local::new(&dir);
    replace(&local, &tmux, "dddd02");
    let theirs = local.jobs().join("dddd02");
    let aside = dir.join("theirs");
    std::fs::rename(&theirs, &aside).unwrap();
    // The dispatch's own dir is swapped for theirs just before its `cmd`.
    local.path_prefix = Some(tool(
        &dir,
        "base64",
        &format!(
            "#!/bin/sh\nif [ -d '{aside}' ]; then rm -rf '{theirs}'; mv '{aside}' '{theirs}'; fi\nexec '{real}' \"$@\"\n",
            aside = aside.display(),
            theirs = theirs.display(),
            real = which("base64").display(),
        ),
    ));
    // Its session is under a name of its own until then, or the id is in use.
    tmux.command(&["rename-session", "-t", "mule-dddd02", "aside"])
        .status()
        .unwrap();

    start(&local, &host, job("dddd02", "true")).unwrap_err();

    tmux.command(&["rename-session", "-t", "aside", "mule-dddd02"])
        .status()
        .unwrap();
    let _ = std::fs::remove_file(theirs.join("cmd.tmp"));
    assert_untouched(&local, &tmux, "dddd02");
}

#[test]
fn a_log_whose_write_failed_is_not_drained() {
    require_tmux!();
    let dir = scratch("core-drain");
    // A `head` that writes part of its input and fails, as on a full disk.
    // The tmux server hands its own PATH to every job.
    let bin = tool(
        &dir,
        "head",
        "#!/bin/sh\ndd bs=1 count=3 2>/dev/null\ncat >/dev/null\nexit 1\n",
    );
    let tmux = LocalTmux::new("drain");
    let host = tmux.host();
    let mut local = Local::new(&dir);
    local.path_prefix = Some(bin);
    start(&local, &host, job("dddd01", "echo partial")).unwrap();

    let done = ended(&local, &tmux, &host, "dddd01");

    assert_eq!(done.state, State::Done(0));
    assert_eq!(
        std::fs::read_to_string(local.jobs().join("dddd01/log")).unwrap(),
        "par"
    );
    assert!(!done.drained, "a prefix must not read as the whole log");
}

#[test]
fn a_cwd_that_ends_in_a_newline_is_that_directory() {
    require_tmux!();
    let tmux = LocalTmux::new("cwd");
    let (host, dir) = (tmux.host(), scratch("core-cwd"));
    let local = Local::new(&dir);
    for name in ["work", "work\n"] {
        std::fs::create_dir(dir.join(name)).unwrap();
    }
    std::fs::write(dir.join("work/which"), "without\n").unwrap();
    std::fs::write(dir.join("work\n/which"), "with\n").unwrap();
    let at = |id: &str, cwd: String| {
        let job = Job {
            cwd: Some(cwd),
            ..job(id, "cat which")
        };
        start(&local, &host, job).unwrap();
        let state = ended(&local, &tmux, &host, id).state;
        let log = std::fs::read_to_string(local.jobs().join(id).join("log")).unwrap();
        (state, log)
    };

    assert_eq!(
        at("eeee01", format!("{}/work\n", dir.display())),
        (State::Done(0), "with\n".into())
    );
    // One that does not exist fails the job, rather than run it elsewhere.
    std::fs::remove_dir_all(dir.join("work\n")).unwrap();
    let (state, log) = at("eeee02", format!("{}/work\n", dir.display()));
    assert_ne!(state, State::Done(0));
    assert_eq!(log, "");
}

#[test]
fn a_followed_jobs_last_bytes_arrive_before_its_code() {
    require_tmux!();
    let tmux = LocalTmux::new("settle");
    let (host, local) = (tmux.host(), Local::new(&scratch("core-settle")));
    start(
        &local,
        &host,
        job("ffff01", "echo early; (sleep 4; echo late) & exit 3"),
    )
    .unwrap();
    let mut out = Vec::new();

    let code = follow(&local, &host, &id("ffff01"), 0, &mut out).unwrap();

    assert_eq!(code, 3);
    assert_eq!(String::from_utf8(out).unwrap(), "early\nlate\n");
}

/// The host's own `stat`: mule picks its flags by `uname`, and a dev shell can
/// put GNU's first on a Mac's `PATH`.
fn system_stat(dir: &Path) -> Option<PathBuf> {
    let system = Path::new("/usr/bin/stat");
    system.exists().then(|| {
        let bin = dir.join("stat-bin");
        std::fs::create_dir_all(&bin).unwrap();
        symlink(system, bin.join("stat")).unwrap();
        bin
    })
}

#[test]
fn a_job_newer_than_the_clock_is_listed_with_the_rest() {
    let dir = scratch("core-future");
    let tmux = LocalTmux::new("future");
    let host = tmux.host();
    let mut local = Local::new(&dir);
    local.path_prefix = system_stat(&dir);
    for id in ["abcd01", "abcd02"] {
        let job = local.jobs().join(id);
        std::fs::create_dir_all(&job).unwrap();
        std::fs::write(job.join("cmd"), "true").unwrap();
        std::fs::write(job.join("rc"), "0\n").unwrap();
    }
    let future = std::time::SystemTime::now() + std::time::Duration::from_secs(3600);
    std::fs::File::open(local.jobs().join("abcd01"))
        .unwrap()
        .set_modified(future)
        .unwrap();

    let cfg = Config::parse(&format!(
        "[hosts.local]\ntarget = \"local\"\ntmux_socket = \"{}\"\n",
        host.tmux_socket
    ))
    .unwrap();
    let (mut rows, unreachable, _) = mule::jobs::list(&cfg, &local, None, false).unwrap();

    assert!(unreachable.is_empty(), "{unreachable:?}");
    rows.sort_by(|a, b| a.id.cmp(&b.id));
    let ids: Vec<_> = rows.iter().map(|row| row.id.as_str()).collect();
    assert_eq!(ids, ["abcd01", "abcd02"]);
    assert_eq!(rows[0].age_secs, 0);
}

/// `mule`, whose stderr is a pipe nobody reads any more.
fn with_dead_stderr(mut command: Command) -> std::process::Output {
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    command.stderr(writer).output().unwrap()
}

#[test]
fn a_run_prints_its_id_and_exits_zero_over_a_dead_stderr() {
    require_tmux!();
    let host = ShimHost::new("deaderr");
    let mut config = std::fs::read_to_string(&host.config).unwrap();
    config.push_str("max_running = 0\n");
    std::fs::write(&host.config, config).unwrap();

    // The cap is passed, and `| tail` draws a warning of its own.
    let out = with_dead_stderr(host.command(&["run", "sleep 60 | tail -1"]));

    assert_eq!(out.status.code(), Some(0));
    let id = stdout(&out);
    assert!(id.parse::<JobId>().is_ok(), "{id:?}");
    assert!(host.tmux.has_session(&format!("mule-{id}")));
}

#[test]
fn a_run_with_a_path_that_is_not_utf8_does_not_panic() {
    let host = ShimHost::new("nonutf8");
    let mut command = host.command(&["run", "--lease", "--job-file"]);
    command
        .arg(OsStr::from_bytes(b"/nonexistent-mule-dir/\xff.job"))
        .arg("true");

    let out = command.output().unwrap();

    let err = stderr(&out);
    assert_eq!(out.status.code(), Some(1), "{err}");
    assert!(err.contains("cannot write job file"), "{err}");
}

fn lease_request() -> mule::lease::Request<'static> {
    mule::lease::Request {
        cmd: "sleep 60",
        cwd: None,
        max_secs: None,
        metadata: JobMetadata::Human,
    }
}

/// Make the first session call of `host` find its id taken.
fn first_id_is_taken(host: &ShimHost) {
    let ssh = host.dir.join("ssh");
    let real = host.dir.join("ssh.real");
    std::fs::rename(&ssh, &real).unwrap();
    common::local::write_exec(
        &ssh,
        format!(
            "#!/bin/sh\n\
             for arg; do [ \"$arg\" = -O ] && exec '{real}' \"$@\"; done\n\
             for last; do :; done\n\
             if [ ! -e '{first}' ]; then printf %s \"$last\" > '{first}'; exit 85; fi\n\
             exec '{real}' \"$@\"\n",
            real = real.display(),
            first = host.dir.join("first").display(),
        ),
    )
    .unwrap();
    std::fs::set_permissions(&ssh, std::fs::Permissions::from_mode(0o755)).unwrap();
    // The first exec of a fresh script can be slow on macOS; see `ShimHost`.
    let _ = Command::new(&ssh).arg("-O").output();
}

/// The id the refused first dispatch was for.
fn taken_id(host: &ShimHost) -> String {
    let script = std::fs::read_to_string(host.dir.join("first")).unwrap();
    let at = script.find("new-session -d -s mule-").unwrap() + "new-session -d -s mule-".len();
    script[at..at + 6].to_string()
}

#[test]
fn an_exec_whose_id_is_taken_runs_under_another_and_never_stops_the_first() {
    require_tmux!();
    let host = ShimHost::new("execdup");
    first_id_is_taken(&host);

    let out = host.mule(&["exec", "--", "echo hi; exit 6"]);

    assert_eq!(out.status.code(), Some(6), "{}", stderr(&out));
    assert_eq!(stdout(&out), "hi");
    let taken = taken_id(&host);
    assert!(
        host.ssh_calls().iter().all(|call| !call.contains(&taken)),
        "{taken} is another job's"
    );
}

#[test]
fn a_lease_whose_id_is_taken_names_the_job_it_started() {
    let (dir, fake) = (scratch("core-leasedup"), mule::transport::Fake::new());
    let host = LocalTmux::new("leasedup").host();
    fake.push(mule::transport::Output::fail(85, "in use"));
    fake.push(mule::transport::Output::ok(""));
    fake.push(mule::transport::Output::ok("1\n"));
    let file = dir.join("w.job");
    let named = std::cell::RefCell::new(Vec::new());
    let unnamed = std::cell::Cell::new(0);

    let owned = mule::lease::start_keyed(
        &fake,
        &host,
        &file,
        &dir.join("stopping"),
        &lease_request(),
        None,
        &|owned| {
            if let Some(owned) = owned {
                let mut named = named.borrow_mut();
                if named.last() != Some(&owned.id) {
                    named.push(owned.id.clone());
                }
            }
        },
        &|| {
            unnamed.set(unnamed.get() + 1);
            assert_eq!(named.borrow().len(), 1, "before the next is named");
            assert!(!file.exists(), "nor was anyone else told of it");
        },
        &mut std::io::sink(),
    )
    .unwrap();

    let named = named.into_inner();
    assert_eq!(named.len(), 2);
    assert_ne!(named[0], owned.id);
    assert_eq!(named[1], owned.id);
    assert_eq!(unnamed.get(), 1, "the taken id is taken back");
    assert_eq!(
        std::fs::read_to_string(&file).unwrap(),
        format!("{}\n", owned.id)
    );
}

/// Give the id in `host`'s first session call to another caller's running job
/// just before the call runs, and signal mule while it does. The call outlasts
/// the signal path's grace, so the stop is for that id, not for the next.
fn collide_and_signal(host: &ShimHost) {
    let ssh = host.dir.join("ssh");
    let real = host.dir.join("ssh.real");
    std::fs::rename(&ssh, &real).unwrap();
    common::local::write_exec(
        &ssh,
        format!(
            "#!/bin/sh\n\
             for arg; do [ \"$arg\" = -O ] && exec '{real}' \"$@\"; done\n\
             for last; do :; done\n\
             if mkdir '{first}' 2>/dev/null; then\n\
               id=$(printf '%s' \"$last\" | sed -n 's/.*mule: job id \\([0-9a-f]*\\) is already in use.*/\\1/p' | head -n 1)\n\
               mkdir -p '{jobs}/'$id; echo sleep > '{jobs}/'$id/cmd; echo another > '{jobs}/'$id/owner\n\
               tmux -L {socket} -f /dev/null new-session -d -s mule-$id 'sleep 60'\n\
               printf '%s' \"$id\" > '{first}/id'\n\
               kill -TERM $PPID; sleep 4\n\
             fi\n\
             exec '{real}' \"$@\"\n",
            real = real.display(),
            first = host.dir.join("collided").display(),
            jobs = host.jobs().display(),
            socket = host.tmux.socket,
        ),
    )
    .unwrap();
    std::fs::set_permissions(&ssh, std::fs::Permissions::from_mode(0o755)).unwrap();
    let _ = Command::new(&ssh).arg("-O").output();
}

#[test]
fn a_signal_during_an_id_collision_never_stops_the_job_that_has_the_id() {
    require_tmux!();
    std::thread::scope(|scope| {
        for verb in ["exec", "exec --no-detach", "lease"] {
            scope.spawn(move || signalled_in_a_collision(verb));
        }
    });
}

fn signalled_in_a_collision(verb: &str) {
    let host = ShimHost::new("sigdup");
    collide_and_signal(&host);
    let file = host.dir.join("w.job");
    let mut args: Vec<&str> = match verb {
        "lease" => vec!["run", "--lease", "--job-file", file.to_str().unwrap()],
        exec => exec.split(' ').collect(),
    };
    args.extend(["--", "sleep 60"]);

    let out = host.mule(&args);

    assert_eq!(out.status.code(), Some(143), "{verb}: {}", stderr(&out));
    // The stop is sent, in the process or from the child it left, and may
    // overtake the call it interrupted.
    wait_until("the stop", 30, || {
        let calls = host.ssh_calls();
        calls
            .iter()
            .any(|call| call.contains("e=$(tmux") && call.contains(" kill-session -t mule-"))
    });
    wait_until("the stop to end", 30, || {
        let ps = Command::new("ps").args(["-axo", "args="]).output().unwrap();
        let config = host.config.display().to_string();
        !String::from_utf8_lossy(&ps.stdout)
            .lines()
            .any(|line| line.contains(&config) && line.contains(" rm "))
    });
    let taken = std::fs::read_to_string(host.dir.join("collided/id")).unwrap();
    assert!(taken.parse::<JobId>().is_ok(), "{verb}: {taken:?}");
    let stops = host.ssh_calls().concat();
    assert!(
        stops.contains(&format!(" kill-session -t mule-{taken} ")),
        "{verb}: the stop was for another id, so this proves nothing"
    );
    assert!(
        host.tmux.has_session(&format!("mule-{taken}")),
        "{verb}: another caller's job was stopped"
    );
    let cmd = std::fs::read_to_string(host.jobs().join(&taken).join("cmd")).unwrap();
    assert_eq!(cmd, "sleep\n", "{verb}");
    assert!(
        !file.exists(),
        "{verb}: its reader would stop the job it names"
    );
}

#[test]
fn an_owned_removal_needs_its_token() {
    require_tmux!();
    let tmux = LocalTmux::new("owned");
    let (host, local) = (tmux.host(), Local::new(&scratch("core-owned")));
    start(&local, &host, job("dddd03", "sleep 60")).unwrap();
    let owner = local.jobs().join("dddd03/owner");
    let token: Token = std::fs::read_to_string(&owner)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let by = |token: &Token| remove(&local, &host, &Target::Owned(id("dddd03"), token.clone()));

    assert_eq!(by(&Token::new()).unwrap(), Vec::<String>::new());
    assert!(tmux.has_session("mule-dddd03"));
    let other = Target::Owned(id("dddd03"), Token::new());
    assert_eq!(
        remove_owned(&local, &host, &other).unwrap(),
        Removal::OwnerMismatch
    );

    // One it cannot read proves nothing, so it is a failure to retry.
    let aside = local.jobs().join("dddd03/aside");
    std::fs::rename(&owner, &aside).unwrap();
    symlink(&aside, &owner).unwrap();
    by(&token).unwrap_err();
    assert!(tmux.has_session("mule-dddd03"));
    std::fs::rename(&aside, &owner).unwrap();

    assert_eq!(by(&token).unwrap(), ["dddd03"]);
    assert!(!tmux.has_session("mule-dddd03"));
    // Gone, whatever a session of the name elsewhere may be.
    assert_eq!(by(&token).unwrap(), Vec::<String>::new());
    assert_eq!(
        remove_owned(&local, &host, &other).unwrap(),
        Removal::Removed(vec![]),
        "no job of that id at all"
    );
}

/// Put an `ssh` in front of `host`'s that, once a probe has answered `rc=3`,
/// leaves the next `calls` sessions unanswered (each takes one from `mute`).
fn mute_after_the_code(host: &ShimHost, calls: usize) {
    let ssh = host.dir.join("ssh");
    let real = host.dir.join("ssh.real");
    std::fs::rename(&ssh, &real).unwrap();
    common::local::write_exec(
        &ssh,
        format!(
            "#!/bin/sh\n\
             for arg; do [ \"$arg\" = -O ] && exec '{real}' \"$@\"; done\n\
             n=$(cat '{mute}' 2>/dev/null || echo 0)\n\
             [ \"$n\" -gt 0 ] && {{ echo $((n - 1)) > '{mute}'; exec sleep 60; }}\n\
             out=$('{real}' \"$@\"; echo \"code=$?\")\n\
             case $out in *'rc=3'*) [ -e '{mute}' ] || echo {calls} > '{mute}';; esac\n\
             printf '%s\\n' \"${{out%code=*}}\"; exit \"${{out##*code=}}\"\n",
            real = real.display(),
            mute = host.dir.join("mute").display(),
        ),
    )
    .unwrap();
    std::fs::set_permissions(&ssh, std::fs::Permissions::from_mode(0o755)).unwrap();
    let _ = Command::new(&ssh).arg("-O").output();
}

#[test]
fn a_finished_jobs_code_does_not_wait_for_a_host_that_stopped_answering() {
    require_tmux!();
    std::thread::scope(|scope| {
        // Whoever has output left to read first gives the host 15s to answer
        // again; `--no-detach` does so once more before its own `rm`.
        for (args, code, says, bound) in [
            (&["run", "--wait"][..], 3, "may be incomplete", 30),
            (&["run", "--wait", "--no-tail"], 3, "may be incomplete", 45),
            (
                &["exec", "--no-detach", "--"],
                1,
                "stopped answering after the command exited 3",
                59,
            ),
        ] {
            scope.spawn(move || {
                let host = ShimHost::new("mute");
                mute_after_the_code(&host, 1000);
                let started = std::time::Instant::now();

                let out = host.mule(&[args, &["(sleep 90) & exit 3"]].concat());

                let err = stderr(&out);
                assert_eq!(out.status.code(), Some(code), "{args:?}: {err}");
                assert!(err.contains(says), "{args:?}: {err}");
                assert!(host.dir.join("mute").exists());
                let took = started.elapsed().as_secs();
                assert!((5..bound).contains(&took), "{args:?}: {took}s");
            });
        }
    });
}

#[test]
fn a_call_that_hangs_while_exec_settles_costs_the_bound_and_not_the_output() {
    require_tmux!();
    let host = ShimHost::new("hiccup");
    mute_after_the_code(&host, 1);
    let started = std::time::Instant::now();

    let out = host.mule(&["exec", "--", "echo part >&2; (sleep 60) & exit 3"]);

    // The log is still held, so 7; the hung call itself lasts 60s.
    assert_eq!(out.status.code(), Some(7), "{}", stderr(&out));
    assert!(stderr(&out).starts_with("part\n"), "{}", stderr(&out));
    assert_eq!(
        std::fs::read_to_string(host.dir.join("mute")).unwrap(),
        "0\n"
    );
    let took = started.elapsed().as_secs();
    assert!((5..30).contains(&took), "{took}s");
}
