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
use mule::jobs::{Target, kill, remove};
use mule::probe::{Fetch, Probe, State, probe};
use mule::run::{Dispatched, dispatch, dispatch_new};
use mule::tail::{Selection, follow, once, once_mode_aware};
use mule::wrapper::{Job, JobId, JobMetadata, JobMode};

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
    std::env::split_paths(&std::env::var_os("PATH").unwrap()).any(|dir| dir.join(tool).is_file())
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

        let tui = Job {
            mode: JobMode::Tui,
            ..job("aaaa02", "echo from-the-pane; sleep 60")
        };
        start(&local, &host, tui).unwrap_or_else(|e| panic!("{shell}: {e:#}"));
        wait_until("the pane's screen", 20, || {
            let mut screen = Vec::new();
            once_mode_aware(&local, &host, &id("aaaa02"), Selection::All, &mut screen).unwrap();
            String::from_utf8_lossy(&screen).contains("from-the-pane")
        });
        assert_eq!(kill(&local, &host, &id("aaaa02")).unwrap(), 137, "{shell}");
        for job in ["aaaa01", "aaaa02"] {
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

#[test]
fn a_keyed_claim_never_takes_another_jobs_dir() {
    require_tmux!();
    let tmux = LocalTmux::new("dupclaim");
    let (host, local) = (tmux.host(), Local::new(&scratch("core-dupclaim")));
    start(&local, &host, job("bbbb04", "true")).unwrap();
    ended(&local, &tmux, &host, "bbbb04");

    let error = mule::run::claim(&local, &host, &id("bbbb04"), &"k2".parse().unwrap()).unwrap_err();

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
        let local = Local::new(&dir);
        // The name the watchdog needs is taken.
        assert!(
            tmux.command(&["-f", "/dev/null", "new-session", "-d", "-s", "watch-cccc01"])
                // A job's pane has the environment its server started with.
                .env("XDG_STATE_HOME", &dir)
                .status()
                .unwrap()
                .success()
        );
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
        assert!(
            tmux.has_session("watch-cccc01"),
            "{mode:?}: the session is not this job's to kill"
        );
    }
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
    fake.push(mule::transport::Output::ok("1\n"));
    let file = dir.join("w.job");
    let named = std::cell::RefCell::new(Vec::new());
    let unnamed = std::cell::Cell::new(0);

    let owned = mule::lease::start_keyed(
        &fake,
        &host,
        &file,
        &dir.join("stopping"),
        &mule::lease::Request {
            cmd: "true",
            cwd: None,
            max_secs: None,
            metadata: JobMetadata::Human,
        },
        None,
        &|owned| {
            if let Some(owned) = owned {
                named.borrow_mut().push(owned.id.clone());
            }
        },
        &|| {
            unnamed.set(unnamed.get() + 1);
            assert_eq!(named.borrow().len(), 1, "before the next is named");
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
