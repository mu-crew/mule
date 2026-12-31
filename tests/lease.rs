//! Test layer 1 for `mule run --lease`: the logic, over `Fake`.
//!
//! `Fake` returns canned probe replies whatever script it is handed, so these
//! tests cannot see a wrong script -- `tests/local_sshd.rs` drives the real
//! lease binary against a capped sshd for that. What is pinned here is what
//! only logic decides: the job file before the dispatch, the exit for each
//! terminal state, holding on through a lost master, drift repair, the mirror
//! window, and the order of the signal path.

use std::collections::HashMap;
use std::io::Write;
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mule::config::{Config, Host};
use mule::errors::{EXIT_ORPHAN, MuleError};
use mule::forward::{Spec, read_record};
use mule::jobfile::write_job_file;
use mule::lease::{Hold, Request, SignalSteps, hold, on_signal, start};
use mule::transport::{Fake, MuxOp, Output, Transport};
use mule::wrapper::{JobId, JobMetadata};

fn isolate_state() {
    use std::sync::Once;
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let dir = std::env::temp_dir().join(format!("mule-lease-state-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        // Safe: runs once, before any thread reads it.
        unsafe { std::env::set_var("XDG_STATE_HOME", &dir) };
    });
}

fn host() -> Host {
    isolate_state();
    Config::parse("[hosts.lease]\ntarget = \"h\"\n")
        .unwrap()
        .host(None)
        .unwrap()
        .clone()
}

fn id() -> JobId {
    "a1b2c3".parse().unwrap()
}

/// A short directory: unix socket paths are capped near 104 bytes on macOS.
fn scratch() -> PathBuf {
    static SEQ: AtomicU32 = AtomicU32::new(0);
    let dir = PathBuf::from(format!(
        "/tmp/ml-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    // Pids are reused, and nothing removes these dirs: a later run with
    // this run's pid found an old run's job file and fence in its scratch
    // dir (all of tests/attach.rs failed at once). Start empty.
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

type Listeners = Arc<Mutex<HashMap<PathBuf, UnixListener>>>;

/// A master that binds LOCAL on forward and drops the listener on cancel.
fn master(fake: &Fake) -> Listeners {
    let listeners: Listeners = Arc::default();
    let held = Arc::clone(&listeners);
    fake.on_mux(move |op| match op {
        MuxOp::ForwardUnix(local, _) => {
            if let Ok(listener) = UnixListener::bind(local) {
                held.lock().unwrap().insert(local.clone(), listener);
            }
        }
        MuxOp::CancelUnix(local, _) => {
            held.lock().unwrap().remove(local);
        }
        MuxOp::Check => {}
    });
    listeners
}

fn spec(local: &Path) -> Spec {
    Spec::parse(&format!("{}:/remote/ctl.sock", local.display())).unwrap()
}

fn running() -> Output {
    Output::ok("exists=1\nrc=\nalive=1\nsize=0\nbytes:\nscreen text\n")
}

fn done(code: i32) -> Output {
    Output::ok(format!(
        "exists=1\nrc={code}\nalive=0\nsize=0\nbytes:\nfinal screen\n"
    ))
}

fn forwards(fake: &Fake) -> usize {
    fake.mux_ops()
        .iter()
        .filter(|op| matches!(op, MuxOp::ForwardUnix(..)))
        .count()
}

fn lease<'a>(host: &'a Host, id: &'a JobId, specs: &'a [Spec]) -> Hold<'a> {
    Hold {
        host,
        id,
        specs,
        mirror_for: Duration::from_secs(3600),
    }
}

fn request() -> Request<'static> {
    Request {
        cmd: "pi",
        cwd: None,
        max_secs: None,
        metadata: JobMetadata::Human,
    }
}

// -- the job file ---------------------------------------------------------------

/// Reads the job file at the instant each script runs.
struct SeesJobFile {
    fake: Fake,
    file: PathBuf,
    /// One entry per call: the file as that call found it.
    seen: Mutex<Vec<Option<String>>>,
}

impl Transport for SeesJobFile {
    fn run_unlocked(&self, host: &Host, script: &str) -> anyhow::Result<Output> {
        let seen = std::fs::read_to_string(&self.file).ok();
        self.seen.lock().unwrap().push(seen);
        self.fake.run_unlocked(host, script)
    }
    fn mux_op(&self, host: &Host, op: MuxOp) -> anyhow::Result<Output> {
        self.fake.mux_op(host, op)
    }
}

#[test]
fn the_job_file_names_the_job_after_its_claim_and_before_its_dispatch() {
    let dir = scratch();
    let file = dir.join("job");
    let t = SeesJobFile {
        fake: Fake::new(),
        file: file.clone(),
        seen: Mutex::default(),
    };
    t.fake.push(Output::ok("")).push(Output::ok("1\n"));

    let id = start(
        &t,
        &host(),
        &file,
        &scratch(),
        &request(),
        &|_| {},
        &mut std::io::sink(),
    )
    .unwrap()
    .id;

    let seen = t.seen.lock().unwrap().clone();
    assert_eq!(
        seen,
        [None, Some(format!("{id}\n"))],
        "not while the id may be another job's, but by when the dispatch ran"
    );
    let scripts = t.fake.scripts();
    assert_eq!(scripts.len(), 2);
    assert!(
        scripts[0].contains("mkdir") && !scripts[0].contains("new-session"),
        "the claim starts nothing"
    );
    assert!(scripts[1].contains(&format!("mule-{id}")));
    assert!(
        scripts[1].contains("echo tui >"),
        "dispatched exactly as run --tui"
    );
    use std::os::unix::fs::PermissionsExt;
    let mode = std::fs::metadata(&file).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600);
    let leftovers: Vec<_> = std::fs::read_dir(&dir).unwrap().collect();
    assert_eq!(leftovers.len(), 1, "no temp file left beside the job file");
}

#[test]
fn a_job_file_that_cannot_be_written_dispatches_nothing() {
    let fake = Fake::new();
    let file = scratch().join("no-such-dir").join("job");

    let error = start(
        &fake,
        &host(),
        &file,
        &scratch(),
        &request(),
        &|_| {},
        &mut std::io::sink(),
    )
    .unwrap_err();

    assert!(format!("{error:#}").contains("job file"), "{error:#}");
    assert_eq!(mule::errors::exit_code(&error), 1);
    let scripts = fake.scripts();
    assert_eq!(scripts.len(), 2, "the claim, and its removal");
    assert!(scripts.iter().all(|s| !s.contains("new-session")));
    assert!(scripts[1].contains("rm -rf"), "{}", scripts[1]);
}

#[test]
fn no_master_at_startup_is_exit_three_with_nothing_named() {
    let fake = Fake::no_master();
    let file = scratch().join("job");

    let error = start(
        &fake,
        &host(),
        &file,
        &scratch(),
        &request(),
        &|_| {},
        &mut std::io::sink(),
    )
    .unwrap_err();

    assert!(matches!(
        error.downcast_ref::<MuleError>(),
        Some(MuleError::NoMaster { .. })
    ));
    assert_eq!(mule::errors::exit_code(&error), 3);
    assert!(fake.scripts().is_empty());
    // No host has said the id is ours, so nobody may be told to stop it.
    assert!(!file.exists());
}

#[test]
fn a_rewritten_job_file_is_replaced_whole() {
    let file = scratch().join("job");
    std::fs::write(&file, "stale contents that are longer\n").unwrap();
    write_job_file(&file, &id()).unwrap();
    assert_eq!(std::fs::read_to_string(&file).unwrap(), "a1b2c3\n");
}

#[test]
fn a_stale_temp_cannot_weaken_the_job_files_mode() {
    use std::os::unix::fs::PermissionsExt;
    let dir = scratch();
    let file = dir.join("mode.job");
    // The old temp name was predictable: F.tmp<pid>. A file left there (or
    // planted) with a loose mode must not lend that mode to F.
    let tmp = dir.join(format!("mode.job.tmp{}", std::process::id()));
    std::fs::write(&tmp, "old").unwrap();
    std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o644)).unwrap();

    write_job_file(&file, &id()).unwrap();

    let mode = std::fs::metadata(&file).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600, "F must always be mode 0600");
    assert_eq!(std::fs::read_to_string(&tmp).unwrap(), "old", "not reused");
}

#[test]
fn a_planted_temp_symlink_is_never_followed() {
    let dir = scratch();
    let file = dir.join("symlink.job");
    let victim = dir.join("valuable");
    std::fs::write(&victim, "valuable contents").unwrap();
    let tmp = dir.join(format!("symlink.job.tmp{}", std::process::id()));
    std::os::unix::fs::symlink(&victim, &tmp).unwrap();

    write_job_file(&file, &id()).unwrap();

    assert_eq!(
        std::fs::read_to_string(&victim).unwrap(),
        "valuable contents",
        "the temp must not follow a symlink"
    );
    let meta = std::fs::symlink_metadata(&file).unwrap();
    assert!(
        meta.file_type().is_file(),
        "F is a regular file, not a link"
    );
    assert_eq!(std::fs::read_to_string(&file).unwrap(), "a1b2c3\n");
}

#[test]
fn every_temp_name_is_fresh_and_none_is_left_behind() {
    let dir = scratch();
    let file = dir.join("many.job");
    for _ in 0..20 {
        write_job_file(&file, &id()).unwrap();
    }
    let names: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(names, ["many.job"], "{names:?}");
}

// -- terminal states --------------------------------------------------------------

fn run_to_end(fake: &Fake, specs: &[Spec]) -> (i32, String) {
    let host = host();
    let id = id();
    let mut out = Vec::new();
    let code = hold(fake, &lease(&host, &id, specs), &mut |_| {}, &mut out);
    (code, String::from_utf8_lossy(&out).into_owned())
}

#[test]
fn a_finished_job_prints_its_final_screen_unforwards_and_exits_with_its_code() {
    let fake = Fake::new();
    let _master = master(&fake);
    let local = scratch().join("c.sock");
    let specs = [spec(&local)];
    fake.push(running()).push(done(42));

    let (code, out) = run_to_end(&fake, &specs);

    assert_eq!(code, 42);
    assert!(out.contains("final screen"), "{out}");
    assert!(!local.exists(), "unforwarded: LOCAL is gone");
    assert!(read_record(&host(), &local).is_none(), "and its record");
    assert!(matches!(fake.mux_ops().last(), Some(MuxOp::CancelUnix(..))));
}

#[test]
fn an_orphan_unforwards_and_exits_five() {
    let fake = Fake::new();
    let _master = master(&fake);
    let local = scratch().join("c.sock");
    fake.push(Output::ok("exists=1\nrc=\nalive=0\nsize=0\nbytes:\n"));

    let (code, out) = run_to_end(&fake, &[spec(&local)]);

    assert_eq!(code, EXIT_ORPHAN);
    assert!(out.contains("orphan"), "{out}");
    assert!(!local.exists());
}

#[test]
fn a_missing_job_unforwards_and_exits_one() {
    let fake = Fake::new();
    let _master = master(&fake);
    let local = scratch().join("c.sock");
    fake.push(Output::ok("exists=0\nrc=\nalive=0\nsize=0\nbytes:\n"));

    let (code, out) = run_to_end(&fake, &[spec(&local)]);

    assert_eq!(code, 1);
    assert!(out.contains("not found"), "{out}");
    assert!(!local.exists());
}

#[test]
fn forwards_are_made_before_the_first_probe_without_waiting_for_remote() {
    let fake = Fake::new();
    let _master = master(&fake);
    let local = scratch().join("c.sock");
    fake.push(done(0));

    run_to_end(&fake, &[spec(&local)]);

    let ops = fake.mux_ops();
    let first_forward = ops
        .iter()
        .position(|op| matches!(op, MuxOp::ForwardUnix(..)))
        .expect("forwarded");
    // Every probe is a `run`; the forward came before the first one, and no
    // script checks whether REMOTE exists.
    assert!(first_forward < 4, "{ops:?}");
    assert!(
        fake.scripts().iter().all(|s| !s.contains("ctl.sock")),
        "REMOTE is not waited for"
    );
}

// -- holding on -------------------------------------------------------------------

#[test]
fn a_lost_master_neither_exits_nor_stops_the_job_and_re_forwards_on_the_new_pid() {
    let fake = Fake::new().with_master_pid(100);
    let _master = master(&fake);
    let local = scratch().join("c.sock");
    let specs = [spec(&local)];
    let host = host();
    let id = id();
    fake.push(running());

    let mut ticks = 0;
    let mut intervals = Vec::new();
    let mut out = Vec::new();
    let code = hold(
        &fake,
        &lease(&host, &id, &specs),
        &mut |interval| {
            ticks += 1;
            intervals.push(interval);
            match ticks {
                // `ssh -O exit`: the old master and its forwards are gone.
                1 => {
                    fake.set_master(None);
                    let _ = std::fs::remove_file(&local);
                }
                // A human reopened it: a new pid, with none of the old forwards.
                6 => {
                    fake.set_master(Some(200));
                    fake.push(done(0));
                }
                _ => {}
            }
        },
        &mut out,
    );
    let out = String::from_utf8_lossy(&out);

    assert_eq!(code, 0, "it exited only when the job did: {out}");
    assert!(ticks >= 6, "it held through the outage");
    assert_eq!(
        out.matches("is gone; a human must").count(),
        1,
        "the hand-back line is printed once: {out}"
    );
    assert!(out.contains("ssh -MNf"), "{out}");
    // While the master was gone: 5s checks, and no locked call at all -- in
    // particular nothing that stops the job.
    assert!(
        intervals[1..5].iter().all(|i| *i == Duration::from_secs(5)),
        "{intervals:?}"
    );
    assert_eq!(fake.scripts().len(), 2, "one probe before, one after");
    assert!(fake.scripts().iter().all(|s| !s.contains("kill-session")));
    assert_eq!(forwards(&fake), 2, "re-forwarded once on the new master");
}

#[test]
fn a_dropped_probe_holds_on_and_says_so_once() {
    let fake = Fake::new();
    let _master = master(&fake);
    let local = scratch().join("c.sock");
    // An unparseable reply is what a connection dropped mid-probe looks like.
    fake.push(running())
        .push(Output::fail(255, "Connection reset"))
        .push(Output::fail(255, "Connection reset"))
        .push(running())
        .push(done(3));

    let (code, out) = run_to_end(&fake, &[spec(&local)]);

    assert_eq!(code, 3);
    assert_eq!(out.matches("lost contact").count(), 1, "{out}");
}

#[test]
fn drift_re_forwards_a_missing_local_a_new_inode_and_a_new_master_pid() {
    let fake = Fake::new().with_master_pid(1);
    let _master = master(&fake);
    let local = scratch().join("c.sock");
    let specs = [spec(&local)];
    let host = host();
    let id = id();
    for _ in 0..4 {
        fake.push(running());
    }
    fake.push(done(0));

    let mut ticks = 0;
    let mut after_tick = Vec::new();
    hold(
        &fake,
        &lease(&host, &id, &specs),
        &mut |_| {
            after_tick.push(forwards(&fake));
            ticks += 1;
            match ticks {
                // Somebody deleted LOCAL.
                1 => std::fs::remove_file(&local).unwrap(),
                // Somebody replaced LOCAL with a socket that is not ours.
                2 => {
                    std::fs::remove_file(&local).unwrap();
                    std::mem::forget(UnixListener::bind(&local).unwrap());
                }
                // The master was replaced between ticks.
                3 => fake.set_master(Some(2)),
                _ => {}
            }
        },
        &mut std::io::sink(),
    );

    assert_eq!(after_tick, [1, 2, 3, 4], "one re-forward per kind of drift");
    let record = read_record(&host, &local);
    assert!(record.is_none(), "unforwarded at the end");
}

#[test]
fn an_undrifted_forward_is_not_touched() {
    let fake = Fake::new();
    let _master = master(&fake);
    let local = scratch().join("c.sock");
    for _ in 0..5 {
        fake.push(running());
    }
    fake.push(done(0));

    run_to_end(&fake, &[spec(&local)]);

    assert_eq!(forwards(&fake), 1);
}

#[test]
fn a_wedge_seen_while_holding_prints_the_hand_back_and_keeps_holding() {
    let fake = Fake::new();
    let local = scratch().join("c.sock");
    // A master whose table is wedged: forward exits 0 and binds nothing.
    fake.on_mux(|_| {});
    fake.push(running()).push(running()).push(done(0));

    let (code, out) = run_to_end(&fake, &[spec(&local)]);

    assert_eq!(code, 0, "held until the job ended: {out}");
    assert_eq!(out.matches("wedged").count(), 1, "said once: {out}");
    assert!(out.contains("-O exit"), "{out}");
    assert!(forwards(&fake) >= 2, "kept trying to repair");
}

// -- the screen -------------------------------------------------------------------

#[test]
fn the_status_line_names_the_job_host_forwards_attach_and_stop() {
    let fake = Fake::new();
    let _master = master(&fake);
    let local = scratch().join("c.sock");
    fake.push(done(0));

    let (_, out) = run_to_end(&fake, &[spec(&local)]);

    assert!(out.contains("a1b2c3"), "{out}");
    assert!(out.contains("on lease"), "{out}");
    assert!(out.contains(&format!("{} -> /remote/ctl.sock", local.display())));
    assert!(
        out.contains("muster pick-and-connect --mode agents  # (tmux: prefix a) ctrl-g shows crew, select mule-a1b2c3"),
        "{out}"
    );
    assert!(out.contains("mule rm --host lease a1b2c3"), "{out}");
}

#[test]
fn the_screen_is_mirrored_in_the_window_and_after_it_only_on_change() {
    // Inside the window every probe carries the capture.
    let fake = Fake::new();
    let _master = master(&fake);
    let local = scratch().join("c.sock");
    fake.push(running()).push(running()).push(done(0));
    run_to_end(&fake, &[spec(&local)]);
    assert!(
        fake.scripts().iter().all(|s| s.contains("capture-pane")),
        "mirrored while the window is open"
    );

    // Past it, a quiet tick probes state only; the final screen still prints.
    let fake = Fake::new();
    let _master = master(&fake);
    let local = scratch().join("c.sock");
    let specs = [spec(&local)];
    let host = host();
    let id = id();
    fake.push(running())
        .push(running())
        .push(running())
        .push(Output::ok("exists=1\nrc=0\nalive=0\nsize=0\nbytes:\n"))
        .push(done(0));
    let mut out = Vec::new();
    let code = hold(
        &fake,
        &Hold {
            host: &host,
            id: &id,
            specs: &specs,
            mirror_for: Duration::ZERO,
        },
        &mut |_| {},
        &mut out,
    );
    assert_eq!(code, 0);
    let scripts = fake.scripts();
    let captures: Vec<bool> = scripts.iter().map(|s| s.contains("capture-pane")).collect();
    // starting -> running is a change of state, so the next tick carries one
    // screen; a quiet tick after it does not; a quiet tick that sees the end
    // leaves the final screen to the next tick's probe.
    assert_eq!(captures, [false, true, false, false, true], "{scripts:#?}");
    assert!(String::from_utf8_lossy(&out).contains("final screen"));
}

#[test]
fn a_terminal_tick_still_makes_only_one_locked_call() {
    // Past the window a state-only probe sees the end. The final screen is
    // fetched by the next tick's probe, never by a second call in the same
    // tick: SPEC § Leases, one locked call per tick, exit included.
    let fake = Fake::new();
    let host = host();
    let id = id();
    let running = "exists=1\nrc=\nalive=1\nsize=0\nbytes:\n";
    fake.push(Output::ok(running))
        .push(Output::ok(running))
        .push(Output::ok(running))
        .push(Output::ok("exists=1\nrc=7\nalive=0\nsize=0\nbytes:\n"))
        .push(Output::ok(
            "exists=1\nrc=7\nalive=0\nsize=0\nbytes:\nfinal screen\n",
        ));
    let mut pauses = 0;
    let mut out = Vec::new();
    let code = hold(
        &fake,
        &Hold {
            host: &host,
            id: &id,
            specs: &[],
            mirror_for: Duration::ZERO,
        },
        &mut |_| pauses += 1,
        &mut out,
    );
    assert_eq!(code, 7);
    assert_eq!(
        fake.scripts().len(),
        pauses + 1,
        "one locked probe per tick, even at exit"
    );
    let out = String::from_utf8_lossy(&out);
    assert!(out.contains("final screen"), "{out}");
    assert!(out.contains("done 7"), "{out}");
}

#[test]
fn the_end_seen_is_the_exit_even_if_the_final_capture_fails() {
    // The deferred capture is cosmetic: the job was seen done with 7, so the
    // lease exits 7 whether the next probe fails or finds the state removed.
    for last in [
        Output::fail(255, "Connection reset"),
        Output::ok("exists=0\nrc=\nalive=0\nsize=0\nbytes:\n"),
    ] {
        let fake = Fake::new();
        let host = host();
        let id = id();
        fake.push(Output::ok("exists=1\nrc=\nalive=1\nsize=0\nbytes:\n"))
            .push(Output::ok("exists=1\nrc=\nalive=1\nsize=0\nbytes:\n"))
            .push(Output::ok("exists=1\nrc=7\nalive=0\nsize=0\nbytes:\n"))
            .push(last);
        let mut out = Vec::new();
        let code = hold(
            &fake,
            &Hold {
                host: &host,
                id: &id,
                specs: &[],
                mirror_for: Duration::ZERO,
            },
            &mut |_| {},
            &mut out,
        );
        let out = String::from_utf8_lossy(&out);
        assert_eq!(code, 7, "{out}");
        assert!(out.contains("done 7"), "{out}");
        assert_eq!(fake.scripts().len(), 4);
    }
}

/// A writer whose every write fails, as a hung-up tty or a closed pipe does.
struct Dead;

impl Write for Dead {
    fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
        Err(std::io::Error::from_raw_os_error(libc::EIO))
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Err(std::io::Error::from_raw_os_error(libc::EIO))
    }
}

#[test]
fn a_dead_stdout_neither_panics_nor_ends_the_hold() {
    let fake = Fake::new();
    let _master = master(&fake);
    let local = scratch().join("c.sock");
    fake.push(running()).push(running()).push(done(9));
    let host = host();
    let id = id();
    let specs = [spec(&local)];

    let code = hold(&fake, &lease(&host, &id, &specs), &mut |_| {}, &mut Dead);

    assert_eq!(code, 9);
}

// -- signals ----------------------------------------------------------------------

#[derive(Default)]
struct Recorded(Vec<&'static str>);

impl SignalSteps for Recorded {
    fn redirect_stdio(&mut self) {
        self.0.push("redirect");
    }
    fn spawn_stop(&mut self) {
        self.0.push("stop");
    }
    fn unforward(&mut self) {
        self.0.push("unforward");
    }
}

#[test]
fn the_signal_path_redirects_then_stops_then_unforwards_then_exits() {
    for (signal, code) in [
        (libc::SIGHUP, 129),
        (libc::SIGINT, 130),
        (libc::SIGTERM, 143),
    ] {
        let mut steps = Recorded::default();
        assert_eq!(on_signal(&mut steps, signal), code);
        assert_eq!(steps.0, ["redirect", "stop", "unforward"]);
    }
}

/// A transport whose locked call blocks until released, so a test can stop
/// the gate with a call in flight.
struct Gated {
    entered: std::sync::mpsc::SyncSender<()>,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
}

impl Transport for Gated {
    fn run_unlocked(&self, _: &Host, _: &str) -> anyhow::Result<Output> {
        self.entered.send(()).unwrap();
        self.release.lock().unwrap().recv().unwrap();
        Ok(Output::ok(""))
    }

    fn mux_op(&self, _: &Host, _: MuxOp) -> anyhow::Result<Output> {
        Ok(Output::ok(""))
    }
}

#[test]
fn stopping_waits_for_the_call_in_flight_and_refuses_the_next() {
    // The signal path must not exit while its probe holds the one session
    // (killing the local ssh leaves the remote script holding it), and must
    // not let the main thread start another probe meanwhile.
    use mule::transport::InFlight;
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let ssh = Arc::new(InFlight::new(Gated {
        entered: entered_tx,
        release: Mutex::new(release_rx),
    }));
    let stopper = ssh.stopper();

    let call = {
        let ssh = Arc::clone(&ssh);
        std::thread::spawn(move || ssh.run(&host(), "probe").is_ok())
    };
    entered_rx.recv().unwrap();

    // In flight: a short stop gives up and reports it.
    assert!(!stopper.stop(Duration::from_millis(50)));

    release_tx.send(()).unwrap();
    assert!(call.join().unwrap(), "the call in flight finishes normally");
    assert!(stopper.stop(Duration::ZERO), "nothing left running");
    // The gate stayed closed: the next call never reaches ssh. (Checked after
    // the first returns, because both queue on the same ticket lock. With the
    // sender gone, a call that did reach `Gated` panics rather than hangs.)
    drop(release_tx);
    assert!(ssh.run(&host(), "next probe").is_err());
}

#[test]
fn stopping_returns_once_the_call_in_flight_returns() {
    use mule::transport::InFlight;
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let ssh = Arc::new(InFlight::new(Gated {
        entered: entered_tx,
        release: Mutex::new(release_rx),
    }));
    let stopper = ssh.stopper();
    let call = {
        let ssh = Arc::clone(&ssh);
        std::thread::spawn(move || ssh.run(&host(), "probe").is_ok())
    };
    entered_rx.recv().unwrap();

    let releaser = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(100));
        release_tx.send(()).unwrap();
    });
    let started = std::time::Instant::now();
    assert!(stopper.stop(Duration::from_secs(10)));
    assert!(started.elapsed() < Duration::from_secs(5));
    assert!(call.join().unwrap());
    releaser.join().unwrap();
}

#[test]
fn a_call_that_ends_after_grace_is_not_reported_clean() {
    // True means the call ended within grace. A stop that trusted STOPPED
    // from a poll before looking at the clock, after an unconditional 10ms
    // sleep, reported a call held 4ms past a 1ms grace as clean.
    use mule::transport::InFlight;
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let ssh = Arc::new(InFlight::new(Gated {
        entered: entered_tx,
        release: Mutex::new(release_rx),
    }));
    let stopper = ssh.stopper();
    let call = {
        let ssh = Arc::clone(&ssh);
        std::thread::spawn(move || ssh.run(&host(), "probe").is_ok())
    };
    entered_rx.recv().unwrap();

    let releaser = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(4));
        release_tx.send(()).unwrap();
    });
    assert!(
        !stopper.stop(Duration::from_millis(1)),
        "the call outlived the 1ms grace"
    );
    releaser.join().unwrap();
    assert!(call.join().unwrap());
}

/// The first locked call blocks until released; every later one that reaches
/// it is counted and returns at once.
struct FirstBlocks {
    entered: std::sync::mpsc::SyncSender<()>,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
    calls: AtomicU32,
}

impl Transport for FirstBlocks {
    fn run_unlocked(&self, _: &Host, _: &str) -> anyhow::Result<Output> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            self.entered.send(()).unwrap();
            self.release.lock().unwrap().recv().unwrap();
        }
        Ok(Output::ok(""))
    }

    fn mux_op(&self, _: &Host, _: MuxOp) -> anyhow::Result<Output> {
        Ok(Output::ok(""))
    }
}

#[test]
fn a_stop_begun_during_a_call_refuses_every_racing_call() {
    // Admission must close when the stop begins, not when the call in flight
    // ends: a gate left open while the stop waits hands the freed slot to the
    // next caller in line, and the process exits with that call holding the
    // one session. One round loses the race only some of the time on a gate
    // that stays open (measured: 3 of 5 runs), so run several.
    let admitted: u32 = (0..10).map(|_| stop_race_round()).sum();
    assert_eq!(admitted, 0, "calls started after the stop began");
}

/// One call busy, a stop begun, four racers queued behind the call: returns
/// how many racers the gate admitted before the stop returned.
fn stop_race_round() -> u32 {
    use mule::transport::InFlight;
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let ssh = Arc::new(InFlight::new(FirstBlocks {
        entered: entered_tx,
        release: Mutex::new(release_rx),
        calls: AtomicU32::new(0),
    }));
    let stopper = ssh.stopper();
    let host = host();

    let call = {
        let (ssh, host) = (Arc::clone(&ssh), host.clone());
        std::thread::spawn(move || ssh.run(&host, "probe").is_ok())
    };
    entered_rx.recv().unwrap();

    let stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop = {
        let (stopper, stopped) = (stopper.clone(), Arc::clone(&stopped));
        std::thread::spawn(move || {
            let clean = stopper.stop(Duration::from_secs(10));
            stopped.store(true, Ordering::SeqCst);
            clean
        })
    };
    // Let the stop begin while the call is still busy.
    std::thread::sleep(Duration::from_millis(20));

    // Racers queue on the ticket behind the call in flight and hit the gate
    // the moment it is freed, until the stop has returned.
    let racers: Vec<_> = (0..4)
        .map(|_| {
            let (ssh, host, stopped) = (Arc::clone(&ssh), host.clone(), Arc::clone(&stopped));
            std::thread::spawn(move || {
                let mut admitted = 0;
                loop {
                    let done = stopped.load(Ordering::SeqCst);
                    if ssh.run(&host, "racer").is_ok() {
                        admitted += 1;
                    }
                    if done {
                        return admitted;
                    }
                }
            })
        })
        .collect();
    std::thread::sleep(Duration::from_millis(20));
    release_tx.send(()).unwrap();

    assert!(call.join().unwrap(), "the call in flight finishes normally");
    assert!(stop.join().unwrap(), "it finished within grace");
    let admitted = racers.into_iter().map(|r| r.join().unwrap()).sum();
    assert!(stopper.stop(Duration::ZERO), "the gate stays closed");
    admitted
}
