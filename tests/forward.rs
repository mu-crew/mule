//! Test layer 1 for `mule forward` / `unforward`: the sequence, over `Fake`.
//!
//! `Fake::on_mux` plays the master. Like the real one it binds LOCAL on a
//! forward, leaves the file behind on a cancel, and fails to bind over an
//! existing file -- so a missing unlink shows up as a failure here, not only
//! against a real sshd (layer 3 covers that).

use std::collections::HashMap;
use std::ffi::OsString;
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use mule::config::{Config, Host};
use mule::errors::{EXIT_NO_MASTER, exit_code};
use mule::forward::{
    Spec, forward, lock_local, on_lock_contended, on_record_read, read_record, try_lock_local,
    unforward,
};
use mule::transport::{Fake, MuxOp};

fn isolate_state() {
    use std::sync::Once;
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let dir = std::env::temp_dir().join(format!("mule-fwd-state-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        // Safe: runs once, before any thread reads it.
        unsafe { std::env::set_var("XDG_STATE_HOME", &dir) };
    });
}

fn host() -> Host {
    Config::parse("[hosts.fwd]\ntarget = \"h\"\n")
        .unwrap()
        .host(None)
        .unwrap()
        .clone()
}

/// A short directory: unix socket paths are capped near 104 bytes on macOS and
/// `$TMPDIR` there is already ~50.
fn scratch() -> PathBuf {
    static SEQ: AtomicU32 = AtomicU32::new(0);
    let dir = PathBuf::from(format!(
        "/tmp/mf-{}-{}",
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

/// The master's table, by the `(LOCAL, REMOTE)` it was given, to the byte: that
/// is how it matches a cancel, and `PathBuf`'s `==` would forgive a mismatch.
type Listeners = Arc<Mutex<HashMap<(OsString, String), UnixListener>>>;

fn wire(local: &Path, remote: &str) -> (OsString, String) {
    (local.as_os_str().to_owned(), remote.to_owned())
}

/// A master that binds on forward and drops the listener (not the file) on a
/// cancel of the very same pair.
fn master(fake: &Fake) -> Listeners {
    master_and(fake, |_| {})
}

/// [`master`], plus a side channel that sees every op first.
fn master_and(fake: &Fake, also: impl Fn(&MuxOp) + Send + Sync + 'static) -> Listeners {
    let listeners: Listeners = Arc::default();
    master_on(fake, Arc::clone(&listeners), also);
    listeners
}

/// [`master_and`] with a given table, which two callers of one master share.
fn master_on(fake: &Fake, held: Listeners, also: impl Fn(&MuxOp) + Send + Sync + 'static) {
    fake.on_mux(move |op| {
        also(op);
        match op {
            MuxOp::ForwardUnix(local, remote) => {
                if let Ok(listener) = UnixListener::bind(local) {
                    held.lock().unwrap().insert(wire(local, remote), listener);
                }
            }
            MuxOp::CancelUnix(local, remote) => {
                held.lock().unwrap().remove(&wire(local, remote));
            }
            MuxOp::Check => {}
        }
    });
}

fn spec(local: &Path, remote: &str) -> Spec {
    Spec::parse(&format!("{}:{remote}", local.display())).unwrap()
}

fn kinds(ops: &[MuxOp]) -> Vec<String> {
    ops.iter()
        .map(|op| match op {
            MuxOp::Check => "check".to_string(),
            MuxOp::ForwardUnix(_, r) => format!("forward {r}"),
            MuxOp::CancelUnix(_, r) => format!("cancel {r}"),
        })
        .collect()
}

#[test]
fn forward_runs_check_cancel_unlink_forward_verify_record_in_that_order() {
    isolate_state();
    let dir = scratch();
    let local = dir.join("a.sock");
    // A stale socket file from an earlier forward: step 3 must unlink it, or
    // the fake master (like a master without StreamLocalBindUnlink) cannot bind.
    drop(UnixListener::bind(&local).unwrap());
    let fake = Fake::new();
    let _held = master(&fake);

    forward(&fake, &host(), &[spec(&local, "/r/a")]).unwrap();

    assert_eq!(
        kinds(&fake.mux_ops()),
        ["check", "cancel /r/a", "forward /r/a"]
    );
    assert!(fake.scripts().is_empty(), "no session was opened");
    let record = read_record(&host(), &local).expect("verified, so recorded");
    assert_eq!(record.remote, "/r/a");
    assert_eq!(record.master_pid, Some(4242));
    let meta = std::fs::metadata(&local).unwrap();
    use std::os::unix::fs::MetadataExt;
    assert_eq!((record.dev, record.ino), (meta.dev(), meta.ino()));
}

#[test]
fn a_changed_remote_cancels_the_recorded_spec_first_when_the_master_is_the_same() {
    isolate_state();
    let dir = scratch();
    let local = dir.join("b.sock");
    let fake = Fake::new();
    let _held = master(&fake);
    forward(&fake, &host(), &[spec(&local, "/r/one")]).unwrap();
    let before = fake.mux_ops().len();

    forward(&fake, &host(), &[spec(&local, "/r/two")]).unwrap();

    assert_eq!(
        kinds(&fake.mux_ops()[before..]),
        [
            "check",
            // The recorded spec: without this, the table wedges.
            "cancel /r/one",
            "cancel /r/two",
            "forward /r/two"
        ]
    );
    assert_eq!(read_record(&host(), &local).unwrap().remote, "/r/two");
}

#[test]
fn a_record_from_another_master_is_not_cancelled() {
    // A replaced master has none of the old forwards; cancelling one there is
    // noise at best.
    isolate_state();
    let dir = scratch();
    let local = dir.join("c.sock");
    let first = Fake::new().with_master_pid(1);
    let _held = master(&first);
    forward(&first, &host(), &[spec(&local, "/r/one")]).unwrap();

    let second = Fake::new().with_master_pid(2);
    let _held2 = master(&second);
    forward(&second, &host(), &[spec(&local, "/r/two")]).unwrap();

    assert_eq!(
        kinds(&second.mux_ops()),
        ["check", "cancel /r/two", "forward /r/two"]
    );
}

#[test]
fn a_non_socket_local_is_refused_untouched_with_exit_one() {
    isolate_state();
    let dir = scratch();
    let local = dir.join("data");
    std::fs::write(&local, "precious").unwrap();
    let fake = Fake::new();
    let _held = master(&fake);

    let error = forward(&fake, &host(), &[spec(&local, "/r/x")]).unwrap_err();

    assert_eq!(exit_code(&error), 1);
    assert!(format!("{error:#}").contains("not a socket"), "{error:#}");
    assert_eq!(std::fs::read_to_string(&local).unwrap(), "precious");
    assert!(
        !kinds(&fake.mux_ops())
            .iter()
            .any(|op| op.starts_with("forward")),
        "nothing was forwarded over a file that is not ours"
    );
    assert!(read_record(&host(), &local).is_none());
}

#[test]
fn a_failed_verify_is_exit_three_with_the_wedge_hand_back() {
    isolate_state();
    let dir = scratch();
    let local = dir.join("d.sock");
    // A master that says yes and binds nothing: the measured wedge.
    let fake = Fake::new();

    let error = forward(&fake, &host(), &[spec(&local, "/r/x")]).unwrap_err();

    assert_eq!(exit_code(&error), EXIT_NO_MASTER);
    let text = format!("{error:#}");
    assert!(text.contains("wedged"), "{text}");
    assert!(text.contains("-O exit"), "{text}");
    assert!(text.contains("ssh -MNf"), "{text}");
    assert!(text.contains("StreamLocalBindUnlink=yes"), "{text}");
    assert!(
        read_record(&host(), &local).is_none(),
        "unverified: no record"
    );
}

#[test]
fn a_wedge_does_not_roll_back_forwards_that_did_verify() {
    // The table is wedged, not the earlier forward: tearing it down would only
    // add cancels to a table that cannot be trusted. The human restarts the
    // master anyway.
    isolate_state();
    let dir = scratch();
    let (good, bad) = (dir.join("good.sock"), dir.join("bad.sock"));
    let fake = Fake::new();
    let held = Arc::clone(&master(&fake));
    let bad_path = bad.clone();
    let inner = Arc::clone(&held);
    fake.on_mux(move |op| {
        if let MuxOp::ForwardUnix(local, remote) = op
            && *local != bad_path
        {
            inner
                .lock()
                .unwrap()
                .insert(wire(local, remote), UnixListener::bind(local).unwrap());
        }
    });

    let error = forward(&fake, &host(), &[spec(&good, "/r/g"), spec(&bad, "/r/b")]).unwrap_err();

    assert_eq!(exit_code(&error), EXIT_NO_MASTER);
    assert!(read_record(&host(), &good).is_some());
}

#[test]
fn another_failure_cancels_what_this_call_added_and_names_the_first_failure() {
    isolate_state();
    let dir = scratch();
    let (first, blocker) = (dir.join("first.sock"), dir.join("blocker"));
    std::fs::write(&blocker, "x").unwrap();
    let fake = Fake::new();
    let held = master(&fake);

    let error = forward(
        &fake,
        &host(),
        &[spec(&first, "/r/1"), spec(&blocker, "/r/2")],
    )
    .unwrap_err();

    assert_eq!(exit_code(&error), 1);
    let text = format!("{error:#}");
    assert!(text.contains("blocker"), "names the failure: {text}");
    assert!(
        kinds(&fake.mux_ops()).contains(&"cancel /r/1".to_string()),
        "{:?}",
        fake.mux_ops()
    );
    assert!(held.lock().unwrap().is_empty(), "listener cancelled");
    assert!(!first.exists(), "its socket file is removed too");
    assert!(read_record(&host(), &first).is_none());
}

#[test]
fn a_refused_forward_is_exit_one_not_three() {
    isolate_state();
    let dir = scratch();
    let local = dir.join("e.sock");
    let fake = Fake::new();
    fake.push_mux(mule::transport::Output::ok("")) // the cancel
        .push_mux(mule::transport::Output::fail(
            255,
            "mux_client_forward: refused",
        ));

    let error = forward(&fake, &host(), &[spec(&local, "/r/x")]).unwrap_err();

    assert_eq!(exit_code(&error), 1);
    assert!(format!("{error:#}").contains("refused"), "{error:#}");
}

#[test]
fn no_master_is_exit_three_and_nothing_is_forwarded() {
    isolate_state();
    let dir = scratch();
    let fake = Fake::no_master();

    let error = forward(&fake, &host(), &[spec(&dir.join("f.sock"), "/r/x")]).unwrap_err();

    assert_eq!(exit_code(&error), EXIT_NO_MASTER);
    assert_eq!(kinds(&fake.mux_ops()), ["check"]);
}

#[test]
fn unforward_cancels_unlinks_forgets_and_is_idempotent() {
    isolate_state();
    let dir = scratch();
    let local = dir.join("g.sock");
    let fake = Fake::new();
    let held = master(&fake);
    forward(&fake, &host(), &[spec(&local, "/r/x")]).unwrap();
    assert!(local.exists());

    unforward(&fake, &host(), &[spec(&local, "/r/x")]).unwrap();
    assert!(!local.exists());
    assert!(read_record(&host(), &local).is_none());
    assert!(held.lock().unwrap().is_empty());

    // Again, and with no master at all.
    unforward(&Fake::no_master(), &host(), &[spec(&local, "/r/x")]).unwrap();
}

#[test]
fn unforward_leaves_a_non_socket_alone() {
    isolate_state();
    let dir = scratch();
    let local = dir.join("h");
    std::fs::write(&local, "keep").unwrap();
    unforward(&Fake::new(), &host(), &[spec(&local, "/r/x")]).unwrap();
    assert_eq!(std::fs::read_to_string(&local).unwrap(), "keep");
}

#[test]
fn specs_are_parsed_strictly() {
    assert!(Spec::parse("nocolon").is_err());
    assert!(Spec::parse(":/r").is_err());
    assert!(Spec::parse("/l:").is_err());
    assert!(Spec::parse("/l:/r:/x").is_err(), "ssh splits -L on ':'");
    assert!(
        Spec::parse("rel.sock:/r").unwrap().local.is_absolute(),
        "the master binds LOCAL against its own cwd, so it must be absolute"
    );
    assert!(
        Spec::parse_all(&["/l:/r1".into(), "/l:/r2".into()]).is_err(),
        "one LOCAL to two REMOTEs is the wedge"
    );
    // A space is just a character: paths go to ssh as argv, never a shell.
    assert_eq!(Spec::parse("/a b:/c d").unwrap().remote, "/c d");
}

#[test]
fn mux_args_carry_paths_as_single_argv_elements_and_never_a_remote_forward() {
    let host = host();
    let args = mule::transport::mux_args(
        &host,
        &MuxOp::ForwardUnix("/tmp/a b.sock".into(), "/r/c d".into()),
    );
    let tail = &args[args.len() - 4..];
    assert_eq!(tail, ["-O", "forward", "-L", "/tmp/a b.sock:/r/c d"]);
    for op in [
        MuxOp::Check,
        MuxOp::ForwardUnix("/l".into(), "/r".into()),
        MuxOp::CancelUnix("/l".into(), "/r".into()),
    ] {
        let args = mule::transport::mux_args(&host, &op);
        assert!(!args.iter().any(|a| a == "-R"), "{args:?}");
        assert!(args.contains(&"BatchMode=yes".to_string()), "{args:?}");
        assert!(
            args.contains(&"ProxyCommand=/usr/bin/false".to_string()),
            "{args:?}"
        );
    }
}

#[test]
fn the_master_command_sets_stream_local_bind_unlink() {
    // The master's own setting governs forwards; the client's is ignored
    // (measured). Without it a stale socket makes `-O forward` fail with 255.
    let command = mule::errors::master_command(&host());
    assert!(
        command.contains("-o StreamLocalBindUnlink=yes"),
        "{command}"
    );
    assert!(command.contains("ssh -MNf"), "{command}");
}

/// Only a hang guard: every lock test below is ordered by events, and a
/// correct build meets each within milliseconds.
const WATCHDOG: std::time::Duration = std::time::Duration::from_secs(60);

/// What a lock test sees of `op` on its own thread: `Contended` when its lock
/// attempt found the LOCAL's lock held (the kernel's answer, not a guess from
/// timing), `Entered(released)` at its first record read -- inside the locked
/// section -- with whether the test had released its hold by then.
#[derive(Debug, PartialEq)]
enum Seen {
    Contended,
    Entered { released: bool },
}

fn observe(
    released: Arc<std::sync::atomic::AtomicBool>,
    op: impl FnOnce() + Send + 'static,
) -> (std::sync::mpsc::Receiver<Seen>, std::thread::JoinHandle<()>) {
    let (tx, rx) = std::sync::mpsc::channel();
    let handle = std::thread::spawn(move || {
        let contended = tx.clone();
        let _c = on_lock_contended(move |_, _| {
            let _ = contended.send(Seen::Contended);
        });
        let _r = on_record_read(move |_, _| {
            let _ = tx.send(Seen::Entered {
                released: released.load(Ordering::SeqCst),
            });
        });
        op();
    });
    (rx, handle)
}

/// While another holder has LOCAL's lock, `op` must find it held before it
/// enters, and enter only once it is released. Layer-1 evidence for lock
/// acquisition order. The hold lasts until the attempt is seen, so a slow
/// thread cannot pass for a waiting one (a 300ms window could not tell).
fn assert_waits_for_the_lock(name: &str, op: impl FnOnce(&Path) + Send + 'static) {
    isolate_state();
    let dir = scratch();
    let local = dir.join("lk.sock");
    let lock = lock_local(&host(), &local).unwrap();
    let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let target = local.clone();
    let (seen, handle) = observe(Arc::clone(&released), move || op(&target));
    let first = seen.recv_timeout(WATCHDOG);
    // Released either way, so a failing op cannot hang the test on our hold.
    released.store(true, Ordering::SeqCst);
    drop(lock);
    assert_eq!(
        first,
        Ok(Seen::Contended),
        "{name} must find the LOCAL's lock held before it reads the record"
    );
    assert_eq!(
        seen.recv_timeout(WATCHDOG),
        Ok(Seen::Entered { released: true }),
        "{name} must enter once the lock is released"
    );
    handle.join().unwrap();
}

#[test]
fn forward_waits_for_the_locals_lock() {
    assert_waits_for_the_lock("forward", |local| {
        let fake = Fake::new();
        master(&fake);
        forward(&fake, &host(), &[spec(local, "/r/x")]).unwrap();
    });
}

#[test]
fn unforward_waits_for_the_locals_lock() {
    assert_waits_for_the_lock("unforward", |local| {
        unforward(&Fake::new(), &host(), &[spec(local, "/r/x")]).unwrap();
    });
}

#[test]
fn a_held_lock_on_another_local_does_not_block() {
    isolate_state();
    let dir = scratch();
    let held = lock_local(&host(), &dir.join("other.sock")).unwrap();
    let s = spec(&dir.join("lk.sock"), "/r/x");
    // `released` stays false: the other LOCAL is held throughout.
    let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (seen, handle) = observe(released, move || {
        unforward(&Fake::new(), &host(), &[s]).unwrap()
    });
    let first = seen.recv_timeout(WATCHDOG);
    drop(held);
    assert_eq!(
        first,
        Ok(Seen::Entered { released: false }),
        "a different LOCAL's lock must not block this one"
    );
    handle.join().unwrap();
}

#[test]
fn unforward_fails_with_exit_one_on_a_real_unlink_error_and_keeps_the_record() {
    use std::os::unix::fs::PermissionsExt;
    isolate_state();
    let dir = scratch();
    let sub = dir.join("ro");
    std::fs::create_dir(&sub).unwrap();
    let local = sub.join("g.sock");
    let fake = Fake::new();
    master(&fake);
    forward(&fake, &host(), &[spec(&local, "/r/x")]).unwrap();
    std::fs::set_permissions(&sub, std::fs::Permissions::from_mode(0o500)).unwrap();

    let result = unforward(&fake, &host(), &[spec(&local, "/r/x")]);
    let kept = read_record(&host(), &local).is_some();
    let remains = local.exists();
    std::fs::set_permissions(&sub, std::fs::Permissions::from_mode(0o700)).unwrap();

    if !remains {
        eprintln!("skipping: permissions are not enforced here (root?)");
        return;
    }
    let error = result.expect_err("a failed unlink is not success");
    assert_eq!(exit_code(&error), 1);
    assert!(format!("{error:#}").contains("g.sock"), "{error:#}");
    assert!(kept, "the record is the only trace of what is left");

    // And once the cause is fixed, the same call finishes the job.
    unforward(&fake, &host(), &[spec(&local, "/r/x")]).unwrap();
    assert!(!local.exists());
    assert!(read_record(&host(), &local).is_none());
}

/// The lock must precede the record read, not merely the writes.
///
/// Runs `op` on this thread with a hook on every record read that asks, at the
/// instant of the read, whether LOCAL's lock is held by someone else (a
/// try-lock from the hook fails iff `op` already holds it). Locked first, every
/// read sees the lock held; locked late, the read sees it free. No threads, no
/// sleeps: the outcome is decided by the order of two calls in `op`, so a slow
/// or loaded machine cannot change it. A late-lock mutant also fails if it
/// skips the hook (zero reads observed).
fn assert_record_read_holds_the_lock(name: &str, op: impl FnOnce(&Fake, &Path)) {
    isolate_state();
    let dir = scratch();
    let local = dir.join("rd.sock");
    let fake = Fake::new();
    master(&fake);
    forward(&fake, &host(), &[spec(&local, "/r/1")]).unwrap();

    let reads: Arc<Mutex<Vec<bool>>> = Arc::default();
    let log = Arc::clone(&reads);
    let guard = on_record_read(move |host, target| {
        let held = try_lock_local(host, target).unwrap().is_none();
        log.lock().unwrap().push(held);
    });
    op(&fake, &local);
    drop(guard);

    let reads = reads.lock().unwrap();
    assert!(!reads.is_empty(), "{name} never read the record");
    assert!(
        reads.iter().all(|held| *held),
        "{name} read the record without holding the LOCAL's lock: {reads:?}"
    );
}

#[test]
fn forward_takes_the_lock_before_it_reads_the_record() {
    assert_record_read_holds_the_lock("forward", |fake, local| {
        forward(fake, &host(), &[spec(local, "/r/2")]).unwrap();
    });
}

#[test]
fn unforward_takes_the_lock_before_it_reads_the_record() {
    assert_record_read_holds_the_lock("unforward", |fake, local| {
        unforward(fake, &host(), &[spec(local, "/r/2")]).unwrap();
    });
}

#[test]
fn unforward_of_a_different_remote_also_cancels_the_recorded_spec() {
    isolate_state();
    let dir = scratch();
    let local = dir.join("u.sock");
    let fake = Fake::new();
    master(&fake);
    forward(&fake, &host(), &[spec(&local, "/r/1")]).unwrap();
    let before = fake.mux_ops().len();

    unforward(&fake, &host(), &[spec(&local, "/r/2")]).unwrap();

    let ops = kinds(&fake.mux_ops()[before..]);
    assert_eq!(ops, ["cancel /r/1", "cancel /r/2"]);
    assert!(!local.exists());
    assert!(read_record(&host(), &local).is_none());
}

#[test]
fn two_spellings_of_one_local_are_one_forward() {
    isolate_state();
    let dir = scratch();
    std::fs::create_dir(dir.join("x")).unwrap();
    std::os::unix::fs::symlink(&dir, dir.join("link")).unwrap();
    let plain = dir.join("s");
    for alias in [dir.join("x/../s"), dir.join("link/s")] {
        let fake = Fake::new();
        let held = master(&fake);

        forward(&fake, &host(), &[spec(&alias, "/r1")]).unwrap();
        // A new REMOTE under another spelling replaces the first, cancelled
        // as the master knows it: a second table entry is the wedge.
        forward(&fake, &host(), &[spec(&plain, "/r2")]).unwrap();
        assert!(
            fake.mux_ops()
                .contains(&MuxOp::CancelUnix(alias.clone(), "/r1".into())),
            "{:?}",
            fake.mux_ops()
        );
        assert_eq!(held.lock().unwrap().len(), 1);
        let record = read_record(&host(), &alias).expect("one record for both");
        assert_eq!(
            (record.local, record.remote.as_str()),
            (plain.clone(), "/r2")
        );

        // The two exclude each other.
        let lock = lock_local(&host(), &alias).unwrap();
        assert!(try_lock_local(&host(), &plain).unwrap().is_none());
        drop(lock);

        // And undoing one spelling undoes the forward.
        unforward(&fake, &host(), &[spec(&alias, "/r2")]).unwrap();
        assert!(held.lock().unwrap().is_empty());
        assert!(read_record(&host(), &plain).is_none());

        let both = [
            format!("{}:/r1", alias.display()),
            format!("{}:/r2", plain.display()),
        ];
        let error = Spec::parse_all(&both).unwrap_err();
        assert!(error.to_string().contains("forwarded twice"), "{error}");
    }
}

#[test]
fn a_record_an_older_mule_kept_under_the_raw_spelling_is_still_cancelled() {
    isolate_state();
    let dir = scratch();
    std::fs::create_dir(dir.join("x")).unwrap();
    let alias = dir.join("x/../old");
    let old = mule::lock::state_dir().join(format!(
        "forwards/fwd/{:016x}",
        mule::forward::fnv1a(alias.as_os_str().as_encoded_bytes())
    ));
    std::fs::create_dir_all(old.parent().unwrap()).unwrap();
    std::fs::write(
        &old,
        format!(
            "local={}\nremote=/r1\npid=4242\ndev=1\nino=1\n",
            alias.display()
        ),
    )
    .unwrap();
    let fake = Fake::new();
    let _held = master(&fake);

    forward(&fake, &host(), &[spec(&alias, "/r2")]).unwrap();

    assert_eq!(
        kinds(&fake.mux_ops()),
        ["check", "cancel /r1", "cancel /r2", "forward /r2"]
    );
    assert!(!old.exists(), "replaced, not left beside the new one");
    assert_eq!(read_record(&host(), &alias).unwrap().remote, "/r2");
}

#[test]
fn a_rollback_leaves_a_forward_another_call_made_since() {
    isolate_state();
    // B forwards L1 again while A is at L2, then A's L2 fails. To another
    // REMOTE, and to the same one, where only the owner tells them apart.
    for remote in ["/b", "/a"] {
        let dir = scratch();
        let (first, second) = (dir.join("1"), dir.join("2"));
        let table: Listeners = Arc::default();
        let a = Fake::new();
        let (b_first, b_table, blocker) = (first.clone(), Arc::clone(&table), second.clone());
        master_on(&a, Arc::clone(&table), move |op| {
            // A's first act on L2.
            if matches!(op, MuxOp::CancelUnix(local, _) if *local == blocker) && !blocker.exists() {
                let b = Fake::new();
                master_on(&b, Arc::clone(&b_table), |_| {});
                forward(&b, &host(), &[spec(&b_first, remote)]).unwrap();
                std::fs::write(&blocker, "not a socket").unwrap();
            }
        });

        forward(&a, &host(), &[spec(&first, "/a"), spec(&second, "/x")]).unwrap_err();

        assert!(
            mule::forward::listening(&first),
            "{remote}: B was told this forward is up"
        );
        assert_eq!(read_record(&host(), &first).unwrap().remote, remote);
    }
}

/// Two config entries for one master, the second naming its socket through a
/// symlinked directory.
fn aliases() -> [Host; 2] {
    let dir = scratch();
    std::fs::create_dir(dir.join("real")).unwrap();
    std::os::unix::fs::symlink(dir.join("real"), dir.join("link")).unwrap();
    let config = Config::parse(&format!(
        "[hosts.one]\ntarget = \"h\"\nsocket = \"{d}/real/m\"\n\
         [hosts.two]\ntarget = \"h\"\nsocket = \"{d}/link/m\"\n",
        d = dir.display()
    ))
    .unwrap();
    ["one", "two"].map(|name| config.host(Some(name)).unwrap().clone())
}

#[test]
fn hosts_that_share_a_master_share_its_forwards() {
    isolate_state();
    let ([one, two], local) = (aliases(), scratch().join("s"));
    let fake = Fake::new();
    let held = master(&fake);

    forward(&fake, &one, &[spec(&local, "/r1")]).unwrap();
    assert_eq!(read_record(&two, &local), read_record(&one, &local));
    // Under a record each, this left /r1 in the table beside /r2: the wedge.
    forward(&fake, &two, &[spec(&local, "/r2")]).unwrap();

    let table: Vec<_> = held.lock().unwrap().keys().cloned().collect();
    assert_eq!(table, [wire(&local, "/r2")]);
    assert_eq!(read_record(&one, &local).unwrap().remote, "/r2");

    let lock = lock_local(&one, &local).unwrap();
    assert!(try_lock_local(&two, &local).unwrap().is_none());
    drop(lock);
    // Another master's forwards are its own.
    assert!(read_record(&host(), &local).is_none());

    unforward(&fake, &one, &[spec(&local, "/r2")]).unwrap();
    assert!(held.lock().unwrap().is_empty());
    assert!(read_record(&two, &local).is_none());
}

#[test]
fn a_rollback_leaves_a_forward_made_since_under_another_name_of_the_host() {
    isolate_state();
    let ([one, two], dir) = (aliases(), scratch());
    let (first, second) = (dir.join("1"), dir.join("2"));
    let table: Listeners = Arc::default();
    let a = Fake::new();
    let (b_first, b_table, blocker) = (first.clone(), Arc::clone(&table), second.clone());
    master_on(&a, Arc::clone(&table), move |op| {
        // A's first act on its second LOCAL, which then fails.
        if matches!(op, MuxOp::CancelUnix(local, _) if *local == blocker) && !blocker.exists() {
            let b = Fake::new();
            master_on(&b, Arc::clone(&b_table), |_| {});
            forward(&b, &two, &[spec(&b_first, "/a")]).unwrap();
            std::fs::write(&blocker, "not a socket").unwrap();
        }
    });

    forward(&a, &one, &[spec(&first, "/a"), spec(&second, "/x")]).unwrap_err();

    assert!(
        mule::forward::listening(&first),
        "the other caller was told this forward is up"
    );
    assert!(read_record(&one, &first).is_some());
}

#[test]
fn a_spelling_only_a_path_comparison_forgives_is_still_cancelled() {
    isolate_state();
    let dir = scratch();
    let plain = dir.join("s");
    // `Path` calls each of these equal to `plain`. The master does not.
    for alias in [
        format!("{}/./s", dir.display()),
        format!("{}//s", dir.display()),
    ] {
        assert_eq!(Path::new(&alias), plain, "or this proves nothing");
        for undo in [false, true] {
            let fake = Fake::new();
            let held = master(&fake);
            let aliased = Spec::parse(&format!("{alias}:/r")).unwrap();
            forward(&fake, &host(), &[aliased]).unwrap();

            if undo {
                unforward(&fake, &host(), &[spec(&plain, "/r")]).unwrap();
                assert!(held.lock().unwrap().is_empty(), "{alias}");
            } else {
                forward(&fake, &host(), &[spec(&plain, "/r")]).unwrap();
                let table: Vec<_> = held.lock().unwrap().keys().cloned().collect();
                assert_eq!(table, [wire(&plain, "/r")], "{alias}");
                unforward(&fake, &host(), &[spec(&plain, "/r")]).unwrap();
            }
        }
    }
}

/// Leave a record as an older mule did, under `host`'s name by `spelling`.
fn older_record(spelling: &Path, remote: &str) -> PathBuf {
    let path = mule::lock::state_dir().join(format!(
        "forwards/fwd/{:016x}",
        mule::forward::fnv1a(spelling.as_os_str().as_encoded_bytes())
    ));
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(
        &path,
        format!(
            "local={}\nremote={remote}\npid=4242\ndev=1\nino=1\n",
            spelling.display()
        ),
    )
    .unwrap();
    path
}

#[test]
fn every_record_an_older_mule_left_of_a_local_is_cancelled() {
    isolate_state();
    let dir = scratch();
    std::fs::create_dir(dir.join("x")).unwrap();
    let plain = dir.join("s");
    let fake = Fake::new();
    let _held = master(&fake);
    forward(&fake, &host(), &[spec(&plain, "/r1")]).unwrap();
    // One by a spelling this call does not use, beside this version's own: an
    // older lease that outlived the upgrade re-forwarded.
    let older = older_record(&dir.join("x/../s"), "/old");
    let another = older_record(&dir.join("another"), "/another");
    assert_eq!(read_record(&host(), &plain).unwrap().remote, "/r1");
    let before = fake.mux_ops().len();

    forward(&fake, &host(), &[spec(&plain, "/r2")]).unwrap();

    assert_eq!(
        kinds(&fake.mux_ops()[before..]),
        [
            "check",
            "cancel /r1",
            "cancel /old",
            "cancel /r2",
            "forward /r2"
        ]
    );
    assert!(!older.exists());
    assert!(another.exists(), "another LOCAL's");
}

#[test]
fn a_path_that_ends_in_a_carriage_return_is_recorded_whole() {
    isolate_state();
    let local = scratch().join("s\r");
    let fake = Fake::new();
    let _held = master(&fake);

    forward(&fake, &host(), &[spec(&local, "/r\r")]).unwrap();

    let record = read_record(&host(), &local).expect("found by its own name");
    assert_eq!((record.local, record.remote.as_str()), (local, "/r\r"));
}
