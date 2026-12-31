mod common;

use std::io::Cursor;
use std::sync::Mutex;
use std::sync::mpsc::{Receiver, Sender};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use common::local::isolate_state;

use mule::config::{Config, Host};
use mule::errors::{EXIT_DROPPED, EXIT_ORPHAN, EXIT_TIMEOUT, MuleError, exit_code};
use mule::tail::{Selection, follow, follow_deferred, once, once_mode_aware};
use mule::transport::{Fake, Output};

fn host() -> Host {
    isolate_state();
    Config::parse("[hosts.dev]\ntarget = \"build.example\"\nsocket = \"/tmp/mule.sock\"\n")
        .unwrap()
        .host(None)
        .unwrap()
        .clone()
}

fn reply(state: &str, size: u64, bytes: &[u8]) -> Output {
    let mut stdout = format!("exists=1\n{state}\nsize={size}\nbytes:\n").into_bytes();
    stdout.extend_from_slice(bytes);
    Output::ok(stdout)
}

#[test]
fn follow_streams_each_byte_once_and_returns_the_job_rc() {
    isolate_state();
    let fake = Fake::new();
    fake.push(reply("rc=\nalive=1", 1, b"a"));
    fake.push(reply("rc=\nalive=1", 2, b"b"));
    fake.push(reply("rc=3\nalive=0", 2, b""));
    let mut out = Cursor::new(Vec::new());

    let code = follow(&fake, &host(), &"abc123".parse().unwrap(), 0, &mut out).unwrap();

    assert_eq!(code, 3);
    assert_eq!(out.into_inner(), b"ab");
    let scripts = fake.scripts();
    assert!(scripts[0].contains("tail -c +1"));
    assert!(scripts[1].contains("tail -c +2"));
    assert!(scripts[2].contains("tail -c +3"));
}

#[test]
fn follow_does_not_trust_an_overlapping_reported_size_as_the_offset() {
    isolate_state();
    let fake = Fake::new();
    fake.push(reply("rc=\nalive=1", 20, b"a"));
    fake.push(reply("rc=0\nalive=0", 20, b"b"));
    let mut out = Cursor::new(Vec::new());

    follow(&fake, &host(), &"abc123".parse().unwrap(), 7, &mut out).unwrap();

    assert_eq!(out.into_inner(), b"ab");
    assert!(fake.scripts()[1].contains("tail -c +9"));
}

#[test]
fn follow_reports_an_orphan_instead_of_inventing_an_exit_code() {
    isolate_state();
    let fake = Fake::new();
    fake.push(reply("rc=\nalive=0", 4, b"last"));
    let mut out = Cursor::new(Vec::new());

    let error = follow(&fake, &host(), &"dead42".parse().unwrap(), 0, &mut out).unwrap_err();

    assert!(matches!(
        error.downcast_ref::<MuleError>(),
        Some(MuleError::Orphan { id }) if id == "dead42"
    ));
    assert_eq!(exit_code(&error), EXIT_ORPHAN);
    assert_eq!(out.into_inner(), b"last");
}

#[test]
fn follow_names_the_resume_command_after_a_connection_error() {
    isolate_state();
    let fake = Fake::new();
    fake.push(reply("rc=\nalive=1", 1, b"a"));
    fake.push(Output::fail(255, "connection reset"));
    let mut out = Cursor::new(Vec::new());

    let error = follow(&fake, &host(), &"abc123".parse().unwrap(), 0, &mut out).unwrap_err();

    assert!(matches!(
        error.downcast_ref::<MuleError>(),
        Some(MuleError::Dropped { id }) if id == "abc123"
    ));
    assert_eq!(exit_code(&error), EXIT_DROPPED);
    assert!(error.to_string().contains("mule tail abc123"));
}

#[test]
fn deferred_follow_writes_the_log_only_after_completion() {
    isolate_state();
    let fake = Fake::new();
    fake.push(reply("rc=\nalive=1", 1, b"a"));
    // Done, but its log pipeline still runs: not yet.
    fake.push(reply("rc=0\nalive=1\ndrained=0", 1, b""));
    fake.push(reply("rc=0\nalive=1\ndrained=1", 2, b"b"));
    fake.push(Output::ok("ab"));
    let mut out = Cursor::new(Vec::new());

    assert_eq!(
        follow_deferred(&fake, &host(), &"abc123".parse().unwrap(), &mut out).unwrap(),
        0
    );
    assert_eq!(out.into_inner(), b"ab");
    let scripts = fake.scripts();
    assert_eq!(scripts.len(), 4, "three probes, then one read of the log");
    let log_read = format!(
        "cat {}/log",
        mule::wrapper::state_dir(&"abc123".parse().unwrap())
    );
    for (i, script) in scripts.iter().enumerate() {
        assert_eq!(script.contains(&log_read), i == 3, "call {i}: {script}");
    }
}

#[test]
fn one_shot_tail_limits_the_remote_read_before_taking_stdout() {
    isolate_state();
    let cases = [
        (Selection::LastBytes, "tail -c 65536"),
        (Selection::All, "cat"),
        (Selection::Lines(12), "tail -n 12"),
    ];

    for (selection, command) in cases {
        let fake = Fake::new();
        fake.push(Output::ok([0, 0xff, b'x']));
        let mut out = Cursor::new(Vec::new());

        once(
            &fake,
            &host(),
            &"abc123".parse().unwrap(),
            selection,
            &mut out,
        )
        .unwrap();

        assert_eq!(out.into_inner(), [0, 0xff, b'x']);
        assert!(fake.scripts()[0].contains(command));
    }
}

#[test]
fn tui_tail_selects_running_screen_saved_screen_and_explicit_transcript() {
    isolate_state();
    let id = "abc123".parse().unwrap();
    let cases = [
        (
            Output::ok(b"\x1elive pane"),
            false,
            Selection::LastBytes,
            b"live pane".as_slice(),
            "capture-pane -p -J",
        ),
        (
            Output::ok(b"\x1esaved screen"),
            false,
            Selection::All,
            b"saved screen".as_slice(),
            "cat \"${XDG_STATE_HOME:-$HOME/.local/state}/mule/jobs/abc123\"/screen",
        ),
        (
            Output::ok(b"raw\x1f"),
            true,
            Selection::LastBytes,
            b"raw".as_slice(),
            "tail -c 65536",
        ),
    ];

    for (output, transcript, selection, expected, command) in cases {
        let fake = Fake::new();
        fake.push(output);
        let mut out = Vec::new();

        if transcript {
            once(&fake, &host(), &id, selection, &mut out).unwrap();
        } else {
            once_mode_aware(&fake, &host(), &id, selection, &mut out).unwrap();
        }

        assert_eq!(out, expected);
        assert!(fake.scripts().last().unwrap().contains(command));
    }
}

#[test]
fn tui_tail_never_falls_back_to_the_transcript_when_the_pane_is_missing() {
    isolate_state();
    let fake = Fake::new();
    fake.push(Output::ok(b"\x1e"));
    let mut out = Vec::new();

    let id = "abc123".parse().unwrap();
    once_mode_aware(&fake, &host(), &id, Selection::LastBytes, &mut out).unwrap();

    assert!(out.is_empty());
    assert_eq!(fake.scripts().len(), 1);
    let script = &fake.scripts()[0];
    let tui_branch = script.split("else printf").next().unwrap();
    assert!(!tui_branch.contains("/log"));
}

#[test]
fn a_job_that_finishes_within_one_probe_still_prints_its_output() {
    // `rc` and `log` are written by different ends of a pipeline, so `rc` can
    // land while the log's last bytes are still in flight -- measured, with the
    // log file not yet created. Returning on the first `Done` therefore dropped
    // the output of any job short enough to finish inside one probe interval,
    // which is most of them: `mule run --wait ls` printed the id and nothing.
    isolate_state();
    let fake = Fake::new();
    // First probe: already done, its log pipeline still running, no bytes yet.
    fake.push(reply("rc=0\nalive=1\ndrained=0", 0, b""));
    // Some bytes, then none twice: neither means the log is final.
    fake.push(reply("rc=0\nalive=1\ndrained=0", 6, b"early\n"));
    fake.push(reply("rc=0\nalive=1\ndrained=0", 6, b""));
    fake.push(reply("rc=0\nalive=1\ndrained=0", 6, b""));
    // The last bytes, and the log final.
    fake.push(reply("rc=0\nalive=1\ndrained=1", 11, b"late\n"));

    let mut out = Vec::new();
    let code = mule::tail::follow(&fake, &host(), &"abc123".parse().unwrap(), 0, &mut out).unwrap();

    assert_eq!(code, 0);
    assert_eq!(
        String::from_utf8_lossy(&out),
        "early\nlate\n",
        "output arriving with rc must not be lost"
    );
    let scripts = fake.scripts();
    assert_eq!(scripts.len(), 5, "read until the log is final, no further");
    assert!(scripts[4].contains("tail -c +7"), "{}", scripts[4]);
}

#[test]
fn a_zero_timeout_returns_a_typed_timeout_after_one_state_probe() {
    isolate_state();
    let fake = Fake::new();
    fake.push(reply("rc=\nalive=1", 0, b""));
    let id = "abc123".parse().unwrap();

    let error = mule::tail::wait_only(&fake, &host(), &id, Some(0)).unwrap_err();

    assert!(matches!(
        error.downcast_ref::<MuleError>(),
        Some(MuleError::Timeout { id }) if id == "abc123"
    ));
    assert_eq!(exit_code(&error), EXIT_TIMEOUT);
    assert_eq!(fake.scripts().len(), 1);
}

#[test]
fn a_plain_wait_does_not_pay_for_the_terminal_read() {
    // `wait` prints nothing, so the extra round trip would be pure cost on the
    // channel it is meant to protect.
    isolate_state();
    let fake = Fake::new();
    fake.push(Output::ok("exists=1\nrc=2\nalive=0\nsize=0\nbytes:\n"));

    let code = mule::tail::wait_only(&fake, &host(), &"abc123".parse().unwrap(), None).unwrap();

    assert_eq!(code, 2);
    assert_eq!(fake.scripts().len(), 1, "no terminal read when not tailing");
}

#[test]
fn a_log_still_held_open_ends_the_follow_at_the_bound() {
    // A job may leave a server running for good.
    isolate_state();
    let fake = Fake::new();
    for _ in 0..200 {
        fake.push(reply("rc=0\nalive=1\ndrained=0", 0, b""));
    }
    let started = Instant::now();
    // Its own host and socket: its probes would queue the other tests'.
    let held = Host {
        name: "held".into(),
        socket: "/tmp/mule-held.sock".into(),
        ..host()
    };

    let code = follow(&fake, &held, &"abc123".parse().unwrap(), 0, &mut Vec::new()).unwrap();

    assert_eq!(code, 0);
    assert!(started.elapsed() >= Duration::from_secs(5));
    assert!(fake.scripts().len() < 200, "bounded by the clock");
}

/// Another caller, queued from the first call on: the next one waits behind it.
struct Overtaken {
    fake: Fake,
    /// Dropped, or sent to, it lets the queued caller go.
    release: Option<Sender<()>>,
    held: Mutex<Option<Receiver<()>>>,
    waiter: Mutex<Option<JoinHandle<()>>>,
}

impl Overtaken {
    fn new() -> Self {
        let (release, held) = std::sync::mpsc::channel();
        Self {
            fake: Fake::new(),
            release: Some(release),
            held: Mutex::new(Some(held)),
            waiter: Mutex::new(None),
        }
    }

    /// Let the queued caller go, and wait until it has given up the lock. Not
    /// under this host's lock: the caller may still be queued for it.
    fn release(&mut self) {
        drop(self.release.take());
        if let Some(waiter) = self.waiter.lock().unwrap().take() {
            let _ = waiter.join();
        }
    }
}

impl Drop for Overtaken {
    fn drop(&mut self) {
        self.release();
    }
}

impl mule::transport::Transport for Overtaken {
    fn run_unlocked(&self, host: &Host, script: &str) -> anyhow::Result<Output> {
        if let Some(held) = self.held.lock().unwrap().take() {
            let lock = mule::lock::lock_path(&host.name);
            let queue = lock.clone();
            *self.waiter.lock().unwrap() = Some(std::thread::spawn(move || {
                let _ = mule::lock::with_lock_at(&queue, || {
                    let _ = held.recv_timeout(Duration::from_secs(60));
                });
            }));
            // Bounded: a ticket that never appears is a setup error to report,
            // not a hang. The tail's own deadline has not started yet.
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                let queue: Vec<String> = std::fs::read_dir(&lock)?
                    .filter_map(Result::ok)
                    .map(|e| e.file_name().to_string_lossy().into_owned())
                    .collect();
                if queue.iter().any(|name| name.starts_with("waiter.")) {
                    break;
                }
                anyhow::ensure!(
                    Instant::now() < deadline,
                    "test setup: no second caller queued for {} within 5s; its queue holds {queue:?}",
                    host.name
                );
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        self.fake.run_unlocked(host, script)
    }

    fn mux_op(&self, host: &Host, op: mule::transport::MuxOp) -> anyhow::Result<Output> {
        self.fake.mux_op(host, op)
    }
}

#[test]
fn the_wait_for_a_finished_log_is_bounded_in_the_queue_too() {
    isolate_state();
    let busy = Host {
        name: "busy".into(),
        socket: "/tmp/mule-busy.sock".into(),
        ..host()
    };
    let id = "abc123".parse().unwrap();
    let mut t = Overtaken::new();
    t.fake.push(reply("rc=4\nalive=1\ndrained=0", 0, b""));
    let started = Instant::now();

    let code = follow(&t, &busy, &id, 0, &mut Vec::new()).unwrap();

    assert_eq!(code, 4);
    let took = started.elapsed().as_secs();
    assert!((5..30).contains(&took), "{took}s");
    assert_eq!(t.fake.scripts().len(), 1, "its turn never came");

    // The ticket it gave up holds nobody back.
    t.release();
    t.fake.push(reply("rc=4\nalive=0\ndrained=1", 0, b""));
    assert_eq!(follow(&t, &busy, &id, 0, &mut Vec::new()).unwrap(), 4);
}
