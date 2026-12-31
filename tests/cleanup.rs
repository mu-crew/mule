//! Layer 1 for the signal infrastructure and the detached-cleanup command.
//!
//! The behaviour end to end (a real signal, a real sshd) is in
//! `tests/local_sshd.rs`; these pin the pieces that decide it.

use std::ffi::OsStr;
use std::path::Path;
use std::time::{Duration, Instant};

use mule::cleanup::{STOP_RETRY_FOR, Signals, StopRetry, rm_command};
use mule::wrapper::JobId;

fn args(command: &std::process::Command) -> Vec<&OsStr> {
    command.get_args().collect()
}

/// `path` as the child must be given it: rooted at this process's directory,
/// not at whatever directory the child ends up in.
fn rooted(path: &str) -> String {
    std::env::current_dir()
        .unwrap()
        .join(path)
        .display()
        .to_string()
}

#[test]
fn the_cleanup_child_gets_the_effective_config_quiet_host_and_the_id() {
    let id: JobId = "abc123".parse().unwrap();
    // An absent --config stays absent: the child resolves the default itself.
    // A relative one is made absolute, so the child reads the same file.
    for (config, given) in [
        (None, None),
        (Some("c.toml"), Some(rooted("c.toml"))),
        (Some("/tmp/private.toml"), Some("/tmp/private.toml".into())),
    ] {
        let command = rm_command(
            Path::new("/opt/mule"),
            config.map(Path::new),
            "dev",
            &id,
            None,
            None,
        );

        assert_eq!(command.get_program(), "/opt/mule");
        let mut want: Vec<&str> = Vec::new();
        if let Some(given) = &given {
            want.extend(["--config", given.as_str()]);
        }
        want.extend(["--quiet", "rm", "--host", "dev", "abc123"]);
        assert_eq!(args(&command), want, "config {config:?}");
    }
}

#[test]
fn a_stop_that_retries_passes_only_the_fence_and_record_it_has() {
    let id: JobId = "abc123".parse().unwrap();
    // A lease is fenced and names its own record, made absolute if relative.
    // An exec has neither, and still retries.
    for (fence_gen, failed_file, extra) in [
        (
            Some(7),
            Some("/tmp/w1.job.abc123.stop-failed"),
            vec![
                "--fence-gen".to_string(),
                "7".into(),
                "--failed-file".into(),
                "/tmp/w1.job.abc123.stop-failed".into(),
            ],
        ),
        (
            Some(0),
            Some("w.job.abc123.stop-failed"),
            vec![
                "--fence-gen".to_string(),
                "0".into(),
                "--failed-file".into(),
                rooted("w.job.abc123.stop-failed"),
            ],
        ),
        (None, None, vec![]),
    ] {
        let retry = StopRetry {
            retry_for: STOP_RETRY_FOR,
            fence_gen,
            failed_file: failed_file.map(Path::new),
        };

        let command = rm_command(Path::new("/opt/mule"), None, "dev", &id, None, Some(&retry));

        let mut want: Vec<String> = [
            "--quiet",
            "rm",
            "--host",
            "dev",
            "abc123",
            "--retry-for",
            "600",
        ]
        .map(String::from)
        .into();
        want.extend(extra);
        let want: Vec<&OsStr> = want.iter().map(OsStr::new).collect();
        assert_eq!(args(&command), want, "fence {fence_gen:?}");
    }
}

#[test]
fn a_signal_sets_the_flag_and_wakes_a_sleeper_early() {
    // SIGUSR2 so the test cannot be mistaken for, or kill, a real stop signal.
    let signals = Signals::install(&[libc::SIGUSR2]).unwrap();
    assert_eq!(signals.pending(), None);

    let started = Instant::now();
    std::thread::spawn(|| {
        std::thread::sleep(Duration::from_millis(100));
        unsafe { libc::raise(libc::SIGUSR2) };
    });
    let seen = signals.wait(Some(Duration::from_secs(10)));

    assert_eq!(seen, Some(libc::SIGUSR2));
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "the sleep must be interruptible"
    );
    assert_eq!(signals.pending(), Some(libc::SIGUSR2), "sticky");
}

#[test]
fn waiting_without_a_signal_times_out_with_none() {
    let signals = Signals::install(&[libc::SIGUSR1]).unwrap();
    let started = Instant::now();

    assert_eq!(signals.wait(Some(Duration::from_millis(50))), None);
    assert!(started.elapsed() >= Duration::from_millis(40));
}
