use std::path::PathBuf;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use mule::config::{Config, Host};
use mule::jobs::{Target, decode_command, kill, list, prune, remove, remove_one_script};
use mule::probe::State;
use mule::transport::{Fake, Output, Transport};

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

fn isolate_state() {
    use std::sync::Once;
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let dir = std::env::temp_dir().join(format!("mule-state-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        unsafe { std::env::set_var("XDG_STATE_HOME", &dir) };
    });
}

fn host() -> Host {
    isolate_state();
    Host {
        name: format!("jobs-test-{}", std::process::id()),
        target: "dev".into(),
        socket: PathBuf::from("/tmp/mule.sock"),
        tmux_socket: "mule".into(),
        max_running: 4,
        default_cwd: None,
        keep_days: 14,
        max_log_bytes: 100 * 1024 * 1024,
        max_job_secs: 0,
    }
}

#[test]
fn ls_json_is_stable_for_every_job_state() {
    let dir = std::env::temp_dir().join(format!(
        "mule-jobs-json-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let config = dir.join("config.toml");
    std::fs::write(
        &config,
        "[hosts.dev]\ntarget = \"dev\"\nsocket = \"/tmp/mule.sock\"\n",
    )
    .unwrap();
    let ssh = dir.join("ssh");
    std::fs::write(
        &ssh,
        "#!/bin/sh\ncase \" $* \" in *\" -O check \"*) exit 0;; esac\nprintf 'abc123\\t12\\t12\\t\\t1\\tZWNobyBoaQ==\\ndef456\\t34\\t9\\t9\\t0\\tZmFsc2U=\\nfed987\\t56\\t\\t\\t0\\tdHJ1ZQ==\\n'\n",
    )
    .unwrap();
    #[cfg(unix)]
    std::fs::set_permissions(&ssh, std::fs::Permissions::from_mode(0o755)).unwrap();

    let output = std::process::Command::new(env!("CARGO_BIN_EXE_mule"))
        .arg("--config")
        .arg(&config)
        .args(["ls", "--json"])
        .env("PATH", format!("{}:/usr/bin:/bin", dir.display()))
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        output.stdout,
        b"{\"items\":[{\"id\":\"abc123\",\"host\":\"dev\",\"state\":\"running\",\"rc\":null,\"age_secs\":12,\"runtime_secs\":12,\"cmd\":\"echo hi\"},{\"id\":\"def456\",\"host\":\"dev\",\"state\":\"done\",\"rc\":9,\"age_secs\":34,\"runtime_secs\":9,\"cmd\":\"false\"},{\"id\":\"fed987\",\"host\":\"dev\",\"state\":\"orphan\",\"rc\":null,\"age_secs\":56,\"runtime_secs\":null,\"cmd\":\"true\"}],\"unreachable\":[]}\n"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn list_parses_remote_jobs_and_keeps_recent_finished_ones() {
    let fake = Fake::new();
    // ages in seconds: running/12s, done/34s, orphan/56s. Commands use the
    // same base64 protocol as dispatch.
    fake.push(Output::ok(
        "abc123\t12\t12\t\t1\tZWNobyBoaQ==\n\
         def456\t34\t9\t9\t0\tZmFsc2U=\n\
         fed987\t56\t\t\t0\tdHJ1ZQ==\n",
    ));
    let cfg = Config::parse("[hosts.dev]\nsocket = \"/tmp/mule.sock\"\n").unwrap();

    let (rows, unreachable, _) = list(&cfg, &fake, None, false).unwrap();

    assert!(unreachable.is_empty());
    // All three are recent, so the default view shows the finished one too.
    // This is the fix: a short job is already `done` when the user first looks,
    // and `ls` is the documented recovery path for a lost id.
    assert_eq!(rows.len(), 3, "a recent finished job must not be hidden");
    assert_eq!(rows[0].id, "abc123");
    assert_eq!(rows[0].host, "dev");
    assert_eq!(rows[0].state, State::Running);
    assert_eq!(rows[0].age_secs, 12);
    assert_eq!(rows[0].runtime_secs, Some(12));
    assert_eq!(rows[0].cmd, "echo hi");
    assert_eq!(rows[1].state, State::Done(9));
    assert_eq!(rows[1].cmd, "false");
    assert_eq!(rows[2].state, State::Orphan);
    assert_eq!(rows[2].cmd, "true");
}

#[test]
fn command_codec_round_trips_protocol_values() {
    let values: &[&[u8]] = &[
        b"",
        b"a",
        b"ab",
        b"abc",
        b"line one\nline two\tend",
        &[0, 0xff, 0x80, b'\n'],
        &[b'x'; 4097],
    ];

    for value in values {
        let encoded = mule::wrapper::encode_command(value);
        assert_eq!(decode_command(&encoded).unwrap(), *value);
    }
}

#[test]
fn command_decoder_rejects_malformed_input() {
    for malformed in ["A=AA", "AA==AAAA", "AA==!", "AA$=", "AB==", "AAB="] {
        assert!(
            decode_command(malformed).is_err(),
            "accepted malformed base64 {malformed:?}"
        );
    }
}

#[test]
fn listing_uses_a_fixed_number_of_processes_for_hundreds_of_jobs() {
    let fake = Fake::new();
    fake.push(Output::ok(""));
    let cfg = Config::parse("[hosts.dev]\nsocket = \"/tmp/mule.sock\"\n").unwrap();
    list(&cfg, &fake, None, true).unwrap();
    let script = fake.scripts().pop().unwrap();

    // The listing runs inside the ticket lock, so its duration is a channel
    // outage for every other mule call. The original script forked four
    // processes per job and measured 14.1s at 300 jobs. The current script
    // measured 0.13s for 300 jobs, a 108x improvement. Execute the real script
    // over 300 directories with PATH shims that count every external process;
    // unlike a wall-clock bound, this asserts the shape regardless of load.
    let dir = std::env::temp_dir().join(format!(
        "mule-list-processes-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let jobs = dir.join("jobs");
    std::fs::create_dir_all(&jobs).unwrap();
    for i in 0..300 {
        let job = jobs.join(format!("{i:06x}"));
        std::fs::create_dir(&job).unwrap();
        std::fs::write(job.join("rc"), "0\n").unwrap();
        std::fs::write(job.join("cmd"), format!("echo job-{i}")).unwrap();
    }
    let invocations = dir.join("invocations");
    for command in [
        "tmux", "sed", "find", "stat", "date", "awk", "cat", "base64", "tr",
    ] {
        let real = std::process::Command::new("sh")
            .args(["-c", &format!("command -v {command}")])
            .output()
            .unwrap();
        let shim = dir.join(command);
        std::fs::write(
            &shim,
            format!(
                "#!/bin/sh\nprintf '%s\\n' {command} >> '{}'; exec '{}' \"$@\"\n",
                invocations.display(),
                String::from_utf8(real.stdout).unwrap().trim()
            ),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&shim, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
    }
    let script = script.replace(
        "${XDG_STATE_HOME:-$HOME/.local/state}/mule/jobs",
        jobs.to_str().unwrap(),
    );
    let out = std::process::Command::new("sh")
        .args(["-c", &script])
        .env("PATH", format!("{}:/usr/bin:/bin", dir.display()))
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let calls = std::fs::read_to_string(&invocations).unwrap();
    assert!(
        calls.lines().count() <= 10,
        "listing must use a fixed number of processes regardless of job count: {calls}"
    );
    assert_eq!(calls.lines().filter(|call| *call == "tmux").count(), 1);
    assert_eq!(calls.lines().filter(|call| *call == "date").count(), 1);
    assert_eq!(calls.lines().filter(|call| *call == "awk").count(), 1);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn old_finished_jobs_need_all_but_running_and_orphan_never_do() {
    isolate_state();
    let cfg = Config::parse("[hosts.dev]\nsocket = \"/tmp/mule.sock\"\n").unwrap();
    let week = 7 * 24 * 60 * 60;

    // A week-old job in each state.
    let reply = format!(
        "aaaaaa\t{week}\t{week}\t\t1\tZWNobyBoaQ==\n\
         bbbbbb\t{week}\t2\t0\t0\tZmFsc2U=\n\
         cccccc\t{week}\t\t\t0\tdHJ1ZQ==\n"
    );

    let fake = Fake::new();
    fake.push(Output::ok(reply.clone()));
    let (rows, _, hidden) = list(&cfg, &fake, None, false).unwrap();
    let ids: Vec<&str> = rows.iter().map(|r| r.id.as_str()).collect();
    assert_eq!(
        ids,
        ["aaaaaa", "cccccc"],
        "an old `done` job needs --all; running and orphan are never hidden"
    );
    assert_eq!(hidden, 1, "the renderer must know how many rows --all adds");

    let all = Fake::new();
    all.push(Output::ok(reply));
    let (rows, _, _) = list(&cfg, &all, None, true).unwrap();
    assert_eq!(rows.len(), 3, "--all shows the old finished job");
}

#[test]
fn listing_accepts_hidden_count_without_confusing_legacy_rows() {
    let cfg = Config::parse("[hosts.dev]\nsocket = \"/tmp/mule.sock\"\n").unwrap();
    let fake = Fake::new();
    fake.push(Output::ok("hidden\t0\t\t\t0\t\nhidden\t20\n"));

    let (rows, unreachable, hidden) = list(&cfg, &fake, None, false).unwrap();
    assert!(unreachable.is_empty(), "{unreachable:?}");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].id, "hidden");
    assert_eq!(hidden, 20);
}

#[derive(Default)]
struct HostsFake {
    scripts: Mutex<Vec<(String, String)>>,
}

impl Transport for HostsFake {
    fn run_unlocked(&self, host: &Host, script: &str) -> anyhow::Result<Output> {
        self.scripts
            .lock()
            .unwrap()
            .push((host.name.clone(), script.to_owned()));
        Ok(Output::ok(format!(
            "{}01\t1\t1\t\t1\tdHJ1ZQ==\n",
            &host.name[..3]
        )))
    }

    fn mux_op(&self, host: &Host, _op: mule::transport::MuxOp) -> anyhow::Result<Output> {
        Ok(if host.name == "down" {
            Output::fail(255, "no master")
        } else {
            Output::ok("")
        })
    }
}

#[test]
fn list_reports_unreachable_hosts_and_visits_each_live_host_once() {
    isolate_state();
    let cfg = Config::parse(
        "[hosts.alpha]\nsocket = \"/tmp/a\"\n\
         [hosts.down]\nsocket = \"/tmp/d\"\n\
         [hosts.zulu]\nsocket = \"/tmp/z\"\n",
    )
    .unwrap();
    let fake = HostsFake::default();

    let (rows, unreachable, _) = list(&cfg, &fake, None, false).unwrap();

    assert_eq!(rows.len(), 2);
    assert_eq!(unreachable.len(), 1);
    assert_eq!(unreachable[0].host, "down");
    assert_eq!(unreachable[0].why, "no control master");
    // Hosts are asked in parallel, so only the set of calls is fixed; the
    // answer is in config order whichever host replied first.
    assert_eq!([&*rows[0].host, &*rows[1].host], ["alpha", "zulu"]);
    let mut calls: Vec<_> = fake
        .scripts
        .lock()
        .unwrap()
        .iter()
        .map(|(host, _)| host.clone())
        .collect();
    calls.sort();
    assert_eq!(calls, ["alpha", "zulu"], "one round trip per live host");
}

/// Replies to a listing only once `want` listings are in flight, then lets the
/// last host in the config answer first. `h2` has no master, `h5` fails.
struct AllAtOnce {
    want: usize,
    seen: Mutex<usize>,
    arrived: std::sync::Condvar,
}

impl Transport for AllAtOnce {
    fn run_unlocked(&self, host: &Host, _script: &str) -> anyhow::Result<Output> {
        let mut seen = self.seen.lock().unwrap();
        *seen += 1;
        self.arrived.notify_all();
        let (seen, wait) = self
            .arrived
            .wait_timeout_while(seen, std::time::Duration::from_secs(20), |seen| {
                *seen < self.want
            })
            .unwrap();
        drop(seen);
        assert!(!wait.timed_out(), "{} was listed alone", host.name);
        let place: u64 = host.name[1..].parse()?;
        std::thread::sleep(std::time::Duration::from_millis((8 - place) * 15));
        Ok(if host.name == "h5" {
            Output::fail(1, "cannot list the jobs")
        } else {
            Output::ok(format!(
                "{0}0001\t1\t1\t\t1\tdHJ1ZQ==\nhidden\t1\n",
                host.name
            ))
        })
    }

    fn mux_op(&self, host: &Host, _op: mule::transport::MuxOp) -> anyhow::Result<Output> {
        Ok(if host.name == "h2" {
            Output::fail(255, "no master")
        } else {
            Output::ok("")
        })
    }
}

#[test]
fn list_asks_every_host_at_once_and_answers_in_config_order() {
    use mule::jobs::UnreachableKind::{Failed, NoMaster};
    isolate_state();
    let config: String = (0..8)
        .map(|i| format!("[hosts.h{i}]\nsocket = \"/tmp/mule-par-{i}\"\n"))
        .collect();
    let cfg = Config::parse(&config).unwrap();
    let fake = AllAtOnce {
        want: 7,
        seen: Mutex::default(),
        arrived: std::sync::Condvar::new(),
    };

    let (rows, unreachable, hidden) = list(&cfg, &fake, None, false).unwrap();

    let hosts: Vec<_> = rows.iter().map(|row| row.host.as_str()).collect();
    assert_eq!(hosts, ["h0", "h1", "h3", "h4", "h6", "h7"]);
    let down: Vec<_> = unreachable
        .iter()
        .map(|u| (u.host.as_str(), u.kind))
        .collect();
    assert_eq!(down, [("h2", NoMaster), ("h5", Failed)]);
    assert_eq!(hidden, 6, "every host's hidden count is added up");
}

/// Fails if two listings are ever in flight on one control socket.
struct OneSession(std::sync::atomic::AtomicBool);

impl Transport for OneSession {
    fn run_unlocked(&self, host: &Host, _script: &str) -> anyhow::Result<Output> {
        use std::sync::atomic::Ordering::SeqCst;
        if host.name == "other" {
            return Ok(Output::ok(""));
        }
        assert!(!self.0.swap(true, SeqCst), "two sessions on one master");
        std::thread::sleep(std::time::Duration::from_millis(50));
        self.0.store(false, SeqCst);
        Ok(Output::ok(""))
    }

    fn mux_op(&self, _host: &Host, _op: mule::transport::MuxOp) -> anyhow::Result<Output> {
        Ok(Output::ok(""))
    }
}

#[test]
fn hosts_that_share_a_master_are_not_listed_at_once() {
    isolate_state();
    // Two entries for one machine (say, two default_cwds) over one master:
    // the ticket lock is per name, so only `list` can keep them apart.
    let cfg = Config::parse(
        "[hosts.one]\nsocket = \"/tmp/shared\"\n\
         [hosts.other]\nsocket = \"/tmp/other\"\n\
         [hosts.two]\nsocket = \"/tmp/shared\"\n",
    )
    .unwrap();
    let (_, unreachable, _) = list(&cfg, &OneSession(Default::default()), None, false).unwrap();
    assert!(unreachable.is_empty(), "{unreachable:?}");
}

struct FailingHostFake {
    fail_mode: &'static str,
}

impl Transport for FailingHostFake {
    fn run_unlocked(&self, host: &Host, _script: &str) -> anyhow::Result<Output> {
        if host.name == "broken" {
            return match self.fail_mode {
                "exit" => Ok(Output::fail(1, "cannot list the jobs under ~/.mule/jobs")),
                "err" => Err(mule::errors::MuleError::SessionChannelBusy.into()),
                "bad-reply" => Ok(Output::ok("bad001\tnotanumber\t1\t\t1\tdHJ1ZQ==\n")),
                _ => unreachable!(),
            };
        }
        Ok(Output::ok("goo001\t1\t1\t\t1\tdHJ1ZQ==\n"))
    }

    fn mux_op(&self, _host: &Host, _op: mule::transport::MuxOp) -> anyhow::Result<Output> {
        Ok(Output::ok(""))
    }
}

#[test]
fn list_keeps_working_hosts_when_another_host_fails_after_master_check() {
    isolate_state();
    let cfg = Config::parse(
        "[hosts.broken]\nsocket = \"/tmp/b\"\n\
         [hosts.good]\nsocket = \"/tmp/g\"\n",
    )
    .unwrap();

    for mode in ["exit", "err", "bad-reply"] {
        let fake = FailingHostFake { fail_mode: mode };
        let (rows, unreachable, _) = list(&cfg, &fake, None, false)
            .unwrap_or_else(|e| panic!("mode {mode} should not hide working hosts: {e}"));
        assert_eq!(rows.len(), 1, "mode {mode}: good host's job must be shown");
        assert_eq!(rows[0].host, "good");
        assert_eq!(rows[0].id, "goo001");
        assert_eq!(unreachable.len(), 1, "mode {mode}: broken host reported");
        assert_eq!(unreachable[0].host, "broken");
        assert_eq!(
            unreachable[0].kind,
            mule::jobs::UnreachableKind::Failed,
            "mode {mode}: post-check failure must be typed as Failed, not NoMaster"
        );
        assert!(
            !unreachable[0].why.is_empty(),
            "mode {mode}: failure reason must be reported"
        );
        match mode {
            "err" => {
                let remedy = unreachable[0]
                    .remedy
                    .as_deref()
                    .expect("classified MuleError must keep its actionable second line");
                assert!(
                    remedy.contains("ssh -O check"),
                    "unexpected remedy: {remedy:?}"
                );
            }
            "bad-reply" => {
                assert!(
                    unreachable[0].why.contains("invalid digit"),
                    "inner ParseIntError cause must survive formatting: {:?}",
                    unreachable[0].why
                );
                assert!(unreachable[0].remedy.is_none());
            }
            _ => assert!(unreachable[0].remedy.is_none()),
        }
    }
}

#[test]
fn list_marks_single_host_failure_as_failed_for_cli_refusal() {
    isolate_state();
    let cfg = Config::parse(
        "[hosts.broken]\nsocket = \"/tmp/b\"\n\
         [hosts.good]\nsocket = \"/tmp/g\"\n",
    )
    .unwrap();

    for mode in ["exit", "err", "bad-reply"] {
        let fake = FailingHostFake { fail_mode: mode };
        let (rows, unreachable, _) = list(&cfg, &fake, Some("broken"), false).unwrap();
        assert!(rows.is_empty());
        assert_eq!(unreachable.len(), 1);
        assert_eq!(unreachable[0].host, "broken");
        assert_eq!(unreachable[0].kind, mule::jobs::UnreachableKind::Failed);
    }
}

struct DyingMasterFake {
    alive: std::sync::atomic::AtomicBool,
}

impl Transport for DyingMasterFake {
    fn run_unlocked(&self, host: &Host, _script: &str) -> anyhow::Result<Output> {
        if host.name == "dying" {
            self.alive.store(false, std::sync::atomic::Ordering::SeqCst);
            return Ok(Output::fail(255, "Control socket connect failed"));
        }
        Ok(Output::ok("goo001\t1\t1\t\t1\tdHJ1ZQ==\n"))
    }

    fn mux_op(&self, host: &Host, _op: mule::transport::MuxOp) -> anyhow::Result<Output> {
        if host.name == "dying" && !self.alive.load(std::sync::atomic::Ordering::SeqCst) {
            return Ok(Output::fail(255, "no master"));
        }
        Ok(Output::ok(""))
    }
}

#[test]
fn list_degrades_mid_call_master_death_to_no_master_with_remedy() {
    isolate_state();
    let cfg = Config::parse(
        "[hosts.dying]\nsocket = \"/tmp/dying.sock\"\n\
         [hosts.good]\nsocket = \"/tmp/good.sock\"\n",
    )
    .unwrap();

    // Multi-host: dying host degrades to NoMaster with handback remedy, good host still listed.
    let fake = DyingMasterFake {
        alive: std::sync::atomic::AtomicBool::new(true),
    };
    let (rows, unreachable, _) = list(&cfg, &fake, None, false).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].host, "good");
    assert_eq!(unreachable.len(), 1);
    assert_eq!(unreachable[0].host, "dying");
    assert_eq!(unreachable[0].kind, mule::jobs::UnreachableKind::NoMaster);
    assert_eq!(unreachable[0].why, "no control master");
    assert!(
        unreachable[0]
            .remedy
            .as_deref()
            .unwrap_or("")
            .contains("ssh -MNf")
    );

    // Single-host (`--host dying`): same degradation to NoMaster with handback remedy.
    let fake_single = DyingMasterFake {
        alive: std::sync::atomic::AtomicBool::new(true),
    };
    let (rows, unreachable, _) = list(&cfg, &fake_single, Some("dying"), false).unwrap();
    assert!(rows.is_empty());
    assert_eq!(unreachable.len(), 1);
    assert_eq!(unreachable[0].kind, mule::jobs::UnreachableKind::NoMaster);
    assert!(
        unreachable[0]
            .remedy
            .as_deref()
            .unwrap_or("")
            .contains("ssh -MNf")
    );
}

#[test]
fn kill_records_rc_before_destroying_the_session() {
    let fake = Fake::new();
    fake.push(Output::ok("137\n"));
    assert_eq!(
        kill(&fake, &host(), &"abc123".parse().unwrap()).unwrap(),
        137
    );

    let script = &fake.scripts()[0];
    let at = |text: &str| {
        script
            .find(text)
            .unwrap_or_else(|| panic!("no {text}: {script}"))
    };
    let order = [
        at("[ -f \"$d\"/rc ] ||"),
        at("echo killed >"),
        at("echo 137 > \"$d\"/rc"),
        at("kill-session"),
    ];
    assert!(
        order.is_sorted(),
        "only if absent, and with its cause first: {script}"
    );
    // A finished job, a second kill, or a watchdog that already destroyed the
    // session must still return rc. `&& cat` made kill-session's failure hide
    // a successful no-op.
    assert!(
        !script.contains("&& cat \"$d\"/rc"),
        "destroy must not gate reading rc: {script}"
    );
    assert!(
        script.contains("kill-session -t watch-abc123"),
        "a capped job's watchdog must not outlive kill: {script}"
    );
}

#[test]
fn prune_uses_two_horizons_and_never_touches_running_jobs() {
    let script = prune(&host());

    // Finished jobs: the ordinary horizon, and a done job is one whose `rc`
    // reads as a regular file.
    assert!(script.contains("mule_unkeyed_old 14"));
    assert!(script.contains("mule_regular \"$d/rc\" rc || continue"));

    // Orphans: kept four times as long, because an orphan is evidence -- but
    // bounded, since a disk-full incident leaves orphans holding the biggest
    // logs on the host and an outright exemption made that residue permanent.
    assert!(
        script.contains("mule_unkeyed_old 56"),
        "orphans need a longer horizon"
    );
    assert!(
        script.contains("mule_regular \"$d/rc\" rc && continue"),
        "the second pass must select rc-LESS directories"
    );
    assert!(
        script.contains("mule_sessions") && script.contains("mule_has \"mule-$id\""),
        "a running job has no rc, so age alone would prune it; skip live sessions"
    );
    // A keyed job is never pruned, and its key's absence must be proven.
    assert_eq!(
        script
            .matches("mule_absent \"$d/key\" key || continue")
            .count(),
        2
    );

    assert!(script.contains("rm -rf \"$d\""));
    assert!(
        !script.contains("/log"),
        "prune must not look at log contents"
    );

    // that pass must skip live sessions. Derive both horizons from the same
    // host config rather than restating them, so a change to keep_days cannot
    // silently narrow the gap.
    let doubled = prune(&Host {
        keep_days: 30,
        ..host()
    });
    assert!(doubled.contains("mule_unkeyed_old 30"), "{doubled}");
    assert!(doubled.contains("mule_unkeyed_old 120"), "{doubled}");
}

fn job_id() -> mule::wrapper::JobId {
    "abc123".parse().unwrap()
}

#[test]
fn rm_one_script_kills_both_sessions_then_verifies_before_claiming_success() {
    let script = remove_one_script(&host(), &job_id());

    // Both sessions are killed: the watchdog's sleeper would otherwise live to
    // `max_secs` and could write rc 124 into a directory about to be reused.
    assert!(script.contains("kill-session -t mule-abc123"), "{script}");
    assert!(script.contains("kill-session -t watch-abc123"), "{script}");

    // Exit 0 is a proof, so the script must ask tmux again rather than trust
    // `kill-session`'s status, and must look at the directory after `rm -rf`.
    let verify = script.find("mule_sessions;").expect("must verify sessions");
    let last_kill = script.rfind("kill-session -t").unwrap();
    assert!(verify > last_kill, "verify after killing: {script}");
    assert!(script.contains("mule_has mule-abc123"), "{script}");
    assert!(script.contains("mule_has watch-abc123"), "{script}");
    let rm = script.find("rm -rf").expect("must remove the dir");
    let check = script
        .rfind("mule_absent \"$d\"")
        .expect("must re-check the dir");
    assert!(check > rm, "check the dir after removing it: {script}");

    // The old script ended in an unconditional `exit 0` that masked both.
    assert!(!script.contains("rm -rf $d && echo"), "{script}");
    assert!(
        script.contains("mule_u_code=1"),
        "a stop is rm's exit 1: {script}"
    );
}

#[test]
fn rm_one_script_exits_one_when_tmux_cannot_be_queried() {
    let script = remove_one_script(&host(), &job_id());

    // `has-session` exits 1 for a protocol mismatch as it does for "no such
    // session", so it cannot certify a stop. A failed list or kill is absence
    // only when tmux says there is no server (or no such session); every
    // other failure stops the script, through the prelude, with exit 1.
    assert!(!script.contains("has-session"), "{script}");
    assert!(script.contains("2>&1"), "stderr is the evidence: {script}");
    assert!(script.contains("'no server running'"), "{script}");
    assert!(
        script.contains("cannot verify session state: $SESSIONS"),
        "unverifiable tmux must be reported: {script}"
    );
    assert!(
        script.contains("cannot verify session state: cannot kill"),
        "{script}"
    );
}

#[test]
fn rm_one_script_exits_one_when_the_state_dir_cannot_be_looked_up() {
    let script = remove_one_script(&host(), &job_id());

    // `[ -d ]` is false for a directory behind an unsearchable parent, so it
    // would read "cannot look" as "missing". Only a "No such file" error is
    // absence: `mule_absent`, `ls -d`.
    assert!(!script.contains("[ -d \"$d\" ]"), "{script}");
    assert!(!script.contains("[ -e \"$d\" ]"), "{script}");
    assert!(script.contains("ls -d \"$1\""), "{script}");
    assert!(
        script.contains("*'No such file or directory'*) return 0"),
        "{script}"
    );
    assert!(
        script.contains("mule_absent \"$d\" \"state dir\""),
        "{script}"
    );
    assert!(
        script.contains("cannot verify ${2:-path} $1"),
        "unverifiable path must be reported: {script}"
    );
}

#[test]
fn rm_one_is_one_round_trip() {
    let fake = Fake::new();
    fake.push(Output::ok("abc123\n"));

    let removed = remove(&fake, &host(), &Target::One(job_id())).unwrap();

    assert_eq!(removed, vec!["abc123"]);
    assert_eq!(fake.scripts().len(), 1);
}

#[test]
fn rm_one_of_a_missing_job_exits_zero_with_nothing_removed() {
    let fake = Fake::new();
    fake.push(Output::ok(""));

    let removed = remove(&fake, &host(), &Target::One(job_id())).unwrap();

    assert!(removed.is_empty());
}

#[test]
fn rm_one_failure_maps_to_exit_one_and_carries_the_remote_evidence() {
    let fake = Fake::new();
    fake.push(Output::fail(
        1,
        "session still alive after kill-session: mule-abc123 (state dir kept)\n",
    ));

    let error = remove(&fake, &host(), &Target::One(job_id())).unwrap_err();

    assert_eq!(mule::errors::exit_code(&error), 1);
    let text = format!("{error:#}");
    assert!(text.contains("mule-abc123"), "must name which: {text}");
    assert!(text.contains("kept"), "{text}");
}

#[test]
fn rm_all_script_is_unchanged_and_never_kills() {
    let fake = Fake::new();
    remove(&fake, &host(), &Target::AllDone).unwrap();

    let script = &fake.scripts()[0];
    assert!(!script.contains("kill-session"), "{script}");
    assert!(script.contains("-f \"$d/rc\""), "{script}");
}
