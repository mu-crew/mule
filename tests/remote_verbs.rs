//! Every verb's remote script, executed rather than inspected.
//!
//! The `Fake` transport returns canned output regardless of the script it was
//! handed, so it structurally cannot see a wrong script. Every bug of that
//! class so far was found by driving a real host: an unquoted `--cwd`, a
//! sentinel offset overflowing `tail -c +N`, job state colliding with lock
//! files, a job id reaching the shell as syntax, a missing `-f /dev/null`.
//!
//! These tests assert observable behaviour -- files on disk, sessions present
//! or gone, exit codes -- never substrings of a generated command.

mod common;

use std::path::PathBuf;
use std::time::{Duration, Instant};

use common::sshd::{Master, Sshd};

/// Serialises tests that act on ALL jobs against ones that create their own.
///
/// `JOBS_ROOT` is a fixed `$HOME`-relative path, so every test in this binary
/// shares one remote jobs directory. `rm --all` is global by definition, so
/// running it beside a test that has just dispatched a job deletes that job
/// mid-assertion -- three unrelated tests failed in parallel while all fourteen
/// passed serially.
///
/// A lock rather than per-test isolation because the sharing is real: sshd
/// derives HOME from the user database and ignores a client-sent override
/// (verified -- `SetEnv HOME=` has no effect even with `AcceptEnv HOME`), so
/// there is no way to give each test its own root without teaching mule a test
/// hook, which is worse than a mutex in the test file.
static GLOBAL_JOBS: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Take the exclusive lane: this test acts on every job on the host.
fn exclusive() -> std::sync::MutexGuard<'static, ()> {
    GLOBAL_JOBS.lock().unwrap_or_else(|e| e.into_inner())
}

/// Take a shared lane: this test creates jobs others must not delete.
///
/// Same mutex, so it is strictly serial rather than reader/writer. The suite is
/// 14 tests and about 30s serial, which is not worth a more precise primitive.
fn shared() -> std::sync::MutexGuard<'static, ()> {
    GLOBAL_JOBS.lock().unwrap_or_else(|e| e.into_inner())
}

/// A `touch -t` stamp N days in the past.
///
/// Computed, not hardcoded: a literal date silently drifts past whichever
/// horizon the test is probing, and then the test asserts the opposite of what
/// it means.
fn own_stamp(days_ago: u64) -> String {
    let bsd = std::process::Command::new("date")
        .args([&format!("-v-{days_ago}d"), "+%Y%m%d0000"])
        .output()
        .expect("date failed");
    let out = if bsd.status.success() {
        bsd
    } else {
        std::process::Command::new("date")
            .args(["-d", &format!("{days_ago} days ago"), "+%Y%m%d0000"])
            .output()
            .expect("date failed")
    };
    assert!(out.status.success(), "date could not compute an old stamp");
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

struct Fixture {
    // Fields drop in declaration order: close the master before its ssh shim
    // and daemon owner remove the fixture directory.
    _master: Master,
    sshd: Sshd,
    config: PathBuf,
    tmux: String,
    ids: Vec<String>,
}

impl Fixture {
    fn new(tag: &str) -> Self {
        let sshd = Sshd::start();
        let master = sshd.open_master(&sshd.socket);
        let tmux = format!("mule-rv-{}-{tag}", std::process::id());
        let config = sshd.write_config(&tmux);
        Self {
            _master: master,
            sshd,
            config,
            tmux,
            ids: Vec::new(),
        }
    }

    fn mule(&self, args: &[&str]) -> std::process::Output {
        self.sshd.mule(&self.config, args)
    }

    fn out(&self, args: &[&str]) -> String {
        let o = self.mule(args);
        String::from_utf8_lossy(&o.stdout).trim().to_string()
    }

    /// Dispatch and remember the id for cleanup.
    fn run(&mut self, cmd: &str) -> String {
        let o = self.mule(&["run", cmd]);
        assert!(
            o.status.success(),
            "dispatch failed: {}",
            String::from_utf8_lossy(&o.stderr)
        );
        let id = String::from_utf8_lossy(&o.stdout).trim().to_string();
        self.ids.push(id.clone());
        id
    }

    fn await_done(&self, id: &str) {
        let deadline = Instant::now() + Duration::from_secs(15);
        while self.out(&["poll", id]) == "running" {
            assert!(Instant::now() < deadline, "job {id} never finished");
            std::thread::sleep(Duration::from_millis(40));
        }
    }

    fn job_dir(&self, id: &str) -> String {
        format!("$XDG_STATE_HOME/mule/jobs/{id}")
    }

    fn seed_job(&self, id: &str, cmd: &str, rc: Option<&str>) -> PathBuf {
        let dir = self.sshd.state_root.join("mule/jobs").join(id);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("cmd"), cmd).unwrap();
        if let Some(rc) = rc {
            std::fs::write(dir.join("rc"), rc).unwrap();
        }
        dir
    }

    /// Read a job artifact, or empty when absent.
    fn artifact(&self, id: &str, name: &str) -> String {
        let out = self
            .sshd
            .ssh(&[&format!("cat {}/{name} 2>/dev/null", self.job_dir(id))]);
        String::from_utf8_lossy(&out.stdout).to_string()
    }

    fn dir_exists(&self, id: &str) -> bool {
        self.sshd
            .ssh(&[&format!("test -d {}", self.job_dir(id))])
            .status
            .success()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        for id in &self.ids {
            let _ = self.sshd.ssh(&[&format!("rm -rf {}", self.job_dir(id))]);
        }
        // A tmux server exits with its last job, so by cleanup time
        // `display-message` usually fails while the socket FILE remains --
        // hence the fallback to the conventional path. Quoted as one script
        // because ssh joins argv for the remote shell to re-parse, which would
        // strip the braces from `#{socket_path}`.
        let script = format!(
            "p=$(tmux -L {name} display-message -p '#{{socket_path}}' 2>/dev/null); \
             tmux -L {name} kill-server 2>/dev/null; \
             for c in \"$p\" \"${{TMUX_TMPDIR:-/tmp}}/tmux-$(id -u)/{name}\"; do \
               [ -n \"$c\" ] && [ -S \"$c\" ] && rm -f \"$c\"; \
             done; exit 0",
            name = self.tmux
        );
        let _ = self.sshd.ssh(&[&script]);
    }
}

#[test]
fn probe_reports_every_state_from_real_artifacts() {
    require_sshd!();
    let _lane = shared();
    let mut f = Fixture::new("probe");

    // Running: no rc, session alive.
    let running = f.run("sleep 30");
    std::thread::sleep(Duration::from_millis(600));
    let running_poll = f.mule(&["poll", &running]);
    assert_eq!(
        String::from_utf8_lossy(&running_poll.stdout).trim(),
        "running"
    );
    let hint = String::from_utf8_lossy(&running_poll.stderr);
    assert!(hint.contains(&format!("mule wait {running}")), "{hint}");
    assert!(hint.contains(&format!("mule tail {running} -f")), "{hint}");

    // Done: rc present, and the code is the job's.
    let done = f.run("echo hi; exit 6");
    f.await_done(&done);
    let done_poll = f.mule(&["poll", &done]);
    assert_eq!(String::from_utf8_lossy(&done_poll.stdout).trim(), "6");
    let hint = String::from_utf8_lossy(&done_poll.stderr);
    assert!(hint.contains(&format!("mule tail {done}")), "{hint}");
    assert!(hint.contains(&format!("mule rm {done}")), "{hint}");

    // Orphan: no rc, session gone. Kill the tmux session directly, bypassing
    // `mule kill` so no rc is written.
    let orphan = f.run("sleep 30");
    std::thread::sleep(Duration::from_millis(600));
    let _ = f
        .sshd
        .ssh(&[&format!("tmux -L {} kill-session -t mule-{orphan}", f.tmux)]);
    let orphan_poll = f.mule(&["poll", &orphan]);
    assert_eq!(
        String::from_utf8_lossy(&orphan_poll.stdout).trim(),
        "orphan"
    );
    let hint = String::from_utf8_lossy(&orphan_poll.stderr);
    assert!(hint.contains("no exit code will arrive"), "{hint}");
    assert!(hint.contains(&format!("mule tail {orphan}")), "{hint}");
    assert!(hint.contains(&format!("mule rm {orphan}")), "{hint}");

    // rc wins over a live session: a job that finished between the two reads is
    // Done, not Running. Write an rc under a still-alive session to force it.
    let racing = f.run("sleep 30");
    std::thread::sleep(Duration::from_millis(600));
    let _ = f
        .sshd
        .ssh(&[&format!("echo 3 > {}/rc", f.job_dir(&racing))]);
    assert_eq!(
        f.out(&["poll", &racing]),
        "3",
        "rc must take precedence over session presence"
    );
    let _ = f.mule(&["kill", &racing]);
    let _ = f.mule(&["kill", &running]);
}

#[test]
fn probe_survives_arbitrary_log_bytes() {
    require_sshd!();
    let _lane = shared();
    let mut f = Fixture::new("bytes");

    // The probe reply is a header followed by raw log bytes. Log content that
    // mimics the header, or is not valid UTF-8, must not confuse the parser or
    // be mangled -- the log is the artifact the whole design treats as truth.
    // Header-lookalike text, then genuinely non-UTF-8 bytes. `printf %b` reads
    // octal escapes from its own argument, so the bytes survive the base64
    // round trip rather than fighting through Rust, base64 and sh quoting.
    let id = f.run("printf 'rc=9\\nalive=0\\nsize=1\\nbytes:\\n'; printf %b '\\0377\\0376ok\\n'");
    f.await_done(&id);

    assert_eq!(f.out(&["poll", &id]), "0", "the real rc is 0");

    let tailed = f.mule(&["tail", &id, "--all"]);
    assert!(tailed.status.success());
    let bytes = tailed.stdout;
    assert!(
        bytes.windows(5).any(|w| w == b"rc=9\n"),
        "header-lookalike log content must survive verbatim"
    );
    assert!(
        bytes.contains(&0xff) && bytes.contains(&0xfe),
        "non-UTF-8 log bytes must survive: {bytes:?}"
    );
    assert!(
        String::from_utf8(bytes.clone()).is_err(),
        "the fixture must actually be invalid UTF-8, or a lossy path would pass"
    );
}

#[test]
fn kill_writes_rc_137_and_destroys_the_session() {
    require_sshd!();
    let _lane = shared();
    let mut f = Fixture::new("kill");

    let id = f.run("sleep 60");
    std::thread::sleep(Duration::from_millis(600));

    let out = f.mule(&["kill", &id]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out.stdout.is_empty(), "kill status belongs on stderr");
    let hint = String::from_utf8_lossy(&out.stderr);
    assert!(
        hint.contains(&format!("killed {id}; now done 137")),
        "{hint}"
    );
    assert!(hint.contains(&format!("mule rm {id}")), "{hint}");

    // 137 rather than an absent rc is what earns `orphan` its meaning: an
    // orphan means "not mule's doing".
    let deadline = Instant::now() + Duration::from_secs(5);
    while f.artifact(&id, "rc").trim() != "137" {
        assert!(
            Instant::now() < deadline,
            "expected rc 137, got {:?}",
            f.artifact(&id, "rc")
        );
        std::thread::sleep(Duration::from_millis(40));
    }
    assert_eq!(f.out(&["poll", &id]), "137");

    let session = f.sshd.ssh(&[&format!(
        "tmux -L {} has-session -t mule-{id} 2>/dev/null",
        f.tmux
    )]);
    assert!(!session.status.success(), "the session must be gone");
}

#[test]
fn kill_never_overwrites_a_real_exit_code() {
    require_sshd!();
    let _lane = shared();
    let mut f = Fixture::new("killrace");

    // The job may finish between the decision to kill and the kill itself. The
    // `[ -f rc ] ||` guard is what stops mule replacing a real exit code with
    // 137 -- losing the actual result of completed work.
    let id = f.run("echo done; exit 5");
    f.await_done(&id);
    assert_eq!(f.artifact(&id, "rc").trim(), "5");

    let out = f.mule(&["kill", &id]);
    assert!(
        out.status.success(),
        "kill of a finished job must succeed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        f.artifact(&id, "rc").trim(),
        "5",
        "kill must not overwrite a completed job's rc with 137"
    );
}

#[test]
fn ls_enumerates_real_jobs_with_their_commands() {
    require_sshd!();
    let _lane = shared();
    let mut f = Fixture::new("ls");

    let done = f.run("echo listed; exit 2");
    f.await_done(&done);
    let running = f.run("sleep 60");
    std::thread::sleep(Duration::from_millis(600));

    let listing = f.out(&["ls"]);
    assert!(listing.contains(&done), "a recent finished job must appear");
    assert!(listing.contains(&running), "a running job must appear");
    // The command is a base64 display copy on the host; `ls` must decode it, or
    // the id column is meaningless.
    assert!(
        listing.contains("echo listed; exit 2"),
        "the command must round-trip through the state dir: {listing}"
    );
    assert!(listing.contains("sleep 60"), "{listing}");
    assert!(listing.contains("done"), "{listing}");
    assert!(listing.contains("running"), "{listing}");

    // Lock files live beside the jobs directory; they must never be listed as
    // jobs. This shipped once: `dev.lock` appeared as an orphan.
    assert!(
        !listing.contains(".lock"),
        "lock files are not jobs: {listing}"
    );

    let _ = f.mule(&["kill", &running]);
}

#[test]
fn ls_and_poll_report_runtime_from_real_artifact_mtimes() {
    require_sshd!();
    let _lane = shared();
    let mut f = Fixture::new("runtime");

    let done = f.run("sleep 2");
    f.await_done(&done);
    let running = f.run("sleep 60");
    std::thread::sleep(Duration::from_secs(2));
    let orphan = f.run("sleep 60");
    std::thread::sleep(Duration::from_millis(600));
    let _ = f
        .sshd
        .ssh(&[&format!("tmux -L {} kill-session -t mule-{orphan}", f.tmux)]);

    let listing = f.out(&["ls", "--all"]);
    let header = listing.lines().next().unwrap_or_default();
    assert!(header.contains("RUNTIME"), "{header}");
    assert!(!header.contains("AGE"), "{header}");
    let done_row = listing
        .lines()
        .find(|line| line.starts_with(&done))
        .unwrap();
    let displayed_runtime = done_row
        .split_whitespace()
        .nth(4)
        .and_then(|cell| cell.strip_suffix('s'))
        .and_then(|secs| secs.parse::<u64>().ok())
        .unwrap_or_else(|| panic!("missing seconds runtime: {done_row}"));
    assert!(displayed_runtime >= 2, "{done_row}");
    let orphan_row = listing
        .lines()
        .find(|line| line.starts_with(&orphan))
        .unwrap();
    assert_eq!(
        orphan_row.split_whitespace().nth(4),
        Some("-"),
        "an orphan's runtime is unknowable: {orphan_row}"
    );

    let json: serde_json::Value = serde_json::from_str(&f.out(&["ls", "--all", "--json"])).unwrap();
    let jobs = json["items"].as_array().unwrap();
    let runtime =
        |id: &str| jobs.iter().find(|job| job["id"] == id).unwrap()["runtime_secs"].clone();
    assert!(runtime(&done).as_u64().unwrap() >= 2);
    assert!(runtime(&running).as_u64().unwrap() >= 2);
    assert!(runtime(&orphan).is_null(), "{json}");

    for (id, expected) in [(&running, Some(2)), (&done, Some(2)), (&orphan, None)] {
        let poll: serde_json::Value =
            serde_json::from_str(&f.out(&["poll", id, "--json"])).unwrap();
        match expected {
            Some(minimum) => assert!(poll["runtime_secs"].as_u64().unwrap() >= minimum),
            None => assert!(poll["runtime_secs"].is_null(), "{poll}"),
        }
    }
    let running_poll = f.mule(&["poll", &running]);
    assert_eq!(
        String::from_utf8_lossy(&running_poll.stdout).trim(),
        "running"
    );
    assert!(
        String::from_utf8_lossy(&running_poll.stderr).contains("running for"),
        "{}",
        String::from_utf8_lossy(&running_poll.stderr)
    );

    let _ = f.mule(&["kill", &running]);
}

#[test]
fn tail_reads_offsets_and_caps_against_a_real_log() {
    require_sshd!();
    let _lane = shared();
    let mut f = Fixture::new("tail");

    let id = f.run("printf 'alpha\\nbeta\\ngamma\\n'");
    f.await_done(&id);

    assert_eq!(f.out(&["tail", &id, "--all"]), "alpha\nbeta\ngamma");
    assert_eq!(f.out(&["tail", &id, "-n", "1"]), "gamma");
    // Default is the last 64KB, which for a short log is the whole thing.
    assert_eq!(f.out(&["tail", &id]), "alpha\nbeta\ngamma");

    // A log larger than the default cap must be truncated to it, because the
    // read happens while holding the single channel and the ticket lock.
    let big = f.run("i=0; while [ $i -lt 3000 ]; do echo 0123456789012345678901234567890123456789; i=$((i+1)); done");
    f.await_done(&big);
    let full = f.mule(&["tail", &big, "--all"]).stdout.len();
    let capped = f.mule(&["tail", &big]).stdout.len();
    assert!(full > 65536, "expected a log past the cap, got {full}");
    assert_eq!(capped, 65536, "default tail must cap the read");
}

#[test]
fn prune_removes_finished_jobs_and_spares_running_and_orphans() {
    require_sshd!();
    let _lane = shared();
    let mut f = Fixture::new("prune");

    // Three states, all aged well past keep_days (14) but inside the orphan
    // horizon (56).
    let done = f.run("echo old; exit 0");
    f.await_done(&done);
    let orphan = f.run("sleep 60");
    let running = f.run("sleep 60");
    std::thread::sleep(Duration::from_millis(600));
    let _ = f
        .sshd
        .ssh(&[&format!("tmux -L {} kill-session -t mule-{orphan}", f.tmux)]);

    // Older than keep_days (14) but well inside the orphan horizon (56).
    // A fixed date rots: it was ~8 months old when written, which is past 56
    // days, so the orphan was correctly pruned and the assertion below failed.
    let stamp = own_stamp(20);
    for id in [&done, &orphan] {
        let _ = f
            .sshd
            .ssh(&[&format!("touch -t {stamp} {}", f.job_dir(id))]);
    }
    // Past the orphan horizon too. Without a live-session check this is
    // indistinguishable from an ancient orphan, and prune would delete the
    // artifact under a still-running job.
    let ancient_running = own_stamp(120);
    let _ = f.sshd.ssh(&[&format!(
        "touch -t {ancient_running} {}",
        f.job_dir(&running)
    )]);

    // Prune runs inside the next dispatch's round trip.
    let trigger = f.run("true");
    f.await_done(&trigger);

    assert!(!f.dir_exists(&done), "an aged finished job must be pruned");
    assert!(
        f.dir_exists(&running),
        "a running job must never be pruned, at any age"
    );
    assert!(
        f.dir_exists(&orphan),
        "an orphan inside the long horizon must be kept: it is evidence"
    );

    // Past the long horizon, an orphan does go -- "never" would make a
    // disk-full incident's residue permanent.
    let ancient = own_stamp(120);
    let _ = f
        .sshd
        .ssh(&[&format!("touch -t {ancient} {}", f.job_dir(&orphan))]);
    let trigger2 = f.run("true");
    f.await_done(&trigger2);
    assert!(
        !f.dir_exists(&orphan),
        "an orphan past the long horizon must be pruned"
    );

    let _ = f.mule(&["kill", &running]);
}

#[test]
fn rm_drops_state_and_tolerates_a_missing_job() {
    require_sshd!();
    let _lane = shared();
    let mut f = Fixture::new("rm");

    let id = f.run("echo bye");
    f.await_done(&id);
    assert!(f.dir_exists(&id));

    let out = f.mule(&["rm", &id]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(!f.dir_exists(&id), "rm must remove the state directory");

    // Removing something already gone is not an error: `rm` is how a caller
    // cleans up, and it must be safe to repeat.
    let again = f.mule(&["rm", &id]);
    assert!(again.status.success(), "rm must be idempotent");

    // A well-formed id that was never a job behaves the same way.
    let never = f.mule(&["rm", "abc123"]);
    assert!(never.status.success(), "rm of an unknown id must not fail");
}

#[test]
fn a_hostile_job_id_never_reaches_the_remote_shell() {
    require_sshd!();
    let _lane = shared();
    let f = Fixture::new("hostile");

    // The end-to-end proof for the injection fix: this once produced
    //   d=$HOME/.local/state/mule/jobs/x$(touch /tmp/PWNED)y; ...
    // on the host. Assert both the refusal AND that nothing executed.
    let canary = "/tmp/mule-injection-canary";
    let _ = f.sshd.ssh(&[&format!("rm -f {canary}")]);

    for hostile in [
        format!("x$(touch {canary})y"),
        format!("abc123; touch {canary}"),
        format!("`touch {canary}`"),
    ] {
        for verb in ["poll", "tail", "kill", "rm"] {
            let out = f.mule(&[verb, &hostile]);
            assert!(
                !out.status.success(),
                "{verb} accepted a hostile id: {hostile}"
            );
        }
    }

    let exists = f.sshd.ssh(&[&format!("test -e {canary}")]).status.success();
    assert!(!exists, "a hostile id executed on the host");
}

#[test]
fn run_wait_prints_the_output_of_an_instant_command() {
    require_sshd!();
    let _lane = shared();
    let mut f = Fixture::new("runwait");

    // `mule run --wait ls` printed the id and nothing else. `rc` and `log` are
    // written by opposite ends of a pipeline, so `rc` can land while the log's
    // last bytes are still in flight; the wait loop returned on the first
    // `Done` and dropped them. Any command fast enough to finish inside one
    // probe interval lost its output -- which is most commands.
    //
    // A Fake-level test could not catch this: the Fake replies in whatever
    // order the test queues, so the race does not exist there. This is the
    // plainest possible use of the tool and it needs a real host to verify.
    for _ in 0..3 {
        let out = f.mule(&["run", "--wait", "echo instant-output"]);
        assert!(
            out.status.success(),
            "run --wait failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let text = String::from_utf8_lossy(&out.stdout);
        let mut lines = text.lines();
        let id = lines.next().unwrap_or_default();
        assert_eq!(
            id.len(),
            6,
            "the id must print first, so it survives a later failure"
        );
        f.ids.push(id.to_string());
        assert_eq!(
            lines.next(),
            Some("instant-output"),
            "the job's output must follow the id, got: {text:?}"
        );
    }

    // The exit code is the job's own, not the tail's.
    let failed = f.mule(&["run", "--wait", "echo before-failing; exit 7"]);
    let text = String::from_utf8_lossy(&failed.stdout);
    let mut lines = text.lines();
    f.ids.push(lines.next().unwrap_or_default().to_string());
    assert_eq!(lines.next(), Some("before-failing"), "{text:?}");
    assert_eq!(failed.status.code(), Some(7), "wait returns the job's code");

    // And `ls` is readable: a header, so nobody has to count columns to work
    // out which number is the exit code and which the age.
    let listing = f.out(&["ls"]);
    let header = listing.lines().next().unwrap_or_default();
    for column in ["ID", "HOST", "STATE", "RC", "RUNTIME", "COMMAND"] {
        assert!(
            header.contains(column),
            "missing {column} in header: {header:?}"
        );
    }
    assert!(
        listing.contains("instant-output") || listing.contains("echo instant-output"),
        "the dispatched commands must be listed: {listing}"
    );
}

#[test]
fn a_trivially_successful_job_reports_rc_zero() {
    require_sshd!();
    let _lane = shared();
    let mut f = Fixture::new("rczero");

    // `mule run true` reported rc 1. The wrapper ended with
    // `[ -s .overflow ] && echo 1 > truncated`, and that test is the last
    // command in the pipeline, so an empty overflow file made it exit 1 -- which
    // became the job's status. Every successful job was affected.
    for cmd in ["true", "ls", "echo hi", "printf ''"] {
        let id = f.run(cmd);
        f.await_done(&id);
        assert_eq!(
            f.out(&["poll", &id]),
            "0",
            "`{cmd}` must report success, not the truncation check's status"
        );
    }
}

#[test]
fn a_mule_flag_after_the_command_warns_but_still_runs() {
    require_sshd!();
    let _lane = shared();
    let mut f = Fixture::new("flagpos");

    // `mule run ls --wait` sends `--wait` to `ls`, which must stay true --
    // otherwise no command could take a flag mule also has. But it failed
    // silently: the job dispatched, no output appeared because `--wait` never
    // reached mule, and `ls` exited 1 on the unknown flag, which reads as a
    // mule bug rather than a usage mistake.
    let out = f.mule(&["run", "echo", "hi", "--wait"]);
    assert!(out.status.success());
    let id = String::from_utf8_lossy(&out.stdout).trim().to_string();
    f.ids.push(id.clone());

    let warning = String::from_utf8_lossy(&out.stderr);
    assert!(
        warning.contains("--wait went to the command"),
        "must warn about the swallowed flag: {warning}"
    );
    assert!(
        warning.contains("mule run --wait echo"),
        "must show the corrected form: {warning}"
    );

    // The command really did receive it, so the warning is accurate.
    f.await_done(&id);
    assert_eq!(f.artifact(&id, "cmd").trim(), "'echo' 'hi' '--wait'");

    // `--` is the caller asserting the flags are the command's, so it silences
    // the warning. Without this the escape hatch would nag on every use.
    let explicit = f.mule(&["run", "--", "echo", "hi", "--wait"]);
    let id2 = String::from_utf8_lossy(&explicit.stdout).trim().to_string();
    f.ids.push(id2);
    assert!(
        !String::from_utf8_lossy(&explicit.stderr).contains("went to the command"),
        "an explicit -- must silence the warning"
    );

    // Correct usage stays silent, and a flag mule does not own is not its
    // business.
    for args in [
        vec!["run", "--wait", "echo", "quiet"],
        vec!["run", "ls", "-la"],
    ] {
        let quiet = f.mule(&args);
        let text = String::from_utf8_lossy(&quiet.stdout);
        if let Some(line) = text.lines().next()
            && line.len() == 6
        {
            f.ids.push(line.to_string());
        }
        assert!(
            !String::from_utf8_lossy(&quiet.stderr).contains("went to the command"),
            "{args:?} must not warn"
        );
    }
}

#[test]
fn rm_all_clears_finished_jobs_and_never_stops_work() {
    require_sshd!();
    let _lane = exclusive();
    let mut f = Fixture::new("rmall");

    let done_a = f.run("echo a");
    let done_b = f.run("echo b");
    f.await_done(&done_a);
    f.await_done(&done_b);
    let running = f.run("sleep 300");
    let orphan = f.run("sleep 300");
    std::thread::sleep(Duration::from_millis(600));
    // An orphan: session gone, no rc. Killed directly so mule writes no 137.
    let _ = f
        .sshd
        .ssh(&[&format!("tmux -L {} kill-session -t mule-{orphan}", f.tmux)]);

    let out = f.mule(&["rm", "--all"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let removed = String::from_utf8_lossy(&out.stdout);
    assert!(
        removed.contains(&done_a) && removed.contains(&done_b),
        "{removed}"
    );
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("removed 2 finished jobs"),
        "must report the count, or a bulk delete looks like a no-op"
    );

    assert!(!f.dir_exists(&done_a));
    assert!(!f.dir_exists(&done_b));
    // The two invariants that make --all safe without a confirmation prompt.
    assert!(
        f.dir_exists(&running),
        "rm must never stop work -- that is `kill`'s job"
    );
    assert!(
        f.dir_exists(&orphan),
        "an orphan is evidence, not mud: it has no rc and cannot be reconstructed"
    );

    // Idempotent, and says so rather than being silently empty.
    let again = f.mule(&["rm", "--all"]);
    assert!(again.status.success());
    assert!(
        String::from_utf8_lossy(&again.stderr).contains("nothing to remove"),
        "a no-op must be legible"
    );

    // `kill` first, then the job is finished and `--all` reaches it.
    let _ = f.mule(&["kill", &running]);
    std::thread::sleep(Duration::from_millis(400));
    let after_kill = f.mule(&["rm", "--all"]);
    assert!(
        String::from_utf8_lossy(&after_kill.stdout).contains(&running),
        "a killed job is finished (rc 137) and so is removable"
    );

    let _ = f.sshd.ssh(&[&format!("rm -rf {}", f.job_dir(&orphan))]);
}

#[test]
fn rm_with_no_target_says_what_to_do() {
    require_sshd!();
    let _lane = shared();
    let f = Fixture::new("rmnoarg");

    // clap cannot express "one of a positional or a flag is required", so
    // without this the user gets a bare usage dump for a reasonable command.
    let out = f.mule(&["rm"]);
    assert!(!out.status.success());
    let text = String::from_utf8_lossy(&out.stderr);
    assert!(text.contains("mule rm <id>"), "{text}");
    assert!(text.contains("mule rm --all"), "{text}");
}

#[test]
fn ls_explains_empty_and_hidden_results() {
    require_sshd!();
    let _lane = exclusive();
    let mut f = Fixture::new("lshints");
    assert!(
        f.sshd
            .ssh(&["rm -rf $XDG_STATE_HOME/mule/jobs"])
            .status
            .success()
    );

    let empty = f.mule(&["ls"]);
    assert!(empty.stdout.is_empty());
    let hint = String::from_utf8_lossy(&empty.stderr);
    assert!(hint.contains("no jobs"), "{hint}");
    assert!(hint.contains("mule run <cmd>"), "{hint}");

    let old = f.run("true");
    f.await_done(&old);
    let stamp = own_stamp(7);
    assert!(
        f.sshd
            .ssh(&[&format!("touch -t {stamp} {}", f.job_dir(&old))])
            .status
            .success()
    );

    let hidden = f.mule(&["ls"]);
    assert!(hidden.stdout.is_empty());
    let hint = String::from_utf8_lossy(&hidden.stderr);
    assert!(hint.contains("1 older finished jobs hidden"), "{hint}");
    assert!(hint.contains("mule ls --all"), "{hint}");
}

#[test]
fn ls_survives_a_command_containing_tabs_and_newlines() {
    require_sshd!();
    let _lane = shared();
    let mut f = Fixture::new("lsweird");

    // The row format is tab-separated, so an un-encoded command containing a
    // tab or newline would silently shift or split a row.
    let id = f.run("printf 'a\tb\nc'");
    f.await_done(&id);

    let listing = f.out(&["ls", "--all"]);
    let row = listing
        .lines()
        .find(|l| l.starts_with(&id))
        .unwrap_or_else(|| panic!("job {id} missing from listing:\n{listing}"));
    assert!(
        row.contains("printf"),
        "the command must appear on one row: {row:?}"
    );
    // The table collapses whitespace so one job stays one scannable row. The
    // tab and newline survive only on the machine surface -- a listing that
    // dropped encoding would look identical in the table and lose them in JSON.
    let json = f.out(&["ls", "--all", "--json"]);
    assert!(
        json.contains("\\t") && json.contains("\\n"),
        "ls --json must keep the tab and newline: {json}"
    );
    // One row per job, whatever the command contained.
    assert_eq!(
        listing.lines().filter(|l| l.starts_with(&id)).count(),
        1,
        "a tab or newline in a command must not split the row"
    );
}

#[test]
fn ls_round_trips_large_commands_and_only_hides_old_definite_completions() {
    require_sshd!();
    let _lane = shared();
    let f = Fixture::new("lslarge");
    // Exercise byte boundaries, multiline records, and all padding lengths.
    let mut commands = std::collections::BTreeMap::new();
    for i in 0..20 {
        let id = format!("{i:06x}");
        let cmd = format!(
            "printf 'résumé\t{}\n{}'",
            "x".repeat(41 * 1024),
            "z".repeat(i % 3)
        );
        f.seed_job(&id, &cmd, Some("0002147483647\n"));
        commands.insert(id, cmd);
    }
    let orphan = "ff0001";
    f.seed_job(orphan, "true", None);
    let overflow = "ff0002";
    f.seed_job(overflow, "true", Some("2147483648\n"));
    let bad_key = "ff0003";
    std::fs::write(f.seed_job(bad_key, "true", Some("0\n")).join("key"), "").unwrap();
    let live = "ff0004";
    f.seed_job(live, "true", None);
    let recent = "ff0005";
    f.seed_job(recent, "true", Some("0\n"));
    let stamp = own_stamp(3);
    let aged = f.sshd.ssh(&[&format!(
        "set -e; tmux -L {} -f /dev/null new-session -d -s mule-{live} 'sleep 60'; \
         touch -t {stamp} $XDG_STATE_HOME/mule/jobs/0000* {} {} {} {}",
        f.tmux,
        f.job_dir(orphan),
        f.job_dir(overflow),
        f.job_dir(bad_key),
        f.job_dir(live)
    )]);
    assert!(
        aged.status.success(),
        "{}",
        String::from_utf8_lossy(&aged.stderr)
    );

    let list = |args: &[&str]| {
        let out = f.mule(args);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let json: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        json["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| (row["id"].as_str().unwrap().to_owned(), row.clone()))
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let mut all = list(&["ls", "--json", "--all"]);
    assert_eq!(all.len(), 25);
    for (id, cmd) in commands {
        let row = all.remove(&id).unwrap();
        assert_eq!(row["rc"], i32::MAX);
        assert_eq!(row["cmd"], cmd);
    }
    let default = list(&["ls", "--json"]);
    assert_eq!(
        default.keys().collect::<Vec<_>>(),
        all.keys().collect::<Vec<_>>()
    );
    for (id, state) in [
        (orphan, "orphan"),
        (overflow, "unknown"),
        (bad_key, "unknown"),
        (live, "running"),
        (recent, "done"),
    ] {
        assert_eq!(default[id]["state"], state);
        assert_eq!(default[id]["state"], all[id]["state"]);
        assert_eq!(default[id]["cmd"], all[id]["cmd"]);
    }
    let visible = f.mule(&["ls"]);
    assert!(visible.status.success());
    assert!(String::from_utf8_lossy(&visible.stderr).contains("20 older finished jobs hidden"));
}

#[test]
fn prune_retains_many_old_keys_and_removes_eligible_unkeyed_jobs() {
    require_sshd!();
    let _lane = shared();
    let f = Fixture::new("keyscale");
    for i in 0..500 {
        let id = format!("a{i:05x}");
        let dir = f.seed_job(&id, "true", Some("0\n"));
        std::fs::write(dir.join("key"), format!("scale.{id}\n")).unwrap();
    }
    let dangling = f.seed_job("b00001", "true", Some("0\n"));
    std::os::unix::fs::symlink("missing", dangling.join("key")).unwrap();
    let done = f.seed_job("b00002", "true", Some("0\n"));
    let orphan = f.seed_job("b00003", "true", None);
    let stamp = own_stamp(80);
    let aged = f
        .sshd
        .ssh(&[&format!("touch -t {stamp} $XDG_STATE_HOME/mule/jobs/*")]);
    assert!(
        aged.status.success(),
        "{}",
        String::from_utf8_lossy(&aged.stderr)
    );

    let out = f.mule(&["run", "true"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let id = String::from_utf8_lossy(&out.stdout);
    f.await_done(id.trim());
    assert!(f.dir_exists(id.trim()));
    assert!(!done.exists());
    assert!(!orphan.exists());
    assert!(dangling.join("key").is_symlink());
    for i in 0..500 {
        let id = format!("a{i:05x}");
        let key = f.sshd.state_root.join("mule/jobs").join(&id).join("key");
        assert_eq!(
            std::fs::read_to_string(key).unwrap(),
            format!("scale.{id}\n")
        );
    }
}

#[test]
fn rm_done_removes_a_large_batch_in_request_order() {
    require_sshd!();
    let _lane = shared();
    let f = Fixture::new("rmscale");
    let jobs: Vec<_> = (0..200)
        .rev()
        .map(|i| {
            let id = format!("{i:06x}");
            let dir = f.seed_job(&id, "true", Some("0\n\n"));
            (id, dir)
        })
        .collect();
    let pending = f.seed_job("ff0001", "true", Some("0\n"));
    std::os::unix::fs::symlink("missing", pending.join("pending")).unwrap();
    let corrupt = f.seed_job("ff0002", "true", Some("0\n1\n"));
    let live = f.seed_job("ff0003", "true", Some("0\n"));
    let started = f.sshd.ssh(&[&format!(
        "tmux -L {} -f /dev/null new-session -d -s watch-ff0003 'sleep 60'",
        f.tmux
    )]);
    assert!(
        started.status.success(),
        "{}",
        String::from_utf8_lossy(&started.stderr)
    );

    let expected: Vec<_> = jobs.iter().map(|(id, _)| id.as_str()).collect();
    let mut args = vec!["rm", "--done", "ff0001", "ff0002"];
    args.extend(&expected[..100]);
    args.extend(["ff0003", "ff0004", expected[0]]);
    args.extend(&expected[100..]);
    let out = f.mule(&args);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&out.stdout)
            .lines()
            .collect::<Vec<_>>(),
        expected
    );
    assert!(jobs.iter().all(|(_, dir)| !dir.exists()));
    assert!(pending.exists() && corrupt.exists() && live.exists());
}
