//! Systematic fault injection: the acceptance test for SPEC § Remote
//! snippets fail closed.
//!
//! For each verb that answers from remote state -- `poll` (the probe behind
//! `wait`, `tail` and the lease), `ls` with and without `--key-prefix` and
//! `--running`, prune (inside a dispatch), `rm`, `run --key` and the keyed
//! lease's claim -- a scenario is set up, the verb is run once to enumerate
//! every external command its remote snippets run, and then it is run again
//! once per command per failure mode, with that one command failing:
//!
//! - `exit2`: exit 2, no output;
//! - `exit1`: exit 1, no output (where 1 means "no" or "false");
//! - `partial`: `1` on stdout, then exit 2 (a value that parses);
//! - `eperm`: `Permission denied` on stderr, exit 1.
//!
//! Every injection must leave: no answer that is an absence or a definite
//! state (`missing`, `orphan`, `done`, `running`, "not found", an empty
//! listing), no state deleted that the verb may not delete, and never a
//! second job for a key. Hostile file states (a key that is a symlink to an
//! unreadable file, an unreadable key under `--running`) run under the same
//! assertions.
//!
//! How: a directory of shims, one per external tool, sits first on `PATH`
//! for the verb only. Each shim counts itself and fails when its count is
//! the injected one, else runs the real tool. The `ssh` shim numbers each
//! remote call, so a lease's injections stay in its first calls (the claim
//! and the adoption probe); the tmux shim strips the fault variables, so
//! the tmux server and the jobs it runs are never counted. Layer 2: no sshd.

mod common;

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime};

use common::local::{
    ShimHost, live_in_groups, pane_groups, scratch, stdout, tmux_available, wait_until, write_exec,
};

/// Every external command a remote snippet may run. Builtins (`[`, `printf`,
/// `read`, `case`) cannot fail this way; `test` is here for `find -exec test`.
const TOOLS: &[&str] = &[
    "awk", "base64", "cat", "date", "find", "grep", "head", "ls", "mkdir", "mv", "rm", "sed",
    "stat", "tail", "test", "tmux", "tr", "uname", "wc",
];

const MODES: &[&str] = &["exit2", "exit1", "partial", "eperm"];

/// The tool's executable on `PATH` (not a shell builtin: `test` must be
/// `/bin/test`, the one `find -exec` runs).
fn real(tool: &str) -> String {
    std::env::var("PATH")
        .unwrap_or_default()
        .split(':')
        .map(|dir| Path::new(dir).join(tool))
        .find(|path| {
            std::fs::metadata(path)
                .is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
        })
        .unwrap_or_else(|| panic!("no {tool} on PATH"))
        .display()
        .to_string()
}

/// The shim directory, made once per test binary.
fn shims() -> &'static Path {
    use std::sync::OnceLock;
    static DIR: OnceLock<PathBuf> = OnceLock::new();
    DIR.get_or_init(|| {
        let dir = scratch("fault-shims");
        for tool in TOOLS {
            let real = real(tool);
            // tmux runs with the fault variables stripped: a server it starts,
            // and every job in it, must never be counted.
            let exec = if *tool == "tmux" {
                format!("exec /usr/bin/env -u MULE_FAULT_DIR -u MULE_FAULT_CALL '{real}' \"$@\"")
            } else {
                format!("exec '{real}' \"$@\"")
            };
            let wait_lock = lock_wait(&format!("{{ {exec}; }}"));
            let body = format!(
                "#!/bin/sh\n\
                 [ -n \"$MULE_FAULT_DIR\" ] && [ -n \"$MULE_FAULT_CALL\" ] || {exec}\n\
                 F=$MULE_FAULT_DIR\n\
                 {wait_lock}\
                 n=0; if [ -f \"$F/count\" ]; then read n < \"$F/count\"; fi\n\
                 n=$((n + 1)); echo $n > \"$F/count\"\n\
                 echo \"$n $MULE_FAULT_CALL {tool}\" >> \"$F/log\"\n\
                 /bin/rmdir \"$F/lock\"\n\
                 want=; mode=; if [ -f \"$F/inject\" ]; then read want mode < \"$F/inject\"; fi\n\
                 if [ \"$n\" = \"$want\" ]; then\n\
                   echo \"$n {tool} $mode\" >> \"$F/hit\"\n\
                   case $mode in\n\
                     exit2) exit 2;;\n\
                     exit1) exit 1;;\n\
                     partial) printf '1\\n'; exit 2;;\n\
                     eperm) echo '{tool}: Permission denied' >&2; exit 1;;\n\
                   esac\n\
                 fi\n\
                 {exec}\n"
            );
            let path = dir.join(tool);
            write_exec(&path, body).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        dir
    })
}

/// A host whose `ssh` numbers its remote calls when faults are on.
fn fault_host(tag: &str) -> ShimHost {
    use std::sync::OnceLock;
    static SSH: OnceLock<PathBuf> = OnceLock::new();
    let ssh = SSH.get_or_init(|| {
        let ssh = scratch("fault-ssh").join("ssh");
        // `$0` (the path it was run by: the link under the host's dir) goes on
        // the remote `sh`'s command line, so [`reap`] can find a script still
        // running.
        let gone = "{ unset MULE_FAULT_DIR MULE_FAULT_CALL; exec sh -c \"$last\" \"$0\"; }";
        write_exec(
            &ssh,
            format!(
            "#!/bin/sh\n\
             for arg; do if [ \"$arg\" = -O ]; then echo 'Master running (pid=1)' >&2; exit 0; fi; done\n\
             for last; do :; done\n\
             if [ -n \"$MULE_FAULT_DIR\" ]; then\n\
               F=$MULE_FAULT_DIR\n\
               {wait_lock}\
               c=0; if [ -f \"$F/calls\" ]; then read c < \"$F/calls\"; fi\n\
               c=$((c + 1)); echo $c > \"$F/calls\"\n\
               /bin/rmdir \"$F/lock\"\n\
               max=999999; if [ -f \"$F/maxcall\" ]; then read max < \"$F/maxcall\"; fi\n\
               if [ $c -le $max ]; then export MULE_FAULT_CALL=$c; else unset MULE_FAULT_CALL; fi\n\
             fi\n\
             exec sh -c \"$last\" \"$0\"\n",
                wait_lock = lock_wait(gone),
            ),
        )
        .unwrap();
        std::fs::set_permissions(&ssh, std::fs::Permissions::from_mode(0o755)).unwrap();
        // The scan at its first run must not count against a master check.
        let _ = Command::new(&ssh).arg("-O").output();
        ssh
    });
    ShimHost::with_ssh(tag, ssh)
}

/// The shims' wait for the fault dir's lock. Bounded, and it stops waiting
/// once the dir is gone: a detached `mule rm` a failed lease left behind
/// outlives its run, whose `Fault` then removed the dir, and an unguarded
/// `while ! mkdir` spun on ENOENT forever (review of P7a, round 4: 1,910
/// such loops, the load behind `exec_tmux`'s 1s flake). Without the dir the
/// run is over and the call goes through uncounted (`gone`). A lock held
/// past the bound (its holder killed mid-count) is recorded in `stale`,
/// which fails the case, and the call goes through uncounted too.
fn lock_wait(gone: &str) -> String {
    format!(
        "mule_i=0; while ! /bin/mkdir \"$F/lock\" 2>/dev/null; do \
           [ -d \"$F\" ] || {gone}; \
           mule_i=$((mule_i + 1)); \
           if [ $mule_i -gt 5000 ]; then echo $$ >> \"$F/stale\" 2>/dev/null; {gone}; fi; \
         done\n"
    )
}

/// One fault-run's control directory, for runs against `host`.
struct Fault {
    dir: PathBuf,
    /// The host's dir: on the command line of every process a run leaves
    /// behind (a detached `mule rm`'s `--config`, the ssh shim, the remote
    /// `sh` it starts), so [`reap`] can find them.
    host_dir: PathBuf,
    /// The host's tmux server, whose panes hold its jobs: not the run's to end.
    socket: String,
    /// [`Fault::finish`] ran: `Drop` has nothing left to wait for.
    finished: Cell<bool>,
}

impl Fault {
    fn new(host: &ShimHost, inject: Option<(usize, &str)>, max_call: Option<usize>) -> Self {
        let dir = scratch("fault");
        if let Some((n, mode)) = inject {
            std::fs::write(dir.join("inject"), format!("{n} {mode}\n")).unwrap();
        }
        if let Some(max) = max_call {
            std::fs::write(dir.join("maxcall"), format!("{max}\n")).unwrap();
        }
        Self {
            dir,
            host_dir: host.dir.clone(),
            socket: host.tmux.socket.clone(),
            finished: Cell::new(false),
        }
    }

    /// End the run: wait for every process it left, which a failed keyed
    /// lease does (a detached, owner-fenced `mule rm` of its claim). Only then
    /// are the ledger (`hit`, `stale`) and the host's state final, so this
    /// comes before either is read. `Err` if the processes could not be seen
    /// or one had to be killed: the state is then nobody's answer.
    ///
    /// Reading earlier was the flake in `keyed_lease_of_an_abandoned_claim`:
    /// the stop's `rm -rf` had taken the claim's `key` and not yet its dir.
    fn finish(&self) -> Result<(), String> {
        self.finished.set(true);
        let killed = reap(&self.host_dir, &self.socket)?;
        if killed.is_empty() {
            return Ok(());
        }
        Err(format!(
            "{} processes of the run never ended and were killed: {}",
            killed.len(),
            killed.join("; ")
        ))
    }

    /// The tools run, in order.
    fn log(&self) -> Vec<String> {
        std::fs::read_to_string(self.dir.join("log"))
            .unwrap_or_default()
            .lines()
            .map(|line| line.rsplit(' ').next().unwrap_or("").to_string())
            .collect()
    }

    fn hit(&self) -> String {
        std::fs::read_to_string(self.dir.join("hit")).unwrap_or_default()
    }
}

impl Drop for Fault {
    // Hundreds of runs each make one: leave none behind, and no process
    // either. For a run that ended by [`Fault::finish`] that is done. For any
    // other the reap comes first, while the dir still exists, so a detached
    // `mule rm` the run caused finishes its cleanup counted as it began,
    // rather than after the dir it reports to is gone.
    fn drop(&mut self) {
        let result = if self.finished.get() {
            Ok(Vec::new())
        } else {
            reap(&self.host_dir, &self.socket)
        };
        let _ = std::fs::remove_dir_all(&self.dir);
        if let Err(err) = result {
            if std::thread::panicking() {
                eprintln!("could not reap fault shims: {err}");
            } else {
                panic!("could not reap fault shims: {err}");
            }
        }
    }
}

/// Processes whose command line contains `marker` (`pid`, command line),
/// the `ps` itself and tmux excepted, or why they could not be listed. A tmux
/// server keeps the command line of the client that started it, and a TUI
/// dispatch's `new-session -c` names the job's dir under the host's: that
/// server is the host's, and [`common::local::LocalTmux`] kills it with the
/// host.
fn processes_with(marker: &str) -> Result<Vec<(u32, String)>, String> {
    let out = Command::new("ps")
        .args(["-axww", "-o", "pid=,command="])
        .output()
        .map_err(|e| format!("cannot run ps: {e}"))?;
    if !out.status.success() || out.stdout.is_empty() {
        return Err(format!(
            "ps returned {}: {}",
            out.status,
            String::from_utf8_lossy(&out.stderr)
        ));
    }
    Ok(String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter(|line| line.contains(marker) && !line.contains("pid=,command="))
        .filter_map(|line| {
            let line = line.trim_start();
            let (pid, command) = line.split_once(' ')?;
            Some((pid.parse().ok()?, command.to_string()))
        })
        .filter(|(pid, command)| {
            let argv0 = command.split_whitespace().next().unwrap_or("");
            *pid != std::process::id() && !argv0.ends_with("tmux")
        })
        .collect())
}

/// How long [`reap`] waits. A detached stop whose first master check misses
/// mule's 2s bound on a loaded machine looks again every 5s: 10s killed one
/// that was still going to do its work.
const REAP_FOR: Duration = Duration::from_secs(30);

/// Wait up to [`REAP_FOR`] for every process naming `dir` to end -- a
/// detached `mule rm` a failed lease spawned, a killed lease's ssh still
/// running -- then SIGKILL the rest. Returns what had to be killed.
///
/// A job in a pane of `socket` is not one of them, though a TUI job's `sh
/// <dir>/cmd` names the host's dir too: it is the host's state, and ends with
/// its server. Waiting for the `sleep 60` that `attach-running` attaches to
/// cost every one of its injections the whole limit, and killed the job.
fn reap(dir: &Path, socket: &str) -> Result<Vec<String>, String> {
    let marker = dir.display().to_string();
    let deadline = Instant::now() + REAP_FOR;
    loop {
        let mut left = processes_with(&marker)?;
        if !left.is_empty() {
            let jobs = live_in_groups(&pane_groups(socket))?;
            left.retain(|(pid, _)| jobs.iter().all(|(job, _)| job != pid));
        }
        if left.is_empty() {
            return Ok(Vec::new());
        }
        if Instant::now() >= deadline {
            for (pid, _) in &left {
                let _ = Command::new("kill").args(["-9", &pid.to_string()]).status();
            }
            return Ok(left
                .into_iter()
                .map(|(pid, c)| format!("{pid} {}", c.chars().take(200).collect::<String>()))
                .collect());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Every process of this binary's fault runs that is still alive: a shim
/// (its path is under the shim dir) or anything naming a fault host's dir
/// (`mule-fi-*` of this pid). Waits out a short grace first, since a shim
/// that just ran may still be exiting; kills what survives it.
fn strays() -> Result<Vec<String>, String> {
    let pid = std::process::id();
    let shims = shims().display().to_string();
    let find = || -> Result<Vec<(u32, String)>, String> {
        let mut found = processes_with(&shims)?;
        found.extend(
            processes_with("/mule-fi-")?
                .into_iter()
                .filter(|(_, c)| c.contains(&format!("-{pid}-"))),
        );
        Ok(found)
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    while find().map_or(true, |left| !left.is_empty()) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(100));
    }
    let left = find()?;
    for (pid, _) in &left {
        let _ = Command::new("kill").args(["-9", &pid.to_string()]).status();
    }
    Ok(left
        .into_iter()
        .map(|(pid, c)| format!("{pid} {}", c.chars().take(200).collect::<String>()))
        .collect())
}

/// No fault-run process survives: called at the end of every test here,
/// under [`serial`], so nothing of this binary's may legitimately run.
fn assert_no_strays() {
    let left = strays().expect("scan for fault processes");
    assert!(
        left.is_empty(),
        "{} fault-run processes outlived their test:\n{}",
        left.len(),
        left.join("\n")
    );
}

/// Is this run's failure the fixture's, not mule's? The fake master's
/// `-O check` is a shell script, and mule bounds the check at 2s: on a
/// machine loaded enough, the script starts too late and mule reports no
/// master before any remote snippet runs (so no injection can be the cause).
fn fixture_timeout(out: &Output) -> bool {
    String::from_utf8_lossy(&out.stderr).contains("no control master")
}

/// Run `command` (rebuilt by `make`) until it is not a fixture timeout.
/// `fresh` says whether a retry may run: only while nothing remote has run
/// yet, or the retry would act on the first attempt's effects (a lease
/// whose claim landed before its dispatch's master check timed out would
/// hold that unstarted claim).
fn retried(mut make: impl FnMut() -> Command, fresh: impl Fn() -> bool) -> Output {
    let mut out = make().output().unwrap();
    for _ in 0..5 {
        if !fixture_timeout(&out) || !fresh() {
            break;
        }
        std::thread::sleep(Duration::from_millis(200));
        out = make().output().unwrap();
    }
    out
}

/// [`mule_with`], killed after `limit` if it is still running, or as soon
/// as a remote call past the fault window has started (the window's calls
/// are then done, and a held lease would only go on holding).
fn mule_for(host: &ShimHost, fault: &Fault, args: &[&str], limit: Duration) -> Output {
    let mut child = host
        .command(args)
        .env("PATH", host.path_env(Some(shims())))
        .env("MULE_FAULT_DIR", &fault.dir)
        .stdin(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + limit;
    let window = std::fs::read_to_string(fault.dir.join("maxcall"))
        .ok()
        .and_then(|max| max.trim().parse::<usize>().ok());
    while Instant::now() < deadline {
        if child.try_wait().unwrap().is_some() {
            break;
        }
        let calls = std::fs::read_to_string(fault.dir.join("calls"))
            .ok()
            .and_then(|calls| calls.trim().parse::<usize>().ok())
            .unwrap_or(0);
        if window.is_some_and(|max| calls > max) {
            // Let the call that crossed the window get going, then stop.
            std::thread::sleep(Duration::from_millis(200));
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    // SIGKILL: no signal-path stop, so the check sees what the run left.
    let _ = child.kill();
    child.wait_with_output().unwrap()
}

/// Run mule with the shims first on PATH and `fault` on.
fn mule_with(host: &ShimHost, fault: &Fault, args: &[&str]) -> Output {
    mule_on(&host.path_env(Some(shims())), host, fault, args)
}

/// [`mule_with`], on another `PATH`.
fn mule_on(path: &str, host: &ShimHost, fault: &Fault, args: &[&str]) -> Output {
    retried(
        || {
            let mut command = host.command(args);
            command
                .env("PATH", path)
                .env("MULE_FAULT_DIR", &fault.dir)
                .stdin(Stdio::null());
            command
        },
        || !fault.dir.join("calls").exists(),
    )
}

fn jobs(host: &ShimHost) -> BTreeSet<String> {
    common::local::job_ids(&host.jobs())
}

fn key_of(host: &ShimHost, id: &str) -> Option<String> {
    std::fs::read_to_string(host.jobs().join(id).join("key"))
        .ok()
        .map(|k| k.trim().to_string())
}

/// Every job dir and the key it holds, read once.
fn keys(host: &ShimHost) -> BTreeMap<String, Option<String>> {
    jobs(host)
        .into_iter()
        .map(|id| {
            let key = key_of(host, &id);
            (id, key)
        })
        .collect()
}

fn run_ok(host: &ShimHost, args: &[&str]) -> String {
    // Setup commands are one dispatch each, whose master check comes before
    // its only snippet: a timeout there ran nothing.
    let out = retried(|| host.command(args), || true);
    assert!(
        out.status.success(),
        "setup {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    stdout(&out)
}

fn running(host: &ShimHost, args: &[&str]) -> String {
    let id = run_ok(host, args);
    wait_until("the session", 10, || {
        host.tmux.has_session(&format!("mule-{id}"))
    });
    id
}

fn finished(host: &ShimHost, args: &[&str]) -> String {
    let id = run_ok(host, args);
    wait_until("rc", 10, || host.jobs().join(&id).join("rc").exists());
    wait_until("the session to end", 10, || {
        !host.tmux.has_session(&format!("mule-{id}"))
    });
    id
}

fn age(host: &ShimHost, id: &str) {
    let ok = Command::new("touch")
        .args(["-t", "202001010000"])
        .arg(host.jobs().join(id))
        .status()
        .unwrap();
    assert!(ok.success());
}

/// One scenario sweep at a time, each with its own few threads. Run side
/// by side, seventeen sweeps of four threads loaded the machine until the
/// fake master's `-O check` missed mule's 2s bound and runs failed for the
/// fixture's sake.
///
/// Every test here holds it, so when one ends nothing of this binary's
/// fault runs may still be running: dropped last (taken first), the guard
/// checks that no process survived the test (see [`assert_no_strays`]).
fn serial() -> Serial {
    static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    Serial(LOCK.lock().unwrap_or_else(|e| e.into_inner()))
}

struct Serial(#[allow(dead_code)] std::sync::MutexGuard<'static, ()>); // held, never read

impl Drop for Serial {
    fn drop(&mut self) {
        if std::thread::panicking() {
            // Already failing: only clean up.
            if let Err(err) = strays() {
                eprintln!("could not reap fault processes while unwinding: {err}");
            }
        } else {
            assert_no_strays();
        }
    }
}

/// A scenario: build a host's state, then check one verb run against it.
struct Scenario {
    name: &'static str,
    /// The verb only reads, so one fixture serves all of a worker's
    /// injections: see [`Fixture::unchanged`]. Its jobs must then outlive the
    /// whole sweep ([`KEEP`]).
    reads: bool,
    /// Kill the verb after this long: for a lease that rightly holds on.
    hold_for: Option<Duration>,
    /// Remote calls to inject in (a lease runs on; its first calls decide).
    max_call: Option<usize>,
    setup: fn(&ShimHost) -> Vec<String>,
    verb: fn(&[String]) -> Vec<String>,
    /// `Err(why)` when the outcome breaks the discipline.
    check: fn(&ShimHost, &[String], &Output) -> Result<(), String>,
    /// `Err(why)` when the unfaulted run is not the scenario's success. The
    /// enumeration is that run: one that failed early ran fewer commands, and
    /// every command it skipped would go untested, silently.
    baseline: fn(&ShimHost, &[String], &Output) -> Result<(), String>,
}

/// Every scenario's name, so a `MULE_FI_CASE` naming none of them is a typo,
/// not a run of zero cases in every test.
const SCENARIOS: &[&str] = &[
    "poll-running",
    "poll-done",
    "poll-orphan",
    "poll-missing",
    "ls",
    "ls-key-prefix",
    "ls-running-key-prefix",
    "ls-all",
    "prune",
    "rm-running",
    "rm-done",
    "rm-done-batch",
    "run-key",
    "run-key-new",
    "run-tui-key-wd",
    "lease-existing",
    "lease-hold",
    "lease-new",
    "lease-abandoned",
    "lease-claim-alive",
    "attach-running",
    "exec-no-detach",
];

/// `MULE_FI_CASE=<scenario>:<n>:<mode>`, checked for shape, scenario and
/// mode before any setup. `None` when unset; `Some(None)` when it names
/// another scenario, which this test then skips.
fn selector(scenario: &str) -> Option<Option<(usize, String)>> {
    let raw = std::env::var("MULE_FI_CASE").ok()?;
    let usage = format!(
        "MULE_FI_CASE={raw:?}: want <scenario>:<n>:<mode>, e.g. poll-done:1:exit2; \
         scenarios: {}; modes: {}",
        SCENARIOS.join(" "),
        MODES.join(" ")
    );
    let mut parts = raw.rsplitn(3, ':');
    let (Some(mode), Some(n), Some(name)) = (parts.next(), parts.next(), parts.next()) else {
        panic!("{usage}");
    };
    assert!(SCENARIOS.contains(&name), "no scenario {name:?}. {usage}");
    assert!(MODES.contains(&mode), "no mode {mode:?}. {usage}");
    let n: usize = n
        .parse()
        .ok()
        .filter(|n| *n > 0)
        .unwrap_or_else(|| panic!("{n:?} is not a command number (1-based). {usage}"));
    Some((name == scenario).then(|| (n, mode.to_string())))
}

fn json(out: &Output) -> Option<serde_json::Value> {
    serde_json::from_slice(&out.stdout).ok()
}

/// The command of a session a fixture keeps for its whole sweep. The server's
/// end releases it ([`Fixture::retire`]); the half hour only bounds what a
/// killed test run leaves behind.
const KEEP: &str = "sleep 1800";

/// A job tree and the sessions beside it: what a verb that only reads must
/// leave as it was. Per path, its mtime and its content (a link's target).
#[derive(PartialEq)]
struct State {
    files: BTreeMap<PathBuf, (SystemTime, Vec<u8>)>,
    sessions: BTreeSet<String>,
}

/// A scenario's host as its setup left it, and the verb's arguments there.
struct Fixture {
    host: ShimHost,
    ids: Vec<String>,
    args: Vec<String>,
}

impl Fixture {
    fn new(scenario: &Scenario, tag: &str) -> Self {
        let host = fault_host(&format!("fi-{}-{tag}", scenario.name));
        let ids = (scenario.setup)(&host);
        if scenario.reads {
            // A job's log appears just after its session: part of the state
            // every later run is compared with.
            for id in &ids {
                if host.tmux.has_session(&format!("mule-{id}")) {
                    wait_until("the log", 10, || host.jobs().join(id).join("log").exists());
                }
            }
        }
        let args = (scenario.verb)(&ids);
        Self { host, ids, args }
    }

    fn run(&self, scenario: &Scenario, fault: &Fault) -> Output {
        let args: Vec<&str> = self.args.iter().map(String::as_str).collect();
        match scenario.hold_for {
            Some(limit) => mule_for(&self.host, fault, &args, limit),
            None => mule_with(&self.host, fault, &args),
        }
    }

    /// Run the verb with no fault: `Err` unless it is the scenario's success.
    fn sound(&self, scenario: &Scenario) -> Result<(), String> {
        let fault = Fault::new(&self.host, None, scenario.max_call);
        let out = self.run(scenario, &fault);
        fault
            .finish()
            .and_then(|()| (scenario.baseline)(&self.host, &self.ids, &out))
            .map_err(|why| {
                format!(
                    "{}: an unfaulted run on a worker's fixture: {why}\n    stdout: {}\n    stderr: {}",
                    scenario.name,
                    stdout(&out),
                    String::from_utf8_lossy(&out.stderr).trim()
                )
            })
    }

    fn state(&self) -> State {
        fn walk(dir: &Path, files: &mut BTreeMap<PathBuf, (SystemTime, Vec<u8>)>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                let meta = std::fs::symlink_metadata(&path).unwrap();
                let content = if meta.is_symlink() {
                    let target = std::fs::read_link(&path).unwrap();
                    target.into_os_string().into_encoded_bytes()
                } else if meta.is_dir() {
                    walk(&path, files);
                    Vec::new()
                } else {
                    std::fs::read(&path).unwrap()
                };
                files.insert(path, (meta.modified().unwrap(), content));
            }
        }
        let mut files = BTreeMap::new();
        walk(&self.host.jobs(), &mut files);
        let out = self
            .host
            .tmux
            .command(&["list-sessions", "-F", "#{session_name}"])
            .output()
            .unwrap();
        State {
            files,
            sessions: String::from_utf8_lossy(&out.stdout)
                .lines()
                .map(str::to_string)
                .collect(),
        }
    }

    /// `Err`, naming what differs, unless the state is still `before`.
    fn unchanged(&self, before: &State) -> Result<(), String> {
        let now = self.state();
        if now == *before {
            return Ok(());
        }
        let paths: BTreeSet<_> = before.files.keys().chain(now.files.keys()).collect();
        let changed: Vec<_> = paths
            .into_iter()
            .filter(|path| before.files.get(*path) != now.files.get(*path))
            .collect();
        Err(format!(
            "a verb that only reads changed its host: files {changed:?}, sessions {:?} -> {:?}",
            before.sessions, now.sessions
        ))
    }

    /// End the sessions this fixture kept alive, and see their processes gone.
    fn retire(self) -> Result<(), String> {
        let panes = self.host.tmux.pane_groups();
        let _ = self
            .host
            .tmux
            .command(&["kill-server"])
            .stderr(Stdio::null())
            .status();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let left = live_in_groups(&panes)?;
            if left.is_empty() {
                return Ok(());
            }
            if Instant::now() >= deadline {
                for (pid, _) in &left {
                    let _ = Command::new("kill").args(["-9", &pid.to_string()]).status();
                }
                return Err(format!("a fixture's jobs outlived its server: {left:?}"));
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

/// Enumerate, then inject every mode at every command; panic listing every
/// broken run. Prints the counts, for the record.
fn exercise(scenario: &Scenario) {
    if !tmux_available() {
        eprintln!("skipping: tmux is not on PATH");
        return;
    }
    assert!(
        SCENARIOS.contains(&scenario.name),
        "add {:?} to SCENARIOS",
        scenario.name
    );
    // `MULE_FI_CASE=<scenario>:<n>:<mode>` runs one case and shows its log,
    // for debugging a failure the full sweep reported. Every other scenario
    // returns here, before its setup.
    let selected = selector(scenario.name);
    if let Some(None) = selected {
        return;
    }
    let _one_at_a_time = serial();
    let started = Instant::now();
    let count = enumerate(scenario);

    let mut cases: Vec<(usize, &str)> = (1..=count)
        .flat_map(|n| MODES.iter().map(move |mode| (n, *mode)))
        .collect();
    let only = selected.flatten();
    if let Some((n, mode)) = &only {
        assert!(
            *n <= count,
            "MULE_FI_CASE: {} has commands 1..={count}, not {n}",
            scenario.name
        );
        cases.retain(|case| case == &(*n, mode.as_str()));
    }
    let only = only.is_some();
    let failures = std::sync::Mutex::new(Vec::new());
    let setups = AtomicUsize::new(1); // the enumeration's
    std::thread::scope(|scope| {
        for chunk in cases.chunks(cases.len().div_ceil(4)) {
            let (failures, setups) = (&failures, &setups);
            scope.spawn(move || {
                for why in sweep(scenario, chunk, only, setups) {
                    failures.lock().unwrap().push(why);
                }
            });
        }
    });
    let failures = failures.into_inner().unwrap();
    eprintln!(
        "HARNESS {} injections={} setups={} secs={:.1}",
        scenario.name,
        cases.len(),
        setups.into_inner(),
        started.elapsed().as_secs_f64()
    );
    assert!(
        failures.is_empty(),
        "{} failures in {} injections:\n{}",
        failures.len(),
        cases.len(),
        failures.join("\n")
    );
}

/// The unfaulted run: how many commands the verb runs, once it is seen to be
/// the scenario's success.
fn enumerate(scenario: &Scenario) -> usize {
    let fixture = Fixture::new(scenario, "enum");
    let fault = Fault::new(&fixture.host, None, scenario.max_call);
    let base = fixture.run(scenario, &fault);
    let finished = fault.finish();
    let tools = fault.log();
    let count = tools.len();
    eprintln!(
        "HARNESS {} commands={count} [{}]",
        scenario.name,
        tools.join(" ")
    );
    let broken = |why: String| {
        panic!(
            "{}: the unfaulted run, which enumerates the cases, {why}\n    stdout: {}\n    stderr: {}",
            scenario.name,
            stdout(&base),
            String::from_utf8_lossy(&base.stderr).trim()
        )
    };
    if fixture_timeout(&base) {
        broken("lost the fake master: a harness failure".into());
    }
    if let Err(why) = finished {
        broken(format!("did not end: {why}"));
    }
    if let Err(why) = (scenario.baseline)(&fixture.host, &fixture.ids, &base) {
        broken(format!("did not succeed: {why}"));
    }
    // A lease that rightly holds on must still be holding when the harness
    // kills it; one that ended on its own took another path.
    if scenario.hold_for.is_some() && base.status.code().is_some() {
        broken(format!("was not held: it exited {:?}", base.status.code()));
    }
    // The window must have been reached, or its last calls are never injected.
    if let Some(max) = scenario.max_call {
        let calls = std::fs::read_to_string(fault.dir.join("calls"))
            .ok()
            .and_then(|c| c.trim().parse::<usize>().ok())
            .unwrap_or(0);
        if calls < max {
            broken(format!(
                "made {calls} remote calls, short of the {max} injected in"
            ));
        }
    }
    assert!(count > 0, "{}: enumerated no commands", scenario.name);
    drop(fault);
    if scenario.reads
        && let Err(why) = fixture.retire()
    {
        panic!("{}: {why}", scenario.name);
    }
    count
}

/// One worker's injections, in order, and why each broken one is broken.
///
/// A scenario that only reads keeps one fixture for all of them, seen sound
/// before the first and after the last, and compared after each. Any other
/// gets a fresh one per run, as does a run after one that changed the kept
/// fixture. The fault dir, and so the ledger, is each run's own either way.
fn sweep(
    scenario: &Scenario,
    cases: &[(usize, &str)],
    only: bool,
    setups: &AtomicUsize,
) -> Vec<String> {
    let mut failures = Vec::new();
    let mut kept: Option<(Fixture, State)> = None;
    for &(n, mode) in cases {
        // A run that took a shorter path than the enumeration (fewer
        // commands) never reaches a late injection: run it again on a fresh
        // setup, so every point is tested.
        let mut attempt = 0;
        loop {
            attempt += 1;
            let (fixture, before) = match kept.take() {
                Some((fixture, before)) => (fixture, Some(before)),
                None => {
                    setups.fetch_add(1, Ordering::Relaxed);
                    let fixture = Fixture::new(scenario, &format!("{n}-{mode}-{attempt}"));
                    let before = scenario.reads.then(|| fixture.state());
                    if scenario.reads
                        && let Err(why) = fixture.sound(scenario)
                    {
                        failures.push(why);
                    }
                    (fixture, before)
                }
            };
            let fault = Fault::new(&fixture.host, Some((n, mode)), scenario.max_call);
            let out = fixture.run(scenario, &fault);
            let finished = fault.finish();
            let hit = fault.hit();
            let stale = fault.dir.join("stale").exists();
            let unchanged = before.as_ref().map(|b| fixture.unchanged(b));
            if hit.is_empty()
                && !fixture_timeout(&out)
                && finished.is_ok()
                && !stale
                && unchanged.as_ref().is_none_or(Result::is_ok)
                && attempt < 3
            {
                drop(fault);
                continue;
            }
            let mut verdict = if fixture_timeout(&out) {
                // Retried already: still no master is the fixture's
                // failure, and this case tested nothing.
                Err("harness: the fake master's check timed out".into())
            } else if stale {
                Err("a shim's wait for the fault lock timed out".into())
            } else if let Err(why) = finished {
                Err(why)
            } else if hit.is_empty() {
                // The scenario ran fewer commands this time: say so,
                // rather than pass a run that injected nothing.
                Err(format!("injection {n} was never reached"))
            } else {
                (scenario.check)(&fixture.host, &fixture.ids, &out)
            };
            if only {
                eprintln!(
                    "CASE log:\n{}\nstderr: {}\nkeys: {:?}",
                    std::fs::read_to_string(fault.dir.join("log")).unwrap_or_default(),
                    String::from_utf8_lossy(&out.stderr),
                    keys(&fixture.host)
                );
            }
            drop(fault);
            if let (Some(before), Some(unchanged)) = (before, unchanged) {
                match unchanged {
                    Ok(()) => kept = Some((fixture, before)),
                    // Whatever the answer was, the next run needs a new host.
                    Err(why) => verdict = verdict.and(Err(why)),
                }
            }
            if let Err(why) = verdict {
                failures.push(format!(
                    "{} #{n} {mode} ({}): {why}\n    stdout: {}\n    stderr: {}",
                    scenario.name,
                    hit.trim(),
                    stdout(&out),
                    String::from_utf8_lossy(&out.stderr).trim()
                ));
            }
            break;
        }
    }
    if let Some((fixture, before)) = kept {
        let last = fixture
            .sound(scenario)
            .and_then(|()| fixture.unchanged(&before))
            .and_then(|()| fixture.retire());
        if let Err(why) = last {
            failures.push(why);
        }
    }
    failures
}

// -- checks ---------------------------------------------------------------------

/// `poll --json` past its master check: exit 0 and an `unknown` object with
/// its reason, whatever failed (SPEC § Job identity, "`poll --json` answers
/// all five states with exit 0"). A forwarded probe error -- a non-zero exit
/// with no object -- is the regression this exists to catch.
fn poll_is_unknown(_: &ShimHost, _: &[String], out: &Output) -> Result<(), String> {
    if out.status.code() != Some(0) {
        return Err(format!("exit {:?}, not 0", out.status.code()));
    }
    let Some(v) = json(out) else {
        return Err("exit 0 with no JSON object".into());
    };
    if v["state"] != "unknown" {
        return Err(format!("answered {}", v["state"]));
    }
    match v["reason"].as_str() {
        Some(reason) if !reason.trim().is_empty() => Ok(()),
        _ => Err(format!("unknown without a reason: {v}")),
    }
}

/// A `poll --json` baseline: exit 0 and `want` as the state.
fn polled_as(out: &Output, want: &str) -> Result<(), String> {
    let v = json(out).ok_or("no JSON object")?;
    if out.status.code() != Some(0) || v["state"] != want {
        return Err(format!(
            "exit {:?}, state {}, not {want}",
            out.status.code(),
            v["state"]
        ));
    }
    Ok(())
}

/// A baseline that exited `code`.
fn exited(out: &Output, code: i32) -> Result<(), String> {
    match out.status.code() {
        Some(c) if c == code => Ok(()),
        other => Err(format!("exit {other:?}, not {code}")),
    }
}

/// An `ls --json` baseline: exit 0 and exactly `want` listed.
fn listed(out: &Output, want: &[&String]) -> Result<(), String> {
    exited(out, 0)?;
    let v = json(out).ok_or("no JSON object")?;
    let got: BTreeSet<&str> = v["items"]
        .as_array()
        .ok_or("no items")?
        .iter()
        .filter_map(|i| i["id"].as_str())
        .collect();
    let want: BTreeSet<&str> = want.iter().map(|s| s.as_str()).collect();
    if got != want {
        return Err(format!("listed {got:?}, not {want:?}"));
    }
    Ok(())
}

/// The jobs holding `key`.
fn holders(host: &ShimHost, key: &str) -> Vec<String> {
    jobs(host)
        .into_iter()
        .filter(|id| key_of(host, id).as_deref() == Some(key))
        .collect()
}

/// A keyed lease's baseline: the job's code 4, one job for the key, and the
/// job file naming it. `not` is a job that must not be that one.
fn lease_ran(host: &ShimHost, file: &str, out: &Output, not: Option<&str>) -> Result<(), String> {
    exited(out, 4)?;
    let held = holders(host, "mu.lease");
    let named = std::fs::read_to_string(file).map_err(|e| format!("job file: {e}"))?;
    match held.as_slice() {
        [one] if one == named.trim() && Some(one.as_str()) != not => Ok(()),
        _ => Err(format!(
            "key held by {held:?}, job file names {}",
            named.trim()
        )),
    }
}

fn refused(_: &ShimHost, _: &[String], out: &Output) -> Result<(), String> {
    if out.status.success() {
        return Err("answered".into());
    }
    if !out.stdout.is_empty() {
        return Err("printed an answer before failing".into());
    }
    Ok(())
}

/// The job dirs the setup made are all still there.
fn kept(host: &ShimHost, ids: &[String]) -> Result<(), String> {
    let now = jobs(host);
    for id in ids {
        if !now.contains(id) {
            return Err(format!("job {id}'s state was deleted"));
        }
    }
    Ok(())
}

// -- poll -------------------------------------------------------------------------

fn poll_verb(ids: &[String]) -> Vec<String> {
    vec!["poll".into(), ids[0].clone(), "--json".into()]
}

fn poll_check(host: &ShimHost, ids: &[String], out: &Output) -> Result<(), String> {
    poll_is_unknown(host, ids, out)?;
    kept(host, ids)
}

#[test]
fn poll_of_a_running_job() {
    exercise(&Scenario {
        name: "poll-running",
        reads: true,
        baseline: |_, _, out| polled_as(out, "running"),
        hold_for: None,
        max_call: None,
        setup: |h| vec![running(h, &["run", "--quiet", KEEP])],
        verb: poll_verb,
        check: poll_check,
    });
}

#[test]
fn poll_of_a_done_job() {
    exercise(&Scenario {
        name: "poll-done",
        reads: true,
        baseline: |_, _, out| {
            polled_as(out, "done")?;
            match json(out).map(|v| v["rc"].clone()) {
                Some(rc) if rc == 17 => Ok(()),
                rc => Err(format!("rc {rc:?}, not 17")),
            }
        },
        hold_for: None,
        max_call: None,
        setup: |h| vec![finished(h, &["run", "--quiet", "exit 17"])],
        verb: poll_verb,
        check: poll_check,
    });
}

#[test]
fn poll_of_an_orphan() {
    exercise(&Scenario {
        name: "poll-orphan",
        reads: true,
        baseline: |_, _, out| polled_as(out, "orphan"),
        hold_for: None,
        max_call: None,
        setup: |h| {
            let d = h.jobs().join("0f0f01");
            std::fs::create_dir_all(&d).unwrap();
            std::fs::write(d.join("cmd"), "sleep 1\n").unwrap();
            // A server for list-sessions to answer from.
            h.tmux
                .command(&["new-session", "-d", "-s", "keeper", KEEP])
                .status()
                .unwrap();
            vec!["0f0f01".into()]
        },
        verb: poll_verb,
        check: poll_check,
    });
}

#[test]
fn poll_of_a_missing_job_with_a_live_watchdog() {
    // Round 1's grep finding: absence of `mule-` and `watch-` must be seen.
    exercise(&Scenario {
        name: "poll-missing",
        reads: true,
        baseline: |_, _, out| polled_as(out, "missing"),
        hold_for: None,
        max_call: None,
        setup: |h| {
            std::fs::create_dir_all(h.jobs()).unwrap();
            h.tmux
                .command(&["new-session", "-d", "-s", "keeper", KEEP])
                .status()
                .unwrap();
            vec!["0e0e01".into()]
        },
        verb: poll_verb,
        check: poll_is_unknown,
    });
}

// -- ls ---------------------------------------------------------------------------

fn ls_setup(h: &ShimHost) -> Vec<String> {
    vec![
        running(h, &["run", "--quiet", "--key", "mu.a", KEEP]),
        finished(h, &["run", "--quiet", "--key", "mu.b", "exit 2"]),
        running(h, &["run", "--quiet", KEEP]),
    ]
}

fn ls_check(host: &ShimHost, ids: &[String], out: &Output) -> Result<(), String> {
    refused(host, ids, out)?;
    kept(host, ids)
}

#[test]
fn ls_plain() {
    exercise(&Scenario {
        name: "ls",
        reads: true,
        baseline: |_, ids, out| listed(out, &ids.iter().collect::<Vec<_>>()),
        hold_for: None,
        max_call: None,
        setup: ls_setup,
        verb: |_| vec!["ls".into(), "--json".into()],
        check: ls_check,
    });
}

#[test]
fn ls_key_prefix() {
    exercise(&Scenario {
        name: "ls-key-prefix",
        reads: true,
        baseline: |_, ids, out| listed(out, &[&ids[0], &ids[1]]),
        hold_for: None,
        max_call: None,
        setup: ls_setup,
        verb: |_| {
            vec![
                "ls".into(),
                "--json".into(),
                "--key-prefix".into(),
                "mu.".into(),
            ]
        },
        check: ls_check,
    });
}

#[test]
fn ls_running_key_prefix() {
    exercise(&Scenario {
        name: "ls-running-key-prefix",
        reads: true,
        baseline: |_, ids, out| listed(out, &[&ids[0]]),
        hold_for: None,
        max_call: None,
        setup: ls_setup,
        verb: |_| {
            vec![
                "ls".into(),
                "--json".into(),
                "--running".into(),
                "--key-prefix".into(),
                "mu.".into(),
            ]
        },
        check: ls_check,
    });
}

// -- prune (inside a dispatch) -----------------------------------------------------

#[test]
fn prune_in_a_dispatch() {
    // ids: [keyed old done, old running, young done] must survive; an old
    // unkeyed done job and an old orphan may go (prune's job).
    exercise(&Scenario {
        name: "prune",
        reads: false,
        baseline: |host, ids, out| {
            // Prune ran: the old unkeyed done job and the old orphan are
            // gone, leaving the three kept and the new job.
            exited(out, 0)?;
            let mut want: BTreeSet<String> = ids.iter().cloned().collect();
            want.insert(stdout(out));
            let now = jobs(host);
            if now != want {
                return Err(format!("jobs are {now:?}, not {want:?}"));
            }
            Ok(())
        },
        hold_for: None,
        max_call: None,
        setup: |h| {
            let keyed = finished(h, &["run", "--quiet", "--key", "mu.old", "true"]);
            let live = running(h, &["run", "--quiet", "sleep 60"]);
            let young = finished(h, &["run", "--quiet", "true"]);
            let old = finished(h, &["run", "--quiet", "true"]);
            let orphan = h.jobs().join("0d0d01");
            std::fs::create_dir_all(&orphan).unwrap();
            std::fs::write(orphan.join("cmd"), "x\n").unwrap();
            for id in [&keyed, &live, &old, &"0d0d01".to_string()] {
                age(h, id);
            }
            vec![keyed, live, young]
        },
        verb: |_| vec!["run".into(), "--quiet".into(), "true".into()],
        check: |host, ids, _| {
            kept(host, ids)?;
            if key_of(host, &ids[0]).as_deref() != Some("mu.old") {
                return Err("the keyed job lost its key".into());
            }
            Ok(())
        },
    });
}

// -- rm ---------------------------------------------------------------------------

/// `rm --done` over one deletable job and jobs it may never delete: no `rc`
/// (running), a non-regular `rc`, an unreadable `rc`, a `pending` marker, and a
/// finished job whose `mule-<id>` session is alive. The verb is best-effort, so
/// a fault may leave the deletable job behind or fail the call -- but no
/// injected failure may take any of the others.
#[test]
fn rm_done_never_deletes_what_it_may_not() {
    exercise(&Scenario {
        name: "rm-done-batch",
        reads: false,
        baseline: |host, ids, out| {
            exited(out, 0)?;
            let now = jobs(host);
            if now.contains(&ids[0]) {
                return Err("the finished job is still there".into());
            }
            kept(host, &ids[1..])
        },
        hold_for: None,
        max_call: None,
        setup: |h| {
            let done = finished(h, &["run", "--quiet", "exit 1"]);
            let running = running(h, &["run", "--quiet", "sleep 60"]);
            let live = finished(h, &["run", "--quiet", "exit 1"]);
            let pending = finished(h, &["run", "--quiet", "exit 1"]);
            let dir_rc = finished(h, &["run", "--quiet", "exit 1"]);
            let unreadable = finished(h, &["run", "--quiet", "exit 1"]);
            std::fs::write(h.jobs().join(&pending).join("pending"), "").unwrap();
            let rc = h.jobs().join(&dir_rc).join("rc");
            std::fs::remove_file(&rc).unwrap();
            std::fs::create_dir(&rc).unwrap();
            std::fs::set_permissions(
                h.jobs().join(&unreadable).join("rc"),
                std::fs::Permissions::from_mode(0o000),
            )
            .unwrap();
            h.tmux
                .command(&[
                    "new-session",
                    "-d",
                    "-s",
                    &format!("mule-{live}"),
                    "sleep 60",
                ])
                .status()
                .unwrap();
            vec![done, running, live, pending, dir_rc, unreadable]
        },
        verb: |ids| {
            let mut v = vec!["rm".to_string(), "--done".into()];
            v.extend(ids.iter().cloned());
            v
        },
        check: |host, ids, _| kept(host, &ids[1..]),
    });
}

fn rm_check(_: &ShimHost, _: &[String], out: &Output) -> Result<(), String> {
    if out.status.success() {
        return Err("rm claimed a proof through a failed command".into());
    }
    Ok(())
}

#[test]
fn rm_of_a_running_job() {
    exercise(&Scenario {
        name: "rm-running",
        reads: false,
        baseline: rm_baseline,
        hold_for: None,
        max_call: None,
        setup: |h| vec![running(h, &["run", "--quiet", "sleep 60"])],
        verb: |ids| vec!["rm".into(), ids[0].clone()],
        check: rm_check,
    });
}

fn rm_baseline(host: &ShimHost, ids: &[String], out: &Output) -> Result<(), String> {
    exited(out, 0)?;
    if jobs(host).contains(&ids[0]) {
        return Err("the job is still there".into());
    }
    Ok(())
}

#[test]
fn rm_of_a_done_job() {
    exercise(&Scenario {
        name: "rm-done",
        reads: false,
        baseline: rm_baseline,
        hold_for: None,
        max_call: None,
        setup: |h| {
            // The job first: a server the test started would hand its own
            // environment (another XDG_STATE_HOME) to the job's pane.
            let id = finished(h, &["run", "--quiet", "exit 1"]);
            h.tmux
                .command(&["new-session", "-d", "-s", "keeper", "sleep 60"])
                .status()
                .unwrap();
            vec![id]
        },
        verb: |ids| vec!["rm".into(), ids[0].clone()],
        check: rm_check,
    });
}

// -- run --key ----------------------------------------------------------------------

/// After the run: no job dir beyond `ids`, and an id on stdout only if it
/// is the job holding the key.
fn no_second_job(host: &ShimHost, ids: &[String], out: &Output) -> Result<(), String> {
    let now = jobs(host);
    let before: BTreeSet<String> = ids.iter().cloned().collect();
    let extra: Vec<_> = now.difference(&before).collect();
    if !extra.is_empty() {
        return Err(format!("a second job was made: {extra:?}"));
    }
    let printed = stdout(out);
    if !printed.is_empty() && printed != ids[0] {
        return Err(format!("printed {printed}, not the key's job {}", ids[0]));
    }
    kept(host, ids)
}

#[test]
fn run_key_of_an_existing_key() {
    exercise(&Scenario {
        name: "run-key",
        reads: false,
        baseline: |host, ids, out| {
            exited(out, 0)?;
            match stdout(out) == ids[0] && jobs(host).len() == 1 {
                true => Ok(()),
                false => Err(format!("printed {}, jobs {:?}", stdout(out), jobs(host))),
            }
        },
        hold_for: None,
        max_call: None,
        setup: |h| vec![running(h, &["run", "--quiet", "--key", "mu.k", "sleep 60"])],
        verb: |_| {
            vec![
                "run".into(),
                "--quiet".into(),
                "--key".into(),
                "mu.k".into(),
                "sleep 60".into(),
            ]
        },
        check: no_second_job,
    });
}

#[test]
fn run_key_of_a_new_key() {
    exercise(&Scenario {
        name: "run-key-new",
        reads: false,
        baseline: |host, _, out| {
            exited(out, 0)?;
            match holders(host, "mu.new") {
                held if held == [stdout(out)] => Ok(()),
                held => Err(format!("printed {}, key held by {held:?}", stdout(out))),
            }
        },
        hold_for: None,
        max_call: None,
        setup: |h| {
            vec![running(
                h,
                &["run", "--quiet", "--key", "mu.other", "sleep 60"],
            )]
        },
        verb: |_| {
            vec![
                "run".into(),
                "--quiet".into(),
                "--key".into(),
                "mu.new".into(),
                "sleep 60".into(),
            ]
        },
        check: |host, ids, out| {
            kept(host, ids)?;
            let holders = holders(host, "mu.new");
            if holders.len() > 1 {
                return Err(format!("two jobs hold the key: {holders:?}"));
            }
            let printed = stdout(out);
            if out.status.success() && !holders.contains(&printed) {
                return Err(format!("printed {printed}, which does not hold the key"));
            }
            // A failed dispatch may leave its holder only in doubt. One left
            // as a definite orphan (or missing) would answer the key's next
            // `run` with a job that never ran.
            if !out.status.success() {
                for id in &holders {
                    let none = Fault::new(host, None, Some(0));
                    let polled = mule_with(host, &none, &["poll", id, "--json"]);
                    let state = json(&polled).map(|v| v["state"].clone());
                    if polled.status.code() != Some(0)
                        || !state.is_some_and(|s| s == "unknown" || s == "running")
                    {
                        return Err(format!(
                            "failed run --key left holder {id}, whose poll exited {:?}: {} {}",
                            polled.status.code(),
                            stdout(&polled),
                            String::from_utf8_lossy(&polled.stderr).trim()
                        ));
                    }
                }
            }
            Ok(())
        },
    });
}

// -- keyed lease (claim) -----------------------------------------------------------

fn lease_verb(file: &str) -> Vec<String> {
    vec![
        "run".into(),
        "--lease".into(),
        "--key".into(),
        "mu.lease".into(),
        "--job-file".into(),
        file.into(),
        // The watchdog's dispatch path too.
        "--max-secs".into(),
        "30".into(),
        "--".into(),
        // A second of life: the dispatch's advisory count runs its `awk`
        // only while the job's server is up, and an instant `exit 4` raced
        // it, so the command count varied from run to run.
        "sleep 1; exit 4".into(),
    ]
}

#[test]
fn keyed_lease_of_an_existing_key() {
    // The claim finds the done job; its claim state and the adoption probe
    // follow. Injected in those three calls, the lease must start nothing
    // and name only that job.
    exercise(&Scenario {
        name: "lease-existing",
        reads: false,
        baseline: |host, ids, out| lease_ran(host, &ids[1], out, None),
        hold_for: None,
        max_call: Some(3),
        setup: |h| {
            let id = finished(h, &["run", "--quiet", "--key", "mu.lease", "exit 4"]);
            vec![id, h.dir.join("w.job").display().to_string()]
        },
        verb: |ids| lease_verb(&ids[1]),
        check: |host, ids, out| {
            let only = &ids[..1];
            let now = jobs(host);
            if now.len() != 1 || !now.contains(&ids[0]) {
                return Err(format!("jobs are {now:?}"));
            }
            if let Ok(named) = std::fs::read_to_string(&ids[1])
                && named.trim() != ids[0]
            {
                return Err(format!("job file names {}", named.trim()));
            }
            match out.status.code() {
                Some(4) | Some(1) => kept(host, only),
                other => Err(format!("exit {other:?}")),
            }
        },
    });
}

#[test]
fn keyed_lease_through_its_first_hold_tick() {
    // The fourth call is the hold's first probe, a screen probe (`capture-pane`
    // or the saved screen): injected there, the lease holds on and ends with
    // the job's code, never with a state it could not read.
    exercise(&Scenario {
        name: "lease-hold",
        reads: false,
        baseline: |host, ids, out| lease_ran(host, &ids[1], out, None),
        hold_for: None,
        max_call: Some(4),
        setup: |h| {
            let id = finished(
                h,
                &["run", "--quiet", "--tui", "--key", "mu.lease", "exit 4"],
            );
            vec![id, h.dir.join("w.job").display().to_string()]
        },
        verb: |ids| lease_verb(&ids[1]),
        check: |host, ids, out| {
            let now = jobs(host);
            if now.len() != 1 || !now.contains(&ids[0]) {
                return Err(format!("jobs are {now:?}"));
            }
            match out.status.code() {
                Some(4) | Some(1) => Ok(()),
                other => Err(format!("exit {other:?}")),
            }
        },
    });
}

#[test]
fn keyed_lease_of_a_new_key() {
    // Injected in the claim or the dispatch, the lease makes at most one job
    // for the key, and its job file names that job or nothing.
    exercise(&Scenario {
        name: "lease-new",
        reads: false,
        baseline: |host, ids, out| lease_ran(host, &ids[0], out, None),
        hold_for: None,
        max_call: Some(2),
        setup: |h| {
            std::fs::create_dir_all(h.jobs()).unwrap();
            vec![h.dir.join("w.job").display().to_string()]
        },
        verb: |ids| lease_verb(&ids[0]),
        check: |host, ids, _| {
            let made: Vec<_> = jobs(host).into_iter().collect();
            if made.len() > 1 {
                return Err(format!("two jobs: {made:?}"));
            }
            if let Ok(named) = std::fs::read_to_string(&ids[0])
                && made.first().is_some_and(|id| id != named.trim())
            {
                return Err(format!(
                    "job file names {}, the key's job is {:?}",
                    named.trim(),
                    made
                ));
            }
            Ok(())
        },
    });
}

// -- hostile file states, under the same assertions ----------------------------------

/// A live keyed job whose key is a symlink to an unreadable file.
fn symlinked_key(h: &ShimHost) -> String {
    let id = running(h, &["run", "--quiet", "--key", "mu.link", "sleep 60"]);
    let key = h.jobs().join(&id).join("key");
    let target = h.dir.join("unreadable-key");
    std::fs::write(&target, "mu.link\n").unwrap();
    std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o000)).unwrap();
    std::fs::remove_file(&key).unwrap();
    std::os::unix::fs::symlink(&target, &key).unwrap();
    id
}

#[test]
fn a_symlinked_unreadable_key_is_never_an_absence() {
    if !tmux_available() {
        eprintln!("skipping: tmux is not on PATH");
        return;
    }
    let _one_at_a_time = serial();
    let h = fault_host("fi-symlink");
    let id = symlinked_key(&h);
    let none = Fault::new(&h, None, Some(0));

    let ls = mule_with(&h, &none, &["ls", "--json", "--key-prefix", "mu."]);
    let run = mule_with(
        &h,
        &none,
        &["run", "--quiet", "--key", "mu.link", "sleep 60"],
    );
    let mut problems = Vec::new();
    if let Err(why) = refused(&h, &[], &ls) {
        problems.push(format!("ls --key-prefix: {why}: {}", stdout(&ls)));
    }
    if let Err(why) = no_second_job(&h, std::slice::from_ref(&id), &run) {
        problems.push(format!("run --key: {why}"));
    }
    // Aged and done, prune must not take it either.
    let h2 = fault_host("fi-symlink-prune");
    let id2 = finished(&h2, &["run", "--quiet", "--key", "mu.link", "true"]);
    let key = h2.jobs().join(&id2).join("key");
    let target = h2.dir.join("unreadable-key");
    std::fs::write(&target, "mu.link\n").unwrap();
    std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o000)).unwrap();
    std::fs::remove_file(&key).unwrap();
    std::os::unix::fs::symlink(&target, &key).unwrap();
    age(&h2, &id2);
    let _ = mule_with(
        &h2,
        &Fault::new(&h2, None, Some(0)),
        &["run", "--quiet", "true"],
    );
    if let Err(why) = kept(&h2, std::slice::from_ref(&id2)) {
        problems.push(format!("prune: {why}"));
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[test]
fn an_unreadable_key_is_refused_with_running_too() {
    if !tmux_available() {
        eprintln!("skipping: tmux is not on PATH");
        return;
    }
    let _one_at_a_time = serial();
    let h = fault_host("fi-running");
    let id = running(&h, &["run", "--quiet", "--key", "mu.running", "sleep 60"]);
    let key = h.jobs().join(&id).join("key");
    std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o000)).unwrap();
    if std::fs::read(&key).is_ok() {
        eprintln!("skipping: modes are not enforced for this user");
        return;
    }
    let none = Fault::new(&h, None, Some(0));

    let plain = mule_with(&h, &none, &["ls", "--json", "--key-prefix", "mu."]);
    let filtered = mule_with(
        &h,
        &none,
        &["ls", "--json", "--running", "--key-prefix", "mu."],
    );

    std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).unwrap();
    let mut problems = Vec::new();
    for (what, out) in [("plain", &plain), ("--running", &filtered)] {
        if let Err(why) = refused(&h, &[], out) {
            problems.push(format!("{what}: {why}: {}", stdout(out)));
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

// -- review round 3: the reviewer's scenarios for the in-scope verbs ---------------
//
// Adopted from the round-3 review harness. Its `tail`, `kill` and `rm --all`
// scenarios are not here: those verbs are out of scope for the discipline
// (SPEC § Remote snippets fail closed, "Not yet fail closed").

#[test]
fn r3_ls_all_with_uname() {
    exercise(&Scenario {
        name: "ls-all",
        reads: true,
        baseline: |_, ids, out| listed(out, &ids.iter().collect::<Vec<_>>()),
        hold_for: None,
        max_call: None,
        setup: |h| {
            let ids = ls_setup(h);
            age(h, &ids[1]);
            ids
        },
        verb: |_| vec!["ls".into(), "--json".into(), "--all".into()],
        check: ls_check,
    });
}

#[test]
fn r3_attach_of_a_running_job() {
    exercise(&Scenario {
        name: "attach-running",
        reads: false,
        baseline: |_, ids, out| {
            // Attached and held to the job's end: `sleep 60` exits 0.
            exited(out, 0)?;
            match std::fs::read_to_string(&ids[1]) {
                Ok(named) if named.trim() == ids[0] => Ok(()),
                named => Err(format!("job file {named:?}, not {}", ids[0])),
            }
        },
        hold_for: None,
        max_call: Some(1),
        setup: |h| {
            let id = running(h, &["run", "--quiet", "--tui", "sleep 60"]);
            vec![id, h.dir.join("attach.job").display().to_string()]
        },
        verb: |ids| {
            vec![
                "run".into(),
                "--lease".into(),
                "--attach".into(),
                ids[0].clone(),
                "--job-file".into(),
                ids[1].clone(),
            ]
        },
        check: |host, ids, out| {
            refused(host, &ids[..1], out)?;
            if Path::new(&ids[1]).exists() {
                return Err("attach wrote job file after failed probe".into());
            }
            kept(host, &ids[..1])
        },
    });
}

#[test]
fn r3_exec_no_detach() {
    exercise(&Scenario {
        name: "exec-no-detach",
        reads: false,
        baseline: |host, _, out| {
            exited(out, 0)?;
            let err = String::from_utf8_lossy(&out.stderr);
            match (stdout(out).as_str(), err.trim(), jobs(host).is_empty()) {
                ("hello-exec", "err-exec", true) => Ok(()),
                other => Err(format!("{other:?}")),
            }
        },
        hold_for: None,
        max_call: None,
        setup: |h| {
            std::fs::create_dir_all(h.jobs()).unwrap();
            vec![]
        },
        verb: |_| {
            vec![
                "exec".into(),
                "--no-detach".into(),
                "echo hello-exec; echo err-exec >&2".into(),
            ]
        },
        check: |host, _, out| {
            if out.status.success() {
                if stdout(out) != "hello-exec" {
                    return Err(format!(
                        "exec exited 0 with wrong/dropped stdout {:?}",
                        stdout(out)
                    ));
                }
                let err = String::from_utf8_lossy(&out.stderr);
                if err.trim() != "err-exec" {
                    return Err(format!(
                        "exec exited 0 with wrong/dropped stderr {:?}",
                        err.trim()
                    ));
                }
            }
            let leftover = jobs(host);
            if !leftover.is_empty() {
                return Err(format!("exec left jobs behind: {leftover:?}"));
            }
            Ok(())
        },
    });
}

#[test]
fn r3_run_tui_key_new_and_watchdog() {
    exercise(&Scenario {
        name: "run-tui-key-wd",
        reads: false,
        baseline: |host, _, out| {
            exited(out, 0)?;
            match holders(host, "mu.tui") {
                held if held == [stdout(out)] => Ok(()),
                held => Err(format!("printed {}, key held by {held:?}", stdout(out))),
            }
        },
        hold_for: None,
        max_call: None,
        setup: |h| {
            std::fs::create_dir_all(h.jobs()).unwrap();
            vec![]
        },
        verb: |_| {
            vec![
                "run".into(),
                "--quiet".into(),
                "--tui".into(),
                "--max-secs".into(),
                "30".into(),
                "--key".into(),
                "mu.tui".into(),
                "true".into(),
            ]
        },
        check: |host, _, out| {
            let holders = holders(host, "mu.tui");
            if holders.len() > 1 {
                return Err(format!("two jobs hold the key: {holders:?}"));
            }
            if !out.status.success() {
                for h_id in &holders {
                    if host.tmux.has_session(&format!("mule-{h_id}")) {
                        return Err(format!(
                            "failed --tui dispatch left live session mule-{h_id} running/hung"
                        ));
                    }
                    let none = Fault::new(host, None, Some(0));
                    let polled = mule_with(host, &none, &["poll", h_id, "--json"]);
                    if let Some(v) = json(&polled)
                        && v["state"] != "unknown"
                    {
                        return Err(format!(
                            "failed --tui dispatch left holder {h_id} in definite state {}",
                            v["state"]
                        ));
                    }
                }
            }
            Ok(())
        },
    });
}

#[test]
fn r3_non_numeric_rc_in_ls_and_mule_regular_toctou() {
    if !tmux_available() {
        eprintln!("skipping: tmux is not on PATH");
        return;
    }
    let _one_at_a_time = serial();
    let h = fault_host("fi-bad-rc");
    let good = running(&h, &["run", "--quiet", "--key", "mu.good", "sleep 60"]);
    let bad = h.jobs().join("bad001");
    std::fs::create_dir_all(&bad).unwrap();
    std::fs::write(
        bad.join("cmd"),
        "true
",
    )
    .unwrap();
    std::fs::write(
        bad.join("rc"),
        "notanumber
",
    )
    .unwrap();
    let none = Fault::new(&h, None, Some(0));
    let polled = mule_with(&h, &none, &["poll", "bad001", "--json"]);
    let listed = mule_with(&h, &none, &["ls", "--json", "--key-prefix", "mu.good"]);

    // Also test mule_regular TOCTOU: when $d/rc appears just as ls -d $d/rc runs
    // after [ -f $d/rc ] returned false.
    let h2 = fault_host("fi-toctou");
    let running_id = running(&h2, &["run", "--quiet", "sleep 60"]);
    let rc_path = h2.jobs().join(&running_id).join("rc");
    let real_ls = real("ls");
    let ls_shim = h2.dir.join("ls");
    std::fs::write(
        &ls_shim,
        format!(
            "#!/bin/sh\nfor a; do case $a in */rc) echo 0 > '{}' ;; esac; done\nexec '{real_ls}' \"$@\"\n",
            rc_path.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&ls_shim, std::fs::Permissions::from_mode(0o755)).unwrap();
    let toctou_wait = h2.mule(&["wait", &running_id]);

    let mut problems = Vec::new();
    if json(&polled)
        .and_then(|v| v["state"].as_str().map(str::to_string))
        .as_deref()
        != Some("unknown")
    {
        problems.push(format!(
            "poll bad001: expected unknown, got {}",
            stdout(&polled)
        ));
    }
    if !listed.status.success() {
        problems.push(format!(
            "ls --json --key-prefix mu.good failed when another job (bad001) had non-numeric rc (good={good}): {}",
            String::from_utf8_lossy(&listed.stderr).trim()
        ));
    }
    if !toctou_wait.status.success() {
        problems.push(format!(
            "wait failed on mule_regular TOCTOU when rc appeared between [ -f ] and ls -d: {}",
            String::from_utf8_lossy(&toctou_wait.stderr).trim()
        ));
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

// -- the claim proof path (ruling 3) ---------------------------------------------------

fn here() -> String {
    mule::claimer::local_host().expect("a host name")
}

/// The claimer is gone (same host, pid dead), no session: the lease rolls
/// the claim back and dispatches once. Injected anywhere in the claim,
/// the claim state, the rollback, the second claim or the dispatch, it
/// makes at most one job for the key, and names that job or nothing.
const ABANDONED_CLAIM: Scenario = Scenario {
    name: "lease-abandoned",
    reads: false,
    baseline: |host, ids, out| lease_ran(host, &ids[0], out, Some(ABANDONED)),
    hold_for: None,
    max_call: Some(5),
    setup: |h| {
        let claimer = mule::claimer::Claimer {
            pid: common::local::dead_pid(),
            host: here(),
            start: "Thu Jan  1 00:00:00 1970".into(),
        };
        common::local::claim_by(h, ABANDONED, "mu.lease", &claimer);
        vec![h.dir.join("w.job").display().to_string()]
    },
    verb: |ids| lease_verb(&ids[0]),
    check: |host, ids, _| {
        let made = keys(host);
        let holders: Vec<_> = made
            .iter()
            .filter(|(_, key)| key.as_deref() == Some("mu.lease"))
            .map(|(id, _)| id.as_str())
            .collect();
        if holders.len() > 1 {
            return Err(format!("two jobs hold the key: {holders:?}"));
        }
        if let Ok(named) = std::fs::read_to_string(&ids[0])
            && !holders.contains(&named.trim())
            && made.contains_key(named.trim())
        {
            return Err(format!(
                "job file names {}, not the key's job",
                named.trim()
            ));
        }
        Ok(())
    },
};

/// The abandoned claim's id.
const ABANDONED: &str = "0c1a1d";

#[test]
fn keyed_lease_of_an_abandoned_claim() {
    exercise(&ABANDONED_CLAIM);
}

#[test]
fn a_detached_stop_ends_before_its_claim_is_judged() {
    // The race behind that sweep's one recorded failure (`lease-abandoned:31:
    // partial`), held open: a dispatch that fails on its key search leaves a
    // detached stop, whose `rm -rf` takes the claim's `key` before its dir.
    // Between the two the job file names a dir without the key, which the
    // check must refuse; once the run is finished there is nothing to refuse.
    if !tmux_available() {
        eprintln!("skipping: tmux is not on PATH");
        return;
    }
    let _one_at_a_time = serial();
    let scenario = &ABANDONED_CLAIM;
    let find = {
        let fixture = Fixture::new(scenario, "stop-enum");
        let fault = Fault::new(&fixture.host, None, scenario.max_call);
        fixture.run(scenario, &fault);
        fault.finish().unwrap();
        // `<n> <call> <tool>`: the dispatch is the window's last call.
        let log = std::fs::read_to_string(fault.dir.join("log")).unwrap();
        log.lines()
            .filter_map(|line| line.strip_suffix(" 5 find"))
            .next_back()
            .expect("the dispatch searches the keys")
            .parse()
            .unwrap()
    };

    let fixture = Fixture::new(scenario, "stop-held");
    let (host, ids) = (&fixture.host, &fixture.ids);
    let held = scratch("fi-held-rm");
    // Outside the host's dir, so only the stop itself keeps the run open.
    write_exec(
        held.join("rm"),
        format!(
            "#!/bin/sh\n\
             for a; do case $a in */jobs/{ABANDONED}) ;; */jobs/*) if [ -f \"$a/key\" ]; then\n\
               /bin/rm -f \"$a/key\"; : > '{held}/'\"${{a##*/}}\"\n\
               i=0; while [ ! -e '{held}/go' ] && [ $i -lt 400 ]; do sleep 0.05; i=$((i + 1)); done\n\
             fi;; esac; done\n\
             exec '{rm}' \"$@\"\n",
            held = held.display(),
            rm = shims().join("rm").display(),
        ),
    )
    .unwrap();
    std::fs::set_permissions(held.join("rm"), std::fs::Permissions::from_mode(0o755)).unwrap();
    let path = format!("{}:{}", held.display(), host.path_env(Some(shims())));
    let fault = Fault::new(host, Some((find, "partial")), scenario.max_call);
    let args: Vec<&str> = fixture.args.iter().map(String::as_str).collect();
    let out = mule_on(&path, host, &fault, &args);
    assert!(!out.status.success(), "{}", stdout(&out));
    let named = std::fs::read_to_string(&ids[0]).expect("the lease named its claim");
    let named = named.trim();
    wait_until("the stop to take the key", 30, || held.join(named).exists());

    let early = (scenario.check)(host, ids, &out);
    std::fs::write(held.join("go"), "").unwrap();
    fault.finish().unwrap();
    assert!(fault.hit().contains("find partial"), "{}", fault.hit());

    let early = early.expect_err("a dir without its key, named by the job file");
    assert!(early.contains(named), "{early}");
    assert_eq!((scenario.check)(host, ids, &out), Ok(()));
    assert_eq!(keys(host), BTreeMap::new(), "the stop removed the claim");
    let _ = std::fs::remove_dir_all(&held);
}

#[test]
fn keyed_lease_of_a_live_claimers_claim() {
    // The claimer is alive (this test process): nothing proves the claim
    // abandoned, under any injection. The lease never rolls it back and
    // never dispatches; it holds the claim as unknown until killed.
    exercise(&Scenario {
        name: "lease-claim-alive",
        reads: false,
        baseline: |host, ids, _| {
            // Held as unknown (the harness checks it was still running):
            // the claim untouched, nothing started.
            let now = jobs(host);
            if now.len() != 1 || !now.contains(&ids[0]) {
                return Err(format!("jobs are {now:?}"));
            }
            match host.jobs().join(&ids[0]).join("cmd").exists() {
                true => Err("the live claim was started".into()),
                false => Ok(()),
            }
        },
        hold_for: Some(Duration::from_secs(30)),
        max_call: Some(3),
        setup: |h| {
            let me = mule::claimer::Claimer {
                pid: std::process::id(),
                host: here(),
                start: mule::claimer::start_time(std::process::id()).unwrap(),
            };
            common::local::claim_by(h, "0c1a1e", "mu.lease", &me);
            vec!["0c1a1e".into(), h.dir.join("w.job").display().to_string()]
        },
        verb: |ids| lease_verb(&ids[1]),
        check: |host, ids, _| {
            let now = jobs(host);
            if now.len() != 1 || !now.contains(&ids[0]) {
                return Err(format!("the live claim was replaced: jobs are {now:?}"));
            }
            if host.jobs().join(&ids[0]).join("cmd").exists() {
                return Err("the live claimer's job was started by another lease".into());
            }
            Ok(())
        },
    });
}

// -- a failed dispatch whose rollback cannot kill its session ------------------------

#[test]
fn a_failed_dispatch_keeps_its_key_while_its_session_will_not_die() {
    // Two faults, which the sweep never makes: the TUI `pipe-pane` fails,
    // and then so does the rollback's `kill-session`. The session may run,
    // so its dir -- the key with it -- must stay, `pending` and all: `poll`
    // says unknown, and the key's next `run` finds that job rather than
    // start a second.
    if !tmux_available() {
        eprintln!("skipping: tmux is not on PATH");
        return;
    }
    let _one_at_a_time = serial();
    let h = fault_host("fi-stuck-rollback");
    std::fs::create_dir_all(h.jobs()).unwrap();
    let bin = scratch("fi-stuck-rollback-shim");
    std::fs::write(
        bin.join("tmux"),
        format!(
            "#!/bin/sh\ncase \"$*\" in *pipe-pane\\ -O*|*kill-session*) echo 'tmux: Permission denied' >&2; exit 1;; esac\nexec '{}' \"$@\"\n",
            real("tmux")
        ),
    )
    .unwrap();
    std::fs::set_permissions(bin.join("tmux"), std::fs::Permissions::from_mode(0o755)).unwrap();

    let failed = h
        .command(&["run", "--quiet", "--tui", "--key", "mu.stuck", "true"])
        .env("PATH", h.path_env(Some(&bin)))
        .stdin(Stdio::null())
        .output()
        .unwrap();
    let made = jobs(&h);
    let mut problems = Vec::new();
    if failed.status.success() {
        problems.push(format!("the dispatch succeeded: {}", stdout(&failed)));
    }
    let id = made.iter().next().cloned().unwrap_or_default();
    if made.len() != 1 || key_of(&h, &id).as_deref() != Some("mu.stuck") {
        problems.push(format!("the job's dir and key went: jobs are {made:?}"));
    } else {
        if !h.jobs().join(&id).join("pending").exists() {
            problems.push("no pending marker".into());
        }
        let polled = h.mule(&["poll", &id, "--json"]);
        if !polled.status.success() || json(&polled).is_none_or(|v| v["state"] != "unknown") {
            problems.push(format!("poll: {}", stdout(&polled)));
        }
        let again = h.mule(&["run", "--quiet", "--key", "mu.stuck", "true"]);
        if jobs(&h).len() != 1 {
            problems.push(format!("a second job for the key: {:?}", jobs(&h)));
        }
        if !again.status.success() || stdout(&again) != id {
            problems.push(format!("the retry printed {}", stdout(&again)));
        }
    }
    let _ = h
        .tmux
        .command(&["kill-session", "-t", &format!("mule-{id}")])
        .status();
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

// -- the harness leaks no process (review of P7a, round 4) ---------------------------

/// Run `program` with a fault dir whose lock is held, remove the dir, and
/// return whether the program ended within 10s (killed if not).
fn ends_once_its_fault_dir_is_gone(program: &Path, args: &[&str]) -> bool {
    let fault = scratch("fault-gone");
    std::fs::create_dir(fault.join("lock")).unwrap();
    let mut child = Command::new(program)
        .args(args)
        .env("MULE_FAULT_DIR", &fault)
        .env("MULE_FAULT_CALL", "1")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        child.try_wait().unwrap().is_none(),
        "it waits while the lock is held"
    );
    // Rename first: the shim's `mkdir lock` loop can win the instant
    // `remove_dir_all` has emptied `lock` and recreate it before the dir
    // itself goes (ENOTEMPTY). Once renamed, `$F` no longer exists for it.
    let tomb = fault.with_extension("gone");
    std::fs::rename(&fault, &tomb).unwrap();
    std::fs::remove_dir_all(&tomb).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if child.try_wait().unwrap().is_some() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let _ = child.kill();
    let _ = child.wait();
    false
}

#[test]
fn a_shim_whose_fault_dir_is_gone_stops_waiting_for_its_lock() {
    // A detached `mule rm` outlived its run, whose `Fault` then removed the
    // dir: the shims' `while ! mkdir lock` spun on ENOENT forever (1,910
    // such loops found, the load behind `exec_tmux`'s 1s flake).
    if !tmux_available() {
        eprintln!("skipping: tmux is not on PATH");
        return;
    }
    let _one_at_a_time = serial();
    let h = fault_host("fi-gone-dir");
    assert!(
        ends_once_its_fault_dir_is_gone(&shims().join("ls"), &["/"]),
        "a tool shim spun on"
    );
    assert!(
        ends_once_its_fault_dir_is_gone(&h.dir.join("ssh"), &["shim", "true"]),
        "the ssh shim spun on"
    );
}

#[test]
fn a_failed_lease_leaves_no_process_behind() {
    // A keyed lease whose claim fails after its `mkdir` (here the claim
    // record's `mv`) spawns a detached `mule rm` of its id, which outlives
    // the lease. The run's `Fault` must reap it -- after it has removed the
    // claim -- and nothing of the run may survive the test.
    if !tmux_available() {
        eprintln!("skipping: tmux is not on PATH");
        return;
    }
    let _one_at_a_time = serial();
    let h = fault_host("fi-reap");
    std::fs::create_dir_all(h.jobs()).unwrap();
    let file = h.dir.join("w.job").display().to_string();
    let args = lease_verb(&file);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let n = {
        let fault = Fault::new(&h, None, Some(1));
        // Ends as soon as the window is passed; the limit is for a loaded
        // machine, where 2s once killed it short of its `mv`.
        let _ = mule_for(&h, &fault, &args, Duration::from_secs(30));
        fault.finish().unwrap();
        fault.log().iter().position(|tool| tool == "mv").unwrap() + 1
    };
    for id in jobs(&h) {
        let _ = std::fs::remove_dir_all(h.jobs().join(id));
    }
    let fault = Fault::new(&h, Some((n, "exit2")), None);
    let out = mule_with(&h, &fault, &args);
    assert!(!out.status.success(), "{}", stdout(&out));
    assert!(fault.hit().contains("mv"), "{}", fault.hit());
    drop(fault);
    assert!(
        jobs(&h).is_empty(),
        "the reaped `mule rm` ran to the end and removed the claim: {:?}",
        jobs(&h)
    );
}
