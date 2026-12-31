//! Fair, per-host serialization for access to mule's private ssh channel.

use std::fs::{self, File, OpenOptions};
use std::io::ErrorKind;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};

use crate::config::Host;

/// How often a waiter re-checks whether its ticket is being served.
///
/// This is added to *every* handoff, so it is a direct tax on the whole queue,
/// not just on one waiter. Measured with 4 callers x 5 rounds x 50ms of work
/// (1s of serialised work, so a perfectly fair queue peaks near 200ms):
///
/// | poll | p50 | worst observed |
/// | --- | --- | --- |
/// | 20ms | ~275ms | **443ms**, and it flaked a 600ms bound 1 run in 15 |
/// | 5ms | ~237ms | 261ms across 6 runs |
///
/// 5ms costs a few more syscalls on a critical section that is sub-second by
/// construction, and buys back most of the granularity overhead.
///
/// Only the next caller in line needs it: see [`poll_delay`].
const POLL_INTERVAL: Duration = Duration::from_millis(5);

/// The longest a waiter sleeps between checks, however deep in the queue.
const MAX_POLL_INTERVAL: Duration = Duration::from_millis(250);

/// How long a waiter with `ahead` tickets before its own sleeps.
///
/// [`POLL_INTERVAL`] per ticket ahead, so the next in line still polls every
/// 5ms and a handoff costs what it did. Deeper waiters cannot be served yet,
/// and 50 of them polling every 5ms kept a core busy. A waiter oversleeps its
/// turn only if the calls ahead average under 5ms each, less than one ssh
/// takes, or were abandoned; the cap bounds that case.
fn poll_delay(ahead: u64) -> Duration {
    let steps = u32::try_from(ahead.max(1)).unwrap_or(u32::MAX);
    POLL_INTERVAL.saturating_mul(steps).min(MAX_POLL_INTERVAL)
}

/// How long to wait before telling the user the queue is not dead.
///
/// Never a timeout: aborting would reintroduce the failure the ticket lock
/// exists to remove.
const WARN_AFTER: Duration = Duration::from_secs(5);

/// Suppresses the "waiting for lock ticket" notice, process-wide.
///
/// `mule exec` stands in for `ssh host cmd`, whose caller parses stderr and
/// reads the command's own first line as the reason (SPEC § exec). A lock-wait
/// notice is mule talking, not the command, so exec turns it off. A process
/// flag rather than an argument because the notice is printed deep inside
/// `Transport::run`, which every verb reaches through the same provided method.
static QUIET: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

pub fn set_quiet(quiet: bool) {
    QUIET.store(quiet, std::sync::atomic::Ordering::Relaxed);
}

/// `~/.local/state/mule` (or under `$XDG_STATE_HOME`): mule's local state root.
///
/// Holds the ticket locks and the forward records; never a job index.
pub fn state_dir() -> PathBuf {
    let state = std::env::var_os("XDG_STATE_HOME")
        .map(PathBuf::from)
        .or_else(|| directories::BaseDirs::new().map(|dirs| dirs.home_dir().join(".local/state")))
        .unwrap_or_else(|| PathBuf::from(".local/state"));
    state.join("mule")
}

/// The state directory for one host's ticket lock.
pub fn lock_path(host: &str) -> PathBuf {
    state_dir().join(format!("{host}.lock"))
}

/// Run `f` while holding the fair lock for `host`.
pub fn with_lock<T>(host: &str, f: impl FnOnce() -> T) -> Result<T> {
    with_lock_at(&lock_path(host), f)
}

/// Run `f` while holding everything that serialises `host`'s session channel:
/// the ticket lock of its name, then that of its control socket.
///
/// The socket is the resource: two host entries that name one share a master
/// and its one session, and under a lock per name alone both ran at once. The
/// name's lock stays because an older mule takes only that one, and the two
/// must still exclude each other while a long-lived old process runs. Always
/// name before socket, so two callers can never hold one each and wait. FIFO
/// holds per name, and between names for the callers at the head of theirs.
pub fn with_host_lock<T>(host: &Host, f: impl FnOnce() -> T) -> Result<T> {
    with_host_lock_by(host, None, f).map(|done| done.expect("no deadline, so a turn"))
}

/// [`with_host_lock`], given up at `deadline`: `None` if the turn had not come
/// by then, and `f` never ran.
pub(crate) fn with_host_lock_by<T>(
    host: &Host,
    deadline: Option<Instant>,
    f: impl FnOnce() -> T,
) -> Result<Option<T>> {
    let done = with_lock_by(&lock_path(&host.name), deadline, || match socket_lock_path(
        &host.socket,
    ) {
        Some(path) => with_lock_by(&path, deadline, f),
        None => Ok(Some(f())),
    })?;
    done.unwrap_or(Ok(None))
}

/// The ticket lock of one control socket, `sockets/<hash>.lock`: hashed,
/// because a path is not a file name. `None` for the empty path, which names
/// no socket and so nothing two hosts could share.
pub fn socket_lock_path(socket: &Path) -> Option<PathBuf> {
    socket_state_path(socket, "lock")
}

/// `sockets/<hash>.<kind>`: where state that belongs to a master, not to a
/// host entry, is kept.
pub(crate) fn socket_state_path(socket: &Path, kind: &str) -> Option<PathBuf> {
    let hash = socket_hash(socket)?;
    Some(state_dir().join("sockets").join(format!("{hash}.{kind}")))
}

/// The hash a control socket's state is filed under, however its config entry
/// spells it; `None` for the empty path.
pub(crate) fn socket_hash(socket: &Path) -> Option<String> {
    if socket.as_os_str().is_empty() {
        return None;
    }
    let hash = crate::forward::fnv1a(resolve_socket(socket).as_os_str().as_encoded_bytes());
    Some(format!("{hash:016x}"))
}

/// The one name of a control socket, however its config entry spells it, and
/// whether or not a master has it bound: a symlink to a socket that is not
/// there yet is followed by hand, so that it does not change its name, and
/// with it its locks, when the master comes up.
pub(crate) fn resolve_socket(socket: &Path) -> PathBuf {
    if let Ok(path) = fs::canonicalize(socket) {
        return path;
    }
    let mut path = socket.to_path_buf();
    // As many links as Linux follows. A loop names no socket at all.
    for _ in 0..40 {
        match (fs::read_link(&path), path.parent()) {
            (Ok(target), Some(dir)) => path = dir.join(target),
            _ => break,
        }
    }
    resolve_parent(&path)
}

/// `path` with its directory made canonical and its last component as it is:
/// one name for a socket that need not exist, whatever `..`, `.` or symlinked
/// directory led to it. A directory that does not exist either is resolved as
/// far as it does, so removing it does not change the answer.
pub(crate) fn resolve_parent(path: &Path) -> PathBuf {
    let path = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    path.ancestors()
        .skip(1)
        .find_map(|dir| {
            let rest = path.strip_prefix(dir).ok()?;
            Some(fs::canonicalize(dir).ok()?.join(rest))
        })
        .unwrap_or(path)
}

/// [`with_lock`] on an explicit lock directory.
///
/// Exposed so a test can hold or queue on the ticket of a mule process it
/// spawned: that process's `$XDG_STATE_HOME` is not this one's, and mutating
/// the environment of a multi-threaded test binary is a race.
#[doc(hidden)]
pub fn with_lock_at<T>(path: &Path, f: impl FnOnce() -> T) -> Result<T> {
    with_lock_by(path, None, f).map(|done| done.expect("no deadline, so a turn"))
}

fn with_lock_by<T>(
    path: &Path,
    deadline: Option<Instant>,
    f: impl FnOnce() -> T,
) -> Result<Option<T>> {
    fs::create_dir_all(path)
        .with_context(|| format!("cannot create lock directory {}", path.display()))?;

    let ticket = with_counter_lock(path, || {
        let next = read_counters(path)?.next;
        publish(path, "next", next + 1)?;
        // Record that a live process is waiting on this ticket. Without it, a
        // caller that dies *before* its turn arrives leaves a gap nothing can
        // detect: `serving` reaches its number, no `holder` was ever written,
        // and every later caller queues behind a ticket that will never be
        // claimed. Reproduced -- it wedged the host indefinitely.
        publish(path, &waiter_name(next), std::process::id())
            .context("cannot record lock waiter")?;
        Ok(next)
    })?;

    if !wait_for_turn(path, ticket, deadline)? {
        return Ok(None);
    }
    let guard = HeldLock {
        path: path.to_path_buf(),
    };
    let result = f();
    drop(guard);
    Ok(Some(result))
}

fn waiter_name(ticket: u64) -> String {
    format!("waiter.{ticket}")
}

fn waiter_file(path: &Path, ticket: u64) -> PathBuf {
    path.join(waiter_name(ticket))
}

/// What one look at the queue finds for a ticket.
enum Turn {
    Ours,
    GivenUp,
    /// This many tickets are ahead.
    Behind(u64),
}

/// Wait until `ticket` is served: true, and this process is the holder. False
/// if that had not happened by `deadline`, and the ticket is given up.
fn wait_for_turn(path: &Path, ticket: u64, deadline: Option<Instant>) -> Result<bool> {
    let started = Instant::now();
    let mut warned = false;

    loop {
        let turn = with_counter_lock(path, || {
            let read = read_counters(path)?.serving;
            // Step over every consecutive dead ticket in this one pass, not
            // one per poll: after a SIGKILL storm `serving` can trail by
            // hundreds of abandoned tickets, and one step per 5ms poll made
            // the next caller sleep through all of them (400 measured at
            // 3.96s; the storm test's 10s recovery bound flaked under load).
            let mut serving = read;
            while serving < ticket && ticket_is_abandoned(path, serving)? {
                serving += 1;
            }
            if serving != read {
                publish(path, "serving", serving)?;
            }
            if serving == ticket {
                publish(path, "holder", std::process::id()).context("cannot record lock holder")?;
                // Our turn: we are the holder now, not a waiter.
                fs::remove_file(waiter_file(path, ticket)).ok();
                return Ok(Turn::Ours);
            }
            if deadline.is_some_and(|by| Instant::now() >= by) {
                // A ticket with no waiter is abandoned, and stepped over when
                // its turn comes. Removed under the counter lock, so nobody
                // can be serving it now.
                fs::remove_file(waiter_file(path, ticket))
                    .context("cannot give up a lock ticket")?;
                return Ok(Turn::GivenUp);
            }
            Ok(Turn::Behind(ticket.saturating_sub(serving)))
        })?;

        let ahead = match turn {
            Turn::Ours => return Ok(true),
            Turn::GivenUp => return Ok(false),
            Turn::Behind(ahead) => ahead,
        };

        if !warned
            && started.elapsed() >= WARN_AFTER
            && !QUIET.load(std::sync::atomic::Ordering::Relaxed)
        {
            // Outside the counter lock, so only a hint: a publication is a
            // rename, so this sees an old or a new value, never a torn one.
            let serving = read_parsed::<u64>(&path.join("serving"))
                .ok()
                .flatten()
                .unwrap_or(ticket);
            let holder = read_parsed::<u32>(&path.join("holder")).ok().flatten();
            eprintln!(
                "mule: waiting for lock ticket {ticket} ({} ahead, holder pid {})",
                ticket.saturating_sub(serving),
                holder.map_or_else(|| "unknown".into(), |pid| pid.to_string())
            );
            warned = true;
        }
        let left = deadline.map_or(MAX_POLL_INTERVAL, |by| {
            by.saturating_duration_since(Instant::now())
        });
        thread::sleep(poll_delay(ahead).min(left));
    }
}

/// Whether no live process owns ticket `serving`, removing what it left behind.
/// Call inside the counter lock.
fn ticket_is_abandoned(path: &Path, serving: u64) -> Result<bool> {
    match process(&path.join("holder"))? {
        // A holder that died mid-work, or whose pid never made it to disk.
        Process::Dead => {
            fs::remove_file(path.join("holder")).ok();
            Ok(true)
        }
        Process::Live => Ok(false),
        // Nobody holds the lock, so whoever owns `serving` is either waiting
        // for it or gone. Deciding by pid rather than by a timeout keeps this
        // deterministic: a live waiter writes `holder` inside the same counter
        // lock the caller is inside now, so it cannot be mid-claim here.
        Process::Missing => {
            let waiter = waiter_file(path, serving);
            // No waiter file (handed out, then lost), a dead pid, or a torn
            // file: no live process holds this ticket.
            if process(&waiter)? == Process::Live {
                return Ok(false);
            }
            fs::remove_file(&waiter).ok();
            Ok(true)
        }
    }
}

struct HeldLock {
    path: PathBuf,
}

impl Drop for HeldLock {
    fn drop(&mut self) {
        let result = with_counter_lock(&self.path, || {
            let serving = read_counters(&self.path)?.serving;
            fs::remove_file(self.path.join("holder")).ok();
            publish(&self.path, "serving", serving + 1)
        });
        if let Err(error) = result {
            eprintln!("mule: could not release lock: {error:#}");
        }
    }
}

fn with_counter_lock<T>(path: &Path, f: impl FnOnce() -> Result<T>) -> Result<T> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path.join("counter.lock"))
        .context("cannot open counter lock")?;
    // The OS releases flock when a process dies. This avoids a stale sentinel,
    // while keeping the ticket read-modify-write atomic.
    flock_exclusive(&file, true).context("cannot acquire counter lock")?;
    let result = f();
    drop(file);
    result
}

/// Take an exclusive `flock(2)` on `file`, retrying on EINTR. `Ok(false)` only
/// when `wait` is false and another open file description holds it. The lock
/// is per open file description, so two threads of one process exclude each
/// other too.
pub(crate) fn flock_exclusive(file: &File, wait: bool) -> std::io::Result<bool> {
    let operation = if wait {
        libc::LOCK_EX
    } else {
        libc::LOCK_EX | libc::LOCK_NB
    };
    loop {
        // SAFETY: `file` owns a valid fd for the duration of the call.
        if unsafe { libc::flock(file.as_raw_fd(), operation) } == 0 {
            return Ok(true);
        }
        let error = std::io::Error::last_os_error();
        match error.kind() {
            ErrorKind::Interrupted => {}
            ErrorKind::WouldBlock if !wait => return Ok(false),
            _ => return Err(error),
        }
    }
}

/// The temp file every publication is written to before its rename.
///
/// One fixed name, because every publication happens inside the counter lock:
/// there is never a second writer to collide with, and a writer SIGKILLed
/// mid-write leaves one stale temp that the next publication truncates, rather
/// than one per death.
const PUBLISH_TMP: &str = "publish.tmp";

/// Replace lock file `name` with `value`, atomically. Call inside the counter lock.
///
/// `fs::write` truncates and then writes, so a mule SIGKILLed between the two
/// left a 0-byte `holder`, `waiter.N`, `next` or `serving` (measured on APFS),
/// and every later locked call on the host failed on it until a human deleted
/// the file: 1 close in 9 smoke runs, and 12 of 12 SIGKILL-storm trials within
/// 7-252 rounds. A rename publishes all of the value or none of it.
///
/// No fsync, deliberately. Atomicity against a dead *process* needs only the
/// rename; an fsync buys durability across power loss, which this state does
/// not need: after a reboot every recorded pid is dead, and a file a crash
/// left empty or torn reads as dead or is rebuilt (see [`read_parsed`],
/// [`read_counters`]). It cost every mule ssh inside the counter flock: plain
/// `fsync(2)` took an uncontended locked call from 9ms to 14ms, and
/// `File::sync_all` (`F_FULLFSYNC` on macOS) to 37ms.
fn publish(path: &Path, name: &str, value: impl std::fmt::Display) -> Result<()> {
    use std::io::Write;

    let tmp = path.join(PUBLISH_TMP);
    let target = path.join(name);
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&tmp)
        .with_context(|| format!("cannot write {}", tmp.display()))?;
    writeln!(file, "{value}").with_context(|| format!("cannot write {}", tmp.display()))?;
    drop(file);
    fs::rename(&tmp, &target).with_context(|| format!("cannot write {}", target.display()))
}

/// A lock file's value: `Ok(None)` when it is missing, empty or unparsable.
///
/// Empty or unparsable means torn: a writer died mid-write. Since publication
/// is a rename, only an older mule can have left one, and it heals here.
/// Reading it as absent is safe inside the counter lock because every writer
/// holds that lock too, so no *live* writer can be mid-publication when this
/// looks.
fn read_parsed<T: std::str::FromStr>(path: &Path) -> Result<Option<T>> {
    match fs::read_to_string(path) {
        Ok(value) => Ok(value.trim().parse().ok()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error).with_context(|| format!("cannot read {}", path.display())),
    }
}

/// What a `holder` or `waiter.N` file says about its process.
#[derive(Debug, PartialEq, Eq)]
enum Process {
    /// No file.
    Missing,
    Live,
    /// A pid that is gone, or a torn file: either way no live process.
    Dead,
}

fn process(path: &Path) -> Result<Process> {
    if !path.exists() {
        return Ok(Process::Missing);
    }
    Ok(match read_parsed::<u32>(path)? {
        Some(pid) if pid_is_alive(pid) => Process::Live,
        // Missing between `exists` and the read is impossible: every remover
        // holds the counter lock, as the caller does.
        _ => Process::Dead,
    })
}

struct Counters {
    next: u64,
    serving: u64,
}

/// Read `next` and `serving`, rebuilding either one that is missing or torn.
/// Call inside the counter lock.
///
/// Neither may default to 0. A `next` of 0 re-issues tickets that are still
/// out, and a `serving` read too high grants a ticket while its predecessor
/// still holds the lock: both are two holders. A `serving` read too low only
/// costs one step-over pass, which clears every dead ticket at once. So each
/// is rebuilt from what the directory proves:
///
/// - `next` is past every ticket on disk: `max(waiter.N + 1, serving + 1 if a
///   holder file exists, else serving)`. Re-issuing a dead ticket's number is
///   harmless; only a live one matters, and a live ticket has a waiter file or
///   is the holder's, which is `serving`. With `serving` torn too, a live
///   holder still means `next` is at least 1: its ticket is below `next`.
/// - `serving` is the lowest live ticket -- the lowest live waiter, or `next`
///   if there is none -- minus one while a live holder still has the lock. The
///   holder's own ticket is not on disk, but it is below every live waiter, so
///   its release (`serving + 1`) is what grants the next one.
///
/// The rebuilt value is published, so the next reader finds a whole file. This
/// always recovers; no torn counter needs a human.
fn read_counters(path: &Path) -> Result<Counters> {
    let next = read_parsed::<u64>(&path.join("next"))?;
    let serving = read_parsed::<u64>(&path.join("serving"))?;
    if let (Some(next), Some(serving)) = (next, serving) {
        return Ok(Counters { next, serving });
    }

    let holder = process(&path.join("holder"))?;
    let mut waiters = Vec::new();
    for entry in fs::read_dir(path)
        .with_context(|| format!("cannot read lock directory {}", path.display()))?
    {
        let entry =
            entry.with_context(|| format!("cannot read lock directory {}", path.display()))?;
        if let Some(ticket) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.strip_prefix("waiter."))
            .and_then(|ticket| ticket.parse::<u64>().ok())
        {
            waiters.push((ticket, process(&entry.path())? == Process::Live));
        }
    }

    let next = match next {
        Some(next) => next,
        None => {
            let past_holder = serving.map_or(0, |s| s + u64::from(holder != Process::Missing));
            let rebuilt = waiters
                .iter()
                .map(|&(ticket, _)| ticket + 1)
                .fold(past_holder, u64::max)
                // A live holder's ticket is below `next`, so `next` is at least 1.
                .max(u64::from(holder == Process::Live));
            publish(path, "next", rebuilt)?;
            rebuilt
        }
    };
    let serving = match serving {
        Some(serving) => serving,
        None => {
            let lowest = waiters
                .iter()
                .filter(|&&(_, live)| live)
                .map(|&(ticket, _)| ticket)
                .fold(next, u64::min);
            let rebuilt = if holder == Process::Live {
                lowest.saturating_sub(1)
            } else {
                lowest
            };
            publish(path, "serving", rebuilt)?;
            rebuilt
        }
    };
    Ok(Counters { next, serving })
}

fn pid_is_alive(pid: u32) -> bool {
    let Ok(pid) = libc::pid_t::try_from(pid) else {
        return false;
    };
    // Signal 0 performs the existence/permission check without sending a signal.
    if unsafe { libc::kill(pid, 0) } == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn poll_delay_grows_with_the_queue_between_its_bounds() {
        let ms = |ahead| poll_delay(ahead).as_millis();
        // Never 0: a waiter that sees nobody ahead must not spin.
        assert_eq!(ms(0), 5);
        // Next in line: the handoff latency the 5ms poll was measured for.
        assert_eq!(ms(1), 5);
        assert_eq!(ms(2), 10);
        assert_eq!(ms(49), 245);
        assert_eq!(ms(50), 250);
        assert_eq!(ms(51), 250);
        assert_eq!(ms(u64::MAX), 250);
    }
}
