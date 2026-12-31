//! `mule forward` / `mule unforward`: unix-socket forwards over mule's master.
//!
//! A forward is a `direct-streamlocal` channel, not a session, so it rides the
//! master without touching the `MaxSessions` slot (measured during a held
//! session, three concurrent forwarded connections included). That is why
//! nothing here takes the ticket lock: every call is a [`MuxOp`], and
//! `Transport::mux_op` is the lock-free path.
//!
//! The reason this file is longer than "run `ssh -O forward`" is that OpenSSH's
//! answers cannot be trusted (SPEC § Leases, measured on a loopback capped
//! sshd):
//!
//! - an exit code from `-O forward` or `-O cancel` proves nothing (`cancel` of a
//!   forward that is gone prints `port not found` and exits 0);
//! - file existence proves nothing (`cancel` leaves the file; a dead master
//!   leaves it too);
//! - `connect(LOCAL)` succeeding proves a live listener, even before REMOTE
//!   exists, because REMOTE is resolved per connection;
//! - one LOCAL forwarded to two REMOTEs **wedges** the master's forward table:
//!   both listeners close, the table still lists one, and from then on `cancel`
//!   says `port not found` and `forward` exits 0 and binds nothing. Only a
//!   master restart recovers.
//!
//! So `forward` verifies by `connect`, and keeps a small record per LOCAL so a
//! changed REMOTE cancels the *old* spec first. OpenSSH has no `-O list`; the
//! record is forward state for the master mule owns, not a job index.
//!
//! The record only helps if nobody else changes the LOCAL between reading it
//! and writing it. Two concurrent `forward`s of one LOCAL to different REMOTEs
//! both passed the pre-cancel before either wrote a record, then both added
//! their forward: the wedge, made by mule itself (reproduced against a loopback
//! sshd: 5 of 40 racing pairs both exited 0, and all 40 left the master wedged).
//! So every mutation of one LOCAL -- `forward` and `unforward` -- runs under an
//! exclusive per-(master, LOCAL) file lock ([`lock_local`]). It is deliberately
//! *not* the session ticket lock: forwards are not sessions, and queueing them
//! behind a held session would break the property they exist for.
//!
//! The table is the master's, so the record and the lock are kept under its
//! control socket, not under the host's name. Two host entries that name one
//! socket share a master; with a record each, neither saw the other's
//! forward, which was the wedge again, and a rollback under one name cancelled
//! the listener the other had been told was up.
//!
//! One LOCAL is one socket, however it is spelled: `/d/x/../s` and `/d/s` share
//! the record and the lock ([`record_path`]). ssh still gets the caller's
//! spelling, for two reasons. The master matches a cancel by the string it was
//! given, so the record keeps that string. And a socket path has about 104
//! bytes on macOS, where the resolved `/private/var/...` is 8 longer than the
//! `/var/...` a caller made fit.

use std::fs::OpenOptions;
use std::io::{ErrorKind, Write};
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, bail};

use crate::config::Host;
use crate::errors::{MuleError, no_master};
use crate::transport::{MuxOp, Transport};

/// One `LOCAL:REMOTE` unix-socket pair.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Spec {
    pub local: PathBuf,
    pub remote: String,
}

impl Spec {
    /// Parse `LOCAL:REMOTE`.
    ///
    /// `:` is ssh's own separator in `-L`, and ssh has no escape for it, so a
    /// path containing one cannot be forwarded and is refused here rather than
    /// being silently split into a different pair. A newline would break the
    /// line-oriented record. LOCAL is made absolute: the master binds it, and
    /// resolves a relative path against *its* working directory, not ours.
    pub fn parse(spec: &str) -> Result<Self> {
        let (local, remote) = spec
            .split_once(':')
            .ok_or_else(|| anyhow!("expected LOCAL:REMOTE, got {spec:?}"))?;
        if local.is_empty() || remote.is_empty() {
            bail!("expected LOCAL:REMOTE, got {spec:?}");
        }
        if remote.contains(':') {
            bail!("a socket path cannot contain ':' (ssh splits -L on it): {spec:?}");
        }
        if spec.contains('\n') || spec.contains('\0') {
            bail!("a socket path cannot contain a newline or NUL: {spec:?}");
        }
        let local = Path::new(local);
        let local = if local.is_absolute() {
            local.to_path_buf()
        } else {
            std::env::current_dir()
                .context("cannot resolve a relative LOCAL")?
                .join(local)
        };
        Ok(Self {
            local,
            remote: remote.to_string(),
        })
    }

    /// Parse every spec of one invocation, refusing one LOCAL twice: that is
    /// the wedge, made by a single command line.
    pub fn parse_all(specs: &[String]) -> Result<Vec<Self>> {
        let mut out: Vec<Self> = Vec::new();
        for spec in specs {
            let spec = Self::parse(spec)?;
            if out.iter().any(|seen| same_socket(&seen.local, &spec.local)) {
                bail!(
                    "{} is forwarded twice; one LOCAL must never go to two REMOTEs \
                     (it wedges the master's forward table)",
                    spec.local.display()
                );
            }
            out.push(spec);
        }
        Ok(out)
    }

    fn mux(&self) -> (PathBuf, String) {
        (self.local.clone(), self.remote.clone())
    }

    /// Would cancelling this spec cancel `old`? The master compares the two
    /// strings byte for byte, and `Path`'s `==` does not: it takes `/d/./s`
    /// and `/d/s` for one path, and the forward under the other spelling then
    /// stayed in the table.
    fn cancels(&self, old: &Record) -> bool {
        old.remote == self.remote && old.local.as_os_str() == self.local.as_os_str()
    }
}

/// What `forward` remembers about a LOCAL, to make the wedge avoidable and
/// drift detectable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    /// As the master was given it: a cancel must repeat it to the byte.
    pub local: PathBuf,
    pub remote: String,
    /// The master that holds the forward. A replaced master has none of the
    /// old forwards, so a different pid means the record describes nothing.
    pub master_pid: Option<u32>,
    /// LOCAL's identity after binding: a changed inode means someone replaced
    /// the file and the listener is not ours.
    pub dev: u64,
    pub ino: u64,
    /// Which `forward` call wrote this, so that a rollback undoes only its
    /// own: the other fields can all repeat when another call forwards the
    /// same pair, as ext4 hands a freed inode straight back. `None` in the
    /// record of a mule from before this field.
    pub owner: Option<String>,
}

impl Record {
    fn render(&self) -> String {
        format!(
            "local={}\nremote={}\npid={}\ndev={}\nino={}\nowner={}\n",
            self.local.display(),
            self.remote,
            self.master_pid.map(|p| p.to_string()).unwrap_or_default(),
            self.dev,
            self.ino,
            self.owner.as_deref().unwrap_or_default()
        )
    }

    fn parse(text: &str) -> Option<Self> {
        // Not `lines()`: it takes a CR that ends a path for part of the line
        // ending, and the record then names another socket.
        let field = |key: &str| {
            text.split('\n')
                .find_map(|line| line.strip_prefix(key)?.strip_prefix('='))
        };
        Some(Self {
            local: PathBuf::from(field("local")?),
            remote: field("remote")?.to_string(),
            master_pid: field("pid")?.parse().ok(),
            dev: field("dev")?.parse().ok()?,
            ino: field("ino")?.parse().ok()?,
            owner: field("owner")
                .filter(|owner| !owner.is_empty())
                .map(str::to_string),
        })
    }
}

/// FNV-1a, 64 bit. Hand-rolled because the record name must be stable across
/// toolchains: `DefaultHasher` makes no such promise, and an unstable name
/// would orphan every record on a compiler upgrade. The plugin's instance id
/// uses it for the same reason.
#[doc(hidden)]
pub fn fnv1a(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// A name no other `forward` call, in this process or another, gives itself.
fn new_owner() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |time| time.as_nanos());
    format!(
        "{}-{nanos}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    )
}

/// Do two spellings name one socket? The directory is resolved, never the
/// last component: a symlink there is not the socket, and is refused later.
fn same_socket(a: &Path, b: &Path) -> bool {
    crate::lock::resolve_parent(a) == crate::lock::resolve_parent(b)
}

/// `~/.local/state/mule/sockets/<hash of the control socket>.forwards/<hash of
/// LOCAL>`: one for all the spellings of LOCAL, and for all the hosts that
/// share the master.
pub fn record_path(host: &Host, local: &Path) -> PathBuf {
    let dir = crate::lock::socket_state_path(&host.socket, "forwards")
        // No socket names no master, so nothing is shared.
        .unwrap_or_else(|| host_records(host));
    dir.join(hashed_name(&crate::lock::resolve_parent(local)))
}

/// Where a mule from before that kept every record of `host`.
fn host_records(host: &Host) -> PathBuf {
    crate::lock::state_dir().join("forwards").join(&host.name)
}

/// What an older mule recorded for LOCAL: under the host's name, by whatever
/// spelling it was given, so every record there is looked at. Read until the
/// next `forward`, since a live forward one alone names would otherwise wedge a
/// changed REMOTE.
fn legacy_records(host: &Host, local: &Path) -> Vec<(PathBuf, Record)> {
    let current = record_path(host, local);
    let Ok(entries) = std::fs::read_dir(host_records(host)) else {
        return Vec::new();
    };
    entries
        .filter_map(|entry| Some(entry.ok()?.path()))
        // Locks and temps have an extension. With no control socket the
        // current record is in this directory too.
        .filter(|path| path.extension().is_none() && *path != current)
        .filter_map(|path| read_file(&path, local).map(|record| (path, record)))
        .collect()
}

/// The record at `path`, if it is LOCAL's.
fn read_file(path: &Path, local: &Path) -> Option<Record> {
    let text = std::fs::read_to_string(path).ok()?;
    Record::parse(&text).filter(|record| same_socket(&record.local, local))
}

fn hashed_name(local: &Path) -> String {
    format!("{:016x}", fnv1a(local.as_os_str().as_encoded_bytes()))
}

pub fn read_record(host: &Host, local: &Path) -> Option<Record> {
    read_records(host, local).into_iter().next()
}

/// Every record of LOCAL, this version's first. An older mule still running
/// beside it can add one of its own later, and then either may name the forward
/// in the master's table: whoever replaces it must cancel them all.
fn read_records(host: &Host, local: &Path) -> Vec<Record> {
    READ_HOOK.with(|hook| {
        if let Some(hook) = hook.borrow().as_ref() {
            hook(host, local);
        }
    });
    let older = legacy_records(host, local);
    read_file(&record_path(host, local), local)
        .into_iter()
        .chain(older.into_iter().map(|(_, record)| record))
        .collect()
}

type Hook = Box<dyn Fn(&Host, &Path)>;

thread_local! {
    static READ_HOOK: std::cell::RefCell<Option<Hook>> = const { std::cell::RefCell::new(None) };
}

/// Test seam: run `hook` on every [`read_record`] made by *this thread*, until
/// the returned guard drops. It lets a layer-1 test ask "is the LOCAL's lock
/// held right now?" at the instant of the read (via [`try_lock_local`]), which
/// is the one thing a lock-before-read test must observe and which no sleep can
/// observe deterministically. Per thread, so parallel tests cannot see each
/// other's reads. Deliberately not `#[cfg(test)]`: integration tests are a
/// separate crate (same reason as `Fake`).
pub fn on_record_read(hook: impl Fn(&Host, &Path) + 'static) -> ReadHookGuard {
    READ_HOOK.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
    ReadHookGuard(())
}

/// Removes the [`on_record_read`] hook on drop.
pub struct ReadHookGuard(());

impl Drop for ReadHookGuard {
    fn drop(&mut self) {
        READ_HOOK.with(|slot| *slot.borrow_mut() = None);
    }
}

thread_local! {
    static CONTENDED_HOOK: std::cell::RefCell<Option<Hook>> = const { std::cell::RefCell::new(None) };
}

/// Test seam: run `hook` each time [`lock_local`] on *this thread* finds the
/// LOCAL's lock held by someone else, just before it blocks, until the guard
/// drops. Event order instead of a stopwatch: a test holds the lock until this
/// fires, so it never depends on how soon the second caller is scheduled.
pub fn on_lock_contended(hook: impl Fn(&Host, &Path) + 'static) -> ContendedHookGuard {
    CONTENDED_HOOK.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
    ContendedHookGuard(())
}

/// Removes the [`on_lock_contended`] hook on drop.
pub struct ContendedHookGuard(());

impl Drop for ContendedHookGuard {
    fn drop(&mut self) {
        CONTENDED_HOOK.with(|slot| *slot.borrow_mut() = None);
    }
}

fn write_record(host: &Host, record: &Record) -> Result<()> {
    let path = record_path(host, &record.local);
    let dir = path.parent().expect("record paths have a parent");
    std::fs::create_dir_all(dir)
        .with_context(|| format!("cannot create forward state {}", dir.display()))?;
    // Temp + rename, so a concurrent reader (the lease's drift check) never
    // sees half a record and mistakes it for "no record".
    let tmp = path.with_extension(format!("tmp{}", std::process::id()));
    let mut file = std::fs::File::create(&tmp)
        .with_context(|| format!("cannot write forward record {}", tmp.display()))?;
    file.write_all(record.render().as_bytes())?;
    file.sync_all()?;
    std::fs::rename(&tmp, &path)
        .with_context(|| format!("cannot write forward record {}", path.display()))?;
    delete_legacy(host, &record.local)
}

/// Delete what an older mule recorded for LOCAL.
fn delete_legacy(host: &Host, local: &Path) -> Result<()> {
    legacy_records(host, local)
        .iter()
        .try_for_each(|(path, _)| delete_file(path))
}

/// Delete the record. Already gone is success: that is what idempotent means.
fn delete_record(host: &Host, local: &Path) -> Result<()> {
    delete_legacy(host, local)?;
    delete_file(&record_path(host, local))
}

fn delete_file(path: &Path) -> Result<()> {
    match std::fs::remove_file(path) {
        Err(error) if error.kind() != ErrorKind::NotFound => {
            Err(error).with_context(|| format!("cannot delete forward record {}", path.display()))
        }
        _ => Ok(()),
    }
}

/// Exclusive hold on one LOCAL of one master; released on drop.
///
/// `flock` rather than a sentinel file: the kernel releases it when the holder
/// dies, so a `kill -9` mid-forward cannot leave a LOCAL locked forever. The
/// lock file itself is never deleted -- unlinking a flock file lets a second
/// caller lock a new inode while the first still holds the old one.
#[derive(Debug)]
pub struct LocalLock {
    /// Dropped last-taken first, so that a waiter let in by the one it queued
    /// on finds the other free too.
    _files: [std::fs::File; 2],
}

/// Block until this process holds the exclusive lock for `local` on `host`'s
/// master.
///
/// Two files, always in this order, as for the ticket lock
/// ([`crate::lock::with_host_lock`]): the one an older mule takes, by host
/// name and spelling, for as long as one may still be holding a lease; then the
/// master's own, which is what excludes everyone else.
///
/// Never a timeout, for the reason the ticket lock has none: the holder is
/// inside a few sub-second mux ops, and giving up would just run the race.
/// Different LOCALs hash to different files and never wait on one another.
pub fn lock_local(host: &Host, local: &Path) -> Result<LocalLock> {
    flock_local(host, local, true).map(|lock| lock.expect("a blocking lock is always taken"))
}

/// [`lock_local`] without waiting: `None` if someone else holds the lock. Used
/// by tests to observe whether a lock is held; production code never polls.
pub fn try_lock_local(host: &Host, local: &Path) -> Result<Option<LocalLock>> {
    flock_local(host, local, false)
}

fn flock_local(host: &Host, local: &Path, wait: bool) -> Result<Option<LocalLock>> {
    let older = host_records(host).join(hashed_name(local));
    let current = record_path(host, local);
    let Some(first) = flock_file(host, local, &older, wait)? else {
        return Ok(None);
    };
    // One file, with no control socket: a second handle on it would wait for
    // the first forever.
    let second = if older == current {
        first.try_clone().context("cannot hold forward lock")?
    } else {
        match flock_file(host, local, &current, wait)? {
            Some(file) => file,
            None => return Ok(None),
        }
    };
    Ok(Some(LocalLock {
        _files: [second, first],
    }))
}

/// Take the lock beside the record at `path`.
fn flock_file(host: &Host, local: &Path, path: &Path, wait: bool) -> Result<Option<std::fs::File>> {
    let path = path.with_extension("lock");
    let dir = path.parent().expect("lock paths have a parent");
    std::fs::create_dir_all(dir)
        .with_context(|| format!("cannot create forward state {}", dir.display()))?;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)
        .with_context(|| format!("cannot open forward lock {}", path.display()))?;
    // A blocking lock tries without waiting first, so that a held lock is a
    // fact the kernel reported, which [`on_lock_contended`] hands to a test:
    // "the second caller found it held" is what exclusion means, and no sleep
    // can observe it.
    let lock = |wait| {
        crate::lock::flock_exclusive(&file, wait)
            .with_context(|| format!("cannot lock forward state {}", path.display()))
    };
    if !lock(false)? {
        if !wait {
            return Ok(None);
        }
        CONTENDED_HOOK.with(|hook| {
            if let Some(hook) = hook.borrow().as_ref() {
                hook(host, local);
            }
        });
        lock(true)?;
    }
    Ok(Some(file))
}

/// The master pid from `-O check`'s `Master running (pid=N)`. ssh prints it on
/// stderr; reading both streams keeps this independent of that detail.
pub fn master_pid(stdout: &str, stderr: &str) -> Option<u32> {
    [stderr, stdout].iter().find_map(|text| {
        let rest = &text[text.find("pid=")? + 4..];
        let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
        digits.parse().ok()
    })
}

/// Ask the master for its pid. `None` when there is no master.
pub fn check_master(t: &dyn Transport, host: &Host) -> Option<Option<u32>> {
    let out = t.mux_op(host, MuxOp::Check).ok()?;
    (out.code == 0).then(|| master_pid(&out.text(), &out.stderr))
}

/// Does `connect(local)` succeed? The only proof of a live listener.
pub fn listening(local: &Path) -> bool {
    UnixStream::connect(local).is_ok()
}

/// Unlink LOCAL only if it is a socket; refuse anything else.
///
/// The master leaves a stale socket file behind after `cancel`, and a stale
/// file makes a master without `StreamLocalBindUnlink` fail the next forward
/// (measured: 255). A regular file or a directory at that path is somebody's
/// data, and deleting it would be mule's worst possible surprise.
fn unlink_socket(local: &Path) -> Result<()> {
    match std::fs::symlink_metadata(local) {
        Ok(meta) if meta.file_type().is_socket() => std::fs::remove_file(local)
            .with_context(|| format!("cannot remove stale socket {}", local.display())),
        Ok(_) => bail!(
            "{} exists and is not a socket; refusing to remove it",
            local.display()
        ),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error).with_context(|| format!("cannot stat {}", local.display())),
    }
}

/// LOCAL's dev+inode, for the record and the drift check.
pub fn identity(local: &Path) -> Option<(u64, u64)> {
    let meta = std::fs::symlink_metadata(local).ok()?;
    Some((meta.dev(), meta.ino()))
}

fn cancel(t: &dyn Transport, host: &Host, local: PathBuf, remote: String) {
    // The exit code proves nothing, so it is not read: a cancel of a forward
    // that is gone exits 0, and one that fails leaves nothing to act on.
    let _ = t.mux_op(host, MuxOp::CancelUnix(local, remote));
}

/// Forward each spec. See the module header for why each step exists.
///
/// Exit mapping (via the error type): no master and a wedged table are exit 3,
/// the hand-back code; anything else is exit 1, after cancelling the forwards
/// this call added.
pub fn forward(t: &dyn Transport, host: &Host, specs: &[Spec]) -> Result<()> {
    let pid = check_master(t, host).ok_or_else(|| no_master(host))?;

    let mut added: Vec<(&Spec, Record)> = Vec::new();
    for spec in specs {
        match forward_one(t, host, spec, pid) {
            Ok(record) => added.push((spec, record)),
            Err(error)
                if matches!(
                    error.downcast_ref::<MuleError>(),
                    Some(MuleError::ForwardWedged { .. })
                ) =>
            {
                return Err(error);
            }
            Err(error) => {
                // Only what this call added: the caller asked for the set, and
                // a half-applied set is harder to reason about than none.
                for (spec, record) in &added {
                    roll_back(t, host, spec, record);
                }
                return Err(error.context(format!(
                    "forwarding {}:{} failed",
                    spec.local.display(),
                    spec.remote
                )));
            }
        }
    }
    Ok(())
}

fn forward_one(t: &dyn Transport, host: &Host, spec: &Spec, pid: Option<u32>) -> Result<Record> {
    // Held from the record read to the record write: the whole sequence is one
    // transaction on this LOCAL. Dropped on every return path.
    let _lock = lock_local(host, &spec.local)?;
    // 1. Same LOCAL, different REMOTE or spelling, same master: the recorded
    //    forward is still in that master's table. Cancel it first or the new
    //    one wedges it.
    for old in read_records(host, &spec.local) {
        if !spec.cancels(&old) && old.master_pid.is_some() && old.master_pid == pid {
            cancel(t, host, old.local, old.remote);
        }
    }
    // 2. Clear an identical stale forward, so step 4 never doubles it.
    let (local, remote) = spec.mux();
    cancel(t, host, local.clone(), remote.clone());
    // 3. `cancel` leaves the file behind.
    unlink_socket(&spec.local)?;
    // 4.
    let out = t
        .mux_op(host, MuxOp::ForwardUnix(local, remote))
        .with_context(|| format!("asking the master to forward {}", spec.local.display()))?;
    if out.code != 0 {
        bail!(
            "the master refused the forward (exit {}): {}",
            out.code,
            out.stderr.trim()
        );
    }
    // 5. Exit 0 proved nothing; only a listener does.
    if !listening(&spec.local) {
        return Err(MuleError::ForwardWedged {
            host: host.name.clone(),
            local: spec.local.display().to_string(),
            exit: crate::errors::master_exit_command(host),
            open: crate::errors::master_command(host)
                .trim_start_matches("run: ")
                .to_string(),
        }
        .into());
    }
    // 6.
    let (dev, ino) = identity(&spec.local).context("the forward's socket vanished after bind")?;
    let record = Record {
        local: spec.local.clone(),
        remote: spec.remote.clone(),
        master_pid: pid,
        dev,
        ino,
        owner: Some(new_owner()),
    };
    write_record(host, &record).inspect_err(|_| {
        // The lock is already ours; `roll_back` would wait on it forever.
        let _ = undo(t, host, spec);
    })?;
    Ok(record)
}

/// Cancel, unlink and forget one spec; the caller holds the LOCAL's lock.
///
/// Idempotent: a missing socket, a missing record and a master that is gone are
/// all success. A *real* local failure is not, and the record is then kept: it
/// is the only trace that LOCAL is still ours to clean up.
fn undo(t: &dyn Transport, host: &Host, spec: &Spec) -> Result<()> {
    // The record may name a different pair than the one asked for: that
    // forward is still in the master's table, and unlinking LOCAL and deleting
    // the record would orphan it. The next forward of LOCAL would then add a
    // second REMOTE to the same LOCAL -- the wedge. Cancel it first, as
    // `forward_one` step 1 does. No master-pid check: `unforward` needs no
    // master, and a cancel the master does not know is `port not found`, exit
    // 0, harmless. Read under the caller's lock, like every record read.
    for old in read_records(host, &spec.local) {
        if !spec.cancels(&old) {
            cancel(t, host, old.local, old.remote);
        }
    }
    cancel(t, host, spec.local.clone(), spec.remote.clone());
    // Not `unlink_socket`: a non-socket here is not ours, and is left alone.
    match std::fs::symlink_metadata(&spec.local) {
        Ok(meta) if meta.file_type().is_socket() => match std::fs::remove_file(&spec.local) {
            Err(error) if error.kind() != ErrorKind::NotFound => {
                return Err(error)
                    .with_context(|| format!("cannot remove socket {}", spec.local.display()));
            }
            _ => {}
        },
        Ok(_) => {}
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => {
            return Err(error).with_context(|| format!("cannot stat {}", spec.local.display()));
        }
    }
    delete_record(host, &spec.local)
}

/// [`undo`] what this call added as `ours`, for a failed `forward`'s rollback:
/// it has no one to tell, and must not turn the original error into a
/// different one, so every failure is ignored.
///
/// Only while the record is still `ours`. The LOCAL's lock went when the
/// forward was made, and another call may have forwarded that LOCAL since and
/// told its caller so; undoing by LOCAL alone cancelled that call's listener.
fn roll_back(t: &dyn Transport, host: &Host, spec: &Spec, ours: &Record) {
    // Without the lock whose forward it is cannot be told: leave it.
    let Ok(_lock) = lock_local(host, &spec.local) else {
        return;
    };
    if read_record(host, &spec.local).as_ref() == Some(ours) {
        let _ = undo(t, host, spec);
    }
}

/// Undo each spec. Idempotent, and needs no master: `cancel` of a master that
/// is gone fails harmlessly, and the file and record are still ours to remove.
///
/// Every spec is attempted, then the failures are reported together: one
/// unwritable directory must not leave the other forwards in place. A real
/// local I/O failure is an error (exit 1) rather than a silent success that
/// leaves LOCAL behind.
pub fn unforward(t: &dyn Transport, host: &Host, specs: &[Spec]) -> Result<()> {
    let mut failures: Vec<String> = Vec::new();
    for spec in specs {
        let result = lock_local(host, &spec.local).and_then(|_lock| undo(t, host, spec));
        if let Err(error) = result {
            failures.push(format!("{error:#}"));
        }
    }
    match failures.len() {
        0 => Ok(()),
        _ => bail!("unforward failed: {}", failures.join("; ")),
    }
}
