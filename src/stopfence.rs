//! The stop fence: one generation number per job, in mule's LOCAL state.
//!
//! A lease's signal path hands the stop to a detached `mule rm --retry-for`,
//! which may outlive the pane by minutes while it waits for a master. If mu
//! reattaches a new carrier to the same job in that time (`run --lease
//! --attach`), the old child must not stop it. A cancel marker cannot say
//! that: removed by attach, it re-arms a sleeping old child; left in place, it
//! cancels the next carrier's stop of the same id. A generation can.
//!
//! - Each carrier **owns** one generation, fixed before it can own the job and
//!   never re-read at signal time: a lease reads it before its dispatch, an
//!   attach owns the number it bumped to. Its stop child is told exactly that
//!   (`--fence-gen`) and holds the fence's `flock` for each whole `rm`
//!   attempt. A different generation under the lock means the job was
//!   reattached: it stops nothing.
//! - Attach takes the same lock (waiting out an attempt in flight) and bumps
//!   the generation only once it has proven the job running. The attached
//!   carrier's own stop carries the bumped number, so the fence never disarms
//!   a future stop.
//! - The file is unlinked only after an `rm` proved the job gone. Unlinking a
//!   live flock file lets two holders in (the trap `forward.rs` notes), so it
//!   is never done while the job may run.
//!
//! Why owned rather than read when signalled (two executed repros): a dying
//! carrier's signal thread descheduled after its pane went could read the
//! generation an attach had just bumped to, and its child then matched and
//! killed the reattached job; and a read error there dropped `--fence-gen`
//! altogether, arming an unfenced stop that no bump could cancel.
//!
//! A job is a host and an id. An id alone is 24 bits drawn on each host, and
//! one fence per id let an attach on host B retire the pending stop of host
//! A's job of the same id, which then ran on with nobody told. The host is its
//! control socket: two config entries that name one socket share a master and
//! its jobs, and under a fence each, an attach through one left the stop of a
//! carrier through the other armed. It is its configured name too, which
//! `--host` hands the stop child: a config that moves a host to another socket
//! while a stop waits for the old one still names the same jobs. So a fence is
//! two files, locked in that order and bumped together, and the higher number
//! counts.
//!
//! A mule from before that fences by id alone, and its stop children run on
//! through an upgrade, knowing no other. So an attach takes that fence as well,
//! always last, making it if need be: a stop that starts while the job is
//! being probed must wait, and then find a generation that is not its own. That
//! may retire an older mule's stop on another host, as the older mule would
//! have. It never retires a newer one: see [`LEGACY_MARK`].

use std::fs::{File, OpenOptions};
use std::io::{ErrorKind, Read, Seek};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};

use crate::config::Host;
use crate::wrapper::JobId;

/// What ends a number this version writes in an older mule's fence, which
/// trims it on reading.
///
/// A carrier outlives an upgrade: the stop an older one spawns is then this
/// binary, told a generation the older mule bumped to, and the job has no fence
/// of its own. Reading 0 would stand that stop down with the job still running,
/// so a job without a fence takes the older one's number. But only a number an
/// older mule wrote: this version bumps the job's own fence with it, so a marked
/// number beside no own fence is about another host's job.
const LEGACY_MARK: char = '\n';

/// Where one job's fence lives.
#[derive(Debug, Clone)]
pub struct StopFence {
    /// The job's own, in lock order. Never empty.
    own: Vec<PathBuf>,
    /// The fence of a mule that kept one per id: see the module docs.
    legacy: Option<PathBuf>,
}

impl StopFence {
    /// The fence of `id` on `host` under [`StopFence::dir`].
    pub fn for_job(host: &Host, id: &JobId) -> Self {
        Self::in_dir(&Self::dir(), host, id)
    }

    /// `<state_dir>/stopping`: where every fence lives.
    pub fn dir() -> PathBuf {
        crate::lock::state_dir().join("stopping")
    }

    /// `sockets/<hash of the control socket>.<id>` and `<host>.<id>` under
    /// `dir`, so a caller that picks the id itself (the lease) can be pointed
    /// at a test directory.
    ///
    /// The id has a fixed width, so `<host>.<id>` splits one way only, and it
    /// is never the bare `<id>` of an older mule.
    pub fn in_dir(dir: &Path, host: &Host, id: &JobId) -> Self {
        let by_socket = crate::lock::socket_hash(&host.socket)
            .map(|hash| dir.join("sockets").join(format!("{hash}.{id}")));
        let by_name = dir.join(format!("{}.{id}", host.name));
        Self {
            own: by_socket.into_iter().chain([by_name]).collect(),
            legacy: Some(dir.join(id.as_str())),
        }
    }

    /// A fence at an explicit path, so a test can hold or bump the fence of a
    /// child it drives without mutating the environment of a threaded binary.
    #[doc(hidden)]
    pub fn at(path: impl Into<PathBuf>) -> Self {
        Self {
            own: vec![path.into()],
            legacy: None,
        }
    }

    /// The first of the fence's files.
    pub fn path(&self) -> &Path {
        &self.own[0]
    }

    /// Block until this process holds the fence. Never a timeout: the holder
    /// is an `rm` attempt or an attach, and giving up would just run the race.
    pub fn lock(&self) -> Result<FenceLock> {
        self.flock(true, false)
            .map(|lock| lock.expect("a blocking lock is always taken"))
    }

    /// [`StopFence::lock`] for an attach, which holds the older mule's fence
    /// too even if there was none: from before its probe until the job is its
    /// own, no stop of either kind may start an attempt.
    pub fn lock_for_attach(&self) -> Result<FenceLock> {
        self.flock(true, true)
            .map(|lock| lock.expect("a blocking lock is always taken"))
    }

    /// [`StopFence::lock`] without waiting: `None` while someone else holds it.
    /// For tests, which observe whether the fence is held.
    #[doc(hidden)]
    pub fn try_lock(&self) -> Result<Option<FenceLock>> {
        self.flock(false, false)
    }

    /// The generation without the lock. Missing is 0. A lease reads the
    /// generation it owns this way, before its dispatch: a locked read would
    /// create a fence file for every job, and nothing else can know a fresh
    /// id yet. Never call it from a signal path (see the module docs).
    ///
    /// Safe to read unlocked because a bump only ever lengthens or rewrites
    /// the digits in place (see [`FenceLock::bump`]).
    pub fn generation_unlocked(&self) -> Result<u64> {
        let own = self.own.iter().map(|path| Ok((read_path(path)?, &**path)));
        generation_of(own, || read_legacy(self.legacy.as_deref()))
    }

    fn flock(&self, wait: bool, make_legacy: bool) -> Result<Option<FenceLock>> {
        let mut own = Vec::new();
        for path in &self.own {
            let dir = path.parent().expect("fence paths have a parent");
            std::fs::create_dir_all(dir)
                .with_context(|| format!("cannot create stop fence directory {}", dir.display()))?;
            match open_locked(path, true, wait)? {
                Opened::Locked(file) => own.push(file),
                Opened::Missing | Opened::Busy => return Ok(None),
            }
        }
        // Last, always: an old mule takes only this one, so nobody holds it
        // while waiting for another.
        let legacy = match &self.legacy {
            Some(path) => match open_locked(path, make_legacy, wait)? {
                Opened::Missing => None,
                Opened::Busy => return Ok(None),
                Opened::Locked(file) => Some(file),
            },
            None => None,
        };
        Ok(Some(FenceLock {
            fence: self.clone(),
            own,
            legacy,
            before: None,
        }))
    }
}

enum Opened {
    Missing,
    Busy,
    Locked(File),
}

/// Open the fence at `path`, making it if `create`, and lock it.
fn open_locked(path: &Path, create: bool, wait: bool) -> Result<Opened> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(create)
        .truncate(false)
        .open(path);
    let file = match file {
        Err(error) if !create && error.kind() == ErrorKind::NotFound => {
            return Ok(Opened::Missing);
        }
        file => file.with_context(|| format!("cannot open stop fence {}", path.display()))?,
    };
    let taken = crate::lock::flock_exclusive(&file, wait)
        .with_context(|| format!("cannot lock stop fence {}", path.display()))?;
    Ok(if taken {
        Opened::Locked(file)
    } else {
        Opened::Busy
    })
}

/// The fence, held; released on drop (or by the kernel when the holder dies).
#[derive(Debug)]
pub struct FenceLock {
    fence: StopFence,
    /// One per path of `fence.own`.
    own: Vec<File>,
    /// The older mule's fence, held too if there is one.
    legacy: Option<File>,
    /// What each held file said before the last bump, in [`FenceLock::files`]
    /// order.
    before: Option<Vec<String>>,
}

impl FenceLock {
    pub fn generation(&self) -> Result<u64> {
        let own = self.own.iter().zip(&self.fence.own);
        let own = own.map(|(file, path)| Ok((read_held(file, path)?, &**path)));
        generation_of(own, || read_legacy(self.fence.legacy.as_deref()))
    }

    /// The held files, the older mule's first.
    fn files(&self) -> impl Iterator<Item = (&File, &Path)> {
        let own = self.fence.own.iter().map(PathBuf::as_path);
        let legacy = self.legacy.iter().zip(self.fence.legacy.as_deref());
        legacy.chain(self.own.iter().zip(own))
    }

    /// Advance the generation and return the new one.
    ///
    /// Rewritten in place, never by rename: a rename puts a new inode at the
    /// path, and a waiter blocked on the old one would then lock a file nobody
    /// else sees. The number only grows, so the new digits are never shorter
    /// than the old and an unlocked reader cannot see an empty file.
    ///
    /// The older mule's fence moves first: the job is not this carrier's until
    /// every stop that could end it stands down. A bump that fails halfway is
    /// taken back.
    pub fn bump(&mut self) -> Result<u64> {
        let next = self.generation()? + 1;
        if self.legacy.is_none()
            && let Some(path) = &self.fence.legacy
            && let Opened::Locked(file) = open_locked(path, true, true)?
        {
            self.legacy = Some(file);
        }
        let mut before = Vec::new();
        for (file, path) in self.files() {
            before.push(read_held(file, path)?);
        }
        let older = match (&self.legacy, &self.fence.legacy) {
            (Some(_), Some(path)) => Some(parse_generation(&before[0], path)?.unwrap_or(0) + 1),
            _ => None,
        };
        self.before = Some(before);
        let texts = older
            .map(|generation| format!("{generation}{LEGACY_MARK}"))
            .into_iter()
            .chain(self.own.iter().map(|_| next.to_string()));
        let written = self
            .files()
            .zip(texts)
            .try_for_each(|((file, path), text)| write_text(file, path, &text));
        if let Err(error) = written {
            self.take_back();
            return Err(error);
        }
        Ok(next)
    }

    /// Undo the last [`FenceLock::bump`], for a carrier that then failed to
    /// take the job: the stops it retired must still run. Only while the lock
    /// that made it is held, so nobody can have been told the number. Best
    /// effort, as the caller has its own error to report.
    pub fn take_back(&mut self) {
        let Some(before) = self.before.take() else {
            return;
        };
        for ((file, path), text) in self.files().zip(before) {
            let _ = write_text(file, path, &text);
        }
    }

    /// Remove the fence's files while still holding them. Only after an `rm`
    /// proved the job gone: a waiter on the old inode then probes Missing,
    /// which is harmless. An older mule's stays: it may fence another host's
    /// job.
    pub fn unlink(self) -> Result<()> {
        for path in &self.fence.own {
            match std::fs::remove_file(path) {
                Err(error) if error.kind() != ErrorKind::NotFound => {
                    return Err(error)
                        .with_context(|| format!("cannot remove stop fence {}", path.display()));
                }
                _ => {}
            }
        }
        Ok(())
    }
}

/// The highest number of the job's own files, given as text and path, else the
/// one an older mule left for the id, else 0.
fn generation_of<'a>(
    own: impl Iterator<Item = Result<(String, &'a Path)>>,
    legacy: impl FnOnce() -> Result<Option<u64>>,
) -> Result<u64> {
    let mut highest = None;
    for file in own {
        let (text, path) = file?;
        highest = highest.max(parse_generation(&text, path)?);
    }
    Ok(match highest {
        Some(generation) => generation,
        None => legacy()?.unwrap_or(0),
    })
}

/// The number an older mule wrote in its fence at `path`: none that this
/// version did ([`LEGACY_MARK`]).
fn read_legacy(path: Option<&Path>) -> Result<Option<u64>> {
    let Some(path) = path else { return Ok(None) };
    let text = read_path(path)?;
    if text.ends_with(LEGACY_MARK) {
        return Ok(None);
    }
    parse_generation(&text, path)
}

fn write_text(file: &File, path: &Path, text: &str) -> Result<()> {
    (|| -> std::io::Result<()> {
        file.write_all_at(text.as_bytes(), 0)?;
        file.set_len(text.len() as u64)?;
        file.sync_data()
    })()
    .with_context(|| format!("cannot write stop fence {}", path.display()))
}

/// What a held fence says, from the start whatever the cursor: a held lock
/// reads, bumps (positioned writes), and may read again.
fn read_held(mut file: &File, path: &Path) -> Result<String> {
    let mut text = String::new();
    file.rewind()
        .and_then(|()| file.read_to_string(&mut text))
        .with_context(|| format!("cannot read stop fence {}", path.display()))?;
    Ok(text)
}

/// What the fence at `path` says: nothing, if there is none.
fn read_path(path: &Path) -> Result<String> {
    match std::fs::read_to_string(path) {
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(String::new()),
        text => text.with_context(|| format!("cannot read stop fence {}", path.display())),
    }
}

/// `None` for an empty fence, as one only ever locked is.
fn parse_generation(text: &str, path: &Path) -> Result<Option<u64>> {
    let text = text.trim();
    if text.is_empty() {
        return Ok(None);
    }
    text.parse()
        .map(Some)
        .with_context(|| format!("invalid stop fence {}: {text:?}", path.display()))
}
