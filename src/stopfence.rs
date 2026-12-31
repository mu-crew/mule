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
//! A's job of the same id, which then ran on with nobody told.
//!
//! A mule from before that fences by id alone, and its stop children run on
//! through an upgrade. So while a fence of that kind exists it is locked and
//! bumped along with the job's own, always after it: an old child knows no
//! other, and killed the job an attach had just taken over. That attach may
//! then retire an old child's stop on another host, as the old mule would
//! have; no newer child ever reads it once its own fence has a generation.

use std::fs::{File, OpenOptions};
use std::io::{ErrorKind, Read};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};

use crate::wrapper::JobId;

/// Where one job's fence lives.
#[derive(Debug, Clone)]
pub struct StopFence {
    path: PathBuf,
    /// Where a mule before host-scoped fences kept this id's generation, read
    /// while `path` has none. A carrier outlives an upgrade: the stop it
    /// spawns is then this binary, told a generation the old one bumped to,
    /// and reading 0 instead would stand it down with the job still running.
    /// Or that stop is still the old binary's, which looks nowhere else: see
    /// [`FenceLock::bump`]. Never created here.
    legacy: Option<PathBuf>,
}

impl StopFence {
    /// `<state_dir>/stopping/<host>.<id>`.
    pub fn for_job(host: &str, id: &JobId) -> Self {
        Self::in_dir(&Self::dir(), host, id)
    }

    /// `<state_dir>/stopping`: where every fence lives.
    pub fn dir() -> PathBuf {
        crate::lock::state_dir().join("stopping")
    }

    /// The fence of `id` on `host` under `dir`, so a caller that picks the id
    /// itself (the lease) can be pointed at a test directory.
    ///
    /// `host` is the configured name, which `--host` hands the stop child too.
    /// Not the control socket: how that resolves can change while the master
    /// is down, which is just when a stop child waits. The id has a fixed
    /// width, so `<host>.<id>` splits one way only, and it is never the bare
    /// `<id>` of an older mule.
    pub fn in_dir(dir: &Path, host: &str, id: &JobId) -> Self {
        Self {
            path: dir.join(format!("{host}.{id}")),
            legacy: Some(dir.join(id.as_str())),
        }
    }

    /// A fence at an explicit path, so a test can hold or bump the fence of a
    /// child it drives without mutating the environment of a threaded binary.
    #[doc(hidden)]
    pub fn at(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            legacy: None,
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Block until this process holds the fence. Never a timeout: the holder
    /// is an `rm` attempt or an attach, and giving up would just run the race.
    pub fn lock(&self) -> Result<FenceLock> {
        self.flock(true)
            .map(|lock| lock.expect("a blocking lock is always taken"))
    }

    /// [`StopFence::lock`] without waiting: `None` while someone else holds it.
    /// For tests, which observe whether the fence is held.
    #[doc(hidden)]
    pub fn try_lock(&self) -> Result<Option<FenceLock>> {
        self.flock(false)
    }

    /// The generation without the lock. Missing is 0. A lease reads the
    /// generation it owns this way, before its dispatch: a locked read would
    /// create a fence file for every job, and nothing else can know a fresh
    /// id yet. Never call it from a signal path (see the module docs).
    ///
    /// Safe to read unlocked because a bump only ever lengthens or rewrites
    /// the digits in place (see [`FenceLock::bump`]).
    pub fn generation_unlocked(&self) -> Result<u64> {
        let own = read_fence_at(&self.path)?;
        settle_generation(own, self.legacy.as_deref())
    }

    fn flock(&self, wait: bool) -> Result<Option<FenceLock>> {
        let dir = self.path.parent().expect("fence paths have a parent");
        std::fs::create_dir_all(dir)
            .with_context(|| format!("cannot create stop fence directory {}", dir.display()))?;
        let Some(file) = open_locked(&self.path, true, wait)?.taken() else {
            return Ok(None);
        };
        // Second, always: an old mule takes only this one, so nobody holds it
        // while waiting for the first.
        let legacy = match &self.legacy {
            Some(path) => match open_locked(path, false, wait)? {
                Opened::Missing => None,
                Opened::Busy => return Ok(None),
                Opened::Locked(file) => Some(file),
            },
            None => None,
        };
        Ok(Some(FenceLock {
            file,
            path: self.path.clone(),
            legacy_file: legacy,
            legacy: self.legacy.clone(),
        }))
    }
}

enum Opened {
    Missing,
    Busy,
    Locked(File),
}

impl Opened {
    fn taken(self) -> Option<File> {
        match self {
            Self::Locked(file) => Some(file),
            Self::Missing | Self::Busy => None,
        }
    }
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
    file: File,
    path: PathBuf,
    /// The older mule's fence, held too if there was one.
    legacy_file: Option<File>,
    legacy: Option<PathBuf>,
}

impl FenceLock {
    pub fn generation(&mut self) -> Result<u64> {
        let own = read_generation(&mut self.file, &self.path)?;
        settle_generation(own, self.legacy.as_deref())
    }

    /// Advance the generation and return the new one.
    ///
    /// Rewritten in place, never by rename: a rename puts a new inode at the
    /// path, and a waiter blocked on the old one would then lock a file nobody
    /// else sees. The number only grows, so the new digits are never shorter
    /// than the old and an unlocked reader cannot see an empty file.
    ///
    /// The older mule's fence, if there is one, moves first: the job is not
    /// this carrier's until every stop that could end it stands down. One that
    /// appeared since the lock was taken is an old child on its first attempt;
    /// it is waited out here like any other.
    pub fn bump(&mut self) -> Result<u64> {
        let next = self.generation()? + 1;
        if let Some(path) = &self.legacy {
            if self.legacy_file.is_none() {
                self.legacy_file = open_locked(path, false, true)?.taken();
            }
            if let Some(file) = &mut self.legacy_file {
                let old = read_generation(file, path)?.unwrap_or(0);
                write_generation(file, path, old + 1)?;
            }
        }
        write_generation(&self.file, &self.path, next)?;
        Ok(next)
    }

    /// Remove the fence file while still holding it. Only after an `rm` proved
    /// the job gone: a waiter on the old inode then probes Missing, which is
    /// harmless. An older mule's stays: it may fence another host's job.
    pub fn unlink(self) -> Result<()> {
        match std::fs::remove_file(&self.path) {
            Err(error) if error.kind() != ErrorKind::NotFound => Err(error)
                .with_context(|| format!("cannot remove stop fence {}", self.path.display())),
            _ => Ok(()),
        }
    }
}

/// The fence's own generation, else the one an older mule left for the id,
/// else 0.
fn settle_generation(own: Option<u64>, legacy: Option<&Path>) -> Result<u64> {
    match (own, legacy) {
        (Some(generation), _) => Ok(generation),
        (None, Some(legacy)) => Ok(read_fence_at(legacy)?.unwrap_or(0)),
        (None, None) => Ok(0),
    }
}

fn write_generation(file: &File, path: &Path, generation: u64) -> Result<()> {
    let text = generation.to_string();
    (|| -> std::io::Result<()> {
        file.write_all_at(text.as_bytes(), 0)?;
        file.set_len(text.len() as u64)?;
        file.sync_data()
    })()
    .with_context(|| format!("cannot write stop fence {}", path.display()))
}

/// [`read_generation`] of the file at `path`; a missing file has none.
fn read_fence_at(path: &Path) -> Result<Option<u64>> {
    match File::open(path) {
        Ok(mut file) => read_generation(&mut file, path),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => {
            Err(error).with_context(|| format!("cannot read stop fence {}", path.display()))
        }
    }
}

/// The generation in `file`: `None` when it is empty, as a fence only ever
/// locked is.
fn read_generation(file: &mut File, path: &Path) -> Result<Option<u64>> {
    let mut text = String::new();
    // Read from the start whatever the cursor: a held lock reads, bumps
    // (positioned writes), and may read again.
    let mut reader = &*file;
    std::io::Seek::rewind(&mut reader)
        .and_then(|_| reader.read_to_string(&mut text))
        .with_context(|| format!("cannot read stop fence {}", path.display()))?;
    let text = text.trim();
    if text.is_empty() {
        return Ok(None);
    }
    text.parse()
        .map(Some)
        .with_context(|| format!("invalid stop fence {}: {text:?}", path.display()))
}
