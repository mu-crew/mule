//! `mule run --lease`: a foreground process that lives exactly as long as its job.
//!
//! mu runs a remote worker as a local pane whose death is the agent's death.
//! A held `ssh -t host pi` is that pane today, and on a `MaxSessions 1` host it
//! is the long session hold mule exists to remove. The lease replaces it:
//!
//! 1. it **names the job first**: it claims an id on the host, then writes it
//!    to `--job-file`, then dispatches, so there is no window in which a job
//!    exists that nobody can name, nor one in which the file names another's;
//! 2. it dispatches a detached TUI job, exactly as `run --tui` does;
//! 3. it forwards mu's unix control socket over mule's master and keeps the
//!    forward verified for the job's life;
//! 4. it exits when the job ends, and ends the job when told to exit.
//!
//! `--attach <id>` is the same process for a job already running, minus 1 and
//! 2 (see [`attach`]): a new pane for a job whose carrier died.
//!
//! It is a per-job foreground waiter, like `run --wait` (SPEC § Leases). It
//! never re-dispatches, retries, queues or places a job; the only repair it
//! does is idempotent forward repair. Every ssh it makes is a sub-second
//! probe (locked) or a mux op (lock-free).
//!
//! **It never exits while the job may be running**, except on a signal, which
//! stops the job. mu reads only pane liveness: an exit tells mu the agent died.
//! So a missing master, a dropped probe and a wedged forward table print a
//! hand-back line and keep holding.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};

use crate::cleanup::{self, Signals};
use crate::config::Host;
use crate::errors::{EXIT_NO_MASTER, EXIT_ORPHAN, MuleError};
use crate::forward::{self, Spec};
use crate::jobfile::{publish_job_file, stop_failed_path, write_job_file};
use crate::key::JobKey;
use crate::probe::{Fetch, State, probe};
use crate::run::Dispatched;
use crate::stopfence::StopFence;
use crate::transport::{InFlight, Ssh, Stopper, Transport};
use crate::wrapper::{Job, JobId, JobMetadata, JobMode, StateDir, Token};

/// How long the remote screen is mirrored into the pane after the first
/// successful forward. Long enough for mu's startup health scan and `mu agent
/// read` to see real text (provider and auth errors show up in the first
/// seconds); after it, a capture every tick for hours would be pure channel
/// cost, so the screen is printed only on a change of state and at exit.
pub const MIRROR_FOR: Duration = Duration::from_secs(30);

/// The tick cadence: the poll shape's 1s settling to 5s, reset on change.
const FIRST_INTERVAL: Duration = Duration::from_secs(1);
const MAX_INTERVAL: Duration = Duration::from_secs(5);

/// How long the signal path waits for its own `unforward` before exiting
/// anyway. `unforward` is local work plus lock-free mux ops; the bound is for
/// a main thread that holds the LOCAL's flock mid-forward.
///
/// Not 1s: on a loaded machine each `ssh -O cancel` spawn took 0.25-0.45s, and
/// with three layer-3 suites in parallel 8 of 45 signal-path unforwards ran
/// past 1s (the slowest that finished took 0.997s). The process then exited
/// mid-unforward and left LOCAL and its record behind. 3s, the same bound as
/// `DISPATCH_GRACE`, keeps the exit prompt and still covers a forward in
/// progress on the main thread.
const UNFORWARD_GRACE: Duration = Duration::from_secs(3);

/// What to run.
#[derive(Debug, Clone)]
pub struct Request<'a> {
    pub cmd: &'a str,
    pub cwd: Option<&'a str>,
    pub max_secs: Option<u64>,
    pub metadata: JobMetadata,
}

/// The job a carrier owns, and the stop fence generation it owns it at.
///
/// Fixed before the carrier can own the job, and the only generation its stop
/// is ever fenced with: a lease reads it before its dispatch; an attach owns
/// the number it bumped to. Never re-read at signal time -- a signal thread
/// descheduled after its pane went could read an attach's new generation and
/// kill the reattached job, and a read error there left the stop unfenced (both
/// reproduced).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Owned {
    pub id: JobId,
    pub fence_gen: u64,
    /// The token this carrier claimed `id` under, before it knew whether the
    /// id was free: its stop is a no-op on another job's. `None` for a job it
    /// found (an attach, a held key), which its id or its key named.
    pub token: Option<Token>,
}

/// The retrying stop a signalled carrier hands its detached `rm`: always
/// fenced, with exactly the generation it owns, and recorded beside
/// `failed_file`'s job.
pub fn stop_retry<'a>(
    owned: &Owned,
    failed_file: &'a Path,
    retry_for: Duration,
) -> cleanup::StopRetry<'a> {
    cleanup::StopRetry {
        retry_for,
        fence_gen: Some(owned.fence_gen),
        failed_file: Some(failed_file),
    }
}

/// Own a fence generation, claim an id, name it, then dispatch the job as
/// `run --tui` does.
///
/// The generation is read from `fences` (normally [`StopFence::dir`]) before
/// anything is written or dispatched; an unreadable or invalid fence is an
/// error with nothing launched, because the stop would have no generation to
/// be fenced with. The id goes into `job_file` once the host has it as this
/// lease's ([`crate::run::claim`]) and before the dispatch ssh starts; if
/// that write fails nothing is dispatched and the claim is taken back.
/// `on_dispatch` is given the owned job before the claim and again before the
/// dispatch, and `None` after, so a signal path can wait for the call in
/// flight rather than overtake it with an `rm` that would be a no-op.
pub fn start(
    t: &dyn Transport,
    host: &Host,
    job_file: &Path,
    fences: &Path,
    request: &Request,
    on_dispatch: &dyn Fn(Option<&Owned>),
    warnings: &mut dyn Write,
) -> Result<Owned> {
    start_keyed(
        t,
        host,
        job_file,
        fences,
        request,
        None,
        on_dispatch,
        &|| {},
        warnings,
    )
}

/// [`start`] with a caller key (`run --lease --key K`): a job that already
/// holds `key` is held instead of a new one started.
///
/// The job file must only ever name a job that holds the key, so the key is
/// claimed with the id, in the same round trip:
///
/// - **held by another job:** that job is owned as [`attach`] owns one --
///   the fence lock, a probe, the fence bumped, the job file published
///   without replacing anything -- except that any state is accepted,
///   `unknown` included (a claim whose dispatch is still to come). A finished
///   job is the answer to "start the effect with key K": the hold reports how
///   it ended. This is also the loser of a race between two keyed leases:
///   the claim is serialised by the ticket lock, so the second sees the
///   first's claim and holds that job. `on_dispatch` is called with the
///   owned job and then `None` inside the fence lock, bracketing no
///   dispatch: it only names the job for the signal path.
/// - **claimed:** exactly [`start`]: the job file names the fresh id, then
///   the dispatch, whose key check finds this job's own claim and starts it.
///
/// The fresh id is named (`on_dispatch(Some)`) before each claim, so a signal
/// while the claim is in flight removes a claim that landed. Once a claim is
/// known to have made nothing -- it found the key held, or it stopped in its
/// lookup, before `mkdir` -- `on_unnamed` takes the name back: nothing of that
/// id exists, and a later failure must not spawn an `rm` for it (every injected
/// failure past such a claim spawned a detached `mule rm` of an id that never
/// existed).
///
/// An id that turns out to be another job's is taken back the same way before
/// the next one is drawn. It was never in `job_file`, whose reader would `rm`
/// that job; only a claim that someone removed and another job then drew again
/// is found out as late as the dispatch, and is taken out of the file too.
#[allow(clippy::too_many_arguments)] // `start`'s seam, plus the key.
pub fn start_keyed(
    t: &dyn Transport,
    host: &Host,
    job_file: &Path,
    fences: &Path,
    request: &Request,
    key: Option<&JobKey>,
    on_dispatch: &dyn Fn(Option<&Owned>),
    on_unnamed: &dyn Fn(),
    warnings: &mut dyn Write,
) -> Result<Owned> {
    let token = Token::new();
    let mut draws = 1;
    loop {
        let started = start_as(
            crate::run::draw_id(),
            &token,
            t,
            host,
            job_file,
            fences,
            request,
            key,
            on_dispatch,
            on_unnamed,
            warnings,
        );
        match started {
            Err(error) if crate::run::id_in_use(&error) && draws < crate::run::ID_DRAWS => {
                draws += 1;
            }
            settled => return settled,
        }
    }
}

/// [`start_keyed`] under one drawn `id`, claimed as `token`'s.
#[allow(clippy::too_many_arguments)] // `start_keyed`'s, plus the claim's two.
fn start_as(
    id: JobId,
    token: &Token,
    t: &dyn Transport,
    host: &Host,
    job_file: &Path,
    fences: &Path,
    request: &Request,
    key: Option<&JobKey>,
    on_dispatch: &dyn Fn(Option<&Owned>),
    on_unnamed: &dyn Fn(),
    warnings: &mut dyn Write,
) -> Result<Owned> {
    // Almost always missing (0) for a fresh id; read anyway, since a reused
    // id's leftover fence is exactly what the number must match. Read before
    // the claim, so a failure here leaves nothing on the host.
    let fence_gen = StopFence::in_dir(fences, host, &id)
        .generation_unlocked()
        .context("cannot own the job's stop fence; nothing was dispatched")?;
    let owned = Owned {
        id,
        fence_gen,
        token: Some(token.clone()),
    };
    // Three claims at most: another after rolling back a claim proven
    // abandoned, or after the holder vanished in between; past that the
    // holder is owned as it is, never rolled back in a loop.
    let mut rounds = 0;
    loop {
        rounds += 1;
        // Named for the signal path before the claim can land: a signal from
        // here on removes the claim (`rm` of this id, if it is ours), rather
        // than leave it, and the key, held by a job that will never start.
        on_dispatch(Some(&owned));
        let existing = match crate::run::claim(t, host, &owned.id, token, key) {
            Ok(crate::run::Claim::Claimed) => break,
            Ok(crate::run::Claim::Held(existing)) => {
                on_unnamed();
                existing
            }
            Err(error) => {
                if crate::run::claimed_nothing(&error) {
                    on_unnamed();
                }
                return Err(error);
            }
        };
        let key = key.expect("only a key is ever held");
        match crate::run::claim_state(t, host, &existing)? {
            crate::run::ClaimState::Gone if rounds < 3 => continue,
            crate::run::ClaimState::Unstarted(Some(claimer))
                if rounds < 3 && crate::claimer::proven_gone(&claimer) =>
            {
                let _ = writeln!(
                    warnings,
                    "mule: job {existing} held key {key} but never started, and its \
                     claimer ({}) is gone; rolling the claim back",
                    claimer.line()
                );
                crate::run::rollback_claim(t, host, &existing, &claimer)?;
                continue;
            }
            state => {
                if let crate::run::ClaimState::Unstarted(claimer) = &state {
                    let by = claimer
                        .as_ref()
                        .map_or("an unrecorded claimer".to_string(), |c| c.line());
                    let _ = writeln!(
                        warnings,
                        "mule: job {existing} holds key {key} but has not started; its \
                         claimer ({by}) is not proven gone, so this lease holds it as \
                         unknown. If that claimer is gone: mule rm --host {} {existing}",
                        host.name
                    );
                }
                return own_existing(
                    t,
                    host,
                    &existing,
                    job_file,
                    &StopFence::in_dir(fences, host, &existing),
                    &|owned| {
                        on_dispatch(Some(owned));
                        on_dispatch(None);
                    },
                    Require::AnyState,
                );
            }
        }
    }
    if let Err(error) = write_job_file(job_file, &owned.id) {
        // Nothing names the claim, so take it back rather than leave it, and
        // the key, held by a job that will never start. Best effort: a claim
        // left behind polls `unknown`, and a key still finds it.
        let claim = crate::jobs::Target::of(&owned.id, Some(token));
        if crate::jobs::remove(t, host, &claim).is_ok() {
            on_unnamed();
        }
        return Err(error);
    }
    on_dispatch(Some(&owned));
    let job = Job {
        id: owned.id.clone(),
        cmd: request.cmd.to_owned(),
        cwd: request.cwd.map(str::to_owned),
        max_secs: request.max_secs.unwrap_or(host.max_job_secs),
        metadata: request.metadata.clone(),
        mode: JobMode::Tui,
    };
    let state = StateDir::Claimed(token);
    let dispatched = crate::run::dispatch_in(t, host, job, key, false, state, warnings);
    on_dispatch(None);
    if dispatched.as_ref().is_err_and(crate::run::id_in_use) {
        on_unnamed();
        let _ = std::fs::remove_file(job_file);
    }
    match dispatched? {
        Dispatched::New(_) => Ok(owned),
        // The claim made the key this job's, so only a second client
        // claiming it at the same moment gets here.
        Dispatched::Existing(other) => anyhow::bail!(
            "key {} is held by job {other} as well as by this lease's claim, job {}; \
             nothing was dispatched",
            key.map(JobKey::as_str).unwrap_or_default(),
            owned.id,
        ),
    }
}

/// Which states [`own_existing`] accepts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Require {
    /// `--attach`: a new carrier for a job that is running.
    Running,
    /// A keyed lease that found its key: the job is the answer, whatever its
    /// state, and the hold reports how it ended.
    AnyState,
}

/// Own a job that is already running: `run --lease --attach`, steps 1-5
/// below. [`hold`] is the rest, unchanged.
///
/// 1. No master: [`MuleError::NoMaster`] (exit 3), with nothing written.
/// 2. Take `fence`'s lock, waiting out a stop attempt in flight: an old
///    carrier's detached `rm` holds it for each whole attempt, so after the
///    wait the probe sees what that attempt left. An older mule's fence is
///    held with it, made if need be, so none of its stops can start an attempt
///    before step 5 either.
/// 3. Probe once, state only. Anything but `Running`, or a probe error, is an
///    error (exit 1) with the job file untouched and the generation unchanged
///    (taking the lock may create the fence file, empty: generation 0, which
///    is what a missing one means).
/// 4. Bump the fence, then publish the job file without replacing anything
///    ([`publish_job_file`]): once the file names the job, no older stop can
///    end it. A publish that is refused takes the bump back, since the stops it
///    retired are then still wanted.
/// 5. Hand the new generation to `on_owned` (the CLI stores it where its
///    signal path reads it), and only then release the lock.
///
/// The bump is what retires an old carrier's stop: its child wakes, locks,
/// sees a generation that is not its own and exits with no `rm`. The bumped
/// number is this carrier's own, so its signal-path stop is fenced with it
/// and still kills the job.
pub fn attach(
    t: &dyn Transport,
    host: &Host,
    id: &JobId,
    job_file: &Path,
    fence: &StopFence,
    on_owned: &dyn Fn(&Owned),
) -> Result<Owned> {
    own_existing(t, host, id, job_file, fence, on_owned, Require::Running)
}

/// [`attach`]'s steps, with the state check as a parameter.
fn own_existing(
    t: &dyn Transport,
    host: &Host,
    id: &JobId,
    job_file: &Path,
    fence: &StopFence,
    on_owned: &dyn Fn(&Owned),
    require: Require,
) -> Result<Owned> {
    crate::errors::require_master(t, host)?;
    let mut lock = fence.lock_for_attach()?;
    // Flattened to text: a probe that fails is exit 1 for an attach whatever
    // the cause (spec step 3), not the code its error would map to elsewhere.
    let state = match probe(t, host, id, Fetch::StateOnly) {
        Ok(probed) => probed.state,
        // A keyed lease holds whatever its key names, an unproven state
        // included: a claim whose dispatch is still to come reads `unknown`,
        // and the hold keeps probing until it is told.
        Err(error)
            if require == Require::AnyState
                && matches!(
                    error.downcast_ref::<MuleError>(),
                    Some(MuleError::Unverifiable { .. })
                ) =>
        {
            State::Running
        }
        Err(error) => anyhow::bail!("cannot probe job {id}: {error:#}"),
    };
    let state = match state {
        State::Running => None,
        _ if require == Require::AnyState => None,
        State::Done(code) => Some(format!("done {code}")),
        State::Orphan => Some("orphan".to_string()),
        State::Missing => Some("missing".to_string()),
    };
    if let Some(state) = state {
        anyhow::bail!("job {id} is not running ({state})");
    }
    let fence_gen = lock.bump()?;
    publish_job_file(job_file, id).inspect_err(|_| lock.take_back())?;
    let owned = Owned {
        id: id.clone(),
        fence_gen,
        token: None,
    };
    // Before the lock goes: once it is released an old stop child may run its
    // next attempt, and it must already find the new generation.
    on_owned(&owned);
    drop(lock);
    Ok(owned)
}

/// The literal attach command, as `run --tui`'s hints print it. Printed, never
/// executed: murmur is the user's, not mule's.
pub(crate) fn attach_hint(id: &JobId) -> String {
    format!(
        "muster pick-and-connect --mode agents  # (tmux: prefix a) ctrl-g shows crew, select mule-{id}"
    )
}

fn stop_hint(host: &Host, id: &JobId) -> String {
    format!("mule rm --host {} {id}", host.name)
}

/// How the lease currently sees its link to the job.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Link {
    Ok,
    MasterGone,
    Dropped,
}

/// One lease's hold loop.
pub struct Hold<'a> {
    pub host: &'a Host,
    pub id: &'a JobId,
    pub specs: &'a [Spec],
    /// [`MIRROR_FOR`] in production; a parameter so a test can pin both sides.
    pub mirror_for: Duration,
}

struct Holder<'a, 'h> {
    t: &'a dyn Transport,
    h: &'a Hold<'h>,
    out: &'a mut dyn Write,
    link: Link,
    state: Option<State>,
    forwarded_at: Option<Instant>,
    /// The last forward failure printed, so a persistent one is said once.
    forward_error: Option<String>,
    last_screen: Option<Vec<u8>>,
    /// A change of state outside the mirror window earns one screen, fetched
    /// by the next tick's probe.
    want_screen: bool,
    /// The job's code, seen by a state-only probe. The final screen is the
    /// next tick's one locked call, not a second call in the seeing tick.
    ending: Option<i32>,
}

impl Holder<'_, '_> {
    /// All lease output is fallible and ignored: after a hangup the pane's tty
    /// is gone, and a write that fails must not become a panic or an exit.
    fn say(&mut self, text: &str) {
        let _ = self.out.write_all(text.as_bytes());
        let _ = self.out.flush();
    }

    fn status_line(&self) -> String {
        let state = match (&self.link, &self.state) {
            (Link::MasterGone, _) => "master gone".to_string(),
            (Link::Dropped, _) => "connection dropped".to_string(),
            (_, None) => "starting".to_string(),
            (_, Some(State::Running)) => "running".to_string(),
            (_, Some(State::Done(code))) => format!("done {code}"),
            (_, Some(State::Orphan)) => "orphan".to_string(),
            (_, Some(State::Missing)) => "missing".to_string(),
        };
        let forwards = if self.h.specs.is_empty() {
            "none".to_string()
        } else {
            self.h
                .specs
                .iter()
                .map(|s| format!("{} -> {}", s.local.display(), s.remote))
                .collect::<Vec<_>>()
                .join(", ")
        };
        format!(
            "mule lease {id} on {host}: {state}; forwards: {forwards}\n  \
             attach: {attach}\n  stop:   {stop}\n",
            id = self.h.id,
            host = self.h.host.name,
            attach = attach_hint(self.h.id),
            stop = stop_hint(self.h.host, self.h.id),
        )
    }

    /// Status line, then the remote screen.
    fn show(&mut self, screen: &[u8]) {
        let mut text = self.status_line();
        text.push_str("----\n");
        self.say(&text);
        let _ = self.out.write_all(screen);
        if !screen.ends_with(b"\n") && !screen.is_empty() {
            let _ = self.out.write_all(b"\n");
        }
        let _ = self.out.flush();
        self.last_screen = Some(screen.to_vec());
    }

    fn mirroring(&self) -> bool {
        self.forwarded_at
            .is_none_or(|at| at.elapsed() < self.h.mirror_for)
    }

    fn forward(&mut self, specs: &[Spec]) -> bool {
        match forward::forward(self.t, self.h.host, specs) {
            Ok(()) => {
                self.forwarded_at.get_or_insert_with(Instant::now);
                self.forward_error = None;
                true
            }
            Err(error) => {
                // A wedge or a vanished master is a hand-back; anything else
                // (a non-socket at LOCAL) is the operator's to fix. Neither
                // ends the lease: the job is still running, and exiting would
                // tell mu the agent died. The next tick's drift check retries.
                let text = match error.downcast_ref::<MuleError>() {
                    Some(MuleError::NoMaster { .. }) => {
                        if self.link == Link::MasterGone {
                            return false;
                        }
                        // Said here, so the next tick's check does not say it
                        // again: the hand-back line is printed once.
                        self.link = Link::MasterGone;
                        self.master_gone_line()
                    }
                    _ => format!("mule: {error:#}; the lease keeps holding\n"),
                };
                if self.forward_error.as_deref() != Some(text.as_str()) {
                    self.say(&text);
                    self.forward_error = Some(text);
                }
                false
            }
        }
    }

    fn master_gone_line(&self) -> String {
        format!(
            "mule: master for {} is gone; a human must {}\n  \
             the job keeps running; the lease keeps holding and re-forwards once it is back\n",
            self.h.host.name,
            crate::errors::master_command(self.h.host)
        )
    }

    /// The specs whose forward has drifted: LOCAL missing, its dev+inode not
    /// the recorded ones, or the master not the recorded master (a replaced
    /// master has none of the old forwards). Local stat and a record read
    /// only: no channel, no lock.
    fn drifted(&self, pid: Option<u32>) -> Vec<Spec> {
        self.h
            .specs
            .iter()
            .filter(|spec| {
                let Some(record) = forward::read_record(self.h.host, &spec.local) else {
                    return true;
                };
                record.remote != spec.remote
                    || record.master_pid != pid
                    || forward::identity(&spec.local) != Some((record.dev, record.ino))
            })
            .cloned()
            .collect()
    }

    /// The tick after a state-only probe saw `Done(code)`: its one locked call
    /// is the final capture. The code was decided by what was seen; a capture
    /// that fails, or finds the state already removed, costs only the screen.
    /// No drift repair: the job is over, and its forwards are about to go.
    fn finish(&mut self, code: i32) -> i32 {
        match probe(self.t, self.h.host, self.h.id, Fetch::Screen) {
            Ok(result) if matches!(result.state, State::Done(_)) => self.show(&result.bytes),
            _ => {
                let line = self.status_line();
                self.say(&line);
            }
        }
        self.unforward();
        code
    }

    fn unforward(&mut self) {
        if let Err(error) = forward::unforward(self.t, self.h.host, self.h.specs) {
            self.say(&format!("mule: {error:#}\n"));
        }
    }

    /// One tick. `Some(code)` ends the lease; `None` means hold on, with
    /// whether anything changed (for the cadence).
    fn tick(&mut self) -> (Option<i32>, bool) {
        if let Some(code) = self.ending {
            return (Some(self.finish(code)), true);
        }
        // `-O check`: lock-free, no channel.
        let Some(pid) = forward::check_master(self.t, self.h.host) else {
            if self.link != Link::MasterGone {
                self.link = Link::MasterGone;
                let line = self.master_gone_line();
                self.say(&line);
            }
            return (None, false);
        };
        let mut changed = false;
        if self.link == Link::MasterGone {
            self.link = Link::Ok;
            self.say(&format!(
                "mule: master for {} is back; re-checking forwards\n",
                self.h.host.name
            ));
            changed = true;
        }

        let drifted = self.drifted(pid);
        if !drifted.is_empty() && self.forward(&drifted) {
            changed = true;
        }

        let from = if self.mirroring() || self.link != Link::Ok || self.want_screen {
            Fetch::Screen
        } else {
            Fetch::StateOnly
        };
        let result = match probe(self.t, self.h.host, self.h.id, from) {
            Ok(result) => result,
            Err(error) => {
                // Mid-probe failure: the connection dropped, or the master went
                // between the check and the probe. Either way the job is not
                // known to have ended, so hold on.
                if self.link == Link::Ok {
                    self.link = Link::Dropped;
                    self.say(&format!(
                        "mule: lost contact with {} mid-probe: {error:#}\n  \
                         the job keeps running; the lease keeps holding\n",
                        self.h.host.name
                    ));
                }
                return (None, false);
            }
        };
        let link_changed = self.link != Link::Ok;
        self.link = Link::Ok;
        if from == Fetch::Screen {
            self.want_screen = false;
        }
        let state_changed = self.state.as_ref() != Some(&result.state);
        self.state = Some(result.state.clone());

        match result.state {
            State::Done(code) if from == Fetch::Screen => {
                self.show(&result.bytes);
                self.unforward();
                (Some(code), true)
            }
            State::Done(code) => {
                // A state-only probe cannot know it will see the end, and a
                // capture now would be a second locked call this tick (SPEC §
                // Leases: one per tick, exit included). The next tick fetches
                // the screen; the code is already decided.
                self.ending = Some(code);
                (None, true)
            }
            State::Orphan => {
                let line = self.status_line();
                self.say(&line);
                self.say(&format!(
                    "mule: job {} is orphaned; no rc will ever arrive\n",
                    self.h.id
                ));
                self.unforward();
                (Some(EXIT_ORPHAN), true)
            }
            State::Missing => {
                let line = self.status_line();
                self.say(&line);
                self.say(&format!("mule: job {} not found\n", self.h.id));
                self.unforward();
                (Some(1), true)
            }
            State::Running => {
                let screen_changed = from == Fetch::Screen
                    && self.last_screen.as_deref() != Some(result.bytes.as_slice());
                if from == Fetch::Screen && (screen_changed || state_changed || link_changed) {
                    self.show(&result.bytes);
                } else if state_changed || link_changed {
                    // Out of the mirror window: a change of state earns one
                    // screen, on the next tick.
                    self.want_screen = true;
                }
                (
                    None,
                    changed || screen_changed || state_changed || link_changed,
                )
            }
        }
    }
}

/// The hold loop. Returns the lease's exit code: the job's own when it ends,
/// 5 for an orphan, 1 for a missing job. Never returns while the job may be
/// running: a missing master or a dropped connection keeps it holding at 5s.
///
/// The first thing it does is forward every spec, unconditionally: a stale
/// listener from a SIGKILLed predecessor is replaced, and REMOTE need not exist
/// yet (it is resolved per connection). `pause` is the sleep, injected so the
/// CLI can make it signal-interruptible and a test can drive the clock.
pub fn hold(
    t: &dyn Transport,
    h: &Hold,
    pause: &mut dyn FnMut(Duration),
    out: &mut dyn Write,
) -> i32 {
    let mut holder = Holder {
        t,
        h,
        out,
        link: Link::Ok,
        state: None,
        forwarded_at: None,
        forward_error: None,
        last_screen: None,
        want_screen: false,
        ending: None,
    };
    let line = holder.status_line();
    holder.say(&line);
    if !h.specs.is_empty() {
        holder.forward(h.specs);
    } else {
        holder.forwarded_at = Some(Instant::now());
    }
    let mut interval = FIRST_INTERVAL;
    loop {
        let (exit, changed) = holder.tick();
        if let Some(code) = exit {
            return code;
        }
        interval = if holder.link != Link::Ok {
            MAX_INTERVAL
        } else if changed {
            FIRST_INTERVAL
        } else {
            interval.saturating_mul(2).min(MAX_INTERVAL)
        };
        pause(interval);
    }
}

/// What the signal path does, as steps, so their order is testable.
pub trait SignalSteps {
    /// Point fds 1 and 2 at `/dev/null`: the pane's tty is gone after SIGHUP.
    fn redirect_stdio(&mut self);
    /// Spawn the detached `mule rm <id>`.
    fn spawn_stop(&mut self);
    /// Cancel the forwards (lock-free mux ops and local files).
    fn unforward(&mut self);
}

/// Run the signal path and return the exit status: redirect first, so nothing
/// after can panic on a dead tty; then the stop, which matters most; then the
/// forwards; then the caller exits at once, never waiting on the ticket lock.
pub fn on_signal(steps: &mut dyn SignalSteps, signal: i32) -> i32 {
    steps.redirect_stdio();
    steps.spawn_stop();
    steps.unforward();
    cleanup::exit_status_for(signal)
}

struct RealSignalSteps {
    host: Host,
    owned: Owned,
    /// Where the stop-failure record goes, beside it.
    job_file: PathBuf,
    specs: Vec<Spec>,
    config: StopConfig,
    /// The main thread's locked calls (dispatch, probes).
    calls: Stopper,
}

impl SignalSteps for RealSignalSteps {
    fn redirect_stdio(&mut self) {
        cleanup::redirect_stdio_to_null();
    }

    fn spawn_stop(&mut self) {
        // Close the gate first: no locked call starts from here on. A named
        // dispatch still queued on its ticket is refused when it gets there,
        // so the job never starts. Its command's side effects are what an
        // `rm` cannot undo; the `rm` of a job never made is a no-op, and safe.
        //
        // A dispatch already admitted is the call in flight, and `stop` waits
        // for it: an `rm` that overtook it would be a no-op and the job would
        // leak. So is a probe: it holds the one session, and exiting would not
        // free it -- the remote script runs on, while the ticket goes with our
        // pid. The `rm` would be served a taken channel and refused (under
        // three parallel layer-3 suites a probe took 2s, and a `mule rm` right
        // after a TERMed lease failed this way). A group signal kills that ssh
        // too, and its call returns at once.
        self.calls.stop(crate::exec::DISPATCH_GRACE);
        // The generation this carrier owns, not one read now: see `Owned`.
        let failed_file = stop_failed_path(&self.job_file, &self.owned.id);
        let retry = stop_retry(&self.owned, &failed_file, cleanup::stop_retry_for());
        let _ = self
            .config
            .spawn_rm(&self.host.name, &self.owned, Some(&retry));
    }

    fn unforward(&mut self) {
        // On a thread with a bound: the main thread may hold a LOCAL's flock
        // mid-forward, and the exit must not wait on it for long.
        let (host, specs) = (self.host.clone(), self.specs.clone());
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = forward::unforward(&Ssh, &host, &specs);
            let _ = done_tx.send(());
        });
        let _ = done_rx.recv_timeout(UNFORWARD_GRACE);
    }
}

/// A plugin carrier's stop must use the same host as dispatch even if the
/// plugin process exited or the operator edited the config since launch.
#[derive(Clone)]
pub(crate) enum StopConfig {
    Path(Option<PathBuf>),
    Snapshot(String),
}

impl StopConfig {
    fn spawn_rm(
        &self,
        host: &str,
        owned: &Owned,
        retry: Option<&cleanup::StopRetry<'_>>,
    ) -> std::io::Result<()> {
        let (id, token) = (&owned.id, owned.token.as_ref());
        match self {
            Self::Path(path) => cleanup::spawn_rm(path.as_deref(), host, id, token, retry),
            Self::Snapshot(snapshot) => {
                let exe = std::env::current_exe()?;
                let mut cmd = cleanup::rm_command(&exe, None, host, id, token, retry);
                cmd.arg("--lease-config-env")
                    .env(crate::config::LEASE_CONFIG_ENV, snapshot);
                cleanup::spawn_detached(cmd)
            }
        }
    }
}

/// How a carrier comes to own its job.
enum Begin<'a> {
    /// `run --lease [--key K]`: name and dispatch a new one, or hold the one
    /// holding K.
    Start(&'a Request<'a>, Option<&'a JobKey>),
    /// `run --lease --attach <id>`: take over one that is running.
    Attach(&'a JobId),
}

/// `mule run --lease [--key K]` as the binary runs it: real ssh, real
/// signals, through [`start_keyed`].
///
/// `config` is the effective `--config`, handed to the detached cleanup child.
pub(crate) fn run_cli(
    host: &Host,
    config: StopConfig,
    job_file: &Path,
    specs: Vec<Spec>,
    request: &Request,
    key: Option<&JobKey>,
) -> Result<i32> {
    carrier_cli(host, config, job_file, specs, Begin::Start(request, key))
}

/// `mule run --lease --attach <id>`: [`attach`], then the same hold and signal
/// path as a lease. Not a re-dispatch: nothing is started, and the exit codes
/// are the lease's.
pub(crate) fn attach_cli(
    host: &Host,
    config: StopConfig,
    job_file: &Path,
    specs: Vec<Spec>,
    id: &JobId,
) -> Result<i32> {
    carrier_cli(host, config, job_file, specs, Begin::Attach(id))
}

fn carrier_cli(
    host: &Host,
    config: StopConfig,
    job_file: &Path,
    specs: Vec<Spec>,
    begin: Begin,
) -> Result<i32> {
    let signals = Arc::new(Signals::install(&cleanup::STOP_SIGNALS)?);
    let ssh = InFlight::new(Ssh);
    let calls = ssh.stopper();
    // The id is known only once `start` has generated it; until then a signal
    // has nothing to stop (nothing was dispatched) and just exits.
    let named: Arc<std::sync::Mutex<Option<Owned>>> = Arc::default();
    {
        let (host, specs, config) = (host.clone(), specs.clone(), config.clone());
        let job_file = job_file.to_path_buf();
        let named = Arc::clone(&named);
        let calls = calls.clone();
        signals.on_signal(move |signal| {
            // Held to the exit when no id is named yet: `on_dispatch` takes the
            // same lock before the dispatch ssh, so a dispatch can never start
            // after this thread decided there was nothing to stop.
            let guard = named.lock();
            let owned = guard.as_ref().ok().and_then(|owned| (*owned).clone());
            if owned.is_some() {
                drop(guard);
            }
            let code = match owned {
                Some(owned) => on_signal(
                    &mut RealSignalSteps {
                        host,
                        owned,
                        job_file,
                        specs,
                        config,
                        calls,
                    },
                    signal,
                ),
                None => {
                    cleanup::redirect_stdio_to_null();
                    cleanup::exit_status_for(signal)
                }
            };
            std::process::exit(code);
        });
    }

    let mut stderr = std::io::stderr();
    let started = match begin {
        Begin::Start(request, key) => start_keyed(
            &ssh,
            host,
            job_file,
            &StopFence::dir(),
            request,
            key,
            // Named before the dispatch takes its ticket: a signal from here
            // on closes the gate, so a dispatch not yet admitted never starts
            // and one admitted is waited for (`RealSignalSteps::spawn_stop`).
            &|owned| {
                if let Some(owned) = owned
                    && let Ok(mut named) = named.lock()
                {
                    *named = Some(owned.clone());
                }
            },
            // The claim made nothing of the named id: forget it, so a later
            // failure spawns no `rm` for an id that never existed.
            &|| {
                if let Ok(mut named) = named.lock() {
                    *named = None;
                }
            },
            &mut stderr,
        ),
        // An attach that fails owns nothing (`named` is set only on success),
        // so the error path below spawns no stop for it.
        Begin::Attach(id) => attach(
            &ssh,
            host,
            id,
            job_file,
            &StopFence::for_job(host, id),
            // Under the mutex the signal thread reads. A signal that took it
            // first holds it to the exit and stops nothing: if that lands
            // after the bump, the job runs on and mu keeps its reservation
            // (spec step 5).
            &|owned| {
                if let Ok(mut named) = named.lock() {
                    *named = Some(owned.clone());
                }
            },
        ),
    };
    let id = match started {
        Ok(owned) => owned.id,
        Err(error) => {
            if signals.pending().is_some() {
                cleanup::park();
            }
            if matches!(
                error.downcast_ref::<MuleError>(),
                Some(MuleError::NoMaster { .. })
            ) {
                // The lease's only exit 3: nothing was dispatched. With no
                // master for the claim either, there is no job file; one lost
                // since leaves a claim, which the stop template removes. (An
                // attach checks the master before touching anything.)
                let _ = writeln!(stderr, "mule: {error}");
                return Ok(EXIT_NO_MASTER);
            }
            // The claim or the dispatch may have landed before its reply was
            // lost, and `rm` of a never-made job is a no-op.
            if let Ok(Some(owned)) = named.lock().map(|owned| owned.clone()) {
                let _ = config.spawn_rm(&host.name, &owned, None);
            }
            return Err(error);
        }
    };

    let code = hold(
        &ssh,
        &Hold {
            host,
            id: &id,
            specs: &specs,
            mirror_for: MIRROR_FOR,
        },
        &mut |interval| {
            if signals.wait(Some(interval)).is_some() {
                // The signal thread is stopping the job and about to exit the
                // process; another probe would be a locked call for nothing.
                cleanup::park();
            }
        },
        &mut std::io::stdout(),
    );
    if signals.pending().is_some() {
        cleanup::park();
    }
    Ok(code)
}
