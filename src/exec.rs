//! `mule exec`: `ssh host cmd` semantics over mule's private connection.
//!
//! For a caller that needs a synchronous command and must not hold the default
//! master -- mu's remote `git worktree add` is budgeted at 120s, which would be
//! 120s of refused sessions on a capped host. The command is a normal detached
//! job, polled fast, and its output is brought back in one read.
//!
//! What differs from `run --wait` (SPEC § `mule exec`):
//!
//! - **Split streams.** A job's own artifact merges stdout and stderr; exec's
//!   wrapper mode writes stderr to `$d/err`, because a caller parses stdout and
//!   reads the reason from stderr's first line. The amendment is exec-only: exec
//!   is a synchronous stand-in, not an artifact reader.
//! - **Quiet.** No id line and no hints, and mule's non-fatal diagnostics
//!   (lock-wait notice, `max_running`, dispatch-pattern warnings) stay silent.
//!   Only the command's stderr and mule's fatal errors reach stderr.
//! - **Fast poll.** 100ms doubling to a 1s cap, not the 5s a detached job
//!   settles at: the caller is blocked on it.
//! - **Exit 7** when the output was capped, in place of the job's code.
//! - **The job never outlives the call**: removed afterwards, and stopped from a
//!   signal path by a detached `mule rm` ([`crate::cleanup`]).

use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};

use crate::cleanup::{self, Signals};
use crate::config::Host;
use crate::errors::{EXIT_NO_MASTER, EXIT_TRUNCATED, MuleError, strict_code, strict_note};
use crate::probe::{Cause, Fetch, READ_CAUSE, State, answers, probe, probe_by};
use crate::transport::{InFlight, Ssh, Transport};
use crate::wrapper::{Job, JobId, JobMetadata, JobMode, StateDir, Token, state_dir};

const FIRST_INTERVAL: Duration = Duration::from_millis(100);
const MAX_INTERVAL: Duration = Duration::from_secs(1);

/// Spacing of the probes that wait for a finished job's session to end.
pub(crate) const SETTLE_INTERVAL: Duration = Duration::from_millis(100);

/// How long a job with an `rc` may keep its session before exec gives up on the
/// rest of its output. Wall-clock, probe round trips included: counting only
/// the requested pauses let a slow probe stretch the bound well past 5s. A
/// drain takes milliseconds; a session that outlives this is held open by a
/// process the command left behind holding its stdout (`sleep 30 &`), and
/// waiting longer would only be waiting for that process.
pub(crate) const SESSION_END_WAIT: Duration = Duration::from_secs(5);

/// How long a signal waits for the locked call in flight (a dispatch already
/// admitted, a probe, the collect) before cleaning up anyway.
///
/// A dispatch is sub-second by invariant; a probe under load was measured at
/// 2s. A dispatch still queued on its ticket, or about to re-queue after a
/// refused session (`transport::run_within`), is not waited for: the closed
/// gate refuses it.
pub(crate) const DISPATCH_GRACE: Duration = Duration::from_secs(3);

/// The collect script's exit status when the read worked but removing the job
/// did not. Distinct from ssh's own 255 and from a read failure, so the caller
/// can still deliver the output it got and then fail naming the removal.
const REMOVAL_FAILED: i32 = 97;

/// How long a failure waits to learn whether a signal caused it.
const SIGNAL_GRACE: Duration = Duration::from_millis(250);

/// What to run.
#[derive(Debug, Clone, Copy)]
pub struct Request<'a> {
    pub cmd: &'a str,
    pub cwd: Option<&'a str>,
    pub max_secs: Option<u64>,
}

/// The poll cadence: 100ms doubling to 1s.
pub fn next_interval(current: Duration) -> Duration {
    current.saturating_mul(2).min(MAX_INTERVAL)
}

/// The largest remote script exec hands to one ssh call.
///
/// The script is a single argv element twice over: locally to `ssh`, and on the
/// host as the `sh -c` string sshd spawns. Two documented ceilings bound it:
/// Linux's per-argument limit `MAX_ARG_STRLEN` (32 pages = 131072 bytes
/// including the NUL, execve(2)), and OpenSSH's mux reader, which drops a
/// client message over 256 KiB (`channel_post_mux_client_read`, channels.c; a
/// ~267KB script was measured failing with `mux_client_request_session: write
/// packet: Broken pipe`). The Linux limit is the smaller, so it governs; 16 KiB
/// of headroom below it covers the NUL, mux framing and anything the transport
/// adds. A policy ceiling, not a measured boundary (SPEC § The dispatch size
/// cap).
pub const MAX_DISPATCH_BYTES: usize = 112 * 1024;

/// Refuse a dispatch too big for one ssh argument, before any transport call
/// (not even a `-O check` or a cleanup `rm`: nothing was dispatched).
pub fn preflight(host: &Host, id: &JobId, request: &Request) -> Result<()> {
    check_size(host, &exec_job(host, id.clone(), request))
}

fn check_size(host: &Host, job: &Job) -> Result<()> {
    let token = Token::new(); // Any: they are all one length.
    let size = crate::run::dispatch_script(host, job, None, false, StateDir::Fresh(&token)).len();
    if size > MAX_DISPATCH_BYTES {
        bail!(
            "command too large for one dispatch ({size} bytes of remote script, limit \
             {MAX_DISPATCH_BYTES}); put the payload in a file and run that"
        );
    }
    Ok(())
}

fn exec_job(host: &Host, id: JobId, request: &Request) -> Job {
    Job {
        id,
        cmd: request.cmd.to_owned(),
        cwd: request.cwd.map(str::to_owned),
        max_secs: request.max_secs.unwrap_or(host.max_job_secs),
        // A one-shot command is not an agent for murmur to list as crew.
        metadata: JobMetadata::Human,
        mode: JobMode::Exec,
    }
}

/// Start the job under `id`, as `token`'s. Silent: warnings go nowhere.
pub fn start(
    transport: &dyn Transport,
    host: &Host,
    id: JobId,
    token: &Token,
    request: &Request,
) -> Result<()> {
    let job = exec_job(host, id, request);
    check_size(host, &job)?;
    let state = StateDir::Fresh(token);
    crate::run::dispatch_in(
        transport,
        host,
        job,
        None,
        false,
        state,
        &mut std::io::sink(),
    )
    .map(drop)
}

/// Wait for the job, print its output, remove it, and return the exit code.
///
/// `pause` is the sleep, injected so a test can observe the cadence without
/// spending it.
pub fn finish(
    transport: &dyn Transport,
    host: &Host,
    id: &JobId,
    pause: &dyn Fn(Duration),
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Result<i32> {
    finish_coded(
        transport,
        host,
        id,
        SESSION_END_WAIT,
        pause,
        out,
        err,
        false,
    )
}

/// [`finish`] with the settle bound as a parameter, so a test can pin the
/// wall-clock behaviour without spending 5s, and `--strict-codes`: the
/// command's exit 3 comes back as `EXIT_COMMAND_3`, with the note as the first
/// line of `err`.
#[allow(clippy::too_many_arguments)] // finish's six plus two knobs; a struct would only rename them
pub fn finish_coded(
    transport: &dyn Transport,
    host: &Host,
    id: &JobId,
    settle: Duration,
    pause: &dyn Fn(Duration),
    out: &mut dyn Write,
    err: &mut dyn Write,
    strict: bool,
) -> Result<i32> {
    let mut interval = FIRST_INTERVAL;
    // The code, once seen, and until when to wait for the rest of the output.
    // On the wall clock and from before the probe that saw it, so the bound
    // covers probe round trips too.
    let mut settling: Option<(i32, Instant)> = None;
    let code = loop {
        pause(interval);
        let probed = Instant::now();
        // State only: the output comes back once, in the final read, so a
        // probe never ships bytes it would have to resend.
        let lost = || {
            format!(
                "lost contact with {} while waiting for the command",
                host.name
            )
        };
        let result = match settling {
            None => probe(transport, host, id, Fetch::StateOnly).map(Some),
            // The bound is the probe's too, its place in the host's queue
            // included: a host that stopped answering held back a code
            // already in hand.
            Some((_, until)) => probe_by(transport, host, id, Fetch::StateOnly, until),
        }
        .with_context(lost)?;
        let Some(result) = result else {
            let (code, _) = settling.expect("only a finished job's probe has a deadline");
            // Cut short at the bound, or never answered: the read below waits
            // for as long as its output takes, so only the first may reach it.
            if !answers(transport, host, id).with_context(lost)? {
                bail!(
                    "{} stopped answering after the command exited {code}; its output was not read",
                    host.name
                );
            }
            break code;
        };
        match result.state {
            // `rc` is written by the left end of the log pipeline and the log
            // by the right end, so `rc` can land while the last bytes -- and
            // the `truncated` marker -- are still in flight. The pipeline
            // says when it is through (`drained`), or its session ends
            // without it doing so; wait for either here, one
            // short probe at a time, rather than inside the one locked read
            // (a 5s wait there held the ticket and starved every other caller).
            State::Done(code) => {
                let (_, until) = *settling.get_or_insert((code, probed + settle));
                if result.drained || !result.alive || Instant::now() >= until {
                    break code;
                }
                // A drain is milliseconds; the probe's own round trip is the
                // real spacing, so a short fixed pause is enough.
                interval = SETTLE_INTERVAL;
                continue;
            }
            State::Orphan => return Err(MuleError::Orphan { id: id.to_string() }.into()),
            State::Missing => return Err(MuleError::MissingJob { id: id.to_string() }.into()),
            State::Running => {}
        }
        interval = next_interval(interval);
    };
    collect(transport, host, id, code, out, err, strict)
}

/// The final read and the removal, in one round trip.
///
/// Fail closed ([`crate::remote`]): the session list, the `truncated` marker,
/// both sizes and both reads are checked, and any failure stops the script
/// before the removal, so a job is never deleted with its output unread. A `wc`
/// that failed used to read as size 0: exec exited 0 with the command's output
/// silently dropped, and removed the job.
///
/// No waiting in here: this runs under the ticket lock, so a sleep is a channel
/// outage for every other caller (a 5s wait was measured holding it ~14s with a
/// background child). [`finish`] has already waited for the session to end; the
/// script only *reports* whether it still lives (`live=`), read before the log
/// and beside it whether the log pipeline finished (`drained=`), which alone
/// proves the log complete. Without that proof exec returns exit 7 rather than
/// the job's code beside a possibly-empty log, and still removes the job. A
/// session still alive means a process the command left behind holds its
/// stdout. A session gone means something ended it with bytes still in the
/// pipe: `mule kill` during the settle wait left a 10-byte prefix under exit 0.
///
/// The codes mule itself cut a job off with stand, since neither can pass for
/// a whole answer: 124 from the `--max-secs` watchdog and 137 from `mule kill`,
/// each known by the [`Cause`] it recorded. The same number from the command
/// itself says nothing of the kind, and is 7 like any other. The partial
/// output is still named on stderr and in [`PARTIAL_FILE_ENV`].
///
/// Removal is proved, not hoped for: it is `rm <id>`'s own script
/// ([`crate::jobs::remove_one_script`]), so exit 0 means both sessions and the
/// state directory are seen gone. If it cannot prove that, exec delivers what
/// it read and then fails with exit 1 naming the leftover -- never the
/// command's code, which would tell a caller (mu removes a worktree on success)
/// that the job is gone when a session or its state is still on the host.
fn collect(
    transport: &dyn Transport,
    host: &Host,
    id: &JobId,
    code: i32,
    out: &mut dyn Write,
    err: &mut dyn Write,
    strict: bool,
) -> Result<i32> {
    let dir = state_dir(id);
    let socket = &host.tmux_socket;
    let max = host.max_log_bytes;
    // `$(( ))` rather than the bare `wc -c` output, which BSD pads with spaces.
    // stderr has no wrapper-side cap, so it is bounded here on the way out; a
    // command whose error stream outgrows the cap is treated as truncated too.
    let script = format!(
        "{prelude}mule_socket={socket}; d={dir}; \
         mule_sessions; live=0; if mule_has mule-{id}; then live=1; fi; \
         dr=0; if mule_regular \"$d\"/drained drained; then dr=1; fi; \
         t=0; if mule_regular \"$d\"/truncated truncated; then t=1; fi; \
         {READ_CAUSE}; \
         mule_size \"$d\"/log log; ls=$REPLY; \
         mule_size \"$d\"/err err; es=$REPLY; \
         if [ $es -gt {max} ]; then es={max}; t=1; fi; \
         printf 'trunc=%s\\nlive=%s\\ndrained=%s\\ncause=%s\\nlog=%s\\nerr=%s\\nbytes:\\n' $t $live $dr \"$cause\" $ls $es; \
         if [ $ls -gt 0 ]; then head -c $ls \"$d\"/log || mule_u \"cannot read $d/log\"; fi; \
         if [ $es -gt 0 ]; then head -c $es \"$d\"/err || mule_u \"cannot read $d/err\"; fi; \
         ( {remove} ) >/dev/null || exit {REMOVAL_FAILED}; exit 0",
        prelude = crate::remote::PRELUDE,
        remove = crate::jobs::remove_one_script(host, id),
    );
    let output = transport.run(host, &script)?;
    if output.code != 0 && output.code != REMOVAL_FAILED {
        bail!(
            "reading the command's output failed: {}",
            output.stderr.trim()
        );
    }

    const MARKER: &[u8] = b"bytes:\n";
    let marker = output
        .stdout
        .windows(MARKER.len())
        .position(|window| window == MARKER)
        .context("invalid exec reply: missing bytes marker")?;
    let (mut truncated, mut live, mut drained, mut cause) = (false, None, None, None);
    let (mut log_len, mut err_len) = (0usize, 0usize);
    for line in String::from_utf8_lossy(&output.stdout[..marker]).lines() {
        if let Some(value) = line.strip_prefix("trunc=") {
            truncated = value == "1";
        } else if let Some(value) = line.strip_prefix("live=") {
            live = Some(value == "1");
        } else if let Some(value) = line.strip_prefix("drained=") {
            drained = Some(value == "1");
        } else if let Some(value) = line.strip_prefix("cause=") {
            cause = Cause::parse(value)?;
        } else if let Some(value) = line.strip_prefix("log=") {
            log_len = value.parse().context("invalid log size in exec reply")?;
        } else if let Some(value) = line.strip_prefix("err=") {
            err_len = value.parse().context("invalid err size in exec reply")?;
        }
    }
    let live = live.context("invalid exec reply: missing live")?;
    let cut = !drained.context("invalid exec reply: missing drained")?;
    let partial = truncated || cut;
    let kept = !partial || (!truncated && !live && Cause::explains(cause, code));
    let bytes = &output.stdout[marker + MARKER.len()..];
    if bytes.len() < log_len + err_len {
        bail!("exec reply is shorter than its header says");
    }
    out.write_all(&bytes[..log_len])?;
    out.flush()?;
    // First on stderr, ahead of the command's own bytes: the one stable place a
    // caller finds the original code. Only when the code is what exec returns
    // (not when 7 or a removal failure replaces it).
    if strict
        && kept
        && output.code != REMOVAL_FAILED
        && let Some(note) = strict_note(code)
    {
        writeln!(err, "{note}")?;
    }
    err.write_all(&bytes[log_len..log_len + err_len])?;
    if output.code == REMOVAL_FAILED {
        // Cleanup failing says nothing about whether the bytes were clipped:
        // the caller reads the flag, not the (error) exit code.
        if partial {
            note_partial();
        }
        bail!(
            "could not remove job {id} on {}: {}",
            host.name,
            output.stderr.trim()
        );
    }
    if cut {
        let why = if live {
            "a process still holds the command's stdout"
        } else {
            "the job's session ended before its log was written out"
        };
        writeln!(
            err,
            "mule: output incomplete: {why} on {}; what was printed is partial",
            host.name
        )?;
    }
    if truncated {
        writeln!(
            err,
            "mule: output exceeded max_log_bytes ({max}) on {}; what was printed is partial",
            host.name
        )?;
    }
    if partial {
        note_partial();
    }
    if !kept {
        return Ok(EXIT_TRUNCATED);
    }
    Ok(if strict { strict_code(code) } else { code })
}

/// Env var naming a file `exec` creates when its output is partial (truncated
/// at `max_log_bytes`, or still held open). A caller that must tell that 7 from
/// a command's own 7 cannot use the exit code or the stderr note: both are
/// ambiguous, and the command's stderr is attacker-shaped. The file is the one
/// signal only mule writes. Best effort; `create_new` so it never follows a
/// symlink planted at the path.
pub const PARTIAL_FILE_ENV: &str = "MULE_PARTIAL_FILE";

fn note_partial() {
    if let Some(path) = std::env::var_os(PARTIAL_FILE_ENV) {
        let _ = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path);
    }
}

/// Called when a step failed: if a stop signal is (or is about to be) pending,
/// the failure is its fallout and the signal thread owns the exit.
///
/// A group hangup or Ctrl-C reaches the in-flight `ssh` as well as mule, and
/// the ssh dies with 255 -- a probe error the main thread would turn into exit
/// 1 and a second, wrong cleanup, racing the 129/130 the signal thread is
/// about to give. The grace covers the gap between ssh's death being seen and
/// mule's own handler having run; it is paid only on an already-failed path.
fn park_if_signalled(signals: &Signals) {
    if signals.wait(Some(SIGNAL_GRACE)).is_some() {
        cleanup::park();
    }
}

/// How exec stops its job when it cannot finish normally: a signal, a failed
/// dispatch, a failed wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cancel {
    /// A detached child (`setsid`), retrying for up to ten minutes. It
    /// survives the hangup that killed the pane, which is what a terminal
    /// caller needs (SPEC § Detached cleanup).
    Detach,
    /// `--no-detach`: one `rm` attempt from this process, before the exit.
    ///
    /// For a caller that cancels by signalling exec's process group and
    /// kills the group after a grace -- a plugin host does exactly that, and
    /// counts anything that outlives the group as a leak. A detached child is
    /// such a leak by design: `setsid` takes it out of the group. Here every
    /// process mule starts, the `rm`'s ssh included, stays in the group, so
    /// the kill ends all of it. The cost is that the stop is not retried and
    /// can be cut short: `rm` queues on the ticket lock, whose wait is
    /// unbounded, so it can outlast any grace. A caller must read a killed
    /// exec as "the remote job may still run", never as "stopped".
    InProcess,
}

/// Stop `id` the way `cancel` says, if it is the job `token` made: a signal
/// can land while the dispatch is still finding that the id is another job's.
/// Errors are dropped: on the signal path stdio is already `/dev/null`, and on
/// the others the caller is returning its own error.
fn stop(
    cancel: Cancel,
    config: Option<&std::path::Path>,
    host: &Host,
    id: &JobId,
    token: &Token,
    retry: bool,
) {
    match cancel {
        Cancel::Detach => {
            // Retried like a lease's stop, but unfenced and unrecorded:
            // nothing reattaches to an exec job, and there is no job file to
            // put a record beside.
            let retry = retry.then(|| cleanup::StopRetry {
                retry_for: cleanup::stop_retry_for(),
                fence_gen: None,
                failed_file: None,
            });
            let _ = cleanup::spawn_rm(config, &host.name, id, Some(token), retry.as_ref());
        }
        // A fresh `Ssh`, not the gated one: the gate is closed by now, and
        // this call is the one the signal path exists to make.
        Cancel::InProcess => {
            // After a failure the caller waits for this. A host that no longer
            // answers would hold it for good, and could not be told anyway.
            if !retry && !answers(&Ssh, host, id).unwrap_or(true) {
                return;
            }
            let target = crate::jobs::Target::of(id, Some(token));
            let _ = crate::jobs::remove(&Ssh, host, &target);
        }
    }
}

/// `mule exec` as the binary runs it: real ssh, real signals.
///
/// `config` is the effective `--config`, handed to the detached cleanup child so
/// it reads the same file. `cancel` is `exec --no-detach`'s choice.
pub fn run_cli(
    host: &Host,
    config: Option<PathBuf>,
    request: &Request,
    cancel: Cancel,
    strict: bool,
) -> Result<i32> {
    let mut id = crate::run::draw_id();
    let token = Token::new();
    // Before the signal handlers, the gate and every transport call: an
    // oversize command was never dispatched, so there is nothing to clean up.
    preflight(host, &id, request)?;
    // Exec's stderr belongs to the command; see `lock::set_quiet`.
    crate::lock::set_quiet(true);

    let signals = Arc::new(Signals::install(&cleanup::STOP_SIGNALS)?);
    // Every locked call goes through one gate the signal path can close, as
    // the lease's does: a probe in flight holds the one session, and exiting
    // under it frees the ticket (pid death) but not the session -- the
    // remote script runs on -- so the detached `rm` would be refused.
    let ssh = InFlight::new(Ssh);
    let calls = ssh.stopper();
    // The id to stop, replaced if it turns out to be another job's. Until
    // then only `token` keeps that job from being stopped for ours.
    let named = Arc::new(std::sync::Mutex::new(id.clone()));
    {
        let host = host.clone();
        let named = Arc::clone(&named);
        let (config, token) = (config.clone(), token.clone());
        signals.on_signal(move |signal| {
            // First, so nothing below can panic on a dead tty (see
            // `redirect_stdio_to_null`).
            cleanup::redirect_stdio_to_null();
            // Close the gate first: no locked call starts from here on. A
            // dispatch still queued on its ticket is refused, so the job never
            // starts -- its side effects are what the `rm` below cannot undo,
            // while an `rm` of a job never made is a no-op. A dispatch already
            // admitted is the call in flight, and is waited for, as is a probe
            // or the collect: an `rm` that overtook the dispatch would leak the
            // job, and one behind a probe's session would be refused. A group
            // signal kills that ssh too, and the call returns at once.
            calls.stop(DISPATCH_GRACE);
            let id = named
                .lock()
                .map_or_else(|poisoned| poisoned.into_inner().clone(), |id| (*id).clone());
            stop(cancel, config.as_deref(), &host, &id, &token, true);
            std::process::exit(cleanup::exit_status_for(signal));
        });
    }

    let mut draws = 1;
    let started = loop {
        match start(&ssh, host, id.clone(), &token, request) {
            Err(error) if crate::run::id_in_use(&error) && draws < crate::run::ID_DRAWS => {
                draws += 1;
                id = crate::run::draw_id();
                if let Ok(mut named) = named.lock() {
                    *named = id.clone();
                }
            }
            started => break started,
        }
    };
    if let Err(error) = started {
        park_if_signalled(&signals);
        // Another job's: nothing of ours exists, and stopping it ends that job.
        if crate::run::id_in_use(&error) {
            return Err(error);
        }
        if matches!(
            error.downcast_ref::<MuleError>(),
            Some(MuleError::NoMaster { .. })
        ) {
            eprintln!("mule: {error}");
            return Ok(EXIT_NO_MASTER);
        }
        // The dispatch may have landed before the reply was lost.
        stop(cancel, config.as_deref(), host, &id, &token, false);
        return Err(error);
    }

    let result = finish_coded(
        &ssh,
        host,
        &id,
        SESSION_END_WAIT,
        &|interval| {
            if signals.wait(Some(interval)).is_some() {
                // The signal thread is cleaning up and about to exit the
                // process. Returning would spin probes -- locked ssh calls --
                // for nothing in the meantime.
                cleanup::park();
            }
        },
        &mut std::io::stdout().lock(),
        &mut std::io::stderr().lock(),
        strict,
    );
    if result.is_err() {
        park_if_signalled(&signals);
        // No id was ever printed, so nobody else can remove this job.
        stop(cancel, config.as_deref(), host, &id, &token, false);
    }
    result
}
