use std::io::Write;
use std::time::{Duration, Instant};

use anyhow::{Result, bail};

use crate::config::Host;
use crate::errors::MuleError;
use crate::exec::{SESSION_END_WAIT, SETTLE_INTERVAL};
use crate::probe::{Cause, Fetch, State, answers, next_interval, probe, probe_by};
use crate::transport::{Output, Transport};
use crate::wrapper::{JobId, state_dir};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Selection {
    LastBytes,
    All,
    Lines(u64),
}

pub fn is_tui(transport: &dyn Transport, host: &Host, id: &JobId) -> Result<bool> {
    crate::errors::require_master(transport, host)?;
    let output = transport.run(host, &format!("cat {}/mode 2>/dev/null", state_dir(id)))?;
    Ok(output.code == 0 && output.stdout == b"tui\n")
}

/// Read a TUI's live pane or saved screen, and an ordinary job's log.
///
/// The TUI branch never names the transcript. If a pane vanishes before its
/// final capture, raw terminal redraw bytes are not a readable substitute.
pub fn once_mode_aware(
    transport: &dyn Transport,
    host: &Host,
    id: &JobId,
    selection: Selection,
    out: &mut dyn Write,
) -> Result<()> {
    crate::errors::require_master(transport, host)?;
    let output = transport.run(host, &mode_aware_script(host, Some(id), selection))?;
    check_mode_aware_exit(id, &output)?;
    if !output.stderr.is_empty() {
        eprint!("{}", output.stderr);
    }
    let (bytes, capped) = mode_aware_body(&output.stdout)?;
    write_log(host, bytes, capped, out)
}

pub(crate) fn mode_aware_script(host: &Host, id: Option<&JobId>, selection: Selection) -> String {
    // With no fixed ID, the batch passes a validated ID as $1.
    let id = id.map_or("$1", JobId::as_str);
    let dir = crate::wrapper::state_dir_of(id);
    let read = selection_command(selection, &dir);
    format!(
        "if [ ! -d {dir} ]; then exit 44; \
         elif [ \"$(cat {dir}/mode 2>/dev/null)\" = tui ]; then \
           printf '\\036'; \
           if tmux -L {socket} capture-pane -p -J -t mule-{id} 2>/dev/null; then :; \
           elif [ -f {dir}/screen ]; then cat {dir}/screen; \
           else echo 'mule: TUI pane is gone and no saved screen is available' >&2; fi; \
         else printf '\\037'; {read}; printf '\\037%s' \"$(cat {dir}/truncated 2>/dev/null)\"; fi",
        socket = host.tmux_socket,
    )
}

pub(crate) fn check_mode_aware_exit(id: &JobId, output: &Output) -> Result<()> {
    if output.code == 44 {
        return Err(MuleError::MissingJob { id: id.to_string() }.into());
    }
    if output.code != 0 {
        bail!("tail failed: {}", output.stderr.trim());
    }
    Ok(())
}

pub(crate) fn mode_aware_body(bytes: &[u8]) -> Result<(&[u8], bool)> {
    match bytes.split_first() {
        Some((0x1e, bytes)) => Ok((bytes, false)),
        Some((0x1f, bytes)) => Ok(split_transcript(bytes)),
        _ => bail!("tail returned an invalid mode marker"),
    }
}

/// How much a one-shot `tail` reads: the help's "last 64KB". Payload size is
/// lock hold time, so this is deliberately conservative until measurements
/// from real suite logs justify a different cap.
const LAST_BYTES: u64 = 64 * 1024;

fn selection_command(selection: Selection, dir: &str) -> String {
    match selection {
        Selection::LastBytes => format!("tail -c {LAST_BYTES} {dir}/log"),
        Selection::All => format!("cat {dir}/log"),
        Selection::Lines(lines) => format!("tail -n {lines} {dir}/log"),
    }
}

fn write_transcript(host: &Host, bytes: &[u8], out: &mut dyn Write) -> Result<()> {
    let (body, truncated) = split_transcript(bytes);
    write_log(host, body, truncated, out)
}

fn split_transcript(bytes: &[u8]) -> (&[u8], bool) {
    match bytes.iter().rposition(|&b| b == 0x1f) {
        Some(i) => (&bytes[..i], bytes[i + 1..] == *b"1"),
        None => (bytes, false),
    }
}

fn write_log(host: &Host, body: &[u8], truncated: bool, out: &mut dyn Write) -> Result<()> {
    out.write_all(body)?;
    if truncated {
        let _ = writeln!(
            std::io::stderr(),
            "mule: log was capped at {} bytes; the job ran to completion but later output was discarded\n  the log holds stdout and stderr merged, in the order the job wrote them; redirect inside your command to separate them",
            host.max_log_bytes
        );
    }
    Ok(())
}

pub fn once(
    transport: &dyn Transport,
    host: &Host,
    id: &JobId,
    selection: Selection,
    out: &mut dyn Write,
) -> Result<()> {
    crate::errors::require_master(transport, host)?;
    let dir = state_dir(id);
    let read = selection_command(selection, &dir);
    // Ask about truncation in the SAME round trip -- a second call would take
    // the lock twice to answer a question that is one byte on disk.
    let script = format!(
        "[ -d {dir} ] || exit 44; {read}; printf '\\037%s' \"$(cat {dir}/truncated 2>/dev/null)\""
    );
    let output = transport.run(host, &script)?;
    if output.code == 44 {
        return Err(MuleError::MissingJob { id: id.to_string() }.into());
    }
    if output.code != 0 {
        bail!("tail failed: {}", output.stderr.trim());
    }

    write_transcript(host, &output.stdout, out)
}

pub fn follow(
    transport: &dyn Transport,
    host: &Host,
    id: &JobId,
    from: u64,
    out: &mut dyn Write,
) -> Result<i32> {
    wait_loop(
        transport,
        host,
        id,
        Fetch::Offset(from),
        Some(out),
        None,
        true,
    )
    .map(|ended| ended.code)
}

pub fn follow_deferred(
    transport: &dyn Transport,
    host: &Host,
    id: &JobId,
    out: &mut dyn Write,
) -> Result<i32> {
    let ended = wait_loop(transport, host, id, Fetch::StateOnly, None, None, true)?;
    // The read has no deadline: a large log takes what it takes. So not from
    // a host that no longer answers; `wait_loop` has said where the log is.
    let dropped = |error: anyhow::Error| error.context(MuleError::Dropped { id: id.to_string() });
    if ended.answered || answers(transport, host, id).map_err(dropped)? {
        once(transport, host, id, Selection::All, out)?;
    }
    Ok(ended.code)
}

pub fn wait_only(
    transport: &dyn Transport,
    host: &Host,
    id: &JobId,
    timeout: Option<u64>,
) -> Result<i32> {
    // Ask for state only: a plain wait wants rc, not output, so shipping the
    // log to discard it would hold the lock for the transfer.
    wait_loop(
        transport,
        host,
        id,
        Fetch::StateOnly,
        None,
        timeout.map(Duration::from_secs),
        false,
    )
    .map(|ended| ended.code)
}

/// How [`wait_loop`] saw a job end.
struct Ended {
    code: i32,
    /// Whether the last probe was answered.
    answered: bool,
}

/// Poll until the job ends, streaming to `out`; with `settle`, for a caller
/// that reads the log, until the log has ended too.
fn wait_loop(
    transport: &dyn Transport,
    host: &Host,
    id: &JobId,
    mut from: Fetch,
    mut out: Option<&mut dyn Write>,
    timeout: Option<Duration>,
    settle: bool,
) -> Result<Ended> {
    let answered = |code| Ended {
        code,
        answered: true,
    };
    let started = Instant::now();
    let mut interval = Duration::from_secs(1);
    // The job as first seen ended, and until when to wait for its log. From
    // when it was seen, not when that probe began, as in `exec`: a probe
    // queued past the bound would then allow no other.
    let mut finished: Option<Finished> = None;
    loop {
        // Once the code is known the wait is for the log's last bytes only, so
        // the bound covers the probe too, its place in the host's queue
        // included: one stuck behind another caller, or on a host that had
        // stopped answering, held back a code already in hand.
        let result = match &finished {
            None => probe(transport, host, id, from).map(Some),
            Some(job) => probe_by(transport, host, id, from, job.until),
        }
        .map_err(|error| error.context(MuleError::Dropped { id: id.to_string() }))?;
        let Some(result) = result else {
            let job = finished.expect("only a finished job's probe has a deadline");
            return Ok(Ended {
                code: job.unfinished(id, false),
                answered: false,
            });
        };
        let new_bytes = !result.bytes.is_empty();
        if let Some(writer) = out.as_deref_mut() {
            writer.write_all(&result.bytes)?;
        }
        // Advance by bytes received, not the reported remote size: a truncated
        // response must not create a permanent hole in streamed output. A
        // state-only wait has no offset to advance.
        if let Fetch::Offset(offset) = from {
            from = Fetch::Offset(offset.saturating_add(result.bytes.len() as u64));
        }

        match result.state {
            // `rc` and `log` are written by different ends of a pipeline, so
            // `rc` can land while the log's final bytes are still in flight --
            // measured: rc present with the log file not yet created. Returning
            // on the first `Done` therefore dropped the output of any job short
            // enough to finish inside one probe interval, which is most of
            // them: `mule run --wait ls` printed the id and nothing else. One
            // more read was not enough either: a process the command leaves
            // holding its stdout keeps the pipeline open, and macOS's `head`
            // writes nothing out until it closes, so `echo early; (sleep 4;
            // echo late) & exit 0` printed neither line.
            //
            // So go on until the pipeline says it is through, or its session
            // is gone. The probe looks at both before it reads the log, so its
            // own bytes are then the last. Bounded, as in `exec`: a job may
            // leave a server running for good.
            State::Done(code) => {
                if !settle || result.drained {
                    return Ok(answered(code));
                }
                let job = finished.get_or_insert_with(|| Finished {
                    code,
                    cause: result.cause,
                    until: Instant::now() + SESSION_END_WAIT,
                });
                if !result.alive {
                    return Ok(answered(job.unfinished(id, true)));
                }
                std::thread::sleep(SETTLE_INTERVAL);
                if Instant::now() >= job.until {
                    return Ok(answered(job.unfinished(id, false)));
                }
                continue;
            }
            State::Orphan => {
                return Err(MuleError::Orphan { id: id.to_string() }.into());
            }
            State::Missing => {
                // Removed while its log settled: the code is known all the same.
                if let Some(job) = finished {
                    return Ok(answered(job.unfinished(id, true)));
                }
                return Err(MuleError::MissingJob { id: id.to_string() }.into());
            }
            State::Running => {}
        }
        if timeout.is_some_and(|limit| started.elapsed() >= limit) {
            return Err(MuleError::Timeout { id: id.to_string() }.into());
        }
        let sleep = timeout
            .map(|limit| interval.min(limit.saturating_sub(started.elapsed())))
            .unwrap_or(interval);
        std::thread::sleep(sleep);
        interval = next_interval(interval, new_bytes);
    }
}

/// A job that has ended, whose log has not been seen to.
struct Finished {
    code: i32,
    cause: Option<Cause>,
    until: Instant,
}

impl Finished {
    /// The job's code, after saying that what was printed may lack its last
    /// bytes: its session went without finalizing the log (`gone`), or the log
    /// was still open at the bound. Silent for a log that ended because mule
    /// cut the job off, which the code already says. Fallible: the code still
    /// has to come out over a dead tty.
    fn unfinished(&self, id: &JobId, gone: bool) -> i32 {
        let mut err = std::io::stderr();
        let _ = if !gone {
            writeln!(
                err,
                "mule: job {id} ended but its log was not seen to within {}s: a process it left behind may still hold it; what was printed may be incomplete\n  later: mule tail {id}",
                SESSION_END_WAIT.as_secs()
            )
        } else if Cause::explains(self.cause, self.code) {
            Ok(())
        } else {
            writeln!(
                err,
                "mule: the log of job {id} was not finalized; what was printed may be incomplete"
            )
        };
        self.code
    }
}
