use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};

use crate::config::Host;
use crate::errors::MuleError;
use crate::transport::{Output, Transport};
use crate::wrapper::JobId;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum State {
    Running,
    Done(i32),
    Orphan,
    Missing,
}

/// Why mule ended a job, from the `cause` file `kill` and the watchdog write
/// before their `rc`.
///
/// The code alone cannot say: a command may exit 124 or 137 by itself (a
/// nested `timeout`, an OOM kill), and its cut-off log then passed for one
/// mule had cut off and already reported.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cause {
    Killed,
    TimedOut,
}

impl Cause {
    fn name(self) -> &'static str {
        match self {
            Self::Killed => "killed",
            Self::TimedOut => "timed_out",
        }
    }

    /// The code mule records for it.
    pub fn code(self) -> i32 {
        match self {
            Self::Killed => crate::errors::EXIT_KILLED,
            Self::TimedOut => crate::errors::EXIT_CAPPED,
        }
    }

    /// The shell commands that end the job in `dir` (quoted) for this cause, if
    /// it has no `rc` yet: `cause`, then the `rc` that goes with it.
    ///
    /// `kill` and the watchdog can overlap, and each used to write its own
    /// pair: one's `cause` beside the other's `rc` explained nothing. So the
    /// first `cause` stands, and both writers record *its* code. The loser
    /// writes `rc` too, rather than leave it to the winner: `kill` ends the
    /// watchdog's session, maybe between its two writes.
    ///
    /// `ln` is what decides: it fails if `cause` exists, and publishes a whole
    /// file, where a `set -C` redirection cut off by that same kill leaves an
    /// empty `cause` nobody can read. On a filesystem without hard links it
    /// fails with no `cause` there, and a rename does.
    pub(crate) fn record(self, dir: &str) -> String {
        let name = self.name();
        format!(
            "if [ ! -f {dir}/rc ]; then \
               echo {name} > {dir}/cause.{name} && \
                 {{ ln {dir}/cause.{name} {dir}/cause 2>/dev/null || [ -f {dir}/cause ] || \
                    mv -f {dir}/cause.{name} {dir}/cause; }}; \
               rm -f {dir}/cause.{name}; \
               mule_c=; {{ read -r mule_c < {dir}/cause; }} 2>/dev/null; \
               case $mule_c in {killed}) mule_c={killed_rc};; {capped}) mule_c={capped_rc};; \
                 *) mule_c={own};; esac; \
               [ -f {dir}/rc ] || {{ echo $mule_c > {dir}/rc.{name} && \
                 mv -f {dir}/rc.{name} {dir}/rc; }}; \
             fi",
            killed = Self::Killed.name(),
            killed_rc = Self::Killed.code(),
            capped = Self::TimedOut.name(),
            capped_rc = Self::TimedOut.code(),
            own = self.code(),
        )
    }

    /// A script's `cause=` value, empty for none.
    pub(crate) fn parse(value: &str) -> Result<Option<Self>> {
        Ok(match value {
            "" => None,
            "killed" => Some(Self::Killed),
            "timed_out" => Some(Self::TimedOut),
            other => bail!("invalid cause in reply: {other:?}"),
        })
    }

    /// Did mule cut off a job that ended with `code`? A cause beside a code
    /// mule never records lost its race: the command ended first and recorded
    /// its own. Either cause goes with either of mule's codes: an older mule's
    /// `kill` and watchdog could overlap and leave one's beside the other's.
    pub fn explains(cause: Option<Self>, code: i32) -> bool {
        cause.is_some()
            && [Self::Killed, Self::TimedOut]
                .map(Self::code)
                .contains(&code)
    }
}

/// Sets `$cause` from `$d/cause`, for a snippet on [`crate::remote::PRELUDE`].
pub(crate) const READ_CAUSE: &str = "cause=; \
    if mule_regular \"$d\"/cause cause; then mule_read \"$d\"/cause cause; cause=$REPLY; fi; \
    case $cause in ''|killed|timed_out) ;; *) mule_u \"unknown cause in $d/cause: $cause\";; esac";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Probe {
    pub state: State,
    /// Set if mule ended the job, or tried to: see [`Cause::explains`].
    pub cause: Option<Cause>,
    pub runtime_secs: Option<u64>,
    /// Whether the job's tmux session still exists. Independent of `state`: a
    /// job with `rc` is `Done` while its session lives on until the whole log
    /// pipeline has drained, and `exec` waits on exactly that gap.
    pub alive: bool,
    /// Whether the log pipeline finalized: it wrote `drained`, its last act
    /// after the log and the `truncated` marker. The session's absence is not
    /// this: `kill` destroys a pipeline still holding bytes past the cap, and a
    /// session gone that way read as drained, so a capped prefix passed for a
    /// whole result.
    pub drained: bool,
    pub log_size: u64,
    pub bytes: Vec<u8>,
}

/// Ask for state only, fetching no log bytes.
///
/// A plain `wait` wants `rc`, not output, and shipping the log to discard it
/// would hold the lock for the transfer. Expressed as its own type rather than
/// a sentinel offset: passing `u64::MAX` overflowed the `+1` that `tail -c +N`
/// needs and produced `tail: Invalid argument`, which surfaced as a spurious
/// "lost contact while waiting" on every `--wait --no-tail`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fetch {
    Offset(u64),
    StateOnly,
    /// State plus the pane's current screen in `bytes` (`capture-pane`), or
    /// the saved final screen once the pane is gone. For the lease, which
    /// mirrors the remote screen while mu's startup scan reads it: folding the
    /// capture in keeps that one locked call per tick, not two.
    Screen,
}

impl Fetch {
    /// The `tail -c +N` argument, or `None` when no bytes are wanted.
    fn tail_arg(self) -> Option<u64> {
        match self {
            // `tail -c +N` is 1-based, so byte offset 0 is `+1`. Saturating at
            // the top keeps a nonsensical offset from wrapping into a valid
            // one; it reads the last byte instead of the whole file.
            Fetch::Offset(n) => Some(n.saturating_add(1)),
            Fetch::StateOnly | Fetch::Screen => None,
        }
    }

    /// The command that fills the `bytes:` section of the reply.
    fn bytes_command(self, socket: &str, id: &str) -> String {
        match self {
            // Never the transcript as a fallback: raw redraw bytes are not a
            // readable screen (TUI-jobs spec, `mule tail` contract). A live
            // pane is captured; a pane that went between the session read
            // and the capture leaves its saved screen, which is read only as
            // a regular file. Anything else cannot tell.
            Fetch::Screen => format!(
                "if [ \"$alive\" = 1 ]; then \
                   tmux -L {socket} capture-pane -p -J -t mule-{id} 2>/dev/null \
                   || {{ mule_regular \"$d\"/screen screen && {{ cat \"$d\"/screen || mule_u \"cannot read $d/screen\"; }}; }} \
                   || mule_u \"cannot capture mule-{id}\"; \
                 elif mule_regular \"$d\"/screen screen; then \
                   cat \"$d\"/screen || mule_u \"cannot read $d/screen\"; \
                 fi"
            ),
            other => match other.tail_arg() {
                Some(n) => format!(
                    "if mule_regular \"$d\"/log log; then \
                       tail -c +{n} \"$d\"/log || mule_u \"cannot read $d/log\"; fi"
                ),
                None => "true".to_string(),
            },
        }
    }
}

pub fn probe(t: &dyn Transport, host: &Host, id: &JobId, from: impl Into<Fetch>) -> Result<Probe> {
    parse_probe(id, t.run(host, &probe_script(host, Some(id), from.into()))?)
}

/// [`probe`], given up at `deadline`: `None` if the host's queue or the host
/// itself did not answer by then.
pub fn probe_by(
    t: &dyn Transport,
    host: &Host,
    id: &JobId,
    from: impl Into<Fetch>,
    deadline: Instant,
) -> Result<Option<Probe>> {
    t.run_by(host, &probe_script(host, Some(id), from.into()), deadline)?
        .map(|output| parse_probe(id, output))
        .transpose()
}

/// How long a host that missed a deadline has to show it still answers.
/// Longer than a settle: it may only have a long queue, and the job's output
/// is still to be read.
const ANSWER_WAIT: Duration = Duration::from_secs(15);

/// Does the host still answer? Asked once a probe of a finished job went
/// unanswered, before the read of its output, which has no deadline of its own
/// (a large log on a slow link takes what it takes) and would wait forever.
pub(crate) fn answers(t: &dyn Transport, host: &Host, id: &JobId) -> Result<bool> {
    let deadline = Instant::now() + ANSWER_WAIT;
    Ok(probe_by(t, host, id, Fetch::StateOnly, deadline)?.is_some())
}

pub(crate) fn probe_script(host: &Host, id: Option<&JobId>, from: Fetch) -> String {
    // With no fixed ID, the batch passes a validated ID as $1.
    let id = id.map_or("$1", JobId::as_str);
    let dir = crate::wrapper::state_dir_of(id);
    // `alive` is read BEFORE `rc`, never after. Every path that ends a job
    // writes `rc` before its session goes (the wrapper's last act; `kill`
    // and the watchdog write it before `kill-session`), so "no session, then
    // no rc" can only be an orphan. The other order is a race: `rc` read
    // empty, the job finishes, `has-session` misses -- a done job reported as
    // an orphan. Under 3 parallel layer-3 suites the lease hit it 3 of 3 (a
    // job ending `exit 7` read as exit 5; `rc` held 7 a moment later), since
    // a loaded tmux client widens the gap. `list_script` reads the live set
    // first for the same reason.
    // Fail closed (SPEC § Remote snippets fail closed, [`crate::remote`]):
    // every external command's status is checked, and only a proof makes an
    // absence. `missing` is `rm`'s proof -- the state dir seen not to exist,
    // and neither `mule-<id>` nor `watch-<id>` in a session list tmux gave.
    // `orphan` is a dir, no session, an `rc` seen not to exist, a `cmd`
    // that does (a dir with no `cmd` is a lease's claim not yet started) and no `pending`. `running` is a session, no `rc` and no
    // `pending`: a dispatch that did not complete may have left a session
    // that never runs the command (a TUI one hung on `wait-for` whose
    // rollback could not kill it), so with `pending` there is no state to
    // give until `rc` lands. `done` is an `rc` read as a regular file whose
    // whole content is a number. Everything else stops the script with
    // `CANNOT_TELL`.
    //
    // One `list-sessions`, read before `rc` (see above), answers both
    // session questions; `has-session` exits 1 for a protocol mismatch as
    // for a missing session, so it was never a proof.
    format!(
        "{prelude}\
         mule_socket={socket}; d={dir}; \
         if mule_absent \"$d\" \"state dir\"; then \
           mule_sessions; \
           if mule_has mule-{id} || mule_has watch-{id}; then \
             mule_u \"the state dir is gone but a session for the job is not proven gone\"; fi; \
           printf 'exists=0\\nrc=\\nalive=0\\nwatch=0\\nruntime=\\nsize=0\\nbytes:\\n'; exit 0; \
         fi; \
         [ -d \"$d\" ] || mule_u \"state path $d is not a directory\"; \
         printf 'exists=1\\n'; \
         mule_sessions; alive=0; watch=0; \
         if mule_has mule-{id}; then alive=1; fi; \
         if mule_has watch-{id}; then watch=1; fi; \
         rc=; \
         if mule_regular \"$d\"/rc rc; then \
           mule_read \"$d\"/rc rc; rc=$REPLY; \
           case $rc in ''|*[!0-9]*) mule_u \"rc $d/rc is not a number: $rc\";; esac; \
         elif mule_regular \"$d\"/pending pending; then \
           mule_u \"the job's dispatch did not complete (pending); if it is not still dispatching: mule rm {id}\"; \
         elif [ $alive = 0 ]; then \
           mule_regular \"$d\"/cmd cmd || mule_u \"the job is reserved but has not started (no cmd); if its lease is gone: mule rm {id}\"; \
         fi; \
         printf 'rc=%s\\nalive=%s\\nwatch=%s\\n' \"$rc\" $alive $watch; \
         runtime=; \
         if mule_regular \"$d\"/cmd cmd; then \
           mule_mtime \"$d\"/cmd; start=$REPLY; end=; \
           if [ -n \"$rc\" ]; then mule_mtime \"$d\"/rc; end=$REPLY; \
           elif [ $alive = 1 ]; then mule_now; end=$REPLY; fi; \
           if [ -n \"$end\" ]; then runtime=$((end - start)); [ $runtime -lt 0 ] && runtime=0; fi; \
         fi; \
         printf 'runtime=%s\\n' \"$runtime\"; \
         drained=0; if mule_regular \"$d\"/drained drained; then drained=1; fi; \
         printf 'drained=%s\\n' $drained; \
         if [ -n \"$rc\" ]; then {READ_CAUSE}; printf 'cause=%s\\n' \"$cause\"; fi; \
         mule_size \"$d\"/log log; printf 'size=%s\\n' $REPLY; \
         printf 'bytes:\\n'; {bytes}",
        prelude = crate::remote::PRELUDE,
        socket = host.tmux_socket,
        bytes = from.bytes_command(&host.tmux_socket, id)
    )
}

pub(crate) fn parse_probe(id: &JobId, mut output: Output) -> Result<Probe> {
    if output.code == crate::remote::CANNOT_TELL {
        let why = output
            .stderr
            .lines()
            .find_map(|line| line.strip_prefix("mule: cannot tell: "))
            .unwrap_or("the probe could not tell")
            .trim()
            .to_string();
        return Err(MuleError::Unverifiable {
            id: id.to_string(),
            why,
        }
        .into());
    }
    if output.code != 0 {
        bail!("probe failed: {}", output.stderr.trim());
    }

    const MARKER: &[u8] = b"bytes:\n";
    let marker = output
        .stdout
        .windows(MARKER.len())
        .position(|window| window == MARKER)
        .context("invalid probe reply: missing bytes marker")?;
    let bytes = output.stdout[marker + MARKER.len()..].to_vec();
    output.stdout.truncate(marker);

    let mut exists = None;
    let mut rc = None;
    let mut alive = None;
    let mut watch = false;
    let mut runtime_secs = None;
    let mut log_size = None;
    let mut drained = false;
    let mut cause = None;
    for line in output.text().lines() {
        if let Some(value) = line.strip_prefix("exists=") {
            exists = Some(probe_flag("exists", value)?);
        } else if let Some(value) = line.strip_prefix("rc=") {
            if !value.is_empty() {
                rc = Some(value.parse::<i32>().context("invalid rc in probe reply")?);
            }
        } else if let Some(value) = line.strip_prefix("alive=") {
            alive = Some(probe_flag("alive", value)?);
        } else if let Some(value) = line.strip_prefix("watch=") {
            watch = probe_flag("watch", value)?;
        } else if let Some(value) = line.strip_prefix("runtime=") {
            if !value.is_empty() {
                runtime_secs = Some(value.parse().context("invalid runtime in probe reply")?);
            }
        } else if let Some(value) = line.strip_prefix("drained=") {
            drained = probe_flag("drained", value)?;
        } else if let Some(value) = line.strip_prefix("cause=") {
            cause = Cause::parse(value)?;
        } else if let Some(value) = line.strip_prefix("size=") {
            log_size = Some(
                value
                    .trim()
                    .parse()
                    .context("invalid size in probe reply")?,
            );
        }
    }

    let exists = exists.context("invalid probe reply: missing exists")?;
    let alive = alive.context("invalid probe reply: missing alive")?;
    let state = match (exists, rc, alive) {
        (false, None, false) if !watch => State::Missing,
        (false, _, _) => bail!("invalid probe reply: artifacts or sessions for an absent job"),
        (true, Some(code), _) => State::Done(code),
        (true, None, true) => State::Running,
        (true, None, false) => State::Orphan,
    };
    Ok(Probe {
        state,
        cause,
        runtime_secs,
        alive,
        drained,
        log_size: log_size.context("invalid probe reply: missing size")?,
        bytes,
    })
}

// The script signals unverifiable facts with CANNOT_TELL, not with a value
// in a successful reply.
fn probe_flag(name: &str, value: &str) -> Result<bool> {
    match value {
        "0" => Ok(false),
        "1" => Ok(true),
        _ => bail!("invalid {name} in probe reply"),
    }
}

pub fn next_interval(current: Duration, new_bytes: bool) -> Duration {
    if new_bytes {
        Duration::from_secs(1)
    } else {
        current.saturating_mul(2).min(Duration::from_secs(5))
    }
}

impl From<u64> for Fetch {
    fn from(offset: u64) -> Self {
        Fetch::Offset(offset)
    }
}
