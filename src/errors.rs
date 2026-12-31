use anyhow::Error as AnyhowError;
use anyhow::Result;
use thiserror::Error;

pub const EXIT_NO_MASTER: i32 = 3;
pub const EXIT_TIMEOUT: i32 = 4;
pub const EXIT_ORPHAN: i32 = 5;
pub const EXIT_DROPPED: i32 = 6;
/// `mule exec` only: the output is incomplete -- truncated at `max_log_bytes`,
/// or a process still holds the job's stdout -- so what was printed is partial.
/// Reported instead of the job's own code so a caller that
/// parses stdout can never mistake a prefix for the whole answer.
pub const EXIT_TRUNCATED: i32 = 7;

/// The rc of a job its `--max-secs` watchdog stopped.
pub const EXIT_CAPPED: i32 = 124;
/// The rc of a job `mule kill` stopped.
pub const EXIT_KILLED: i32 = 137;

/// Under `--strict-codes` only: a command's own exit 3 comes out as this, so 3
/// then always means mule's handback (no master: stop and ask a human). 8 is
/// the lowest code mule produces nowhere else (0-7, 124, 125, 129, 130, 137, 143 are
/// taken). A command can still exit 8 itself and mule does not touch it, so the
/// code alone proves little; the first stderr line `mule: command exited 3
/// (remapped to 8)` is what tells the two apart.
pub const EXIT_COMMAND_3: i32 = 8;

/// The stderr line that gives the command's real code back under
/// `--strict-codes`; `None` when `code` is not remapped.
pub fn strict_note(code: i32) -> Option<String> {
    (code == EXIT_NO_MASTER)
        .then(|| format!("mule: command exited {code} (remapped to {EXIT_COMMAND_3})"))
}

/// A command's code as `--strict-codes` reports it. Call only on a code the
/// command produced, never on mule's own handback.
pub fn strict_code(code: i32) -> i32 {
    if code == EXIT_NO_MASTER {
        EXIT_COMMAND_3
    } else {
        code
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum MuleError {
    #[error(
        "no control master for {host}\n  \
         {}\n  \
         a human may need to tap a hardware key; ask rather than retrying",
        master_command_line(socket, target)
    )]
    NoMaster {
        host: String,
        socket: String,
        target: String,
    },
    #[error(
        "the master is down or its one slot is held\n  run ssh -O check with mule's configured ControlPath to tell which"
    )]
    SessionChannelBusy,
    /// The master refused to open a session, proven from ssh's OWN log (`-E`),
    /// with nothing on stdout: the remote script never started, so running it
    /// again cannot run it twice. Internal: [`crate::transport::Transport::run`]
    /// re-queues on it and reports [`MuleError::SessionChannelBusy`] once its
    /// recovery budget is spent, so a caller never sees this variant.
    #[error("the master refused a session before the script started")]
    MuxRefusedPreExec,
    #[error(
        "the local ssh agent is unreachable; ssh-add -l cannot use SSH_AUTH_SOCK\n  re-establish or re-attach the agent; an authentication prompt may be waiting where you cannot see it"
    )]
    SshAgentUnreachable,
    #[error(
        "the local ssh agent has no keys loaded\n  add the required key with ssh-add; an authentication prompt may be waiting where you cannot see it"
    )]
    SshAgentHasNoKeys,
    #[error(
        "keyboard-interactive authentication failed; this is either a local ssh-agent problem or a busy control-master channel\n  run ssh-add -l, then ssh -O check with mule's configured ControlPath"
    )]
    KeyboardInteractiveAmbiguous,
    /// A `-O forward` exited 0 and left nothing listening: the master's forward
    /// table disagrees with reality, and only a master restart recovers (SPEC §
    /// Leases). Exit 3 because it needs the same human act as a missing master,
    /// and a caller must treat it the same way: stop and ask.
    #[error(
        "forward table for {host} is wedged ({local} is not listening after a forward); \
         a human must restart the master\n  \
         run: {exit}\n  \
         then: {open}\n  \
         a human may need to tap a hardware key; ask rather than retrying"
    )]
    ForwardWedged {
        host: String,
        local: String,
        exit: String,
        open: String,
    },
    #[error("timed out waiting for job {id}; it is still running")]
    Timeout { id: String },
    #[error("job {id} is orphaned; no rc will ever arrive")]
    Orphan { id: String },
    #[error("job {id} not found")]
    MissingJob { id: String },
    /// A dispatch or a claim drew an id that another job has. It started
    /// nothing and touched nothing of that job's, so its caller draws another
    /// id, and must never `rm` this one.
    #[error("job id {id} is already in use")]
    IdInUse { id: String },
    /// The probe could not prove the job's state: a check that would make it
    /// `missing` or `orphan` failed for a reason other than absence (an
    /// unsearchable parent, a tmux protocol mismatch). `poll --json` reports
    /// it as `unknown`; every other verb fails, exit 1, as before.
    #[error("cannot tell the state of job {id}: {why}")]
    Unverifiable { id: String, why: String },
    #[error("lost contact while waiting; the job continues\n  resume: mule tail {id}")]
    Dropped { id: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentState {
    Keys,
    NoKeys,
    Unreachable,
    Unknown,
}

/// Does ssh's log carry the mux client's own refusal to open a session?
///
/// What ssh logs (measured, OpenSSH 10.3, identical at the default level and
/// at -v/-vv/-vvv): `mux_client_request_session: session request failed:
/// Session open refused by peer`, as a message of its own.
///
/// Anchored to the start of one of ssh's messages, never a substring: under a
/// command-line `-vvv` ssh echoes its argv (`debug3: Started with: ...`) into
/// the same log, so a script that merely mentions the refusal put the text
/// there, and an unanchored match re-ran that script 14 times (measured).
/// Messages are split on `\r\n` because ssh ends every one with it (measured,
/// all levels), while an argv newline is echoed as a bare `\n` and stays
/// inside the echo. Only an argv holding a literal `\r\n` before the refusal
/// line, under `-vvv`, could still fool it; mule passes no `-v`, and its
/// scripts are `\n`-joined text around base64. Any miss is the safe direction:
/// the call is reported as it came back, never retried.
fn mux_refused(ssh_log: &str) -> bool {
    diagnostics(ssh_log)
        .any(|message| message.starts_with("mux_client_request_session: session request failed"))
}

/// ssh's messages in its `-E` log, minus its `debugN:` tracing, which can
/// quote anything (the argv echo above) and is never itself a diagnostic.
fn diagnostics(ssh_log: &str) -> impl Iterator<Item = &str> {
    ssh_log
        .split("\r\n")
        .filter(|message| !message.starts_with("debug"))
}

/// Classify ssh's own `-E` log; see [`classify_attempt`].
pub fn classify(ssh_log: &str, agent_state: impl FnOnce() -> AgentState) -> Option<MuleError> {
    if mux_refused(ssh_log) {
        return Some(MuleError::SessionChannelBusy);
    }
    // A substring within a message: ssh prefixes this one with `user@host: `.
    if !diagnostics(ssh_log).any(|message| {
        message
            .to_ascii_lowercase()
            .contains("permission denied (keyboard-interactive)")
    }) {
        return None;
    }
    Some(match agent_state() {
        AgentState::Keys => MuleError::SessionChannelBusy,
        AgentState::NoKeys => MuleError::SshAgentHasNoKeys,
        AgentState::Unreachable => MuleError::SshAgentUnreachable,
        AgentState::Unknown => MuleError::KeyboardInteractiveAmbiguous,
    })
}

/// Classify one ssh call from ssh's own log and the remote's stdout.
///
/// `ssh_log` must be what `ssh -E` wrote, never the remote stderr. Remote
/// stderr has no provenance: a script that ran can print the refusal text and
/// exit 255, and treating that as a refusal re-ran it -- measured, two calls,
/// two side effects. `-E` sends ssh's diagnostics to a file and leaves the
/// remote's stderr on the pipe, so the spoof stays on stderr and the log stays
/// empty (measured).
///
/// Retryable ([`MuleError::MuxRefusedPreExec`]) only for a mux refusal with
/// empty stdout. Refusal with output means something ran, so it is reported
/// busy and never retried; everything else maps as [`classify`] does.
pub fn classify_attempt(
    ssh_log: &str,
    stdout: &[u8],
    agent_state: impl FnOnce() -> AgentState,
) -> Option<MuleError> {
    if mux_refused(ssh_log) && stdout.is_empty() {
        return Some(MuleError::MuxRefusedPreExec);
    }
    classify(ssh_log, agent_state)
}

pub fn exit_code(error: &AnyhowError) -> i32 {
    match error.downcast_ref::<MuleError>() {
        Some(MuleError::NoMaster { .. } | MuleError::ForwardWedged { .. }) => EXIT_NO_MASTER,
        Some(MuleError::Timeout { .. }) => EXIT_TIMEOUT,
        Some(MuleError::Orphan { .. }) => EXIT_ORPHAN,
        Some(MuleError::Dropped { .. }) => EXIT_DROPPED,
        Some(
            MuleError::MissingJob { .. }
            | MuleError::IdInUse { .. }
            | MuleError::Unverifiable { .. }
            | MuleError::SessionChannelBusy
            | MuleError::MuxRefusedPreExec
            | MuleError::SshAgentUnreachable
            | MuleError::SshAgentHasNoKeys
            | MuleError::KeyboardInteractiveAmbiguous,
        )
        | None => 1,
    }
}

/// Refuse to proceed without a control master, naming the command that opens
/// one.
///
/// Every job verb needs this, not just `run`: without it `poll`, `wait`,
/// `tail`, `kill` and `rm` fell through to ssh and reported a generic failure
/// with exit 1, instead of the documented exit 3 and the recovery command. The
/// exception is `mule host list`, whose whole job is to *report* which hosts
/// have a master.
pub fn require_master(
    t: &dyn crate::transport::Transport,
    host: &crate::config::Host,
) -> Result<()> {
    if t.master_alive(host) {
        return Ok(());
    }
    Err(no_master(host))
}

/// The missing-master error, with the socket directory prepared first.
///
/// ssh will not create the directory holding a control socket: it binds a
/// temporary name inside it and fails with
/// `unix_listener: cannot bind to path ...: No such file or directory`. Since
/// mule defaults `socket` to `~/.ssh/mule/<host>.sock` and never created that
/// directory, the command mule printed could not work -- and it failed *after*
/// the 2FA prompt, so the user paid a hardware-token tap to find out, and the
/// error read as a broken ssh config rather than a missing `mkdir`.
///
/// Done here rather than at config load so it is a consequence of asking for a
/// master, not a side effect of `mule --help`.
pub fn no_master(host: &crate::config::Host) -> AnyhowError {
    let mut hint = None;
    if let Some(parent) = host.socket.parent() {
        // 0700, because ssh refuses a control socket in a directory others can
        // write. A 0755 mkdir would trade this error for a subtler one.
        if let Err(e) = create_private_dir(parent) {
            hint = Some(format!("{}: {e}", parent.display()));
        }
    }
    let error: AnyhowError = MuleError::NoMaster {
        host: host.name.clone(),
        socket: host.socket.display().to_string(),
        target: host.target.clone(),
    }
    .into();
    match hint {
        // Say so rather than printing a command that cannot work.
        Some(why) => error.context(format!("cannot prepare the socket directory {why}")),
        None => error,
    }
}

/// The `ssh -MNf` line that opens a master for this host.
///
/// One renderer, used by every verb and by `host list`, so the advice cannot
/// drift between them. Preparing the socket directory is part of producing the
/// command: printing one that cannot work is worse than printing nothing, and
/// the failure arrives only after a 2FA prompt.
///
/// `StreamLocalBindUnlink=yes` is set on the master because the master's own
/// setting governs forwards, and the client-side option is ignored (measured):
/// over a stale socket file a master without it fails `-O forward` with 255,
/// and one with it rebinds.
pub fn master_command(host: &crate::config::Host) -> String {
    if let Some(parent) = host.socket.parent() {
        let _ = create_private_dir(parent);
    }
    master_command_line(host.socket.display(), &host.target)
}

fn master_command_line(socket: impl std::fmt::Display, target: &str) -> String {
    format!(
        "run: ssh -MNf -S {} -o ControlPersist=8h -o StreamLocalBindUnlink=yes \
         -o ServerAliveInterval=5 -o ServerAliveCountMax=3 {}",
        shell_word(&socket.to_string()),
        shell_word(target)
    )
}

/// `value` as one word of a command a human pastes into a shell: unchanged
/// when it is plainly one already, else quoted. A ControlPath with a space
/// works for mule, which passes it as one argument, and the printed fix split
/// it in two.
fn shell_word(value: &str) -> std::borrow::Cow<'_, str> {
    let plain = !value.is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"/._-+:@%,".contains(&b));
    if plain {
        value.into()
    } else {
        crate::cli::shell_quote(value).into()
    }
}

/// The `ssh -O exit` line that stops this host's master, for the wedge
/// hand-back: a wedged forward table survives everything but a restart.
pub fn master_exit_command(host: &crate::config::Host) -> String {
    format!(
        "ssh -S {} -O exit {}",
        shell_word(&host.socket.to_string_lossy()),
        shell_word(&host.target)
    )
}

/// Split a formatted error (`{err:#}`, preserving inner causes) into a
/// one-line reason and any remaining actionable lines as a remedy.
///
/// Classified `MuleError`s put their diagnosis on line 1 and the fix on line 2
/// (e.g. `add the required key with ssh-add`, `run ssh -O check ...`); taking
/// only line 1 would drop the fix.
pub fn split_error(err: &AnyhowError) -> (String, Option<String>) {
    let text = format!("{err:#}");
    let mut lines = text.lines().map(str::trim).filter(|l| !l.is_empty());
    let why = lines.next().unwrap_or_default().to_string();
    let rest: Vec<&str> = lines.collect();
    let remedy = (!rest.is_empty()).then(|| rest.join("\n  "));
    (why, remedy)
}

fn create_private_dir(dir: &std::path::Path) -> std::io::Result<()> {
    if dir.is_dir() {
        return Ok(());
    }
    std::fs::create_dir_all(dir)?;
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
    Ok(())
}
