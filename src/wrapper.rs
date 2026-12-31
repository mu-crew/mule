use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine;

use crate::config::Host;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Job {
    pub id: JobId,
    pub cmd: String,
    pub cwd: Option<String>,
    pub max_secs: u64,
    pub metadata: JobMetadata,
    pub mode: JobMode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobMode {
    Pipe,
    Tui,
    /// `mule exec`: like `Pipe`, but the command's stderr goes to its own
    /// `$d/err` file instead of the pane's tty (SPEC § Split stdout and stderr).
    Exec,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobMetadata {
    Managed { workstream: Option<String> },
    Human,
}

/// Remote per-job state, as a shell string (never a local `PathBuf`).
///
/// Jobs live under `jobs/` rather than directly in the state dir because the
/// ticket lock keeps `<host>.lock` in the same tree. Sharing one parent made
/// `mule ls` report `dev.lock` as an orphaned job, and would have let prune
/// delete a live lock. They collide whenever the orchestrator and the target
/// are the same machine, which is exactly the local-sshd test setup.
///
/// Double-quoted, so it is one word wherever a script puts it: unquoted, a
/// state root with a space split into two in sh, bash and dash (zsh does not
/// split), and every dispatch to such a host failed. A suffix goes after the
/// closing quote (`{dir}/rc`).
pub fn state_dir(id: &JobId) -> String {
    state_dir_of(id.as_str())
}

/// [`state_dir`] of an id the script holds, such as `$1`.
pub(crate) fn state_dir_of(id: &str) -> String {
    format!("\"{JOBS_ROOT}/{id}\"")
}

/// Parent of every job's state directory. Unquoted: safe as it is only on the
/// right of an assignment (`root={JOBS_ROOT}`), which never splits.
pub const JOBS_ROOT: &str = "${XDG_STATE_HOME:-$HOME/.local/state}/mule/jobs";

/// The exit status of a script that found its new job id already in use, by a
/// state dir or a session. Nothing was started and nothing of the other job's
/// was touched, so the caller retries under another id
/// ([`crate::errors::MuleError::IdInUse`]). Distinct from
/// [`crate::remote::CANNOT_TELL`] and from anything a shell or ssh returns.
pub(crate) const ID_IN_USE: i32 = 85;

/// Whose a state dir is: the `owner` file in it, written as the dir is made.
///
/// An id is 24 bits, so it does not say whose job it names: another job may
/// have drawn it first, or since. Whoever makes a dir records its own token
/// there, and whatever acts on the id later without a user having named it --
/// a signal's cleanup, a keyed dispatch after its claim, the watchdog -- acts
/// only on a dir that still holds that token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Token(String);

impl Token {
    /// A token no other reservation has. One serves for every id a caller
    /// draws in turn: it says "mine", not which.
    #[allow(clippy::new_without_default)] // Two defaults would not be equal.
    pub fn new() -> Self {
        let half = crate::jobfile::random_u64;
        Self(format!("{:016x}{:016x}", half(), half()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::str::FromStr for Token {
    type Err = anyhow::Error;

    /// Strict for [`JobId`]'s reason: it reaches a remote script as text.
    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let hex = |b: u8| b.is_ascii_digit() || (b'a'..=b'f').contains(&b);
        if raw.len() != 32 || !raw.bytes().all(hex) {
            anyhow::bail!("invalid owner token {raw:?}: expected 32 lowercase hex digits");
        }
        Ok(Self(raw.to_string()))
    }
}

impl std::fmt::Display for Token {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// A shell test: is `dir` (quoted) still the reservation `token` made? Builtins
/// only, and anything but the token itself, an unreadable file included, is no.
fn owned_by(dir: &str, token: &Token) -> String {
    format!(
        "{{ mule_o=; {{ read -r mule_o < {dir}/owner; }} 2>/dev/null; [ \"$mule_o\" = {token} ]; }}"
    )
}

/// Make `$mule_d`, the state dir of a new job, as `token`'s, or stop the
/// script with [`ID_IN_USE`].
///
/// A plain `mkdir` of the last component, which is the claim: it creates the
/// dir or fails, atomically. An id is 24 bits, so two jobs can draw the same
/// one, and `mkdir -p` accepted the other job's dir: a new job then reported
/// the old one's `rc` and overwrote its log.
///
/// `owner` goes in before anything else, so a dir without one holds nothing
/// that runs.
pub(crate) fn make_state_dir(id: &JobId, token: &Token) -> String {
    format!(
        "{{ [ -d \"${{mule_d%/*}}\" ] || mkdir -p \"${{mule_d%/*}}\"; }} && \
         {{ mule_e=$(mkdir \"$mule_d\" 2>&1) || {{ \
              if [ -e \"$mule_d\" ] || [ -L \"$mule_d\" ]; then \
                echo 'mule: job id {id} is already in use' >&2; exit {ID_IN_USE}; \
              fi; \
              printf '%s\\n' \"$mule_e\" >&2; false; }}; }} && \
         {{ echo {token} > \"$mule_d/owner\" || {{ rm -rf \"$mule_d\"; false; }}; }}",
    )
}

/// Fail, setting `mule_dup`, if either session a job named `id` may have
/// exists: another job's, whose state dir went or sits under another state
/// root. `new-session` refuses a second `mule-<id>` by itself; nothing refused
/// a `watch-<id>` left by an old capped job, which slept on until it could end
/// a new job of the same id. An answer that proves neither fails too.
///
/// `server exited unexpectedly` is a server that went with its last session,
/// so it holds neither.
fn sessions_free(host: &Host, id: &JobId) -> String {
    format!(
        "{{ mule_e=$(tmux -L {socket} list-sessions -F '#{{session_name}}' 2>&1) || case $mule_e in \
              *'no server running'*|*'error connecting to'*'No such file or directory'*|*'server exited unexpectedly'*) mule_e=;; \
              *) printf '%s\\n' \"$mule_e\" >&2; false;; \
            esac; }} && \
         case \"\n$mule_e\n\" in \
           *\"\nmule-{id}\n\"*|*\"\nwatch-{id}\n\"*) \
             echo 'mule: job id {id} is already in use' >&2; mule_dup=1; false;; \
         esac",
        socket = host.tmux_socket,
    )
}

/// The rc of a job whose `--max-secs` watchdog did not start, so its command
/// was never run: GNU `timeout`'s code for its own failure, beside the 124 it
/// gives a command it stopped.
const EXIT_NO_WATCHDOG: i32 = 125;

pub fn dispatch_script(host: &Host, job: &Job) -> String {
    dispatch_script_with(host, job, "", StateDir::Fresh(&Token::new()))
}

/// Whose state dir a dispatch may find already there, and the token of the
/// one it starts the job in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StateDir<'a> {
    /// Nobody's: a dir under this id is another job's.
    Fresh(&'a Token),
    /// This job's own, made by [`crate::run::claim`].
    Claimed(&'a Token),
}

impl<'a> StateDir<'a> {
    fn token(self) -> &'a Token {
        match self {
            Self::Fresh(token) | Self::Claimed(token) => token,
        }
    }
}

/// [`dispatch_script`], with `first` (a `cmd && ` prefix, e.g. writing the
/// job's key) run inside the guarded body, so its failure rolls back too.
///
/// A [`StateDir::Claimed`] dir must still be the claim: a lease that stalled
/// in between may find it gone (someone ran `rm`, and was told the job is
/// gone, so nothing starts), or made again by another job that drew the id.
/// `$mule_d` is written to, and rolled back, only while it is ours.
pub(crate) fn dispatch_script_with(
    host: &Host,
    job: &Job,
    first: &str,
    state: StateDir<'_>,
) -> String {
    let token = state.token();
    let body = match job.mode {
        JobMode::Pipe => pipe_dispatch_script(host, job, token, false),
        JobMode::Exec => pipe_dispatch_script(host, job, token, true),
        JobMode::Tui => tui_dispatch_script(host, job, token),
    };
    // A dispatch that fails leaves no definite state. `pending` is made first and goes only once the job's session has
    // started, so a dir with no `rc` and `pending` still in it reads
    // `unknown`, never `orphan` or `running`. A failure anywhere in the body
    // (`first` included) kills whatever sessions it made and removes the dir
    // -- the key with it, so a retry of the key starts afresh -- and the
    // dispatch fails. Otherwise a failed `base64` or `new-session` leaves a
    // `cmd` and a key, and the key's next `run` returns that never-started job
    // as an orphan; a failed `pipe-pane` leaves a TUI session hung on
    // `wait-for`.
    //
    // The dir goes only once both sessions are proven gone: killed, or
    // tmux's own "can't find session" / "no server" (matched without the
    // apostrophe, which would unbalance the job's single quotes). Removing
    // it beside a session that would not die would take the key from a job
    // that may run, and the key's next `run` would start a second one; kept,
    // with `pending`, the job reads `unknown` and `mule rm` is the way out.
    //
    // The last `rm` of `pending` is the one tolerated failure: the job has
    // started, and a `pending` left behind only makes it read `unknown`
    // until its `rc` lands. Silenced on stdout too: that `rm` printing `1`
    // before it failed reached the dispatch reply, which then failed to
    // parse beside a started job (fault injection).
    //
    // Only sessions this dispatch tried to make are killed (`mule_try`), and
    // none if the name was another job's (`mule_dup`), whose state dir went or
    // sits under another state root. Killing it on the way out ended a job
    // this dispatch never owned. Nothing at all is rolled back once the dir is
    // no longer ours: whoever took it away saw our sessions gone first.
    let dir = state_dir(&job.id);
    let make = match state {
        StateDir::Fresh(token) => make_state_dir(&job.id, token),
        StateDir::Claimed(_) => format!(
            "{{ mule_own || {{ \
                 if [ -e \"$mule_d\" ] || [ -L \"$mule_d\" ]; then \
                   echo 'mule: job id {id} is another job now' >&2; exit {ID_IN_USE}; \
                 fi; \
                 echo 'mule: job {id} was removed before it started; nothing was started' >&2; \
                 false; }}; }}",
            id = job.id
        ),
    };
    format!(
        "mule_try=; mule_dup=; mule_d={dir}; mule_own() {own}; \
         {make} && : > \"$mule_d/pending\" && \
         if {{ {free} && mule_own && {first}{body}; }}; then \
           if mule_own; then rm -f \"$mule_d/pending\" >/dev/null 2>&1; fi; :; \
         elif ! mule_own; then false; \
         else \
           mule_k=0; \
           if [ -n \"$mule_try\" ] && [ -z \"$mule_dup\" ]; then \
             for mule_s in mule-{id} watch-{id}; do \
               mule_e=$(tmux -L {socket} kill-session -t $mule_s 2>&1) || case $mule_e in \
                 *'t find session'*|*'no server running'*|*'error connecting to'*'No such file or directory'*) ;; \
                 *) mule_k=1;; \
               esac; \
             done; \
           fi; \
           if [ $mule_k = 0 ]; then rm -rf \"$mule_d\"; fi; \
           if [ -n \"$mule_dup\" ]; then exit {ID_IN_USE}; fi; false; \
         fi",
        own = owned_by("\"$mule_d\"", token),
        free = sessions_free(host, &job.id),
        socket = host.tmux_socket,
        id = job.id,
    )
}

fn pipe_dispatch_script(host: &Host, job: &Job, token: &Token, split_err: bool) -> String {
    let dir = state_dir(&job.id);
    let command = encode_command(job.cmd.as_bytes());
    let cd = cd_clause(host, job);
    let shell = agent_env(job, "sh");

    // exec appends the command's stderr to `err` and nothing else's: the group
    // covers `cd` too, so a bad `--cwd` leaves its reason on the first line of
    // stderr, as `ssh host cmd` would. The watchdog and tmux calls sit outside
    // the group, so their diagnostics never reach a caller that parses stderr
    // (but for a watchdog that did not start, which is why there is no output).
    let body = |cd: &str, shell: &str| {
        if split_err {
            format!("{{ {cd} && {shell} < {dir}/cmd; }} 2>> {dir}/err")
        } else {
            format!("{cd} && {shell} < {dir}/cmd")
        }
    };

    // The job reads its script from the `cmd` file written before tmux starts,
    // never from the tmux command string: tmux rejects a `new-session` command
    // over ~16KB with "command too long", so inlining the payload capped every
    // job at about 12KB of script. Redirecting the file keeps the old stdin
    // semantics exactly -- `sh` still reads its script from standard input.
    //
    // `rc` is recorded only while the job's own session still exists, and
    // only if nothing recorded one first. A session torn down from outside
    // (`kill-session`, `kill-server`) hangs up every process in the pane,
    // but bash and zsh do not die at once while they wait for a child: the
    // child dies with 129, and the shell can still run this write on its way
    // out -- 129 over `kill`'s 137, 129 where the job should be an orphan, or
    // only the redirection's truncation, an empty `rc` that `kill` then
    // failed to parse. Whether it got that far was the server's signal order:
    // under tmux, which leaves the hangup to the kernel, it never did (16/16
    // rounds kept 137 and left orphans); vtmux closes the master and then
    // signals the pane's group itself, and `mule kill` kept 137 in 3/8 rounds
    // under `sh` and 0/8 under zsh. Asking the server is the fact that does
    // not race: a torn-down session is gone before its panes are hung up,
    // and a job that ends by itself is still in it. A trap cannot do this:
    // bash 3.2 ran `trap ... HUP` only after the write. The write goes
    // through a temp file and a rename, so no reader sees it half done: the
    // probe reads an `rc` that exists but is empty as `unknown`, so every
    // writer here (job, watchdog, TUI wrapper) renames. `kill`'s write runs
    // inside its locked call, where no mule probe can see it.
    let record = |code: &str| {
        format!(
            "if [ ! -f {dir}/rc ] && tmux -L {socket} has-session -t mule-{id} 2>/dev/null; then \
             echo {code} > {dir}/rc.tmp && mv -f {dir}/rc.tmp {dir}/rc; fi",
            socket = host.tmux_socket,
            id = job.id,
        )
    };
    let run = if job.max_secs == 0 {
        format!("{}; rc=$?; {}", body(&cd, &shell), record("$rc"))
    } else {
        // The bound was asked for, so a job that cannot have it does not run:
        // the status used to be dropped, and a `sleep 3` under a 1s cap ran
        // to rc 0. The reason goes where the job's own output would.
        let (to, reason) = if split_err {
            (format!("2>> {dir}/err"), format!(">> {dir}/err"))
        } else {
            ("2>&1".to_string(), String::new())
        };
        format!(
            "if {watchdog} {to}; then \
               {body}; rc=$?; \
               tmux -L {socket} kill-session -t watch-{id} 2>/dev/null; \
             else echo \"{NO_WATCHDOG}\" {reason}; rc={EXIT_NO_WATCHDOG}; fi; \
             {record}",
            socket = host.tmux_socket,
            id = job.id,
            watchdog = watchdog_launch(host, job, token),
            body = body(&cd, &shell),
            record = record("$rc"),
        )
    };

    // Past the cap, one byte in `.overflow` is all `truncated` needs; the rest
    // goes to /dev/null. A `cat > .overflow` wrote it all to disk until the
    // job ended, so the cap bounded the log but not the disk. The `cat` stays:
    // without a reader the job dies of SIGPIPE.
    let start = format!(
        "tmux -L {} -f /dev/null new-session -d -s mule-{} \
         '{{ {run}; }} | {{ {}; }}'",
        host.tmux_socket,
        job.id,
        log_consumer(&dir, host.max_log_bytes)
    );
    format!(
        "printf %s {command} | base64 -d > \"$mule_d/cmd.tmp\" && mule_own && mv -f \"$mule_d/cmd.tmp\" \"$mule_d/cmd\" && \
         {{ {}; }}",
        new_session(&start)
    )
}

/// The right end of a job's log pipeline: stdin to `log` up to `max` bytes,
/// the rest to `/dev/null`, then the `truncated` and `drained` markers.
///
/// `drained` says the log is final, so it is written only if every write it
/// vouches for worked: a `head` that wrote part of its input and failed (a
/// full disk) left a prefix that read as the whole log. Without it, `poll`
/// says `drained: false`, `exec` exits 7 and `run --wait` says so. The `cat`
/// is not among them: the log is whole by then. An `if`, not `&&`, so that no
/// failed test becomes the pipeline's status.
fn log_consumer(dir: &str, max: u64) -> String {
    format!(
        "mule_w=0; head -c {max} > {dir}/log || mule_w=1; \
         head -c 1 > {dir}/.overflow || mule_w=1; cat > /dev/null; \
         if [ -s {dir}/.overflow ]; then echo 1 > {dir}/truncated || mule_w=1; fi; \
         rm -f {dir}/.overflow; if [ $mule_w = 0 ]; then : > {dir}/drained; fi"
    )
}

/// `start` (a job's `tmux new-session`), retried while it meets a server on
/// its way out.
///
/// A tmux server exits with its last session, and a client that connects in
/// the moment between that session's end and the server's exit is never
/// accepted: the server closes it unanswered and tmux prints `server exited
/// unexpectedly`. That is one job ending while another dispatches -- measured
/// with stock tmux, a `sleep 0.02` session and a `new-session` 19ms later,
/// 30 of 300 rounds; Pi's parallel tools over one master hit it in CI. The
/// retry cannot start a job twice: an unaccepted client's command never ran,
/// and by its EOF the server is gone, so the next attempt starts a fresh
/// one. Any other failure is passed on as tmux printed it. Four attempts
/// (the `[0-2]` on the count), because each needs a session to end in a
/// window of well under a millisecond.
///
/// Sets `mule_try`, and `mule_dup` if another job has the session's name, for
/// the rollback in [`dispatch_script_with`].
fn new_session(start: &str) -> String {
    format!(
        "mule_n=0; mule_try=1; until mule_e=$({start} 2>&1); do \
           case $mule_n$mule_e in \
             [0-2]*\"server exited unexpectedly\"*) mule_n=$((mule_n + 1));; \
             *) case $mule_e in *\"duplicate session\"*) mule_dup=1;; esac; \
                printf '%s\\n' \"$mule_e\" >&2; mule_n=x; break;; \
           esac; \
         done; [ $mule_n != x ]"
    )
}

fn tui_dispatch_script(host: &Host, job: &Job, token: &Token) -> String {
    let dir = state_dir(&job.id);
    let command = encode_command(job.cmd.as_bytes());
    let cd = cd_clause(host, job);
    let shell = agent_env(job, "sh \"$job_dir/cmd\"");
    let run = format!("{cd} && {shell}; rc=$?");
    // As for a pipe job: no watchdog, no command.
    let (run, stop_watchdog) = if job.max_secs == 0 {
        (run, String::new())
    } else {
        (
            format!(
                "mule_w=; if {}; then mule_w=1; {run}; \
                 else echo \"{NO_WATCHDOG}\"; rc={EXIT_NO_WATCHDOG}; fi",
                watchdog_launch(host, job, token)
            ),
            format!(
                "if [ -n \"$mule_w\" ]; then \
                   tmux -L {} kill-session -t watch-{} 2>/dev/null; fi; ",
                host.tmux_socket, job.id
            ),
        )
    };
    let wrapper = format!(
        "job_dir=$PWD; tmux -L {socket} wait-for tui-{id}; rm -f \"$job_dir/wrapper\"; \
         {run}; \
         tmux -L {socket} capture-pane -p -J -t mule-{id} > \"$job_dir/screen\" 2>/dev/null || :; \
         tmux -L {socket} pipe-pane -t mule-{id}; \
         while [ ! -f \"$job_dir/.pipe-done\" ]; do sleep 0.01; done; \
         rm -f \"$job_dir/.pipe-done\"; {stop_watchdog}\
         if [ ! -f \"$job_dir/rc\" ]; then echo $rc > \"$job_dir/rc.tmp\" && mv -f \"$job_dir/rc.tmp\" \"$job_dir/rc\"; fi",
        socket = host.tmux_socket,
        id = job.id,
    );
    let consumer = format!(
        "rm -f ./pipe; {}; echo 1 > ./.pipe-done",
        log_consumer(".", host.max_log_bytes)
    );

    // The state dir reaches pipe-pane's `sh` base64-encoded: tmux hands that
    // shell a string, where the dir's own quotes would already be spent. Its
    // encoding may wrap; `base64 -d` skips the newlines. `echo`, not `printf
    // %s`: tmux runs the string through strftime first.
    format!(
        "printf %s {command} | base64 -d > \"$mule_d/cmd.tmp\" && mule_own && mv -f \"$mule_d/cmd.tmp\" \"$mule_d/cmd\" && \
         printf %s {wrapper} | base64 -d > {dir}/wrapper && \
         printf %s {consumer} | base64 -d > {dir}/pipe && echo tui > {dir}/mode && \
         mule_p=$(printf %s {dir} | base64) && \
         {{ {start}; }} && \
         {{ tmux -L {socket} set-option -g extended-keys on 2>/dev/null && \
            tmux -L {socket} set-option -g extended-keys-format csi-u 2>/dev/null || \
            {{ tmux -L {socket} kill-session -t mule-{id} 2>/dev/null; \
               echo 'mule: tmux 3.2 or newer is required for --tui' >&2; false; }}; }} && \
         tmux -L {socket} pipe-pane -O -t mule-{id} \
           \"cd \\\"\\$(echo '$mule_p' | base64 -d)\\\" && sh ./pipe\" && \
         tmux -L {socket} wait-for -S tui-{id}",
        socket = host.tmux_socket,
        id = job.id,
        wrapper = encode_command(wrapper.as_bytes()),
        consumer = encode_command(consumer.as_bytes()),
        start = new_session(&format!(
            "tmux -L {socket} -f /dev/null new-session -d -s mule-{id} -c {dir} \"sh ./wrapper\"",
            socket = host.tmux_socket,
            id = job.id,
        )),
    )
}

/// `cd` into the job's cwd (the job's, else the host's default, else home).
///
/// The cwd is user input crossing the same four expansion layers as the
/// command, so it is encoded: a space or a `$(...)` stays inert. But it is a
/// path, and encoding also stops `~` and `$HOME` from expanding, which only the
/// remote shell can do. So a home-relative path is emitted as an unquoted
/// `$HOME` with the remainder still encoded. Every spelling in
/// [`home_relative`] counts: one left literal names a directory that cannot
/// exist, `cd` fails, and the job reports rc 1 with an empty log -- mule's own
/// config template suggests `~/work`.
///
/// `$(...)` drops trailing newlines, so a path that ends in one would name
/// another directory, and the job would run there. Such a path is sent with a
/// `/.` after it, which names the same directory.
fn cd_clause(host: &Host, job: &Job) -> String {
    let cwd = job
        .cwd
        .as_deref()
        .or(host.default_cwd.as_deref())
        .unwrap_or("$HOME");
    let encode = |path: &str| {
        let end = if path.ends_with('\n') { "/." } else { "" };
        encode_command(format!("{path}{end}").as_bytes())
    };
    match home_relative(cwd) {
        Some("") => "cd \"$HOME\"".to_string(),
        Some(rest) => format!("cd \"$HOME/$(printf %s {} | base64 -d)\"", encode(rest)),
        None => format!("cd \"$(printf %s {} | base64 -d)\"", encode(cwd)),
    }
}

/// `env` setting or clearing mu's agent variables, then `shell`.
fn agent_env(job: &Job, shell: &str) -> String {
    match &job.metadata {
        JobMetadata::Managed { workstream } => {
            let agent = format!("mule-{}", job.id);
            match workstream {
                Some(workstream) => format!(
                    "env MU_MANAGED_AGENT=1 MU_AGENT_NAME={agent} MU_WORKSTREAM=\"$(printf %s {} | base64 -d)\" {shell}",
                    encode_command(workstream.as_bytes())
                ),
                None => {
                    format!("env -u MU_WORKSTREAM MU_MANAGED_AGENT=1 MU_AGENT_NAME={agent} {shell}")
                }
            }
        }
        JobMetadata::Human => {
            format!("env -u MU_MANAGED_AGENT -u MU_AGENT_NAME -u MU_WORKSTREAM {shell}")
        }
    }
}

/// What a job whose watchdog did not start says instead of running. Free of
/// quotes: it is printed from inside the job's single-quoted tmux command.
const NO_WATCHDOG: &str = "mule: the --max-secs watchdog did not start; the command was not run";

/// Start the `--max-secs` watchdog session. Fails if tmux could not.
///
/// POSIX sh has no portable process-group primitive, so the inner tmux session
/// supplies one: `kill-session` terminates the command and all descendants.
/// The watchdog runs in a separate tmux session, because a background `sleep`
/// inside the job session would keep that session alive after a fast command
/// exits. Whichever path finishes first destroys the other session. 124
/// follows GNU timeout and is distinct from mule kill's 137. Write 124 only
/// when rc is missing, matching the job path, so a concurrent kill's 137 is
/// not overwritten; the `cause` before it is what tells it from a command's
/// own 124 ([`crate::probe::Cause`]).
///
/// It acts only on the job it was started for. A session killed from outside
/// leaves its watchdog asleep, and another job may have the id by the time it
/// wakes: that job was ended with 124 long before any bound of its own.
fn watchdog_launch(host: &Host, job: &Job, token: &Token) -> String {
    let dir = state_dir(&job.id);
    let body = format!(
        "sleep {secs}; if {own} && tmux -L {socket} has-session -t mule-{id} 2>/dev/null; then \
         if [ ! -f {dir}/rc ]; then {cause}; echo 124 > {dir}/rc.wd && mv -f {dir}/rc.wd {dir}/rc; fi; \
         tmux -L {socket} kill-session -t mule-{id}; fi",
        own = owned_by(&dir, token),
        cause = crate::probe::Cause::TimedOut.record(&dir),
        socket = host.tmux_socket,
        id = job.id,
        secs = job.max_secs,
    );
    format!(
        "tmux -L {socket} -f /dev/null new-session -d -s watch-{id} \
         \"printf %s {body} | base64 -d | sh\"",
        socket = host.tmux_socket,
        id = job.id,
        body = encode_command(body.as_bytes()),
    )
}

/// The part of `path` after the user's home directory, if it is home-relative.
///
/// Recognises the spellings people actually write. Deliberately a fixed set
/// rather than general shell expansion: expanding arbitrary `$(...)` in a
/// configured path would hand the shell back the injection surface the base64
/// encoding exists to remove.
fn home_relative(path: &str) -> Option<&str> {
    for prefix in ["~", "$HOME", "${HOME}"] {
        if let Some(rest) = path.strip_prefix(prefix) {
            // `~foo` is another user's home, a different problem; `$HOMEDIR` is
            // simply a different variable. Neither is home-relative.
            if rest.is_empty() {
                return Some("");
            }
            if let Some(rest) = rest.strip_prefix('/') {
                return Some(rest.trim_end_matches('/'));
            }
        }
    }
    None
}

/// Width of a generated id, in hex digits.
pub const ID_HEX_LEN: usize = 6;

pub fn new_id() -> String {
    // Time plus pid avoids a dependency for a non-secret id; the odd step keeps
    // the low 24 bits unique until the six-hex-digit space wraps.
    static NEXT: OnceLock<AtomicU64> = OnceLock::new();
    let next = NEXT.get_or_init(|| {
        let time = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        AtomicU64::new(time ^ u64::from(std::process::id()))
    });
    let value = next.fetch_add(0x9e37_79b9_7f4a_7c15, Ordering::Relaxed);
    format!("{:06x}", value & 0x00ff_ffff)
}

pub fn encode_command(input: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(input)
}

/// A validated job id: exactly six lowercase hex digits.
///
/// Every verb takes an id from the command line and interpolates it into a
/// remote path, a tmux target, and a shell script. Unvalidated, that is command
/// injection: `mule poll 'x$(touch /tmp/pwn)y'` reached the remote shell as
/// syntax and would have executed. Parsing at the boundary makes the unsafe
/// value unrepresentable rather than relying on every call site to quote.
///
/// Hex also avoids `:` and `.`, which tmux's target grammar reserves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobId(String);

impl JobId {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::str::FromStr for JobId {
    type Err = anyhow::Error;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let ok = raw.len() == ID_HEX_LEN
            && raw
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
        if !ok {
            anyhow::bail!(
                "invalid job id {raw:?}: expected {ID_HEX_LEN} lowercase hex digits, as printed by `mule run`"
            );
        }
        Ok(Self(raw.to_string()))
    }
}

impl std::fmt::Display for JobId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
