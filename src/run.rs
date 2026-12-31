use std::collections::HashMap;
use std::io::Write;

use anyhow::{Context, Result, bail};

use crate::config::Host;
use crate::errors::MuleError;
use crate::key::JobKey;
use crate::transport::Transport;
use crate::wrapper::{
    ID_IN_USE, JOBS_ROOT, Job, JobId, StateDir, Token, dispatch_script_with, new_id,
};

/// How many ids a caller draws before it gives up on a host. Ids are 24 bits,
/// so one draw in 1,600 hits something on a host with 10,000 jobs; eight in a
/// row means something other than chance.
pub(crate) const ID_DRAWS: u32 = 8;

/// An id for a job about to be made.
pub(crate) fn draw_id() -> JobId {
    new_id().parse().expect("generated ids are valid")
}

/// Did this fail only because the id it drew is another job's
/// ([`MuleError::IdInUse`])?
pub fn id_in_use(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<MuleError>(),
        Some(MuleError::IdInUse { .. })
    )
}

/// What a keyed dispatch did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Dispatched {
    /// This call started the job, under the id it was handed.
    New(JobId),
    /// A job with the key already existed, so nothing was started: this is
    /// that job's id, whatever its state.
    Existing(JobId),
}

impl Dispatched {
    pub fn id(&self) -> &JobId {
        match self {
            Self::New(id) | Self::Existing(id) => id,
        }
    }

    pub fn into_id(self) -> JobId {
        match self {
            Self::New(id) | Self::Existing(id) => id,
        }
    }
}

/// Build the exact script handed to ssh, including prune and the advisory
/// count, so `exec` can check its size without touching the transport.
pub(crate) fn dispatch_script(
    host: &Host,
    job: &Job,
    key: Option<&JobKey>,
    expire_key: bool,
    state: StateDir<'_>,
) -> String {
    let claimed = matches!(state, StateDir::Claimed(_));
    let dir = crate::wrapper::state_dir(&job.id);
    // The key is written before `new-session`, so no job ever runs without
    // the key that names it: a lookup that finds no key has proved no job
    // holds it.
    let (claim, write_key) = match key {
        Some(key) => (
            // A hit on a claimed job's own id is its claim, unless its token
            // says otherwise (`dispatch_script_with`): start it. Any other hit
            // is the job holding the key, even under the id just drawn.
            format!(
                "{} if [ -n \"$hit\" ]{}; then exit 0; fi; ",
                key_lookup_script(key),
                if claimed {
                    format!(" && [ \"$hit\" != \"existing={}\" ]", job.id)
                } else {
                    String::new()
                }
            ),
            // Inside the dispatch's guard, after its `pending`: a key write
            // that fails rolls back with the rest, never leaving the key held
            // by a dir that will not start.
            if expire_key {
                format!("printf '%s\\n' {key} > {dir}/key && : > {dir}/expire-key && ")
            } else {
                format!("printf '%s\\n' {key} > {dir}/key && ")
            },
        ),
        None => (String::new(), String::new()),
    };
    // The count is advisory (a warning, never a state answer), so a count that
    // cannot be taken is `?` and no warning, not a failed dispatch: the job has
    // started by then. Captured and checked before it is printed: an `awk` that
    // printed `1` and then failed used to reach stdout as `1?`, which failed
    // the dispatch of a job already running.
    format!(
        "{}; {claim}{} && {{ n=$(tmux -L {} list-sessions -F '#{{session_name}}' 2>/dev/null) \
           && c=$(printf '%s\\n' \"$n\" | awk '/^mule-/ {{ c++ }} END {{ print c + 0 }}') \
           && case $c in ''|*[!0-9]*) false;; esac && echo \"$c\" || echo '?'; }}",
        crate::jobs::prune(host),
        dispatch_script_with(host, job, &write_key, state),
        host.tmux_socket
    )
}

/// [`dispatch`], under another id while the one `job` drew is another job's.
/// For a caller that names the job to nobody before it exists; one that does
/// must draw, and name, each id itself.
pub fn dispatch_new(
    transport: &dyn Transport,
    host: &Host,
    mut job: Job,
    key: Option<&JobKey>,
    expire_key: bool,
    warnings: &mut dyn Write,
) -> Result<Dispatched> {
    let mut draws = 1;
    loop {
        match dispatch(transport, host, job.clone(), key, expire_key, warnings) {
            Err(error) if id_in_use(&error) && draws < ID_DRAWS => {
                draws += 1;
                job.id = draw_id();
            }
            settled => return settled,
        }
    }
}

/// Dispatch `job`, with an optional caller key (`run --key`).
///
/// With a key, one round trip checks for a job already holding it and, only
/// if there is none, writes `$d/key` and starts the job: a dispatch whose key
/// exists returns that job and starts nothing. The id stays generated.
///
/// The check and the start share one remote script, so they are atomic with
/// respect to every other mule call on this client: each holds the host's
/// ticket lock for its whole round trip. That is the same guarantee every
/// other read-then-act script here rests on (`rm`'s proof, `rm --all`).
///
/// An id that is another job's is [`MuleError::IdInUse`]: nothing was started,
/// and the caller must not `rm` it.
pub fn dispatch(
    transport: &dyn Transport,
    host: &Host,
    job: Job,
    key: Option<&JobKey>,
    expire_key: bool,
    warnings: &mut dyn Write,
) -> Result<Dispatched> {
    dispatch_in(
        transport,
        host,
        job,
        key,
        expire_key,
        StateDir::Fresh(&Token::new()),
        warnings,
    )
}

/// [`dispatch`], with whose the job's state dir may already be. A claim that
/// is another job's by now is [`MuleError::IdInUse`] too.
pub(crate) fn dispatch_in(
    transport: &dyn Transport,
    host: &Host,
    job: Job,
    key: Option<&JobKey>,
    expire_key: bool,
    state: StateDir<'_>,
    warnings: &mut dyn Write,
) -> Result<Dispatched> {
    crate::errors::require_master(transport, host)?;
    let script = dispatch_script(host, &job, key, expire_key, state);

    // The retrospective count shares the measured 0s dispatch round trip. A
    // pre-flight warning would double both ssh round trips and lock cycles for
    // advisory backpressure.
    let output = transport.run(host, &script)?;
    if output.code == ID_IN_USE {
        return Err(MuleError::IdInUse {
            id: job.id.to_string(),
        }
        .into());
    }
    if output.code != 0 {
        bail!(
            "dispatch failed for {}: {}",
            host.name,
            output.stderr.trim()
        );
    }
    let text = output.text();
    if let Some(key) = key
        && let Some(existing) = parse_hits(key, &text)?
        && (existing != job.id || matches!(state, StateDir::Fresh(_)))
    {
        return Ok(Dispatched::Existing(existing));
    }
    let count = text
        .lines()
        .filter(|line| !line.starts_with("existing="))
        .collect::<String>();
    let running: Option<u32> = match count.trim() {
        "?" => None,
        other => Some(
            other
                .parse()
                .context("invalid running-session count in dispatch reply")?,
        ),
    };
    if let Some(running) = running
        && running > host.max_running
    {
        // Advice about a job that has started: a stderr nobody holds any more
        // must not fail the call, which is the only thing that knows its id.
        let _ = writeln!(
            warnings,
            "mule: dispatched {}; {running} now running on {}, cap {}",
            job.id, host.name, host.max_running
        );
    }

    Ok(Dispatched::New(job.id))
}

/// What a lease's claim found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Claim {
    /// The id was free, and so was the key if there is one: they are now this
    /// caller's. Nothing is started.
    Claimed,
    /// Another job holds the key.
    Held(JobId),
}

/// Claim `id`, and `key` for it, as `token`'s before anything names `id`: one
/// locked round trip that makes `id`'s state dir and, with a key, first looks
/// it up and then writes it there. Nothing is started.
///
/// For `run --lease`, whose job file is a handle its reader stops the job by.
/// It must never name another job: an id drawn twice did, from the write
/// until the dispatch found the id taken, and for good if the lease died in
/// between. Nor one that does not hold its key. Two keyed leases that both
/// looked first and wrote their job files after both found the key free; the
/// second's dispatch then found the first's job, and its job file already
/// named an id that would never run. Claimed first, under the ticket lock,
/// the loser sees the winner here and names only it.
///
/// A claim whose dispatch never comes (the lease died in between) is a state
/// dir with no `cmd`: `unknown`, never `missing`, to `poll`, and findable by
/// its key; without one it is pruned as an orphan is.
///
/// An `id` that is another job's is [`MuleError::IdInUse`], with nothing made.
pub fn claim(
    transport: &dyn Transport,
    host: &Host,
    id: &JobId,
    token: &Token,
    key: Option<&JobKey>,
) -> Result<Claim> {
    crate::errors::require_master(transport, host)?;
    let dir = crate::wrapper::state_dir(id);
    let what = match key {
        Some(key) => format!("claiming key {key} on {}", host.name),
        None => format!("claiming job {id} on {}", host.name),
    };
    let (lookup, hold) = match key {
        Some(key) => {
            // The claimer's record goes in before the key, so a claim that
            // holds the key always says who made it (`crate::claimer`). A
            // process that cannot read its own start time records nothing, and
            // its claim can only ever be rolled back by hand.
            let record = match crate::claimer::Claimer::current() {
                Some(me) => format!(
                    " && printf %s {} | base64 -d > {dir}/claim.tmp && mv -f {dir}/claim.tmp {dir}/claim",
                    crate::wrapper::encode_command(me.line().as_bytes())
                ),
                None => String::new(),
            };
            (
                format!(
                    "{} if [ -n \"$hit\" ]; then exit 0; fi; ",
                    key_lookup_script(key)
                ),
                format!("{record} && printf '%s\\n' {key} > {dir}/key"),
            )
        }
        None => (crate::remote::PRELUDE.to_string(), String::new()),
    };
    // A session under either name is another job's, whose state dir went or
    // sits under another state root. Seen before anything is made.
    let script = format!(
        "{lookup}mule_socket={socket}; mule_sessions; \
         if mule_has mule-{id} || mule_has watch-{id}; then \
           echo 'mule: job id {id} is already in use' >&2; exit {ID_IN_USE}; fi; \
         mule_d={dir}; {make}{hold}",
        socket = host.tmux_socket,
        make = crate::wrapper::make_state_dir(id, token),
    );
    let output = transport.run(host, &script)?;
    if output.code == ID_IN_USE {
        return Err(MuleError::IdInUse { id: id.to_string() }.into());
    }
    if output.code == crate::remote::CANNOT_TELL {
        // Only the checks stop with it, and they run before `mkdir`.
        return Err(NothingClaimed(format!("{what} failed: {}", output.stderr.trim())).into());
    }
    if output.code != 0 {
        bail!("{what} failed: {}", output.stderr.trim());
    }
    let Some(key) = key else {
        return Ok(Claim::Claimed);
    };
    Ok(match parse_hits(key, &output.text())? {
        Some(holder) => Claim::Held(holder),
        None => Claim::Claimed,
    })
}

/// A [`claim`] that failed before it could make anything: no master, or one of
/// its checks stopped, cannot tell, before the `mkdir`. Any other failure may
/// have left a state dir (a `mkdir` done, a `key` write failed, a reply
/// lost), so only this one lets the caller forget the id.
#[derive(Debug, Clone, thiserror::Error)]
#[error("{0}")]
pub struct NothingClaimed(String);

/// Did this [`claim`] error make nothing? Its checks stopped
/// ([`NothingClaimed`]), its id was another job's, or there was no master and
/// nothing ran.
pub fn claimed_nothing(error: &anyhow::Error) -> bool {
    error.downcast_ref::<NothingClaimed>().is_some()
        || id_in_use(error)
        || matches!(
            error.downcast_ref::<crate::errors::MuleError>(),
            Some(MuleError::NoMaster { .. })
        )
}

/// What a key's holder is, as far as a keyed lease needs to know.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaimState {
    /// It has a `cmd` or a session: a job, to be held whatever its state.
    Started,
    /// A claim whose dispatch never ran: no `cmd`, no session. `None` when
    /// it records no claimer.
    Unstarted(Option<crate::claimer::Claimer>),
    /// Its state dir is gone (removed since the claim found it).
    Gone,
}

/// Is `id` a started job or an unstarted claim, and whose? One locked round
/// trip, fail closed: anything it cannot tell is an error, never `Unstarted`.
pub fn claim_state(transport: &dyn Transport, host: &Host, id: &JobId) -> Result<ClaimState> {
    let dir = crate::wrapper::state_dir(id);
    let script = format!(
        "{prelude}mule_socket={socket}; d={dir}; \
         if mule_absent \"$d\" \"state dir\"; then echo gone; exit 0; fi; \
         if mule_regular \"$d\"/cmd cmd; then echo started; exit 0; fi; \
         mule_sessions; \
         if mule_has mule-{id} || mule_has watch-{id}; then echo started; exit 0; fi; \
         if mule_regular \"$d\"/claim claim; then \
           mule_read \"$d\"/claim claim; printf 'unstarted %s\\n' \"$REPLY\"; \
         else echo unrecorded; fi",
        prelude = crate::remote::PRELUDE,
        socket = host.tmux_socket,
    );
    let output = transport.run(host, &script)?;
    if output.code != 0 {
        bail!(
            "cannot tell whether job {id} on {} has started: {}",
            host.name,
            output.stderr.trim()
        );
    }
    let text = output.text();
    let line = text.lines().next().unwrap_or("").trim();
    Ok(match line {
        "started" => ClaimState::Started,
        "gone" => ClaimState::Gone,
        "unrecorded" => ClaimState::Unstarted(None),
        other => match other.strip_prefix("unstarted ") {
            Some(record) => ClaimState::Unstarted(crate::claimer::Claimer::parse(record)),
            None => bail!("invalid claim state reply for job {id}: {other:?}"),
        },
    })
}

/// Roll back `id`'s unstarted claim, recorded as `claimer`: one locked round
/// trip that removes the state dir only if it still has no `cmd`, no
/// session, and the same claimer record, and proves it gone. `Ok(false)`
/// when the dir was already gone.
pub fn rollback_claim(
    transport: &dyn Transport,
    host: &Host,
    id: &JobId,
    claimer: &crate::claimer::Claimer,
) -> Result<bool> {
    let dir = crate::wrapper::state_dir(id);
    let script = format!(
        "{prelude}mule_socket={socket}; d={dir}; \
         if mule_absent \"$d\" \"state dir\"; then echo gone; exit 0; fi; \
         if mule_regular \"$d\"/cmd cmd; then mule_u \"job {id} has started since\"; fi; \
         mule_sessions; \
         if mule_has mule-{id} || mule_has watch-{id}; then mule_u \"job {id} has a session\"; fi; \
         mule_read \"$d\"/claim claim; \
         exp=$(printf %s {expected} | base64 -d) || mule_u \"cannot decode the expected claimer\"; \
         [ \"$REPLY\" = \"$exp\" ] || mule_u \"job {id}'s claimer changed\"; \
         rm -rf \"$d\" || mule_u \"cannot remove $d\"; \
         if mule_absent \"$d\" \"state dir\"; then echo rolled-back; exit 0; fi; \
         mule_u \"$d survived its removal\"",
        prelude = crate::remote::PRELUDE,
        socket = host.tmux_socket,
        expected = crate::wrapper::encode_command(claimer.line().as_bytes()),
    );
    let output = transport.run(host, &script)?;
    if output.code != 0 {
        bail!(
            "cannot roll back job {id}'s claim on {}: {}",
            host.name,
            output.stderr.trim()
        );
    }
    match output.text().trim() {
        "rolled-back" => Ok(true),
        "gone" => Ok(false),
        other => bail!("invalid claim rollback reply for job {id}: {other:?}"),
    }
}

/// The job holding `key` on `host`, if any: one locked round trip.
///
/// For `run --lease --key`, which must write its job file before the
/// dispatch and so must know first whether the key already names a job.
pub fn lookup(transport: &dyn Transport, host: &Host, key: &JobKey) -> Result<Option<JobId>> {
    crate::errors::require_master(transport, host)?;
    let output = transport.run(host, &key_lookup_script(key))?;
    if output.code != 0 {
        bail!(
            "looking up key {key} on {} failed: {}",
            host.name,
            output.stderr.trim()
        );
    }
    let reply = output.text();
    if reply.lines().any(|line| !line.starts_with("existing=")) {
        bail!("unexpected output in key lookup reply");
    }
    parse_hits(key, &reply)
}

/// Exact key lookups share a scan and a ticket. An unreadable key leaves the
/// whole scan unproven, while duplicate hits are errors only for their key.
/// The colon on AWK array subscripts preserves numeric-looking keys like 01.
pub fn lookup_many(
    transport: &dyn Transport,
    host: &Host,
    keys: &[JobKey],
) -> Result<Vec<Result<Option<JobId>>>> {
    crate::errors::require_master(transport, host)?;
    let query = keys
        .iter()
        .map(JobKey::as_str)
        .collect::<Vec<_>>()
        .join(",");
    let script = key_scan_script(
        &format!("keys={query}"),
        r#"BEGIN { n = split(keys, K, ","); for (i = 1; i <= n; i++) want[":" K[i]] = 1 } "#,
        r#"(":" l) in want"#,
        r#"print l "\t" id"#,
    );
    let output = transport.run(host, &script)?;
    if output.code != 0 {
        bail!(
            "looking up keys on {} failed: {}",
            host.name,
            output.stderr.trim()
        );
    }
    let mut hits = keys
        .iter()
        .map(|key| (key.as_str(), Vec::new()))
        .collect::<HashMap<_, _>>();
    let reply = output.text();
    for line in reply.lines() {
        let (key, id) = line
            .split_once('\t')
            .context("invalid batch key lookup reply")?;
        hits.get_mut(key)
            .context("unexpected key in batch lookup reply")?
            .push(id);
    }
    Ok(keys
        .iter()
        .map(|key| parse_key_hits(key, hits[key.as_str()].iter().copied()))
        .collect())
}

/// Sets `$hit` to one `existing=<id>` line per job holding `key`, and
/// prints them.
///
/// One `find` and one `awk` over every job's `key` file, however many jobs
/// there are: a per-job loop forking `cat` is the shape that took `ls` to 14.1s
/// at 300 jobs (SPEC § Listing). awk compares each file's first line with the
/// key exactly and as a string: AWK would otherwise treat numeric-looking
/// keys like 01 and 1 as the same key. The key's alphabet ([JobKey]) leaves
/// nothing to quote or escape.
///
/// No glob: the remote shell is the user's login shell, and zsh aborts a
/// command whose glob matches nothing (`no matches found`), which is every
/// first dispatch -- measured over the loopback sshd, whose user's shell is
/// zsh. `find` has no such case.
///
/// A key that cannot be checked refuses: a `key` file awk cannot open or
/// that reads empty, a `find` that failed, or a jobs root that cannot be
/// looked at fails the script, because "no hit" there would start a second
/// job for an effect that may already exist. Only a jobs root seen not to
/// exist (`No such file or directory`) is no hit.
fn key_lookup_script(key: &JobKey) -> String {
    key_scan_script(
        &format!("k={key}"),
        "",
        r#"(l "") == (k "")"#,
        r#"print "existing=" id"#,
    )
}

fn key_scan_script(vars: &str, init: &str, matches: &str, emit: &str) -> String {
    format!(
        "{prelude}hit=; root={JOBS_ROOT}; \
         if mule_absent \"$root\" \"jobs root\"; then :; else \
           [ -d \"$root\" ] || mule_u \"jobs root $root is not a directory\"; \
           odd=$(find \"$root\" -mindepth 2 -maxdepth 2 -name key ! -type f) \
             || mule_u \"cannot search the job keys under $root\"; \
           [ -z \"$odd\" ] || mule_u \"a job key is not a regular file: $odd\"; \
           keys=$(find \"$root\" -mindepth 2 -maxdepth 2 -name key -type f) \
             || mule_u \"cannot search the job keys under $root\"; \
           if [ -n \"$keys\" ]; then \
             hit=$(printf '%s\\n' \"$keys\" | awk -v {vars} '\
                 {init}$0 == \"\" {{ next }} \
                 {{ f = $0; l = \"\"; if ((getline l < f) <= 0 || l == \"\") {{ bad = 1; next }} close(f); \
                   if ({matches}) {{ id = f; sub(/\\/key$/, \"\", id); sub(/.*\\//, \"\", id); \
                                  {emit} }} }} \
                 END {{ exit bad ? 2 : 0 }}') \
               || mule_u \"cannot read the job keys under $root\"; \
           fi; \
           if [ -n \"$hit\" ]; then printf '%s\\n' \"$hit\"; fi; \
         fi;",
        prelude = crate::remote::PRELUDE,
    )
}

/// The one job a lookup found, or none. Two jobs under one key mean two
/// clients raced past each other's ticket locks; picking one would hide that,
/// so it is an error naming both.
fn parse_hits(key: &JobKey, reply: &str) -> Result<Option<JobId>> {
    parse_key_hits(
        key,
        reply
            .lines()
            .filter_map(|line| line.strip_prefix("existing=")),
    )
}

fn parse_key_hits<'a>(key: &JobKey, hits: impl Iterator<Item = &'a str>) -> Result<Option<JobId>> {
    let hits = hits
        .map(|id| {
            id.trim()
                .parse::<JobId>()
                .with_context(|| format!("invalid job id in key lookup reply: {id:?}"))
        })
        .collect::<Result<Vec<_>>>()?;
    match hits.as_slice() {
        [] => Ok(None),
        [one] => Ok(Some(one.clone())),
        many => bail!(
            "key {key} names {} jobs ({}); refusing to pick one",
            many.len(),
            many.iter()
                .map(JobId::as_str)
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}
