# mule design

`mule` dispatches detached jobs through a private SSH control connection. A caller gets a six-hex-digit job ID, then polls, waits, or reads the remote artifact without holding an SSH session for the job's lifetime.

This document records the constraints, measurements, and rejected alternatives behind that design.

## Problem

A long `ssh host command` consumes a session channel until the command exits. On a host with `MaxSessions 1`, every concurrent call on that connection can fail with a misleading authentication error such as `Permission denied (keyboard-interactive)`.

Polling without a completion artifact also fails poorly: callers guess sleep intervals, time out, and cannot distinguish a finished process from a lost one. `mule` instead returns immediately after detached dispatch and treats the remote `rc` file as the completion signal.

Five concurrent SSH calls to a capped connection produced the defining result: **1 of 5 succeeded without a gate; 5 of 5 succeeded with one.**

## Measurements

| Claim | Result |
| --- | --- |
| A gate is necessary | Five concurrent calls: **1 of 5** succeeded ungated, **5 of 5** gated. |
| A retrying mutex is unfair | With four looping callers, the worst wait was **6 times the work**. One **0.25s** operation caused a **4.14s** wait. |
| A second master is a second connection | Two masters had distinct PIDs and carried concurrent traffic. |
| Connection isolation works | While `sleep 12` starved the default connection, the private connection answered immediately. |
| Isolation works both ways | While the private connection was held for **14s**, three probes on the default connection succeeded. |
| The tmux server is private | A session on `tmux -L mule` did not appear in `tmux ls`. |
| Dispatch is detached | Dispatch returned in **0s** while a full test suite kept running. |
| The master needs a terminal | A background `ssh -MNf` could not prompt for a hardware token. |
| Old artifacts misreport state | A leftover `rc` made a running job appear finished with the old code. |
| Duplicate tmux names are unsafe | A second `tmux new-session` printed `duplicate session` while its wrapper reported success. |
| Empty tmux config matters in tests | One measured server start took **3.5s** with personal config and **0.02s** with `-f /dev/null`, a **175x** difference. |
| Dispatch is cheap but not free | **125ms** per dispatch against **33ms** for a bare `ssh` over an existing master: ~65ms local startup, ~30ms round trip, ~25ms tmux. |
| An unpinned tmux config is expensive | A cold server sourcing a personal `~/.tmux.conf` took **4518ms** to start against **30ms** with `-f /dev/null`, a **150x** difference. |
| A per-job listing does not scale | 300 jobs: **14.1s** forking four processes per job, **0.13s** with three processes total. A 108x difference, paid inside the lock. |
| Lock poll interval is paid per handoff | Four callers, five rounds, 50ms of work each. A 20ms poll gave a p50 of ~275ms and a worst case of **443ms**; a 5ms poll gave ~237ms and **261ms**. |

## Three invariants

### 1. Use a private SSH connection

Each host uses `~/.ssh/mule/<host>.sock` by default. `MaxSessions` applies per connection, not per user. Other SSH traffic cannot take mule's session slot, and mule cannot take theirs.

This was measured in both directions. Two masters ran under different PIDs. A `sleep 12` on the default connection did not block mule, and a **14s** hold on mule's connection did not block three default probes.

### 2. Use a private tmux server

Jobs run under `tmux -L mule`. They do not appear in the user's default `tmux ls` output.

### 3. Never carry long work over SSH

Every SSH call is one of three things: a detached dispatch, an artifact read, or a **bounded synchronous op** (below). `run --wait` polls; it never attaches to the job. The private channel is not available to `rsync`, `git fetch`, or other bulk transfers.

An **18MB** transfer that held this channel for **30s** would recreate the original failure: every poll and tail would queue behind it.

**Amended (2026-11-20, human decision at the remote-workspace go/no-go): the third class.** A bounded synchronous op is a read, stat or write (no arbitrary command: human decision, 2026-11-20) that `mule serve --stdio` runs in one ticket-locked round trip, without tmux, from a per-caller stdio child. It is bounded by the host, not by the caller: every op runs under `/bin/sh` in its own session (or, on a host without `setsid`, its own process group) under a **1s** remote deadline (then everything of it is KILLed 1s later, and at its end whenever that comes), the payload read and the result delivery under their own remote timeouts, and the output under remote caps; a local hard kill backs that up. Longer work stays a detached job (`run`, `exec`): an op past 1s comes back rc 124 telling the caller so. There is no daemon: the child lives exactly as long as its caller's stdio, and nothing is shared between callers. See [Bounded synchronous ops](#bounded-synchronous-ops-serve).

## Contention and fairness

Only mule callers share mule's connection. Every SSH call takes the per-host ticket lock except the mux ops `-O check`, `-O forward` and `-O cancel` for **local unix** forwards. Each is handled in the master's mux loop and opens no session channel: `check` measured **0s**, and forward and cancel succeeded during a held session. `-R` is excluded, because a remote forward needs a server round trip. This includes `run`, `poll`, `wait`, `tail`, `ls`, `kill`, and `rm`; two simultaneous polls can hit the same cap as two dispatches.

**The lock is applied by the transport, not by callers.** `Transport::run` takes it and is a provided method; an implementation supplies only `run_unlocked`. That distinction is the enforcement: the rule above was previously prose, honoured by six call sites each remembering to wrap the transport, and a seventh that forgot would have compiled, passed every test, and quietly reintroduced the contention mule exists to remove. Now forgetting is not expressible, and a test asserts it by observation -- four concurrent callers must never overlap inside the unlocked primitive.

The exemption is structural too. `Transport::mux_op(host, MuxOp)` is the one lock-free path, and `MuxOp` is a closed enum (`Check`, `ForwardUnix(L, R)`, `CancelUnix(L, R)`) with no free-form arguments and no `-R`. Widening the exemption means editing the enum in review. A test asserts by observation that mux ops run while a `run` holds the ticket, and that four concurrent `run` callers still never overlap.

The lock lives at `~/.local/state/mule/<host>.lock`. A call then takes a second one, `sockets/<hash of the control socket>.lock`, always in that order: two host entries that name one socket, however each spells it, share a master and its one session, and under the name's lock alone both ran at once. The name's lock stays because an older mule takes only that one. A ticket lock gives bounded, first-come-first-served progress. A retrying mutex did not: four callers produced a worst wait of **4.14s** for **0.25s** of work. The lock records each waiter's PID and the holder PID, then skips either when that process is gone. After about **5s**, a waiter reports its ticket position and the holder PID but keeps waiting.

**Recovery exception.** A session can be held by an ssh no ticket accounts for: a mule process that dies mid-call releases its ticket (pid death) while its ssh, or the remote script behind it, keeps the session. Measured: a lease TERMed mid-dispatch, whose dispatch outlived its 3s grace, held the session for seconds under three parallel layer-3 suites, and the next `mule rm` was refused -- mu kept a job it meant to stop. So `Transport::run` retries one failure: a mux refusal proven from ssh's **own** log (`ssh -E` to a 0600 file created exclusively in `~/.local/state/mule/ssh`, a directory checked to be the user's own and 0700 before every call; any other directory, a symlink included, fails the call rather than being used, since a log in a shared temp dir sits where another user can plant or race names beside it), with nothing on stdout, while `-O check` still finds the master. That attempt never started the script, so it cannot run twice. Remote stderr never drives a retry: a script that ran can print the same text and exit 255, and judging by stderr re-ran it (measured: two calls, two side effects; with `-E` the spoof stays on stderr and ssh's log stays empty). On a proven refusal the caller releases its ticket, backs off (100ms doubling to 1s), and takes a fresh ticket **at the back**, so a refused caller never holds the queue through its wait. Later callers may therefore complete first: FIFO holds per attempt, not per call. The loop's budget is **12s**, inside mu's 20s stop budget with room for the queue, the ssh and the removal; when the time left is shorter than the next backoff it stops and reports the busy error (exit 1, so `rm` keeps the job). The 12s bounds only the retry loop. The ticket wait before each attempt is unbounded, deliberately (see above), so mule verbs may block on the queue, and **a caller needing a hard wall-clock bound must impose it** -- as mu does, with process-group termination and a timed-out stop that keeps the handle. Each `-O check` is killed after **2s**: a SIGSTOPped master left a plain check blocked at 12.31s (measured), and every verb checks the master before it queues.

The retry is safe only because no mule ssh can reach the host except through the master. When the mux client is refused, ssh falls back to a connection of its own; with `ProxyCommand=none` that fallback dialled the host directly and, where keys alone authenticate, ran the script outside the master (measured on the loopback sshd). mule therefore passes `ProxyCommand=/usr/bin/false`: the fallback dies at once, with no prompt, no connect and no execution, and a site `ProxyCommand` never starts (measured). It overrides a configured `ProxyJump` too. Multiplexing over the master is unaffected, since the socket is already connected.

**Lock files are published atomically and read tolerantly.** `holder`, `waiter.N`, `next` and `serving` are each written to a temp file in the lock directory and renamed over the target, all inside the counter `flock`. The earlier `fs::write` truncated first, so a mule SIGKILLed between truncate and write left a 0-byte file (measured on APFS), and every later locked call on that host failed parsing it until someone deleted it by hand: one close in nine runs of mu's lease smoke, and 12 of 12 SIGKILL-storm trials within 7-252 rounds. Nothing is fsynced. The rename is what defeats a dead process; an fsync only adds durability across power loss, and it ran inside the counter `flock` on every mule ssh: plain `fsync(2)` took an uncontended locked call from **9ms** to **14ms**, macOS's `F_FULLFSYNC` to **37ms**. Power loss needs no help: after a reboot every recorded pid is dead, and a file the crash left empty or torn is covered by the tolerant reads below.

Reads stay tolerant so hosts already wedged by an older mule heal. An empty or unparsable `holder` or `waiter.N` counts as no live process and is stepped over like a dead one. That is safe because every writer and every deciding reader holds the same `flock`, so a live writer is never mid-publication while a reader looks. A torn counter never defaults to 0: a `next` of 0 would re-issue live tickets, and a `serving` read too high would grant a ticket while its predecessor still holds the lock. Both are two holders. Each torn counter is rebuilt from the directory, then republished:

- `next` = the larger of every `waiter.N` + 1 and `serving` (+ 1 if a `holder` file exists). Only live tickets must not be re-issued, and a live ticket has either a waiter file or is the holder's, which is `serving`. With `serving` torn as well, a live holder still forces `next` to at least 1, since its own ticket is below `next`. Each of the two holder clauses is pinned by a test that fails without it.
- `serving` = the lowest live waiter's ticket, or `next` if no waiter is live, minus 1 while a live holder has the lock. The holder's own ticket is not on disk, but it sits below every live waiter, so its release (`serving + 1`) grants the next one. Too low only costs a step-over: a waiter steps over every consecutive dead ticket in one `flock` pass, so a run of hundreds left by a SIGKILL storm clears in one poll (400 measured at **3.96s** when it stepped one per 5ms poll).

Rebuilding always succeeds, so no torn lock file needs a human. A test SIGKILLs one of four looping callers at random points for 400 rounds, checking with a cross-process marker that two holders never overlap, and requires the lock to be free afterwards.

The lock poll interval is **5ms**. With four callers, five rounds each, and **50ms** of work per round, the workload has **1s** of serialized work and an ideal peak wait near **200ms**. A **20ms** poll interval had a roughly **275ms** median and **443ms** worst wait, and exceeded a **600ms** bound once in 15 runs. A **5ms** interval had a roughly **237ms** median and **261ms** worst wait across six runs.

Only the next caller in line polls that often. A waiter sleeps **5ms** for each ticket ahead of it, up to **250ms**, and recomputes that at every check, so its polls quicken as the queue drains. Fifty waiters all polling every 5ms used about a full core. A waiter can oversleep its turn, by at most 250ms, only when the calls ahead of it average under 5ms or were abandoned.

## Leases

A lease is a per-job foreground waiter, like `run --wait`. It holds a forward listener, which is not a session. It re-arms forwards after drift. It never re-dispatches, retries, queues or places a job, and every ssh call it makes is sub-second. The carve-out from [Add a local scheduler or supervisor](#add-a-local-scheduler-or-supervisor) covers idempotent forward repair, plus the detached child's retry of a dead lease's own stop ([Detached cleanup](#detached-cleanup)).

### `mule run --lease`

```text
mule run --lease [--host H] [--cwd D] [--human] [--max-secs S]
         --job-file F [--forward-unix LOCAL:REMOTE ...] -- <cmd>
```

The process mu runs as a remote worker's pane: it lives exactly as long as its job. `--lease` implies `--tui`, requires `--job-file`, and conflicts with `--wait`/`--no-tail`. It lives in `lease.rs`.

1. **Name the job first.** Generate the id, read its stop fence generation (the one this carrier owns; an unreadable fence exits 1 with nothing written or dispatched), **claim** the id on the host (one locked round trip that makes its state directory and starts nothing, [Reservations](#reservations)), and write the id to `F` -- a temp file in the same directory, mode 0600, one line, fsynced, renamed over `F`, then the directory fsynced -- *before* the dispatch ssh starts. A write failure exits 1 with nothing dispatched and the claim taken back. A lease that dies after the write leaves a name whose `mule rm` removes the claim if the dispatch never ran, so no window remains in which a job exists that nobody can name. The claim comes first because `F` is what its reader stops the job by: written before, it named another caller's job whenever the id was already taken, until the dispatch found out, and for good if a signal came first. No master for the claim means no `F`. A claim whose lease died before the write is pruned like an orphan.
2. **Dispatch** the job exactly as `run --tui` does, into the claimed directory. No master is exit 3, the lease's only exit 3.
3. **Forward** each spec through `forward`, without waiting for REMOTE: it is resolved per connection, and mu's ctl handshake retries `refused` itself.
4. **Hold.** One `-O check` (lock-free), a local drift check, and one locked probe per tick, at 1s settling to 5s and resetting on change.
   - `rc` present: print the final screen, unforward, exit with the job's code. Orphan: unforward, exit 5. Missing: unforward, exit 1.
   - Master gone, or the probe failed mid-call: **do not exit** -- exiting tells mu the agent died while it still runs. Print once `master for H is gone; a human must run: ssh -MNf …` (or `lost contact`), then check every 5s. When the master returns, the drift check re-forwards.
   - Drift: no record, LOCAL's dev+inode not the recorded ones, or the master pid not the recorded one (a replaced master has none of the old forwards). Re-run `forward` for those specs only. All local stat plus `-O check`: no channel. A wedge seen here prints the hand-back line once and keeps holding.
5. **Screen.** A status line names the job, host, state, forwards, the literal `muster pick-and-connect --mode agents  # (tmux: prefix a) ctrl-g shows crew, select mule-<id>` (printed, never run) and `mule rm --host H <id>`. While mirroring, the probe is `From::Screen`: the same locked call also runs `capture-pane -p -J` (falling back to the saved `screen`, never the transcript). The screen is mirrored until **30s** after the first successful forward -- enough for mu's startup scan and `mu agent read` -- and after that a probe carries the capture only on the tick after a change of state, and at exit. Stdin is not forwarded. Every write is fallible and ignored.
6. **Signals** (SIGHUP, SIGTERM, SIGINT), through [detached cleanup](#detached-cleanup): `dup2` `/dev/null` onto fds 1 and 2, spawn the detached `mule rm <id>`, run `unforward` (lock-free; bounded at 3s on a thread, since the main thread may hold a LOCAL's flock; 1s was too short on a loaded machine, where each `-O cancel` spawn took up to 0.45s), exit 129/143/130. The main thread parks. Before the `rm`, the signal path closes the lease's ssh gate, and from then on no locked call starts. A named dispatch still waiting for its ticket, not yet admitted to the gate, is refused and the job never starts: the command's side effects are what an `rm` cannot undo, while the `rm` of a job never made is a no-op. The one call already admitted (the dispatch or a probe) gets a bounded, best-effort wait of up to 3s to finish first, and the gate stays closed whether or not it finished (the stop's returned bool only reports whether a call was seen in flight at its last look before the deadline; nothing relies on it): an `rm` that overtook an admitted dispatch would be a no-op and leak the job, and killing a local ssh does not free its session -- the remote script holds the channel until it ends (measured: 2.99s for a SIGKILLed `sleep 3` holder) while the ticket goes with the lease's pid, so the next caller would be refused; a signal before the job is named stops nothing, because nothing was dispatched.
7. **SIGKILL** leaves the job running, the forward in the master and `F` naming the job. mu's stop template ends the job; the next `forward` of the same LOCAL replaces the stale listener.

**Exit codes:** the job's own code; 1 missing; 3 only at startup; 5 orphan; 129/130/143 after a signal, not proof of cleanup. The codes overlap; mu reads only pane liveness.

**Cost:** one locked call per tick, 1s settling to 5s, with the capture folded in during the mirror window. Four leases at 5s are 0.8 calls/s, roughly 3-8 % channel occupancy at 30-100ms each, fair through the ticket lock.

### `mule run --lease --attach <id>`

```text
mule run --lease --attach <id> [--host H] --job-file F [--forward-unix LOCAL:REMOTE ...]
```

A new carrier for a job that is already running, after its lease's pane died (2026-11-04 aiv-blog: reconcile reaped six lease agents whose jobs ran on, and nothing could put a pane back on them; mu's `agent reattach` runs this). `--attach` requires `--lease` and `--job-file` and conflicts with `--cwd`, `--max-secs`, `--human` and a command. **Attach is not a re-dispatch**: it is the same process as a lease minus step 1 and 2 -- nothing is started, so it stays inside the supervisor carve-out. It lives in `lease.rs` (`attach`, `attach_cli`).

1. **No master**: exit 3 with nothing written.
2. **Lock the stop fence** for `<id>` (below, [Detached cleanup](#detached-cleanup)), waiting out a stop attempt in flight: after the wait the probe sees what that attempt left. An older mule's fence is held with it, made if need be, so none of its stops can start an attempt before step 5 either.
3. **Probe once**, state only. Anything but Running (done, orphan, missing) or a probe error exits 1, with the job file untouched and the generation unchanged.
4. **Bump the generation, then publish `F` without replacing anything**: once `F` names the job, no older stop can end it. A refused publish takes the bump back, since the stops it retired are still wanted. Missing: a temp file (as in step 1 of a lease), then `link(temp, F)`, which fails with EEXIST instead of replacing a file that appeared since the read; the re-read then decides. Naming this id: kept. Another id, empty, invalid or unreadable: exit 1, untouched. `rename` is the wrong primitive here: it replaces whatever won the race, and `F` is mu's only handle to the job.
5. **Own the bumped generation**: the number is stored with the id where the signal path reads it, under the same mutex, before the fence is released. An old carrier's stop child that wakes after that locks, sees a generation that is not its own and exits with no `rm`; this carrier's own stop is fenced with the new number and still kills the job. A signal before the id is stored stops nothing (if it lands after the bump in step 4, the job runs on and mu keeps its reservation).
6. **Hold** exactly as a lease does (steps 3-7 above), with the same exit codes. It may wait on the ticket queue and on the fence, so no startup time bound is promised.

**Forward repair needs no new code.** The hold's first `forward` runs cancel, unlink, forward, verify. That repairs a dead carrier's stale listener for an identical spec, a LOCAL unlinked while the master's entry survives, a replaced master, and a changed REMOTE whose record still names the same master (the first three driven through an attach in `tests/local_sshd.rs`; the last is `forward`'s record path). It cannot repair a wedged forwarding table, or a different surviving REMOTE whose record is lost: the hold reports that, keeps holding, and mu's ctl handshake fails.

### Forwards

`mule forward --unix LOCAL:REMOTE` and `mule unforward` carry control-sized unix sockets over mule's master. OpenSSH's answers cannot be trusted, so each was measured on a loopback `MaxSessions 1` sshd (OpenSSH_10.3p1):

| Action | Result |
| --- | --- |
| `-O cancel` of a forward that is gone | prints `port not found`, exits **0** |
| `-O cancel` of a live forward | closes the listener and **leaves the file** |
| `rm LOCAL`, then `-O forward` | exits **0**, binds nothing: the master still lists the forward |
| client-side `-o StreamLocalBindUnlink=yes` on `-O forward` | ignored; the master's own setting governs, so `master_command` sets it |
| `-O forward` while the only session is held | succeeds, as do `-O cancel` and three concurrent forwarded connections |
| `-O forward` of a REMOTE that does not exist yet | succeeds, and `connect(LOCAL)` succeeds; REMOTE is resolved per connection |
| **Wedge:** `L:R`, then `L:R2`, then cancel one | both listeners close, the table still lists one; later `cancel` says `port not found` and `forward` exits 0 and binds nothing. Only a master restart recovers |

So an exit code proves nothing, file existence proves nothing, `connect(LOCAL)` succeeding proves a live listener, and one LOCAL must never go to two REMOTEs. `forward` does, for each spec: cancel a recorded different-REMOTE spec on the same master pid; cancel; unlink LOCAL if it is a socket (exit 1 if it is anything else); `-O forward`; **verify** by `connect(LOCAL)`; write the record.

The record, `~/.local/state/mule/sockets/<hash of the control socket>.forwards/<hash of LOCAL>`, holds LOCAL, REMOTE, the master pid from `-O check` and LOCAL's dev+inode after binding. It is what makes the wedge avoidable, since OpenSSH has no `-O list`. It is kept by control socket, like the ticket lock, because the forward table is the master's: two host entries that name one socket kept a record each, so neither cancelled the other's REMOTE, and a rollback under one name cancelled a listener the other's caller had been told was up. The hash of LOCAL is taken with its directory resolved, so `/d/x/../s` and `/d/s` share a record and a lock; LOCAL itself is recorded, and given to ssh, as the caller spelled it, because a cancel must repeat the forward's string to the byte (`/d/./s` is not `/d/s` to a master, though a path comparison calls them equal) and because a resolved path can pass the ~104 bytes a socket path has on macOS. A record an older mule kept under `forwards/<host>/`, by any spelling of LOCAL, is read until the next `forward` replaces it, and every record of LOCAL is cancelled then: an older lease still running can write one beside the current. It is forward state for the master mule owns, not a job index.

A failed verify after the sequence means the table is wedged. That exits **3**, the hand-back code, naming `ssh -O exit` and the master command: it needs the same human act as a missing master. Any other failure cancels what this call added and exits 1. The record also names the `forward` call that wrote it (`owner`), and the rollback undoes a LOCAL only while the record is still its own: another call may have forwarded that LOCAL since, and its caller was told so. Every `forward` and `unforward` of one LOCAL runs under an exclusive local `flock` beside the record, `<hash of LOCAL>.lock`, held from the record read to the record write; before it, always in that order, it takes the lock an older mule would, `forwards/<host>/<hash>.lock`. Without it two callers sending one LOCAL to different REMOTEs both passed the pre-cancel before either wrote a record and wedged the master (reproduced: 5 of 40 racing pairs both exited 0, all 40 left the table wedged). It is not the session ticket lock: mux ops stay outside it, so a held session never queues a forward. The kernel drops it when its holder dies, and different LOCALs never wait on each other.

`unforward` cancels, unlinks and deletes the record, and is idempotent: an already-missing socket or record and a missing master are success. A real local I/O failure (the unlink or the record delete failing for any reason but not-found) exits **1** naming the path, and keeps the record. Every spec is still attempted. Best-effort cleanup, such as rolling back a failed `forward`, ignores errors.

## Job identity and remote state

`run` generates a six-character lowercase hexadecimal ID. Generated IDs avoid user-chosen tmux name collisions and stale state from reused names. An ID is only 24 bits, so a dispatch claims it with a plain `mkdir` of its state directory, which either makes the directory or fails. An ID already in use, by a directory or by a session tmux calls a duplicate, starts nothing, touches nothing of the other job's, and is replaced by another. Hex also avoids `:` and `.`, which tmux reserves in target syntax.

Each job lives under `~/.local/state/mule/jobs/<id>/`:

```text
owner   the token of the reservation, written as the directory is made
cmd     command as entered, for ls
log     merged stdout and stderr, or a raw TUI transcript
rc      exit code, written only after completion
cause   `killed` or `timed_out`, written just before the rc mule itself records; the first one stands
mode    `tui` for explicit terminal jobs; absent for ordinary jobs
screen  final visible screen for a completed TUI job
key     the caller's key, one line, for a job dispatched with `run --key`
expire-key  present only when the original dispatch opted in to key expiry
```

The remote artifact is the only source of truth. There is no local job index. The `rc` file is durable across dropped connections and distinguishes these states:

| State | Meaning |
| --- | --- |
| `running` | The tmux session exists and `rc` does not. |
| `done` | `rc` exists. |
| `orphan` | The state directory exists, but the session is gone and `rc` does not exist. |
| `missing` | The state directory does not exist, and neither `mule-<id>` nor `watch-<id>` does. |
| `unknown` | One of the checks above could not be made. `poll --json` only. |

Absence is seen, never inferred ([Remote snippets fail closed](#remote-snippets-fail-closed)). `[ -d ]` is false behind an unsearchable parent, and `tmux has-session` exits 1 for a client/server protocol mismatch as it does for a missing session, so the probe used to read both as "gone": a live job behind an unreadable parent was `missing`, and a running job under a mismatched tmux was an `orphan`. Now the probe proves each fact it answers from: the directory seen not to exist with `ls -d` (gone only on `No such file or directory`), and both sessions read from one `list-sessions` (empty only on tmux's own "no server" errors), read before `rc`. `missing` is `rm`'s proof: no directory, and neither `mule-<id>` nor `watch-<id>`. `orphan` is a directory, no session, an `rc` seen not to exist, and a `cmd` that does. `done` is an `rc` read as a regular file whose whole content is a number. Anything else is `unknown`, with the reason; a state directory gone under a live session is `unknown` too, since something of the job still runs.

`poll --json` answers all five states with exit 0, and no master is still exit 3. Every probe failure is `unknown` there, not only a check that could not tell: a refused session, a dropped ssh or a malformed reply all leave the state unproven. A caller recovering from its own crash (mu, reconciling a job it may have started) must never read "cannot tell" as "gone", and when `missing` was exit 1 it shared that code with every failure. Everywhere else a missing job is an ordinary error (exit 1), and an `unknown` one is the probe error it was (exit 1 for `poll`, `wait`'s lost contact, the lease holding on). `kill` writes `137` if `rc` is absent before destroying the session. An orphan therefore means that mule did not stop the job normally. `rm` destroys the session if needed, then removes the state directory.

### Reservations

An id is 24 bits, so an id is not proof of whose job it names: another job can have drawn it first, or since. A plain `mkdir` of the state directory reserves the id, atomically, and the dispatch writes its `owner` there at once: a random 128-bit token. An id is in use if its directory exists, or a `mule-<id>` **or `watch-<id>`** session does. tmux refuses a second `mule-<id>` by itself; nothing refused the `watch-<id>` a job leaves asleep when its session is ended from outside, and that watchdog then ended a new job of the same id.

Whatever acts on an id that no user or key named acts only while `owner` still holds its token:

- **A signal's cleanup** (`rm <id> --owner TOKEN`). `exec` and a lease choose the id before the host has said whether it is free, and a signal can land in between. No directory, no `owner` or another one is exit 0 with nothing touched: `owner` precedes anything that runs, so none of those is this caller's job. One that cannot be read is exit 1, and retried.
- **A lease's dispatch**, which follows its claim in a second round trip. A claim that is another job's by then is an id in use. A claim that is gone was removed by someone who was told the job is gone, so nothing is started and the lease exits 1. The token is checked again before `cmd` is put in place and before a rollback.
- **The watchdog**, before it writes `rc` or kills the session.

`rm <id>`, `kill` and `--attach` take the id from a user, or from a caller's own record, and act on what it names.

### Caller keys

`run --key K` stores `K` as the job's `key` file, written before `new-session`, so no job runs without the key that names it. A dispatch whose key exists starts nothing and returns that job's id, whatever its state: a finished job is the effect that already happened. The id stays generated. An ordinary key stays with its job until `rm` removes the state directory. Prune runs before key lookup, so applying ordinary `keep_days` to keyed jobs would let the same key repeat its effect (review of P7a). `rm --all` explicitly removes finished keyed jobs.

`run --key K --expire-key` opts that job in to a 24-hour recovery window from the exit record's mtime. The dispatch writes the marker in the same guard as the key. The prune pass only removes a marked job when it can read the old exit record and prove both tmux sessions are gone. Candidate-specific errors spare that job without blocking other cleanup; a shared probe failure stops the expiry pass but leaves ordinary cleanup independent. Each dispatch probes at most three candidates, starting at a rotating offset (`now % total`), so a backlog drains across dispatches without blocking the one it rides in. Once removed, the key can be reused. Pi uses this option for detached workspace tools; its recovery uses lookup only, so a missing result does not cause another dispatch. Leases cannot opt in, and passing the flag on a replay does not modify an existing job.

The check and the start are one remote script. The lookup is one `find` of every job's `key` file and one `awk` that compares each file's first line with `K`, as a string (bounded processes, like `ls`). Not a glob: the remote shell is the login shell, and zsh aborts a glob that matches nothing. Not a plain `==` either: awk compares two numeric-looking values as numbers, so `01` and `1` were one key and the second caller's command never ran (review of P7a); concatenating `""` forces a string comparison. The script holds the ticket lock for its round trip, so two mule calls on one client cannot both pass it: measured, five concurrent `run --key` of one key over a `MaxSessions 1` connection made one job and printed one id. Callers on two clients are not serialised, and two jobs under one key are then an error naming both, never a silent pick. A lookup that cannot be completed refuses the dispatch: a `key` file that will not open or reads empty, a `find` that failed, a jobs root that cannot be looked at. "No hit" there would start the effect a second time.

`K` is 1-128 characters of `A-Z a-z 0-9 . _ -`, not starting with `-`, parsed at the boundary like an id. Nothing in it is syntax for any layer it crosses, and it fits one line of `key`. mu's keys are UUIDs.

`run --lease --key K` must never name in `--job-file` a job that does not hold its key, so the claim every lease makes before the job file is written ([Leases](#leases)) takes the key too: one locked round trip that looks `K` up and, only if no job holds it, makes the fresh id's state directory and writes its `key`, starting nothing. Held by another job: the lease owns that job as `--attach` does (fence lock, one probe, the fence bumped, the job file published without replacing anything), except that any state is accepted, `unknown` included; the hold then reports how the job ends. Claimed: the job file names the fresh id, then an ordinary dispatch, whose key check finds the job's own claim and starts it. Two keyed leases racing each other serialise on the claim, so the loser holds the winner's job, and both job files name it. Before, both looked the key up, both wrote their own fresh id, and the loser's dispatch found the winner: it exited 1 with a job file naming an id that never ran (review of P7a, reproduced with delayed lookups). A claim whose lease dies before its dispatch is a state directory with a `key` and no `cmd`: a later `run --key K` finds it, and the probe reports it `unknown`, never `orphan` or `missing`. A lease whose job-file write fails takes its claim back with `rm`, and a lease is named for its signal path before its claim, so a signal before the dispatch removes the claim too.

**The claim proof path.** A claim records its claimer in a `claim` file, written before the `key`: `pid=<pid> host=<host> start=<start>`, where the start time is `ps -o lstart=` of the claimer's process, read under `LC_ALL=C` and `TZ=UTC` (lstart is wall-clock time in the reader's zone, so two mule processes with different `TZ`s would read one live claimer's start as two times). A keyed lease that finds the key held by a claim that never started (no `cmd`, and neither session in a list tmux gave) rolls it back and dispatches only on proof the claimer is gone: the same host name, and the pid absent or now a different process, with another start time. The rollback is one locked round trip that removes the directory only if it still has no `cmd`, no session and the same claimer record. The lease then claims afresh, so two leases that both find the claim abandoned end with one job. Anything else is not proof, and the lease holds the claim as `unknown`, naming `mule rm --host H <id>` as the human path: a claimer on another host, a live claimer, a claim with no record (an older mule's), a record that will not parse, a `ps` that fails. This is mu's creator-gone gate (mu plugins spec, D4) applied to mule's own claim. Before, any claim whose lease died before dispatching was held as `unknown` by every later lease for the key, forever, and its command never ran (review of P7a, round 3).

**Reading or searching remote state that fails is `unknown`, never absent** ([Remote snippets fail closed](#remote-snippets-fail-closed)). In `ls`, a row whose `rc` or `key` will not read, or is not a regular file, has state `unknown` and a `reason`, and `--key-prefix` exits 1 if any job's `key` is like that: whether it holds the prefix cannot be told, and an empty answer was an authoritative "no such job" (review of P7a). `--running` and the prefix filter run after that guard: filtering first dropped the job whose key would not read, and the guard then saw nothing to refuse (review of P7a, round 2).

`ls --json --key-prefix P` lists only keyed jobs whose key starts with `P`, with a `key` field, at any age: the 24-hour window would hide an old finished job, and a lookup that missed it would start the effect again. A host under `unreachable` was not searched, so "not found" there means "cannot tell". Every keyed row in `ls --json` carries `key`; an unkeyed row has no `key` field, byte-identical to the rows before keys existed.

A job wrapper has this shape. The log is capped at `max_log_bytes`; `-f /dev/null` stops a personal `~/.tmux.conf` from inflating dispatch:

```sh
tmux -L mule -f /dev/null new-session -d -s mule-<id> \
  '{ cd ... && sh < <state>/cmd; rc=$?; \
     if [ ! -f <state>/rc ] && tmux -L mule has-session -t mule-<id>; then \
       echo $rc > <state>/rc.tmp && mv -f <state>/rc.tmp <state>/rc; fi; } \
   | { head -c <max> > <state>/log; head -c 1 > <state>/.overflow; cat > /dev/null; ... }'
```

The wrapper records `rc` only if nothing recorded one first and only while its own session still exists. A session torn down from outside (`kill-session`, `kill-server`, or `mule kill` after it writes 137) hangs up every process in the pane, but bash and zsh do not die at once while they wait for a child: the child dies with 129 and the shell could still run the write on its way out, putting 129 over `kill`'s 137, turning an orphan into "done 129", or leaving only the redirection's truncation, an empty `rc` that `kill` failed to parse. Whether it got that far depended on the server's signal order. Measured: under tmux, which leaves the hangup to the kernel, never (16/16); under vtmux, which also signals the pane's group itself, `mule kill` kept 137 in 3/8 rounds under `sh` and 0/8 under zsh. A torn-down session is gone before its panes are hung up, and a job that ends by itself is still in its session, so `has-session` is the fact that does not race. A `trap ... HUP` was rejected: bash 3.2 ran it only after the write. The temp file and rename mean no reader sees a half-written `rc`; the watchdog and the TUI wrapper rename theirs too. The TUI wrapper otherwise keeps its own gate (`rc` absent).

With `--max-secs` or `max_job_secs`, a second `watch-<id>` session writes **124** only if `rc` is still absent and the job is still its own ([Reservations](#reservations)), then kills the job session. Normal completion destroys the watchdog and keeps the command's own rc.

Both the command and a user-supplied working directory are base64-encoded. They cross the local argument parser, the remote shell, tmux argument parsing, and `sh`; layered quoting reopens injection and expansion bugs at each boundary. The `cmd` file is a display copy, not executable input.

By default, only the final command shell receives `MU_MANAGED_AGENT=1` and
`MU_AGENT_NAME=mule-<id>`. A non-empty local `MU_WORKSTREAM` is base64-encoded,
decoded into that shell's environment, and otherwise omitted. `run --human`
omits all three variables. The SSH dispatch shell and watchdog never receive
this metadata.

## Shell and working directory

Jobs use a non-login, non-interactive shell, so login profiles do not run. A command therefore does not inherit whatever an interactive session would have set up, which is what stops a job depending on a host's dotfiles: an irreproducible job fails as "works when I ssh in, fails under mule", and the person debugging it is rarely the person who edited the dotfile.

**Bash is a partial exception, and it matters in practice.** Bash sources `~/.bashrc` even for a non-interactive command when its input is a network connection — the historical rshd/sshd case. So a `PATH` set in `.bashrc`, above that file's usual interactive bail-out, does reach a job. What does *not* run is `.bash_profile`, which is where an environment manager's `activate` normally lives.

That distinction is the whole of it, and it is usually enough. Measured on a host using `mise`: with the shims directory added to `PATH` in `.bashrc`, a job resolved `node`, `cargo`, `npm`, `python3` and `git` at the same versions a login shell gave. Shims exist precisely so activation is not required.

### Sourcing login files is out of scope

Considered and rejected: a config key or flag to run jobs under a login or interactive shell, for the full environment.

Measured per invocation on a real host: `sh -c` **1ms**, `bash -ic` **58ms**, `bash -lc` **83ms**, `zsh -ic` **97ms**. Against a ~125ms dispatch, a login shell is a ~65% increase on the operation this design exists to keep short — and it bought nothing on the host tested, because every tool already resolved through shims. The only observable difference was `PATH` length and shim-versus-activated paths, at identical versions.

A caller who genuinely needs activation can ask for it, explicitly and visibly in `mule ls`:

```sh
mule run '. ~/activate.sh && npm test'
```

A finer-grained key — "bash plus this one manager" — is worse still: it is a small environment DSL inside a dispatcher, and the managers already answer it with shims. If a host ever proves it needs this, the honest shape is one opaque `shell` key holding the command to run, not a boolean and not a list of managers. Adding it before a host demands it would mean building, testing and maintaining a key nobody asked for.

`run --cwd <dir>` sets the working directory. Otherwise mule uses the host's `default_cwd`, then the remote home directory. A failed `cd` fails the job instead of running in the wrong directory. For non-POSIX activation files, invoke their shell explicitly.

The directory is a **path, not a shell expression**, and those two requirements pull against each other. Encoding it keeps a space or a `$(...)` from being interpreted; encoding it also stops `~` and `$HOME` expanding, and only the remote shell knows the remote home. So a home-relative path is emitted as an unquoted `$HOME` with the remainder still encoded, which satisfies both: `~/dir with space` expands *and* cannot split.

`~`, `~/`, `$HOME` and `${HOME}` are all recognised, with or without a sub-path. `~user` is not, and neither is `$HOMEDIR` — the first is a different problem, the second a different variable, and both are treated as literal paths. General expansion is refused deliberately: evaluating arbitrary `$(...)` in a configured path would hand back the injection surface the encoding exists to remove.

## Configuration

The first run without a config file writes a commented template to the default
path and exits non-zero, naming the file and the next step. A bare
`No such file or directory` names a path but not what belongs in it, which
leaves a first-time caller nowhere; a file that already exists is something to
edit.

Every host in the template is commented out, so it configures nothing: mule
cannot know a host name, and inventing one produces confusing failures against a
target that does not exist. Ordinary commands never seed an explicit `--config`: a missing path may be
a typo. `mule init` seeds the path it is given.

The default file is `~/.config/mule/config.toml`. Host entries are user intent, so a text file is easier to edit and diff than a state database.

```toml
[hosts.build]
target = "build"
socket = "~/.ssh/mule/build.sock"
tmux_socket = "mule"
max_running = 4
default_cwd = "~/work/project"
keep_days = 14
max_job_secs = 0
```

Only the section is required; `target` defaults to the section name. The socket defaults to `~/.ssh/mule/<name>.sock`, the tmux socket to `mule`, `max_running` to **4**, `keep_days` to **14**, and `max_job_secs` to **0** (unbounded). There is no nonzero default because legitimate builds can run for six hours; an arbitrary cap would make mule kill correct work unexpectedly.

Every job verb accepts `--host`. The flag is optional when exactly one host is configured.

## SSH master

Mule requires an existing control master and never opens one:

```text
mule: no control master for build
  run: ssh -MNf -S ~/.ssh/mule/build.sock -o ControlPersist=8h -o StreamLocalBindUnlink=yes -o ServerAliveInterval=5 -o ServerAliveCountMax=3 build
```

Opening a master may need a prompt (a hardware token, a second factor) that only a terminal can answer, so a missing master exits **3**. A master lasts until `ControlPersist` runs out or the connection under it drops, whichever comes first. The master sends a keepalive every five seconds and closes the connection after three unanswered probes. A resumable transport can hold the connection across drops: for example Eternal Terminal with a port forward to the host's sshd, and the host's ssh config pointing at that port. mule resolves its target through ssh, so it needs no change.

### Exit 3 is a request for a human, not a transient error

By default a command's own exit 3 (`exec`, `wait`, `run --wait`) is also 3, so a caller cannot tell the command from mule's handback by the code. `--strict-codes` on those three verbs closes that: a command's 3 comes out as **8**, the lowest code mule produces nowhere else, and stderr carries a diagnostic note `mule: command exited 3 (remapped to 8)` (for `exec`, ahead of the command's own stderr; for `run --wait`, dispatch notices can precede it, so it may not be first). Other command codes pass unchanged, and mule's own codes, 3 included, are untouched. 8 was chosen by elimination: 0-7, 124, 129, 130, 137 and 143 are taken. A command can still exit 8 itself and mule does not rewrite it, so under the flag 8 is "the command's 3 *or* its own 8" and the stderr note is diagnostic only (a command can print the same line and exit 8, byte-identically); callers must rely only on '3 = handback': under the flag 3 always means mule's handback in `exec`, `wait` and `run --wait`, never a command. When `exec` returns 7 the command's code is already replaced, so nothing is remapped or reported. The flag is opt-in so default behaviour is byte-identical.

Every other failure is something a program can reason about; this one needs an act that no retry produces. A caller that gets exit 3 **stops and asks an operator**. Three responses are wrong:

| Response | Why it fails |
| --- | --- |
| Retry, or sleep and retry | The master does not appear without the human. The wait is unbounded. |
| Run `ssh -MNf` from the agent | It cannot answer the prompt without a terminal, and fails opaquely in the background. |
| Fall back to `ssh host command` | Holds a session channel for the job's lifetime and starves every other tool on a capped connection. |

One prompt unblocks every job for as long as the master lives, so the escalation is cheap. An agent that improvises turns a short interruption into a broken host.

One caller waits for a master instead: the **detached stop child** a lease (or `exec`) spawns from its signal path (`rm --retry-for`, [Detached cleanup](#detached-cleanup)). It has no terminal and opens nothing. It polls `-O check`, which opens no session, every 5s, gives up at a soft deadline, and records that it gave up.

## Commands and output

```text
mule run [--host H] [--cwd D] [--max-secs S] [--human] [--key K [--expire-key]] [--tui | --wait [--no-tail] [--strict-codes]] <cmd>
mule poll <id> [--host H] [--json]
mule wait <id> [--host H] [--timeout S] [--strict-codes]
mule tail <id> [--host H] [-f | --transcript] [--all | -n LINES]
mule ls [--host H] [--all] [--running] [--json] [--full] [--key-prefix P]
mule kill <id> [--host H] [--rm]
mule rm [<id> [--owner T] [--retry-for S [--fence-gen N] [--failed-file F]] | --all] [--host H]
mule exec [--host H] [--cwd D] [--max-secs S] [--no-detach] [--strict-codes] -- <cmd>
mule run --lease [--host H] [--cwd D] [--human] [--max-secs S] [--key K] --job-file F [--forward-unix L:R ...] -- <cmd>
mule forward | unforward [--host H] --unix LOCAL:REMOTE ...
mule serve --stdio [--host H]
mule host list [--json]
mule host info [--host H] [--json]
```

`poll` prints `running`, `orphan`, or the exit code; for a running job its stderr hint includes elapsed runtime. `poll --json` prints `{state, rc, runtime_secs, log_size}`, plus `drained` for `done` (the log pipeline wrote its `drained` marker after the log and its `truncated` marker, and only if each of those writes worked, so both are final; `rc` lands before a process the command left holding stdout lets the pipeline drain, and a `kill` in that gap ends the session with the pipeline cut, which the session's absence alone reported as drained) and `reason` for `unknown`, and exits 0 for all five states ([Job identity and remote state](#job-identity-and-remote-state)). `wait` prints no job output and exits with the job's code. `run --wait` prints the ID first, follows the log, and exits with the job's code. Printing the ID first preserves the recovery handle if a later read fails.

`run --max-secs S` overrides the host's `max_job_secs` for that job; zero means unbounded. A portable watchdog runs in a separate private tmux session, so it needs no `timeout(1)` (absent on stock macOS), does not hold SSH, and cannot leave its `sleep` keeping a fast job alive. If that session cannot be started the command is not run: the job says so in its output and ends with **125**, GNU `timeout`'s code for its own failure, rather than run without the bound. At the cap it writes **124**, GNU `timeout`'s established code, then destroys the job session and its process tree. Normal completion destroys the watchdog and preserves the command's own rc. This remote runtime bound is deliberately distinct from `wait --timeout`, which only stops the local caller waiting and leaves the job running.

For an ordinary job, `tail` writes raw bytes because lossy UTF-8 conversion would corrupt the artifact. Standard output and standard error stay merged to preserve their order. A caller that needs separate streams can redirect them inside the submitted command.

For a TUI job, plain `tail` captures the running pane or reads the saved final
screen. `tail --transcript` explicitly reads the raw terminal transcript using
the same selection behavior as an ordinary log. `tail -f` refuses with screen
and muster agents-view hints: streaming redraw bytes is not useful, and a missing
pane never silently falls back to those bytes.

A one-shot transcript or ordinary `tail` reads only the last **64KB** by default. `--all` reads the full log, and `-n` reads the requested number of lines. A **200MB** read would hold the only channel slot and defeat the design. Follow mode reads only bytes added since its previous offset.

`poll`, `wait`, and follow mode use one probe shape that returns `rc`, session presence, log size, and requested bytes. Follow starts at a **1s** interval, doubles to at most **5s** while quiet, and resets to **1s** when output arrives. Once `rc` lands it reads on, every 100ms, until the log is `drained` or the session is gone, for at most 5s; past that, or if the log was never finalized, it says on stderr that the output may be incomplete and still exits with the job's code. The 5s bounds each of those probes too, its wait for a ticket and its ssh included: one still queued gives its ticket up, and an ssh still running is killed. `--wait --no-tail` polls state, waits for the log under the same bound, then reads it once. That last read is the output itself, so it waits its turn like any other call.

The stable mule-specific exit codes are:

| Code | Meaning |
| --- | --- |
| 3 | No SSH control master. |
| 4 | Wait timed out. |
| 5 | Job is orphaned. |
| 6 | Connection dropped while waiting. |
| 7 | `exec` only: the output is partial -- it hit `max_log_bytes`, a process the command left behind still holds its stdout, or the job's session ended before its log was written out. |
| 8 | `--strict-codes` only: the command's 3 or its own 8 (ambiguous). |

A refused session channel is classified instead of exposing the misleading authentication message. A dropped connection during a wait reports that the detached job continues and prints `mule tail <id>` as the recovery command.

## `exec`

`mule exec [--host H] [--cwd D] [--max-secs S] -- <cmd>` gives `ssh host cmd` semantics over mule's private connection, for a caller that needs a synchronous command and must not hold the default master. mu's `--exec` template is the motivating caller: a remote `git worktree add` is budgeted at 120s, which would be 120s of refused sessions on a capped host.

It is an ordinary detached job with a foreground waiter, so invariant 3 holds: no ssh call lasts more than a round trip. It differs from `run --wait` in five ways:

- **Separate streams.** exec uses its own wrapper mode, which writes stdout to `$d/log` and stderr to `$d/err`. The `cd` is inside the stderr redirect, so a bad `--cwd` leaves its reason on stderr's first line, as `ssh host cmd` would. After the job ends, exec prints the log to stdout and then the err file to stderr, in one locked read. [Split stdout and stderr](#split-stdout-and-stderr) rejects two logs *for the job artifact*; exec is a synchronous ssh stand-in, not an artifact reader, so the amendment applies to exec only.
- **Quiet stderr.** No id line and no hints. mule's non-fatal diagnostics (the lock-wait notice, `max_running`, dispatch-pattern warnings) are suppressed, so stderr is the command's plus mule's fatal errors. A caller reads "why" from stderr's first line.
- **Fast poll.** The interval starts at **100ms** and doubles to a **1s** cap, not the 5s a detached job settles at, because the caller is blocked on it. A 30s command costs about 30 probes.
- **Exit status.** exec exits with the command's code and removes the job in the same round trip that reads it. If the log reached `max_log_bytes` (or the err file did, which has no wrapper-side cap and is bounded on read), it exits **7**: partial output delivered, never mistaken for complete. So does a command that leaves a process holding its stdout (`sleep 30 &`): the log pipeline, and so the job's session, never ends, the log cannot be known complete, and exec prints `output incomplete: a process still holds the command's stdout` instead of returning the job's code beside a possibly-empty log. So does a session that something else ended with bytes still in the pipeline: the session's absence proves nothing, only the `drained` marker does. The one exception is a job mule itself cut off, by the watchdog (124) or `mule kill` (137): those codes stand, beside the same `output incomplete` line. The job's `cause` file says so, not the number: a command can exit 124 or 137 by itself (its own `timeout`, an OOM kill), and its cut-off output is exit 7 like any other. A `kill` and a watchdog that overlap publish `cause` with `ln`, so the first stands, and both record the `rc` that goes with it. The wait for the log is bounded at 5s, probes and their place in the queue included; a host that lets it pass unanswered gets 15s to answer one more probe before the read, which has no bound of its own, and else exec exits **1**, naming the command's code. The job is still removed. Removal is proved, not hoped for: the collect script ends with `rm <id>`'s own proof script (both sessions and the state directory seen gone), and if that fails exec delivers what it read and then exits **1** naming the leftover -- never the command's code, since a caller such as mu acts on success by deleting its handle. exec is for control-sized output. No master is exit 3, unchanged.
- **Signals.** SIGHUP, SIGINT and SIGTERM exit 129, 130 and 143 after attempting cleanup (`--no-detach`) or handing it off ([detached cleanup](#detached-cleanup)). Neither proves removal: keep an id from `run` or `run --lease` if teardown must wait for a successful `rm <id> --host H`. `run --wait` leaves the job alone. Once a signal is pending the main thread never turns a failure into its own exit: a group signal kills the in-flight `ssh` too, and that probe error is the signal's fallout, so the main thread parks and the signal thread gives the exit.

No locked call waits. `rc` is written by the left end of the log pipeline and the log by the right end, so `rc` can land while the last bytes and the `truncated` marker are still in flight; the pipeline writes `drained` when it is through. exec waits for that, or for the session to go, in the *unlocked* poll loop -- each probe reports both, spaced 100ms, bounded at **5s of wall clock** (an `Instant` taken before the first probe that saw `rc`, so probe round trips count, not just the requested pauses) -- and only then makes the one collect round trip, which reports `live=` and `drained=` (read before the log) and never sleeps. A 5s sleep inside the collect held the ticket about 14s when a background child kept the session open, starving every other caller. No exec call, locked or not, exceeds about a second.

Cost: about 125ms to dispatch plus at least 100ms of polling, against 33ms for a bare ssh. A profile has one `exec` template, so the sub-second calls become jobs too, and a refused `git rev-parse` reading as an empty answer is exactly what [What belongs in a job](#what-belongs-in-a-job) warns about.

### Cancelling inside the caller's group

`exec --no-detach` is for a caller that cancels by signalling exec's process group and kills the group after a grace: a plugin host does exactly that, and counts anything outliving the group as a leak. A detached stop is such a leak by design (`setsid` takes it out of the group, so a pane hangup cannot take the stop with it). Under `--no-detach` the signal path makes one `rm <id>` from the signal thread, through the ticketed `run`, after closing the gate as the lease does (a dispatch still queued on its ticket never starts; the call already admitted gets up to 3s), then exits 129, 130 or 143. The failure paths that would spawn a detached `rm` (a failed dispatch, a failed wait) run it in-process too. Every process mule starts, that `rm`'s ssh included, stays in the group, so the kill ends all of it; measured on the loopback sshd, a group SIGTERM left no state, no session and no process by the time exec exited.

The cost is that the stop is neither retried nor bounded: it queues on the ticket lock, whose wait is unbounded, so it can outlast the caller's grace. A killed `--no-detach` exec therefore means "the remote job may still run", never "stopped", and its caller must say so (mu's plugin declares `remoteOnTimeout: "unknown"`). Without the flag nothing changes.

### Detached cleanup

A foreground waiter cannot stop its own job from a signal path: `rm` queues on the ticket lock, and the wait for a ticket has no bound of its own. So the waiter spawns a detached child and exits at once:

- **Executable:** `std::env::current_exe()`, never `mule` from PATH. A worker or a test runs a freshly built binary, and PATH may hold another or none.
- **Arguments:** the effective `--config` path when one was given (made absolute), then `--quiet`, `rm`, `--host H`, the id. The child must never fall back to, or seed, the default config.
- **Detach:** `pre_exec` with `setsid()` via `libc`, stdio on `/dev/null`. macOS ships no `setsid` executable. A pane that dies sends SIGHUP to its process group, and the stop must survive it; a layer-3 test signals the group repeatedly while the stop is queued, and fails without `setsid()`.
- **Queueing:** the child takes a ticket like any caller. A dead waiter's ticket is skipped by `wait_for_turn`, so an abandoned in-flight probe never wedges the queue.

The signal handler only sets a flag and writes to a self-pipe (`signal-hook`), so a sleep is interruptible; a thread acts on it. The first act is `dup2` of `/dev/null` onto fds 1 and 2, because after SIGHUP the pane's tty is gone and `print!`/`eprint!` panic on EIO. The signal thread then closes the ssh gate before the stop: a dispatch still waiting for its ticket is refused and never starts, and one already admitted is waited for, up to 3s, because an `rm` that overtook it would be a no-op and leak the job. This lives in `cleanup.rs`, reusable by the lease.

**A signal-path stop retries, then records** (2026-11-04: a tmux restart hung up six lease panes. On the host whose master was down, each child's one `rm` failed in `require_master` into `/dev/null`, and the jobs ran on unseen). The child is `rm <id> --owner T --retry-for 600`, `T` being the token the job was dispatched under ([Reservations](#reservations)); a carrier that attached, or found its key held, has none. A lease always adds `--fence-gen G --failed-file <job_file>.<id>.stop-failed`, where `G` is the generation it owns (below); exec has no job file and nothing reattaches to its job, so it passes neither.

- **Master down:** no `rm`; `-O check` every 5s.
- **Master up:** one whole `rm <id>` through the ticketed `run`. Exit 0 or "nothing to remove" ends it: the record is removed (best effort, and the path names only this id), and so is the fence. Any other error keeps its first line as the reason and backs off 5, 10, 20, then 30s, after the ticket is released, so the backoff holds no queue slot.
- **Deadline:** monotonic and soft. Every sleep is clamped to it, and it is checked again after every sleep, immediately before an attempt: once it has passed, no new attempt starts, however late the sleep woke (scheduling delay or a SIGSTOP; the review repro asked for 1s, woke at 900s, and a new `rm` ran). An attempt in flight is not bounded (the ticket wait is unbounded by design, and session ssh is a plain `output()`), so the record can be late, or absent if an attempt blocks forever. Nothing cancels an in-flight ssh.
- **Giving up:** one atomic 0600 line, `<id> on <host> not stopped: <reason> (gave up after <n> attempts, <s>s; at unix <t>)`, at most 512 bytes. The reason is cut first, on a UTF-8 boundary, so the id and counts survive. The reason is `no control master` if no master was ever seen. Exit 3 then, else 1; nobody reads it.

**The stop fence** (`<state>/stopping/sockets/<hash of the control socket>.<id>` and `stopping/<host>.<id>`, a decimal generation each, the higher counts; both missing = the generation an older mule left in `stopping/<id>`, else 0) keeps an old child from stopping a job that was reattached since (`run --lease --attach`). The child holds the fence's `flock` for each whole attempt and for the record write. Under it, a generation other than `--fence-gen` means "reattached": it exits 0 with nothing removed, written or deleted. Attach takes the same locks and bumps the generation only after proving the job running and before it publishes the job file; a publish that is refused takes the bump back, still under the lock. The fence is kept by control socket because two host entries that name one socket share its jobs, and by configured name because a host's socket can be changed while a stop waits for the old one. An ID alone names a job on each host: one fence per ID let an attach on one host retire the pending stop of another host's job. An older mule's `stopping/<id>` is locked as well, always last: by a stop if it exists, by an attach always, which makes it if need be and bumps it too. A stop child of the old binary runs on through an upgrade and looks nowhere else; it killed the job just reattached, and one that started during the attach's probe would have. This version ends the number it writes there with a newline, which the old binary ignores, and does not itself take such a number for a job's own: it may be another host's. The file is never removed, for the same reason.

**Each carrier owns its generation**, fixed before it can own the job and never read at signal time: a lease reads it (unlocked; missing = 0) before its dispatch, and an unreadable or invalid fence exits 1 with nothing launched; an attach owns the number it bumped to. The signal path passes exactly that number, so the attached carrier's own stop is never disarmed. Reading at signal time was rejected after two executed repros: a dying carrier's signal thread, descheduled after its pane went and its ticket released, read the generation an attach had just bumped to and its child killed the reattached job; and a read error there dropped `--fence-gen`, arming an unfenced stop no bump could cancel. `rm --retry-for` without `--fence-gen` stays valid for exec and manual use. A cancel marker was rejected: removed by attach, it re-arms a sleeping old child; left in place, it cancels the next carrier's stop. The fence is unlinked only after an `rm` proved the job gone, never while the job may run, nor when `--owner` finds the id to be another job's (exit 87 from the remote script), whose fence it then is: unlinking a live flock file lets two holders in.

## Bounded synchronous ops: `serve`

`mule serve --stdio [--host H]` answers JSON-line requests -- `read`, `stat`, `write`, `cancel` -- on stdin with JSON-line replies on stdout. It is the transport for callers that need many small answers fast (mu's pi tools): `exec` costs about four round trips per command (dispatch, probe, collect, removal proof), measured at **1.27-1.67s** for one read on two real hosts, against **0.32-0.38s** p50 for the same read through serve (remote-workspace decision prototype, two runs per host). p50 is the acceptance metric; the observed p95 of **0.65-0.98s** is single slow round trips (network jitter, one RTT is ~0.3s from the dev machine) and was accepted.

**No arbitrary command.** A command can start anything, and a bounded op cannot promise to end what it cannot see (a child that calls `setsid`). A command stays a detached job, where `rm` proves it gone. The op bodies are serve's own; what is left to contain is whatever the host's `head`, `stat`, `cat`, `mv` and `wc` start, which on a host with a wrapper on `PATH` is more than the tool.

**The shape, and why:**

- **A child of its caller, not a daemon.** stdin EOF, or a stdout the caller closed, means the caller is gone: serve abandons the batch in flight (its control stream closes, which kills every op on the host), drops its queue, refuses any new session and exits. Requests are read on one thread and replies written on another, so neither a caller that stalls mid-line nor one that stops reading can hold the ticket or the session: the worker never waits on the caller while it holds either.
- **One round trip per batch, under the ticket lock.** `Transport::run_with_stdin` is a provided method like `run`: it takes the ticket, applies the same proven-pre-exec refusal recovery (a retried attempt replays every control line, so a cancel sent into a refused attempt is not lost), and an implementation supplies only `run_with_stdin_unlocked`. No session is held between batches; the master is checked once at start (exit 3), and again after any failed batch.
- **Coalescing.** Requests queued while a batch is in flight go together in the next one (3ms window; at most 64 ops, 64 KiB of estimated per-op script costs, 8MB of payload, and 8MB of reserved output: 7 reads, or dozens of stats and writes) and run in parallel on the host. A 20-request burst took one round trip (0.40-0.57s p50).
- **Payloads ride the session's stdin**, never argv: a 200KB write is one round trip without inflating the command argument (0.54-1.05s p50, against 10-14.5s chunked through `exec`).
- **Cancel without a second session.** After the payload, the session's stdin is a control stream: `<k>\n` kills op `k` (TERM, then KILL 1s later), and EOF kills them all. An op whose rc the host already recorded is not killed, and its reply is its real result: `cancelled` is the host's word that the op did not complete, and `cancel_requested` only that a cancel was sent. A reply that called a completed write cancelled invited the caller to repeat an already completed write. A second ssh could not do it: on a `MaxSessions 1` host it would be refused until the op it means to stop had ended. Measured on the prototype: reply 0.25-0.33s after the cancel, 0 leftovers in 20 runs.

**Every bound is enforced by the host.** That is what makes it invariant 3's third class rather than a held session: the session ends on time even if serve is SIGKILLed or the link wedges, because nothing in the script waits on serve.

| Phase | Bound (remote unless noted) |
| --- | --- |
| tools | `base64`, `mktemp`, `head`, `tail`, `wc`, `cat`, `sleep`; `setsid`, or a `/bin/sh` with job control without a tty (bash has, dash has not); and a `pgrep -s` that lists the batch's own shell, or `ps -o ppid,pgid` and `awk`, to find an op's processes; checked first; any missing fails every op of the batch closed (`host_tool_missing`), before anything runs |
| payload read | `head -c <n>` under the script's own 5s bound (no `timeout(1)`: stock macOS before 27 has none), its status and then the length checked; either failing fails the batch |
| each op | its own session (`setsid`), or its own process group (`set -m`) without one; at 1s a deadline process TERMs every op with no rc, and KILLs each still without one 1s later; rc 124 means "make it a job". A deadline or cancel signals the op's leader by pid (until the op's `setsid` runs, the leader is in the batch's group and leads nothing, so only its pid reaches it), the op's group, its session (each pid `pgrep -s` lists), and every descendant of its live leader whatever its group (one `ps` walk, recorded before the signal orphans them). A supervisor per op KILLs the group, the session and those recorded descendants as soon as that op ends, retrying until nothing answers (at most 1s), so its op's end does not wait for a slower sibling's. A sweep that cannot prove the op gone (a `pgrep` that errors, or something still answering at the cap that `ps` does not show as a zombie) is `cleanup_failed`, never success |
| op output | `read`'s stdout capped at **1MB**, everything else at **8KB**, on disk as written (`head -c` then a draining `cat`, so the cap never turns the op's rc into SIGPIPE's 141); a cut fails the op, `kind` `output_limit`, with `truncated` set |
| batch output | **8MB** on disk and on the wire: each op reserves its caps from it to join a batch, so the spool cannot pass it. The per-op caps alone let 64 ops spool 68MB for an 8MB reply |
| delivery | the same bound as the payload read: TERM to its group at 5s, KILL 1s later, and once it ends, its group STOPped and KILLed until empty (a group KILL alone is not atomic on a loaded macOS); frames end with `@@ end`, so a cut delivery fails the batch rather than passing for whole |
| local | hard kill of the ssh at **15s**, armed at spawn, and again at **16s** by the ssh's parent, a `sh` watchdog in its own process group that ignores SIGHUP, so a caller's hangup or serve's SIGKILL does not take the kill with it (a stalled session outlived both past 16s); before the payload write; stdout past the batch cap kills the ssh; pipes left open by a wedged master are abandoned after 2s, never waited on |

The local kill is a backstop only. Killing a local ssh does not free its session ([Detached cleanup](#detached-cleanup)); the remote bounds do. The prototype armed its local kill only after writing the payload, so a payload into a session nobody read blocked it without limit (course check #3); now the write runs on its own thread and the clock starts at the spawn. Control lines are written non-blocking and are each below `PIPE_BUF`, so a write is whole or refused, never a torn line naming the wrong op, and a wedged reader cannot block a cancel.

Under bash a `TERM` trap set before the ops made their `timeout` ignore the cancel's TERM (the op ran to the end in 7 runs of 8), and the inherited EXIT trap ran in the watcher and in a cancelled op still decoding its body, removing the batch's directory under the other ops, so every trap is set only after every op is forked, and bodies are decoded first; and `$!` of an async command can be a subshell rather than the op, so each op is `exec $S sh ... &`. A `timeout(1)` per op watched only its own child: the TERM killed the runner, `timeout` saw it exit and never sent its KILL, so a body ignoring TERM wrote a file after its reply said rc 124; hence process groups and a deadline of serve's own. Killing the op's group alone was not enough either: GNU `timeout(1)` in an op moves its child into a group of its own, and that child touched a file after the reply said rc 124; and killing every group only after every op ended let a finished op's background child run for as long as a slower sibling did. The script runs under `/bin/sh`, sent base64'd in one quoted word, because ssh hands it to the login shell and zsh aborted it at `set -m` on a macOS host whose `/bin/sh` has job control: every op failed with an empty `batch_failed`. One fork per value in the delivery made 20 ops of 200KB take 7.3s on a loaded macOS; one `wc` for every size and `read` for the rcs took it under a second.

**What op end does not catch.** A host tool's descendant that starts its own session (`setsid`, a daemon's double fork) and is orphaned before the deadline or a cancel finds it in the leader's tree; on a host without `setsid` and `pgrep -s` (macOS), also one that only moved to its own group (`timeout ... &`) and was orphaned before the op's end. A per-op cgroup would catch both, but an ssh session's cgroup (systemd's `session-N.scope`) belongs to root, so serve, running as the user, cannot create one. A recorded descendant's pid could be reused before its KILL on a host whose pids wrap within the 1s grace, and so could the leader's in the instant between its supervisor's reap and its `end` mark. Stock `head`, `stat`, `cat`, `mv` and `wc` start nothing, so this is a wrapper's exception, not a command's.

**`write` replaces exactly the file named.** The path must be absolute; its parent is resolved with `pwd -P`, and a destination that is a symlink or a directory is refused, because `mv -f` puts the file *inside* a directory and replied rc 0. The temp file is created exclusively in the destination's directory and renamed over it, and the result checked: a regular file of the payload's size at the resolved path, which is the op's stdout. An existing file's mode is set on the temp file before the rename, never restored after it: the rename publishes the temp file's inode, and a chmod that followed it left a 0600 file's new bytes at 0644 until it ran, and for good when it failed or the caller aborted. Until the rename, the temp file sits in `mktemp -d`'s 0700 directory.

**A range read continues a file; it does not raise the cap.** `read` takes an optional `offset` and `max_bytes` (at most 1MB) and says in `eof` whether the file ended within them, so a file past the cap costs a round trip per megabyte, each under the same bounds. Before it, Pi read such a file in 64 KiB pages over `exec`: one byte past 1 MiB took 17 jobs, and 4 MiB took 65 jobs over about 200 sessions. A range reserves its `max_bytes`, not the full cap, from the batch budget. Only regular files have ranges: macOS's `tail` answers a directory with nothing, rc 0, which would read as the end of a file; and `tail`'s own status is carried past the pipe that `head` ends, since a missing file would read the same way. A plain `read` is unchanged. Ranges are separate opens, so a file replaced between two of them can come back mixed, as it could between two pages.

**Darwin's `stat` is run by path.** With GNU coreutils first on `PATH`, `stat -f` means the file system: it took the format for a file and answered "No such file or directory" for paths that exist. Callers read that as a missing file, and a write that replaces a file could not read its mode and failed.

**Paths are data; the spool is checked.** A path travels base64'd and is decoded into a variable, with a sentinel after it because `$(...)` strips every trailing newline. It reaches its op as an argument and is never spliced into shell code. A NUL, which no shell string can hold, is refused as `bad_request` before any ssh (`a\0b` had reached the host as `ab`). `write` resolves its parent the same way. `$(pwd -P)` turned `parent\n/file` into `parent/file`, and a write replaced that unrelated file, rc 0. Every spool file the batch writes is checked before an op runs, a payload copy by its status and then its size: a slice cut short by a failing `tail` replaced the old file with `abc`, and a copy that wrote every byte and then failed was taken as whole. A size check passes only if `wc` exits 0 and prints exactly the expected number: `$(($(wc -c < f)))` dropped `wc`'s status and read its empty output as 0, so with `wc` failing an empty write replaced the file, rc 0. A slice's producer, `tail`, is the one status not checked, because `head` closing the pipe after its bytes may end it by SIGPIPE; the size check covers it. A path `-` is the file named `-`, sent to `head` and `stat` as `./-`: `--` ends option parsing but leaves `-` meaning stdin to GNU's, and a read of the file `-` replied empty, rc 0. The temp file's size is checked before the rename as well as after it. Each output collector marks success only if its `head` did, since the drain after it hid a failed one: a read on a full disk replied rc 0, empty and whole. Any delivery copy that fails ends the batch before `@@ end`. A missing mark is a failure, so a check that cannot run fails closed.

**Failure replies** carry a stable `kind`, listed with what each means on `Reply` in [`src/serve/mod.rs`](src/serve/mod.rs). On `master_gone` serve answers everything queued, prints the master command on stderr and exits **3**, like every verb.

The `serve` cargo feature, on by default, gates only the CLI verb; `--no-default-features` builds mule without it. The module always builds, so its tests run in the gate either way.

## Remote snippets fail closed

Every remote snippet that answers from remote state follows one rule: the probe behind `poll`, `wait`, `tail` and the lease; `ls`; prune; `rm`'s proof; the key lookup; the keyed lease's claim. **Each external command's exit status is checked, and any non-zero status, signal, permission or I/O error, or partial or unexpected output yields "cannot tell": `unknown` from `poll --json`, a refusal (exit 1) everywhere else, and no deletion from prune. Only an explicit positive proof yields an absence or a definite state: `missing`, `orphan`, `done`, "no such key", "not live", "gone".**

Two review rounds of P7a each found the rule broken at a different site. A `grep` exit 2 was read as "not listed", so poll answered `missing` while `watch-<id>` lived. A `cat` that printed `1` and then failed was taken as rc 1. A `find -exec test -e key` that failed read as "no key" and made prune delete a keyed job, and the key then ran again. `find -type f` skipped a symlinked key, and the lookup said "no such key". `--running` filtered out the unknown row before the key guard could refuse. So the checks are no longer written per site.

- **One prelude** (`src/remote.rs`) starts every such snippet, as shell functions in plain POSIX sh, run as written by bash, zsh and dash:
  - `mule_absent` proves a path does not exist with `ls -d`.
  - `mule_regular` accepts a regular file and refuses a symlink; keys and `rc` are never read through one.
  - `mule_read` requires `cat` to exit 0 with non-empty output.
  - `mule_sessions` reads one `list-sessions` and accepts only tmux's own "no server" as empty.
  - `mule_has` tests membership with a `case`, which cannot fail the way `grep` did.
  - `mule_mtime`, `mule_now` and `mule_size` check their status and that their output is digits.
  - Any failure stops the snippet with status 86, the "cannot tell" status; `rm` sets its own 1.
- **No fallback reads a failure as an answer.** The `stat -c`/`stat -f` flavor is chosen from `uname -s`, not by trying one and falling back. Single mtimes come from `date -r`.
- **Builtins** (`[`, `printf`, `case`, `read`) are not external commands, but `[ -e ]` answers "false" for "could not look". A builtin's "no" is therefore never an absence on its own; `ls -d` proves it.
- **One observation per fact.** `mule_regular` decides from one `ls -ld`, by the type its mode string names or its "No such file" error. The first version tested `[ -f ]` and then proved absence with a second look, and an `rc` landing between the two stopped `exec` and `wait` with "not a regular file" (review of P7a, round 3). A `list-sessions` that says `server exited unexpectedly` (the server went mid-request, as it does when the job that just ended held its last session) is no answer either way. It is observed once more, and that second answer must be a proof; under a loaded suite an `ls` racing a fast job's end failed on it. A `kill-session` that says it is let through only because the session list that follows must prove the session gone.
- **A failed dispatch leaves no definite state.** A dispatch first makes its state dir and a `pending` marker. It writes `cmd` through a temp file and a rename, once complete, and removes `pending` only after the job's session has started. A keyed dispatch writes its `key` inside that guard. On any failure it kills the sessions it made and, once both are proven gone, removes the dir, the key and any claim with it; a session that will not die keeps the dir, `pending` and all, so the key is never taken from a job that may run. A dir with no `rc` that still has `pending` reads `unknown`, never `orphan` and never `running`: a session it left may never run the command. Before, a failed `base64` or `new-session` left a `cmd` and a key, so the key's next `run` returned a never-started job as an orphan; and a failed `pipe-pane` left a TUI session hung on `wait-for` (review of P7a, round 3).
- **One bad row never fails a listing.** An `rc` that is not a number makes that `ls` row `unknown`, with a reason.
- **Two failures are tolerated, both in the safe direction:**
  - The dispatch's running-session count is advisory, a warning and never a state answer. A count that cannot be taken, or is not a number, is `?`, and no warning is printed.
  - The final removal of `pending` may fail. The job has started by then, and a `pending` left behind only makes the job read `unknown` until its `rc` lands.

**In scope: the verbs mu's mule plugin calls, and prune.** These are `poll --json` (the probe, also behind `wait` and the lease's hold); `ls --json`, with `--key-prefix`, `--running` and `--all`; `run --lease --key`, with its claim, its claim proof, its TUI dispatch and watchdog; `run --lease --attach`; `rm <id>` and its proof; `rm --done <id>...`; and `exec --no-detach` with its collect. Prune is in scope because it deletes state. Plain `run --key`, including `--tui` and `--max-secs`, shares the keyed dispatch and is covered with it.

**Not yet fail closed** (out of scope for now, and not to be relied on for proof):

- `tail` (`once`, `follow` and the TUI screen read);
- `kill`, which writes 137 before `kill-session` and does not check it (mu stops jobs with `rm`, never `kill`);
- `rm --all` (unlike `rm --done`, which is in scope above);
- the interactive, non-lease TUI helpers (`tail`'s mode check, the attach hints).

Their snippets keep their older checks.

**The acceptance test is systematic fault injection** (`tests/fault_injection.rs`). A directory of shims, one per external tool, sits first on `PATH`. Each scenario first runs its verb once to enumerate every external command its remote snippets run. It then runs again once per command and per failure mode, with only that command failing. The modes:

- exit 2;
- exit 1, which for some tools means "no";
- `1` on stdout, then exit 2;
- `Permission denied`, exit 1.

The scenarios cover every in-scope verb:

- `poll` of a running, done, orphaned and missing job;
- `ls` plain, with `--all`, with `--key-prefix`, and with `--running --key-prefix`;
- prune inside a dispatch;
- `rm` of a running and a done job;
- `exec --no-detach`, collect included;
- `run --key` with an existing key and a new one, the new one also checked for a key left holding a never-started job;
- `run --tui --max-secs --key`;
- `run --lease --attach`;
- the keyed lease, with `--max-secs`: the claim, the claim state and adoption probe, the first hold tick, a new key's claim and dispatch, and the claim proof path, both for an abandoned claim (rollback, then dispatch) and for a live claimer's claim (held, never replaced).

The harness also checks hostile file states: a symlinked unreadable key, an unreadable key under `--running`, a non-numeric `rc`, and an `rc` that appears mid-check. `uname` is shimmed with the rest. Every injection must yield no absence or definite state, delete no state the verb may not delete, and never make a second job for a key. The ssh shim numbers remote calls, so a lease's injections stay in the calls that decide it, and the tmux shim strips the fault variables, so jobs and servers are never counted. Signals and timeouts are not injected; a killed command has a non-zero status and is caught by the same checks. The harness leaks nothing: a shim stops waiting for the fault dir's lock once the dir is gone, and waits a bounded time either way; each run reaps what it left, a detached `mule rm` above all, before its fault dir goes; and every fault test fails if any of its processes survive it. A shim that spun on a removed dir's lock is how 1,910 loops once outlived their runs and loaded the machine until `exec_tmux`'s 1s bound failed (review of P7a, round 4).

## Listing, load, and cleanup

`ls` does a bounded amount of work per host -- one `tmux list-sessions`, one batched `stat`, one `awk` -- rather than work proportional to the job count. The same stat batch reads the directory, `cmd`, and `rc` mtimes. A time past the host's clock reads as age 0, never as a negative that fails the whole listing. Runtime is `now - cmd_mtime` while running and `rc_mtime - cmd_mtime` when finished; an orphan shows `-` because its end time is unknowable. The human table shows `RUNTIME` instead of the state-dependent `AGE`; JSON retains `age_secs` and adds `runtime_secs`. The listing runs inside the ticket lock, so its duration is a channel outage for everything else: a per-job version measured 14.1s at 300 jobs, fourteen times the one-second ceiling stated above, at a job count `keep_days` makes ordinary.

The listing reads each job's `key` beside `cmd`, in the same awk pass, and ships both base64-encoded so a hand-edited value cannot shift a column. The live session names reach awk through `ENVIRON`, not `-v`: BSD awk refuses a `-v` value holding a newline (`awk: newline in string`), so on a macOS host every `ls` with two live jobs failed. A jobs root or a session list that cannot be checked fails the listing (exit 1) instead of reading as "no jobs" or "no sessions", with the same proofs as the probe.

`ls` and `host list` ask the configured hosts in parallel, at most 16 at a time, and report them in config order (each host has its own per-host ticket lock). Hosts configured with the same control socket are asked one after another, because they share one master, its session and its ticket lock. A host whose control master is down — either before the listing or discovered after an error — is reported under `unreachable` with `kind: "no_master"` and its handback `remedy`, and exits 0. A host whose master answered `-O check` and then failed (transport error, non-zero remote exit, or malformed reply) does not hide working hosts: `ls` still lists the remaining hosts, reports the failed host with `kind: "failed"` (carrying any actionable follow-up lines in `remedy`), and exits **1**. When every queried host fails post-check, or when `--key-prefix` sees any failed host, `ls` prints nothing to stdout and exits **1** (failing closed). `host info` follows the same rule: working hosts remain visible, failed probes carry an optional `error` field in JSON and exit **1**, and a single failing `--host H` (or all-failed query) prints nothing to stdout and exits **1**.

Its default filter is **time-based, not state-based**: everything from the last 24 hours, plus every running or orphaned job at any age. `--all` adds older finished jobs. Filtering on state instead treated finished work as noise the caller had already seen — true for a job watched with `--wait`, false for every job dispatched and walked away from, which is the mode the tool exists for. A short command is already finished when the caller first looks, so a state filter emptied `ls` exactly when it was the documented recovery path for a lost id.

`max_running` is advisory. Dispatch counts sessions in the same round trip and warns after starting a job when the count exceeds the configured cap. A preflight count would double the round trips for a warning that does not block work.

`rm <id>` ends that job if it is still running, then removes its state directory, and **exit 0 is a proof of that**: neither `mule-<id>` nor `watch-<id>` exists and the state directory is gone after `rm -rf`. Absence must be *seen*, not inferred from a failed probe: `tmux has-session` exits 1 for a protocol mismatch or an unsafe socket directory just as it does for a missing session (it deleted the state of a live job), and `[ -d ]` is false behind an unsearchable parent. So the script lists sessions with `list-sessions` and counts tmux as absent only on `no server running` or a missing socket (`error connecting to … No such file or directory`), and probes the directory with `ls -d`, counting it gone only on `No such file or directory`. Each `kill-session` must kill its session or prove it was not there (`can't find session`, or no server), and the sessions are then seen gone in the one list, by a `case`, not `grep`. A tmux or state path that cannot be verified exits **1** with the tmux or `ls` error and keeps the state ([Remote snippets fail closed](#remote-snippets-fail-closed)). A missing job (no sessions, no directory) passes the same checks and exits 0, so `rm` is idempotent. If a session survives `kill-session`, or the directory survives `rm -rf`, it exits **1** naming which, and keeps what is left: one `rm` never kills twice, its directory is not touched, and a directory is not half-removed by a second pass. A retrying stop (`--retry-for`, [Detached cleanup](#detached-cleanup)) repeats whole attempts and records its failure. It is still one round trip. The contract exists because a caller such as mu deletes its job handle and removes a worktree only after `rm <id>` succeeds; the previous script ended in an unconditional `exit 0` and let a still-running job lose its handle. `rm --all` is unchanged and removes every finished job while ignoring `keep_days`. `--all` never stops work: a running job is spared, and so is an orphan, since an orphan has no `rc` and is the one state that cannot be reconstructed. That is what makes `--all` safe without a confirmation prompt. `kill` records **137** and keeps state; `kill --rm` ends and discards in one CLI invocation.

`rm --done <id>...` removes explicitly named jobs that are provably finished. It makes one round trip and inventories regular `rc` files and `pending` markers together. It skips an id if it cannot read a numeric `rc` to EOF or cannot prove the absence of `pending`. Before the first deletion it checks once for live `mule-<id>` and `watch-<id>` sessions and skips any job with either session. It prints each id in request order when its own `rm -rf` succeeds.

Exit **3** means there is no master. Exit **1** means a shared state check failed before any deletion. Exit **0** means the best-effort pass finished. The printed ids identify the successful removals. `--done` needs at least one id and conflicts with `--all`, `--retry-for`, `--fence-gen`, and `--failed-file`. Plain `rm` takes exactly one id. `tests/fault_injection.rs` (`rm-done-batch`) checks that failures spare jobs with an unsafe `rc`, a `pending` marker, or a live session.

`run` prunes in the round trip it is already making. Ordinary keyed jobs are exempt; opted-in keys can expire as described in [Caller keys](#caller-keys). For unkeyed jobs there are two horizons. Deleting is the one act that cannot be undone, so every delete needs proof and anything less stops the prune, deleting nothing more ([Remote snippets fail closed](#remote-snippets-fail-closed)): an unkeyed directory goes only with its `key` seen not to exist, and either its `rc` read as a regular file (done) or, for an orphan, `rc` seen absent, `cmd` present (or `owner`, for a claim whose lease died before its dispatch) and neither session in a list tmux gave. Prune runs in a subshell, so stopping ends the prune and never the dispatch it rides in. Finished jobs go after `keep_days`, default **14**. Orphans go after four times that, because an orphan is evidence — the host rebooted, or something killed the session — and since `kill` writes rc 137 it means strictly "not mule's doing". Running jobs are never pruned.

Orphans are kept long, but not forever. An unconditional exemption interacted badly with a full disk: the failing `rc` write leaves an orphan holding the largest log on the host, and those were precisely the directories prune refused to touch, so the residue could only be cleared by hand.

## Log size

A single job's log is capped at `max_log_bytes`, default **100MB**. Nothing else bounds it: a verbose build was measured writing 35MB in 5 seconds, and a runaway loop has no ceiling but the disk.

The cap is applied in the remote wrapper, which is the only place it can be enforced without holding a connection, and its shape is dictated by two measured traps:

- **`sh` has no `PIPESTATUS`.** After `cmd | head -c N`, `$?` is head's status, so a naive pipe reported success for every failing job. The `rc` capture therefore sits inside the pipeline's left-hand side.
- **`head` alone kills the job.** Once the cap is reached it closes the pipe and the writer dies of SIGPIPE — measured as rc 141 in place of the job's own 4. A reader must stay on the pipe afterwards, so the cap truncates output rather than terminating work.

The reader that stays on the pipe is `cat > /dev/null`, after `head -c 1 > .overflow` has kept the one byte that shows there was more. The drain used to be `cat > .overflow`, which wrote everything past the cap to disk until the job ended: a job that printed 3GB under a 100MB cap held 3GB. The cap now bounds the disk, not only the log. It covers stdout and the pane; the separate `err` file of an `exec` job is not capped.

One gap remains in detecting truncation. BSD (macOS) and busybox `head -c N` read ahead through stdio, so on those hosts an overrun smaller than that read (up to 64KB measured on macOS) is swallowed by the first `head`, and the log is cut without a marker. GNU `head` reads exactly N.

Truncation is recorded in a marker file and reported on stderr by `tail`, because a silently shortened log is worse than a short one: it presents partial output as complete.

## Failure behavior

- A missing master exits **3** and prints the command that opens it.
- A timeout exits **4** while the remote job continues.
- An orphan exits **5** because no `rc` can arrive.
- A missing job exits **1** with `job <id> not found`, except for `poll --json`, which answers `missing` (or `unknown`) with exit 0.
- A dropped connection during `wait` exits **6** while the remote job continues.
- `exec` output past `max_log_bytes` exits **7** in place of the command's code, so a stdout parser never mistakes a prefix for the whole answer.
- A refused channel is retried on a fresh ticket for up to 12s when ssh's own log proves the script never started, then reports a busy or down master rather than raw SSH authentication text.
- An unreachable configured host remains visible in `ls` diagnostics.

## Reproduce the channel cap locally

A non-root `sshd` on loopback reproduces `MaxSessions 1` without PAM or a hardware token. The following recipe was exercised on macOS **26.6.2** with **OpenSSH_10.3p1**. It also works with paths adjusted for another OpenSSH installation.

```sh
tmp=$(mktemp -d)
port=$(python3 - <<'PY'
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
PY
)
ssh-keygen -q -t ed25519 -N '' -f "$tmp/host_ed25519"
ssh-keygen -q -t ed25519 -N '' -f "$tmp/id"
cp "$tmp/id.pub" "$tmp/authorized_keys"
chmod 600 "$tmp"/host_ed25519 "$tmp"/id "$tmp"/authorized_keys
cat > "$tmp/sshd_config" <<EOF
Port $port
ListenAddress 127.0.0.1
HostKey $tmp/host_ed25519
PidFile $tmp/sshd.pid
AuthorizedKeysFile $tmp/authorized_keys
MaxSessions 1
UsePAM no
StrictModes no
PasswordAuthentication no
KbdInteractiveAuthentication no
PubkeyAuthentication yes
EOF
chmod 600 "$tmp/sshd_config"
/usr/sbin/sshd -f "$tmp/sshd_config" -E "$tmp/log"

opts=(-F /dev/null -o StrictHostKeyChecking=no \
  -o UserKnownHostsFile=/dev/null -o IdentitiesOnly=yes \
  -i "$tmp/id" -p "$port" "$(id -un)@127.0.0.1")
ssh "${opts[@]}" -MNf -S "$tmp/master.sock"
ssh "${opts[@]}" -S "$tmp/master.sock" -O check
ssh "${opts[@]}" -S "$tmp/master.sock" 'sleep 6' & held=$!
sleep 1
ssh "${opts[@]}" -S "$tmp/master.sock" true
ssh "${opts[@]}" -S none true
wait "$held"
kill "$(cat "$tmp/sshd.pid")"
rm -rf "$tmp"
```

The check reports `Master running (pid=NNN)`. While `sleep 6` occupies its only session, the same socket reports `Session open refused by peer`; SSH may then open a fallback connection. The explicitly separate connection succeeds. mule's own calls cannot take that fallback (`ProxyCommand=/usr/bin/false`, see [Contention and fairness](#contention-and-fairness)), and it reads the refusal from ssh's `-E` log, never from the remote's stderr.

The important setup details are a free ephemeral port, mode `600` on keys and config, `StrictModes no` for a temporary directory, quoted option arrays, and cleanup through `PidFile`. A previously unquoted option string made SSH parse `-i` as part of the config filename, and the probe passed without testing the intended connection.

## Test layers

The design separates four kinds of evidence:

| Layer | Coverage | Requirement |
| --- | --- | --- |
| 1 | Logic through a fake `Transport`: config, IDs, scripts, state mapping, and lock ordering | None |
| 2 | The generated wrapper (including `exec`'s split-stream mode) against `tmux -L mule-test-<pid> -f /dev/null` | `tmux` |
| 3 | Channel isolation, gated concurrency, dispatch latency, bounded wait, `serve` releasing the only session (caller SIGKILL and EOF, cancel, a stopped master, a caller that stops reading, master exit), `exec`'s signal cleanup (private config, no `mule` on PATH, queued behind a held ticket), the lease (traffic during a hold, drift and master-restart re-forward, `tmux kill-pane` mid-print and mid-probe, `kill -9`), and the plugin surface (one job for five concurrent dispatches of a key, five-state `poll --json`, a keyed lease, `exec --no-detach` under a group signal) | Local `sshd` recipe above |
| 3b | The 2FA-specific error text and network latency | A capped host and a live master |

Layer 2 also runs whole verbs: the binary with an `ssh` on `PATH` that answers mux ops as a live master and runs each script under a local `sh` (`tests/common/local.rs`). That reaches the CLI and exit codes of the real scripts without an sshd.

Layer 2 uses a private tmux socket and no personal config. It catches quoting, `rc` writes, kill status **137**, and shell exit-code propagation that a fake transport cannot test. Layer 3 reproduces the channel cap without privileged setup. Layer 3b is the only layer that needs a token tap.

## What belongs in a job

Dispatch costs ~125ms against ~33ms for a bare `ssh` over an existing master, so the tool earns its overhead on **duration**, not frequency:

- **Worth it:** anything holding the channel for a noticeable time — a test suite, a build, a large transfer — anything that must survive a dropped connection, and any group of long commands that would otherwise contend.
- **Usually not worth it:** sub-second commands such as a `rev-parse`, status poll, or state collector, when failure is loud. A silent refusal changes the answer: eight concurrent bare `rev-parse` polls returned one sha and seven empty results, while mule dispatched all eight. An empty sha can be mistaken for "the commit changed", so route that poll through mule despite the overhead.
- **Impossible:** anything needing a live terminal, and anything with an endpoint on the calling machine.

The endpoint rule is about topology, not about which program runs. A transfer whose endpoints are both remote — one host directory to another, or the host to a third machine — is an ordinary job. The same command aimed back at the dispatcher is not, because a job cannot reach the machine that dispatched it: a laptop behind NAT has no inbound route, which is also why collection is always orchestrator-pull. So `rsync host:/data ~/local` is not a job at all, and `mule run 'rsync /data host2:/data'` is a perfectly good one.

**Threshold: roughly one second**, and the reasoning matters more than the number. Holding a capped channel is an externality: the cost falls on `git fetch`, a collector, a transfer — never on the caller doing the holding. Judging by whether 125ms of overhead feels worth it is therefore the wrong test and yields thresholds far too generous; an earlier draft of this section said ten seconds, which is ten times longer than anything else on the host should be made to wait. The right question is how long the rest of the host may be broken.

Below a second, a direct call is cheaper when refusal is unmistakable. Route
through mule when refusal can look like a valid result.

A separate real-host measurement proves coexistence rather than only fairness
among mule calls: with a multi-minute job running through mule, a concurrent
plain `ssh dev` succeeded. Long work on mule's private connection leaves the
default connection available to ordinary tools.

## Rejected alternatives

### Hold one SSH session for the job

This consumes the only channel on a capped connection. Polling keeps each channel use short and lets the job survive a dropped client.

### Attach for live streaming

An attachment is another long-lived SSH session. Follow mode polls by byte offset instead.

### Use a retrying mutex

Repeated acquisition was unfair: one **0.25s** operation caused a **4.14s** wait. Ticket order bounds the wait and handles dead holders and waiters by PID. The refusal [recovery exception](#contention-and-fairness) is not this: each retry takes a fresh ticket at the back of the same queue, never spins on acquisition, and is bounded at 12s.

A dead *waiter* matters as much as a dead holder. A caller that claims a ticket and exits before its turn writes no holder file, so nothing identifies the gap; the queue then stops at that number permanently. Each waiter therefore records its PID at claim time, and a successor steps over a ticket whose waiter is gone.

### Accept a job ID from the caller unchecked

A job ID reaches a remote path, a tmux target, and a shell script. An unvalidated ID is therefore remote command execution: `poll 'x$(...)y'` substitutes on the host. IDs parse at the boundary as exactly six lowercase hex digits, which also excludes the `:` and `.` that tmux target syntax reserves.

The same applies to `tmux_socket`, which comes from configuration and is interpolated unquoted. It is restricted to a filename component.

### Queue jobs or assign priorities

The lock protects sub-second SSH operations, while jobs run concurrently outside it. Priorities add little to a queue of short probes. A persistent queue also needs a daemon to notice free slots; mule has no process between invocations. If host load becomes a problem, `max_running` supplies backpressure, and another private control connection supplies another channel.

### Manage the SSH master

A hardware-token prompt needs a terminal. Mule cannot open the master reliably from a background call, so it prints the command instead.

### Use a login shell, or add a flag for one

Remote dotfiles would make job behaviour depend on interactive host configuration. Measured at 83ms per invocation against a ~125ms dispatch, and it changed nothing on the host tested. See § Sourcing login files is out of scope for the numbers and the alternative.

### Quote commands through every shell layer

Each parser adds another opportunity for expansion or injection. Base64 makes the command and working directory inert until the final wrapper decodes them.

### Let users choose job names

Duplicate tmux session names can report success from an outer wrapper even when no new job starts. Reused names can also inherit stale `rc` files. Generated IDs avoid both failures.

**Amended (2026-11-09, mu plugins spec D15/D18.6): a caller key is not a name.** `run --key K` stores `K` as data in the job's `key` file and never as a tmux name, a path or a target; the id stays generated, so neither failure above can happen through a key. What a key adds is idempotency: a caller that must survive its own crash (mu writes a key for every effect before the effect) can ask whether the job already exists instead of starting it twice. See [Caller keys](#caller-keys).

### Store a local job index

A local index would duplicate remote identity and become stale after disconnects or use from another client. The remote directory remains the sole record; removing a host from config makes its jobs unreachable until the host is configured again.

A forward record is not a job index. It exists only because OpenSSH cannot list a master's forwards, and it names no job.

**Amended (2026-11-09, mu plugins spec D15/D18.6): listing a caller's jobs needs no index.** `ls --json --key-prefix P` answers "which of my jobs exist" from the remote artifacts, the same bounded listing as `ls`, reading each job's `key` file in the existing awk pass. Nothing is stored locally, so nothing goes stale.

### Store jobs in `/tmp`

`/tmp` is shared and cleared unpredictably. It is also where the stale-`rc` failure was reproduced. A user-owned state directory gives cleanup and listing one stable root.

### The dispatch size cap

The dispatch script rides one ssh session as one argument: locally as `ssh`'s last argv element, and on the host as the `sh -c` string. `exec` builds the exact script it would send (prune prefix, wrapper, advisory session count) and measures that, not the user's command, then rejects over `MAX_DISPATCH_BYTES` = 112 KiB with `command too large for one dispatch (<n> bytes of remote script, limit <m>)`, exit 1, **before any ssh call**: no `-O check`, no cleanup `rm`, since nothing was dispatched.

The limit comes from two documented ceilings, taking the smaller. Linux's per-argument limit `MAX_ARG_STRLEN` is 32 pages = 131072 bytes including the NUL (execve(2)). OpenSSH's mux reader drops a client message over 256 KiB (`channel_post_mux_client_read`, channels.c), which explains the ~267KB `mux_client_request_session: write packet: Broken pipe` spike_exec saw; it is not a 64KB threshold, and an earlier 64KB guess was wrong (a 46,000-byte command already sent 66,504 bytes). The Linux limit governs; 16 KiB of headroom covers the NUL, mux framing and transport additions. This is policy derived from those sources, not a measured end-to-end boundary. Classifying the Broken pipe afterwards was rejected: the same text can come from a dropped connection, and the job may by then have been half-dispatched. Put big payloads in a file and run that. A single argument the OS itself refuses to start mule with (over 128 KiB on Linux) fails at spawn, before mule runs, and cannot be diagnosed by it.

### Split stdout and stderr

Two logs require two offsets and extra reads while losing causal interleaving. The submitted command can redirect either stream when separation matters.

This is rejected for the job artifact only. `mule exec` is the exception: it is a synchronous stand-in for `ssh host cmd`, whose callers parse stdout and read the reason from stderr, and it reads both files once after the job ends, so there are no offsets to keep and no interleaving to lose to a streaming reader. See [`exec`](#exec).

### Read every complete log by default

A **200MB** transfer would monopolize the channel. The **64KB** default bounds that cost; `--all` remains explicit.

### Lend mule's connection to local transfer tools

A bulk transfer violates the rule that every use of the private channel is short. Other tools can open their own master on another `ControlPath`; two masters were measured carrying traffic concurrently.

Unix control-socket forwards (`mule forward`) are the one exemption, because they carry control-sized traffic over a channel that is not a session. TCP and bulk forwards stay rejected: they would share the connection's channel windows with every probe.

### A shared op daemon

Considered and rejected at the remote-workspace decision (2026-11-20): one long-lived process per host that every caller talks to over a socket, holding a session open for ops. It would make ops cheaper still, but it is the daemon this design has none of. It would hold the only session between requests, so on a `MaxSessions 1` host every verb outside it would be refused; it would outlive its callers, so a wedge in it would be every caller's wedge, with nobody's stdio to close it; and it would need its own lifecycle, discovery and authentication between callers. `serve` gets the round-trip saving without any of that: a child per caller, one locked round trip per batch, nothing held between batches, gone with its caller.

### Add a local scheduler or supervisor

Detached tmux and durable artifacts provide survival and completion without a daemon. Reconnect logic, retries, and placement policy would turn a dispatcher into an orchestrator. The one carve-out is idempotent forward repair (see [Leases](#leases)): a lease is a foreground waiter for one job, it re-arms that job's forwards after drift, and it never re-dispatches, retries, queues or places a job. It is not a daemon -- it is the pane's process and dies with the pane.

The second carve-out is a dead lease's own stop, retried for at most `--retry-for` (10 minutes) by its detached child. It is fenced against reattach, never re-dispatches, and ends with a proof or a record. It is one job's stop, not a scheduler: nothing else is retried, and no attempt starts after the bound. One attempt already in flight can outlive it (the ticket wait and the session ssh are unbounded), so the record can be late, or absent if that attempt never returns.

## Deferred choices

- Add a last-log-line option to `ls` only if its extra read proves useful.
- Add boot IDs only if distinguishing a reboot from a manually killed session becomes necessary.
- Make the **1s to 5s** cadence configurable only after measurements justify it.
- Make the **64KB** tail cap configurable only after measurements justify it.
- Reconsider split streams only for a caller that cannot redirect its own command.
