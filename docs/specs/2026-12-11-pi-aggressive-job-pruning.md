# Aggressive pruning of Pi remote jobs

## Problem

In `pi --mule` mode, every `bash`, `grep`, `find`, `ls`, and `!` / `!!` tool call dispatches a detached `mule run --key <k> --expire-key` job (`pi/exec-backend.ts`, `pi/mule.ts`). Even after `2026-12-05-pi-job-retention.md` added `--expire-key`, hosts still accumulate 2,000+ finished job directories within days, making `mule ls` slow and bloating every `mule run --key` scan and `prune` pass:

1. **Completed jobs are never removed** after Pi collects their output (`watchJob` calls `mule tail <id>` and leaves the directory on disk).
2. **Aborted jobs (`Esc`) are only killed** (`runJob` calls `ops.kill(job)`), leaving the `rc=137` state directory on disk until age-based pruning.
3. **`--expire-key` retains finished jobs for 7 days** (`-mmin +10079` / `604800s` in `src/jobs.rs:prune()`), which is far longer than needed for active sessions.

## Invariants

Every change must preserve:

1. **Crash recovery for `bash` calls (within the 24-hour expiry window).** If Pi dies or is killed while a `bash` job is running — or after `watchJob` returns but before Pi persists the `toolResult` (or `mule-reattach` message) to its session JSONL — the job and its key must remain on the host for at least 24 hours after completion so reopen's `interruptedBashCalls()` + `mule lookup` can reattach and deliver its result. Active cleanup never deletes a `bash` job until its call ID is observed answered in `ctx.sessionManager.getBranch()`.
2. **No duplicate execution.** Removing a finished job releases its key, which is safe once Pi will never re-lookup or replay that call (or after the 24-hour expiry window, where `reattach` uses `lookup` only and reports unavailable rather than rerunning).
3. **`mu agent close` stops all running worker jobs.** Every in-flight detached job (`bash`, `grep`, `find`, `ls`, `!`) still carries `MULE_PI_JOB_PREFIX`. `stopMuleJobs` in `mu/src/local-loop.ts` ignores `done`/`orphan`/`missing` jobs, so removing finished jobs does not affect it.
4. **Fail-closed removal; never kill live work.** Automated cleanup never runs `kill-session` and never deletes a job unless `rc` is a regular file, `pending` is absent, and both `mule-<id>` and `watch-<id>` tmux sessions are proven absent. `mule tail` remains read-only and idempotent.
5. **No handback storms or lock stalls.** Best-effort cleanup never triggers `MasterRequired` handback, never blocks turns or shutdown, and age-based pruning caps per-dispatch work so it stays within mule's ~1 s channel-hold budget.
6. **Ordinary keys and orphans unchanged.** Jobs started with `--key` *without* `--expire-key` (including leases) keep indefinite retention. Orphaned keyed jobs (no `rc`) remain kept as evidence, matching `2026-12-05-pi-job-retention.md`.

## Design

### 1. Safe batched removal primitive: `mule rm --done <id>...`

Add a `--done` mode to `mule rm` (`src/cli.rs`, `src/jobs.rs`):

- **CLI shape & validation (`src/cli.rs`):**
  - Change `Rm.id: Option<JobId>` to `Rm.ids: Vec<JobId>` (positional, backward-compatible for `mule rm <id>` and `mule rm --all`).
  - Rename `all`'s `conflicts_with = "id"` to `conflicts_with = "ids"`.
  - Add `#[arg(long, conflicts_with_all = ["all", "retry_for", "fence_gen", "failed_file"])] done: bool`.
  - Validation:
    - `--retry-for`: runtime check in `cli.rs` requires `ids.len() == 1` (rejects 0 or >1 IDs).
    - `--all`: requires `ids.is_empty()`.
    - `--done`: requires `!ids.is_empty()`.
    - Default (none of `--all`, `--done`, `--retry-for`): runtime check in `cli.rs` requires `ids.len() == 1` (`Target::One`).
    - All runtime validation cases (`rm <a> <b>`, `rm --retry-for N <a> <b>`, `rm --done` with no IDs) are tested by running the `mule` binary (not only `Cli::try_parse_from`).
- **Exit-code contract (`SPEC.md`, `src/cli.rs`, `docs/usage.md`):**
  - `mule rm <id>` keeps its strict contract ("exit 0 proves both sessions and state dir are gone").
  - `mule rm --done <id>...` is explicitly documented as best-effort selective pruning (like `rm --all`, scoped to a caller-supplied ID list): exits 3 if no SSH master (`require_master`), exits 1 if the jobs-root check or shared `mule_sessions` probe fails (deleting nothing), and exits 0 otherwise while skipping any ID that is missing, running, pending, orphaned, or has an unreadable/non-regular `rc`.
  - Add `rm --done` to `SPEC.md`'s fail-closed scope list and add a dedicated `tests/fault_injection.rs` scenario asserting that no injected failure ever causes `rm --done` to delete a job it may not delete.
- **Remote script (`Target::Done(Vec<JobId>)`):**
  - Single SSH round trip using `crate::remote::PRELUDE` (`mule_u_code=1`).
  - Sets `mule_socket={socket}; root={JOBS_ROOT};` and exits 0 immediately if `mule_absent "$root" "jobs root"`.
  - Probes each ID in a subshell so one unreadable or non-regular file only skips that ID and never aborts the rest of the batch; lists sessions lazily once (after the first candidate passes its `rc`/`pending` probe):
    ```sh
    mule_u_code=1; mule_socket={socket}; root={JOBS_ROOT};
    if mule_absent "$root" "jobs root"; then exit 0; fi;
    checked_sessions=;
    for id in <ids...>; do
      d="$root/$id"
      ( mule_read "$d/rc" rc && mule_digits rc && mule_absent "$d/pending" pending ) >/dev/null 2>&1 || continue
      if [ -z "$checked_sessions" ]; then mule_sessions; checked_sessions=1; fi
      if mule_has "mule-$id" || mule_has "watch-$id"; then continue; fi
      rm -rf "$d" >/dev/null 2>&1 && echo "$id" || :
    done; exit 0
    ```
  - Never calls `kill-session`. Never touches running, pending, or orphaned jobs.
  - On the Rust side, `Target::Done` validates that every emitted stdout line is a valid 6-hex `JobId` (leaving `Target::AllDone` unchanged; silencing `rm -rf`'s stdout prevents a partial/faulted `rm` from leaking spurious output into the removed-ID list).

### 2. Active post-persistence cleanup in `pi --mule`

All active cleanup flows through `mule rm --done` — `mule tail` stays read-only and idempotent, and `Esc` abort keeps `ops.kill(job)` (which writes `rc=137` and is best-effort).

- **Interface changes (`pi/ops.ts`, `pi/exec-backend.ts`, `pi/serve-backend.ts`, `pi/routing.ts`):**
  - `WorkspaceOps`: add `removeDone(jobs: string[], options?: { detached?: boolean }): Promise<void>`.
    - `MuleExecBackend.removeDone(jobs, { detached })`: chunks `jobs` (max 12 IDs per call, keeping each locked round trip under ~1 s: ~12 × 6 forks × 12 ms ≈ 0.85 s) and runs `mule --quiet [--config ...] rm --host <host> --done <chunk...>`. When `detached` is `true`, uses `spawn(..., { detached: true, stdio: "ignore" })` with an explicit `.on("error", () => {})` listener (so an async `EAGAIN`/`EMFILE` never becomes an uncaught exception during `reload`/`new`/`resume`/`fork`), calls `.unref()`, and resolves immediately; otherwise uses `execFile` and resolves on exit.
    - `MuleServeBackend.removeDone(jobs, options)`: delegates to `this.jobs.removeDone(jobs, options)` (runs `mule` directly, independent of the `serve --stdio` child).
  - `runJob`: accept an optional `onFinished?: (job: string) => void` callback invoked once `watchJob` returns or once `ops.kill(job)` succeeds on abort. (No `drained` gate is needed: `rm --done` checks `mule_sessions` itself, so a watchdog-killed timed-out job is cleaned up immediately while a job with a live background child holding stdout is safely skipped.)
- **Session state placement (`pi/mule.ts`):**
  - Declare `readyToRemove = new Set<string>()` and `pendingBranchJobs = new Map<string, string>()` (`toolCallId -> jobId`) as local variables inside the extension factory closure (beside `serve`, `watching`, `enabled` at `pi/mule.ts:108-123`), never at true module scope, and reset both at the start of `start()`. This gives `turn_end` and `session_shutdown` access while ensuring extension instances recreated on switch/reload/fork never share state.
- **When jobs are queued (`pi/mule.ts`):**
  - **Non-reattachable tools (`grep`, `find`, `ls`):** add `job` to `readyToRemove` in `onFinished`.
  - **User bash (`!`, `!!`):** separate from agent `bash` (pass a flag or callback to the `bash` factory). In `onFinished`, add `job` to `readyToRemove` and immediately trigger a fire-and-forget `flushReadyJobs(ops)` — flushing **only** `readyToRemove`, never touching `pendingBranchJobs` (so a mid-turn `!` can never delete an unpersisted agent `bash` job).
  - **Agent `bash` (including `Esc`-aborted `bash`) and `reattach`:** NEVER put directly into `readyToRemove`. In `onFinished` (for `bash`), or after `watchJob` returns and `pi.sendMessage({ customType: "mule-reattach", ... })` runs (for `reattach`), record `pendingBranchJobs.set(toolCallId, job)`.
- **Persisted-branch gate & flushes (`pi/mule.ts`):**
  - `promotePersistedJobs(ctx)` (runs **synchronously**, before any `await` or `serve?.close()`): inspects `ctx.sessionManager.getBranch?.() ?? []` using the same answered-call predicate as `interruptedBashCalls()` (a `toolResult` for `toolCallId`, or a `mule-reattach` custom message with `exitCode`/`unavailable` for `toolCallId`). Any `toolCallId` in `pendingBranchJobs` that is now persisted moves its `jobId` into `readyToRemove` and deletes it from `pendingBranchJobs`.
  - `flushReadyJobs(ops, options?)`:
    - Snapshots and clears `readyToRemove`; if empty, returns immediately.
    - Calls `ops.removeDone(ids, options)` **outside** `guarded()`, catching and swallowing all errors (including `MasterRequired` / exit 3) so cleanup never triggers `handBack()` or UI noise.
  - **Triggers (all fire-and-forget, never blocking the event loop or shutdown):**
    - `turn_end` (fires on both completed and aborted turns, after Pi persists that turn's assistant + `toolResult` messages): synchronously run `promotePersistedJobs(ctx)`, then `void flushReadyJobs(serve)`. Runs during the LLM's next think cycle while the SSH channel is idle (1 round trip per chunk of up to 12 IDs).
    - `session_shutdown`: synchronously run `promotePersistedJobs(ctx)` and capture `const ops = serve` **before** calling `serve?.close(); serve = undefined;`, then `void flushReadyJobs(ops, { detached: true })` so cleanup survives Pi exiting without blocking shutdown.

### 3. Tighter, bounded `--expire-key` safety net in `src/jobs.rs:prune()`

With active cleanup handling normal runs, `--expire-key` becomes purely the safety net for crashed/killed Pi sessions, abandoned handbacks, undrained jobs, and failed best-effort `rm --done` calls.

- **Horizon:** reduce the `--expire-key` retention window from **7 days (`604800s` / `-mmin +10079`)** to **24 hours (`86400s` / `-mmin +1439`)**, still measured from `rc`'s mtime.
- **Filter on `rc` instead of `expire-key` + bound per-dispatch probe work:**
  - Change the expiry `find` from `-name expire-key -type f -mmin +10079` to:
    ```sh
    find "$root" -mindepth 2 -maxdepth 2 -name rc -type f -mmin +1439
    ```
  - Why: searching on `rc` excludes running jobs, keyed orphans, and jobs that finished less than 24h ago at the `find` level.
  - Inside the `while` loop (guarding `total > 0` before computing `skip=$((now % total))` using the `now` already fetched by `mule_now`, and emitting the rotated list into a single `while` pipeline so `probed` is not reset across two subshells — ensuring permanently unprunable jobs at the start of directory order can never starve deletable jobs behind them):
    1. Check `[ -f "$d/expire-key" ] && [ ! -e "$d/pending" ] || continue` first (zero-fork shell builtins, skipping ordinary non-expiring jobs and leftover-`pending` jobs cheaply).
    2. Lazily run `mule_sessions` once before probing, and skip immediately if `mule_has "mule-$id" || mule_has "watch-$id"` (so an undrained job whose background child still holds a live session never pays for the per-candidate probe subshell).
    3. Bound **probed candidates** (not only deletions): initialize `probed=0` before the loop, check `[ "$probed" -ge 3 ] && break`, increment `probed=$((probed + 1))` *before* running the probe subshell (`mule_regular "$rc"`, `mule_regular "$d/expire-key"`, `mule_absent "$d/pending"`, `mule_mtime "$rc"` <= `cutoff`, `mule_read "$d/key"`, `mule_read "$rc"`, `mule_digits rc`), then `rm -rf "$d"`.
  - Cost bound: each probed candidate forks ~10 processes (~12 ms/process from `SPEC.md:32,490` → ~120 ms/candidate), so 3 probed candidates take ~0.36 s — leaving headroom for the rest of the `mule run` dispatch (~125 ms + key lookup + advisory count) under ~1 s, and rotating by `now % total` ensures any backlog drains across dispatches even when unprunable jobs are present.
- **Docs to update:** update the documented 7-day `--expire-key` window and `rm --done` contract in `SPEC.md` (`:181`, `:456-462`, `:500`), `docs/usage.md` (`:219` and `rm` section), `pi/README.md` (which `scripts/npm-pi.js` copies to `npm/mule/pi/README.md`), and `src/cli.rs` help text.

## Edge cases

- **Pi crashes after `watchJob` returns for `bash`, before `toolResult` is persisted:** `pendingBranchJobs` is not promoted until `toolCallId` appears in `getBranch()`, so neither a mid-turn `!` nor `session_shutdown` deletes the job; `reattach` recovers it on reopen (within 24h).
- **`Esc`-aborted `bash` call:** `ops.kill(job)` writes `rc=137`; `pendingBranchJobs` only promotes it if Pi persisted an error `toolResult` for that call ID, so reopen never misreports an unpersisted abort as "never started".
- **Reattach finishes mid-turn, then the turn aborts before the steer is persisted:** `pendingBranchJobs` only promotes `jobId` once `mule-reattach` with `exitCode` is present in `getBranch()`.
- **Command leaves a background child holding stdout (`drained === false`) vs watchdog timeout (`drained === false`):** both are queued, and `rm --done`'s `mule_sessions` check distinguishes them authoritatively — the watchdog-killed job has no live session and is deleted immediately, while the job with a live background child still has `mule-<id>` running and is safely skipped.
- **SSH drops during `mule tail`:** `tail` is read-only and untouched, so no output is ever deleted before delivery.
- **SSH master drops before `turn_end`:** `flushReadyJobs()` swallows exit 3 without calling `handBack()`; jobs age out via `--expire-key` (24h).
- **Pre-existing 2,000-job backlog on upgrade:** `find` filters on `rc -mmin +1439` (skipping running/orphan jobs), checks live sessions before probing, and caps probed candidates at 3 per `mule run` dispatch (~0.36 s), keeping the ticket lock responsive.
- **Multiple client machines sharing one remote host:** the ticket lock is per client machine (`src/lock.rs:1`), so `mu` and Pi on the same machine are serialized and never race each other. A second client machine running `mule ls --key-prefix` (`SPEC.md:191`) or `mule run --key` (`src/run.rs:373,377`) concurrently with active `rm --done` can hit transient vanished-key/file failures (an existing cross-client race shared with `prune()`, made more frequent by per-turn cleanup).

## Verification

1. **Rust unit, fixture & fault-injection tests (`cargo test`):**
   - `rm --done <ids...>`: removes only finished jobs with readable numeric `rc` and no live sessions in one round trip; skips running, pending, orphaned, missing, and unreadable/empty/non-regular `rc` IDs without aborting the batch; exits 0; binary-level CLI tests verify rejection of `rm --done` with no IDs, `rm <id1> <id2>` without `--done`, `rm --retry-for N <id1> <id2>`, and `rm --done` combined with `--all` or `--retry-for`.
   - `tests/fault_injection.rs`: add a `rm --done` scenario verifying no injected failure ever deletes a job with missing/unreadable/non-regular `rc`, `pending`, or a live session.
   - `prune()` (`tests/regressions_p7a.rs`): expires finished `expire-key` jobs after 24h from `rc` mtime (not before); spares running, orphaned, pending, unreadable, and non-`expire-key` jobs; stops after 3 probed candidates in a single dispatch and cleans the rest on subsequent dispatches (including when unprunable jobs are present).
2. **Pi extension tests (`node --test pi/routing.test.ts` and `node --test pi/tools.test.ts`):**
   - Add `rm` verb support to `pi/test/fixture-mule.mjs` and dynamic branch support in `pi/test/tool-checks.ts` (updating exact call-log assertions where `rm --done` now runs).
   - `grep`, `find`, `ls`, and `bash` batch-flush via `rm --done` at `turn_end`.
   - `!` (`userBash`) flushes only `readyToRemove` immediately without touching unpersisted `pendingBranchJobs`.
   - `Esc` abort still calls `kill` (preserving `rc=137`) and only removes a `bash` job once its call ID is answered in the branch.
   - Watchdog-killed (timed-out, undrained) jobs are queued and cleaned up by `rm --done` when sessions are gone, while jobs with live sessions are skipped.
   - `reattach` does not flush a recovered job until its `mule-reattach` result is present in the session branch.
   - `rm --done` failures (including exit 3) never trigger `HANDBACK`.
   - `session_shutdown` promotes persisted jobs synchronously before closing `serve` and fires detached `rm --done`.
3. **Loopback SSH test (Linux, `cargo test --test local_sshd pi_ops_over_a_capped_master`):**
   - Verify end-to-end against real `sshd` (`MaxSessions 1`) that completed `pi --mule` searches and `bash` calls are cleaned up by `rm --done` with no leftover directories.
