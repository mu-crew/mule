import { randomUUID } from "node:crypto";
import { homedir } from "node:os";
import { dirname, join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { Type } from "@earendil-works/pi-ai";
import {
	createBashToolDefinition, createEditToolDefinition, createFindToolDefinition, createGrepToolDefinition,
	createLsToolDefinition, createPowerShellToolDefinition, createReadToolDefinition, createWriteToolDefinition,
	getAgentDir, type BashOperations, type ExtensionAPI, type ExtensionContext,
} from "@earendil-works/pi-coding-agent";
import { muleBinary } from "./binary.ts";
import { quote } from "./exec-backend.ts";
import { MuleServeBackend } from "./serve-backend.ts";
import { checkedKey, jobKey, loopResources, runJob, watchJob, workspaceRouter } from "./routing.ts";
import { MasterRequired, type WorkspaceOps } from "./ops.ts";
import { bashJob, readOnlyRefusal } from "./policy.ts";

const extensionDir = dirname(fileURLToPath(import.meta.url));
const AGENTS_BYTES = 64 * 1024;
// Only how long the first turn waits; the startup itself is not cut off.
// The env override exists for tests.
const startupWaitMs = () => Number(process.env.MULE_PI_STARTUP_WAIT_MS) || 30_000;
const STARTUP_BACKOFF_MS = 250;
const MAX_STARTUP_BACKOFF_MS = 2_000;
// A reattached job's result goes to the model as a message. Pi keeps about
// this much of a bash result, from the end.
const REATTACH_TAIL_BYTES = 50 * 1024;
// Set on globalThis while the bash tool runs remote. muzzle's pi extension
// skips its local rewrite then: it would name a binary and a report path
// that exist only on this machine, and bashJob wraps with the host's muzzle.
const REMOTE_BASH = Symbol.for("@mu-crew/remote-bash");
// Optional lazy status provider read by muzzle's pi extension when REMOTE_BASH
// is set. Does nothing unless called, so mule has zero background cost when
// muzzle's extension is not loaded.
const REMOTE_MUZZLE_STATUS = Symbol.for("@mu-crew/remote-muzzle-status");

type Entry = {
	type: string; message?: { role?: string; content?: unknown; toolCallId?: string };
	customType?: string; details?: { toolCallId?: unknown; exitCode?: unknown; unavailable?: unknown };
};

/**
 * Call ids the branch has an answer for. A result reported by an earlier
 * reattach answers the call too, or each reopen would report it again.
 */
function answeredCalls(branch: Entry[]) {
	return new Set(branch.flatMap((entry) => {
		if (entry.message?.role === "toolResult" && entry.message.toolCallId) return [entry.message.toolCallId];
		const reported = entry.type === "custom_message" && entry.customType === "mule-reattach"
			&& (entry.details?.exitCode !== undefined || entry.details?.unavailable === true);
		return reported && typeof entry.details?.toolCallId === "string" ? [entry.details.toolCallId] : [];
	}));
}

/**
 * bash calls on this branch that never got a result: Pi was closed or
 * crashed while they ran. Pi does not replay them on reopen -- its next
 * prompt gets a synthetic "No result provided" -- so their jobs, still
 * keyed by session and call id, are found here instead.
 */
export function interruptedBashCalls(branch: Entry[]) {
	const answered = answeredCalls(branch);
	const calls: { id: string; command: string }[] = [];
	for (const entry of branch) {
		if (entry.type !== "message" || entry.message?.role !== "assistant" || !Array.isArray(entry.message.content)) continue;
		for (const block of entry.message.content as { type?: string; id?: unknown; name?: unknown; arguments?: { command?: unknown } }[]) {
			if (block?.type === "toolCall" && block.name === "bash" && typeof block.id === "string" && !answered.has(block.id)) {
				calls.push({ id: block.id, command: typeof block.arguments?.command === "string" ? block.arguments.command : "" });
			}
		}
	}
	return calls;
}

function fdPattern(raw: string, path: string) {
	// Same order as pi's local find: strip leading ./ before deciding whether
	// the pattern is a path, so `./*.ts` stays a recursive basename glob.
	const pattern = raw.replace(/^(?:\.\/)+/, "");
	if (!pattern.includes("/")) return "-- " + quote(pattern);
	// fd matches absolute paths. Anchor the glob to the search directory
	// without letting its characters change the glob or fd's smart case.
	const base = path.replace(/\/$/, "").replace(/[\\*?\[\]{}]/g, "\\$&");
	const full = pattern.startsWith("/") ? pattern : base + "/" + pattern;
	return "--full-path " + (/\p{Lu}/u.test(pattern) ? "--case-sensitive" : "--ignore-case") + " -- " + quote(full);
}

// rg -m counts per file. Count matches separately from context, recognizing
// the numbered records after NUL-delimited paths (which can contain colons).
//
// Once the cap and the last match's trailing context are out, stop rg: letting
// it finish walked all of a 20,000-file tree for the first few files' matches.
// Closing the pipe is not enough, since rg only notices at its next match, so
// the left side prints its pid before it becomes rg, and the filter signals
// that pid. macOS's bash 3.2 has no BASHPID; there an extra `sh` knows its own,
// which costs a start (~30 ms on a busy Mac) that newer bash is spared. rg's
// status then says nothing (143, or 0 for a broken pipe) and the answer is
// whole, so that is success; when rg ran to its end its own status stands.
// fd 3 keeps rg's stderr while bash's own "Terminated" notice is dropped.
function cappedGrep(rg: string, limit: number, context: number) {
	return `{ {
set -- ${rg}
[[ \${BASHPID-} ]] && echo "$BASHPID" && exec "$@"
exec sh -c 'echo $$; exec "$@"' sh "$@"
} 2>&3 | {
IFS= read -r pid
stop() { kill "$pid" 2>/dev/null; exit 3; }
count=0 last_file= last_line=0
while IFS= read -r -d '' file && IFS= read -r line; do
  n=0 sep=-
  [[ $line =~ ^([0-9]+)([:-]) ]] && n=\${BASH_REMATCH[1]} sep=\${BASH_REMATCH[2]}
  if (( count < ${limit} )); then
    [[ $sep == : ]] && (( count += 1 )) && last_file=$file last_line=$n
    printf '%s%s%s\\n' "$file" "$sep" "$line"
  else
    [[ $file == "$last_file" ]] && (( n <= last_line + ${context} )) || stop
    [[ $sep != : ]] && printf '%s%s%s\\n' "$file" "$sep" "$line"
  fi
  (( count >= ${limit} && n >= last_line + ${context} )) && stop
done
exit 0
}
status=("\${PIPESTATUS[@]}"); } 3>&2 2>/dev/null
(( status[1] == 3 && (status[0] == 0 || status[0] == 141 || status[0] == 143) )) && exit 0
exit "$(( status[1] && status[1] != 3 ? status[1] : status[0] ))"`;
}

function imageMime(data: Buffer) {
	if (data.subarray(0, 8).equals(Buffer.from("89504e470d0a1a0a", "hex"))) return "image/png";
	if (data.subarray(0, 3).equals(Buffer.from("ffd8ff", "hex"))) return "image/jpeg";
	if (/^GIF8[79]a/.test(data.toString("ascii", 0, 6))) return "image/gif";
	if (data.toString("ascii", 0, 4) === "RIFF" && data.toString("ascii", 8, 12) === "WEBP") return "image/webp";
	return null;
}

export default function (pi: ExtensionAPI) {
	pi.registerFlag("mule", { type: "string", description: "Remote workspace via mule: host[:/root]" });
	pi.registerFlag("mule-role", { type: "string", description: "full-access (default) or read-only: no write, edit or mutating bash" });
	let enabled = false;
	let bash: ((key: string, agent: boolean, toolCallId?: string) => BashOperations) | undefined;
	let handedBack = false;
	let role: string | undefined;
	let userBash: ((context: ExtensionContext) => BashOperations) | undefined;
	let prompt: { host: string; root: string; agents?: string } | undefined;
	let startupError: unknown;
	let loop: ReturnType<typeof loopResources> | undefined;
	let serve: MuleServeBackend | undefined;
	let remoteMuzzleStatus: (() => Promise<{ held: number; budget: number; waiting: number; slowWaiters: number } | null>) | undefined;
	// Stops watching reattached jobs (never kills them) when the session goes.
	let watching: AbortController | undefined;
	// The in-flight session_start, so a first turn that raced it can wait.
	let starting: Promise<unknown> | undefined;
	// Finished jobs for `mule rm --done`. Per extension instance, never module
	// scope, so a switch/reload/fork never shares them. readyToRemove holds
	// jobs nobody can ask for again; pendingBranchJobs (toolCallId -> job)
	// holds bash and reattach jobs until Pi has persisted their answer: until
	// then a reopen's lookup is the only way to recover the result.
	const readyToRemove = new Set<string>();
	const pendingBranchJobs = new Map<string, string>();
	const promotePersistedJobs = (ctx: ExtensionContext) => {
		if (!pendingBranchJobs.size) return;
		const answered = answeredCalls((ctx.sessionManager.getBranch?.() ?? []) as Entry[]);
		for (const [call, job] of pendingBranchJobs) {
			if (!answered.has(call)) continue;
			readyToRemove.add(job);
			pendingBranchJobs.delete(call);
		}
	};
	// Best effort, outside guarded(): a failure, exit 3 included, is never a
	// handback. Unremoved jobs age out through --expire-key.
	const flushReadyJobs = async (ops: Pick<WorkspaceOps, "removeDone"> | undefined, options?: { detached?: boolean }) => {
		if (!ops || !readyToRemove.size) return;
		const ids = [...readyToRemove];
		readyToRemove.clear();
		try { await ops.removeDone(ids, options); } catch { /* best effort */ }
	};

	pi.on("session_start", (_event, ctx) => starting = start(ctx));
	const start = async (ctx: ExtensionContext) => {
		// Off unless asked for: the flag, else a "mule" key in settings
		// (project .pi/settings.json, which Pi reads only for a trusted project).
		const flag = pi.getFlag("mule");
		const option = typeof flag === "string" && flag ? flag : (pi.getSettings?.() as { mule?: unknown } | undefined)?.mule;
		readyToRemove.clear();
		pendingBranchJobs.clear();
		if (typeof option !== "string" || !option) return;
		enabled = true;
		// Before startup can fail: the overrides route bash remote regardless.
		(globalThis as Record<symbol, unknown>)[REMOTE_BASH] = "mule";
		const cwd = ctx.cwd;
		const separator = option.indexOf(":");
		const host = separator === -1 ? option : option.slice(0, separator);
		const requestedRoot = separator === -1 ? undefined : option.slice(separator + 1);
		const resources = loop = loopResources(cwd, homedir(), [getAgentDir(), extensionDir]);
		// mu records a spawn's role but does not pass it to the pane, so the
		// spawn command carries it: --mule-role, else MULE_PI_ROLE, else the
		// "muleRole" setting. An unknown value fails closed, as read-only.
		const flagRole = pi.getFlag("mule-role");
		const askedRole = (typeof flagRole === "string" && flagRole) || process.env.MULE_PI_ROLE
			|| (pi.getSettings?.() as { muleRole?: unknown } | undefined)?.muleRole;
		const readOnly = askedRole !== undefined && askedRole !== "" && askedRole !== "full-access";
		if (readOnly && askedRole !== "read-only") ctx.ui.notify(`Unknown mule role ${String(askedRole)}: running read-only`, "error");
		const prefix = process.env.MULE_PI_JOB_PREFIX ?? "";
		let muzzle: string | undefined;
		let muzzleState: string | undefined;
		let masterDown = false;
		const connectedStatus = (root: string) => `mule ${host}:${root}${readOnly ? " [read-only]" : ""}`;
		const watchingJobs = new Map<string, string>();
		let renderedBanner: string | undefined;
		const syncBanner = (context: { ui: typeof ctx.ui } = ctx) => {
			let next: string | undefined;
			if (masterDown) {
				next = `mule: SSH master for ${host} is down — open it, then send a message to continue`;
			} else if (watchingJobs.size === 1) {
				const [jobId] = watchingJobs.values();
				next = `mule: watching reattached job ${jobId} on ${host} — result will arrive when done`;
			} else if (watchingJobs.size > 1) {
				next = `mule: watching ${watchingJobs.size} reattached jobs on ${host} (${[...watchingJobs.values()].join(", ")}) — results will arrive when done`;
			}
			if (next === renderedBanner) return;
			renderedBanner = next;
			try {
				(context.ui as { setWidget?: (key: string, lines: string[] | undefined) => void }).setWidget?.("mule-state", next ? [next] : undefined);
			} catch {
				// no UI or stale ctx after session replacement
			}
		};
		// Memoizes state.json's updated_ms when `muzzle status --json` found 0
		// live waiters (all waiters in state.json were dead/unpruned), so we do
		// not loop `mule exec` every poll until state.json actually changes.
		let deadWaiterStateMs: number | undefined;
		// Throttle remote state.json reads when this session has no active
		// remote bash call so idle `pi --mule` tabs do not hammer the host's
		// mule lock every 2 s. Active bash calls poll at full speed.
		const idlePollMs = Number(process.env.MULE_PI_IDLE_STATUS_MS ?? 30_000);
		let activeBashCalls = 0;
		let lastIdlePollMs = -Infinity;
		let lastStatus: { held: number; budget: number; waiting: number; slowWaiters: number } | null = null;
		const statusProvider = async () => {
			if (!enabled || masterDown || !prompt || !serve || !muzzle || !muzzleState) return null;
			if (activeBashCalls === 0) {
				const now = Date.now();
				if (now - lastIdlePollMs < idlePollMs) return lastStatus;
				lastIdlePollMs = now;
			}
			const ops = serve;
			const bin = muzzle;
			const statePath = muzzleState;
			try {
				const raw = await ops.read(statePath);
				if (!raw) {
					deadWaiterStateMs = undefined;
					return lastStatus = null;
				}
				const state = JSON.parse(raw.toString("utf8"));
				if (!Array.isArray(state?.waiters) || state.waiters.length === 0) {
					deadWaiterStateMs = undefined;
					return lastStatus = null;
				}
				const updatedMs = typeof state.updated_ms === "number" ? state.updated_ms : undefined;
				if (updatedMs !== undefined && updatedMs === deadWaiterStateMs) return lastStatus = null;
				const out = await ops.muzzleStatus(bin);
				const status = JSON.parse(out);
				if (!status || typeof status !== "object") return lastStatus = null;
				const waiting = Array.isArray(status.waiting) ? status.waiting.length : 0;
				deadWaiterStateMs = waiting === 0 ? updatedMs : undefined;
				return lastStatus = {
					held: typeof status.held === "number" ? status.held : 0,
					budget: typeof status.budget === "number" ? status.budget : 0,
					waiting,
					slowWaiters: typeof status.slow_waiters === "number" ? status.slow_waiters : 0,
				};
			} catch (error) {
				if (error instanceof MasterRequired) {
					masterDown = true;
					ctx.ui.setStatus("mule", `mule ${host}: SSH master down; open it, then continue`);
					syncBanner(ctx);
				}
				return lastStatus = null;
			}
		};
		remoteMuzzleStatus = statusProvider;
		(globalThis as Record<symbol, unknown>)[REMOTE_MUZZLE_STATUS] = statusProvider;
		// Set when a tool met mule's exit 3 in this turn: the turn is stopped,
		// and the jobs its abort reaches are left running rather than killed
		// through a master that is not there. A new prompt clears it.
		handedBack = false;
		const handBack = (error: MasterRequired, context: { ui: typeof ctx.ui; isIdle?: () => boolean; abort?: () => void }) => {
			const first = !handedBack;
			handedBack = masterDown = true;
			context.ui.setStatus("mule", `mule ${host}: SSH master down; open it, then continue`);
			syncBanner(context);
			if (first) {
				context.ui.notify(`mule needs its SSH master for ${host}. Open it, then send a message to continue.\n${error.message}`, "error");
				// Stop the turn: a model that retries a handback only spins.
				if (context.isIdle?.() === false) context.abort?.();
			}
			return new Error(`HANDBACK: mule's SSH master for ${host} is not open. Stop and ask the user to open it; do not retry workspace tools until they say it is back. The next tool call after that reconnects.\n${error.message}`, { cause: error });
		};
		// Incremented whenever a tool enters the remote path via ready(), so
		// local loop-resource calls (e.g. .pi/ reads) never falsely clear masterDown.
		let remoteSeq = 0;
		const markConnected = (context: { ui: typeof ctx.ui }) => {
			if (masterDown && prompt) {
				masterDown = false;
				context.ui.setStatus("mule", connectedStatus(prompt.root));
				syncBanner(context);
			}
			resumeReattach();
		};
		// Every workspace tool goes through this, so a handback is handled the
		// same everywhere and never reaches the model as an ordinary failure.
		const guarded = <A extends unknown[], R>(run: (...args: A) => Promise<R>, contextOf: (args: A) => Parameters<typeof handBack>[1] | undefined) =>
			async (...args: A) => {
				const before = remoteSeq;
				try {
					const result = await run(...args);
					if (remoteSeq !== before) markConnected(contextOf(args) ?? ctx);
					return result;
				} catch (error) {
					if (error instanceof MasterRequired) throw handBack(error, contextOf(args) ?? ctx);
					if (remoteSeq !== before) markConnected(contextOf(args) ?? ctx);
					throw error;
				}
			};
		const tool = <T extends { execute: (...args: any[]) => Promise<any> }>(definition: T): T =>
			({ ...definition, execute: guarded(definition.execute, (args) => args[4]) });
		const initialize = async () => {
			if (process.env.MU_ORCHESTRATOR) throw new Error("An orchestrator cannot use a remote workspace loop");
			if (!/^[A-Za-z0-9_][A-Za-z0-9_.-]*$/.test(host) || (requestedRoot !== undefined && !requestedRoot.startsWith("/"))) {
				throw new Error("Expected --mule host[:/absolute/remote/root]");
			}
			serve?.close();
			const ops = serve = new MuleServeBackend({ host, bin: muleBinary(extensionDir, process.env.MULE_PI_BIN) });
			const { root, muzzle: found, muzzleState: foundState } = await ops.probe(requestedRoot, process.env.MULE_PI_MUZZLE);
			muzzle = found;
			muzzleState = foundState;
			const router = workspaceRouter(cwd, root, resources, ops);
			const agents = await ops.read(join(root, "AGENTS.md"));
			if (agents && agents.length >= AGENTS_BYTES) throw new Error("Remote AGENTS.md must be under 64 KiB");
			return { ops, root, router, agents: agents?.toString("utf8") };
		};
		const sessionKey = (id: string) => jobKey(ctx.sessionManager.getSessionId(), id, prefix);
		// Startup can finish from inside a tool call. Only recover calls
		// already interrupted when this session opened, never this turn's calls.
		const interruptedAtStart = new Set(
			interruptedBashCalls((ctx.sessionManager.getBranch?.() ?? []) as Entry[]).map(({ id }) => id),
		);
		let reattaching: Promise<void> | undefined;
		watching?.abort();
		const watch = watching = new AbortController();
		// Per call id, for this session: announced to the model, being
		// watched, result reported. A resumed watch must not announce or
		// report twice, and the branch need not show our messages yet.
		const announced = new Set<string>();
		const watched = new Set<string>();
		const reported = new Set<string>();
		// A watch the master dropped. It resumes on the next workspace call
		// that succeeds -- the user's go-ahead that the master is back --
		// and never on a timer: retrying exit 3 in the background only spins.
		let reattachStalled = false;
		const resumeReattach = () => {
			if (!reattachStalled || !serve) return;
			reattachStalled = false;
			void reattach(serve);
		};
		const reattach = async (ops: MuleServeBackend) => {
			const lost = interruptedBashCalls((ctx.sessionManager.getBranch?.() ?? []) as Entry[])
				.filter(({ id }) => interruptedAtStart.has(id) && !watched.has(id) && !reported.has(id));
			if (!lost.length || watch.signal.aborted) return;
			const recovery = ops.reattachJobs(watch.signal);
			await Promise.all(lost.map(async ({ id, command }) => {
				watched.add(id);
				let job: string | undefined;
				try {
					// Look up, never `run --key`: that would start a job the
					// lost call may never have dispatched.
					job = await recovery.lookup(sessionKey(id));
					if (watch.signal.aborted) return;
					const what = `bash call ${id}${command ? ` (\`${command.length > 200 ? `${command.slice(0, 200)}...` : command}\`)` : ""}`;
					if (!job) {
						reported.add(id);
						pi.sendMessage({
							customType: "mule-reattach", display: true, details: { toolCallId: id, unavailable: true },
							content: `No retained Mule job was found on ${host} for interrupted ${what}. The job may have expired or never started. The command was not rerun.`,
						}, { deliverAs: "steer" });
						return;
					}
					watchingJobs.set(id, job);
					syncBanner(ctx);
					if (!announced.has(id)) {
						announced.add(id);
						ctx.ui.notify(`mule: reattached to job ${job} on ${host}, from ${what} before Pi restarted`, "info");
						pi.sendMessage({
							customType: "mule-reattach", display: true, details: { toolCallId: id, job },
							content: `${what} was interrupted when Pi stopped, but its job ${job} kept running on ${host}. mule is watching it and will report its result here. Do not run it again.`,
						});
					}
					const parts: Buffer[] = [];
					const { exitCode } = await watchJob(recovery, job, { signal: watch.signal, onData: (data) => parts.push(data) });
					const output = Buffer.concat(parts);
					const tail = output.length > REATTACH_TAIL_BYTES ? `[mule: showing the last ${REATTACH_TAIL_BYTES} bytes]\n${output.subarray(-REATTACH_TAIL_BYTES).toString()}` : output.toString();
					reported.add(id);
					pendingBranchJobs.set(id, job);
					pi.sendMessage({
						customType: "mule-reattach", display: true, details: { toolCallId: id, job, exitCode },
						content: `${what}, reattached as job ${job}, exited with code ${exitCode}. This is its result; do not run it again.\n\n${tail.trimEnd() || "(no output)"}`,
					}, { deliverAs: "steer" });
				} catch (error) {
					if (watch.signal.aborted) return;
					if (error instanceof MasterRequired) {
						// Not a handback: no tool call is waiting on this, so
						// there is no turn to stop. The job runs on; say so.
						reattachStalled = masterDown = true;
						ctx.ui.setStatus("mule", `mule ${host}: SSH master down; open it, then continue`);
						syncBanner(ctx);
						ctx.ui.notify(`mule lost its SSH master for ${host} while watching ${job ? `job ${job}` : `${id}'s job`}. The job keeps running; its result is reported after the master is open again and a workspace tool runs.\n${error.message}`, "error");
						return;
					}
					// The job keeps its key: a later restart looks again.
					ctx.ui.notify(`mule: could not reattach ${id}'s job: ${String(error instanceof Error ? error.message : error)}`, "error");
				} finally {
					watched.delete(id);
					if (watchingJobs.delete(id) && !watch.signal.aborted) syncBanner(ctx);
				}
			}));
		};
		let pending: ReturnType<typeof initialize> | undefined;
		let retryAt = 0;
		let backoff = STARTUP_BACKOFF_MS;
		const ready = async () => {
			const workspace = await (pending ??= (async () => {
				const wait = retryAt - performance.now();
				if (wait > 0) {
					ctx.ui.setStatus("mule", `mule ${host}: retrying workspace startup`);
					await delay(wait);
				}
				try {
					const ws = await initialize();
					// Once per session, and not awaited: a job from before a restart
					// may run for hours, and startup must not wait on it.
					reattaching ??= reattach(ws.ops);
					prompt = { host, root: ws.root, agents: ws.agents };
					startupError = undefined;
					masterDown = false;
					ctx.ui.setStatus("mule", connectedStatus(ws.root));
					syncBanner(ctx);
					return ws;
				} catch (error) {
					// Share the attempt (including its backoff) among concurrent calls,
					// but don't replay it until a new tool call actually needs it.
					pending = undefined;
					startupError = error;
					retryAt = performance.now() + backoff;
					backoff = Math.min(backoff * 2, MAX_STARTUP_BACKOFF_MS);
					const isMaster = error instanceof MasterRequired;
					masterDown = isMaster;
					const reason = isMaster ? "SSH master unavailable" : "workspace unavailable";
					ctx.ui.setStatus("mule", `mule ${host}: ${reason} (retry on next workspace call)`);
					syncBanner(ctx);
					ctx.ui.notify(String(error), "error");
					throw error;
				}
			})());
			remoteSeq++;
			return workspace;
		};

		// Install the overrides even if startup fails; a dropped or missing
		// master must never make a workspace operation hit the local checkout.
		const active = pi.getActiveTools();
		const local = {
			read: createReadToolDefinition(cwd), edit: createEditToolDefinition(cwd), write: createWriteToolDefinition(cwd),
			bash: createBashToolDefinition(cwd), grep: createGrepToolDefinition(cwd),
			find: createFindToolDefinition(cwd), ls: createLsToolDefinition(cwd), powershell: createPowerShellToolDefinition(cwd),
		};
		const isHandedBack = () => handedBack;
		const number = (value: number | undefined, fallback: number) => Number.isFinite(value) ? Math.max(1, Math.floor(value!)) : fallback;
		const remoteSearch = async (id: string, command: string, signal?: AbortSignal, noMatches = false) => {
			const { ops, root } = await ready();
			const parts: Buffer[] = [];
			const { exitCode } = await runJob(ops, { command, cwd: root, key: sessionKey(id), timeout: 30 }, { signal, onData: (data) => parts.push(data), handedBack: isHandedBack, onFinished: (job) => readyToRemove.add(job) });
			const output = Buffer.concat(parts).toString().trimEnd();
			if (exitCode && !(noMatches && exitCode === 1)) throw new Error(output || `Remote search exited ${exitCode}`);
			return { content: [{ type: "text" as const, text: output || "No results" }], details: undefined };
		};

		pi.registerTool(tool({ ...local.read, async execute(id, params, signal, update, context) {
			const loopPath = resources.path(params.path);
			if (loopPath) return local.read.execute(id, { ...params, path: loopPath }, signal, update, context);
			const { router } = await ready();
			// Pi may call access, mime detection and readFile; share one transfer
			// within this invocation, never a cross-invocation snapshot.
			let pending: Promise<Buffer> | undefined;
			const readFile = () => pending ??= router.read(params.path, signal).then((bytes) => {
				if (!bytes) throw new Error(`Remote file not found: ${params.path}`);
				return bytes;
			});
			return createReadToolDefinition(cwd, { operations: {
				readFile, access: async () => { await readFile(); }, detectImageMimeType: async () => imageMime(await readFile()),
			} }).execute(id, params, signal, update, context);
		} }));
		const refuseWrite = () => {
			throw new Error("Read-only role: write and edit are disabled in this session");
		};
		pi.registerTool(tool({ ...local.write, async execute(id, params, signal, update, context) {
			if (readOnly) refuseWrite();
			const { router } = await ready();
			return createWriteToolDefinition(cwd, { operations: {
				mkdir: async () => {}, // The provider creates parents with the write.
				writeFile: (_path, data) => router.write(params.path, Buffer.from(data), signal),
			} }).execute(id, params, signal, update, context);
		} }));
		pi.registerTool(tool({ ...local.edit, async execute(id, params, signal, update, context) {
			if (readOnly) refuseWrite();
			const { router } = await ready();
			let pending: Promise<Buffer> | undefined;
			const readFile = () => pending ??= router.read(params.path, signal).then((bytes) => {
				if (!bytes) throw new Error(`Remote file not found: ${params.path}`);
				return bytes;
			});
			return createEditToolDefinition(cwd, { operations: {
				access: async () => { await readFile(); }, readFile,
				writeFile: (_path, data) => router.write(params.path, Buffer.from(data), signal),
			} }).execute(id, params, signal, update, context);
		} }));
		bash = (key, agent, toolCallId) => ({ async exec(command, _cwd, { signal, onData, timeout }) {
			// Reserve direct mu calls for the loop. Never guess which parts of
			// a shell program to evaluate locally.
			if (/^\s*(?:mu|'mu'|"mu")(?=[\s;&|<>]|$)/.test(command)) {
				throw new Error("Use loop_mu to run mu on Pi's local loop");
			}
			// The role binds the agent's bash; `!` is the user's own command.
			const refusal = agent && readOnly ? readOnlyRefusal(command) : undefined;
			if (refusal) throw new Error(`Read-only role: refused a bash command that may modify the workspace (${refusal}). Use read, grep, find, ls, or plain readers such as cat, rg, git diff and git log.`);
			const { ops, root } = await ready();
			const job = bashJob(command, { muzzle, timeout });
			activeBashCalls += 1;
			lastIdlePollMs = -Infinity;
			try {
				return await runJob(ops, { command: job.command, cwd: root, key, timeout: job.timeout }, { signal, onData, handedBack: isHandedBack, onFinished: (finished) => {
					if (agent && toolCallId) {
						// Even when Esc killed it: gated on Pi persisting the call's answer.
						pendingBranchJobs.set(toolCallId, finished);
					} else {
						// `!`: no call to recover, and flushes only readyToRemove, so it
						// can never take an unpersisted agent bash job with it.
						readyToRemove.add(finished);
						void flushReadyJobs(ops);
					}
				} });
			} finally {
				activeBashCalls = Math.max(0, activeBashCalls - 1);
				lastIdlePollMs = -Infinity;
			}
		} });
		userBash = (context) => {
			const operations = bash!(checkedKey(prefix, `pi-user-${randomUUID()}`), false);
			return { exec: guarded(operations.exec, () => context) };
		};
		pi.registerTool(tool({ ...local.bash, async execute(id, params, signal, update, context) {
			return createBashToolDefinition(cwd, { operations: bash!(sessionKey(id), true, id), exposeSessionEnvironment: false })
				.execute(id, params, signal, update, context);
		} }));
		pi.registerTool(tool({ ...local.grep, async execute(id, params, signal, update, context) {
			const path = params.path ?? ".";
			const loopPath = resources.path(path);
			if (loopPath) return local.grep.execute(id, { ...params, path: loopPath }, signal, update, context);
			const target = (await ready()).router.remotePath(path);
			const limit = number(params.limit, 100);
			const lines = params.context ? number(params.context, 1) : 0;
			const rg = `rg --no-config --color=never --line-number --with-filename --null --no-context-separator --hidden --no-ignore -m ${limit}${params.literal ? " -F" : ""}${params.ignoreCase ? " -i" : ""}${lines ? ` -C ${lines}` : ""}${params.glob ? ` --glob=${quote(params.glob)}` : ""} --glob '!.git' -- ${quote(params.pattern)} ${quote(target)}`;
			return remoteSearch(id, cappedGrep(rg, limit, lines), signal, true);
		} }));
		pi.registerTool(tool({ ...local.find, async execute(id, params, signal, update, context) {
			const path = params.path ?? ".";
			const loopPath = resources.path(path);
			if (loopPath) return local.find.execute(id, { ...params, path: loopPath }, signal, update, context);
			const target = (await ready()).router.remotePath(path);
			// Like pi's local find: --no-require-git only when no ancestor has .git.
			// Inside a repo it would make fd obey a .gitignore above the repo root.
			// target is normalized and absolute. Slice off the last component in
			// shell: command substitution would strip newlines from the parent.
			const walk = `nrg=--no-require-git; d=${quote(target)}; while :; do if [ -e "$d/.git" ]; then nrg=; break; fi; [ "$d" = / ] && break; d=\${d%/*}; d=\${d:-/}; done; `;
			return remoteSearch(id, `${walk}fd --glob --hidden $nrg --exclude .git --max-results ${number(params.limit, 1000)} ${fdPattern(params.pattern, target)} ${quote(target)}`, signal);
		} }));
		pi.registerTool(tool({ ...local.ls, async execute(id, params, signal, update, context) {
			const path = params.path ?? ".";
			const loopPath = resources.path(path);
			if (loopPath) return local.ls.execute(id, { ...params, path: loopPath }, signal, update, context);
			const target = (await ready()).router.remotePath(path);
			const result = await remoteSearch(id, `ls -1Ap -- ${quote(target)}`, signal);
			result.content[0].text = result.content[0].text.split("\n").slice(0, number(params.limit, 500)).join("\n");
			return result;
		} }));
		pi.registerTool({ ...local.powershell, exposure: "hidden", async execute() {
			throw new Error("PowerShell is unavailable in a mule workspace; use bash");
		} });
		pi.registerTool({
			name: "loop_mu", label: "Loop mu", description: "Run a mu command on Pi's local loop, without a shell. For workspace commands use bash.",
			parameters: Type.Object({ args: Type.Array(Type.String(), { description: "Arguments to mu, without the executable" }) }),
			async execute(_id, { args }, signal) {
				if (process.env.MU_ORCHESTRATOR) throw new Error("An orchestrator cannot use a remote workspace loop");
				const result = await pi.exec("mu", args, { signal, cwd, maxBuffer: 64 * 1024 });
				const cleanJson = args.includes("--json") && result.code === 0 && !result.truncated;
				const text = cleanJson
					? result.stdout
					: `${result.stdout}${result.stderr}\n[mu exit ${result.code}${result.truncated ? ", output clipped" : ""}]`;
				return { content: [{ type: "text", text }], details: undefined };
			},
		});
		const hidden = new Set(["powershell", ...(readOnly ? ["write", "edit"] : [])]);
		pi.setActiveTools([...active.filter((name) => !hidden.has(name)), "loop_mu"]);
		role = readOnly ? "read-only" : undefined;

		prompt = undefined;
		startupError = undefined;
		await ready().catch(() => { /* Overrides stay installed; ready reports the failure. */ });
	};

	// turn_end fires on completed and aborted turns, after Pi has persisted the
	// turn's messages. Synchronous promote, then a fire-and-forget flush that
	// runs while the model thinks and the channel is idle.
	pi.on("turn_end", (_event, ctx) => {
		if (!enabled) return;
		promotePersistedJobs(ctx);
		void flushReadyJobs(serve);
	});
	pi.on("session_shutdown", (_event, ctx) => {
		watching?.abort();
		watching = undefined;
		// Before the first await or close(): the branch is still live.
		if (enabled) promotePersistedJobs(ctx);
		const ops = serve;
		serve?.close();
		serve = undefined;
		void flushReadyJobs(ops, { detached: true });
		if (enabled) {
			const g = globalThis as Record<symbol, unknown>;
			delete g[REMOTE_BASH];
			if (remoteMuzzleStatus && g[REMOTE_MUZZLE_STATUS] === remoteMuzzleStatus) delete g[REMOTE_MUZZLE_STATUS];
			remoteMuzzleStatus = undefined;
			try {
				(ctx.ui as { setWidget?: (key: string, lines: string[] | undefined) => void }).setWidget?.("mule-state", undefined);
			} catch {
				// no UI
			}
		}
	});
	pi.on("user_bash", (_event, ctx) => {
		if (!enabled) return;
		if (!userBash) throw startupError ?? new Error("Mule workspace not ready");
		return { operations: userBash(ctx) };
	});
	pi.on("before_agent_start", async (event) => {
		// Pi need not finish session_start before the first turn. Hold the
		// turn for startup (bounded) instead of deciding "unavailable" early;
		// a real failure has already set startupError by the time this settles.
		if (!prompt && starting) await Promise.race([starting.catch(() => {}), delay(startupWaitMs(), undefined, { ref: false })]);
		if (!enabled) return;
		// A new prompt is the user's go-ahead after a handback.
		handedBack = false;
		const options = event.systemPromptOptions;
		for (const skill of options.skills ?? []) loop?.keepLocal(dirname(skill.filePath));
		options.contextFiles = (options.contextFiles ?? []).filter((file) => file.path === join(homedir(), "AGENTS.md") || loop?.path(file.path));
		if (!prompt && !startupError && starting) {
			// Slow, not failed: the same attempt is still in flight, and every
			// remote tool awaits it. Don't call it final.
			options.sections.mule = "Remote workspace is still connecting; it is not unavailable. Remote tools wait for the connection to finish, so call them as usual. Do not substitute local workspace tools.";
			return;
		}
		if (!prompt) {
			options.sections.mule = `Remote workspace unavailable. Do not substitute local workspace tools. Read the remote AGENTS.md first when the workspace recovers. ${String(startupError ?? "Not started")}`;
			return;
		}
		const { host, root, agents } = prompt;
		options.cwd = root;
		options.sections.mule = `Workspace and shell: ${host}:${root}. Use loop_mu for mu commands; mu_delegate and Pi resources stay local.${role === "read-only" ? " Role: read-only. write and edit are disabled, and bash runs only read-only commands." : ""} If a tool reports HANDBACK, stop and ask the user to open the SSH master; do not retry.${agents ? `\n\nInstructions from ${root}/AGENTS.md:\n${agents}` : ""}`;
	});
}
