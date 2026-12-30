import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { posix } from "node:path";
import { createInterface } from "node:readline";
import { MuleExecBackend } from "./exec-backend.ts";
import { MasterRequired, MAX_FILE_BYTES, type FileKind, type WorkspaceOps } from "./ops.ts";

type Reply = {
	id: number; rc: number; stdout_b64: string; stderr: string;
	truncated: boolean; cancelled: boolean; error?: string; kind?: string; eof?: boolean;
};
type Request = { op: "stat"; path: string } | { op: "read"; path: string; offset?: number; max_bytes?: number }
	| { op: "write"; path: string; data_b64: string };
type Waiter = { ranged: boolean; resolve(reply: Reply): void; reject(error: unknown): void };

// serve's own messages for a path that is not there (GNU and BSD head/stat).
// Anything else is an error, never "missing": an unreadable AGENTS.md must
// not read as an absent one. A localized host fails closed the same way.
// The tools echo the path before the reason, and a path may hold these words
// (or a newline), so only the very end of stderr counts.
const ABSENT = /: (No such file or directory|Not a directory)\n?$/;
// Only as head's or stat's own failure, exit 1: a shell that cannot start the
// tool says the same words about the tool, with 126 or 127.
const absence = (reply: Reply) => !reply.kind && reply.rc === 1 ? ABSENT.exec(reply.stderr)?.[1] : undefined;
// GNU stat given BSD's -f takes the format for a file and says it is not
// there: an older mule on a Mac with GNU coreutils first on PATH. It says
// nothing of the path asked about, which read as missing on every write.
// The format must be the operand itself: one inside an echoed path, always
// absolute, comes after a slash.
const NOT_BSD_STAT = /^\S*: [^/\n]*'%z %m %Xp': /m;
// How an older mule refuses a range: serde's words for a field it lacks.
const NO_RANGES = /unknown field `(?:offset|max_bytes)`/;
// serve's cap on one read (MAX_OUT).
const RANGE_BYTES = 1024 * 1024;
const STDERR_TAIL = 4096;

/**
 * File ops over one `mule serve --stdio` child: one ticket-locked round trip
 * per batch, against about four for an `exec`. serve itself coalesces what
 * arrives while a batch is in flight, so requests go out as they come.
 *
 * Commands stay detached jobs: exec, poll, output and kill are the exec
 * backend's, and so is what serve cannot do -- a read past its 1 s op
 * deadline, or past its 1 MB cap on a mule without range reads, a write that
 * needs a symlink followed. serve keeps a replaced
 * file's mode itself, before its rename publishes the new bytes.
 */
export class MuleServeBackend implements WorkspaceOps {
	#child?: ChildProcessWithoutNullStreams;
	#waiters = new Map<number, Waiter>();
	#next = 1;
	// Whether the child takes range reads, until it refuses one.
	#ranges = true;
	readonly #bin: string;
	readonly #host: string;
	readonly #config?: string;
	readonly jobs: MuleExecBackend;

	constructor(options: { bin: string; host: string; config?: string }) {
		this.jobs = new MuleExecBackend(options);
		this.#bin = options.bin;
		this.#host = options.host;
		this.#config = options.config;
	}

	probe(cwd?: string, muzzle?: string) { return this.jobs.probe(cwd, muzzle); }
	muzzleStatus(muzzle: string) { return this.jobs.muzzleStatus(muzzle); }

	// The child is per caller and lives only as long as it is needed: a
	// dropped master ends it (exit 3) and the next op starts a fresh one.
	#serve() {
		if (this.#child) return this.#child;
		const child = spawn(this.#bin, ["--quiet", ...(this.#config ? ["--config", this.#config] : []), "serve", "--host", this.#host, "--stdio"],
			{ stdio: ["pipe", "pipe", "pipe"] });
		this.#child = child;
		this.#ranges = true;
		let stderr = "";
		let gone: Waiter[] = [];
		child.stderr.setEncoding("utf8").on("data", (part: string) => { stderr = (stderr + part).slice(-STDERR_TAIL); });
		child.stdin.on("error", () => { /* the exit handler reports it */ });
		createInterface({ input: child.stdout }).on("line", (line) => {
			let reply: Reply;
			try { reply = JSON.parse(line); } catch { return; }
			// A line an older mule cannot parse is refused under id 0, for it
			// never learned the id. One that names a range's field speaks for every
			// range; left alone, they would wait forever. Any other is no range's.
			if (reply.id === 0) {
				if (reply.kind !== "bad_request" || !NO_RANGES.test(reply.error ?? "")) return;
				for (const [id, waiter] of this.#waiters) {
					if (!waiter.ranged) continue;
					this.#ranges = false;
					this.#waiters.delete(id);
					waiter.resolve(reply);
				}
				return;
			}
			const waiter = this.#waiters.get(reply.id);
			if (!waiter) return;
			this.#waiters.delete(reply.id);
			// The master command arrives on stderr just before exit 3.
			if (reply.kind === "master_gone") gone.push(waiter);
			else waiter.resolve(reply);
		});
		const finish = (code: number | null, error?: Error) => {
			if (this.#child !== child) return;
			this.#child = undefined;
			const detail = stderr.trim();
			const failure = code === 3
				? new MasterRequired(detail || "Mule needs an operator to open its SSH master")
				: error ?? new Error(`mule serve exited (${code ?? "signal"})${detail ? `: ${detail}` : ""}`);
			const waiters = [...gone, ...this.#waiters.values()];
			gone = [];
			this.#waiters.clear();
			for (const waiter of waiters) waiter.reject(failure);
		};
		child.on("error", (error) => finish(null, error));
		child.on("close", (code) => finish(code));
		return child;
	}

	#op(request: Request, signal?: AbortSignal): Promise<Reply> {
		signal?.throwIfAborted();
		const child = this.#serve();
		const id = this.#next++;
		return new Promise((resolve, reject) => {
			// Cancel only this op: serve drops it if queued and kills it alone
			// if in flight. The caller does not wait for that answer.
			const abort = () => {
				if (!this.#waiters.delete(id)) return;
				child.stdin.write(`${JSON.stringify({ op: "cancel", id })}\n`);
				reject(signal!.reason);
			};
			const done = () => signal?.removeEventListener("abort", abort);
			this.#waiters.set(id, {
				ranged: request.op === "read" && request.offset !== undefined,
				resolve: (reply) => { done(); resolve(reply); },
				reject: (error) => { done(); reject(error); },
			});
			signal?.addEventListener("abort", abort, { once: true });
			child.stdin.write(`${JSON.stringify({ ...request, id })}\n`);
		});
	}

	async read(path: string, signal?: AbortSignal) {
		const reply = await this.#op({ op: "read", path }, signal);
		// serve's caps are its own (1 MB, 1 s); a job reads up to MAX_FILE_BYTES.
		if (reply.kind === "output_limit") return await this.#readOn(path, reply, signal) ?? this.jobs.read(path, signal);
		if (reply.kind === "timeout") return this.jobs.read(path, signal);
		if (!reply.kind && reply.rc === 0) return Buffer.from(reply.stdout_b64, "base64");
		if (absence(reply)) return undefined;
		throw new Error(`Cannot read remote file: ${path}${detail(reply)}`);
	}

	/**
	 * The whole of a file whose plain read was cut at serve's cap: the cut
	 * reply holds the first megabyte, and each further one is a round trip. In
	 * 64 KiB pages over exec, 4 MiB took 65 jobs. The first read stays plain
	 * so a small file, nearly every one, is one op on any mule. undefined when
	 * serve cannot do it, or the file shrank meanwhile, and a job must read it
	 * afresh.
	 */
	async #readOn(path: string, cut: Reply, signal?: AbortSignal) {
		const parts = [Buffer.from(cut.stdout_b64, "base64")];
		if (cut.rc !== 0 || parts[0].length !== RANGE_BYTES) return undefined;
		for (let size = RANGE_BYTES; size < MAX_FILE_BYTES; size += RANGE_BYTES) {
			if (!this.#ranges) return undefined;
			const reply = await this.#op({ op: "read", path, offset: size, max_bytes: RANGE_BYTES }, signal);
			if (reply.kind === "timeout" || reply.kind === "bad_request") return undefined;
			if (reply.kind || reply.rc !== 0) throw new Error(`Cannot read remote file: ${path}${detail(reply)}`);
			const data = Buffer.from(reply.stdout_b64, "base64");
			if (size + data.length > MAX_FILE_BYTES) break;
			if (typeof reply.eof !== "boolean" || reply.truncated || data.length > RANGE_BYTES || (!reply.eof && data.length !== RANGE_BYTES)) throw new Error(`Incomplete remote read: ${path}`);
			// The reply before this one saw a byte here: the file was cut since,
			// and what was read so far is not its content.
			if (data.length === 0) return undefined;
			parts.push(data);
			if (reply.eof) return Buffer.concat(parts);
		}
		throw new Error(`Remote file exceeds ${MAX_FILE_BYTES} bytes: ${path}`);
	}

	// No -L: a symlink is reported as one, so a write can tell it apart.
	// "unknown": the host's stat could not be asked, so a job must look.
	async #lstat(path: string, signal?: AbortSignal): Promise<FileKind | "symlink" | "unknown" | "not_directory"> {
		const reply = await this.#op({ op: "stat", path }, signal);
		if (!reply.kind && reply.rc !== 0 && NOT_BSD_STAT.test(reply.stderr)) return "unknown";
		const missing = absence(reply);
		if (missing) return missing === "Not a directory" ? "not_directory" : "missing";
		const mode = /^\d+ -?\d+ ([0-9a-f]+)\n?$/.exec(Buffer.from(reply.stdout_b64, "base64").toString());
		if (reply.kind || reply.rc !== 0 || !mode) throw new Error(`Cannot stat remote path: ${path}${detail(reply)}`);
		const type = parseInt(mode[1], 16) & 0o170000;
		return type === 0o100000 ? "file" : type === 0o040000 ? "directory" : type === 0o120000 ? "symlink" : "other";
	}

	async stat(path: string, signal?: AbortSignal): Promise<FileKind> {
		const kind = await this.#lstat(path, signal);
		if (kind === "symlink" || kind === "unknown") return this.jobs.stat(path, signal);
		return kind === "not_directory" ? "missing" : kind;
	}

	async write(path: string, data: Buffer, signal?: AbortSignal) {
		if (data.length > MAX_FILE_BYTES) throw new Error(`Remote writes are limited to ${MAX_FILE_BYTES} bytes`);
		// serve replaces the file by rename and creates no directories. One
		// round trip tells which write this is.
		const dirname = posix.dirname(path);
		const [target, parent] = await Promise.all([this.#lstat(path, signal), this.#lstat(dirname, signal)]);
		if (target === "directory") throw new Error(`Cannot write remote path: ${path} is a directory`);
		// Confirmed absence can be fixed in one job, regardless of the payload size.
		// Leave symlinks and non-directory parents to the exec backend's write.
		if (parent === "missing" && target === "missing" && path.startsWith("/") && posix.resolve(path) === path) {
			if (!await this.jobs.prepareWriteParent(path, signal)) return this.jobs.write(path, data, signal);
		} else if (parent !== "directory" || (target !== "file" && target !== "missing" && target !== "not_directory")) {
			return this.jobs.write(path, data, signal);
		}
		const reply = await this.#op({ op: "write", path, data_b64: data.toString("base64") }, signal);
		// serve sets the old mode on its temp file before the rename. A chmod
		// here, after it, left a 0600 file's new bytes at 0644 until it ran,
		// and for good when it failed or the call was aborted.
		if (reply.kind || reply.rc !== 0) throw new Error(`Cannot write remote file: ${path}${detail(reply)}`);
	}

	exec(request: Parameters<WorkspaceOps["exec"]>[0]) { return this.jobs.exec(request); }
	poll(job: string) { return this.jobs.poll(job); }
	output(job: string) { return this.jobs.output(job); }
	kill(job: string) { return this.jobs.kill(job); }
	lookup(key: string) { return this.jobs.lookup(key); }
	reattachJobs(signal: AbortSignal) { return this.jobs.reattachJobs(signal); }
	removeDone(jobs: string[], options?: { detached?: boolean }) { return this.jobs.removeDone(jobs, options); }

	/** Hang up: serve exits when its stdin closes. */
	close() {
		this.#child?.stdin.end();
	}
}

function detail(reply: Reply) {
	const why = (reply.error ?? reply.stderr).trim().slice(0, 2000);
	return why ? ` (${reply.kind ?? `rc ${reply.rc}`}: ${why})` : "";
}
