import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { chmodSync, existsSync, mkdirSync, readFileSync, mkdtempSync, realpathSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { muleBinary } from "./binary.ts";
import { MuleExecBackend } from "./exec-backend.ts";
import { checkedKey, jobKey, loopResources, runJob, watchJob, workspaceRouter } from "./routing.ts";
import { bashJob, MUZZLE_QUEUE_SECS, readOnlyRefusal } from "./policy.ts";
import { MasterRequired, type WorkspaceOps } from "./ops.ts";
import { MuleServeBackend } from "./serve-backend.ts";

test("workspace paths use the provider and loop resources do not", async () => {
	const files = new Map([["/remote/tree/AGENTS.md", Buffer.from("remote instructions")]]);
	const ops = {
		async read(path) { return files.get(path); },
		async write(path, data) { files.set(path, data); },
	} satisfies Pick<WorkspaceOps, "read" | "write">;
	const loop = loopResources("/loop/tree", "/loop/home", ["/packages/pi", "/loop/tree/.pi"]);
	const router = workspaceRouter("/loop/tree", "/remote/tree", loop, ops);
	assert.equal((await router.read("AGENTS.md"))?.toString(), "remote instructions");
	await router.write("/loop/tree/sub/file", Buffer.from("new"));
	assert.equal(files.get("/remote/tree/sub/file")?.toString(), "new");
	for (const path of ["~/.pi/agent/settings.json", "/loop/home/.agents/skills/a/SKILL.md", "/packages/pi/tool.ts", ".pi/settings.json", "~/.ssh/config"]) {
		assert.equal(router.path(path).side, "local", path);
		await assert.rejects(router.write(path, Buffer.from("wrong")), /loop resource/);
	}
	assert.deepEqual(router.path("/loop/tree-next/file"), { side: "remote", path: "/loop/tree-next/file" });
	assert.deepEqual(router.path("/remote/tree/file"), { side: "remote", path: "/remote/tree/file" });
	loop.keepLocal("/extra/package/skills/lint");
	assert.equal(router.path("/extra/package/skills/lint/SKILL.md").side, "local");
});

test("abort during dispatch stops only the returned job, without polling or resubmitting", async () => {
	const controller = new AbortController();
	const unrelated = "abcdef";
	const running = new Set([unrelated]);
	const request = { command: "build", cwd: "/remote/tree", key: jobKey("session", "call") };
	const ops = {
		async exec() {
			controller.abort();
			running.add("123abc");
			return "123abc";
		},
		async kill(id) { assert.ok(running.delete(id)); },
		async output() { assert.fail("output after abort"); },
		async poll() { assert.fail("poll after abort"); },
	} satisfies Pick<WorkspaceOps, "exec" | "kill" | "output" | "poll">;
	await assert.rejects(runJob(ops, request, { signal: controller.signal, onData: () => assert.fail("output after abort") }), /aborted/);
	assert.deepEqual([...running], [unrelated]);
});

test("a poll handback remains a handback even when the caller aborts", async () => {
	const controller = new AbortController();
	const handback = new MasterRequired("Open the master");
	const ops = {
		async exec() { return "123abc"; },
		async kill() { assert.fail("no extra call after a handback"); },
		async output() { assert.fail("no extra call after a handback"); },
		async poll() { controller.abort(); throw handback; },
	} satisfies Pick<WorkspaceOps, "exec" | "kill" | "output" | "poll">;
	await assert.rejects(runJob(ops, { command: "build", cwd: "/remote/tree", key: "test" }, {
		signal: controller.signal, onData: () => assert.fail("output after a handback"),
	}), (error) => error === handback);
});

test("the mule binary comes from the package or the checkout, never PATH", () => {
	const dir = realpathSync(mkdtempSync(join(tmpdir(), "mule-binary-test-")));
	try {
		// A checkout: pi/ beside target/, no package manifest.
		assert.equal(muleBinary(join(dir, "checkout/pi")), join(dir, "checkout/target/debug/mule"));
		assert.equal(muleBinary(join(dir, "checkout/pi"), "/opt/mule"), "/opt/mule");
		assert.throws(() => muleBinary(join(dir, "checkout/pi"), "mule"), /absolute/);

		// The npm layout: the platform package resolved from @mu-crew/mule.
		const modules = join(dir, "node_modules/@mu-crew");
		const platform = `mule-${process.platform}-${process.arch}`;
		mkdirSync(join(modules, "mule/pi"), { recursive: true });
		const manifest = (deps: string[]) => writeFileSync(join(modules, "mule/package.json"), JSON.stringify({
			name: "@mu-crew/mule", optionalDependencies: Object.fromEntries(deps.map((d) => [`@mu-crew/${d}`, "0.0.0"])),
		}));
		manifest([platform]);
		assert.throws(() => muleBinary(join(modules, "mule/pi")), /reinstall @mu-crew\/mule/);
		mkdirSync(join(modules, platform, "bin"), { recursive: true });
		writeFileSync(join(modules, platform, "package.json"), JSON.stringify({ name: `@mu-crew/${platform}` }));
		writeFileSync(join(modules, platform, "bin/mule"), "");
		assert.equal(muleBinary(join(modules, "mule/pi")), join(modules, platform, "bin/mule"));
		// Nix puts the extension and binary in the same output.
		const out = join(dir, "nix");
		const ext = join(out, "share/pi/mule/pi");
		mkdirSync(ext, { recursive: true });
		writeFileSync(join(ext, "../package.json"), readFileSync(join(modules, "mule/package.json")));
		mkdirSync(join(out, "bin"));
		writeFileSync(join(out, "bin/mule"), "");
		assert.equal(muleBinary(ext), join(out, "bin/mule"));

		manifest(["mule-other-cpu"]);
		assert.throws(() => muleBinary(join(modules, "mule/pi")), /no package for/);
	} finally {
		rmSync(dir, { recursive: true, force: true });
	}
});

test("job keys: deterministic per session and call, MULE_PI_JOB_PREFIX verbatim, always valid for mule", () => {
	assert.equal(jobKey("s", "call"), jobKey("s", "call"));
	assert.notEqual(jobKey("s", "call"), jobKey("s", "other"));
	assert.notEqual(jobKey("s", "call"), jobKey("t", "call"));
	assert.equal(jobKey("s", "call", "mu.m1.3."), `mu.m1.3.${jobKey("s", "call")}`);
	assert.equal(checkedKey("p.", "pi-user-x"), "p.pi-user-x");
	assert.throws(() => jobKey("s", "call", "has space"), /MULE_PI_JOB_PREFIX/);
	assert.throws(() => jobKey("s", "call", "x".repeat(62)), /at most 61/);
	assert.equal(jobKey("s", "call", "x".repeat(61)).length, 128);
});

const finished = (exitCode: number, data: string, extra: { logBytes?: number; cappedAt?: number } = {}) => ({
	async exec() { return "123abc"; },
	async poll() { return { state: "done" as const, exitCode, logBytes: extra.logBytes ?? data.length, drained: true }; },
	async output() { return { data: Buffer.from(data), ...(extra.cappedAt === undefined ? {} : { cappedAt: extra.cappedAt }) }; },
	async kill() { assert.fail("no kill"); },
}) satisfies Pick<WorkspaceOps, "exec" | "kill" | "output" | "poll">;

test("mule's output caps are notes after the output, never an exit code", async () => {
	const collect = async (ops: ReturnType<typeof finished>) => {
		const parts: Buffer[] = [];
		const result = await runJob(ops, { command: "c", cwd: "/r", key: "k" }, { onData: (d) => parts.push(d) });
		return { ...result, text: Buffer.concat(parts).toString() };
	};
	// A command's own 7 is its own: no cap note.
	assert.deepEqual(await collect(finished(7, "out\n")), { exitCode: 7, text: "out\n" });
	assert.deepEqual(await collect(finished(0, "abc", { cappedAt: 3 })), {
		exitCode: 0, text: "abc\n[mule: the log reached max_log_bytes (3 bytes); later output was discarded]\n",
	});
	assert.deepEqual(await collect(finished(1, "tail\n", { logBytes: 99 })), {
		exitCode: 1, text: "tail\n[mule: showing the last 5 of 99 log bytes]\n",
	});
});

test("a done job's log is read once it has drained, so a cap that lands after rc is not lost", async () => {
	// rc lands first; a child the command left still writes, and mule's cap
	// marker comes at the end of the drain.
	let polls = 0;
	let reads = 0;
	const ops = {
		async exec() { return "123abc"; },
		async poll() {
			const drained = ++polls >= 3;
			return { state: "done" as const, exitCode: 7, logBytes: drained ? 10 : 6, drained };
		},
		async output() {
			reads++;
			return polls >= 3 ? { data: Buffer.from("early\n0123"), cappedAt: 10 } : { data: Buffer.from("early\n") };
		},
		async kill() { assert.fail("no kill"); },
	} satisfies Pick<WorkspaceOps, "exec" | "kill" | "output" | "poll">;
	const parts: Buffer[] = [];
	assert.deepEqual(await runJob(ops, { command: "c", cwd: "/r", key: "k" }, { onData: (d) => parts.push(d) }), { exitCode: 7 });
	assert.equal(Buffer.concat(parts).toString(), "early\n0123\n[mule: the log reached max_log_bytes (10 bytes); later output was discarded]\n");
	assert.equal(reads, 1, "one read, after the drain");

	// A log that never drains is not passed off as whole.
	const stuck = { ...ops, async poll() { return { state: "done" as const, exitCode: 7, logBytes: 6, drained: false }; }, async output() { return { data: Buffer.from("early\n") }; } };
	const text: Buffer[] = [];
	assert.deepEqual(await watchJob(stuck, "123abc", { onData: (d) => text.push(d), drainWait: 50 }), { exitCode: 7 });
	assert.equal(Buffer.concat(text).toString(), "early\n[mule: the command exited 7, but its log was not finalized (a process it started still holds its output, or the job was killed); the log may be incomplete]\n");
});

test("abort kills the running job; after a handback it leaves the job running for its key", async () => {
	for (const handedBack of [false, true]) {
		const controller = new AbortController();
		const killed: string[] = [];
		let polls = 0;
		const ops = {
			async exec() { return "123abc"; },
			async poll() { if (++polls === 2) controller.abort(); return { state: "running" as const }; },
			async output() { assert.fail("no output"); },
			async kill(id: string) { killed.push(id); },
		} satisfies Pick<WorkspaceOps, "exec" | "kill" | "output" | "poll">;
		const run = runJob(ops, { command: "c", cwd: "/r", key: "k" }, { signal: controller.signal, onData: () => {}, handedBack: () => handedBack });
		if (handedBack) await assert.rejects(run, (error) => error instanceof MasterRequired && /123abc was left running/.test(error.message));
		else await assert.rejects(run, /aborted/);
		assert.deepEqual(killed, handedBack ? [] : ["123abc"]);
	}
	// A kill that meets a dropped master is a handback, not a quiet abort.
	const controller = new AbortController();
	const ops = {
		async exec() { controller.abort(); return "123abc"; },
		async poll() { return { state: "running" as const }; },
		async output() { assert.fail("no output"); },
		async kill() { throw new MasterRequired("Open the master"); },
	} satisfies Pick<WorkspaceOps, "exec" | "kill" | "output" | "poll">;
	await assert.rejects(runJob(ops, { command: "c", cwd: "/r", key: "k" }, { signal: controller.signal, onData: () => {} }), MasterRequired);
});

test("read-only bash: readers pass, anything that may write is refused", () => {
	for (const command of [
		"cat a.txt", "ls -la src", "rg -n 'a|b' src", "grep -c x a 2>/dev/null", "git log --oneline -5 | head -3",
		"git -C sub diff --stat", "cd src && ls", "find . -name '*.ts' -type f", "sed -n 1,5p a", "awk '{print $1}' a",
		"wc -l a; echo done", "true", "cat a >/dev/null 2>&1", "echo \"a > b\"", "fd -e ts", "sort a | uniq -c",
		"sed -n '/err/p; 3q' a", "sed -E 's/(a|b)+/x/g' a", "sed -e '1d' -e 's|/|:|2' a", "sed ':a;N;$!ba;s/\\n/ /g' a",
		"sed -n '/^start/,/^end/{/x/p}' a", "awk -F: '$3 > 100 {print $1}' /etc/passwd", "awk '/a|b/ {n++} END {print n}' a",
		"awk -v x=1 'NR > x' a", "awk '{print \"a > b\", $2}' a", "awk '{print $1}\n$1 > 5 {n++}' a", "uniq -c a", "xxd -l 64 a", "tree -L 2", "git grep -n x",
	]) assert.equal(readOnlyRefusal(command), undefined, command);
	for (const [command, why] of [
		["echo x > a", /redirection/], ["echo x >> a", /redirection/], ["cat a | tee b", /tee/], ["rm -rf src", /rm/],
		["sed -i s/a/b/ f", /sed -i/], ["sed -Ei s/a/b/ f", /sed -i/], ["find . -delete", /find/], ["find . -exec rm {} ;", /find/],
		["fd -x rm", /fd/], ["sort -o a a", /sort -o/], ["git commit -m x", /git commit/], ["git push", /git push/],
		["git -C . checkout main", /git checkout/], ["git diff --output=x", /output/], ["awk 'BEGIN{system(\"rm a\")}'", /awk/],
		["echo $(rm a)", /substitution/], ["echo `rm a`", /substitution/], ["echo \"$(rm a)\"", /substitution/],
		["cat <<EOF\nx\nEOF", /heredoc/], ["sed -n 'w report.txt' a", /sed writing/],
		["sed 's/a/b/w out' a", /sed writing/], ["sed '1e date' a", /sed writing/], ["sed -n '/x/W out' a", /sed writing/],
		["sed -f script.sed a", /sed option/], ["sed --in-place=.bak s/a/b/ a", /sed -i/], ["sed '1r other' a", /sed command/],
		["awk '{print > \"out\"}' a", /awk writing/], ["awk '{print $1 >> \"out\"}' a", /awk writing/],
		["awk '{printf \"%s\\n\", $1 > \"out\"}' a", /awk writing/], ["awk '{print | \"sh\"}' a", /awk piping/],
		["awk '{\"date\" | getline d}' a", /awk/], ["awk -f prog.awk a", /awk option/], ["awk -i inplace '{print}' a", /awk option/],
		// awk joins a backslash-newline, and a newline after `,`, `&&`, `||`,
		// `do` or `else`, before parsing: the print and its > are one statement.
		["awk '{print \\\n> \"out\"}' a", /awk writing/], ["awk '{printf \"%s\",\n$1 > \"out\"}' a", /awk writing/],
		["awk '{print $1, # why\n$2 > \"out\"}' a", /awk writing/], ["awk '{print \"a\\\nb\" > \"out\"}' a", /awk writing/],
		["uniq a out", /output file/], ["xxd a out", /output file/], ["tree -o out", /tree -o/], ["rg --pre ./run x", /preprocessor/],
		["git -c core.pager=sh log", /git -c/], ["git grep -O x", /pager/], ["diff <(ls) a", /process substitution/], ["X=1 ls", /assignment/],
		["bash -c 'rm a'", /bash/], ["npm test", /npm/], ["make", /make/], ["ls; python3 x.py", /python3/],
		["echo 'unterminated", /quote/], ["ls && (( x = 1 ))", /arithmetic/], ["xargs rm < list", /xargs/],
	] as const) assert.match(readOnlyRefusal(command) ?? "allowed", why, command);
});

test("read-only bash treats apostrophes in comments as text", () => {
	assert.equal(readOnlyRefusal("echo before # what's next?\ncat a"), undefined);
	assert.equal(readOnlyRefusal("echo '# literal' # 'comment\ncat a"), undefined);
});

test("read-only bash joins continued shell words", () => {
	assert.equal(readOnlyRefusal("ca\\\nt a"), undefined);
	assert.equal(readOnlyRefusal('git "sta\\\ntus"'), undefined);
});

test("read-only bash refuses shell expansions it cannot classify", () => {
	for (const [command, why] of [
		["echo {one,two}", /brace expansion/],
		["echo file{1..3}", /brace expansion/],
		["find victim -not -name {x}y,-delete}", /brace expansion/],
		['find victim $"-delete"', /locale quoting/],
		['sort $"-o" victim input', /locale quoting/],
		["echo ${x:-fallback}", /parameter expansion/],
		["echo ${x:- #}; echo done", /parameter expansion/],
		['echo "${x:-fallback}"', /parameter expansion/],
		["echo $[1 + 2]", /arithmetic/],
		["false && echo $[ 1 # ]; echo done", /arithmetic/],
		['echo "$[1 + 2]"', /arithmetic/],
	] as const) assert.match(readOnlyRefusal(command) ?? "allowed", why, command);
	for (const command of [
		'echo ${HOME} "${USER}"',
		"echo $\\\n{HO\\\nME}",
		"git diff HEAD@{2}..HEAD@{1}",
		"echo '{a,b}' '{1..2}' '${x:-fallback}'",
		'echo "{a,b}" {","} \\{a,b}',
		"{ echo ok; }",
	]) assert.equal(readOnlyRefusal(command), undefined, command);
});

test("read-only bash distinguishes AWK division and regex literals", () => {
	for (const program of [
		"BEGIN { print 18 / 3 / 2 }",
		"{print ($1+$2)/2}",
		"{print int($1/1024)/10}",
		'/"#|"/ { print $1 }',
		'{ if (($1)) /"#"/; while ($1) /"#"/; for (;;) /"#"/ }',
		"/[[:alpha:]]/ { print $1 }",
	]) assert.equal(readOnlyRefusal(`awk '${program}'`), undefined, program);
});

test("read-only bash refuses ambiguous AWK regex delimiters", () => {
	assert.match(readOnlyRefusal('awk \'/[/"]/ { print $1 } /"/\'') ?? "allowed", /awk regex/);
});

test("read-only bash permits fd short options with attached values", () => {
	for (const command of ["fd -tx", "fd -H -tx", "fd -etxt", "fd -Ex", "fd -Htx"]) {
		assert.equal(readOnlyRefusal(command), undefined, command);
	}
});

test("read-only bash checks command options before dispatch", () => {
	for (const [command, why] of [
		["fd -Hx", /fd/],
		["fd -0X", /fd/],
		["sort --outp=", /sort/],
		["rg --hostname-bin", /hostname/],
	] as const) assert.match(readOnlyRefusal(command) ?? "allowed", why, command);
});

test("read-only bash requires a complete descriptor and refuses ANSI-C quoting", () => {
	assert.equal(readOnlyRefusal("cat a 2>&1"), undefined);
	assert.match(readOnlyRefusal("cat a >&2''") ?? "allowed", /redirection/);
	assert.match(readOnlyRefusal("echo $'\\''") ?? "allowed", /ANSI-C/);
});

test("bash jobs: plain without a muzzle; with one, heavy commands queue and the deadline counts from admission", () => {
	assert.deepEqual(bashJob("make", {}), { command: "make", timeout: undefined });
	assert.deepEqual(bashJob("make", { timeout: 4.2 }), { command: "make", timeout: 5 });
	const job = bashJob("it's heavy", { muzzle: "/opt/m z/muzzle", timeout: 10 });
	assert.equal(job.timeout, 10 + MUZZLE_QUEUE_SECS + 30);
	assert.match(job.command, /^c='it'\\''s heavy'\nm='\/opt\/m z\/muzzle'\n/);
	assert.match(job.command, /exec "\$m" run --rule="\$r" --slots "\$\{BASH_REMATCH\[1\]\}" --timeout 900 --run-timeout 10 -- bash -c "\$c"/);
	// Light: timeout's own process group is killed on the hangup mule kill sends.
	assert.match(job.command, /trap '\[ -n "\$p" \] && kill -KILL -- -"\$p" "\$p" 2>\/dev\/null; exit 129' HUP TERM INT\n  timeout 10 bash -c "\$c" & p=\$!\n  wait "\$p"; exit\nfi\nexec bash -c "\$c"$/);
	const untimed = bashJob("x", { muzzle: "/m" });
	assert.equal(untimed.timeout, undefined);
	assert.doesNotMatch(untimed.command, /run-timeout|command -v timeout/);
});

// The generated script, run by a real bash on a PATH without timeout(1) (stock
// macOS has none). Muzzle widens mule's deadline by 930 s, so without a
// fallback a light command's own timeout silently becomes ~16 minutes.
test("a light command keeps Pi's timeout on a host without timeout(1)", async () => {
	const dir = realpathSync(mkdtempSync(join(tmpdir(), "mule-no-timeout-")));
	try {
		const bin = join(dir, "bin");
		mkdirSync(bin);
		for (const tool of ["bash", "sleep", "touch"]) {
			const found = spawnSync("sh", ["-c", `command -v ${tool}`], { encoding: "utf8" }).stdout.trim();
			symlinkSync(found, join(bin, tool));
		}
		const run = (command: string, timeout: number) => spawnSync("/bin/bash", ["--norc", "--noprofile", "-c", bashJob(command, { muzzle: join(dir, "absent"), timeout }).command], {
			env: { PATH: bin, HOME: dir }, encoding: "utf8", timeout: 20_000, killSignal: "SIGKILL",
		});
		assert.ok(!existsSync(join(bin, "timeout")));

		const fast = run("echo out; echo err >&2; exit 7", 5);
		assert.deepEqual([fast.status, fast.stdout, fast.stderr], [7, "out\n", "err\n"]);

		// A command that ignores the signals timeout(1) would send must still
		// be gone, and its child with it. Neither ends by itself: both wait for
		// a release that comes only once they are seen dead, so a timer that
		// does not fire, or misses one of them, cannot pass.
		const at = (name: string) => join(dir, name);
		const child = `trap '' HUP TERM INT; echo $$ > ${at("child")}; touch ${at("ready")}; until [ -e ${at("release")} ]; do sleep 0.05; done; touch ${at("late")}`;
		const slow = () => {
			const t0 = Date.now();
			const res = run(`trap '' HUP TERM INT; echo $$ > ${at("leader")}; bash -c '${child.replaceAll("'", `'\\''`)}' & wait; touch ${at("late")}`, 1);
			return { res, elapsedMs: Date.now() - t0 };
		};
		let { res: ended, elapsedMs } = slow();
		// On a machine too loaded to start two shells within the deadline, that
		// run timed nothing out.
		for (let i = 0; i < 4 && ended.status === 124 && !existsSync(at("ready")); i++) ({ res: ended, elapsedMs } = slow());
		assert.equal(ended.status, 124, ended.stderr);
		assert.ok(elapsedMs < 5_000, `1s timeout took ${elapsedMs}ms`);
		assert.ok(existsSync(at("ready")), "the command started");
		for (const who of ["leader", "child"]) {
			const pid = readFileSync(at(who), "utf8").trim();
			// A zombie has exited and only waits to be reaped: it runs nothing.
			const runs = () => /^[^Z\s]/.test(spawnSync("ps", ["-o", "stat=", "-p", pid], { encoding: "utf8" }).stdout.trim());
			for (let i = 0; i < 100 && runs(); i++) await delay(50);
			assert.ok(!runs(), `the timed-out command's ${who} (${pid}) runs on`);
		}
		writeFileSync(at("release"), "");
		assert.ok(!existsSync(at("late")), "the timed-out command ran on");
	} finally {
		writeFileSync(join(dir, "release"), ""); // whatever a failed run left
		for (const who of ["leader", "child"]) {
			try {
				const pid = Number(readFileSync(join(dir, who), "utf8").trim());
				if (Number.isInteger(pid) && pid > 1) process.kill(pid, "SIGKILL");
			} catch {}
		}
		rmSync(dir, { recursive: true, force: true, maxRetries: 3 });
	}
});

test("onFinished fires once for a collected job and for a killed one, never for a handback", async () => {
	const finished: string[] = [];
	const done = { async exec() { return "123abc"; }, async poll() { return { state: "done" as const, exitCode: 0, logBytes: 0, drained: true }; },
		async output() { return { data: Buffer.alloc(0) }; }, async kill() { assert.fail("no kill"); } };
	await runJob(done, { command: "c", cwd: "/r", key: "k" }, { onData: () => {}, onFinished: (job) => finished.push(job) });
	assert.deepEqual(finished, ["123abc"]);
	const controller = new AbortController();
	const running = { async exec() { return "def456"; }, async poll() { controller.abort(); return { state: "running" as const }; },
		async output() { assert.fail("no output"); }, async kill() {} };
	await assert.rejects(runJob(running, { command: "c", cwd: "/r", key: "k" }, { signal: controller.signal, onData: () => {}, onFinished: (job) => finished.push(job) }), /aborted/);
	assert.deepEqual(finished, ["123abc", "def456"]);
	const gone = new AbortController();
	const dropped = { async exec() { return "aaaaaa"; }, async poll() { gone.abort(); throw new MasterRequired("x"); },
		async output() { assert.fail("no output"); }, async kill() { assert.fail("no kill"); } };
	await assert.rejects(runJob(dropped, { command: "c", cwd: "/r", key: "k" }, { signal: gone.signal, onData: () => {}, onFinished: (job) => finished.push(job) }), MasterRequired);
	assert.deepEqual(finished, ["123abc", "def456"]);
});

function reattachFixture(t: { after(fn: () => void): void }, mode: string) {
	const dir = mkdtempSync(join(tmpdir(), "mule-reattach-test-"));
	t.after(() => rmSync(dir, { recursive: true, force: true }));
	const bin = join(dir, "mule");
	const calls = join(dir, "calls");
	const release = join(dir, "release");
	writeFileSync(calls, "");
	writeFileSync(bin, `#!${process.execPath}\n` + String.raw`
const { appendFileSync, existsSync } = require("node:fs");
const [verb, , , ...args] = process.argv.slice(3);
const batch = verb === "job-batch" || args[0] === "--batch";
const kind = verb === "job-batch" ? args[0] : verb;
const values = batch ? args.slice(1) : args.slice(0, 1);
appendFileSync(${JSON.stringify(calls)}, [kind, batch ? "batch" : "single", ...values].join(" ") + "\n");
function answer() {
	if (batch) {
		switch (${JSON.stringify(mode)}) {
			case "old":
				console.error(verb === "lookup" ? "unexpected argument '--batch'" : "unrecognized subcommand 'job-batch'");
				process.exit(2);
			case "master": console.error("Open the master"); process.exit(3);
			case "failure": case "abort": console.error("cannot create batch directory"); process.exit(1);
			case "overflow": process.stdout.write("x".repeat(200_000)); return;
		}
	}
	const reply = values.map((value) => {
		if (kind === "lookup") return value === "missing" ? null : value;
		if (kind === "poll") return value === "000002" ? { state: "unknown", reason: "invalid rc" }
			: { state: "done", rc: 7, log_size: 4, drained: true };
		return { data: "dGFpbA==", cappedAt: null };
	});
	if (kind === "tail" && !batch) process.stdout.write("tail");
	else console.log(JSON.stringify(batch ? reply : reply[0]));
}
if (batch && ${JSON.stringify(mode)} === "abort") {
	const timer = setInterval(() => {
		if (!existsSync(${JSON.stringify(release)})) return;
		clearInterval(timer);
		answer();
	}, 10);
} else answer();
`, { mode: 0o700 });
	return { ops: new MuleExecBackend({ bin, host: "fixture" }), calls: () => readFileSync(calls, "utf8").trim().split("\n").filter(Boolean), release: () => writeFileSync(release, "") };
}

for (const mode of ["old", "failure", "overflow"] as const) {
	test(`reattach isolates job reads when a batch fails (${mode})`, async (t) => {
		const { ops, calls } = reattachFixture(t, mode);
		const recovery = ops.reattachJobs(new AbortController().signal);
		assert.deepEqual(await Promise.all([recovery.lookup("000001"), recovery.lookup("missing")]), ["000001", undefined]);
		const [good, corrupt] = await Promise.allSettled([recovery.poll("000001"), recovery.poll("000002")]);
		assert.deepEqual(good, { status: "fulfilled", value: { state: "done", exitCode: 7, logBytes: 4, drained: true } });
		assert.equal(corrupt.status, "rejected");
		assert.match(String(corrupt.reason), /000002 \(unknown\)/);
		if (mode !== "overflow") {
			const tails = await Promise.all([recovery.output("000001"), recovery.output("000002")]);
			assert.deepEqual(tails.map(({ data }) => data.toString()), ["tail", "tail"]);
		}
		for (const kind of mode === "overflow" ? ["lookup", "poll"] : ["lookup", "poll", "tail"]) {
			const reads = calls().filter((call) => call.startsWith(`${kind} `));
			const second = kind === "lookup" ? "missing" : "000002";
			assert.equal(reads[0], `${kind} batch 000001 ${second}`);
			assert.deepEqual(reads.slice(1).sort(), [`${kind} single 000001`, `${kind} single ${second}`].sort());
		}
	});
}

test("reattach splits bursts at the CLI limits and preserves request order", async (t) => {
	const { ops, calls } = reattachFixture(t, "ok");
	const recovery = ops.reattachJobs(new AbortController().signal);
	const ids = Array.from({ length: 66 }, (_, i) => (i + 16).toString(16).padStart(6, "0"));
	assert.deepEqual(await Promise.all(ids.map(recovery.lookup)), ids);
	assert.equal((await Promise.all(ids.slice(0, 34).map(recovery.poll))).length, 34);
	assert.equal((await Promise.all(ids.slice(0, 34).map(recovery.output))).length, 34);
	for (const [kind, limit, count] of [["lookup", 64, 66], ["poll", 32, 34], ["tail", 32, 34]] as const) {
		const reads = calls().filter((call) => call.startsWith(`${kind} `)).sort((a, b) => b.length - a.length);
		assert.deepEqual(reads, [`${kind} batch ${ids.slice(0, limit).join(" ")}`, `${kind} batch ${ids.slice(limit, count).join(" ")}`]);
	}
});

test("reattach hands back a missing master without single reads", async (t) => {
	const { ops, calls } = reattachFixture(t, "master");
	const recovery = ops.reattachJobs(new AbortController().signal);
	await Promise.all(["000001", "000002"].map((id) => assert.rejects(recovery.poll(id), MasterRequired)));
	assert.deepEqual(calls(), ["poll batch 000001 000002"]);
});

test("reattach suppresses single reads when cancelled during a failed batch", { timeout: 10_000 }, async (t) => {
	const { ops, calls, release } = reattachFixture(t, "abort");
	const controller = new AbortController();
	const recovery = ops.reattachJobs(controller.signal);
	const settled = Promise.allSettled([recovery.poll("000001"), recovery.poll("000002")]);
	while (!calls().length) await delay(10, undefined, { signal: t.signal });
	controller.abort();
	release();
	for (const result of await settled) assert.deepEqual(result, { status: "rejected", reason: controller.signal.reason });
	assert.deepEqual(calls(), ["poll batch 000001 000002"]);
});

test("removeDone runs `mule rm --done` in chunks of 12 and ignores malformed ids", async () => {
	const dir = realpathSync(mkdtempSync(join(tmpdir(), "mule-rm-test-")));
	try {
		const bin = join(dir, "mule");
		writeFileSync(bin, `#!/bin/sh\necho "$*" >> ${JSON.stringify(join(dir, "log"))}\n`);
		chmodSync(bin, 0o700);
		const ids = Array.from({ length: 25 }, (_, i) => i.toString(16).padStart(6, "0"));
		await new MuleExecBackend({ bin, host: "h" }).removeDone([...ids, "../etc"]);
		const lines = readFileSync(join(dir, "log"), "utf8").trim().split("\n");
		assert.deepEqual(lines.map((line) => line.split(" ").length - 5), [12, 12, 1]);
		assert.equal(lines[0], `--quiet rm --host h --done ${ids.slice(0, 12).join(" ")}`);
	} finally {
		rmSync(dir, { recursive: true, force: true });
	}
});

test("removeDone detached swallows async spawn errors without crashing", async () => {
	const dir = realpathSync(mkdtempSync(join(tmpdir(), "mule-rm-err-")));
	try {
		const missing = join(dir, "no-such-mule");
		await new MuleExecBackend({ bin: missing, host: "h" }).removeDone(["abcdef"], { detached: true });
		// Give Node's event loop time to deliver ENOENT to the child's error listener.
		await new Promise((resolve) => setTimeout(resolve, 100));
	} finally {
		rmSync(dir, { recursive: true, force: true });
	}
});

test("probe returns root, muzzle and muzzleState; muzzleStatus runs status --json", async () => {
	const dir = realpathSync(mkdtempSync(join(tmpdir(), "mule-probe-test-")));
	try {
		const fakeMuzzle = join(dir, "fake-muzzle");
		writeFileSync(fakeMuzzle, `#!/bin/sh\n[ "$1" = "status" ] && [ "$2" = "--json" ] && echo '{"held":4,"budget":16,"waiting":[{"pid":1}],"slow_waiters":0}'\n`);
		chmodSync(fakeMuzzle, 0o700);
		// Minimal fake `mule exec` that executes the script after `--` locally.
		const fakeMule = join(dir, "mule");
		writeFileSync(fakeMule, `#!/bin/sh
while [ "$#" -gt 0 ]; do
  if [ "$1" = "--" ]; then shift; break; fi
  shift
done
exec sh -c "$1"
`);
		chmodSync(fakeMule, 0o700);
		const backend = new MuleExecBackend({ bin: fakeMule, host: "h" });
		const prevXdg = process.env.XDG_STATE_HOME;
		try {
			process.env.XDG_STATE_HOME = join(dir, "xdg-state");
			const probed = await backend.probe(dir, fakeMuzzle);
			assert.equal(probed.muzzle, fakeMuzzle);
			assert.equal(probed.muzzleState, join(dir, "xdg-state", "muzzle", "state.json"));

			const off = await backend.probe(dir, "off");
			assert.equal(off.muzzle, undefined);
			assert.equal(off.muzzleState, join(dir, "xdg-state", "muzzle", "state.json"));

			const raw = await backend.muzzleStatus(fakeMuzzle);
			assert.deepEqual(JSON.parse(raw), { held: 4, budget: 16, waiting: [{ pid: 1 }], slow_waiters: 0 });
		} finally {
			if (prevXdg === undefined) delete process.env.XDG_STATE_HOME;
			else process.env.XDG_STATE_HOME = prevXdg;
		}
	} finally {
		rmSync(dir, { recursive: true, force: true });
	}
});

/**
 * A mule whose serve reads local files as the real one does and whose exec
 * runs its script here, logging each op and exec to `log`. `mode`: "" has
 * ranges, "old" is one from before them, "gone" loses its master at the first
 * range and "dies" crashes there, "gnu" is an old one on a Mac with GNU stat.
 * `canned`: per request in order, the replies to send; null is the usual one.
 */
async function withServe(mode: "" | "old" | "gone" | "dies" | "gnu", run: (ops: MuleServeBackend, dir: string, log: () => string[]) => Promise<void>, canned: (object | null)[][] = []) {
	const dir = realpathSync(mkdtempSync(join(tmpdir(), "mule-serve-test-")));
	const bin = join(dir, "mule");
	writeFileSync(join(dir, "log"), "");
	writeFileSync(bin, `#!/usr/bin/env node
const { appendFileSync, lstatSync, readFileSync, writeFileSync } = require("node:fs");
const { spawnSync } = require("node:child_process");
const log = (line) => appendFileSync(${JSON.stringify(join(dir, "log"))}, line + "\\n");
const canned = ${JSON.stringify(canned)};
const mode = ${JSON.stringify(mode)}, CAP = 1 << 20, argv = process.argv.slice(2);
if (argv[1] === "exec") {
	log("exec");
	process.exit(spawnSync("sh", ["-c", argv.at(-1)], { stdio: ["ignore", "inherit", "inherit"] }).status);
}
const send = (reply) => process.stdout.write(JSON.stringify({ rc: 0, stdout_b64: "", stderr: "", truncated: false, cancelled: false, ...reply }) + "\\n");
require("node:readline").createInterface({ input: process.stdin }).on("line", (line) => {
	const { op, id, path, offset, max_bytes, data_b64 } = JSON.parse(line);
	const ranged = offset !== undefined || max_bytes !== undefined;
	log(op + (ranged ? " " + offset + "+" + max_bytes : ""));
	const replies = canned.shift() ?? [null];
	for (const reply of replies) if (reply) send({ id, ...reply });
	if (!replies.includes(null)) return;
	if (ranged && mode === "old") return send({ id: 0, rc: -1, kind: "bad_request", error: "bad request: unknown field \`offset\`" });
	if (ranged && mode === "gone") {
		send({ id, rc: -1, kind: "master_gone", error: "no control master" });
		process.stderr.write("open it: ssh -MNf h\\n");
		return void setTimeout(() => process.exit(3), 20);
	}
	if (ranged && mode === "dies") process.exit(1);
	if (op === "stat" && mode === "gnu") return send({ id, rc: 1, stderr: "stat: cannot read file system information for '%z %m %Xp': No such file or directory\\n" });
	try {
		if (op === "write") return writeFileSync(path, Buffer.from(data_b64, "base64")), send({ id });
		if (op === "stat") return send({ id, stdout_b64: Buffer.from("1 1 " + lstatSync(path).mode.toString(16) + "\\n").toString("base64") });
		const data = readFileSync(path), from = offset ?? 0, max = max_bytes ?? CAP;
		const cut = data.length > from + max;
		send({ id, stdout_b64: data.subarray(from, from + max).toString("base64"),
			...(ranged ? { eof: !cut } : cut ? { truncated: true, kind: "output_limit", error: "cut" } : {}) });
	} catch (error) { send({ id, rc: 1, stderr: "head: " + path + ": " + (({ ENOENT: "No such file or directory", ENOTDIR: "Not a directory" }[error.code] ?? error.code)) }); }
});
`);
	chmodSync(bin, 0o700);
	const ops = new MuleServeBackend({ bin, host: "h" });
	try {
		await run(ops, dir, () => readFileSync(join(dir, "log"), "utf8").split("\n").filter(Boolean));
	} finally {
		ops.close();
		rmSync(dir, { recursive: true, force: true });
	}
}

const MB = 1024 * 1024;
const binary = (size: number) => Buffer.from(Uint8Array.from({ length: size }, (_, i) => (i % 257) ^ (i >> 16)));

test("a 1 MiB write creates missing parents once and sends the payload through serve", async () => {
	await withServe("", async (ops, dir, log) => {
		const path = join(dir, "a ' $literal\n", "nested", "file");
		const data = binary(MB);
		await ops.write(path, data);
		assert.deepEqual(readFileSync(path), data);
		assert.deepEqual(log(), ["stat", "stat", "exec", "write"]);
	});
});

test("a write with an existing parent needs only the preflight and serve write", async () => {
	await withServe("", async (ops, dir, log) => {
		const path = join(dir, "file");
		await ops.write(path, Buffer.from("new"));
		assert.equal(readFileSync(path, "utf8"), "new");
		assert.deepEqual(log(), ["stat", "stat", "write"]);
	});
});

test("an ENOTDIR parent retains the exec error", async () => {
	await withServe("", async (ops, dir, log) => {
		const file = join(dir, "file");
		writeFileSync(file, "unchanged");
		const path = join(file, "nested/file");
		await assert.rejects(ops.write(path, binary(MB)), /mule exec failed.*Not a directory/s);
		assert.equal(readFileSync(file, "utf8"), "unchanged");
		assert.deepEqual(log(), ["stat", "stat", "exec"]);
	});
});

test("write preflight preserves permission errors and serve reports read-only filesystems", async () => {
	await withServe("", async (ops, dir, log) => {
		await assert.rejects(ops.write(join(dir, "file"), Buffer.from("x")), /Cannot stat remote path: .*Permission denied/s);
		assert.deepEqual(log(), ["stat", "stat"]);
	}, [[null], [{ rc: 1, stderr: "stat: Permission denied\n" }]]);
	await withServe("", async (ops, dir, log) => {
		await assert.rejects(ops.write(join(dir, "file"), Buffer.from("x")), /Cannot write remote file: .*Read-only file system/s);
		assert.deepEqual(log(), ["stat", "stat", "write"]);
	}, [[null], [null], [{ rc: 1, stderr: "mktemp: Read-only file system\n" }]]);
});

test("symlink destinations and missing parents behind symlinks keep exec semantics", async () => {
	await withServe("", async (ops, dir, log) => {
		const original = join(dir, "target");
		writeFileSync(original, "old");
		const link = join(dir, "link");
		symlinkSync("target", link);
		await ops.write(link, Buffer.from("new"));
		assert.equal(readFileSync(original, "utf8"), "new");
		assert.equal(realpathSync(link), original);
		assert.deepEqual(log(), ["stat", "stat", "exec"]);

		const referent = join(dir, "referent");
		mkdirSync(referent);
		const through = join(dir, "through");
		symlinkSync(referent, through);
		await ops.write(join(through, "nested/file"), Buffer.from("legacy"));
		assert.equal(readFileSync(join(referent, "nested/file"), "utf8"), "legacy");
		assert.deepEqual(log().slice(3), ["stat", "stat", "exec", "exec"]);
	});
});

test("a file past serve's cap is read in 1 MiB ranges, never over exec", async () => {
	await withServe("", async (ops, dir, log) => {
		let calls = 0;
		for (const [size, ranges] of [[0, 0], [5, 0], [MB, 0], [MB + 1, 1], [2 * MB, 1], [4 * MB, 3]]) {
			const path = join(dir, String(size));
			const want = binary(size);
			writeFileSync(path, want);
			assert.ok((await ops.read(path))?.equals(want), `${size} bytes`);
			const sent = log().slice(calls);
			calls += sent.length;
			assert.deepEqual(sent, ["read", ...Array.from({ length: ranges }, (_, i) => `read ${(i + 1) * MB}+${MB}`)], `${size} bytes`);
		}
		assert.equal(await ops.read(join(dir, "none")), undefined);
		writeFileSync(join(dir, "over"), binary(4 * MB + 1));
		await assert.rejects(ops.read(join(dir, "over")), /exceeds 4194304 bytes/);
		assert.ok(!log().includes("exec"));
	});
});

test("an older serve that refuses ranges is read over exec, and asked only once", { timeout: 30_000 }, async () => {
	await withServe("old", async (ops, dir, log) => {
		const want = binary(MB + 1);
		writeFileSync(join(dir, "big"), want);
		writeFileSync(join(dir, "small"), "small");
		// Its refusal names no id: every range in flight must still end.
		const [a, b, small] = await Promise.all([ops.read(join(dir, "big")), ops.read(join(dir, "big")), ops.read(join(dir, "small"))]);
		assert.ok(a?.equals(want) && b?.equals(want));
		assert.equal(small?.toString(), "small");
		const refused = log().filter((line) => line.startsWith("read ")).length;
		assert.ok(refused >= 1 && refused <= 2, `${refused}`);
		assert.ok((await ops.read(join(dir, "big")))?.equals(want));
		assert.equal(log().filter((line) => line.startsWith("read ")).length, refused);
	});
});

test("a connection lost between ranges fails the read, whole or not at all", async () => {
	for (const [mode, why] of [["gone", MasterRequired], ["dies", /serve exited \(1\)/]] as const) {
		await withServe(mode, async (ops, dir, log) => {
			writeFileSync(join(dir, "big"), binary(2 * MB));
			await assert.rejects(ops.read(join(dir, "big")), why);
			assert.deepEqual(log(), ["read", `read ${MB}+${MB}`], "no retry, no exec");
		});
	}
	await withServe("", async (ops, dir) => {
		writeFileSync(join(dir, "big"), binary(3 * MB));
		const controller = new AbortController();
		const read = ops.read(join(dir, "big"), controller.signal);
		controller.abort();
		await assert.rejects(read, /aborted/);
	});
});

test("write preflight falls back when stat cannot inspect a file", async () => {
	await withServe("gnu", async (ops, dir, log) => {
		const file = join(dir, "file");
		writeFileSync(file, "old");
		await ops.write(file, Buffer.from("new"));
		assert.equal(readFileSync(file, "utf8"), "new");
		assert.ok(!log().includes("write"), "left to exec, which needs no stat");
	});
	await withServe("", async (ops, dir, log) => {
		const file = join(dir, "file");
		writeFileSync(file, "old");
		await ops.write(file, Buffer.from("new"));
		assert.deepEqual(log(), ["stat", "stat", "write"]);
	});
});

test("a path that holds the words for a missing file is not one", async () => {
	const denied = (tool: string, path: string) => [{ rc: 1, stderr: `${tool}: ${path}: Permission denied\n` }];
	const paths = ["/r/No such file or directory", "/r/x: No such file or directory", "/r/x: Not a directory\ny", "/r/'%z %m %Xp': No such file or directory"];
	for (const path of paths) {
		await withServe("", async (ops, _dir, log) => {
			await assert.rejects(ops.read(path), /Cannot read remote file.*Permission denied/s);
			await assert.rejects(ops.write(path, Buffer.from("x")), /Cannot stat remote path.*Permission denied/s);
			assert.equal(await ops.read(path), undefined);
			assert.deepEqual(log(), ["read", "stat", "stat", "read"]);
		}, [denied("head", path), denied("stat", path), [null],
			[{ rc: 1, stderr: `head: cannot open '${path}' for reading: No such file or directory\n` }]]);
	}
});

test("only a refusal that names a range's field turns ranges off", async () => {
	const refusal = (error: string) => ({ id: 0, rc: -1, kind: "bad_request", error });
	for (const error of ["bad request: expected value at line 1 column 1", "bad request: unknown field `foo`, expected one of `id`, `path`, `offset`, `max_bytes`"]) {
		await withServe("", async (ops, dir, log) => {
			const want = binary(2 * MB + 1);
			writeFileSync(join(dir, "big"), want);
			assert.ok((await ops.read(join(dir, "big")))?.equals(want));
			assert.deepEqual(log(), ["read", `read ${MB}+${MB}`, `read ${2 * MB}+${MB}`]);
		}, [[null], [refusal(error), null]]);
	}
	await withServe("", async (ops, dir, log) => {
		const want = binary(MB + 1);
		writeFileSync(join(dir, "big"), want);
		assert.ok((await ops.read(join(dir, "big")))?.equals(want));
		assert.ok(log().includes("exec"));
	}, [[null], [refusal("bad request: unknown field `max_bytes`, expected `id` or `path`")]]);
});

test("a file cut short between ranges is read afresh", async () => {
	const full = { stdout_b64: binary(MB).toString("base64") };
	const cut = { ...full, truncated: true, kind: "output_limit", error: "cut" };
	const end = { stdout_b64: "", eof: true };
	for (const canned of [[[cut], [end]], [[cut], [{ ...full, eof: false }], [end]]]) {
		await withServe("", async (ops, dir, log) => {
			writeFileSync(join(dir, "big"), "short now");
			assert.equal((await ops.read(join(dir, "big")))?.toString(), "short now");
			assert.equal(log().filter((line) => line !== "exec").length, canned.length);
			assert.ok(log().includes("exec"));
		}, canned);
	}
});

test("a final range is held to the caps and must be whole", async () => {
	const full = { stdout_b64: binary(MB).toString("base64") };
	const cut = { ...full, truncated: true, kind: "output_limit", error: "cut" };
	const over = { stdout_b64: binary(MB + 1).toString("base64"), eof: true };
	for (const [canned, why] of [
		[[[cut], [over]], /Incomplete remote read/],
		[[[cut], [{ stdout_b64: "eA==", eof: true, truncated: true }]], /Incomplete remote read/],
	] as const) {
		await withServe("", async (ops) => { await assert.rejects(ops.read("/r/big"), why); }, canned.map((replies) => [...replies]));
	}
});
