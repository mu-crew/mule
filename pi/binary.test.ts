import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, realpathSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { muleBinary } from "./binary.ts";

test("nix layout resolves $out/bin/mule without npm platform package", () => {
	const out = realpathSync(mkdtempSync(join(tmpdir(), "mule-nix-")));
	mkdirSync(join(out, "bin"));
	writeFileSync(join(out, "bin/mule"), "");
	const ext = join(out, "share/pi/mule/pi");
	mkdirSync(ext, { recursive: true });
	const name = "@mu-crew/mule";
	writeFileSync(join(out, "share/pi/mule/package.json"), JSON.stringify({ name, optionalDependencies: { [`${name}-${process.platform}-${process.arch}`]: "1" } }));
	assert.equal(muleBinary(ext), join(out, "bin/mule"));
});
