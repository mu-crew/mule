import { existsSync, readFileSync, realpathSync } from "node:fs";
import { createRequire } from "node:module";
import { isAbsolute, join } from "node:path";

// The mule this extension ships with, never one found on PATH: an explicit
// absolute MULE_PI_BIN, else (Nix) $out/bin/mule, else the platform package beside the npm package,
// else (a checkout) its own debug build.
export function muleBinary(extensionDir: string, override?: string) {
	if (override !== undefined) {
		if (!isAbsolute(override)) throw new Error("MULE_PI_BIN must be an absolute path");
		return override;
	}
	const manifest = join(extensionDir, "../package.json");
	if (!existsSync(manifest)) return join(extensionDir, "../target/debug/mule");
	const pkg = JSON.parse(readFileSync(manifest, "utf8"));
	// Nix layout: $out/share/pi/mule/{package.json,pi}, native binary at $out/bin/mule.
	// The manifest still lists optionalDependencies there, so key on the layout.
	const root = realpathSync(join(extensionDir, ".."));
	if (root.endsWith(join("share", "pi", "mule"))) {
		const nix = join(root, "../../../bin/mule");
		if (existsSync(nix)) return nix;
	}
	const platform = `${pkg.name}-${process.platform}-${process.arch}`;
	if (!Object.hasOwn(pkg.optionalDependencies ?? {}, platform)) throw new Error(`mule has no package for ${process.platform}-${process.arch}`);
	try {
		return createRequire(manifest).resolve(`${platform}/bin/mule`);
	} catch {
		throw new Error(`mule could not find ${platform}; reinstall ${pkg.name}`);
	}
}
