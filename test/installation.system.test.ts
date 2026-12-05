import { execFileSync } from "node:child_process";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { afterEach, expect, test } from "vitest";
import { readText, temporaryDirectories } from "./filesystem.ts";

const directories = temporaryDirectories("pi-install-system-");
afterEach(directories.dispose);

test.skipIf(process.platform !== "linux").each(["mirror", "source", "descendant", "foreign"])(
	"verifies the working snapshot without resetting user checkouts (%s)",
	async (mode) => {
		const root = await directories.create();
		const repo = path.join(root, "source");
		const bin = path.join(root, "bin");
		const work = path.join(root, "verification");
		await Promise.all(["scripts", "src", "test"].map((name) => mkdir(path.join(repo, name), { recursive: true })));
		await mkdir(bin);
		await writeFile(path.join(repo, "package.json"), JSON.stringify({
			name: "installation-fixture",
			scripts: { prepare: "node build.mjs", build: "node build.mjs" },
		}));
		execFileSync("npm", ["install", "--package-lock-only", "--ignore-scripts", "--offline", "--no-audit", "--no-fund"], { cwd: repo });
		await writeFile(path.join(repo, "build.mjs"), `
			import { mkdirSync, copyFileSync } from "node:fs";
			mkdirSync("node_modules/vitest", { recursive: true });
			copyFileSync("test/runner.mjs", "node_modules/vitest/vitest.mjs");
			copyFileSync("tracked", "built");
		`);
		await writeFile(path.join(repo, "src/setup-linux-process-backend.mjs"), "");
		await writeFile(path.join(repo, "test/execution-domain-quota.mjs"), `
			import assert from "node:assert/strict";
			import { copyFileSync, realpathSync } from "node:fs";
			import path from "node:path";
			const [action, directory] = process.argv.slice(2);
			assert.equal(realpathSync(process.argv[1]), path.join(process.cwd(), "test/execution-domain-quota.mjs"));
			const domain = path.join(path.dirname(process.env.PI_SPEC_HELD_EXEC), "pi-speculative-domain");
			const limited = path.join(directory, "collector");
			if (action === "calibrate") {
				assert.equal(process.env.TEST_COLLECTOR, domain);
				copyFileSync(domain, limited);
			} else {
				assert.equal(action, "verify");
				assert.equal(process.env.TEST_COLLECTOR, limited);
			}
			console.log("verified-" + action);
		`);
		await writeFile(path.join(repo, "test/runner.mjs"), `
			import assert from "node:assert/strict";
			import { execFileSync } from "node:child_process";
			import { readFileSync } from "node:fs";
			import path from "node:path";
			const helper = process.env.PI_SPEC_HELD_EXEC;
			assert.equal(process.argv[2], "--run");
			assert.equal(process.env.HOME, path.resolve(path.dirname(helper), "../.."));
			assert.equal(process.env.TEST_COLLECTOR, path.join(path.dirname(helper), "pi-speculative-domain"));
			assert.equal(execFileSync("sh", ["-c", "command -v fusermount3"], {encoding: "utf8"}).trim(), path.join(path.dirname(helper), "fusermount3"));
			assert.equal(process.env.PI_SPEC_HELD_EXEC_OBSERVER, helper + ".observer");
			assert.equal(readFileSync("built", "utf8"), readFileSync("tracked", "utf8"));
			console.log("verified-helpers");
		`);
		await writeFile(path.join(bin, "sudo"), '#!/bin/sh\nset -eu\n[ "$1" = -- ]\nshift\nexec env -i "$@"\n', {
			mode: 0o755,
		});
		const helpers = path.join(work, "home/.local/bin");
		await mkdir(helpers, { recursive: true });
		await writeFile(path.join(helpers, "fusermount3"), "#!/bin/sh\nexit 0\n", {
			mode: 0o755,
		});
		await writeFile(
			path.join(helpers, "pi-speculative-domain"),
			'#!/bin/sh\nset -eu\n[ "$1" = --user ]\n[ "$2" = "$(id -u)" ]\nshift 2\nexport TEST_COLLECTOR="$0"\necho verified-user\nexec "$@"\n',
			{ mode: 0o755 },
		);
		const git = (...args: string[]) =>
			execFileSync("git", ["-C", repo, ...args], {
				encoding: "utf8",
				stdio: ["ignore", "pipe", "pipe"],
			});
		await writeFile(
			path.join(repo, "scripts", "wsl-verify.sh"),
			await readFile(fileURLToPath(new URL("../scripts/wsl-verify.sh", import.meta.url))),
		);
		await writeFile(path.join(repo, "tracked"), "base");
		git("init", "--quiet");
		git("add", ".");
		git("-c", "user.name=Test", "-c", "user.email=test@localhost", "commit", "--quiet", "-m", "fixture");
		await writeFile(path.join(repo, "tracked"), "modified");
		const added = "new file\nwith spaces";
		await writeFile(path.join(repo, added), "new source");
		const checkout =
			mode === "source"
				? repo
				: mode === "descendant"
					? path.join(repo, "child")
					: path.join(work, "checkout");
		if (mode === "foreign") {
			await mkdir(checkout, { recursive: true });
			execFileSync("git", ["init", "--quiet", checkout]);
			await writeFile(path.join(checkout, "user-file"), "keep");
		}
		const before = git("status", "--porcelain");
		const run = () =>
			execFileSync("bash", [path.join(repo, "scripts", "wsl-verify.sh")], {
				encoding: "utf8",
				stdio: ["ignore", "pipe", "pipe"],
				env: {
					...process.env,
					PATH: `${bin}:${process.env.PATH}`,
					PI_SPEC_WSL_WORK: work,
					PI_SPEC_WSL_CHECKOUT: checkout,
					PI_SPEC_HELD_EXEC_OBSERVER: path.join(helpers, "pi-speculative-held-exec.observer"),
				},
				timeout: 30_000,
			});
		if (mode === "mirror") {
			const stages = "verified-user\nverified-calibrate\nverified-user\nverified-verify\nverified-user\nverified-helpers";
			expect(run()).toContain(stages);
			await writeFile(path.join(repo, "tracked"), "updated build");
			expect(run()).toContain(stages);
			expect(await readText(checkout, "built")).toBe("updated build");
			expect(await readText(checkout, "tracked")).toBe("updated build");
			expect(await readText(checkout, added)).toBe("new source");
		} else {
			expect(run).toThrow();
			if (mode === "foreign") expect(await readText(checkout, "user-file")).toBe("keep");
		}
		expect(git("status", "--porcelain")).toBe(before);
		expect(await readText(repo, "tracked")).toBe(mode === "mirror" ? "updated build" : "modified");
		expect(await readText(repo, added)).toBe("new source");
	},
);
