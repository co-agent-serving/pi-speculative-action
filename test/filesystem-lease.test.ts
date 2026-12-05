import { afterAll, expect, test, vi } from "vitest";
import { link, lstat, mkdir, readFile, readdir, rename, writeFile } from "node:fs/promises";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { fileURLToPath } from "node:url";
import path from "node:path";
import { PI_ACTION_SEMANTICS } from "../src/action-semantics.ts";
import { WorkspaceSandboxService } from "../src/workspace-sandbox.ts";
import { ResourceVersionManager } from "../src/resource-version.ts";
import { disposable, gated, onExit } from "./async.ts";
import { temporaryDirectories, readText } from "./filesystem.ts";
import { createReadTool, createWriteTool, createEditTool } from "@earendil-works/pi-coding-agent";
import { SpeculativeConfiguration } from "../src/config-schema.ts";
import { windowsFilesystem } from "../src/windows-filesystem.ts";
import { systemHost } from "./agent-system-fixture.ts";

const directories = temporaryDirectories("pi-object-lease-");
afterAll(() => directories.dispose());
const output = { result: { content: [], details: {} }, isError: false };

test.skipIf(process.platform !== "win32").for(["missing", "store-stub"])(
	"ordinary file tools remain usable when the Windows lease interpreter is %s",
	async (mode) => {
		const cwd = await directories.create();
		const starts = path.join(cwd, "starts");
		const configuration = new SpeculativeConfiguration({
			filesystem: {
				windowsObjectLeaseCommand:
					mode === "missing"
						? [path.join(cwd, "missing-python.exe")]
						: [
								process.execPath,
								"-e",
								"require('node:fs').appendFileSync(process.argv[1], 'start\\n'); process.exit(9009)",
								"--",
								starts,
							],
				objectLeaseStartupTimeoutMs: 300,
				objectLeaseRetryMs: 30000,
			},
		});
		await using service = disposable(configuration.run(() => new WorkspaceSandboxService()));
		const world = service.createExecutionWorld({ inPlaceMutations: false });
		await using host = disposable(systemHost(cwd, [createReadTool(cwd), createWriteTool(cwd), createEditTool(cwd)], {
			configuration,
			executionWorlds: [world],
		}));
		await writeFile(path.join(cwd, "input.txt"), "base");
		await host.start();
		let failures = 0;
		for (const [tool, args, expected] of [
			["write", { path: "input.txt", content: "changed" }, "changed"],
			["edit", { path: "input.txt", edits: [{ oldText: "changed", newText: "final" }] }, "final"],
		] as const) {
			await host.preview(tool, args);
			await expect
				.poll(
					() =>
						host.events.filter((event) => event.type === "candidate" && event.state.status === "failed")
							.length,
				)
				.toBe(++failures);
			await host.execute(tool, args);
			expect(await readText(cwd, "input.txt")).toBe(expected);
			const read = await host.execute("read", { path: "input.txt" });
			expect(JSON.stringify(read.content)).toContain(expected);
		}
		if (mode === "store-stub") expect(await readText(starts)).toBe("start\n");
		expect(windowsFilesystem().processIDs()).toEqual([]);
	},
);

test.for(["fresh", "stale", "closing", "alias", "alias-stale", "binary"])(
	"transfers workspace inputs through their owner (%s)",
	async (mode) => {
		const root = await directories.create();
		await using service = disposable(new WorkspaceSandboxService());
		const target = path.join(root, "input");
		const validation = gated();
		let validated = false, disposed = 0;
		const before = Buffer.from(mode === "binary" ? [0, 1, 255] : "before");
		const after = Buffer.from(mode === "binary" ? [0, 2, 254] : "after");
		await writeFile(target, before);
		if (mode.startsWith("alias")) await link(target, path.join(root, "alias"));
		const snapshot = await service.capture({
			cwd: root,
			driver: "in_memory",
			execute: async (workspace) => {
				await writeFile(path.join(workspace.sandboxRoot, "input"), after);
				return output;
			},
		});
		const action = PI_ACTION_SEMANTICS.buildKey("write", { path: "input", content: "after" }, root, "input-transfer")!;
		const branch = service.branch(
			{ cwd: root, action },
			{
				...snapshot,
				dispose: async () => {
					disposed++;
					await snapshot.dispose?.();
				},
			},
		);
		const validate = ResourceVersionManager.prototype.validate;
		const spy =
			mode === "closing"
				? vi.spyOn(ResourceVersionManager.prototype, "validate").mockImplementation(async function (
						this: ResourceVersionManager,
						token,
					) {
						await validation.wait();
						const verdict = await validate.call(this, token);
						validated = true;
						return verdict;
					})
				: undefined;
		let inputs: Awaited<ReturnType<NonNullable<typeof branch.takeReadInputs>>>;
		try {
			if (mode.endsWith("stale"))
				await writeFile(mode === "alias-stale" ? path.join(root, "alias") : target, "changed");
			const reading = branch.takeReadInputs!(1024 * 1024);
			if (mode === "closing") {
				await validation.entered;
				const closing = Promise.resolve(branch.dispose()).then(() => expect(validated).toBe(true));
				expect(disposed).toBe(0);
				validation.release();
				await closing;
			}
			inputs = await reading;
			expect(!!inputs).toBe(!mode.endsWith("stale") && mode !== "closing");
			if (inputs) {
				expect((await inputs.validate!()).status).toBe("valid");
				await branch.commit();
				expect(await readFile(target)).toEqual(after);
				const committed = await branch.takeCommittedInputs!(1024 * 1024);
				try {
					expect(committed).toBeDefined();
					expect((await committed!.validate!()).status).toBe("valid");
				} finally {
					await committed?.dispose();
				}
			}
			expect(await branch.takeReadInputs!(1024 * 1024)).toBeUndefined();
		} finally {
			validation.release();
			spy?.mockRestore();
			await inputs?.dispose();
			await branch.dispose();
			await branch.dispose();
		}
		expect(disposed).toBe(1);
	},
);

test.for(["in_memory", "checkpoint", "git"] as const)(
	"adopts a renamed private directory and preserves its hardlinks (%s)",
	async mode => {
		const root = await directories.create();
		await using service = disposable(new WorkspaceSandboxService());
		const options = mode === "git" ? { driver: "git", gitBinary: "not-installed" } as const : { driver: "in_memory" } as const;
		if (mode === "git") expect(await service.qualify(options)).toEqual(await service.qualify({ driver: "in_memory" }));
		await mkdir(path.join(root, "directory"));
		await writeFile(path.join(root, "directory/input"), "base");
		await link(path.join(root, "directory/input"), path.join(root, "alias"));
		const action = PI_ACTION_SEMANTICS.buildKey("write", { path: "moved/input", content: "changed" }, root, "lease")!;
		const capture = (apply: (dir: string) => Promise<void>, base?: Parameters<typeof service.capture>[1]) =>
			service.capture({ cwd: root, ...options, execute: async ({ sandboxRoot }) => {
				await apply(sandboxRoot);
				return output;
			} }, base);
		await using branch = disposable(service.branch({ cwd: root, action }, await capture(async dir => {
			await rename(path.join(dir, "directory"), path.join(dir, "moved"));
			await writeFile(path.join(dir, "moved/input"), "changed");
		})));
		expect(await readText(root, "directory/input")).toBe("base");
		expect(await readdir(root)).not.toContain("moved");
		const successor = mode === "checkpoint" ? await capture(async dir => {
			expect(await readText(dir, "moved/input")).toBe("changed");
			await writeFile(path.join(dir, "moved/input"), "successor");
		}, service.checkpoint(branch.checkpoint, root)) : undefined;
		await using _successor = onExit(async () => { await successor?.dispose?.(); });
		await branch.commit();
		await branch.commit();
		for (const name of ["moved/input", "alias"]) expect(await readText(root, name)).toBe("changed");
		const identity = async (name: string) => (await lstat(path.join(root, name), { bigint: true })).ino;
		expect(await identity("moved/input")).toBe(await identity("alias"));
		if (successor) {
			await service.commitDelta(successor);
			expect(await readText(root, "alias")).toBe("successor");
		}
	},
);

test.skipIf(process.platform !== "win32")(
	"qualifies Windows file-ID leases, hardlink capacity and owner cleanup",
	{ timeout: 90_000 },
	async () => {
		const { stdout } = await promisify(execFile)(process.execPath, [
			"--expose-gc",
			fileURLToPath(new URL("./windows-filesystem.fixture.mjs", import.meta.url)),
		]);
		const result = JSON.parse(stdout);
		expect(result.results).toHaveLength(13);
		expect(
			result.results.every((entry: { status: string }) => entry.status === "passed"),
			stdout,
		).toBe(true);
		expect(result.cleaned).toBe(true);
		expect(result.liveLeases).toBe(0);
		expect(result.processes).toEqual([]);
	},
);

test("a sandbox closes all seven pinned files and removes its private tree after one close fails", async () => {
	const fsEvidence = await import("../src/filesystem-evidence.ts");
	const pin = fsEvidence.pinFilesystemObject;
	const closed: string[] = [];
	const pins = vi.spyOn(fsEvidence, "pinFilesystemObject").mockImplementation(async (file) => {
		const lease = await pin(file);
		return { ...lease, close: async () => {
			await lease.close();
			closed.push(path.basename(file));
			if (closed.length === 1) throw new Error("first lease close failed");
		} };
	});
	const cwd = await directories.create();
	const files = Array.from({ length: 7 }, (_, i) => String(i));
	const config = new SpeculativeConfiguration({ filesystem: { concurrency: 1 } });
	const sandbox = config.run(() => new WorkspaceSandboxService());
	let privateRoot: string | undefined;
	try {
		await Promise.all(files.map((name) => writeFile(path.join(cwd, name), name)));
		await expect(sandbox.withWorkspace(cwd, async (workspace) => {
			privateRoot = workspace.sandboxRoot;
			expect((await readdir(privateRoot)).sort()).toEqual(files);
		})).rejects.toMatchObject({ disposition: "poisoned", message: "first lease close failed" });
		expect(closed.sort()).toEqual(files);
		await expect(lstat(privateRoot!)).rejects.toMatchObject({ code: "ENOENT" });
		expect((await readdir(cwd)).sort()).toEqual(files);
	} finally {
		pins.mockRestore();
		await sandbox.dispose();
	}
});
