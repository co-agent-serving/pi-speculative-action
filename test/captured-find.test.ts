import { disposable } from "./async.ts";
import { access, mkdir, symlink, unlink, writeFile } from "node:fs/promises";
import path from "node:path";
import { afterEach, expect, test, vi } from "vitest";
import { PI_ACTION_SEMANTICS } from "../src/action-semantics.ts";
import { evaluateResourceQuery, resourceSnapshotBranch } from "../src/agent-execution-world.ts";
import { resolveSpeculativeConfig, withSpeculativeConfig } from "../src/config-schema.ts";
import { createClosedSearchProfile } from "../src/pi-tool-invocation.ts";
import { captureResourceVersion, ResourceVersionManager, type ResourceVersionToken } from "../src/resource-version.ts";
import { TaskTimeline, TimelineInterval } from "../src/task-timing.ts";
import { temporaryDirectories } from "./filesystem.ts";

const directories = temporaryDirectories("pi-captured-find-");
afterEach(directories.dispose);

async function preparedSearch(cwd: string, tool: "find" | "grep", maxMiB = 8, retainFailures = false) {
	const profile = await createClosedSearchProfile(cwd);
	const invocation = profile.invocations.get(tool)!;
	const sources: object[] = [];
	const versions: ResourceVersionToken[] = [];
	let walks = 0;
	return {
		get walks() { return walks; },
		async run(pattern: string, limit?: number) {
			const signal = AbortSignal.timeout(30_000);
			const request = { callID: tool, args: { pattern, limit }, signal };
			const before = walks;
			const issued = performance.now();
			const run = await TimelineInterval.measure(() => evaluateResourceQuery(
				undefined, { signal, inputs: () => sources, onInputSource: (source) => sources.push(source) },
				path.parse(cwd).root, (view) => invocation.filesystem!({
					...view,
					prepare: (binding, key, build, use, hint, active) => view.prepare(binding, key, (inputs, s) => {
						if (hint === cwd) walks++;
						return build(inputs, s);
					}, use, hint, active),
				}, request), PI_ACTION_SEMANTICS, maxMiB * 1024 * 1024, true, "output",
				retainFailures ? (owned) => { versions.push(...owned); return true; } : undefined,
			));
			const { output, versions: sealed } = run.output!;
			if (!retainFailures) versions.push(...sealed);
			expect(output).toEqual(await invocation.authoritative!(request));
			return { walks: walks - before, result: output.result.content, timing: new TaskTimeline(0).recordTool(run.computation, issued) };
		},
		async [Symbol.asyncDispose]() {
			try { await Promise.all(versions.map((token) => token.release())); }
			finally { await profile.dispose(); }
		},
	};
}

test("different grep expressions consume the same proven selection and recheck names and ignore files", async () => {
	const root = await directories.create();
	const physical = path.join(root, "workspace");
	const cwd = path.join(root, "alias");
	await mkdir(physical);
	await symlink(physical, cwd, process.platform === "win32" ? "junction" : "dir");
	await mkdir(path.join(cwd, ".git"));
	await writeFile(path.join(cwd, ".gitignore"), "hidden.txt\n");
	await writeFile(path.join(cwd, "a.txt"), "first\nsecond\n");
	await writeFile(path.join(cwd, "hidden.txt"), "second\n");
	await using prepared = await preparedSearch(cwd, "grep", 16);
	const search = prepared.run;
	expect((await search("first")).walks).toBe(1);
	const next = await search("second");
	expect(next.walks).toBe(0);
	expect(next.timing.hiddenComputeMs).toBeGreaterThan(0);
	expect(next.result[0]).toMatchObject({ text: "a.txt:2: second" });
	await writeFile(path.join(cwd, "b.txt"), "second\n");
	const added = await search("second");
	expect(added.walks).toBe(1);
	expect(added.result[0]).toMatchObject({ text: expect.stringContaining("b.txt:1: second") });
	await writeFile(path.join(cwd, ".gitignore"), "a.txt\n");
	const changed = await search("second");
	expect(changed.walks).toBe(1);
	expect(changed.result[0]).toMatchObject({ text: expect.stringContaining("hidden.txt:1: second") });
	await withSpeculativeConfig(resolveSpeculativeConfig({ search: { maxInputBytes: 18 } }), async () => {
		expect((await search("^sec", 1)).walks).toBe(1);
		await expect(search("second", 2)).rejects.toMatchObject({ code: "ERR_RESOURCE_BUDGET" });
	});
	await unlink(path.join(cwd, "hidden.txt"));
	const removed = await search("second");
	expect(removed.walks).toBe(1);
	expect(removed.result[0]).toMatchObject({ text: "b.txt:1: second" });
});

test("large live searches skip evidence collection and preserve the native Actor result", async () => {
	const cwd = await directories.create();
	await mkdir(path.join(cwd, ".git"));
	await mkdir(path.join(cwd, "ignored"));
	await writeFile(path.join(cwd, ".gitignore"), "ignored/\n");
	for (const name of ["a", "b", ...Array.from({ length: 8 }, (_, i) => `ignored/${i}`)])
		await writeFile(path.join(cwd, name), "match\n");
	await withSpeculativeConfig(resolveSpeculativeConfig({ search: { maxDirectoryEntries: 4 } }), async () => {
		await using profile = disposable(await createClosedSearchProfile(cwd));
		const grep = profile.invocations.get("grep")!;
		const request = { callID: "large", args: { pattern: "match" }, signal: AbortSignal.timeout(10000) };
		await grep.checkCaptureBudget!(request);
		await writeFile(path.join(cwd, "c"), "match\n");
		await expect(grep.checkCaptureBudget!(request)).rejects.toMatchObject({ code: "ERR_RESOURCE_BUDGET" });
		const filtered = { ...request, args: { ...request.args, glob: "a" } };
		await expect(grep.checkCaptureBudget!(filtered)).rejects.toMatchObject({ code: "ERR_RESOURCE_BUDGET" });
		expect((await grep.authoritative!(filtered)).result.content).toEqual([{ type: "text", text: "a:1: match" }]);
		await using capture = disposable(grep.captureInputs!(undefined, 1024 * 1024, request.callID));
		const output = await grep.authoritative!(request);
		expect(output.result.content).toEqual([{ type: "text", text: "a:1: match\nb:1: match\nc:1: match" }]);
		await expect(capture.seal(output)).rejects.toThrow("resource_inputs_empty");
	});
});

test("captured grep prunes non-matching directories on positive multi-segment globs", async () => {
	const cwd = await directories.create();
	await mkdir(path.join(cwd, "target_dir", "sub"), { recursive: true });
	await mkdir(path.join(cwd, "other_dir"), { recursive: true });
	await writeFile(path.join(cwd, "target_dir", "sub", "hit.txt"), "needle_here\n");
	for (let i = 0; i < 12; i++) await writeFile(path.join(cwd, "other_dir", `file_${i}.txt`), "needle_here\n");
	await withSpeculativeConfig(resolveSpeculativeConfig({ search: { maxDirectoryEntries: 8 } }), async () => {
		await using profile = disposable(await createClosedSearchProfile(cwd));
		const grep = profile.invocations.get("grep")!;
		const scoped = {
			callID: "scoped-glob",
			args: { pattern: "needle_here", glob: "target_dir/sub/*.txt" },
			signal: AbortSignal.timeout(10000),
		};
		await grep.checkCaptureBudget!(scoped);
		const scannedDirs: string[] = [];
		const evaluated = await evaluateResourceQuery(
			undefined,
			{ signal: scoped.signal, inputs: () => [], onInputSource: () => {} },
			path.parse(cwd).root,
			(view) =>
				grep.filesystem!(
					{
						...view,
						readdir: (dir) => {
							scannedDirs.push(path.relative(cwd, dir) || ".");
							return view.readdir(dir);
						},
					},
					scoped,
				),
			PI_ACTION_SEMANTICS,
			8 * 1024 * 1024,
			true,
			"output",
		);
		expect(evaluated).toBeDefined();
		try {
			const native = await grep.authoritative!(scoped);
			expect(evaluated!.output.result.content).toEqual(native.result.content);
			expect(evaluated!.output.result.content).toEqual([
				{ type: "text", text: "target_dir/sub/hit.txt:1: needle_here" },
			]);
			expect(scannedDirs).not.toContain("other_dir");
		} finally {
			await Promise.all((evaluated?.versions ?? []).map((token) => token.release()));
		}
	});
});

test("multi-file prepared grep coalesces proofs to one token and still rejects mid-query writes", async () => {
	const cwd = await directories.create();
	for (let i = 0; i < 10; i++) await writeFile(path.join(cwd, `f${i}.txt`), `line_${i} needle\n`);
	await using profile = disposable(await createClosedSearchProfile(cwd));
	const grep = profile.invocations.get("grep")!;
	const request = { callID: "coalesce", args: { pattern: "needle" }, signal: AbortSignal.timeout(10000) };
	const evaluated = await evaluateResourceQuery(
		undefined,
		{ signal: request.signal, inputs: () => [], onInputSource: () => {} },
		path.parse(cwd).root,
		(view) => grep.filesystem!(view, request),
		PI_ACTION_SEMANTICS,
		8 * 1024 * 1024,
		true,
		"output",
	);
	expect(evaluated).toBeDefined();
	try {
		expect(evaluated!.versions.length).toBe(1);
		expect(evaluated!.output.result.content[0]).toMatchObject({ type: "text" });
	} finally {
		await Promise.all((evaluated?.versions ?? []).map((token) => token.release()));
	}
	// Soundness: mutating a captured file mid-query must still fail unmemoized output validation.
	let mutated = false;
	await expect(
		evaluateResourceQuery(
			undefined,
			{ signal: request.signal, inputs: () => [], onInputSource: () => {} },
			path.parse(cwd).root,
			(view) =>
				grep.filesystem!(
					{
						...view,
						prepare: (binding, key, build, consume, resource, sig) =>
							view.prepare!(
								binding,
								key,
								build,
								async (value, computation) => {
									if (!mutated && resource?.endsWith("f0.txt")) {
										mutated = true;
										await writeFile(path.join(cwd, "f0.txt"), "mutated_after_capture\n");
									}
									return consume(value, computation);
								},
								resource,
								sig,
							),
					},
					request,
				),
			PI_ACTION_SEMANTICS,
			8 * 1024 * 1024,
			true,
			"output",
		),
	).rejects.toThrow(/resource_fingerprint_changed|resource_operation_stale|search input size changed/);
	expect(mutated).toBe(true);
});

test("a retained directory limit is rechecked when the observed directory shrinks", async () => {
	const cwd = await directories.create();
	for (const name of ["a", "b"]) await writeFile(path.join(cwd, name), "needle\n");
	await withSpeculativeConfig(resolveSpeculativeConfig({ search: { maxDirectoryEntries: 2 } }), async () => {
		await using prepared = await preparedSearch(cwd, "grep", 8, true);
		const search = prepared.run;
		await expect(search("needle")).rejects.toMatchObject({ code: "ERR_RESOURCE_BUDGET" });
		await expect(search("different")).rejects.toMatchObject({ code: "ERR_RESOURCE_BUDGET" });
		expect(prepared.walks).toBe(1);
		await unlink(path.join(cwd, "b"));
		expect((await search("needle")).result).toEqual([{ type: "text", text: "a:1: needle" }]);
		expect(prepared.walks).toBe(2);
	});
});

test("captured find preserves relative glob spellings and terminates outside the working directory", async () => {
	const root = await directories.create();
	const cwd = path.join(root, "project");
	const inputs = path.join(root, "inputs");
	await mkdir(cwd);
	await mkdir(path.join(inputs, "nested"), { recursive: true });
	for (const file of ["visible.txt", "ignored.txt", "nested/child.txt"])
		await writeFile(path.join(inputs, file), "input");
	await writeFile(path.join(inputs, ".gitignore"), "ignored.txt\n");
	await using profile = disposable(await createClosedSearchProfile(cwd));
	for (const [pattern, expected] of [
		["./*.txt", "visible.txt"],
		["./nested/*.txt", "nested/child.txt"],
		["**/*.txt", "nested/child.txt\nvisible.txt"],
	]) {
		const output = await profile.invocations.get("find")!.authoritative!({
			callID: "outside",
			args: { path: "../inputs", pattern },
			signal: AbortSignal.timeout(5000),
		});
		expect(output.result.content).toEqual([{ type: "text", text: expected }]);
	}
});

test("grep reads each captured file once for all its context lines", async () => {
	const cwd = await directories.create();
	for (const name of ["a", "b"]) await writeFile(path.join(cwd, name), "hit\nmid\nhit");
	const profile = await createClosedSearchProfile(cwd);
	const capture = await captureResourceVersion(undefined, path.parse(cwd).root, undefined, 8 * 1024 * 1024);
	try {
		const view = capture.view!;
		const reads: string[] = [];
		const result = await profile.invocations.get("grep")!.filesystem!(
			{
				...view,
				readFile: (target, limit) => {
					if (path.dirname(target) === cwd) reads.push(path.basename(target));
					return view.readFile(target, limit);
				},
			},
			{ callID: "context", args: { pattern: "hit", context: 1 }, signal: AbortSignal.timeout(10000) },
		);
		expect(result.result.content).toEqual([
			{
				type: "text",
				text: ["a", "b"]
					.flatMap((file) => [`${file}:1: hit`, `${file}-2- mid`, `${file}-2- mid`, `${file}:3: hit`])
					.join("\n"),
			},
		]);
		expect(reads).toEqual(["a", "b"]);
	} finally {
		await capture.release();
		await profile.dispose();
	}
});

test("a limited grep consumes only the matching prefix and agrees with native ordered search", async () => {
	const cwd = await directories.create();
	await mkdir(path.join(cwd, ".git"));
	await writeFile(path.join(cwd, ".gitignore"), "ignored.txt\n");
	await writeFile(path.join(cwd, "00.txt"), "no match\n");
	for (const file of ["aa.txt", "zz.txt", "ignored.txt", ".git/internal.txt"]) await writeFile(path.join(cwd, file), "hit\n");
	const profile = await createClosedSearchProfile(cwd);
	const input = await captureResourceVersion(undefined, path.parse(cwd).root, undefined, 8 * 1024 * 1024);
	try {
		const contents: string[] = [];
		const view = input.view!;
		const invocation = profile.invocations.get("grep")!;
		const request = { callID: "limited", args: { pattern: "hit", glob: "*.txt", limit: 1 }, signal: AbortSignal.timeout(5000) };
		const result = await invocation.filesystem!({ ...view, prepare: undefined, readFile: async (file, limit) => {
			contents.push(path.basename(file));
			return view.readFile(file, limit);
		} }, request);
		expect(contents).toContain("aa.txt");
		expect(contents).toContain("00.txt");
		expect(contents).not.toContain("zz.txt");
		expect(result.result.content[0]).toMatchObject({ text: expect.stringContaining("aa.txt:1: hit") });
		expect(await invocation.authoritative!(request)).toEqual(result);
	} finally {
		await input.release();
		await profile.dispose();
	}
});

test("find reuses prepared selection across limit changes and invalidates on directory updates", async () => {
	const cwd = await directories.create();
	await mkdir(path.join(cwd, "pkg"));
	for (const file of ["pkg/a.py", "pkg/b.py", "pkg/c.py"]) await writeFile(path.join(cwd, file), "x = 1\n");
	await using prepared = await preparedSearch(cwd, "find");
	const search = (limit: number) => prepared.run("**/*.py", limit);
	expect((await search(1)).walks).toBe(1);
	const reused = await search(2);
	expect(reused.walks).toBe(0);
	expect(reused.timing.hiddenComputeMs).toBeGreaterThan(0);
	await writeFile(path.join(cwd, "pkg", "d.py"), "x = 2\n");
	expect((await search(3)).walks).toBe(1);
});

test("find honors case-folded ignore files in the captured namespace", async () => {
	const cwd = await directories.create();
	await writeFile(path.join(cwd, ".GITIGNORE"), "ignored.txt\n");
	await writeFile(path.join(cwd, "ignored.txt"), "skip\n");
	await writeFile(path.join(cwd, "kept.txt"), "keep\n");
	const foldsCase = await access(path.join(cwd, ".gitignore")).then(() => true, () => false);
	await using find = await preparedSearch(cwd, "find");
	const { result } = await find.run("*.txt");
	expect(result).toEqual([{ type: "text", text: foldsCase ? "kept.txt" : "ignored.txt\nkept.txt" }]);
});

test.each([false, true])("failed final mount verification releases transferred receipts in reverse order (cleanup error %s)", async (fails) => {
	const cwd = await directories.create();
	const manager = new ResourceVersionManager(cwd, { watch: false });
	const tokens: ResourceVersionToken[] = [];
	const { FilesystemReadView } = await import("../src/filesystem-evidence.ts");
	const files = ["first", "second", "third"].map((name) => path.join(cwd, name));
	try {
		for (const file of files) {
			await writeFile(file, path.basename(file));
			const token = await manager.capture([{ path: file, scope: "content" }], 1024 * 1024);
			token.view!.seal();
			tokens.push(token);
		}
		const held: number[] = [];
		const released: number[] = [];
		const retain = manager.retain.bind(manager);
		const transfer = vi.spyOn(manager, "retain").mockImplementation((...args) => {
			const receipt = retain(...args);
			const id = held.push(held.length + 1);
			return { ...receipt, release: async () => {
				await receipt.release();
				released.push(id);
				if (fails && id === 2) throw new Error("receipt close failed");
			} };
		});
		let rejectedAtMount = false;
		const original = FilesystemReadView.prototype.verify;
		const verify = vi.spyOn(FilesystemReadView.prototype, "verify").mockImplementation(async function (this: typeof FilesystemReadView.prototype, ...args) {
			if (held.length === 3) {
				expect(released).toEqual([]);
				rejectedAtMount = true;
				throw new Error("mount changed after reading");
			}
			return original.apply(this, args);
		});
		try {
			const reading = evaluateResourceQuery(tokens, { signal: AbortSignal.timeout(10_000) }, cwd, async (view) => {
				for (const file of files) expect((await view.readFile(file)).toString()).toBe(path.basename(file));
			}, PI_ACTION_SEMANTICS, 1024 * 1024);
			await expect(reading).rejects.toThrow(fails ? "receipt close failed" : "mount changed after reading");
			expect(rejectedAtMount).toBe(true);
			expect(released).toEqual([3, 2, 1]);
		} finally {
			verify.mockRestore();
			transfer.mockRestore();
		}
	} finally {
		for (const token of tokens) await token.release();
		manager.close();
	}
});

test("skips cold directory grep reconstruction from an unprepared ls snapshot while keeping single-file and prepared grep reuse", async () => {
	const cwd = await directories.create();
	const file = path.join(cwd, "needle.txt");
	await writeFile(file, "alpha needle\n");
	await using profile = disposable(await createClosedSearchProfile(cwd));
	const grepInvocation = profile.invocations.get("grep")!;
	const lsManager = new ResourceVersionManager(cwd, { watch: false });
	const lsToken = await lsManager.capture([{ path: cwd, scope: "names" }], 1024 * 1024);
	lsToken.view!.seal();
	const lsBranch = resourceSnapshotBranch({ inputsOnly: true }, [lsToken], undefined, PI_ACTION_SEMANTICS);
	const readToken = await lsManager.capture([{ path: file, scope: "content" }], 1024 * 1024);
	readToken.view!.seal();
	const readBranch = resourceSnapshotBranch({ inputsOnly: true }, [readToken], undefined, PI_ACTION_SEMANTICS);
	try {
		const dirAction = PI_ACTION_SEMANTICS.buildKey("grep", { pattern: "needle", path: "." }, cwd, "", {
			fingerprint: "grep-fp",
			context: grepInvocation,
			semantics: grepInvocation.semantics,
		})!;
		// Unprepared directory listing (ls) must NOT trigger a cold full-tree captured grep reconstruction.
		const skipped = await lsBranch.reconstruct!({
			action: dirAction,
			args: { pattern: "needle", path: "." },
			callID: "grep-dir",
			signal: AbortSignal.timeout(5000),
		});
		expect(skipped).toBeUndefined();
		// Single-file grep against a cached file snapshot still reconstructs cleanly without touching disk.
		const fileAction = PI_ACTION_SEMANTICS.buildKey("grep", { pattern: "needle", path: "needle.txt" }, cwd, "", {
			fingerprint: "grep-fp",
			context: grepInvocation,
			semantics: grepInvocation.semantics,
		})!;
		const single = await readBranch.reconstruct!({
			action: fileAction,
			args: { pattern: "needle", path: "needle.txt" },
			callID: "grep-file",
			signal: AbortSignal.timeout(5000),
		});
		expect(single).toBeDefined();
		expect(single!.output.result.content[0]).toMatchObject({ text: expect.stringContaining("alpha needle") });
		await single!.dispose?.();
	} finally {
		await lsBranch.dispose?.();
		await readBranch.dispose?.();
		lsManager.close();
	}
});
