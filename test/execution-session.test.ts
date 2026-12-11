import { execFile } from "node:child_process";
import { aborted, promisify } from "node:util";
import { cp, link, mkdtemp, open, readFile, rm, writeFile } from "node:fs/promises";
import path from "node:path";
import { afterEach, expect, test, vi } from "vitest";
import { fauxText, fauxAssistantMessage } from "@earendil-works/pi-ai";
import { createReadTool, createWriteTool } from "@earendil-works/pi-coding-agent";
import { PI_ACTION_SEMANTICS } from "../src/action-semantics.ts";
import { LocalExecutionSession } from "../src/runtime-engine.ts";
import type { ExecutionCall, ExecutionSession, RunCompletion } from "../src/execution-session.ts";
import { registerExecutionWorld, ToolExecutionGateway, WORKSPACE_PATH_MUTATION_EFFECTS } from "../src/execution-world.ts";
import { RuntimeLifecycleLane } from "../src/runtime-lifecycle.ts";
import type { SpeculativeExecutionRoute, WorldBranch, ToolSettlement } from "../src/execution-world.ts";
import { createActorForkPlanSource } from "../src/self-speculation.ts";
import { PATTERN_AWARE_DEFAULTS, patternAwareActionSemantics, PatternAwareStore } from "../src/pattern-aware.ts";
import { cause, zeroValidationMetrics } from "../src/settlement.ts";
import { TimelineInterval } from "../src/task-timing.ts";
import { resourceWorld, systemHost } from "./agent-system-fixture.ts";
import { WorkspaceSandboxService } from "../src/workspace-sandbox.ts";
import { toolUse } from "./model.ts";
import { temporaryDirectories } from "./filesystem.ts";
import { disposable, gated, onExit } from "./async.ts";
import { resolvePiToolInvocation } from "../src/pi-tool-invocation.ts";
import { resourceBudgetError } from "../src/primitives.ts";

const read = (name: string): ExecutionCall => ({ tool: "read", input: { path: name } });
const shared: SpeculativeExecutionRoute = { backend: "memory", fingerprint: "memory", scope: "fallback", isolation: "resource_snapshot", reuse: "shared_result" };
const exclusive: SpeculativeExecutionRoute = { ...shared, isolation: "workspace_branch", reuse: "exclusive_branch" };

function capturedText(output: string, readCurrent: () => Promise<string>): WorldBranch<string> {
	return {
		backend: shared.backend, output, resources: [], capturedBytes: Buffer.byteLength(output), executionMetrics: {},
		compatibility: { status: "compatible", backend: shared.backend, executionFingerprint: shared.fingerprint },
		validate: async () => (await readCurrent()) === output
			? { status: "valid", metrics: zeroValidationMetrics() }
			: { status: "stale", cause: cause("freshness", "changed"), metrics: zeroValidationMetrics() },
		commit: async () => output, dispose() {},
	};
}

const directories = temporaryDirectories("pi-session-contract-");
afterEach(directories.dispose);

test("skips unrelated file snapshots and attempts a budget-limited current query once", async () => {
	const cwd = await directories.create();
	for (const file of ["target", "disjoint"]) await writeFile(path.join(cwd, file), "one\ntwo\nthree");
	const world = resourceWorld();
	const execute = world.speculation!.execute;
	const attempts: string[] = [];
	const host = systemHost(cwd, [createReadTool(cwd)], { executionWorlds: [{
		...world, speculation: { ...world.speculation!, execute: async (context) => {
			const branch = await execute(context);
			const file = String((context.args as { path: string }).path);
			return { ...branch, reconstructionScope: "current_action" as const,
				inputResources: [{ path: path.join(cwd, file) }],
				reconstruct: async () => { attempts.push(file); throw resourceBudgetError("current query byte limit"); },
			};
		} },
	}] }, { resourceCacheMaxEntries: 20, maxConcurrentActions: 3 });
	await using _close = onExit(host.dispose);
	await host.start();
	for (const [file, offset] of [["target", 1], ["target", 2], ["disjoint", 1]] as const) {
		const run = await host.preview("read", { path: file, offset, limit: 1 });
		const result = await run?.completion;
		expect(result).toMatchObject({ status: "completed" });
	}
	attempts.length = 0;
	expect((await host.execute("read", { path: "target", offset: 3, limit: 1 })).content).toEqual([fauxText("three")]);
	expect(attempts).toEqual(["target"]);
	expect(host.fallbacks).toEqual(["read"]);
	const first = { path: "target", offset: 1, limit: 1 };
	expect(await host.execute("read", first)).toEqual(await host.oracle("read", first));
	expect(host.fallbacks).toEqual(["read"]);
});

test("joins independent handles at capacity, admits an Actor, and validates retained work across detours in both directions", async () => {
	const gate = gated();
	const cwd = await directories.create();
	const reader = createReadTool(cwd);
	for (const file of ["A", "B", "actor-first", ...Array.from({ length: 12 }, (_, i) => String(i))])
		await writeFile(path.join(cwd, file), file === "A" ? "original" : file);
	const readDisk = async (call: ExecutionCall) => {
		const output = await reader.execute("disk", { path: String(call.input.path) });
		return (output.content[0] as { text: string }).text;
	};
	const key = async (call: ExecutionCall) =>
		PI_ACTION_SEMANTICS.buildKey(call.tool, call.input, cwd, "disk", { fingerprint: shared.fingerprint });
	const capture = (call: ExecutionCall, output: string) => capturedText(output, () => readDisk(call));
	let forks = 0;
	const captureGate = gated();
	const actorGate = gated();
	const native = vi.fn(async (call: ExecutionCall) => {
		if (call.input.path === "actor-first") await actorGate.wait();
		return readDisk(call);
	});
	const session = new LocalExecutionSession<string>({
		settings: () => ({ enabled: true, maxConcurrentActions: 1, resourceCacheMaxEntries: 32 }),
		key,
		route: async () => shared,
		authorize: async () => ({ ok: true }),
		fork: async (call) => {
			forks++;
			await gate.wait();
			return capture(call, await readDisk(call));
		},
		capture: async (call) => {
			if (call.input.path === "actor-first") await captureGate.wait();
			return { route: shared, seal: async (output) => capture(call, output!), dispose() {} };
		},
		native,
	});
	try {
		const first = session.speculate(read("A")); const second = session.speculate(read("A")); await gate.entered;
		expect(await session.speculate(read("B")).completion).toMatchObject({ status: "rejected", reason: "concurrency_limit" });
		expect(await session.speculate(read("dependent"), { after: first.runID }).completion).toMatchObject({ status: "rejected", reason: "concurrency_limit" });
		session.release(first.runID); session.release(first.runID);
		expect(await first.completion).toMatchObject({ status: "cancelled" });
		expect(await session.execute(read("B"))).toMatchObject({ served: false });
		const actor = session.execute(read("A")); gate.release();
		expect(await second.completion).toMatchObject({ status: "completed", output: "original" });
		const produced = await actor;
		expect(produced).toMatchObject({ served: true, reuseKind: "exact", output: "original" });
		session.release(second.runID);
		for (let i = 0; i < 12; i++) await session.execute(read(String(i)));
		expect(await session.execute(read("A"))).toMatchObject({ served: true, producerRunID: produced.producerRunID });
		expect(await session.speculate(read("B")).completion).toMatchObject({ status: "completed", served: true, reuseKind: "exact" });
		const authoritative = session.execute(read("actor-first")); await captureGate.entered;
		const secondActor = session.execute(read("actor-first"));
		const follower = session.speculate(read("actor-first"));
		captureGate.release(); await actorGate.entered; actorGate.release();
		expect(await authoritative).toMatchObject({ served: false });
		expect(await secondActor).toMatchObject({ served: true, reuseKind: "exact" });
		expect(native.mock.calls.filter(([call]) => call.input.path === "actor-first")).toHaveLength(1);
		expect(await follower.completion).toMatchObject({ status: "completed", served: true, reuseKind: "exact" });
		expect(forks).toBe(1);
		await writeFile(path.join(cwd, "A"), "changed");
		expect(await session.execute(read("A"))).toMatchObject({ served: false, output: "changed" });
		expect(await session.speculate(read("A")).completion).toMatchObject({ status: "completed", served: true, output: "changed" });
	} finally { gate.release(); captureGate.release(); actorGate.release(); await session.close(); }
});

test("closing a session drains late Actor acquisitions and finalizes shared resources once", async () => {
	const acquire = gated(2);
	const release = gated();
	const events: string[] = [];
	const cwd = await directories.create();
	for (const file of ["a", "b"]) await writeFile(path.join(cwd, file), file);
	const journal = await open(path.join(cwd, "actor.log"), "wx");
	const recorded = Promise.withResolvers<void>();
	let writes = 0;
	const capture = {
		route: shared,
		seal: async (output: string | undefined): Promise<WorldBranch<string>> => ({
			...capturedText(output!, () => readFile(path.join(cwd, output!), "utf8")),
			dispose: async () => {
				events.push("release-" + output);
				await release.wait();
				await writeFile(path.join(cwd, "released-" + output), output!);
				events.push("end-" + output);
			},
		}),
		dispose: async () => {
			events.push("capture");
			await journal.close();
			throw new Error("publisher cleanup failed after close");
		},
	};
	const session = new LocalExecutionSession<string>({
		settings: () => ({ resourceCacheMaxEntries: 8 }),
		key: async (call) => PI_ACTION_SEMANTICS.buildKey(call.tool, call.input, cwd, "memory", { fingerprint: "memory" }),
		route: async () => shared, authorize: async () => ({ ok: true }),
		fork: async () => { throw new Error("unrequested speculation"); },
		capture: async () => {
			await acquire.wait();
			return capture;
		},
		native: async (call) => {
			const value = await readFile(path.join(cwd, String(call.input.path)), "utf8");
			await journal.write(value, value === "a" ? 0 : 1);
			if (++writes === 2) recorded.resolve();
			await recorded.promise;
			return value;
		},
	});
	const jobs = ["a", "b"].map((file) => session.execute(read(file)));
	try {
		await acquire.entered;
		const closed = session.close();
		expect(session.close()).toBe(closed);
		await expect(session.execute(read("late"))).rejects.toThrow("closed");
		acquire.release();
		expect((await Promise.all(jobs)).map((result) => result.output)).toEqual(["a", "b"]);
		await release.entered;
		const finished = closed.then(() => events.push("closed"));
		expect(await readFile(path.join(cwd, "actor.log"), "utf8")).toHaveLength(2);
		expect(events).not.toContain("closed");
		release.release();
		await finished;
		expect(events.filter((event) => event === "capture")).toHaveLength(1);
		expect(events.slice(0, -1).sort()).toEqual(["capture", "end-a", "end-b", "release-a", "release-b"]);
		expect(events.at(-1)).toBe("closed");
		expect((await readFile(path.join(cwd, "actor.log"), "utf8")).split("").sort()).toEqual(["a", "b"]);
		for (const key of ["a", "b"]) expect(await readFile(path.join(cwd, "released-" + key), "utf8")).toBe(key);
	} finally {
		acquire.release();
		release.release();
		await session.close();
	}
});

test("the gateway retires file leases acquired during failing cleanup before finalizing its world", async () => {
	const cwd = await directories.create();
	const lifetime = new RuntimeLifecycleLane();
	const cleanup = Promise.withResolvers<void>(), draining = Promise.withResolvers<void>();
	const last = Promise.withResolvers<void>(), queued = Promise.withResolvers<void>();
	const events: string[] = [];
	const gateway = new ToolExecutionGateway([{ ...resourceWorld(), dispose: async () => { events.push("world-closed"); } }], undefined, lifetime);
	await gateway.executeAuthoritative({ tool: "write", input: { path: "journal" } }, async () => {
		const file = await open(path.join(cwd, "journal"), "wx");
		await file.write("actor");
		const lease = { dispose() {
			events.push("lease");
			lifetime.own({ dispose: async () => {
				draining.resolve();
				await cleanup.promise;
				const suffix = await readFile(path.join(cwd, "handoff"), "utf8");
				lifetime.own({ dispose: async () => {
					queued.resolve();
					await last.promise;
					try { await file.write(suffix); } finally { await file.close(); }
					events.push("file-closed");
				} });
			} });
			throw new Error("backend release failed after transferring the file lease");
		} };
		lifetime.own(lease);
		lifetime.own(lease);
	});
	const closing = gateway.dispose();
	try {
		await draining.promise;
		await writeFile(path.join(cwd, "handoff"), "-closed");
		cleanup.resolve();
		await queued.promise;
		expect(await readFile(path.join(cwd, "journal"), "utf8")).toBe("actor");
	} finally {
		cleanup.resolve();
		last.resolve();
		await closing;
	}
	expect(events).toEqual(["lease", "file-closed", "world-closed"]);
	expect(await readFile(path.join(cwd, "journal"), "utf8")).toBe("actor-closed");
});

test("trimming an unreleased preview retains the stock read after its last alias releases", async () => {
	const cwd = await directories.create();
	await writeFile(path.join(cwd, "one"), "file");
	const world = resourceWorld();
	const execute = world.speculation!.execute;
	const disposed = vi.fn();
	const host = systemHost(cwd, [createReadTool(cwd)], { executionWorlds: [{
		...world, speculation: { ...world.speculation!, execute: async (ctx) => {
			const branch = await execute(ctx);
			return { ...branch, dispose: async () => { disposed(); await branch.dispose(); } };
		} },
	}] }, { resourceCacheMaxEntries: 1 });
	const cancel = new AbortController();
	try {
		await host.start();
		const owner = await host.preview("read", { path: "one" });
		expect(await owner?.completion).toMatchObject({ status: "completed" });
		const alias = await host.preview("read", { path: "one" }, cancel.signal);
		expect(await alias?.completion).toMatchObject({ served: true, producerRunID: owner!.runID });
		cancel.abort();
		expect((await host.execute("read", { path: "one" })).content).toEqual([fauxText("file")]);
		expect(host.fallbacks).toEqual([]);
	} finally {
		await host.dispose();
	}
	expect(disposed).toHaveBeenCalledOnce();
});

test("authoritative writes seal once, return their settled output and transfer one readable receipt", async () => {
	const cwd = await directories.create();
	const tool = createWriteTool(cwd);
	const receipts: string[] = [], closed: string[] = [];
	const commit = vi.fn(async () => { throw new Error("unexpected second commit"); });
	const world = registerExecutionWorld({
		id: "journal", scope: "fallback" as const, isolation: "workspace_branch" as const,
		observation: { capabilities: WORKSPACE_PATH_MUTATION_EFFECTS.capabilities, capture: async ({ args }: { args: unknown }) => {
			const file = path.join(cwd, String((args as { path: string }).path));
			const descriptor = {
				backend: "journal", resources: [file], capturedBytes: 0, executionMetrics: {},
				compatibility: { status: "indeterminate", backend: "journal", code: "native" } as const,
			};
			return { dispose() {}, seal: async (output?: ToolSettlement) => {
				const owner = await open(file, "r");
				return {
					...descriptor, output: output!, commit,
					validate: async () => ({ status: "valid" as const, metrics: zeroValidationMetrics() }),
					takeCommittedInputs: async () => {
						receipts.push(await owner.readFile("utf8"));
						const receipt = await open(file, "r");
						return { ...descriptor, inputsOnly: true as const, inputSource: receipt, commit, dispose: () => receipt.close() };
					},
					dispose: async () => { await owner.close(); closed.push(file); },
				};
			} };
		} },
	}, { operations: ["observation"], verify: async () => ({ fingerprint: cwd, externalEffects: "excluded" }) });
	await using host = disposable(systemHost(cwd, [tool], { executionWorlds: [world] }));
	await host.start();
	for (const content of ["first", "second"]) {
		await host.execute("write", { path: "A", content });
		expect(await readFile(path.join(cwd, "A"), "utf8")).toBe(content);
		expect(host.actors.at(-1)?.cache.branchEntries).toBe(0);
	}
	await expect(host.execute("write", { path: path.join("A", "child"), content: "unwritten" })).rejects.toThrow();
	expect(await readFile(path.join(cwd, "A"), "utf8")).toBe("second");
	expect(host.fallbacks).toEqual(["write", "write", "write"]);
	expect(closed).toEqual([path.join(cwd, "A"), path.join(cwd, "A")]);
	expect(receipts).toEqual(["first", "second"]);

	const args = { path: "journal", content: "actor\n" };
	const action = PI_ACTION_SEMANTICS.buildKey("write", args, cwd, "sdk")!;
	await using gateway = disposable(new ToolExecutionGateway([world]));
	const observed = await gateway.captureAuthoritativeResult(
		{ action, effect: "workspace_mutation", requirements: WORKSPACE_PATH_MUTATION_EFFECTS }, { cwd }, { args },
	);
	if (observed?.route.reuse !== "exclusive_branch") throw new Error("missing exclusive capture");
	const output = await gateway.executeAuthoritative({ tool: "write", input: args }, async () => ({
		result: await tool.execute("actor", args), isError: false,
	}));
	const branch = await observed.capture.seal(output);
	try {
		expect((await branch.validate!()).status).toBe("valid");
		expect(await Promise.all([branch.commit(), branch.commit()])).toEqual([output, output]);
		const inputs = await branch.takeCommittedInputs!(1024);
		if (!inputs) throw new Error("lost committed inputs");
		await using receipt = disposable(inputs);
		expect(await (receipt.inputSource as Awaited<ReturnType<typeof open>>).readFile("utf8")).toBe(args.content);
		expect(await branch.takeCommittedInputs!(1024)).toBeUndefined();
	} finally {
		await branch.dispose();
	}
	expect(await branch.commit()).toBe(output);
	expect(await readFile(path.join(cwd, "journal"), "utf8")).toBe(args.content);
	expect(commit).not.toHaveBeenCalled();
});

test("after reads private writes; only a proved Actor adoption exposes their effects", async () => {
	const cwd = await directories.create();
	const readTool = createReadTool(cwd);
	const writeTool = createWriteTool(cwd);
	const sandbox = new WorkspaceSandboxService();
	const forkSpy = vi.spyOn(sandbox, "fork");
	const branches = sandbox.createExecutionWorld();
	const inputs = resourceWorld();
	const target = path.join(cwd, "A");
	await writeFile(target, "before");
	const released: string[] = [];
	const parents: (string | undefined)[] = [];
	const write = { tool: "write", input: { path: "A", content: "after" } };
	const session = new LocalExecutionSession<ToolSettlement>({
		settings: () => ({ maxConcurrentActions: 2, resourceCacheMaxEntries: 16 }),
		key: async (call) => PI_ACTION_SEMANTICS.buildKey(call.tool, call.input, cwd, "stock", {
			fingerprint: "stock", context: resolvePiToolInvocation(call.tool, call.input, { cwd, environment: {} }),
		}),
		route: async (call, _key, _signal, parent) => call.tool === "write" || parent
			? { ...exclusive, backend: branches.id, acceptsCheckpoint: (checkpoint) => branches.speculation.acceptsCheckpoint!(checkpoint, cwd) }
			: { ...shared, backend: inputs.id },
		authorize: async () => ({ ok: true }),
		fork: async (call, action, route, runID, signal, resources, parent) => {
			parents.push(parent?.checkpoint?.id);
			const world = route.backend === branches.id ? branches : inputs;
			const branch = await world.speculation!.execute({
				...resources, action, cwd, callID: runID, signal, parentCheckpoint: parent?.checkpoint,
				tool: call.tool === "read" ? readTool : writeTool, toolName: call.tool, args: call.input,
			});
			return { ...branch, dispose: async () => { released.push(runID); await branch.dispose(); } };
		},
		capture: async () => undefined,
		native: async (call, _key, signal) => ({
			result: await (call.tool === "read" ? readTool : writeTool).execute("actor", call.input as never, signal),
			isError: false,
		}),
	});
	try {
		const parent = session.speculate(write);
		const child = session.speculate(read("A"), { after: parent.runID });
		const content = (value: string) => ({ result: { content: [fauxText(value)] } });
		expect(await child.completion).toMatchObject({ status: "completed", output: content("after") });
		const before = await session.execute(read("A"));
		expect(before.output).toMatchObject(content("before"));
		if (before.served) expect(before.reuseKind).toBe("inputs");
		expect(await readFile(target, "utf8")).toBe("before");
		expect(await session.execute(write)).toMatchObject({ served: true });
		expect(await readFile(target, "utf8")).toBe("after");
		expect(released).toContain(parent.runID);
		expect(await session.execute(read("A"))).toMatchObject({ served: true, output: content("after") });
		expect(session.snapshot()).toMatchObject({ branchEntries: 0, exclusiveCandidates: 0 });
		await writeFile(path.join(cwd, "late"), "later");
		const late = session.speculate(read("late"), { after: parent.runID });
		expect(await late.completion).toMatchObject({ status: "completed", output: content("later") });
		expect(parents).toEqual([undefined, expect.any(String), undefined]);
		expect(released).toEqual([parent.runID, child.runID]);
		expect(forkSpy).not.toHaveBeenCalled();

		// Chained in-place edits and reads stay in memory; hardlinked targets fall back to a private workspace.
		const e1 = session.speculate({ tool: "write", input: { path: "A", content: "v2" } });
		const e2 = session.speculate({ tool: "write", input: { path: "A", content: "v3" } }, { after: e1.runID });
		expect(await e2.completion).toMatchObject({ status: "completed" });
		const r2 = session.speculate(read("A"), { after: e2.runID });
		expect(await r2.completion).toMatchObject({ status: "completed", output: content("v3") });
		expect(forkSpy).not.toHaveBeenCalled();
		expect(await session.execute({ tool: "write", input: { path: "A", content: "v2" } })).toMatchObject({ served: true });
		expect(await session.execute({ tool: "write", input: { path: "A", content: "v3" } })).toMatchObject({ served: true });
		expect(await session.execute(read("A"))).toMatchObject({ served: true, output: content("v3") });
		expect(await readFile(target, "utf8")).toBe("v3");
		await link(target, path.join(cwd, "A-alias"));
		const linked = session.speculate({ tool: "write", input: { path: "A", content: "v4" } });
		expect(await linked.completion).toMatchObject({ status: "completed" });
		expect(forkSpy).toHaveBeenCalledTimes(1);
		session.release(linked.runID);

		await using host = disposable(systemHost(cwd, [readTool], { executionSession: session }));
		await host.start("producer");
		const preview = await host.preview("read", { path: "late" });
		expect(await preview?.completion).toMatchObject({ status: "completed" });
		await host.finish();
		const forks = parents.length;
		expect(session.snapshot().resultEntries).toBeGreaterThan(0);
		await host.start("consumer");
		expect((await host.execute("read", { path: "late" })).content).toEqual([fauxText("later")]);
		expect(parents).toHaveLength(forks);
		expect(host.fallbacks).toEqual([]);
	} finally {
		await session.close();
		await sandbox.dispose();
	}
});

const output = (text: string): ToolSettlement => ({ isError: false, result: { content: [fauxText(text)], details: {} } });
const interval = () => new TimelineInterval(performance.now() - 1, performance.now());
const okCompletion = (runID: string, text = "ok"): RunCompletion<ToolSettlement> => ({
	status: "completed", output: output(text), served: false, producerRunID: runID, toolExecution: interval(),
});

test.each([
	[true, "exact"],
	[true, "inputs"],
	[false, "exact"],
] as const)("credits two predictions by the returned producer (merged: %s, reuse: %s)", async (merged, reuseKind) => {
	const [finished, actorWaiting, bothIssued, aliasReceipt, credited] = Array.from({ length: 5 }, () => Promise.withResolvers<void>());
	const feedback: Array<[string, string, boolean]> = [];
	const value = { output: output("file"), toolExecution: interval(), producerRunID: "run-1", reuseKind };
	let handles = 0;
	const session: ExecutionSession<ToolSettlement> = {
		speculate() {
			const second = ++handles === 2;
			if (second) bothIssued.resolve();
			return {
				runID: "run-" + handles,
				completion: finished.promise.then(async () => {
					if (second) await aliasReceipt.promise;
					return { ...value, status: "completed", served: second && merged, producerRunID: second && !merged ? "run-2" : value.producerRunID };
				}),
			};
		},
		async execute() { actorWaiting.resolve(); await finished.promise; return { ...value, served: true }; },
		release() {}, async flush() {}, async close() {},
	};
	const fork = createActorForkPlanSource();
	const host = systemHost("/virtual", [createReadTool("/virtual")], {
		executionSession: session, actorForkPlanSource: fork,
		getSettings: () => ({
			enabled: true, drafterEnabled: true, candidateLimit: 1, drafterMaxDepth: 0,
			selfSpeculation: { enabled: true, forkEnabled: true, forkActionEnabled: true, forkTransport: "sidecar" },
		}),
		complete: async () => toolUse("read", { path: "same" }),
	});
	host.host.runtime.subscribe({
		prediction_feedback: ({ settlement, served }) => {
			if (settlement.observation === "observed" && settlement.match.matched) {
				feedback.push([settlement.prediction.source, settlement.match.adoption.status, served]);
				if (feedback.length === 2) credited.resolve();
			}
		},
	});
	try {
		fork.startTurn("turn");
		await host.start("turn");
		fork.publish("turn", [{ id: "peer", calls: [{ id: "forked", index: 0, tool: "read", input: { path: "same" } }] }]);
		await bothIssued.promise;
		const actor = host.execute("read", { path: "same" });
		await actorWaiting.promise;
		finished.resolve();
		await actor;
		await host.finish();
		aliasReceipt.resolve();
		await credited.promise;
		expect(feedback.map(([source]) => source).sort()).toEqual(["drafter", "self-speculation"]);
		expect(feedback.map(([, status, served]) => [status, served]).sort()).toEqual([
			["adopted", true],
			merged ? ["adopted", true] : ["rejected", false],
		]);
	} finally {
		finished.resolve();
		aliasReceipt.resolve();
		await host.dispose();
	}
});

test("session close awaits async or rejecting release before close and drains source-request delivery", async () => {
	const [entered, finish, crossDone, releaseGate, sessionClosed] = [
		Promise.withResolvers<void>(), Promise.withResolvers<void>(), Promise.withResolvers<RunCompletion<ToolSettlement>>(),
		Promise.withResolvers<void>(), Promise.withResolvers<void>(),
	];
	const order: string[] = [];
	const fork = createActorForkPlanSource();
	vi.spyOn(fork.source, "start").mockImplementation((turn) => {
		if (turn.startInput.turnID === "t-first")
			void turn.issue({ source: "self-speculation", group: "g", id: "c", tool: "read", input: { path: "hold-cross.txt" }, horizon: 2 });
		if (turn.startInput.turnID === "turn") void turn.request("drafter", "continuation", turn.signal, async () => 1);
	});
	let activeSlot: string | undefined;
	const slotAttempts = new Map<string, number>();
	const host = systemHost("/virtual", [createReadTool("/virtual")], {
		actorForkPlanSource: fork, complete: vi.fn(),
		executionSession: {
			speculate(call) {
				const runID = String(call.input.path);
				if (runID === "hold-cross.txt") return { runID, completion: crossDone.promise };
				if (runID.startsWith("slot-")) {
					if (activeSlot) return { runID, completion: Promise.resolve({ status: "rejected", reason: "concurrency_limit" }) };
					if (runID === "slot-later.txt" || runID === "slot-old.txt") activeSlot = runID;
				}
				return { runID, completion: Promise.resolve(okCompletion(runID)) };
			},
			execute: vi.fn(),
			async release(id) {
				if (id === "reject.txt") throw new Error("release transport closed");
				if (id.startsWith("slot-")) {
					if (id === "slot-later.txt" || id === "slot-old.txt") {
						const n = (slotAttempts.get(id) ?? 0) + 1;
						slotAttempts.set(id, n);
						if (n === 1) throw new Error("transient disconnect");
						if (activeSlot === id) activeSlot = undefined;
					}
					return;
				}
				if (id === "retry-hang.txt") {
					const n = (slotAttempts.get(id) ?? 0) + 1;
					slotAttempts.set(id, n);
					if (n === 1) { order.push("retry_1"); throw new Error("first release failed"); }
					order.push("retry_2_start"); await releaseGate.promise; order.push("retry_2_end");
					return;
				}
				order.push("release_start"); await releaseGate.promise; order.push("release_end");
			},
			async flush() {},
			async close() { order.push("close"); sessionClosed.resolve(); },
		},
		getSettings: () => ({ enabled: true, drafterEnabled: false }),
	});
	host.host.runtime.subscribe({
		source_request: async ({ request }) => {
			if (request.request.kind !== "continuation" || request.request.turnID !== "turn") return;
			entered.resolve(); await finish.promise; order.push("continuation");
		},
		turn_finished: ({ startInput }) => {
			if (startInput.turnID === "t-second") order.push("finish_second");
			if (startInput.turnID === "t-hang-2") order.push("finish_hang_2");
		},
		session_closed: () => { order.push("closed"); },
	});
	const preview = async (name: string, id: string) => (await host.preview("read", { path: name }, undefined, id))?.completion;
	try {
		await host.start("t-retry-1"); await preview("slot-later.txt", "pr"); await host.finish();
		expect(slotAttempts.get("slot-later.txt")).toBe(1);
		await host.start("t-retry-2"); expect((await preview("slot-probe.txt", "pr2"))?.status).toBe("rejected"); await host.finish();
		expect(slotAttempts.get("slot-later.txt")).toBe(2);
		await host.start("t-slot");
		expect((await preview("slot-old.txt", "ps"))?.status).toBe("completed");
		expect((await preview("slot-repl.txt", "ps"))?.status).toBe("rejected");
		await expect.poll(() => slotAttempts.get("slot-old.txt")).toBe(1);
		await host.finish(); expect(slotAttempts.get("slot-old.txt")).toBe(2);
		await host.start("t-hang-1"); await preview("retry-hang.txt", "ph"); await host.finish();
		await host.start("t-hang-2"); await host.finish();
		expect(order).toEqual(["retry_1", "retry_2_start", "finish_hang_2"]);
		await host.start("t-first"); await host.finish(true);
		await host.start("t-second"); crossDone.resolve(okCompletion("hold-cross.txt"));
		await expect.poll(() => order).toContain("release_start"); await host.finish();
		expect(order).toEqual(["retry_1", "retry_2_start", "finish_hang_2", "release_start", "finish_second"]);
		await host.start("turn"); await entered.promise;
		expect((await preview("slot-next.txt", "pn"))?.status).toBe("completed");
		await preview("reject.txt", "rej");
		const closed = host.dispose(); expect(order).not.toContain("close");
		releaseGate.resolve(); await sessionClosed.promise; finish.resolve(); await closed;
		expect(order.indexOf("close")).toBeGreaterThan(order.indexOf("retry_2_end"));
		expect(order.indexOf("close")).toBeGreaterThan(order.indexOf("release_end"));
		expect(order.slice(-2)).toEqual(["continuation", "closed"]);
	} finally {
		crossDone.resolve({ status: "cancelled", reason: "closed" }); releaseGate.resolve(); finish.resolve(); await host.dispose();
	}
});

test("a five-method session drives all call generators and streaming preview, including Drafter continuation", async () => {
	const calls = new Map<string, string>();
	const root = Promise.withResolvers<RunCompletion<ToolSettlement>>();
	const session: ExecutionSession<ToolSettlement> = {
		speculate(call, opts = {}) {
			expect(Object.keys(call).sort()).toEqual(["id", "input", "tool"]);
			expect(Object.keys(opts).every((k) => k === "after" || k === "signal")).toBe(true);
			const name = String(call.input.path), runID = "r" + calls.size;
			calls.set(runID, name);
			return { runID, completion: name === "root" ? root.promise : Promise.resolve(okCompletion(runID, name)) };
		},
		execute: vi.fn(async (call) => ({
			output: output(String(call.input.path)), served: true, reuseKind: "exact" as const,
			producerRunID: [...calls].find(([, p]) => p === call.input.path)?.[0], toolExecution: interval(),
		})),
		release: () => {}, flush: vi.fn(async () => {}), close: vi.fn(async () => {}),
	};
	const fork = createActorForkPlanSource();
	const policy = { ...PATTERN_AWARE_DEFAULTS, enabled: true, maxFutureGap: 0, maxContextLength: 1, multiStepEnabled: false };
	const store = new PatternAwareStore(policy);
	for (let i = 0; i < 8; i++) {
		const fact = { sessionID: String(i), turnID: "learn", durationMs: 1, outcome: "success" as const };
		store.observe({ ...fact, tool: "catalog", input: {}, outputPaths: [i + ".txt"] });
		store.observe({ ...fact, tool: "read", input: { path: i + ".txt" } });
		store.finishSession(String(i));
	}
	store.observe({ sessionID: "live", turnID: "previous", tool: "catalog", input: {}, durationMs: 1, outcome: "success", outputPaths: ["learned.txt"] });
	const credit = vi.spyOn(store, "settled");
	const host = systemHost("/virtual", [createReadTool("/virtual")], {
		executionSession: session, patternStore: store, actorForkPlanSource: fork,
		getSettings: () => ({
			enabled: true, drafterEnabled: true, candidateLimit: 1, drafterMaxDepth: 1, patternAware: policy,
			selfSpeculation: { enabled: true, forkEnabled: true, forkActionEnabled: true, forkTransport: "sidecar" },
		}),
		complete: async (_model, context) => {
			const fact = context.messages.findLast((m) => m.role === "toolResult");
			if (!fact) return toolUse("read", { path: "root" }, { id: "r" });
			if (fact.role !== "toolResult" || fact.toolCallId !== "r") return fauxAssistantMessage("done");
			return toolUse("read", { path: "correct" });
		},
	}, {}, "live");
	try {
		fork.startTurn("turn");
		await host.start("turn");
		fork.publish("turn", [{ id: "fork", calls: [{ id: "forked", index: 0, tool: "read", input: { path: "sidecar" } }] }]);
		await host.preview("read", { path: "stream" });
		await expect.poll(() => [...calls.values()]).toEqual(expect.arrayContaining(["root", "sidecar", "stream", "learned.txt"]));
		const rootID = [...calls].find(([, p]) => p === "root")![0];
		root.resolve(okCompletion(rootID, "actual"));
		await expect.poll(() => [...calls.values()]).toContain("correct");
		await host.execute("read", { path: "learned.txt" });
		expect(credit).toHaveBeenCalledWith(expect.any(String), expect.objectContaining({ match: expect.objectContaining({ matched: true }) }), true);
	} finally {
		root.resolve({ status: "cancelled", reason: "closed" });
		await host.dispose();
	}
	expect(session.close).toHaveBeenCalledOnce();
});

test("handles unadoptable exclusive branches, preserves active parent branches, and enforces coalesced-handle and cache-admission invariants", async () => {
	const unadoptable: SpeculativeExecutionRoute = { ...exclusive, adoptable: () => false };
	const disposed: string[] = [];
	const cwd = await directories.create();
	const snapshots = await directories.create();
	const root = (name: string) => path.join(cwd, name);
	const sourceFiles: Record<string, string> = {
		"oversize-flight.txt": "x".repeat(32768), "oversize.txt": "z".repeat(32768),
		"derived-small.txt": "small derived file", "huge-view.txt": "v".repeat(32768),
		"small-1.txt": "small original", "snap-good.txt": "captured", "snap-exhausted.txt": "over budget",
	};
	await Promise.all(Object.entries(sourceFiles).map(([name, value]) => writeFile(root(name), value)));
	await writeFile(root("report.cjs"), 'require("node:fs").writeFileSync("ran.txt", "ran"); process.stdout.write("ran")');
	const runCommand = async (workspace: string) =>
		(await promisify(execFile)(process.execPath, [root("report.cjs")], { cwd: workspace })).stdout;
	let maxEntries = 8;
	let flightBuilds = 0;
	let bash = gated();
	const flightGate = gated(), authGate = gated();
	const session = new LocalExecutionSession<string>({
		settings: () => ({ maxConcurrentActions: 4, resourceCacheMaxEntries: maxEntries, resourceCacheMaxBytes: 4096 }),
		effect: (key) => PI_ACTION_SEMANTICS.effect(key),
		adoptable: (call) => call.tool !== "bash",
		key: async (call) => PI_ACTION_SEMANTICS.buildKey(call.tool, call.input, cwd, "files", { fingerprint: shared.fingerprint }),
		route: async (call) => call.tool === "bash" ? unadoptable : call.tool === "write" ? exclusive : shared,
		authorize: async (call, _key, _route, _signal, actor) => {
			if (actor && call.input.path === "oversize-flight.txt") await authGate.wait();
			return { ok: true };
		},
		capture: async () => undefined,
		native: async (call) => {
			if (call.tool === "bash") return runCommand(cwd);
			if (call.input.path === "oversize-flight.txt") flightBuilds++;
			return readFile(root(String(call.input.path)), "utf8");
		},
		fork: async (call, _key, route, runID, signal, _resources, parent) => {
			const name = String(call.input.path ?? "ran.txt");
			if (call.tool === "bash") {
				await Promise.race([bash.wait(), aborted(signal, bash)]);
				signal.throwIfAborted();
			}
			if (name === "oversize-flight.txt") {
				flightBuilds++;
				await flightGate.wait();
			}
			const workspace = await mkdtemp(path.join(snapshots, "branch-"));
			if (parent?.checkpoint) await cp(parent.checkpoint.id, workspace, { recursive: true });
			let output: string;
			if (call.tool === "bash") {
				output = await runCommand(workspace);
			} else if (call.tool === "write") {
				await writeFile(path.join(workspace, name), String(call.input.content));
				output = await readFile(path.join(workspace, name), "utf8");
			} else {
				await cp(root(name), path.join(workspace, name));
				output = await readFile(path.join(workspace, name), "utf8");
			}
			const staged = path.join(workspace, name);
			const snapshot = name.startsWith("snap-");
			if (snapshot) {
				for (const file of ["derived-small.txt", "huge-view.txt"]) await cp(root(file), path.join(workspace, file));
			}
			return {
				...capturedText(output, () => readFile(call.tool === "read" ? root(name) : staged, "utf8")),
				resources: [root(name)],
				checkpoint: { id: workspace, backend: route.backend, lineage: workspace, depth: (parent?.checkpoint?.depth ?? 0) + 1 },
				commit: async () => { if (call.tool === "write") await cp(staged, root(name)); return output; },
				dispose: async () => { await rm(workspace, { recursive: true, force: true }); disposed.push(runID); },
				...(snapshot ? {
					reconstructionScope: "current_action" as const,
					inputResources: [{ path: cwd, descendants: true }],
					reconstruct: async (req: { args: unknown }) => {
						if (name === "snap-exhausted.txt") throw resourceBudgetError("resource_snapshot_budget_exceeded", true);
						const target = String((req.args as { path: string }).path);
						if (target !== "huge-view.txt" && target !== "derived-small.txt") return undefined;
						const bytes = await readFile(path.join(workspace, target));
						if (!bytes.equals(await readFile(root(target)))) return undefined;
						return { output: bytes.toString(), capturedBytes: bytes.byteLength };
					},
				} : {}),
			};
		},
	});
	try {
		for (const withChild of [false, true]) {
			bash = gated();
			const parent = session.speculate({ tool: "bash", input: { command: `node report.cjs ${withChild}` } });
			const child = withChild ? session.speculate({ tool: "write", input: { path: "out.txt", content: "next" } }, { after: parent.runID }) : undefined;
			await bash.entered;
			expect(await session.execute({ tool: "bash", input: { command: `node report.cjs ${withChild}` } })).toMatchObject({ output: "ran", served: false });
			expect(await readFile(root("ran.txt"), "utf8")).toBe("ran");
			bash.release();
			if (withChild) {
				expect(await parent.completion).toMatchObject({ status: "completed", output: "ran" });
				expect(await child!.completion).toMatchObject({ status: "completed", output: "next" });
				session.release(child!.runID);
			} else expect(await parent.completion).toMatchObject({ status: "rejected", reason: "candidate_failed" });
			session.release(parent.runID);
		}
		await session.flush(); disposed.length = 0; maxEntries = 1;
		const h1 = session.speculate({ tool: "write", input: { path: "shared.txt", content: "v1" } });
		expect((await h1.completion).status).toBe("completed");
		const h2 = session.speculate({ tool: "write", input: { path: "shared.txt", content: "v1" } });
		expect(await h2.completion).toMatchObject({ status: "completed", served: true });
		const detour = session.speculate({ tool: "write", input: { path: "detour.txt", content: "v1" } });
		expect((await detour.completion).status).toBe("completed");
		expect(session.snapshot().branchEntries).toBe(1); expect(disposed).not.toContain(detour.runID);
		const fromDetour = session.speculate({ tool: "write", input: { path: "detour-2.txt", content: "v2" } }, { after: detour.runID });
		expect(await fromDetour.completion).toMatchObject({ status: "completed", output: "v2" });
		const childFromFirst = session.speculate({ tool: "write", input: { path: "shared.txt", content: "v2" } }, { after: h1.runID });
		expect(await childFromFirst.completion).toMatchObject({ status: "completed", output: "v2" });
		for (const h of [fromDetour, detour]) session.release(h.runID);
		await session.flush(); expect(disposed).toContain(detour.runID);
		for (const h of [childFromFirst, h1, h2]) session.release(h.runID);
		await session.flush();
		const flight = session.speculate(read("oversize-flight.txt")); await flightGate.entered;
		const joined = session.execute(read("oversize-flight.txt")); await authGate.entered;
		flightGate.release(); expect((await flight.completion).status).toBe("completed");
		session.release(flight.runID); expect(session.snapshot()).toMatchObject({ resultEntries: 0, resultBytes: 0 });
		authGate.release(); expect(await joined).toMatchObject({ output: "x".repeat(32768), served: true });
		expect(flightBuilds).toBe(1);
		expect((await session.execute(read("oversize-flight.txt"))).served).toBe(false);
		expect(flightBuilds).toBe(2);
		maxEntries = 4;
		for (const p of ["small-1.txt", "snap-good.txt", "snap-exhausted.txt"]) {
			await session.speculate(read(p)).completion;
			expect((await session.execute(read(p))).served).toBe(true);
		}
		expect(await session.execute(read("derived-small.txt"))).toMatchObject({ output: "small derived file", served: true });
		expect((await session.execute(read("huge-view.txt"))).served).toBe(true);
		const bigSpec = session.speculate(read("oversize.txt")); await bigSpec.completion; session.release(bigSpec.runID);
		expect(await session.execute(read("small-1.txt"))).toMatchObject({ output: "small original", served: true });
		expect(await session.execute(read("derived-small.txt"))).toMatchObject({ output: "small derived file", served: true, reusedInterval: true });
	} finally { bash.release(); flightGate.release(); authGate.release(); await session.close(); }

	const dir = await directories.create();
	const names = ["alpha", "beta"];
	for (const name of names) await writeFile(path.join(dir, name), name[0]!.repeat(32768));
	await writeFile(path.join(dir, "small.txt"), "hello\n");
	let hostCap = 1;
	let hostBytes = 8192;
	let useDrafter = false;
	const spiedRead = createReadTool(dir);
	const readSpy = vi.spyOn(spiedRead, "execute");
	const sandbox = new WorkspaceSandboxService();
	const fork = createActorForkPlanSource();
	const host = systemHost(
		dir,
		[createWriteTool(dir), spiedRead],
		{
			actorForkPlanSource: fork,
			executionWorlds: [sandbox.createExecutionWorld(), resourceWorld()],
			complete: async (_model, context) => {
				const results = context.messages.filter((m) => m.role === "toolResult");
				if (!results.length) return toolUse("write", { path: "dep.txt", content: "chained\n" }, { id: "dw" });
				if (results.length === 1) return toolUse("read", { path: "dep.txt" }, { id: "dr" });
				return fauxAssistantMessage("done");
			},
			getSettings: () => ({
				enabled: true, drafterEnabled: useDrafter, drafterMaxDepth: 1, candidateLimit: 2, maxConcurrentActions: 2,
				resourceCacheMaxEntries: hostCap, resourceCacheMaxBytes: hostBytes,
				patternAware: { enabled: false }, prepareObservedOperations: false,
				selfSpeculation: { enabled: true, forkEnabled: true, forkActionEnabled: true, forkTransport: "sidecar" },
			}),
		},
	);
	try {
		await host.start("turn-1");
		const previewSignal = new AbortController();
		for (const name of names) expect((await (await host.preview("read", { path: name }, previewSignal.signal, `p-${name}`))?.completion)?.status).toBe("completed");
		previewSignal.abort(); await host.finish();
		expect(host.events.at(-1)?.cache).toMatchObject({ resultEntries: 0, resultBytes: 0 });
		await host.start("turn-2");
		for (const name of names) await host.execute("read", { path: name }, undefined, `a-${name}`);
		expect(host.fallbacks).toHaveLength(2); await host.finish();
		hostBytes = 65536; readSpy.mockClear(); host.fallbacks.length = 0;
		fork.startTurn("t-wr"); await host.start("t-wr");
		fork.publish("t-wr", [{ id: "g", calls: [{ id: "w", index: 0, tool: "write", input: { path: "note.txt", content: "fresh\n" } }] }]);
		await host.ready(["note.txt"]);
		await host.execute("write", { path: "note.txt", content: "fresh\n" }, undefined, "aw");
		expect((await host.execute("read", { path: "note.txt" }, undefined, "ar")).content[0]).toMatchObject({ type: "text", text: expect.stringContaining("fresh") });
		expect(readSpy).not.toHaveBeenCalled();
		expect(host.actors.at(-1)?.settlement.provider).toMatchObject({ kind: "speculative", match: { kind: "inputs" } });
		await host.finish();
		hostCap = 512; fork.startTurn("t-roots"); await host.start("t-roots");
		fork.publish("t-roots", [{ id: "roots", calls: [
			{ id: "w1", index: 0, tool: "write", input: { path: "r1.txt", content: "one\n" } },
			{ id: "w2", index: 1, tool: "write", input: { path: "r2.txt", content: "two\n" } },
		] }]);
		await host.ready(["r1.txt", "r2.txt"]);
		await host.execute("write", { path: "r1.txt", content: "one\n" }, undefined, "aw1");
		expect((await (await host.preview("read", { path: "small.txt" }, undefined, "ps"))?.completion)?.status).toBe("completed");
		await host.finish();
		expect(host.events.at(-1)?.cache).toMatchObject({ branchEntries: 1, resultEntries: 3 });
		await host.start("t-roots-2");
		await host.execute("read", { path: "small.txt" }, undefined, "as");
		await host.execute("write", { path: "r2.txt", content: "two\n" }, undefined, "aw2");
		expect(host.fallbacks).toEqual([]);
		expect(host.actors.at(-1)?.settlement.provider).toMatchObject({ kind: "speculative", match: { kind: "exact" } });
		await host.finish();
		useDrafter = true; await host.start("t-dep"); await host.ready(2, "drafter"); await host.finish();
		expect(host.events.at(-1)?.cache.branchEntries).toBe(2);
		useDrafter = false; await host.start("t-dep-2");
		await host.execute("write", { path: "dep.txt", content: "chained\n" }, undefined, "adw");
		await host.execute("read", { path: "dep.txt" }, undefined, "adr");
		expect(host.actors.at(-1)?.settlement.provider).toMatchObject({ kind: "speculative", match: { kind: "exact" } });
		expect(host.actors.at(-1)?.computation?.hiddenComputeMs).toBeGreaterThan(0);
	} finally { await host.dispose(); await sandbox.dispose(); }
});
test("exclusive_branch enforces preparation/unadoptable fast-abort, in-flight join, and peer dedup", async () => {
	const route: SpeculativeExecutionRoute = {
		backend: "linux_process_reuse",
		fingerprint: "sandbox",
		scope: "runtime",
		isolation: "runtime_sandbox",
		reuse: "exclusive_branch",
	};
	const gates = { running: gated(), unadopt: gated(), prep: gated() };
	const rejections: string[] = [];
	const session = new LocalExecutionSession<string>({
		settings: () => ({ maxConcurrentActions: 4, resourceCacheMaxEntries: 16, resourceCacheMaxBytes: 4096 }),
		key: async (call) => PI_ACTION_SEMANTICS.buildKey(call.tool, call.input, process.cwd(), undefined, { fingerprint: "sandbox" }),
		route: async () => route,
		authorize: async () => ({ ok: true }),
		capture: async () => undefined,
		native: async (call) => `native:${(call.input as { command: string }).command}`,
		fork: async (call, _key, _route, _runID, signal, resources) => {
			const cmd = (call.input as { command: string }).command;
			if (cmd === "prep-fast") {
				resources.onPreparationStart?.();
				await Promise.race([gates.prep.wait(), aborted(signal, gates.prep)]);
				signal.throwIfAborted();
			}
			resources.onExecutionReady?.();
			if (cmd === "running") {
				await Promise.race([gates.running.wait(), aborted(signal, gates.running)]);
			} else {
				resources.onUnadoptable?.("mutable_host_input");
				await Promise.race([gates.unadopt.wait(), aborted(signal, gates.unadopt)]);
			}
			signal.throwIfAborted();
			return {
				...capturedText("spec", async () => "spec"),
				backend: route.backend,
				compatibility: { status: "compatible", backend: route.backend, executionFingerprint: route.fingerprint },
				resources: [],
				commit: async () => "spec",
				dispose: async () => {},
			};
		},
		rejection: (_call, r) => { rejections.push(r.cause.code); },
	});
	try {
		const prepCall: ExecutionCall = { tool: "bash", input: { command: "prep-fast" } };
		const hp = session.speculate(prepCall);
		await gates.prep.entered;
		const tp0 = performance.now();
		expect(await session.execute(prepCall)).toMatchObject({ output: "native:prep-fast", served: false });
		expect(performance.now() - tp0).toBeLessThan(120);
		expect(rejections).toContain("preparation_incomplete");
		await hp.completion;

		const runCall: ExecutionCall = { tool: "bash", input: { command: "running" } };
		const h1 = session.speculate(runCall);
		const h2 = session.speculate(runCall);
		await gates.running.entered;
		setTimeout(() => gates.running.release(), 40);
		expect(await session.execute(runCall)).toMatchObject({ output: "spec", served: true });
		await Promise.all([h1.completion, h2.completion]);

		const badCall: ExecutionCall = { tool: "bash", input: { command: "bad" } };
		const h3 = session.speculate(badCall);
		await gates.unadopt.entered;
		const t0 = performance.now();
		expect(await session.execute(badCall)).toMatchObject({ output: "native:bad", served: false });
		expect(performance.now() - t0).toBeLessThan(150);
		expect(rejections).toContain("process_provenance_indeterminate");
		await h3.completion;
	} finally {
		gates.prep.release();
		gates.running.release();
		gates.unadopt.release();
		await session.close();
	}
});
test("pattern_aware learns observation resource coverage across varying slice args without suppressing drafter", () => {
	const cwd = process.cwd();
	const store = new PatternAwareStore(PATTERN_AWARE_DEFAULTS, undefined, patternAwareActionSemantics(PI_ACTION_SEMANTICS, cwd));
	for (const [turn, file, extra] of [
		["t1", "a.ts", {}],
		["t2", "b.ts", { offset: 120, limit: 60 }],
		["t3", "c.ts", { offset: 10, limit: 50 }],
	] as const) {
		store.observe({ sessionID: "s1", turnID: turn + "a", tool: "bash", input: { command: "grep " + file }, outcome: "success", outputPaths: [file], durationMs: 5 });
		store.observe({ sessionID: "s1", turnID: turn + "b", tool: "read", input: { path: file, ...extra }, outcome: "success", durationMs: 2 });
	}
	store.observe({ sessionID: "s1", turnID: "t4a", tool: "bash", input: { command: "grep d.ts" }, outcome: "success", outputPaths: ["d.ts"], durationMs: 5 });
	const [cand] = store.predict("s1");
	expect(cand).toMatchObject({ tool: "read", input: { path: "d.ts" }, inputCoverage: true, horizon: 0 });
	const [afterCand] = store.predictAfterBatch("s1", [{ sessionID: "s1", turnID: "t5a", tool: "bash", input: { command: "grep e.ts" }, outcome: "success", outputPaths: ["e.ts"], durationMs: 5 }]);
	expect(afterCand).toMatchObject({ tool: "read", input: { path: "e.ts" }, horizon: 1, latestHorizon: 1, inputCoverage: true });
	for (let i = 0; i < 3; i++)
		store.settled(cand!.patternID, { prediction: { id: "p" + i, source: "pattern_aware", proposalID: "g", actionID: "a" }, observation: "observed", actorAction: { id: "x", sequence: i + 1, turnID: "t" }, match: { matched: false } }, true);
	for (let i = 0; i < 2; i++)
		store.settled(cand!.patternID, { prediction: { id: "m" + i, source: "pattern_aware", proposalID: "g", actionID: "a" }, observation: "observed", actorAction: { id: "x", sequence: i + 4, turnID: "t" }, match: { matched: false } }, false);
	expect(store.predict("s1")[0]?.score).toBeGreaterThan(0);
	const fork = createActorForkPlanSource();
	fork.startTurn("t-defer");
	fork.bindActorRequest("t-defer");
	// Structural paragraph boundary defers each thinking probe until a thinking paragraph completes.
	expect(fork.observeActorDelta("t-defer", { type: "thinking_delta", contentIndex: 0, delta: "a\n", partial: {} as never })).toBeUndefined();
	const first = fork.observeActorDelta("t-defer", { type: "thinking_delta", contentIndex: 0, delta: "\n", partial: {} as never });
	expect(first).toMatchObject({ attempt: 1, outputChunks: 2, reasoning: "a\n\n" });
	expect(fork.observeActorDelta("t-defer", { type: "thinking_delta", contentIndex: 0, delta: "b\n", partial: {} as never })).toBeUndefined();
	expect(fork.finishProbe("t-defer")).toBe(false);
	expect(fork.claimPendingProbe("t-defer")).toBeUndefined();
	const second = fork.observeActorDelta("t-defer", { type: "thinking_delta", contentIndex: 0, delta: "\n", partial: {} as never });
	expect(second).toMatchObject({ attempt: 2, outputChunks: 4, reasoning: "a\n\nb\n\n" });
	expect(fork.observeActorDelta("t-defer", { type: "thinking_delta", contentIndex: 0, delta: "c\n\n", partial: {} as never })).toBeUndefined();
	expect(fork.finishProbe("t-defer")).toBe(false);
	expect(fork.claimPendingProbe("t-defer")).toMatchObject({ attempt: 3, outputChunks: 5, reasoning: "a\n\nb\n\nc\n\n" });
	expect(fork.finishProbe("t-defer")).toBe(false);
	expect(fork.claimPendingProbe("t-defer")).toBeUndefined();
});
test("speculative observation preview reuses cached inputs from an earlier predictor and preserves producer credit", async () => {
	const dir = await directories.create();
	await writeFile(path.join(dir, "sample.txt"), "l1\nl2\nl3\nl4\n");
	const reader = createReadTool(dir);
	const readSpy = vi.spyOn(reader, "execute");
	const fork = createActorForkPlanSource();
	const host = systemHost(dir, [reader], {
		actorForkPlanSource: fork, executionWorlds: [resourceWorld()],
		getSettings: () => ({
			enabled: true, drafterEnabled: false, patternAware: { enabled: false },
			selfSpeculation: { enabled: true, forkEnabled: true, forkActionEnabled: true, forkTransport: "sidecar" },
		}),
	});
	try {
		fork.startTurn("t-inputs");
		await host.start("t-inputs");
		fork.publish("t-inputs", [{ id: "g", calls: [{ id: "r1", index: 0, tool: "read", input: { path: "sample.txt", offset: 1, limit: 2 } }] }]);
		await host.ready(["sample.txt"], "self-speculation");
		const preview = await host.preview("read", { path: "sample.txt", offset: 3, limit: 2 });
		expect(await preview?.completion).toMatchObject({ status: "completed", served: true, reuseKind: "inputs" });
		expect((await host.execute("read", { path: "sample.txt", offset: 3, limit: 2 })).content[0]).toMatchObject({ text: expect.stringContaining("l3\nl4") });
		expect(readSpy).not.toHaveBeenCalled();
		expect(host.events.filter((e) => e.type === "candidate" && e.state.status === "succeeded")).toHaveLength(1);
		expect(host.actors.at(-1)?.settlement.provider).toMatchObject({ kind: "speculative", match: { kind: "inputs" } });
		expect(host.fallbacks).toEqual([]);
	} finally { await host.dispose(); }
});
test("authoritative preview preempts speculative slots, adopted root writes allow post-release continuation, and pattern_aware separates templates from exact repeats", async () => {
	const store = new PatternAwareStore(PATTERN_AWARE_DEFAULTS);
	store.observe({ sessionID: "p", turnID: "t1", tool: "grep", input: { pattern: "x" }, outputPaths: ["a.ts"], durationMs: 1, outcome: "success" });
	store.observe({ sessionID: "p", turnID: "t2", tool: "read", input: { path: "a.ts" }, durationMs: 1, outcome: "success" });
	store.observe({ sessionID: "p", turnID: "t3", tool: "grep", input: { pattern: "y" }, outputPaths: ["b.ts"], durationMs: 1, outcome: "success" });
	expect(store.predict("p").map((c) => c.input)).toEqual([{ path: "b.ts" }]);
	const slowStarted = Promise.withResolvers<void>();
	const session = new LocalExecutionSession<string>({
		settings: () => ({ maxConcurrentActions: 1, resourceCacheMaxEntries: 16, resourceCacheMaxBytes: 1 << 20 }),
		effect: (k) => (k.tool === "write" ? "workspace_mutation" : "observation"),
		authoritative: (c) => c.id === "preview",
		key: async (c) => PI_ACTION_SEMANTICS.buildKey(c.tool, c.input, process.cwd(), "memory", { fingerprint: shared.fingerprint }),
		route: async (c) => (c.tool === "write" ? exclusive : shared),
		authorize: async () => ({ ok: true }),
		fork: async (c, _k, _r, _id, sig) =>
			c.input.path === "slow"
				? (slowStarted.resolve(), new Promise<WorldBranch<string>>((_, rej) => sig.addEventListener("abort", () => rej(new Error("aborted")))))
				: capturedText(String(c.input.path), async () => String(c.input.path)),
		capture: async () => undefined,
		native: async (c) => String(c.input.path),
	});
	try {
		const spec = session.speculate({ tool: "read", input: { path: "slow" }, id: "guess" });
		await slowStarted.promise;
		const prev = session.speculate({ tool: "write", input: { path: "w", content: "1" }, id: "preview" });
		expect(await prev.completion).toMatchObject({ status: "completed", output: "w" });
		expect((await spec.completion).status).not.toBe("completed");
		expect((await session.execute({ tool: "write", input: { path: "w", content: "1" } })).served).toBe(true);
		session.release(prev.runID);
		const cont = session.speculate({ tool: "read", input: { path: "next" }, id: "cont" }, { after: prev.runID });
		expect(await cont.completion).toMatchObject({ status: "completed", output: "next" });
	} finally { await session.close(); }
});
test("in-flight unbounded actor lookahead survives read-only bash into next turn and evicts on workspace mutation", async () => {
	const dir = await directories.create();
	await writeFile(path.join(dir, "f.txt"), "v1\n");
	const bashGate = Promise.withResolvers<void>();
	let lookaheadRequests = 0;
	const bashTool = {
		name: "bash", label: "bash", description: "run",
		parameters: { type: "object", properties: { command: { type: "string" } }, required: ["command"] },
		execute: async (_id: string, args: unknown) => {
			const cmd = String((args as { command: string }).command);
			if (cmd === "readonly") await bashGate.promise;
			if (cmd === "mutate") await writeFile(path.join(dir, "f.txt"), "v2\n");
			return { content: [fauxText("ok")], details: {} };
		},
	};
	const host = systemHost(dir, [bashTool as never, createReadTool(dir)], {
		executionWorlds: [resourceWorld()],
		getSettings: () => ({ enabled: true, drafterEnabled: true, patternAware: { enabled: false } }),
		complete: async (_m, ctx, opts) => {
			if (!ctx.messages.some((m) => m.role === "toolResult" && m.toolCallId.startsWith("inflight:")))
				return toolUse("bash", { command: "unrelated" });
			lookaheadRequests++;
			const res = toolUse("read", { path: "f.txt" });
			opts?.onToolCall?.(res.content[0] as never);
			return res;
		},
	});
	try {
		await host.start("t1");
		const exec1 = host.execute("bash", { command: "readonly" });
		await expect.poll(() => lookaheadRequests).toBe(1);
		await host.ready(["f.txt"], "drafter");
		bashGate.resolve();
		await exec1;
		await host.finish();
		await host.start("t2");
		expect((await host.execute("read", { path: "f.txt" })).content[0]).toMatchObject({ text: expect.stringContaining("v1") });
		expect(host.actors.at(-1)?.settlement.provider).toMatchObject({ kind: "speculative" });
		await host.execute("bash", { command: "mutate" });
		await host.finish();
		await host.start("t3");
		expect((await host.execute("read", { path: "f.txt" })).content[0]).toMatchObject({ text: expect.stringContaining("v2") });
	} finally { await host.dispose(); }
});
