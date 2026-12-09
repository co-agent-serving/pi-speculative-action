import { execFile } from "node:child_process";
import { aborted, promisify } from "node:util";
import { cp, mkdtemp, open, readFile, rm, writeFile } from "node:fs/promises";
import path from "node:path";
import { afterEach, expect, test, vi } from "vitest";
import { fauxText, fauxAssistantMessage, fauxToolCall } from "@earendil-works/pi-ai";
import { createBashTool, createReadTool, createWriteTool } from "@earendil-works/pi-coding-agent";
import { PI_ACTION_SEMANTICS } from "../src/action-semantics.ts";
import { SpeculativeConfiguration } from "../src/config-schema.ts";
import { LocalExecutionSession } from "../src/runtime-engine.ts";
import type { ExecutionCall, ExecutionSession, RunCompletion } from "../src/execution-session.ts";
import { registerExecutionWorld, ToolExecutionGateway, WORKSPACE_PATH_MUTATION_EFFECTS } from "../src/execution-world.ts";
import { RuntimeLifecycleLane } from "../src/runtime-lifecycle.ts";
import type { SpeculativeExecutionRoute, WorldBranch, ToolSettlement } from "../src/execution-world.ts";
import { createActorForkPlanSource } from "../src/self-speculation.ts";
import { PATTERN_AWARE_DEFAULTS, PatternAwareStore } from "../src/pattern-aware.ts";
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
const shared: SpeculativeExecutionRoute = {
	backend: "memory",
	fingerprint: "memory",
	scope: "fallback",
	isolation: "resource_snapshot",
	reuse: "shared_result",
};
const exclusive: SpeculativeExecutionRoute = {
	...shared,
	isolation: "workspace_branch",
	reuse: "exclusive_branch",
};

function capturedText(output: string, readCurrent: () => Promise<string>): WorldBranch<string> {
	return {
		backend: shared.backend,
		output,
		resources: [],
		capturedBytes: Buffer.byteLength(output),
		executionMetrics: {},
		compatibility: { status: "compatible", backend: shared.backend, executionFingerprint: shared.fingerprint },
		validate: async () => (await readCurrent()) === output
			? { status: "valid", metrics: zeroValidationMetrics() }
			: { status: "stale", cause: cause("freshness", "changed"), metrics: zeroValidationMetrics() },
		commit: async () => output,
		dispose() {},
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
		const first = session.speculate(read("A"));
		const second = session.speculate(read("A"));
		await gate.entered;
		expect(await session.speculate(read("B")).completion).toMatchObject({
			status: "rejected",
			reason: "concurrency_limit",
		});
		expect(await session.speculate(read("dependent"), { after: first.runID }).completion).toMatchObject({
			status: "rejected",
			reason: "concurrency_limit",
		});
		session.release(first.runID);
		session.release(first.runID);
		expect(await first.completion).toMatchObject({ status: "cancelled" });
		expect(await session.execute(read("B"))).toMatchObject({ served: false });
		const actor = session.execute(read("A"));
		gate.release();
		expect(await second.completion).toMatchObject({ status: "completed", output: "original" });
		const produced = await actor;
		expect(produced).toMatchObject({ served: true, reuseKind: "exact", output: "original" });
		session.release(second.runID);
		for (let i = 0; i < 12; i++) await session.execute(read(String(i)));
		expect(await session.execute(read("A"))).toMatchObject({
			served: true,
			producerRunID: produced.producerRunID,
		});
		expect(await session.speculate(read("B")).completion).toMatchObject({
			status: "completed",
			served: true,
			reuseKind: "exact",
		});
		const authoritative = session.execute(read("actor-first"));
		await captureGate.entered;
		const secondActor = session.execute(read("actor-first"));
		const follower = session.speculate(read("actor-first"));
		captureGate.release();
		await actorGate.entered;
		actorGate.release();
		expect(await authoritative).toMatchObject({ served: false });
		expect(await secondActor).toMatchObject({ served: true, reuseKind: "exact" });
		expect(native.mock.calls.filter(([call]) => call.input.path === "actor-first")).toHaveLength(1);
		expect(await follower.completion).toMatchObject({
			status: "completed",
			served: true,
			reuseKind: "exact",
		});
		expect(forks).toBe(1);
		await writeFile(path.join(cwd, "A"), "changed");
		expect(await session.execute(read("A"))).toMatchObject({ served: false, output: "changed" });
		expect(await session.speculate(read("A")).completion).toMatchObject({
			status: "completed",
			served: true,
			output: "changed",
		});
	} finally {
		gate.release();
		captureGate.release();
		actorGate.release();
		await session.close();
	}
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

test.each([true, false])("credits two exact predictions by the returned producer (merged: %s)", async (merged) => {
	const finished = Promise.withResolvers<void>();
	const actorWaiting = Promise.withResolvers<void>();
	const bothIssued = Promise.withResolvers<void>();
	const aliasReceipt = Promise.withResolvers<void>();
	const credited = Promise.withResolvers<void>();
	const feedback: Array<[string, string, boolean]> = [];
	const value = {
		output: output("file"),
		toolExecution: interval(),
		producerRunID: "run-1",
		reuseKind: "exact" as const,
	};
	let handles = 0;
	const session: ExecutionSession<ToolSettlement> = {
		speculate() {
			const second = ++handles === 2;
			if (second) bothIssued.resolve();
			return {
				runID: "run-" + handles,
				completion: finished.promise.then(async () => {
					if (second) await aliasReceipt.promise;
					const producerRunID = second && !merged ? "run-2" : value.producerRunID;
					return { ...value, status: "completed", served: second && merged, producerRunID };
				}),
			};
		},
		async execute() {
			actorWaiting.resolve();
			await finished.promise;
			return { ...value, served: true };
		},
		release() {},
		async flush() {},
		async close() {},
	};
	const fork = createActorForkPlanSource();
	const host = systemHost("/virtual", [createReadTool("/virtual")], {
		executionSession: session,
		actorForkPlanSource: fork,
		getSettings: () => ({
			enabled: true,
			drafterEnabled: true,
			candidateLimit: 1,
			drafterMaxDepth: 0,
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
		fork.publish("turn", [
			{ id: "peer", calls: [{ id: "forked", index: 0, tool: "read", input: { path: "same" } }] },
		]);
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
	const entered = Promise.withResolvers<void>();
	const finish = Promise.withResolvers<void>();
	const crossDone = Promise.withResolvers<RunCompletion<ToolSettlement>>();
	const releaseGate = Promise.withResolvers<void>();
	const sessionClosed = Promise.withResolvers<void>();
	const order: string[] = [];
	const fork = createActorForkPlanSource();
	vi.spyOn(fork.source, "start").mockImplementation((turn) => {
		if (turn.startInput.turnID === "t-first")
			void turn.issue({ source: "self-speculation", group: "g", id: "c", tool: "read", input: { path: "hold-cross.txt" }, horizon: 2 });
		if (turn.startInput.turnID === "turn")
			void turn.request("drafter", "continuation", turn.signal, async () => 1);
	});
	let activeSlot: string | undefined;
	const slotAttempts = new Map<string, number>();
	const host = systemHost("/virtual", [createReadTool("/virtual")], {
		actorForkPlanSource: fork,
		complete: vi.fn(),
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
					if (n === 1) {
						order.push("retry_1");
						throw new Error("first release failed");
					}
					order.push("retry_2_start");
					await releaseGate.promise;
					order.push("retry_2_end");
					return;
				}
				if (id === "reject.txt") {
					throw new Error("release transport closed");
				}
				order.push("release_start");
				await releaseGate.promise;
				order.push("release_end");
			},
			async flush() {},
			async close() {
				order.push("close");
				sessionClosed.resolve();
			},
		},
		getSettings: () => ({ enabled: true, drafterEnabled: false }),
	});
	host.host.runtime.subscribe({
		source_request: async ({ request }) => {
			if (request.request.kind !== "continuation" || request.request.turnID !== "turn") return;
			entered.resolve();
			await finish.promise;
			order.push("continuation");
		},
		turn_finished: ({ startInput }) => {
			if (startInput.turnID === "t-second") order.push("finish_second");
			if (startInput.turnID === "t-hang-2") order.push("finish_hang_2");
		},
		session_closed: () => { order.push("closed"); },
	});
	const preview = async (name: string, id: string) => (await host.preview("read", { path: name }, undefined, id))?.completion;
	try {
		await host.start("t-retry-1");
		await preview("slot-later.txt", "pr");
		await host.finish();
		expect(slotAttempts.get("slot-later.txt")).toBe(1);
		await host.start("t-retry-2");
		expect((await preview("slot-probe.txt", "pr2"))?.status).toBe("rejected");
		await host.finish();
		expect(slotAttempts.get("slot-later.txt")).toBe(2);

		await host.start("t-slot");
		expect((await preview("slot-old.txt", "ps"))?.status).toBe("completed");
		expect((await preview("slot-repl.txt", "ps"))?.status).toBe("rejected");
		await expect.poll(() => slotAttempts.get("slot-old.txt")).toBe(1);
		await host.finish();
		expect(slotAttempts.get("slot-old.txt")).toBe(2);

		await host.start("t-hang-1");
		await preview("retry-hang.txt", "ph");
		await host.finish();
		await host.start("t-hang-2");
		await host.finish();
		expect(order).toEqual(["retry_1", "retry_2_start", "finish_hang_2"]);

		await host.start("t-first");
		await host.finish(true);
		await host.start("t-second");
		crossDone.resolve(okCompletion("hold-cross.txt"));
		await expect.poll(() => order).toContain("release_start");
		await host.finish();
		expect(order).toEqual(["retry_1", "retry_2_start", "finish_hang_2", "release_start", "finish_second"]);

		await host.start("turn");
		await entered.promise;
		expect((await preview("slot-next.txt", "pn"))?.status).toBe("completed");
		await preview("reject.txt", "rej");
		const closed = host.dispose();
		expect(order).not.toContain("close");
		releaseGate.resolve();
		await sessionClosed.promise;
		finish.resolve();
		await closed;
		expect(order.indexOf("close")).toBeGreaterThan(order.indexOf("retry_2_end"));
		expect(order.indexOf("close")).toBeGreaterThan(order.indexOf("release_end"));
		expect(order.slice(-2)).toEqual(["continuation", "closed"]);
	} finally {
		crossDone.resolve({ status: "cancelled", reason: "closed" });
		releaseGate.resolve();
		finish.resolve();
		await host.dispose();
	}
});

test("issues both Drafter calls before a slow scope reply and continues from their ready results", async () => {
	const classify = Promise.withResolvers<void>();
	const entered = Promise.withResolvers<void>();
	const calls: unknown[] = [];
	let forecasts = 0, continuations = 0;
	const host = systemHost("/virtual", [createReadTool("/virtual")], {
		executionSession: {
			speculate(call) {
				calls.push(call.input.path);
				const runID = String(call.input.path);
				return { runID, completion: Promise.resolve(okCompletion(runID, "done")) };
			},
			execute: async () => { throw new Error("unexpected Actor call"); },
			release() {}, async flush() {}, async close() {},
		},
		getSettings: () => ({ enabled: true, drafterEnabled: true, candidateLimit: 1, drafterMaxDepth: 1 }),
		complete: async (_model, context) => {
			const privateTool = context.tools?.[0]?.name;
			if (privateTool === "speculative_continuations") {
				entered.resolve();
				await classify.promise;
				return toolUse(privateTool, { scopes: [["a"], ["b"]] });
			}
			if (privateTool === "speculative_observations") forecasts++;
			if (context.messages.some((m) => m.role === "toolResult")) {
				continuations++;
				return fauxAssistantMessage("complete");
			}
			return fauxAssistantMessage(["a", "b"].map((id) => fauxToolCall("read", { path: id }, { id })));
		},
	});
	try {
		await host.start("turn");
		await entered.promise;
		expect(calls).toEqual(["a", "b"]);
		classify.resolve();
		await expect.poll(() => continuations).toBe(2);
		expect(forecasts).toBe(0);
	} finally {
		classify.resolve();
		await host.dispose();
	}
});

test("a five-method session drives all call generators and streaming preview, including Drafter correction", async () => {
	const calls = new Map<string, string>();
	const releases = new Set<string>();
	const root = Promise.withResolvers<RunCompletion<ToolSettlement>>();
	const session: ExecutionSession<ToolSettlement> = {
		speculate(call, opts = {}) {
			expect(Object.keys(call).sort()).toEqual(["id", "input", "tool"]);
			expect(Object.keys(opts).every((k) => k === "after" || k === "signal")).toBe(true);
			const name = String(call.input.path);
			const runID = "r" + calls.size;
			calls.set(runID, name);
			return {
				runID,
				completion:
					name === "root"
						? root.promise
						: Promise.resolve(okCompletion(runID, name)),
			};
		},
		execute: vi.fn(async (call) => ({
			output: output(String(call.input.path)),
			served: true,
			reuseKind: "exact" as const,
			producerRunID: [...calls].find(([, path]) => path === call.input.path)?.[0],
			toolExecution: interval(),
		})),
		release: (id) => {
			releases.add(id);
		},
		flush: vi.fn(async () => {}),
		close: vi.fn(async () => {}),
	};
	const fork = createActorForkPlanSource();
	const policy = {
		...PATTERN_AWARE_DEFAULTS,
		enabled: true,
		maxFutureGap: 0,
		maxContextLength: 1,
		multiStepEnabled: false,
	};
	const store = new PatternAwareStore(policy);
	for (let i = 0; i < 8; i++) {
		const fact = { sessionID: String(i), turnID: "learn", durationMs: 1, outcome: "success" as const };
		store.observe({ ...fact, tool: "catalog", input: {}, outputPaths: [i + ".txt"] });
		store.observe({ ...fact, tool: "read", input: { path: i + ".txt" } });
		store.finishSession(String(i));
	}
	store.observe({
		sessionID: "live",
		turnID: "previous",
		tool: "catalog",
		input: {},
		durationMs: 1,
		outcome: "success",
		outputPaths: ["learned.txt"],
	});
	const credit = vi.spyOn(store, "settled");
	const host = systemHost("/virtual", [createReadTool("/virtual")], {
		executionSession: session,
		patternStore: store,
		actorForkPlanSource: fork,
		getSettings: () => ({
			enabled: true,
			drafterEnabled: true,
			candidateLimit: 1,
			drafterMaxDepth: 1,
			patternAware: policy,
			selfSpeculation: {
				enabled: true,
				forkEnabled: true,
				forkActionEnabled: true,
				forkTransport: "sidecar",
			},
		}),
		complete: async (_model, context) => {
			if (context.tools?.[0]?.name === "speculative_observations")
				return toolUse("speculative_observations", {
					results: [{ callID: "r", isError: false, content: [fauxText("guess")] }],
				});
			const fact = context.messages.findLast((m) => m.role === "toolResult");
			if (!fact) return toolUse("read", { path: "root" }, { id: "r" });
			if (fact.role !== "toolResult" || fact.toolCallId !== "r") return fauxAssistantMessage("done");
			return toolUse("read", {
				path: fact.content[0]?.type === "text" && fact.content[0].text === "guess" ? "wrong" : "correct",
			});
		},
	}, {}, "live");
	try {
		fork.startTurn("turn");
		await host.start("turn");
		fork.publish("turn", [
			{ id: "fork", calls: [{ id: "forked", index: 0, tool: "read", input: { path: "sidecar" } }] },
		]);
		await host.preview("read", { path: "stream" });
		await expect
			.poll(() => [...calls.values()])
			.toEqual(expect.arrayContaining(["wrong", "sidecar", "stream", "learned.txt"]));
		const rootID = [...calls].find(([, p]) => p === "root")![0];
		root.resolve(okCompletion(rootID, "actual"));
		await expect.poll(() => [...calls.values()]).toContain("correct");
		expect(releases.has([...calls].find(([, p]) => p === "wrong")![0])).toBe(true);
		await host.execute("read", { path: "learned.txt" });
		expect(credit).toHaveBeenCalledWith(
			expect.any(String),
			expect.objectContaining({ match: expect.objectContaining({ matched: true }) }),
			true,
		);
		expect(host.drafter.observations).toEqual({ forecasted: 1, compared: 1, matched: 0 });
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
		await session.flush();
		disposed.length = 0;
		maxEntries = 1;

		const h1 = session.speculate({ tool: "write", input: { path: "shared.txt", content: "v1" } });
		expect((await h1.completion).status).toBe("completed");
		const h2 = session.speculate({ tool: "write", input: { path: "shared.txt", content: "v1" } });
		expect(await h2.completion).toMatchObject({ status: "completed", served: true });
		const detour = session.speculate({ tool: "write", input: { path: "detour.txt", content: "v1" } });
		expect((await detour.completion).status).toBe("completed");
		expect(session.snapshot().branchEntries).toBe(1);
		expect(disposed).not.toContain(detour.runID);
		const fromDetour = session.speculate({ tool: "write", input: { path: "detour-2.txt", content: "v2" } }, { after: detour.runID });
		expect(await fromDetour.completion).toMatchObject({ status: "completed", output: "v2" });
		const childFromFirst = session.speculate({ tool: "write", input: { path: "shared.txt", content: "v2" } }, { after: h1.runID });
		expect(await childFromFirst.completion).toMatchObject({ status: "completed", output: "v2" });
		session.release(fromDetour.runID);
		session.release(detour.runID);
		await session.flush();
		expect(disposed).toContain(detour.runID);
		session.release(childFromFirst.runID);
		session.release(h1.runID);
		session.release(h2.runID);
		await session.flush();

		const flight = session.speculate(read("oversize-flight.txt"));
		await flightGate.entered;
		const joined = session.execute(read("oversize-flight.txt"));
		await authGate.entered;
		flightGate.release();
		expect((await flight.completion).status).toBe("completed");
		session.release(flight.runID);
		expect(session.snapshot()).toMatchObject({ resultEntries: 0, resultBytes: 0 });
		authGate.release();
		expect(await joined).toMatchObject({ output: "x".repeat(32768), served: true });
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
		const bigSpec = session.speculate(read("oversize.txt"));
		await bigSpec.completion;
		session.release(bigSpec.runID);
		expect(await session.execute(read("small-1.txt"))).toMatchObject({ output: "small original", served: true });
		expect(await session.execute(read("derived-small.txt"))).toMatchObject({ output: "small derived file", served: true, reusedInterval: true });
	} finally {
		bash.release();
		flightGate.release();
		authGate.release();
		await session.close();
	}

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
				if (context.tools?.[0]?.name === "speculative_observations") return fauxAssistantMessage("wait");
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
		previewSignal.abort();
		await host.finish();
		expect(host.events.at(-1)?.cache).toMatchObject({ resultEntries: 0, resultBytes: 0 });
		await host.start("turn-2");
		for (const name of names) await host.execute("read", { path: name }, undefined, `a-${name}`);
		expect(host.fallbacks).toHaveLength(2);
		await host.finish();

		hostBytes = 65536;
		readSpy.mockClear();
		host.fallbacks.length = 0;
		fork.startTurn("t-wr");
		await host.start("t-wr");
		fork.publish("t-wr", [{ id: "g", calls: [{ id: "w", index: 0, tool: "write", input: { path: "note.txt", content: "fresh\n" } }] }]);
		await host.ready(["note.txt"]);
		await host.execute("write", { path: "note.txt", content: "fresh\n" }, undefined, "aw");
		expect((await host.execute("read", { path: "note.txt" }, undefined, "ar")).content[0]).toMatchObject({ type: "text", text: expect.stringContaining("fresh") });
		expect(readSpy).not.toHaveBeenCalled();
		expect(host.actors.at(-1)?.settlement.provider).toMatchObject({ kind: "speculative", match: { kind: "inputs" } });
		await host.finish();

		hostCap = 512;
		fork.startTurn("t-roots");
		await host.start("t-roots");
		fork.publish("t-roots", [{
			id: "roots",
			calls: [
				{ id: "w1", index: 0, tool: "write", input: { path: "r1.txt", content: "one\n" } },
				{ id: "w2", index: 1, tool: "write", input: { path: "r2.txt", content: "two\n" } },
			],
		}]);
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

		useDrafter = true;
		await host.start("t-dep");
		await host.ready(2, "drafter");
		await host.finish();
		expect(host.events.at(-1)?.cache.branchEntries).toBe(2);
		useDrafter = false;
		await host.start("t-dep-2");
		await host.execute("write", { path: "dep.txt", content: "chained\n" }, undefined, "adw");
		await host.execute("read", { path: "dep.txt" }, undefined, "adr");
		expect(host.actors.at(-1)?.settlement.provider).toMatchObject({ kind: "speculative", match: { kind: "exact" } });
		expect(host.actors.at(-1)?.computation?.hiddenComputeMs).toBeGreaterThan(0);

	} finally {
		await host.dispose();
		await sandbox.dispose();
	}
});

test("aborts a stalled low-lead exclusive_branch candidate when its join budget expires and falls back natively", async () => {
	const runtimeSandbox: SpeculativeExecutionRoute = {
		backend: "linux_process_reuse",
		fingerprint: "sandbox",
		scope: "runtime",
		isolation: "runtime_sandbox",
		reuse: "exclusive_branch",
	};
	const stalled = gated();
	const rejections: string[] = [];
	let forkAborted = false;
	const cfg = new SpeculativeConfiguration({
		runtime: { exclusiveJoinWaitBaseMs: 60, exclusiveJoinWaitHeadStartMultiplier: 2 },
	});
	await cfg.run(async () => {
		const session = new LocalExecutionSession<string>({
			settings: () => ({ maxConcurrentActions: 4, resourceCacheMaxEntries: 16, resourceCacheMaxBytes: 4096 }),
			key: async (call) => PI_ACTION_SEMANTICS.buildKey(call.tool, call.input, process.cwd(), undefined, { fingerprint: "sandbox" }),
			route: async () => runtimeSandbox,
			authorize: async () => ({ ok: true }),
			capture: async () => undefined,
			native: async () => "native-fast",
			fork: async (_call, _key, _route, _runID, signal) => {
				signal.addEventListener("abort", () => {
					forkAborted = true;
				}, { once: true });
				await Promise.race([stalled.wait(), aborted(signal, stalled)]);
				signal.throwIfAborted();
				return {
					...capturedText("speculative-slow", async () => "speculative-slow"),
					resources: [],
					commit: async () => "speculative-slow",
					dispose: async () => {},
				};
			},
			rejection: (_call, rejection) => {
				rejections.push(rejection.cause.code);
			},
		});
		try {
			const call: ExecutionCall = { tool: "bash", input: { command: "echo slow-in-sandbox" } };
			const handle = session.speculate(call);
			await stalled.entered;
			const result = await session.execute(call);
			expect(result).toMatchObject({ output: "native-fast", served: false });
			expect(rejections).toContain("join_budget_exceeded");
			expect(forkAborted).toBe(true);
			await handle.completion;
		} finally {
			stalled.release();
			await session.close();
		}
	});
});

test("caps head-start-scaled exclusive_branch join wait at exclusiveJoinWaitMaxMs", async () => {
	const runtimeSandbox: SpeculativeExecutionRoute = {
		backend: "linux_process_reuse",
		fingerprint: "sandbox",
		scope: "runtime",
		isolation: "runtime_sandbox",
		reuse: "exclusive_branch",
	};
	const stalled = gated();
	const rejections: string[] = [];
	const cfg = new SpeculativeConfiguration({
		runtime: {
			exclusiveJoinWaitMinHeadStartMs: 0,
			exclusiveJoinWaitBaseMs: 20,
			exclusiveJoinWaitHeadStartMultiplier: 20,
			exclusiveJoinWaitMaxMs: 90,
		},
	});
	await cfg.run(async () => {
		const session = new LocalExecutionSession<string>({
			settings: () => ({ maxConcurrentActions: 4, resourceCacheMaxEntries: 16, resourceCacheMaxBytes: 4096 }),
			key: async (call) => PI_ACTION_SEMANTICS.buildKey(call.tool, call.input, process.cwd(), undefined, { fingerprint: "sandbox" }),
			route: async () => runtimeSandbox,
			authorize: async () => ({ ok: true }),
			capture: async () => undefined,
			native: async () => "native-fast",
			fork: async (_call, _key, _route, _runID, signal) => {
				await Promise.race([stalled.wait(), aborted(signal, stalled)]);
				signal.throwIfAborted();
				return {
					...capturedText("speculative-slow", async () => "speculative-slow"),
					resources: [],
					commit: async () => "speculative-slow",
					dispose: async () => {},
				};
			},
			rejection: (_call, rejection) => {
				rejections.push(rejection.cause.code);
			},
		});
		try {
			const call: ExecutionCall = { tool: "bash", input: { command: "echo capped-join" } };
			const handle = session.speculate(call);
			await stalled.entered;
			// Accumulate ~120ms head start so un-capped 20x multiplier would wait ~2400ms,
			// while processJoinWaitMaxMs=90 caps the wait well below 500ms.
			await new Promise((resolve) => setTimeout(resolve, 120));
			const started = performance.now();
			const result = await session.execute(call);
			const elapsedMs = performance.now() - started;
			expect(result).toMatchObject({ output: "native-fast", served: false });
			expect(rejections).toContain("join_budget_exceeded");
			expect(elapsedMs).toBeLessThan(600);
			await handle.completion;
		} finally {
			stalled.release();
			await session.close();
		}
	});
});

test("applies smooth exclusiveJoinWaitBaseMs to any exclusive_branch world regardless of isolation backend", async () => {
	const fsBranch: SpeculativeExecutionRoute = {
		backend: "workspace_branch",
		fingerprint: "fs-branch",
		scope: "fallback",
		isolation: "workspace_branch",
		reuse: "exclusive_branch",
	};
	const stalled = gated();
	const rejections: string[] = [];
	const cfg = new SpeculativeConfiguration({
		runtime: {
			exclusiveJoinWaitMinHeadStartMs: 0,
			exclusiveJoinWaitBaseMs: 70,
			exclusiveJoinWaitHeadStartMultiplier: 5,
			exclusiveJoinWaitMaxMs: 3500,
		},
	});
	await cfg.run(async () => {
		const session = new LocalExecutionSession<string>({
			settings: () => ({ maxConcurrentActions: 4, resourceCacheMaxEntries: 16, resourceCacheMaxBytes: 4096 }),
			key: async (call) => PI_ACTION_SEMANTICS.buildKey(call.tool, call.input, process.cwd(), undefined, { fingerprint: "sandbox" }),
			route: async () => fsBranch,
			authorize: async () => ({ ok: true }),
			capture: async () => undefined,
			native: async () => "native-fast",
			fork: async (_call, _key, _route, _runID, signal) => {
				await Promise.race([stalled.wait(), aborted(signal, stalled)]);
				signal.throwIfAborted();
				return {
					...capturedText("speculative-slow", async () => "speculative-slow"),
					resources: [],
					commit: async () => "speculative-slow",
					dispose: async () => {},
				};
			},
			rejection: (_call, rejection) => {
				rejections.push(rejection.cause.code);
			},
		});
		try {
			const call: ExecutionCall = { tool: "bash", input: { command: "echo cold-turn-1" } };
			const handle = session.speculate(call);
			await stalled.entered;
			const started = performance.now();
			const result = await session.execute(call);
			const elapsedMs = performance.now() - started;
			expect(result).toMatchObject({ output: "native-fast", served: false });
			expect(rejections).toContain("join_budget_exceeded");
			expect(elapsedMs).toBeLessThan(500);
			await handle.completion;
		} finally {
			stalled.release();
			await session.close();
		}
	});
});

test("prewarms runtime execution worlds once per cwd during startTurn without blocking turn startup", async () => {
	const cwd = await directories.create();
	const prepareGate = gated();
	let prepareCalls = 0;
	const base = resourceWorld();
	const runtimeWorld = registerExecutionWorld(
		{
			...base,
			id: "test_runtime_prewarm",
			scope: "runtime" as const,
			isolation: "runtime_sandbox" as const,
			speculation: {
				...base.speculation!,
				tools: ["read"],
				prepare: async ({ signal }: { readonly cwd: string; readonly signal?: AbortSignal }) => {
					prepareCalls++;
					await Promise.race([prepareGate.wait(), aborted(signal!, prepareGate)]);
					signal?.throwIfAborted();
				},
			},
		},
		{ operations: ["speculation"], verify: async () => ({ fingerprint: "test-prewarm-fp", externalEffects: "excluded" as const }) },
	);
	const host = systemHost(cwd, [createReadTool(cwd)], { executionWorlds: [runtimeWorld] });
	try {
		await host.start("turn-1");
		await prepareGate.entered;
		expect(prepareCalls).toBe(1);
		prepareGate.release();
		await host.finish();
		await host.start("turn-2");
		await host.finish();
		expect(prepareCalls).toBe(1);
	} finally {
		prepareGate.release();
		await host.dispose();
	}
});

test("finishTurn immediately releases unmatched still-running unbounded predictions while preserving in-flight observations", async () => {
	const cwd = await directories.create();
	const bashPending = Promise.withResolvers<RunCompletion<ToolSettlement>>();
	const readPending = Promise.withResolvers<RunCompletion<ToolSettlement>>();
	const released: string[] = [];
	const fork = createActorForkPlanSource();
	vi.spyOn(fork.source, "start").mockImplementation((turn) => {
		if (turn.startInput.turnID === "t1") {
			void turn.issue({
				source: "self-speculation",
				group: "g-bash",
				id: "bash-1",
				tool: "bash",
				input: { command: "sleep 60" },
			});
			void turn.issue({
				source: "self-speculation",
				group: "g-read",
				id: "read-1",
				tool: "read",
				input: { path: "notes.txt" },
			});
		}
	});
	const host = systemHost(cwd, [createBashTool(cwd), createReadTool(cwd)], {
		actorForkPlanSource: fork,
		complete: vi.fn(),
		executionSession: {
			speculate(call) {
				const runID = `${call.tool}-run`;
				return {
					runID,
					completion: call.tool === "bash" ? bashPending.promise : readPending.promise,
				};
			},
			execute: vi.fn(),
			async release(id) {
				released.push(id);
			},
			async flush() {},
			async close() {},
		},
		getSettings: () => ({ enabled: true, drafterEnabled: false }),
	});
	try {
		await host.start("t1");
		await expect.poll(() => host.events.filter((e) => e.type === "source_request").length).toBeGreaterThanOrEqual(0);
		await new Promise((resolve) => setTimeout(resolve, 20));
		await host.finish();
		// Unmatched still-running bash (unbounded) must be released immediately at turn end to prevent zombie CPU hogs,
		// while in-flight read (observation) remains pending until completion.
		expect(released).toEqual(["bash-run"]);
		readPending.resolve(okCompletion("read-run"));
		await expect.poll(() => released).toEqual(["bash-run", "read-run"]);
	} finally {
		bashPending.resolve({ status: "cancelled", reason: "closed" });
		readPending.resolve({ status: "cancelled", reason: "closed" });
		await host.dispose();
	}
});

test("immediately aborts barely-started exclusive_branch below exclusiveJoinWaitMinHeadStartMs while adopting settled branches", async () => {
	const runtimeSandbox: SpeculativeExecutionRoute = {
		backend: "linux_process_reuse",
		fingerprint: "sandbox",
		scope: "runtime",
		isolation: "runtime_sandbox",
		reuse: "exclusive_branch",
	};
	const stalled = gated();
	const rejections: string[] = [];
	let forkAborted = false;
	const cfg = new SpeculativeConfiguration({
		runtime: {
			exclusiveJoinWaitMinHeadStartMs: 250,
			exclusiveJoinWaitBaseMs: 1000,
			exclusiveJoinWaitHeadStartMultiplier: 4,
			exclusiveJoinWaitMaxMs: 5000,
		},
	});
	await cfg.run(async () => {
		const session = new LocalExecutionSession<string>({
			settings: () => ({ maxConcurrentActions: 4, resourceCacheMaxEntries: 16, resourceCacheMaxBytes: 4096 }),
			key: async (call) => PI_ACTION_SEMANTICS.buildKey(call.tool, call.input, process.cwd(), undefined, { fingerprint: "sandbox" }),
			route: async () => runtimeSandbox,
			authorize: async () => ({ ok: true }),
			capture: async () => undefined,
			native: async () => "native-fast",
			fork: async (call, _key, _route, _runID, signal) => {
				if (String(call.input.command).includes("fast")) {
					return {
						...capturedText("speculative-settled", async () => "speculative-settled"),
						backend: runtimeSandbox.backend,
						compatibility: {
							status: "compatible",
							backend: runtimeSandbox.backend,
							executionFingerprint: runtimeSandbox.fingerprint,
						},
						resources: [],
						commit: async () => "speculative-settled",
						dispose: async () => {},
					};
				}
				signal.addEventListener("abort", () => {
					forkAborted = true;
				}, { once: true });
				await Promise.race([stalled.wait(), aborted(signal, stalled)]);
				signal.throwIfAborted();
				return {
					...capturedText("speculative-slow", async () => "speculative-slow"),
					resources: [],
					commit: async () => "speculative-slow",
					dispose: async () => {},
				};
			},
			rejection: (_call, rejection) => {
				rejections.push(rejection.cause.code);
			},
		});
		try {
			// Case 1: barely-started running branch (< 250ms head start) aborts immediately without waiting 1000ms.
			const slowCall: ExecutionCall = { tool: "bash", input: { command: "echo slow-barely-started" } };
			const slowHandle = session.speculate(slowCall);
			await stalled.entered;
			const started = performance.now();
			const slowResult = await session.execute(slowCall);
			const elapsedMs = performance.now() - started;
			expect(slowResult).toMatchObject({ output: "native-fast", served: false });
			expect(rejections).toContain("join_budget_exceeded");
			expect(forkAborted).toBe(true);
			expect(elapsedMs).toBeLessThan(200);
			await slowHandle.completion;

			// Case 2: already-settled branch still adopts immediately even if elapsed < 250ms.
			const fastCall: ExecutionCall = { tool: "bash", input: { command: "echo fast-settled" } };
			const fastHandle = session.speculate(fastCall);
			await fastHandle.completion;
			const fastResult = await session.execute(fastCall);
			expect(fastResult).toMatchObject({ output: "speculative-settled", served: true });
		} finally {
			stalled.release();
			await session.close();
		}
	});

	// Case 3: lightweight workspace_branch (e.g. edit) must NOT be fast-aborted by exclusiveJoinWaitMinHeadStartMs.
	const wsBranch: SpeculativeExecutionRoute = {
		backend: "workspace_branch",
		fingerprint: "ws-edit",
		scope: "fallback",
		isolation: "workspace_branch",
		reuse: "exclusive_branch",
	};
	const editGate = gated();
	await cfg.run(async () => {
		const session = new LocalExecutionSession<string>({
			settings: () => ({ maxConcurrentActions: 4, resourceCacheMaxEntries: 16, resourceCacheMaxBytes: 4096 }),
			key: async (call) => PI_ACTION_SEMANTICS.buildKey(call.tool, call.input, process.cwd(), undefined, { fingerprint: "ws-edit" }),
			route: async () => wsBranch,
			authorize: async () => ({ ok: true }),
			capture: async () => undefined,
			native: async () => "native-edit",
			fork: async () => {
				await editGate.wait();
				return {
					...capturedText("speculative-edit", async () => "speculative-edit"),
					backend: wsBranch.backend,
					compatibility: {
						status: "compatible",
						backend: wsBranch.backend,
						executionFingerprint: wsBranch.fingerprint,
					},
					resources: [],
					commit: async () => "speculative-edit",
					dispose: async () => {},
				};
			},
		});
		try {
			const editCall: ExecutionCall = { tool: "write", input: { path: "a.txt", content: "hi" } };
			const handle = session.speculate(editCall);
			await editGate.entered;
			setTimeout(() => editGate.release(), 25);
			const result = await session.execute(editCall);
			expect(result).toMatchObject({ output: "speculative-edit", served: true });
			await handle.completion;
		} finally {
			editGate.release();
			await session.close();
		}
	});
});

test("execute immediately releases unmatched running depth-0 unbounded predictions on single-tool turns", async () => {
	const cwd = await directories.create();
	const bashPending = Promise.withResolvers<RunCompletion<ToolSettlement>>();
	const readPending = Promise.withResolvers<RunCompletion<ToolSettlement>>();
	const actorGate = gated();
	const released: string[] = [];
	const fork = createActorForkPlanSource();
	vi.spyOn(fork.source, "start").mockImplementation((turn) => {
		if (turn.startInput.turnID === "t1") {
			void turn.issue({
				source: "self-speculation",
				group: "g-bash",
				id: "bash-pred",
				tool: "bash",
				input: { command: "pytest tests/" },
			});
			void turn.issue({
				source: "self-speculation",
				group: "g-read",
				id: "read-pred",
				tool: "read",
				input: { path: "notes.txt" },
			});
		}
	});
	const host = systemHost(cwd, [createBashTool(cwd), createReadTool(cwd)], {
		actorForkPlanSource: fork,
		complete: vi.fn(),
		executionSession: {
			speculate(call) {
				const runID = `${call.tool}-run`;
				return {
					runID,
					completion: call.tool === "bash" ? bashPending.promise : readPending.promise,
				};
			},
			async execute() {
				await actorGate.wait();
				return {
					output: { result: { content: [{ type: "text", text: "ok" }], details: {} }, isError: false },
					served: false,
					toolExecution: new TimelineInterval(0, 1),
					rejections: [],
					cause: { stage: "matching", code: "no_reusable_candidate" },
				};
			},
			async release(id) {
				released.push(id);
			},
			async flush() {},
			async close() {},
		},
		getSettings: () => ({ enabled: true, drafterEnabled: false }),
	});
	try {
		await host.start("t1");
		await new Promise((resolve) => setTimeout(resolve, 20));
		const execPromise = host.execute("bash", { command: "pytest tests/specific.py" });
		await actorGate.entered;
		// Unmatched running unbounded prediction must be cancelled while the Actor bash is still executing.
		expect(released).toEqual(["bash-run"]);
		actorGate.release();
		await execPromise;
		await host.finish();
		readPending.resolve(okCompletion("read-run"));
		await expect.poll(() => released).toEqual(["bash-run", "read-run"]);
	} finally {
		actorGate.release();
		bashPending.resolve({ status: "cancelled", reason: "closed" });
		readPending.resolve({ status: "cancelled", reason: "closed" });
		await host.dispose();
	}
});

test("peer duplicate speculate joining a running exclusive branch does not block join_budget_exceeded abort or re-fork", async () => {
	const runtimeSandbox: SpeculativeExecutionRoute = {
		backend: "linux_process_reuse",
		fingerprint: "sandbox-peer",
		scope: "runtime",
		isolation: "runtime_sandbox",
		reuse: "exclusive_branch",
	};
	const cfg = new SpeculativeConfiguration({
		runtime: {
			exclusiveJoinWaitBaseMs: 60,
			exclusiveJoinWaitHeadStartMultiplier: 0,
			exclusiveJoinWaitMaxMs: 60,
			exclusiveJoinWaitMinHeadStartMs: 0,
		},
	});
	const stalled = gated();
	const nativeGate = gated();
	let forkCount = 0;
	let firstAborted = false;
	const rejections: string[] = [];
	await cfg.run(async () => {
		const session = new LocalExecutionSession<string>({
			settings: () => ({ maxConcurrentActions: 4, resourceCacheMaxEntries: 16, resourceCacheMaxBytes: 4096 }),
			key: async (call) =>
				PI_ACTION_SEMANTICS.buildKey(call.tool, call.input, process.cwd(), undefined, {
					fingerprint: "sandbox-peer",
				}),
			route: async () => runtimeSandbox,
			authorize: async () => ({ ok: true }),
			capture: async () => undefined,
			native: async () => {
				await nativeGate.wait();
				return "native-after-jbe";
			},
			fork: async (_call, _key, _route, _runID, signal) => {
				forkCount++;
				signal.addEventListener("abort", () => {
					firstAborted = true;
				}, { once: true });
				await Promise.race([stalled.wait(), aborted(signal, stalled)]);
				signal.throwIfAborted();
				return {
					...capturedText("speculative-slow", async () => "speculative-slow"),
					resources: [],
					commit: async () => "speculative-slow",
					dispose: async () => {},
				};
			},
			rejection: (_call, rejection) => {
				rejections.push(rejection.cause.code);
			},
		});
		try {
			const call: ExecutionCall = { tool: "bash", input: { command: "g++ slow-unit.cpp" } };
			// 1. Primary speculation (e.g. self-speculation) starts running in sandbox.
			const primary = session.speculate(call);
			await stalled.entered;
			// 2. Peer speculation (e.g. actor_preview) arrives for the exact same key and joins primary.
			const peer = session.speculate(call);
			await new Promise((resolve) => setTimeout(resolve, 15));
			// 3. Actor execute() arrives, hits join_budget_exceeded (60ms), must abort primary AND not wait on peer!
			const started = performance.now();
			const execPromise = session.execute(call);
			await nativeGate.entered;
			const waitToNativeMs = performance.now() - started;
			expect(firstAborted).toBe(true);
			expect(rejections).toEqual(["join_budget_exceeded"]);
			expect(waitToNativeMs).toBeLessThan(300);
			// Release native and verify peer never forked a second duplicate sandbox.
			nativeGate.release();
			const result = await execPromise;
			expect(result).toMatchObject({ output: "native-after-jbe", served: false });
			await Promise.all([primary.completion, peer.completion]);
			expect(forkCount).toBe(1);
		} finally {
			stalled.release();
			nativeGate.release();
			await session.close();
		}
	});
});

test("fast-aborts runtime_sandbox still in preparation and counts head start only from onExecutionReady", async () => {
		const route: SpeculativeExecutionRoute = {
			isolation: "runtime_sandbox",
			reuse: "exclusive_branch",
			scope: "runtime",
			backend: "linux_process_reuse",
			fingerprint: "sandbox-prep-phase-v1",
		};
		const cfg = new SpeculativeConfiguration({
			runtime: {
				exclusiveJoinWaitMinHeadStartMs: 120,
				exclusiveJoinWaitBaseMs: 800,
				exclusiveJoinWaitHeadStartMultiplier: 2.5,
				exclusiveJoinWaitMaxMs: 4000,
			},
		});
		const prepGate = gated();
		const readyGate = gated();
		let prepAborted = false;
		const rejections: string[] = [];
		await cfg.run(async () => {
			const session = new LocalExecutionSession<string>({
				settings: () => ({ maxConcurrentActions: 4, resourceCacheMaxEntries: 16, resourceCacheMaxBytes: 4096 }),
				key: async (call) =>
					PI_ACTION_SEMANTICS.buildKey(call.tool, call.input, process.cwd(), undefined, {
						fingerprint: "sandbox-prep-phase-v1",
					}),
				route: async () => route,
				authorize: async () => ({ ok: true }),
				capture: async () => undefined,
				native: async (call) => `native:${(call.input as { command: string }).command}`,
				fork: async (call, _key, _route, _runID, signal, resources) => {
					const cmd = (call.input as { command: string }).command;
					resources.onPreparationStart?.();
					if (cmd === "stuck-in-prep") {
						signal.addEventListener("abort", () => {
							prepAborted = true;
						}, { once: true });
						await Promise.race([prepGate.wait(), aborted(signal, prepGate)]);
						signal.throwIfAborted();
					} else {
						await new Promise((resolve) => setTimeout(resolve, 25));
						resources.onExecutionReady?.();
						await readyGate.wait();
						signal.throwIfAborted();
					}
					return {
						...capturedText(`spec:${cmd}`, async () => `spec:${cmd}`),
						backend: route.backend,
						compatibility: { status: "compatible", backend: route.backend, executionFingerprint: route.fingerprint },
						resources: [],
						commit: async () => `spec:${cmd}`,
						dispose: async () => {},
					};
				},
				rejection: (_call, rejection) => {
					rejections.push(rejection.cause.code);
				},
			});
			try {
				// Case 1: Candidate stayed in sandbox preparation > minHeadStartMs (150ms > 120ms),
				// but never reached onExecutionReady -> effective headStart is 0 -> fast abort!
				const prepCall: ExecutionCall = { tool: "bash", input: { command: "stuck-in-prep" } };
				const runPrep = session.speculate(prepCall);
				await prepGate.entered;
				await new Promise((resolve) => setTimeout(resolve, 150));
				const t0 = performance.now();
				const prepResult = await session.execute(prepCall);
				const prepWaitMs = performance.now() - t0;
				expect(prepResult).toMatchObject({ output: "native:stuck-in-prep", served: false });
				expect(prepAborted).toBe(true);
				expect(rejections).toEqual(["join_budget_exceeded"]);
				expect(prepWaitMs).toBeLessThan(200);
				await runPrep.completion;

				// Case 2: Candidate completes preparation and runs past minHeadStartMs -> Actor joins & adopts!
				const readyCall: ExecutionCall = { tool: "bash", input: { command: "ready-and-running" } };
				const runReady = session.speculate(readyCall);
				await readyGate.entered;
				await new Promise((resolve) => setTimeout(resolve, 150));
				const execPromise = session.execute(readyCall);
				setTimeout(() => readyGate.release(), 40);
				const readyResult = await execPromise;
				expect(readyResult).toMatchObject({ output: "spec:ready-and-running", served: true });
				await runReady.completion;
			} finally {
				prepGate.release();
				readyGate.release();
				await session.close();
			}
		});
});

test("immediately wakes Actor and skips join wait when exclusive_branch signals onUnadoptable", async () => {
	const route: SpeculativeExecutionRoute = {
		isolation: "runtime_sandbox",
		reuse: "exclusive_branch",
		scope: "runtime",
		backend: "linux_process_reuse",
		fingerprint: "sandbox-unadoptable-v1",
	};
	const cfg = new SpeculativeConfiguration({
		runtime: {
			exclusiveJoinWaitMinHeadStartMs: 0,
			exclusiveJoinWaitBaseMs: 3000,
			exclusiveJoinWaitHeadStartMultiplier: 2,
			exclusiveJoinWaitMaxMs: 5000,
		},
	});
	const preGate = gated();
	const midGate = gated();
	let triggerMidUnadoptable: ((reason: string) => void) | undefined;
	const rejections: Array<{ code: string; detail?: string }> = [];
	await cfg.run(async () => {
		const session = new LocalExecutionSession<string>({
			settings: () => ({ maxConcurrentActions: 4, resourceCacheMaxEntries: 16, resourceCacheMaxBytes: 4096 }),
			key: async (call) =>
				PI_ACTION_SEMANTICS.buildKey(call.tool, call.input, process.cwd(), undefined, {
					fingerprint: "sandbox-unadoptable-v1",
				}),
			route: async () => route,
			authorize: async () => ({ ok: true }),
			capture: async () => undefined,
			native: async (call) => `native:${(call.input as { command: string }).command}`,
			fork: async (call, _key, _route, _runID, signal, resources) => {
				const cmd = (call.input as { command: string }).command;
				resources.onExecutionReady?.();
				if (cmd === "already-unadoptable") {
					resources.onUnadoptable?.("top_evidence:mutable:/tmp/lock");
					await Promise.race([preGate.wait(), aborted(signal, preGate)]);
					signal.throwIfAborted();
				} else {
					triggerMidUnadoptable = (reason) => resources.onUnadoptable?.(reason);
					await Promise.race([midGate.wait(), aborted(signal, midGate)]);
					signal.throwIfAborted();
				}
				return {
					...capturedText(`spec:${cmd}`, async () => `spec:${cmd}`),
					backend: route.backend,
					compatibility: { status: "compatible", backend: route.backend, executionFingerprint: route.fingerprint },
					resources: [],
					commit: async () => `spec:${cmd}`,
					dispose: async () => {},
				};
			},
			rejection: (_call, rejection) => {
				rejections.push({ code: rejection.cause.code, detail: rejection.cause.detail });
			},
		});
		try {
			// Case 1: Already marked unadoptable before Actor arrives -> 0ms skip-wait!
			const preCall: ExecutionCall = { tool: "bash", input: { command: "already-unadoptable" } };
			const runPre = session.speculate(preCall);
			await preGate.entered;
			const t0 = performance.now();
			const preRes = await session.execute(preCall);
			const preWait = performance.now() - t0;
			expect(preRes).toMatchObject({ output: "native:already-unadoptable", served: false });
			expect(preWait).toBeLessThan(200);
			await runPre.completion;

			// Case 2: Marked unadoptable mid-join -> wakes Actor immediately instead of waiting 3000ms!
			const midCall: ExecutionCall = { tool: "bash", input: { command: "mid-unadoptable" } };
			const runMid = session.speculate(midCall);
			await midGate.entered;
			const t1 = performance.now();
			setTimeout(() => triggerMidUnadoptable?.("nested_trace:output_status_changed_during_execution"), 40);
			const midRes = await session.execute(midCall);
			const midWait = performance.now() - t1;
			expect(midRes).toMatchObject({ output: "native:mid-unadoptable", served: false });
			expect(midWait).toBeLessThan(400);
			expect(rejections).toEqual([
				{ code: "process_provenance_indeterminate", detail: "top_evidence:mutable:/tmp/lock" },
				{ code: "process_provenance_indeterminate", detail: "nested_trace:output_status_changed_during_execution" },
			]);
			await runMid.completion;
		} finally {
			preGate.release();
			midGate.release();
			await session.close();
		}
	});
});
