import { writeFile } from "node:fs/promises";
import path from "node:path";
import { createBashTool, createReadTool, createWriteTool } from "@earendil-works/pi-coding-agent";
import { fauxText } from "@earendil-works/pi-ai";
import { createActorForkPlanSource } from "../src/self-speculation.ts";
import { afterEach, expect, test } from "vitest";
import type { AgentExecutionWorld } from "../src/agent-execution-world.ts";
import { resourceWorld, systemHost, expectHiddenCompute } from "./agent-system-fixture.ts";
import { temporaryDirectories } from "./filesystem.ts";
import { gated } from "./async.ts";
import { textOutput } from "./linux-process-fixture.ts";
import {
	createCompletedProcessExecutionWorld,
	createRestorableProcessExecutionWorld,
	createLinuxProcessExecutionWorld,
} from "../src/linux-process-world.ts";
import {
	registerExecutionWorld,
	UNRESTRICTED_PROCESS_EFFECTS,
	WORKSPACE_PATH_MUTATION_EFFECTS,
	type ExecutionWorldEntry,
} from "../src/execution-world.ts";
import { zeroValidationMetrics } from "../src/settlement.ts";
import { ProcessExecutionCoordinator } from "../src/linux-process-world.ts";

const directories = temporaryDirectories("pi-host-closure-");
afterEach(directories.dispose);

test("background operation preparation releases its private branch as soon as its inputs are sealed", async () => {
	const cwd = await directories.create();
	const sealing = gated();
	let disposed = 0;
	const backend = "observed-operation";
	const output = { isError: false, result: { content: [], details: {} } };
	const world = registerExecutionWorld<AgentExecutionWorld>({
		id: backend,
		scope: "runtime",
		isolation: "runtime_sandbox",
		observeOperations: async ({ action }, execute, observe) => {
			const result = await execute();
			if (action) observe([{
				backend,
				identity: "child",
				permissionHash: action.hash,
				stale: async () => true,
				semantics: { effect: "workspace_mutation", requirements: WORKSPACE_PATH_MUTATION_EFFECTS },
			}]);
			return result;
		},
		speculation: {
			capabilities: WORKSPACE_PATH_MUTATION_EFFECTS.capabilities,
			execute: async ({ action }) => ({
				backend,
				output,
				resources: [],
				capturedBytes: 0,
				executionMetrics: {},
				compatibility: { status: "compatible", backend, executionFingerprint: action.executionFingerprint },
				validate: async () => ({ status: "valid", metrics: zeroValidationMetrics() }),
				commit: async () => output,
				takeReadInputs: async () => {
					await sealing.wait();
					return undefined;
				},
				dispose: () => {
					disposed++;
				},
			}),
		},
	}, {
		operations: ["observeOperations", "speculation"],
		verify: async () => ({ fingerprint: backend, externalEffects: "excluded" }),
	});
	await using f = systemHost(
		cwd, [createWriteTool(cwd)], { executionWorlds: [world] }, { prepareObservedOperations: true },
	);
	try {
		await f.start();
		await f.execute("write", { path: "trigger", content: "new" });
		await sealing.entered;
		expect(disposed).toBe(0);
	} finally {
		sealing.release();
	}
	await expect.poll(() => disposed).toBe(1);
});

test.for(["unregistered", "registered", "copied-completed", "copied-restorable"] as const)(
	"admits only registered execution providers (%s)",
	async (kind) => {
		const cwd = await directories.create();
		const probes: string[] = [];
		await writeFile(path.join(cwd, "input.txt"), "bound input");
		const entered = async (entry: string): Promise<never> => {
			probes.push(entry);
			throw new Error("outside resource closure");
		};
		const factories = {
			registered: createLinuxProcessExecutionWorld,
			"copied-completed": createCompletedProcessExecutionWorld,
			"copied-restorable": createRestorableProcessExecutionWorld,
		};
		const source = kind === "unregistered" ? resourceWorld() : factories[kind]({
			storeRoot: path.join(cwd, "store"),
			tools: ["read"],
			coordinator: new ProcessExecutionCoordinator({ execute: () => entered("process") }),
		});
		if (kind === "registered") {
			await using f = systemHost(cwd, [], { executionWorlds: [source] });
			expect(await f.host.executionWorldDiagnostics()).toContainEqual(
				expect.objectContaining({ id: source.id, state: "registered" }),
			);
			const status = (await f.host.executionWorldDiagnostics(true)).find((s) => s.id === source.id)!;
			expect(status.detail).not.toContain("Outside the supported resource closure");
			if (process.platform !== "linux")
				expect(status).toMatchObject({ state: "unavailable", detail: "Linux host required" });
			expect(probes).toEqual([]);
			return;
		}
		let disposed = 0;
		const outside: AgentExecutionWorld = {
			...source,
			id: kind.startsWith("copied-") ? source.id : `outside-${kind}`,
			scope: "runtime",
			isolation: "runtime_sandbox",
			speculation: {
				...resourceWorld().speculation!,
				fingerprint: () => entered("fingerprint"),
				prepare: () => entered("prepare"),
				diagnostics: () => entered("diagnostics"),
				execute: () => entered("execute"),
			},
			observation: {
				...resourceWorld().observation!,
				fingerprint: () => entered("capture-fingerprint"),
				capture: () => entered("capture"),
				diagnostics: () => entered("observation-diagnostics"),
			},
			observeOperations: () => entered("observeOperations"),
			actorFallbackSettled: () => entered("actorFallbackSettled"),
			finishTurn: () => entered("finishTurn"),
			dispose: async () => {
				disposed++;
				await source.dispose?.();
			},
		};
		await using f = systemHost(cwd, [createReadTool(cwd)], {
			executionWorlds: [outside],
		});
		await f.host.executionWorldDiagnostics(true);
		await f.start();
		expect(textOutput(await f.execute("read", { path: "input.txt" }))).toBe("bound input");
		await f.finish();
		await f.start("second");
		await f.preview("read", { path: "input.txt" });
		expect(textOutput(await f.execute("read", { path: "input.txt" }))).toBe("bound input");
		expectHiddenCompute(f.actors.at(-1)!.computation!, true);
		await f.finish();
		await f.dispose();
		expect(probes).toEqual([]);
		expect(disposed).toBe(1);
	},
);

test("qualified providers pin their methods and reject routes after stale inputs, changed evidence or retirement", async () => {
	const cwd = await directories.create();
	const source = resourceWorld();
	const input = { path: "input.txt" };
	await writeFile(path.join(cwd, input.path), "one");
	const speculation = source.speculation!;
	const checks: ExecutionWorldEntry[] = [];
	let available = true;
	let fingerprint = 1;
	let executions = 0;
	const observed: string[] = [];
	const observe = (id: string) => async <Value>(_request: unknown, execute: () => Promise<Value>) => {
		observed.push(id);
		return execute();
	};
	let disposed = 0;
	let onPrepare: (() => void | Promise<void>) | undefined = () => { fingerprint++; };
	const implementation = {
		...source,
		id: "changing-provider",
		scope: "runtime" as const,
		isolation: "runtime_sandbox" as const,
		speculation: {
			...speculation,
			prepare: async () => { await onPrepare?.(); },
			execute: async (context: Parameters<typeof speculation.execute>[0]) => {
				executions++;
				return speculation.execute(context);
			},
		},
		observeOperations: observe("changing-provider"),
		dispose: async () => {
			disposed++;
			await source.dispose?.();
		},
	};
	const qualification = {
		operations: ["speculation", "observeOperations"] as ExecutionWorldEntry[],
		verify: async ({ operation }: { operation: ExecutionWorldEntry }) => {
			checks.push(operation);
			if (!available) throw new Error("provider retired");
			return { fingerprint: String(fingerprint), externalEffects: "excluded" as const };
		},
	};
	const world = registerExecutionWorld(implementation, qualification);
	const observer = registerExecutionWorld<AgentExecutionWorld>({
		id: "observer-only",
		scope: "runtime",
		isolation: "runtime_sandbox",
		observeOperations: observe("observer-only"),
	}, {
		operations: ["observeOperations"],
		verify: async ({ operation }) => {
			expect(operation).toBe("observeOperations");
			return { fingerprint: "observer", externalEffects: "excluded" };
		},
	});
	const tools = [createReadTool(cwd), { ...createReadTool(cwd), name: "other" }];
	await using host = systemHost(cwd, tools, { executionWorlds: [world, observer] });
	const replaced = async (): Promise<never> => { throw new Error("replaced implementation"); };
	implementation.speculation.execute = replaced;
	implementation.dispose = replaced;
	qualification.operations.length = 0;
	qualification.verify = replaced;
	await host.start();
	const read = (name: string) => host.preview("read", { path: name });
	expect(await (await read("input.txt"))?.completion).toMatchObject({ status: "rejected" });
	expect(executions).toBe(0);
	onPrepare = undefined;
	expect(await (await read("input.txt"))?.completion).toMatchObject({ status: "completed" });
	expect(textOutput(await host.execute("read", input))).toBe("one");
	expect(host.fallbacks).toEqual([]);
	expectHiddenCompute(host.actors.at(-1)!.computation!, true);
	expect(executions).toBe(1);
	available = false;
	await writeFile(path.join(cwd, input.path), "two");
	expect(textOutput(await host.execute("read", input))).toBe("two");
	const beforeFallback = observed.length;
	expect(textOutput(await host.execute("other", input))).toBe("two");
	expect(observed.slice(beforeFallback)).toEqual([observer.id]);
	expect(host.fallbacks).toEqual(["other"]);
	expect(observed).not.toContain(world.id);
	expect(checks).toContain("observeOperations");
	expect(checks).not.toContain("observation");
	const diagnostics = await host.host.executionWorldDiagnostics(true);
	expect(diagnostics).toContainEqual(expect.objectContaining({ id: observer.id, state: "ready" }));
	expect(diagnostics).toContainEqual(
		expect.objectContaining({ id: world.id, state: "unavailable", detail: "provider retired" }),
	);
	available = true;
	expect(await host.host.executionWorldDiagnostics(true)).toContainEqual(
		expect.objectContaining({ id: world.id, state: "ready" }),
	);
	await writeFile(path.join(cwd, "later.txt"), "native read");
	onPrepare = () => world.dispose();
	expect(await (await read("later.txt"))?.completion).toMatchObject({ status: "rejected" });
	expect(textOutput(await host.execute("read", { path: "later.txt" }))).toBe("native read");
	expect(executions).toBe(1);
	expect(disposed).toBe(1);
	await host.finish();
	await host.dispose();
	await world.dispose();
	expect(disposed).toBe(1);
});

test("reconcileActorOutput cancels unmatched running unbounded predictions while preserving matched and observation runs", async () => {
	const cwd = await directories.create();
	await writeFile(path.join(cwd, "keep.txt"), "keep\n");
	const release = gated();
	const started = new Map<string, AbortSignal>();
	let allStarted!: () => void;
	const ready = new Promise<void>((resolve) => {
		allStarted = resolve;
	});
	const markStarted = (key: string, signal: AbortSignal) => {
		started.set(key, signal);
		if (started.size === 3) allStarted();
	};
	const backend = "mock-unbounded-reconcile";
	const unboundedWorld = registerExecutionWorld<AgentExecutionWorld>(
		{
			id: backend,
			scope: "runtime",
			isolation: "runtime_sandbox",
			speculation: {
				capabilities: UNRESTRICTED_PROCESS_EFFECTS.capabilities,
				execute: async ({ action, args, signal }) => {
					const command = String((args as { command?: string }).command ?? "");
					markStarted(`bash:${command}`, signal);
					await new Promise<void>((resolve, reject) => {
						if (signal.aborted) {
							reject(signal.reason ?? new Error("aborted"));
							return;
						}
						const onAbort = () => reject(signal.reason ?? new Error("aborted"));
						signal.addEventListener("abort", onAbort, { once: true });
						void release.wait().then(() => {
							signal.removeEventListener("abort", onAbort);
							resolve();
						});
					});
					const output = { isError: false, result: { content: [fauxText(`ran:${command}`)], details: {} } };
					return {
						backend,
						output,
						resources: [],
						capturedBytes: 0,
						executionMetrics: {},
						compatibility: { status: "compatible", backend, executionFingerprint: action.executionFingerprint },
						validate: async () => ({ status: "valid", metrics: zeroValidationMetrics() }),
						commit: async () => output,
						dispose: () => {},
					};
				},
			},
		},
		{
			operations: ["speculation"],
			verify: async () => ({ fingerprint: backend, externalEffects: "excluded" }),
		},
	);
	const baseResource = resourceWorld();
	const gatedResource: AgentExecutionWorld = {
		...baseResource,
		speculation: {
			...baseResource.speculation!,
			execute: async (context) => {
				markStarted(`read:${String((context.args as { path?: string }).path ?? "")}`, context.signal);
				await release.wait();
				return baseResource.speculation!.execute(context);
			},
		},
	};
	const tools = [createBashTool(cwd), createReadTool(cwd)];
	const forkSource = createActorForkPlanSource();
	await using f = systemHost(
		cwd,
		tools,
		{
			executionWorlds: [unboundedWorld, gatedResource],
			actorForkPlanSource: forkSource,
		},
		{
			drafterEnabled: false,
			maxConcurrentActions: 4,
			selfSpeculation: {
				enabled: true,
				forkEnabled: true,
				forkActionEnabled: true,
				forkTransport: "sidecar",
			},
		},
	);
	try {
		forkSource.startTurn("turn-1");
		await f.start("turn-1");
		forkSource.publish("turn-1", [
			{
				id: "batch-1",
				calls: [
					{ id: "c-miss", index: 0, tool: "bash", input: { command: "echo miss" } },
					{ id: "c-hit", index: 1, tool: "bash", input: { command: "echo hit" } },
					{ id: "c-read", index: 2, tool: "read", input: { path: "keep.txt" } },
				],
			},
		]);
		await ready;
		await f.host.reconcileActorOutput!("turn-1", [{ tool: "bash", args: { command: "echo hit" } }], tools);
		await expect.poll(() => started.get("bash:echo miss")?.aborted).toBe(true);
		expect(started.get("bash:echo hit")?.aborted).toBe(false);
		expect(started.get("read:keep.txt")?.aborted).toBe(false);
		release.release();
		await expect.poll(() => f.completed().some((event) => event.candidate.tool === "bash")).toBe(true);
		expect(textOutput(await f.execute("bash", { command: "echo hit" }))).toBe("ran:echo hit");
		expect(f.actors.at(-1)?.settlement.provider).toMatchObject({ kind: "speculative", match: { kind: "exact" } });
		await f.finish();
	} finally {
		release.release();
	}
});
