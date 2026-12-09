import { createControlledBashOperations } from "../src/linux-process-world.ts";
import { execHostText } from "../src/primitives.ts";
import { access, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import fs from "node:fs/promises";
import net from "node:net";
import { syncBuiltinESMExports } from "node:module";
import { mock } from "node:test";
import { expect, test, type TestAPI } from "vitest";
import { onExit } from "./async.ts";
import { readText } from "./filesystem.ts";
import type { AgentTool } from "@earendil-works/pi-agent-core";
import { createBashTool } from "@earendil-works/pi-coding-agent";
import { PI_ACTION_SEMANTICS } from "../src/action-semantics.ts";
import { LinuxProcessReuseBackend, type CompletedProcessReplayOptions } from "../src/linux-process-backend.ts";
import { createLinuxProcessExecutionWorld } from "../src/linux-process-world.ts";
import { PI_OPERATION_TOOLS, resolvePiToolInvocation } from "../src/pi-tool-invocation.ts";
import {
	adaptProcessToolOperations,
	definedProcessEnvironment,
	ProcessExecutionCoordinator,
	type ProcessExecutionRequest,
} from "../src/linux-process-world.ts";
import { WorkspaceSandboxService, type WorkspaceSandboxDriver } from "../src/workspace-sandbox.ts";
import {
	createAgentExecutionHost,
	type CreateSpeculativeActionHostOptions,
	type SpeculativeAgentSettingsInput,
} from "../src/agent-integration.ts";
import {
	PatternAwareStore,
	patternAwareSettings,
	patternAwareActionSemantics,
} from "../src/pattern-aware.ts";
import type { SpeculativeActionEvent } from "../src/settlement.ts";
import { testModel } from "./model.ts";
import type { ExecutionScope, WorldCheckpoint } from "../src/execution-world.ts";
import { resolveSpeculativeConfig, withSpeculativeConfig } from "../src/config-schema.ts";

export const processFixtureConfig = resolveSpeculativeConfig({
	processReuse: {
		replayAcceptedTaints: ["clock", "random", "pid_observation", "descriptor_observation"],
	},
});

function configuredProcessFixture<T extends object>(value: T): T {
	return new Proxy(value, {
		get(target, key) {
			const member = Reflect.get(target, key, target);
			if (typeof member !== "function") return member;
			return (...args: unknown[]) =>
				withSpeculativeConfig(processFixtureConfig, () => Reflect.apply(member, target, args));
		},
	});
}

export type LinuxProcessBenchmark = Readonly<Awaited<ReturnType<typeof createLinuxProcessBenchmark>>>;

export function patternProcessHost(
	fixture: LinuxProcessBenchmark,
	sessionID: string,
	settings: SpeculativeAgentSettingsInput,
	options: Partial<CreateSpeculativeActionHostOptions> = {},
	tools = [fixture.tool],
) {
	const events: SpeculativeActionEvent<string>[] = [];
	const patternStore = new PatternAwareStore(
		patternAwareSettings(settings.patternAware),
		undefined,
		patternAwareActionSemantics(PI_ACTION_SEMANTICS, fixture.workspace),
	);
	const host = createAgentExecutionHost(sessionID, {
		cwd: fixture.workspace,
		patternStore,
		config: processFixtureConfig,
		complete: async () => {
			throw new Error("unexpected inference");
		},
		preflight: () => true,
		executionWorlds: [fixture.world],
		getSettings: () => ({ enabled: true, drafterEnabled: false, ...settings }),
		resolveInvocation: (tool, input) =>
			resolvePiToolInvocation(tool, input, {
				cwd: fixture.workspace,
				environment: fixture.environment,
				shellPath: fixture.shellPath,
			}),
		...options,
		onEvent: (event) => {
			events.push(event);
			options.onEvent?.(event);
		},
	});
	return {
		host,
		events,
		patternStore,
		waitFor: async (ready: () => boolean) => {
			await expect.poll(() => ready() || events.slice(-12), { timeout: 10_000 }).toBe(true);
		},
		start: (turnID: string, signal?: AbortSignal, systemPrompt = "unchanged") =>
			host.startTurn(
				{
					turnID,
					tools,
					actorModel: testModel("actor"),
					actorOptions: undefined,
					context: { systemPrompt, messages: [], tools },
				},
				signal,
			),
		call: (turnID: string, command: string) => ({
			turnID,
			id: turnID,
			tool: "bash",
			args: { command },
			tools,
		}),
	};
}

/** Tests release their backends after assertions, failures and early skips. */
export const processTest: ReturnType<TestAPI<{ benchmark: typeof createLinuxProcessBenchmark }>["skipIf"]> =
	test
		.extend<{ benchmark: typeof createLinuxProcessBenchmark }>({
			benchmark: async ({}, use) => {
				const fixtures: LinuxProcessBenchmark[] = [];
				await using _cleanup = onExit(async () => {
					for (const fixture of fixtures) await fixture.dispose();
				});
				await withSpeculativeConfig(processFixtureConfig, () =>
					use(async (...args) => {
						const fixture = await createLinuxProcessBenchmark(...args);
						fixtures.push(fixture);
						return fixture;
					}),
				);
			},
		})
		.skipIf(process.platform !== "linux");

export async function holdOwnedProcessPublication(
	fixture: Pick<LinuxProcessBenchmark, "inOwner">,
	beforeRelease = async () => {},
	executablePath?: string,
) {
	await fixture.inOwner(async (state, executablePath) => {
		const { ProvenanceCertificateStore } = await state.load("../dist/reuse-store.js");
		const { ProcessHandoffRegistry } = await state.load("../dist/process-reuse.js");
		const { LinuxProcessReuseBackend } = await state.load("../dist/linux-process-backend.js");
		const { AsyncLocalStorage } = await state.load("node:async_hooks");
		const publication = ProvenanceCertificateStore.prototype.withPublication;
		const acquire = ProcessHandoffRegistry.prototype.acquire;
		const execute = LinuxProcessReuseBackend.prototype.executeRequest;
		const frames = new AsyncLocalStorage();
		let held = false;
		const pending = state.deferred();
		state.release = pending.resolve;
		state.reached = state.deferred();
		state.joined = false;
		state.joinedGate = state.deferred();
		LinuxProcessReuseBackend.prototype.executeRequest = function (...args: unknown[]) {
			return frames.run({}, () => execute.apply(this, args));
		};
		ProcessHandoffRegistry.prototype.acquire = async function (...args: unknown[]) {
			const result = await acquire.apply(this, args);
			const frame = frames.getStore();
			if (frame && result.kind === "work") frame.work = result.work;
			return result;
		};
		ProvenanceCertificateStore.prototype.withPublication = async function (...args: unknown[]) {
			const work = frames.getStore()?.work;
			if (work && !held && (!executablePath || work.executablePath === executablePath)) {
				held = true;
				const completion = work.completion;
				Object.defineProperty(work, "completion", {
					get: () => {
						state.joined = true;
						state.joinedGate.resolve(true);
						return completion;
					},
				});
				state.reached.resolve();
				await pending.promise;
			}
			return publication.apply(this, args);
		};
		state.closePublication = () => {
			state.joinedGate.resolve(false);
			state.release();
			ProvenanceCertificateStore.prototype.withPublication = publication;
			ProcessHandoffRegistry.prototype.acquire = acquire;
			LinuxProcessReuseBackend.prototype.executeRequest = execute;
		};
	}, executablePath);
	const joined = fixture
		.inOwner((state) => state.joinedGate.promise as Promise<boolean>)
		.then(async (observed) => {
			if (!observed) return;
			try {
				await beforeRelease();
			} finally {
				await fixture.inOwner((state) => state.release());
			}
		});
	return {
		ready: () => fixture.inOwner((state) => state.reached.promise as Promise<void>),
		joined: () => fixture.inOwner((state) => state.joined as boolean),
		close: async () => {
			await fixture.inOwner((state) => state.closePublication());
			await joined;
		},
	};
}

export function inspectProcessOwner(create: () => object) {
	const owner = create();
	const restorers: (() => void)[] = [];
	const state: Record<string, any> = {
		owner,
		fs,
		net,
		deferred: () => Promise.withResolvers(),
		method: (target: any, key: string, implementation?: any) => {
			const method = mock.method(target, key, implementation);
			restorers.push(() => method.mock.restore());
			syncBuiltinESMExports();
			return method;
		},
		load: (specifier: string) =>
			import(
				specifier.startsWith("node:")
					? specifier
					: specifier.replace("../dist/", "../src/").replace(/\.js$/, ".ts")
			),
	};
	return {
		inOwner: async <Value, Args extends unknown[]>(
			run: (state: Record<string, any>, ...args: Args) => Value,
			...args: Args
		): Promise<Awaited<Value>> => await run(state, ...args),
		dispose: () => {
			for (const restore of restorers.reverse()) restore();
			syncBuiltinESMExports();
		},
	};
}

export function bindBashFixture(
	backend: LinuxProcessReuseBackend, sourceRoot: string, environment: () => Readonly<Record<string, string>>,
	resolve: CompletedProcessReplayOptions["invocation"] = (request) =>
		resolvePiToolInvocation("bash", { command: request.command }, {
			cwd: request.cwd, shellPath: "/bin/bash", environment: definedProcessEnvironment(request.environment),
		})?.process,
) {
	const shellPath = "/bin/bash";
	const host = adaptProcessToolOperations(createControlledBashOperations({ shellPath }));
	const coordinator = new ProcessExecutionCoordinator(backend.completedReplayExecutor(host, { sourceRoot, invocation: resolve }));
	const tool: AgentTool = createBashTool(sourceRoot, {
		shellPath, operations: coordinator.operations, exposeSessionEnvironment: false,
		spawnHook: (context) => ({ ...context, env: { ...environment() } }),
	});
	return { host, coordinator, tool };
}

export async function createLinuxProcessBenchmark(
	rootPrefix: string,
	workspaceDriver?: WorkspaceSandboxDriver,
	backendOptions: Omit<ConstructorParameters<typeof LinuxProcessReuseBackend>[0], "storeRoot"> = {},
	parent = os.tmpdir(),
) {
	return withSpeculativeConfig(processFixtureConfig, async () => {
		if (process.platform !== "linux") throw new Error("Run this benchmark inside Linux or WSL 2");
		const root = await mkdtemp(
			path.join(await mkdir(parent, { recursive: true }).then(() => parent), rootPrefix),
		);
		const workspace = path.join(root, "workspace");
		const storeRoot = path.join(root, "process-reuse");
		await mkdir(workspace);
		const shellPath = "/bin/bash";
		const environment: Readonly<Record<string, string>> = Object.freeze({
			PATH: `${workspace}:${path.dirname(process.execPath)}:/home/${os.userInfo().username}/.local/bin:/usr/local/bin:/usr/bin:/bin`,
			HOME: os.homedir(),
			SHELL: shellPath,
			LANG: "C.UTF-8",
		});
		const backend = new LinuxProcessReuseBackend({
			storeRoot,
			...backendOptions,
		});
		const { inOwner, dispose: closeInspection } = inspectProcessOwner(() => backend);
		const { host, coordinator, tool } = bindBashFixture(backend, workspace, () => environment);
		const workspaceSandbox = new WorkspaceSandboxService();
		const world = createLinuxProcessExecutionWorld({
			workspaceSandbox,
			coordinator,
			tools: PI_OPERATION_TOOLS.process,
			backend,
			storeRoot,
			...(workspaceDriver ? { driver: workspaceDriver } : {}),
		});
		let disposal: Promise<void> | undefined;
		let executionFingerprint: string | undefined;
		let calls = 0;
		const invocation = (args: Record<string, unknown>) =>
			resolvePiToolInvocation("bash", args, {
				cwd: workspace,
				environment,
				shellPath,
			})!;
		return configuredProcessFixture({
			root,
			workspace,
			storeRoot,
			shellPath,
			environment,
			coordinator,
			backend,
			inOwner,
			world,
			workspaceSandbox,
			invocation,
			tool,
			compile: compileBenchmarkHelper.bind(undefined, workspace),
			commit: commitBenchmarkFixture.bind(undefined, workspace),
			write: (
				file: string,
				data: Parameters<typeof writeFile>[1],
				options?: Parameters<typeof writeFile>[2],
			) => writeFile(path.join(workspace, file), data, options),
			read: readText.bind(undefined, workspace),
			prepare: async () => {
				const status = await backend.check(true);
				if (status.state !== "ready") throw new Error(status.detail);
				if (!status.sandlockBinary)
					throw new Error("Linux process backend omitted ready binaries");
				await world.speculation.prepare?.({ cwd: workspace });
				return {
					executionFingerprint: (executionFingerprint = await backend.fingerprint()),
				};
			},
			fork: async (
				command: string,
				options: {
					readonly namespace?: string;
					readonly executionScope?: ExecutionScope;
					readonly signal?: AbortSignal;
					readonly parentCheckpoint?: WorldCheckpoint;
				} = {},
			) => {
				if (!executionFingerprint) throw new Error("Prepare the process fixture before forking");
				const args = { command };
				const action = PI_ACTION_SEMANTICS.buildKey(
					"bash",
					args,
					workspace,
					options.namespace ?? "benchmark",
					{
						fingerprint: executionFingerprint,
						context: invocation(args),
					},
				);
				if (!action) throw new Error("Pi Bash action could not be keyed");
				const branch = await world.speculation.execute({
					cwd: workspace,
					tool,
					toolName: "bash",
					args,
					action,
					callID: `bench-${++calls}`,
					signal: options.signal ?? new AbortController().signal,
					parentCheckpoint: options.parentCheckpoint,
					executionScope: options.executionScope ?? {
						sessionID: "benchmark",
						turnID: "benchmark",
					},
				});
				if (branch.inputsOnly) {
					await branch.dispose();
					throw new Error("Bash fork must produce its tool result");
				}
				return configuredProcessFixture(branch);
			},
			prepareActorReplay: async (refresh?: boolean) => {
				if (refresh) await backend.refreshNativeObservation();
				const replay = backend.completedReplayExecutor(host, {
					sourceRoot: workspace,
					invocation: () => undefined,
				});
				return {
					executor: {
						execute: (request: ProcessExecutionRequest) =>
							backend.observeNative(workspace, request.scope, request.signal, () => replay.execute(request)),
					},
				};
			},
			dispose: () =>
				(disposal ??= Promise.resolve()
					.then(() => world.dispose?.())
					.finally(closeInspection)
					.finally(() => workspaceSandbox.dispose())
					.finally(() => rm(root, { recursive: true, force: true }))),
		});
	});
}

export async function compileBenchmarkHelper(
	workspace: string,
	output: string,
	{
		source = `${output}.c`,
		arguments: compilerArguments = [],
		code,
	}: {
		readonly source?: string;
		readonly arguments?: readonly string[];
		readonly code?: string;
	} = {},
): Promise<void> {
	if (code !== undefined) await writeFile(path.join(workspace, source), code);
	await execHostText("cc", ["-O2", "-Wall", "-Wextra", ...compilerArguments, "-o", output, source], {
		cwd: workspace,
	});
	await access(path.join(workspace, output));
}

/** Commit the benchmark workspace before speculative execution. */
export async function commitBenchmarkFixture(
	workspace: string,
	name: string,
	paths: readonly string[] = ["."],
): Promise<void> {
	await execHostText("git", ["init", "--quiet"], { cwd: workspace });
	await execHostText("git", ["config", "user.name", name], { cwd: workspace });
	await execHostText("git", ["config", "user.email", "benchmark@localhost"], {
		cwd: workspace,
	});
	await execHostText("git", ["add", ...paths], { cwd: workspace });
	await execHostText("git", ["commit", "--quiet", "-m", "benchmark fixture"], {
		cwd: workspace,
	});
}

export function textOutput(result: {
	readonly content: readonly {
		readonly type: string;
		readonly text?: string;
	}[];
}): string {
	return result.content
		.flatMap((item) => (item.type === "text" && typeof item.text === "string" ? [item.text] : []))
		.join("\n");
}
