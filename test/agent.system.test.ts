import { mkdir, readFile, symlink, writeFile } from "node:fs/promises";
import path from "node:path";
import { fauxAssistantMessage, fauxToolCall, fauxText, type Context } from "@earendil-works/pi-ai";
import { createEditTool, createReadTool, createWriteTool } from "@earendil-works/pi-coding-agent";
import { afterEach, expect, test, vi } from "vitest";
import { bindResourceOperation, createResourceSnapshotExecutionWorld, evaluateResourceQuery } from "../src/agent-execution-world.ts";
import type { CreateSpeculativeActionHostOptions } from "../src/agent-integration.ts";
import { WorkspaceSandboxService } from "../src/workspace-sandbox.ts";
import { ProvenanceCertificateStore } from "../src/reuse-store.ts";
import { TimelineInterval } from "../src/task-timing.ts";
import { ResourceInputSession, ResourceVersionManager, type ToolFilesystemOperations } from "../src/resource-version.ts";
import { resolvePiToolInvocation } from "../src/pi-tool-invocation.ts";
import {
	ActionSemanticsRegistry,
	PI_ACTION_SEMANTICS,
	type ActionSemanticsDefinition,
} from "../src/action-semantics.ts";
import { readText, temporaryDirectories } from "./filesystem.ts";
import { expectHiddenCompute, resourceWorld, systemHost } from "./agent-system-fixture.ts";
import { onExit, deferred, disposable, gated } from "./async.ts";
import { textOutput } from "./linux-process-fixture.ts";
import { toolUse } from "./model.ts";

const writeText = (cwd: string, file: string, text: string) => writeFile(path.join(cwd, file), text);
const track = <T>(pending: Promise<unknown>[], task: Promise<T>) => {
	pending.push(task);
	void task.catch(() => {});
	return task;
};

const directories = temporaryDirectories("pi-agent-system-");
afterEach(directories.dispose);

test("counts every Drafter model request across forty Actor turns without imposing output quotas", async () => {
	const cwd = await directories.create();
	const complete = vi.fn<CreateSpeculativeActionHostOptions["complete"]>(async () => fauxAssistantMessage("done"));
	await using h = systemHost(cwd, [createReadTool(cwd)], { complete }, {
		drafterEnabled: true, drafterMaxDepth: 0, drafterDeterministicCandidates: 0, drafterTemperatureMin: 0.7, drafterTemperatureMax: 0.7,
	});
	for (let index = 0; index < 40; index++) {
		const reported = deferred();
		const off = h.host.runtime.subscribe({ source_request: () => { reported.resolve(); } });
		try {
			await h.start("turn-" + index);
			await reported.promise;
			await h.finish();
		} finally {
			off();
		}
	}
	expect(complete).toHaveBeenCalledTimes(40);
	for (const [, , options] of complete.mock.calls) {
		expect(options).toMatchObject({ temperature: 0.7 });
		expect(options).not.toHaveProperty("maxTokens");
	}
	expect(h.drafter.budget).toMatchObject({ requests: 40, unreportedRequests: 0 });
});

test("matches canonical Drafter reads and retains Actor and speculative inputs across intervening turns", async () => {
	const cwd = await directories.create();
	await writeText(cwd, "full.txt", "full\nsecond\n");
	await writeText(cwd, "early.txt", "early\nsecond\n");
	await writeText(cwd, "actor.txt", "actor\nsecond\n");
	const tools = [createReadTool(cwd)];
	let drafted = false;
	await using f = systemHost(cwd, tools, {
		complete: async () => {
			if (drafted) return fauxAssistantMessage("done");
			drafted = true;
			return toolUse("read", { path: "full.txt" });
		},
	}, { drafterEnabled: true, drafterMaxDepth: 0 });
	await f.start();
	await f.ready();
	const full = { path: "./full.txt", offset: 1 };
	expect(await f.execute("read", full)).toEqual(await f.oracle("read", full));
	expect(f.actors.at(-1)?.settlement.provider).toMatchObject({ kind: "speculative", match: { kind: "exact" } });
	expect(f.fallbacks).toEqual([]);
	const early = await f.preview("read", { path: "early.txt" });
	expect(await early?.completion).toMatchObject({ status: "completed" });
	expect(await f.host.execute({ turnID: "first", tool: "read", args: { path: "actor.txt" }, tools })).toEqual(
		await f.oracle("read", { path: "actor.txt" }),
	);
	await f.finish();
	for (let index = 0; index < 4; index++) {
		await f.start("detour-" + index);
		await writeText(cwd, "detour.txt", String(index));
		await f.execute("read", { path: "detour.txt" });
		await f.finish();
	}
	await f.start("consume");
	const fallbacks = f.fallbacks.length;
	for (const file of ["full.txt", "early.txt", "actor.txt"]) {
		const args = { path: file, offset: 2, limit: 1 };
		for (let i = 0; i < 2; i++) {
			expect(await f.execute("read", args)).toEqual(await f.oracle("read", args));
			expect(f.actors.at(-1)?.settlement).toMatchObject({
				provider: { kind: "speculative", match: { kind: "inputs" } },
				matchedPredictions: [],
			});
		}
		const run = await f.preview("read", args);
		expect(await run?.completion).toMatchObject({ status: "completed", served: true, reuseKind: "inputs" });
	}
	expect(f.fallbacks).toHaveLength(fallbacks);
	await writeText(cwd, "early.txt", "fresh\nchanged\n");
	const changed = { path: "early.txt", offset: 2, limit: 1 };
	expect(await f.execute("read", changed)).toEqual(await f.oracle("read", changed));
});
test.each(["edit", "write"] as const)("keeps the Actor's path spelling in stock %s receipts", async (tool) => {
	const cwd = await directories.create();
	const file = "state.txt";
	const absolute = path.join(cwd, file);
	await writeFile(absolute, "old");
	const args = tool === "edit" ? { edits: [{ oldText: "old", newText: "new" }] } : { content: "new" };
	const sandbox = new WorkspaceSandboxService();
	await using f = systemHost(cwd, [createEditTool(cwd), createWriteTool(cwd)], {
		executionWorlds: [sandbox.createExecutionWorld(), resourceWorld()],
	});
	await f.start();
	const run = await f.preview(tool, { path: file, ...args });
	expect(await run?.completion).toMatchObject({ status: "completed" });
	expect(await readFile(absolute, "utf8")).toBe("old");
	const receipt = await f.execute(tool, { path: absolute, ...args });
	expect(textOutput(receipt)).toContain(absolute);
	expect(await readFile(absolute, "utf8")).toBe("new");
});

test("the Drafter reads its predecessor's private workspace before either Actor call", async () => {
	const cwd = await directories.create();
	const sandbox = new WorkspaceSandboxService();
	const file = "state.txt";
	await writeText(cwd, file, "old");
	const f = systemHost(
		cwd,
		[createReadTool(cwd), createWriteTool(cwd)],
		{
			executionWorlds: [sandbox.createExecutionWorld(), resourceWorld()],
			complete: async (_model, context) => {
				if (context.tools?.[0]?.name === "speculative_observations")
					return fauxAssistantMessage("wait for the actual result");
				if (context.messages.some((m) => m.role === "toolResult"))
					return toolUse("read", { path: file }, { id: "child" });
				return toolUse("write", { path: file, content: "private" }, { id: "parent" });
			},
		},
		{ drafterEnabled: true, drafterMaxDepth: 1, maxConcurrentActions: 2 },
	);
	await using _close = onExit(async () => {
		await f.dispose();
		await sandbox.dispose();
	});
	await f.start();
	await f.ready(2);
	const child = f.completed(file).find((e) => e.candidate.tool === "read")!.candidate.id;
	expect(await readText(cwd, file)).toBe("old");
	expect(textOutput(await f.execute("read", { path: file }))).toBe("old");
	expect(f.actors.at(-1)?.settlement.provider.candidateID).not.toBe(child);
	await f.execute("write", { path: file, content: "private" });
	expect(await readText(cwd, file)).toBe("private");
	expect(textOutput(await f.execute("read", { path: file }))).toBe("private");
	expect(f.actors.at(-1)?.settlement.provider).toMatchObject({
		kind: "speculative",
		candidateID: child,
		match: { kind: "exact" },
	});
});
test.skipIf(process.platform !== "linux")(
	"consumes live inputs before opening persistent history",
	async () => {
		const base = await directories.create();
		const root = path.join(base, "source");
		await mkdir(root);
		await writeText(root, "input.txt", "one\ntwo\nthree\n");
		const store = new ProvenanceCertificateStore(path.join(base, "cache"));
		const world = createResourceSnapshotExecutionWorld(PI_ACTION_SEMANTICS, {
			maxBytes: () => 1024 * 1024,
			persistentInputs: { store },
		});
		const f = systemHost(
			root,
			[createReadTool(root)],
			{
				executionWorlds: [world],
				resolveInvocation: (tool, input) => {
					const invocation = resolvePiToolInvocation(tool, input, {
						cwd: root,
						environment: {},
					})!;
					return {
						...invocation,
						...bindResourceOperation(invocation.filesystem!, root),
					};
				},
				complete: async () => toolUse("read", { path: "input.txt", offset: 1, limit: 1 }),
			},
			{ drafterEnabled: true, drafterMaxDepth: 0 },
		);
		try {
			await f.start();
			await f.ready();
			const cold = vi.fn(async function* () {
				throw new Error("unexpected persistent discovery");
			});
			const recover = vi.spyOn(ResourceInputSession.prototype, "reader").mockReturnValue(cold);
			try {
				expect(textOutput(await f.execute("read", { path: "input.txt", offset: 2, limit: 1 }))).toContain(
					"two",
				);
				expect(cold).not.toHaveBeenCalled();
				expect(f.fallbacks).toEqual([]);
			} finally {
				recover.mockRestore();
			}
		} finally {
			await f.dispose();
			await store.dispose();
		}
	},
);

test("validates one stock read as a single query and detects a same-length overwrite", async () => {
	const cwd = await directories.create();
	const args = { path: "value.txt" };
	await writeText(cwd, args.path, "first\n");
	const callID = "read-value";
	const invocation = resolvePiToolInvocation("read", args, { cwd, environment: {} })!;
	const action = PI_ACTION_SEMANTICS.buildKey("read", args, cwd);
	const request = { callID, args, signal: new AbortController().signal };
	await using capture = disposable(invocation.captureInputs!(action, 1024 * 1024, callID));
	const validation = vi.spyOn(ResourceVersionManager.prototype, "validate");
	try {
		const output = await invocation.authoritative!(request);
		expect(textOutput(output.result)).toBe("first\n");
		expect(validation).toHaveBeenCalledTimes(1);
		await using branch = disposable(await capture.seal(output));
		expect((await branch.validate!()).status).toBe("valid");
		await writeText(cwd, args.path, "other\n");
		expect((await branch.validate!()).status).toBe("stale");
		await using _small = disposable(invocation.captureInputs!(action, 64, callID));
		const fallback = await invocation.authoritative!(request);
		expect(textOutput(fallback.result)).toBe("other\n");
	} finally {
		validation.mockRestore();
	}
});

test.for(["producer", "borrower", "both"])(
	"cancels a preparation waiter without waiting for shared computation (%s)",
	async (cancelled) => {
		const cwd = await directories.create();
		const target = path.join(cwd, "shared.txt");
		await writeFile(target, "verified data");
		const manager = new ResourceVersionManager(cwd);
		const snapshot = await manager.capture([{ path: target, scope: "content" }], 16384);
		const binding = {};
		const gate = gated();
		const controllers = [new AbortController(), new AbortController()];
		const pending: Promise<unknown>[] = [];
		let builds = 0;
		let disposed = 0;
		let consumed = 0;
		let productionSignal: AbortSignal | undefined;
		const joined = Promise.withResolvers<void>();
		const borrower = controllers[1]!.signal;
		const listen = borrower.addEventListener.bind(borrower);
		vi.spyOn(borrower, "addEventListener").mockImplementation((type, callback, options) => {
			listen(type, callback, options);
			if (type === "abort" && typeof options === "object" && options.signal === productionSignal)
				joined.resolve();
		});
		const retirement: string[] = [];
		const build = async (inputs: ToolFilesystemOperations, signal: AbortSignal) => {
			builds++;
			productionSignal = signal;
			const data = await inputs.readFile(target);
			await gate.wait();
			retirement.push("built");
			return {
				value: data.toString(),
				bytes: data.length,
				dispose: () => {
					disposed++;
				},
			};
		};
		await using _cleanup = onExit(async () => {
			gate.release();
			await Promise.allSettled(pending);
			await snapshot.release();
			manager.close();
		});
		const query = evaluateResourceQuery(
			[snapshot], { signal: new AbortController().signal }, cwd, async (view) => {
				for (let index = 0; index < 2; index++) {
					const task = view.prepare(
						binding,
						"shared",
						build,
						async (value) => {
							consumed++;
							expect(value).toBe("verified data");
							return value;
						},
						undefined,
						controllers[index]!.signal,
					);
					track(pending, task);
					if (!index) await gate.entered;
				}
				await joined.promise;
				const cancelledCalls = cancelled === "both" ? [0, 1] : [Number(cancelled === "borrower")];
				for (const index of cancelledCalls)
					controllers[index]!.abort(new Error("caller cancelled"));
				for (const index of cancelledCalls) await expect(pending[index]).rejects.toThrow("caller cancelled");
				expect(builds).toBe(1);
				expect(consumed).toBe(0);
				expect(disposed).toBe(0);
				expect(productionSignal?.aborted).toBe(cancelled === "both");
				const closing =
					cancelled === "both"
						? Promise.resolve(snapshot.release()).then(() => {
								retirement.push("closed");
							})
						: undefined;
				gate.release();
				const settled = await Promise.allSettled(pending);
				expect(settled.map((r) => r.status)).toEqual(
					controllers.map((c) => c.signal.aborted ? "rejected" : "fulfilled"),
				);
				await closing;
				return "finished";
			}, PI_ACTION_SEMANTICS, 16384,
		);
		if (cancelled === "both") {
			await expect(query).rejects.toThrow("resource_snapshot_disposed");
		} else {
			const result = await query;
			try { expect(result?.output).toBe("finished"); }
			finally { await Promise.all(result?.versions.map((token) => token.release()) ?? []); }
		}
		await snapshot.release();
		expect(retirement).toEqual(cancelled === "both" ? ["built", "closed"] : ["built"]);
		expect({ builds, consumed, disposed }).toEqual({
			builds: 1, consumed: cancelled === "both" ? 0 : 1, disposed: 1,
		});
	},
);

test.for(["unbound", "bound", "default-unbound", "default-bound"])(
	"requires actual resource bindings at every capture entry (%s)",
	async (mode) => {
		const cwd = await directories.create();
		const definition = readDefinition("inspect_input");
		const args = { path: "input.txt" };
		const actionSemantics = new ActionSemanticsRegistry([definition]);
		const bound = mode.endsWith("-bound") || mode === "bound";
		await writeText(cwd, args.path, "source");
		let calls = 0;
		const result = (text: string) => ({
			content: [fauxText(text)],
			details: undefined,
		});
		const tool = {
			...createReadTool(cwd),
			name: definition.tool,
			execute: async () => result(`unobserved-${++calls}`),
		};
		const binding = bound
			? bindResourceOperation(
					async (view) => {
						calls++;
						return {
							result: result((await view.readFile(path.join(cwd, args.path))).toString()),
							isError: false,
						};
					},
					cwd,
					undefined,
					true,
				)
			: {};
		await using f = systemHost(cwd, [tool], {
			actionSemantics,
			executionWorlds: mode.startsWith("default-") ? [] : [resourceWorld(actionSemantics)],
			resolveInvocation: () => ({
				executor: "closure-input",
				identity: {},
				semantics: definition,
				...binding,
			}),
		});
		for (const turn of ["first", "second"]) {
			await f.start(turn);
			expect(textOutput(await f.execute(tool.name, args))).toBe(
				bound ? "source" : `unobserved-${turn === "first" ? 1 : 2}`,
			);
			await f.finish();
		}
		if (bound) {
			expectHiddenCompute(f.actors.at(-1)!.computation!, true);
			expect(f.fallbacks).toEqual([tool.name]);
		} else {
			expect(calls).toBe(2);
			expect(f.fallbacks).toEqual([tool.name, tool.name]);
			expectHiddenCompute(f.actors.at(-1)!.computation!, false);
		}
	},
);

function readDefinition(tool: string): ActionSemanticsDefinition {
	return {
		...PI_ACTION_SEMANTICS.definition("read")!,
		tool,
		epoch: tool,
	};
}

test.for([
	"seed-dynamic",
	"seed-calculation",
	"unkeyed-dynamic",
	"unregistered-dynamic",
	"raw-seed-calculation",
	"unindexed-input-read",
	"disabled-seed-dynamic",
	"dynamic-preview",
	"live-prediction-dynamic",
	"live-preview-calculation",
	"live-input-read",
	"live-unkeyed-dynamic",
	"seed-stale",
	"seed-binding",
	"seed-calculation-key",
	"seed-revoke",
	"mixed-producer",
	"mixed-consumer",
	"mixed-failure",
	"mixed-budget",
	"mixed-overlap",
	"mixed-cancel",
	"mixed-outside",
	"input-read",
	"input-read-stale",
	"input-read-copy",
	"input-read-range",
	"input-read-cancel",
	"input-read-change",
	"input-names",
	"input-names-stale",
	"input-stat",
	"input-entry-link",
	"input-type-kind",
	"input-exists-missing",
	"input-exists-create",
	"unkeyed-input-read",
	"unkeyed-input-read-stale",
	"opaque-unkeyed-dynamic",
	"large-seed-calculation",
	"after:seed-calculation",
	"before:seed-dynamic",
	"consume-cancel:seed-calculation",
	"unkeyed-rejected-output",
])("shares actual inputs across independently formatted tools (%s)", async (scenario) => {
	const prefix = /^(?:(disabled)-)?(?:(raw|unindexed)-)?(?:(live)-(?:(prediction|preview)-)?)?/.exec(
		scenario,
	)!;
	const [, noReuse, discovery, live, source] = prefix;
	scenario = scenario.slice(prefix[0].length);
	const parentFailure = scenario.includes(":") ? scenario.split(":")[0] : undefined;
	const early = parentFailure === "before";
	scenario = scenario.replace(/^.*:/, "");
	const parentOutput = scenario.startsWith("large-")
		? { transcript: "x".repeat(128 * 1024) }
		: scenario.startsWith("opaque-")
			? { callback: () => "parent-only" }
			: {};
	scenario = scenario.replace(/^(large|opaque)-/, "");
	const mode = scenario.replace(/^(seed|unkeyed|unregistered)-/, "");
	const direct = mode.startsWith("input-");
	const listing = mode.startsWith("input-names");
	const changes = mode.endsWith("change");
	const range = mode.endsWith("range");
	const preview = mode.endsWith("preview");
	const unkeyed = /^(unkeyed|unregistered)-/.test(scenario);
	const unknown = scenario.startsWith("unregistered-");
	const mixed = mode.startsWith("mixed");
	const rejected = mode.startsWith("rejected");
	const seeded =
		!source &&
		(live ||
			unkeyed ||
			scenario.startsWith("seed-") ||
			(direct && !preview) ||
			["mixed-producer", "mixed-budget", "mixed-outside"].includes(mode));
	const bound = live || seeded || direct || mixed;
	const args = { path: "input.txt" };
	const cwd = await directories.create();
	const file = path.join(mode.endsWith("outside") ? await directories.create() : cwd, "input.txt");
	const shared = {};
	const metadata = /^input-(stat|type|entry|exists)/.exec(mode)?.[1];
	if (!mode.endsWith("-missing") && !mode.endsWith("-create")) await writeFile(file, "one\ntwo\n");
	if (listing) await writeText(path.dirname(file), "second.txt", "");
	let metadataTarget = file;
	if (mode === "input-entry-link") {
		const directory = path.join(cwd, "directory");
		await mkdir(directory);
		metadataTarget = path.join(cwd, "alias");
		await symlink(directory, metadataTarget, "junction");
	}
	let builds = 0;
	let renders = 0;
	let disposed = 0;
	let effects = 0;
	let borrowers = 0;
	let bindings = 0;
	let revoke: (() => void | Promise<void>) | undefined;
	const pure = mode.startsWith("calculation");
	const stale = mode.endsWith("stale") || mode.endsWith("-create");
	const cancelled = mode.endsWith("cancel");
	const overlap = mode === "mixed-cancel" || mode === "mixed-overlap";
	const failed = mode.endsWith("failure");
	const unavailable =
		!!noReuse || early || (mode.endsWith("budget") && !source) || mode.endsWith("outside") || rejected;
	const mutates = (index: number) => (direct || mixed) && index === Number(mode !== "mixed-producer");
	const entered = deferred();
	const joined = deferred();
	const release = deferred();
	const controller = new AbortController();
	const actors: Promise<unknown>[] = [];
	const parentGate = gated();
	const producer = new AbortController();
	const parentError = new Error("producer failed after independent work");
	const names = ["count_records", "summarize_records"];
	const read = readDefinition("read");
	const definitions = names.map((tool, index) => ({
		...read,
		...(mutates(index) ? PI_ACTION_SEMANTICS.definition("write") : {}),
		tool,
		epoch: `custom:${tool}`,
		resourceScope: mutates(index) ? undefined : ("captured_inputs" as const),
		canonicalize: (input: unknown, cwd: string) => {
			const key = (index || !unkeyed) && read.canonicalize(input, cwd);
			return key
				? {
						...key,
						resources: pure || (index && mode.startsWith("dynamic")) ? [] : key.resources,
					}
				: undefined;
		},
	}));
	const actionSemantics = new ActionSemanticsRegistry(unknown ? definitions.slice(1) : definitions);
	const settings = {
		enabled: !seeded || preview,
		reuseEnabled: !noReuse,
		drafterEnabled: source === "prediction",
		resourceCacheMaxBytes: 32 * 1024,
	};
	const render = (tool: string, count: unknown, actual = true) => {
		if (actual) renders++;
		return {
			content: [fauxText(`${tool}:${count}`)],
			details: { tool, ...(tool === names[0] ? parentOutput : {}) },
		};
	};
	const count = async (read: () => Promise<unknown>, actual = true) => {
		const text = pure ? "one\ntwo\n" : await read();
		if (actual) builds++;
		return metadata ? JSON.stringify(text) : String(text).trim().split("\n").length;
	};
	const tools = names.map((name) => ({
		...createReadTool(cwd),
		name,
		execute: async () => render(name, await count(() => readFile(file))),
	}));
	const invocations = names.map((tool, index) => {
		const execute: NonNullable<import("../src/execution-world.ts").ToolInvocation["filesystem"]> = async (
			view,
			request,
		) => {
			const actual = request.callID !== "oracle";
			const fail = (phase: string) => {
				if (!index && parentFailure?.startsWith(phase)) {
					if (parentFailure.includes("cancel")) producer.abort(parentError);
					throw parentError;
				}
			};
			fail("before");
			const build = async (inputs: typeof view) => ({
				value: await count(() => inputs.readFile(file)),
				bytes: 8,
				dispose: () => {
					disposed++;
				},
			});
			const consume = async (count: unknown) => {
				if (mutates(index) && overlap) {
					if (++borrowers === 1) entered.resolve();
					else joined.resolve();
					await release.promise;
					request.signal.throwIfAborted();
				}
				if (!index && mode === "revoke") {
					await revoke?.();
					expect(disposed).toBe(0);
				}
				if (actual && mutates(index)) {
					effects++;
					await view.writeFile!(path.join(cwd, `${tool}.txt`), String(count));
					if (failed) throw new Error("consumer failed after writing");
				}
				const result = render(tool, count, actual);
				fail("consume");
				return result;
			};
			const read = async () => {
				const load = async () => {
					if (!metadata)
						return listing
							? view.readdir!(path.dirname(file))
							: view.readFile(file, index && range ? 4 : undefined);
					if (metadata === "exists") return view.exists!(metadataTarget);
					const value = await view.stat!(
						metadataTarget,
						metadata === "entry" || metadata === "type" ? metadata : undefined,
						!mode.endsWith("-kind"),
					);
					return {
						directory: value.isDirectory(),
						size: value.size,
						type: value.type,
						link: value.link,
						realPath: value.realPath,
					};
				};
				const pending = load();
				if (index && cancelled) controller.abort(new Error("consumer cancelled"));
				let value = await pending;
				if (index && mode.endsWith("copy")) {
					(value as Buffer).fill(0);
					value = await load();
				}
				if (index && changes) {
					effects++;
					await view.writeFile!(file, "one\ntwo\nthree\n");
					value = await load();
				}
				return Array.isArray(value) ? value.join("\n") : value;
			};
			const output = {
				isError: false,
				result: direct
					? await consume(await count(read, actual))
					: await view.prepare!(
							mode.includes("binding") && index ? definitions[index]! : shared,
							mode === "calculation-key" && index ? "next" : "lines",
							build,
							consume,
							pure ? undefined : file,
							request.signal,
						),
			};
			if (actual && !index && live) await TimelineInterval.outside(() => parentGate.wait());
			fail("after");
			return output;
		};
		const binding = bound
			? bindResourceOperation(execute, cwd)
			: { filesystem: execute, filesystemRoot: cwd };
		return {
			executor: `custom:${tool}`,
			identity: { tool },
			semantics: unknown && !index ? undefined : definitions[index],
			...binding,
			...(binding.captureInputs
				? {
						captureInputs: (...args: Parameters<NonNullable<typeof binding.captureInputs>>) => {
							const capture = binding.captureInputs!(...args);
							revoke = capture.dispose;
							return {
								...capture,
								seal: async () => {
									const branch = await capture.seal();
									expect(branch).not.toHaveProperty("output");
									await expect(branch.commit()).rejects.toMatchObject({
										disposition: "recoverable",
									});
									return discovery
										? {
												...branch,
												reconstruct: undefined,
												inputResources: discovery === "unindexed" ? undefined : branch.inputResources,
											}
										: branch;
								},
							};
						},
					}
				: {}),
		};
	});
	const world = resourceWorld(actionSemantics, () =>
		mode.endsWith("budget") && (!source || renders > 0) ? 64 : 1024 * 1024,
	);
	if (rejected) {
		const capture = world.observation!.capture;
		Object.assign(world.observation!, {
			capture: async (context: Parameters<typeof capture>[0]) => {
				const result = await capture(context);
				return {
					...result,
					seal: async (output: Parameters<typeof result.seal>[0]) => ({
						...(await result.seal(output)),
						output,
					}),
				};
			},
		});
	}
	const f = systemHost(
		cwd,
		tools,
		{
			actionSemantics,
			resolveInvocation: (tool) => {
				if (tool === names[0]) bindings++;
				return invocations[names.indexOf(tool)];
			},
			complete: async () => toolUse(names[source ? 0 : 1]!, args),
			executionWorlds: [world],
		},
		settings,
	);
	await using _cleanup = onExit(async () => {
		controller.abort();
		release.resolve();
		parentGate.release();
		await Promise.allSettled(actors);
		await f.dispose();
		expect(disposed).toBe(direct ? 0 : builds - (bound ? 0 : f.fallbacks.length));
	});
	const reference = (index: number, count: number) =>
		metadata
			? f.oracle(names[index]!, args, undefined, undefined, invocations[index])
			: render(names[index]!, count, false);
	const initial = await reference(0, 2);
	await f.start();
	if (live) {
		if (source !== "prediction")
			track<unknown>(actors, f[source ? "preview" : "execute"](names[0]!, args, producer.signal));
		await parentGate.entered;
	} else if (parentFailure)
		await expect(f.execute(names[0]!, args, producer.signal)).rejects.toBe(parentError);
	else if (seeded) expect(await f.execute(names[0]!, args, producer.signal)).toEqual(initial);
	else {
		await f.preview(names[0]!, args);
		await f.ready();
	}
	expect(builds).toBe(Number(!early));
	expect(renders).toBe(builds);
	if (preview) {
		await f.preview(names[1]!, args);
		await expect.poll(() => renders).toBe(2);
	}
	if (stale)
		await writeFile(listing ? path.join(path.dirname(file), "third.txt") : file, "one\ntwo\nthree\n");
	const expected = await reference(1, stale || changes ? 3 : range ? 1 : 2);
	const result = track(actors, f.execute(names[1]!, args, controller.signal));
	if (overlap) {
		await entered.promise;
		const sibling = f.execute(names[1]!, args);
		actors.push(sibling);
		await joined.promise;
		expect(disposed).toBe(0);
		if (cancelled) controller.abort(new Error("consumer cancelled"));
		release.resolve();
		expect(textOutput(await sibling)).toBe("summarize_records:2");
	}
	if (failed || cancelled)
		await expect(result).rejects.toThrow(failed ? "consumer failed after writing" : "consumer cancelled");
	else expect(await result).toEqual(expected);
	expect({ builds, renders, effects }).toEqual({
		builds:
			(direct ||
			stale ||
			unavailable ||
			mode.includes("binding") ||
			mode === "calculation-key" ||
			mode === "revoke"
				? 2
				: 1) -
			Number(direct && cancelled) -
			Number(early),
		renders: 2 + Number(overlap) - Number(failed || cancelled) - Number(early),
		effects:
			Number(direct || mixed) +
			Number(changes) +
			Number(overlap && !cancelled) -
			Number(direct && cancelled),
	});
	expect(f.fallbacks).toEqual([
		...(seeded ? [names[0]!] : []),
		...(noReuse || discovery || (live && !preview) || early || mutates(1) || mode === "revoke" || rejected
			? Array(1 + Number(overlap)).fill(names[1]!)
			: []),
	]);
	if (direct && cancelled)
		await expect(readFile(path.join(cwd, `${names[1]}.txt`))).rejects.toMatchObject({ code: "ENOENT" });
	else if (direct || mixed) {
		const expectedValue = stale || changes ? 3 : range ? 1 : 2;
		expect(await readText(cwd, `${names[Number(mode !== "mixed-producer")]}.txt`)).toBe(
			metadata ? textOutput(expected).slice(names[1]!.length + 1) : String(expectedValue),
		);
	}
	if (live) {
		expect(f.actors.some((event) => event.settlement.tool === names[0])).toBe(false);
		parentGate.release();
		if (source) await f.ready();
		else expect(await actors[0]).toEqual(initial);
	}
	const parent = f.actors.find((event) => event.settlement.tool === names[0]);
	if (unkeyed) {
		expect(bindings).toBe(1);
		expect(parent).toMatchObject({
			settlement: {
				provider: { kind: "actor", cause: { code: "action_not_keyable" } },
			},
		});
	}
	if (parentFailure)
		expect(parent).toMatchObject({
			settlement: { provider: { kind: "actor", isError: true } },
			computation: { hiddenComputeMs: 0 },
		});
	await f.finish();
	const timing = f.actors.filter((event) => event.settlement.tool === names[1]).at(-1)?.computation;
	if (mode !== "binding")
		expectHiddenCompute(
			timing!,
			!stale &&
				!unavailable &&
				(!failed || direct) &&
				!(direct && cancelled) &&
				!["calculation-key", "revoke"].includes(mode),
		);
	if (cancelled) expectHiddenCompute(f.actors[0]!.computation!, false);
});

test.for(["matched", "mismatch", "stale", "cancel"])(
	"executes out-of-order drafts using private observations (%s)",
	async (mode) => {
		const cwd = await directories.create();
		const release = deferred();
		const observing = deferred();
		const names = ["inspect_rows", "render_rows"];
		const reader = createReadTool(cwd);
		const tools = names.map(name => ({ ...reader, name })) as Parameters<typeof systemHost>[1];
		const definitions = names.map(readDefinition);
		const actionSemantics = new ActionSemanticsRegistry(definitions);
		const world = resourceWorld(actionSemantics);
		await writeText(cwd, "root.txt", "one\ntwo\nthree\n");
		await writeText(cwd, "child.txt", "child\n");
		await writeText(cwd, "discarded.txt", "discarded\n");
		const root = {
			tool: names[0]!,
			args: { path: "root.txt", offset: 2, limit: 1 },
		};
		const child = { tool: names[1]!, args: { path: "child.txt" } };
		const expected = await reader.execute("oracle", root.args);
		const draft = fauxToolCall(root.tool, root.args, { id: "root" });
		const contexts: Context[] = [];
		const executed: string[] = [];
		let drafts = 0;
		const f = systemHost(
			cwd,
			tools,
			{
				actionSemantics,
				resolveInvocation: (tool, input) => ({
					...resolvePiToolInvocation("read", input, { cwd, environment: {} })!,
					semantics: definitions.find((d) => d.tool === tool),
				}),
				executionWorlds: [
					{
						...world,
						speculation: {
							...world.speculation!,
							execute: async (context) => {
								executed.push(context.toolName);
								const branch = await world.speculation!.execute(context);
								if (context.toolName === root.tool) await release.promise;
								return branch;
							},
						},
					},
				],
				complete: async (_model, context, options) => {
					if (context.tools?.[0]?.name === "speculative_continuations")
						return fauxAssistantMessage(fauxToolCall("speculative_continuations", { scopes: [["root"]] }));
					if (context.tools?.[0]?.name === "speculative_observations") {
						observing.resolve();
						if (mode === "cancel")
							await new Promise((_, reject) =>
								options!.signal!.addEventListener("abort", () => reject(options!.signal!.reason), {
									once: true,
								}),
							);
						return toolUse("speculative_observations", {
							results: [
								{
									callID: "root",
									isError: false,
									content: mode === "mismatch" ? [fauxText("incorrect forecast")] : expected.content,
								},
							],
						});
					}
					if (++drafts === 1) return fauxAssistantMessage(draft);
					contexts.push(context);
					return toolUse(
						child.tool,
						mode === "mismatch" && contexts.length === 1 ? { path: "discarded.txt" } : child.args,
						{ id: "child" },
					);
				},
			},
			{
				drafterEnabled: true,
				drafterMaxDepth: 1,
				candidateLimit: 1,
				maxConcurrentActions: 3,
			},
		);
		await using _cleanup = onExit(async () => {
			release.resolve();
			await f.dispose();
		});
		await f.start();
		if (mode === "cancel") {
			await observing.promise;
			release.resolve();
			await f.dispose();
			expect(executed).not.toContain(child.tool);
			return;
		}
		await f.ready();
		expect(f.completed().map((event) => event.candidate.tool)).toEqual([child.tool]);
		expect(contexts[0]!.messages.slice(1)).toEqual([
			expect.objectContaining({
				role: "toolResult",
				toolCallId: "root",
				content: mode === "mismatch" ? [fauxText("incorrect forecast")] : expected.content,
			}),
		]);
		release.resolve();
		await f.ready(mode === "mismatch" ? 3 : 2);
		if (mode === "mismatch")
			expect(contexts.at(-1)!.messages.slice(1)).toEqual([
				expect.objectContaining({ content: expected.content }),
			]);
		expect(await f.execute(root.tool, root.args)).toMatchObject(expected);
		if (mode === "stale") await writeText(cwd, "child.txt", "fresh\n");
		expect(textOutput(await f.execute(child.tool, child.args))).toBe(
			mode === "stale" ? "fresh\n" : "child\n",
		);
		const timing = f.actors.at(-1)!.computation!;
		// Fresh content can still borrow unchanged metadata, so stale content need not erase every benefit.
		if (mode !== "stale") expectHiddenCompute(timing, true);
		else expect(timing.hiddenComputeMs).toBeLessThanOrEqual(timing.toolComputeMs!);
		expect(f.drafter.observations).toMatchObject({
			compared: 1,
			matched: mode === "mismatch" ? 0 : 1,
		});
		await f.finish();
	},
);
