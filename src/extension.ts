import type { AgentMessage, AgentTool } from "@earendil-works/pi-agent-core";
import type { Api, AssistantMessage, Model } from "@earendil-works/pi-ai";
import {
	convertToLlm,
	getAgentDir,
	getShellConfig,
	SettingsManager,
	type ExtensionAPI,
	type ExtensionCommandContext,
	type ExtensionContext,
	type ExtensionFactory,
	type ExtensionUIContext,
} from "@earendil-works/pi-coding-agent";
import { AsyncLocalStorage } from "node:async_hooks";
import { mkdir, realpath } from "node:fs/promises";
import path from "node:path";
import { isDeepStrictEqual } from "node:util";
import { PI_ACTION_SEMANTICS } from "./action-semantics.ts";
import { createResourceSnapshotExecutionWorld, type AgentExecutionWorld } from "./agent-execution-world.ts";
import {
	attachSdkTools,
	createSpeculativeActionHost,
	currentSdkTurn,
	executeSdkTool,
	isStockSdkTool,
	normalizeSpeculativeAgentSettings,
	sdkCallbackTool,
	sdkToolInvocation,
	type CreateSpeculativeActionHostOptions,
} from "./agent-integration.ts";
import {
	positiveInteger,
	resolveSpeculativeConfig,
	SpeculativeActionSettingsStore,
	SpeculativeConfiguration,
	withSpeculativeConfig,
	type SpeculativeActionPackageSettings,
} from "./config-schema.ts";
import { DrafterTaskBudget, forceToolChoice } from "./drafter-plan-source.ts";
import type { ExecutionWorldDiagnosticSnapshot, WorldReuseMetrics } from "./execution-world.ts";
import { LinuxProcessReuseBackend } from "./linux-process-backend.ts";
import {
	adaptProcessToolOperations,
	createControlledBashOperations,
	createRestorableProcessExecutionWorld,
	definedProcessEnvironment,
	ProcessExecutionCoordinator,
	type ProcessRouteSnapshot,
} from "./linux-process-world.ts";
import { patternAwarePersistenceFile } from "./pattern-aware.ts";
import {
	createClosedSearchProfile,
	createPiToolDefinitions,
	PI_CLOSED_SEARCH_TOOLS,
	resolvePiToolInvocation,
} from "./pi-tool-invocation.ts";
import { asRecord, errorMessage } from "./primitives.ts";
import { RuntimeLifecycleLane, waitForCompletion } from "./runtime-lifecycle.ts";
import {
	SelfSpeculationCoordinator,
	type SelfSpeculationCoordinatorSnapshot,
} from "./self-speculation.ts";
import { ActorStreamPreviewTracker } from "./settlement.ts";
import {
	emptySpeculativeTraceSummary,
	reduceSpeculativeTrace,
	toolSpeedup,
	type SpeculativeTraceSummary,
} from "./task-timing.ts";
import { resolvePatternWorkspaceIdentity, WorkspaceSandboxService } from "./workspace-sandbox.ts";
const STATUS_KEY = "speculative-action";
export type EffectiveSpeculativeActionSettings = ReturnType<typeof normalizeSpeculativeActionSettings>;
export type SpeculativeActionMetrics = SpeculativeTraceSummary & {
	/** Reuse on the authoritative Actor path, excluding reuse internal to speculative branches. */
	readonly actorProcessReuse: WorldReuseMetrics;
	readonly selfSpeculation?: SelfSpeculationCoordinatorSnapshot;
};
export type ExecutionRoutesSnapshot = {
	readonly worlds: readonly ExecutionWorldDiagnosticSnapshot[];
	readonly actorProcessReplay?: ProcessRouteSnapshot;
	readonly primaryIDs: ReadonlySet<string>;
};
export type SpeculativeSettingsStore = Pick<
	SpeculativeActionSettingsStore,
	"scope" | "load" | "effective" | "editable" | "setEffective" | "clear" | "flush"
>;
type SpeculativeActionController = Readonly<Awaited<ReturnType<typeof installController>>>;
export interface SpeculativeActionExtensionDependencies {
	readonly createExecutionWorlds?: (
		context: SpeculativeActionExecutionWorldContext,
	) => readonly AgentExecutionWorld[];
	readonly createHost?: typeof createSpeculativeActionHost;
	readonly createSettingsStore?: (cwd: string) => SpeculativeSettingsStore;
	readonly createWorkspaceSandboxService?: () => WorkspaceSandboxService;
	readonly selfSpeculationFetch?: typeof globalThis.fetch;
	/** Observes every Drafter response, including Actor probes, without receiving credentials. */
	readonly onDrafterResponse?: (
		message: AssistantMessage,
		requestSessionID?: string,
		request?: {
			readonly toolChoice?: unknown;
			readonly toolNames: readonly string[];
		},
	) => void;
	readonly onMetrics?: (metrics: SpeculativeActionMetrics, routes: ExecutionRoutesSnapshot) => void;
}
export interface SpeculativeActionExecutionWorldContext {
	readonly cwd: string;
	readonly autoResizeImages: boolean;
	readonly settings: () => EffectiveSpeculativeActionSettings;
}
export function normalizeSpeculativeActionSettings(input: SpeculativeActionPackageSettings | undefined) {
	const config = resolveSpeculativeConfig(input?.config);
	const agent = withSpeculativeConfig(config, () => normalizeSpeculativeAgentSettings(input));
	const model = typeof input?.draftModel === "string" ? input.draftModel.trim() : undefined;
	const { maxCertificates, maxBytes } = config.storage;
	return {
		...agent,
		...(input?.config ? { config: input.config } : {}),
		...(model ? { draftModel: model } : {}),
		searchExecution: input?.searchExecution === "native" ? "native" : "captured",
		executionStoreMaxEntries: positiveInteger(input?.executionStoreMaxEntries, maxCertificates),
		executionStoreMaxBytes: positiveInteger(input?.executionStoreMaxBytes, maxBytes),
		executionRouting: {
			primary: input?.executionRouting?.primary !== false,
			nativeFallback: input?.executionRouting?.nativeFallback !== false,
		},
	} as const;
}
export function createSpeculativeActionExtension(
	dependencies: SpeculativeActionExtensionDependencies = {},
): ExtensionFactory {
	return (pi) => {
		let controller: SpeculativeActionController | undefined;
		const sessions = new RuntimeLifecycleLane();
		const actorStream = new ActorStreamPreviewTracker();
		const providerRequest = new AsyncLocalStorage<"drafter">();
		pi.on("before_provider_request", (event) =>
			providerRequest.getStore() === "drafter"
				? event.payload
				: controller?.decorateActorPayload(event.payload),
		);
		for (const definition of createPiToolDefinitions(process.cwd()).values()) {
			pi.registerTool({
				...(definition as import("@earendil-works/pi-coding-agent").ToolDefinition),
				execute: (callID, input, signal, onUpdate, context) => {
					const fallback: AgentTool = {
						...definition,
						execute: (id, args, abort, update) =>
							definition.execute(id, args as never, abort, update as never, context),
					};
					return executeSdkTool(context, fallback, [callID, input, signal, onUpdate as never]);
				},
			});
		}
		pi.on("session_start", (_event, ctx) =>
			sessions.run(async () => {
				await controller?.dispose();
				controller = await installController(ctx, pi, dependencies, providerRequest);
			}),
		);
		pi.on("context", async (event, ctx) => {
			actorStream.clear();
			await controller?.startTurn(event.messages, ctx);
		});
		pi.on("message_update", (event, ctx) => {
			const update = event.assistantMessageEvent;
			controller?.observeActorOutput(update);
			for (const preview of actorStream.observe(update)) {
				controller?.previewActorCall(
					preview.call.name,
					preview.call.id,
					preview.call.arguments,
					ctx.signal,
				);
			}
		});
		pi.on("message_end", (event) => {
			if (event.message.role === "assistant") {
				const content = (event.message as { content?: unknown }).content;
				const toolCalls = Array.isArray(content)
					? content
							.filter(
								(part): part is { type: "toolCall"; name: string; arguments: unknown } =>
									Boolean(part) &&
									typeof part === "object" &&
									(part as { type?: unknown }).type === "toolCall" &&
									typeof (part as { name?: unknown }).name === "string",
							)
							.map((part) => ({ tool: part.name, args: part.arguments }))
					: [];
				controller?.finishActorOutput(toolCalls);
			}
		});
		pi.on("turn_end", () => controller?.finishTurn(false));
		pi.on("agent_settled", () => controller?.finishTurn(true));
		pi.on("session_shutdown", (_event, ctx) =>
			sessions.run(async () => {
				ctx.ui.setStatus(STATUS_KEY, undefined);
				const current = controller;
				controller = undefined;
				await current?.dispose().catch(() => undefined);
			}),
		);
		pi.registerCommand("speculative-action", {
			description: "Configure speculative action pre-execution",
			handler: (args: string, ctx: ExtensionCommandContext) => runCommand(args, ctx, controller),
		});
	};
}
export default createSpeculativeActionExtension();
async function installController(
	context: ExtensionContext,
	pi: ExtensionAPI,
	dependencies: SpeculativeActionExtensionDependencies,
	providerRequest: AsyncLocalStorage<"drafter">,
) {
	let ui: ExtensionUIContext | undefined;
	let latestContext = context;
	let currentTurnID: string | undefined;
	let unavailableDraftModel: string | undefined;
	const sessionID = context.sessionManager.getSessionId();
	let lastTurnID: string | undefined;
	let turnSequence = 0;
	let turnTools: readonly AgentTool[] = [];
	let actorDispatched: PromiseWithResolvers<void> | undefined;
	const releaseActorDispatched = () => {
		actorDispatched?.resolve();
		actorDispatched = undefined;
	};
	const settingsStore =
		dependencies.createSettingsStore?.(context.cwd) ?? new SpeculativeActionSettingsStore(context.cwd);
	await settingsStore.load(context.isProjectTrusted());
	const initial = settingsStore.effective();
	const configuration = new SpeculativeConfiguration(initial?.config);
	let currentSettings = normalizeSpeculativeActionSettings(initial);
	let currentMetrics: SpeculativeTraceSummary = emptySpeculativeTraceSummary({
		cacheCapacity: currentSettings.resourceCacheMaxEntries,
		cacheByteCapacity: currentSettings.resourceCacheMaxBytes,
	});
	const settings = () => currentSettings;
	const drafterBudget = new DrafterTaskBudget();
	const lifecycle = new RuntimeLifecycleLane();
	type SearchProfile = Awaited<ReturnType<typeof createClosedSearchProfile>>;
	type SearchRoute = {
		ready: Promise<SearchProfile | undefined>;
		profile?: SearchProfile;
	};
	let search: SearchRoute | undefined;
	const closedSearchEnabled = () => !lifecycle.sealed && currentSettings.searchExecution !== "native";
	const prepareSearch = (): Promise<SearchProfile | undefined> => {
		if (search) return search.ready;
		const entry: SearchRoute = {
			ready: createClosedSearchProfile(context.cwd).then(
				(profile) => (entry.profile = profile),
				() => undefined,
			),
		};
		search = entry;
		return entry.ready;
	};
	const resetSearch = async () => {
		const previous = search;
		search = undefined;
		await previous?.ready.then((profile) => profile?.dispose());
	};
	// Registry completion takes raw per-API options; Drafter options are simple (reasoning levels) like the Actor's.
	const completeDraft: CreateSpeculativeActionHostOptions["complete"] = (model, llmContext, options) =>
		providerRequest.run("drafter", async () => {
			const pendingDispatch = options?.continuation ? undefined : actorDispatched?.promise;
			if (pendingDispatch) {
				await waitForCompletion(pendingDispatch, options?.signal);
				options?.signal?.throwIfAborted();
			}
			const registry = latestContext.modelRegistry;
			const provider = registry.getProvider(model.provider);
			const auth = await registry.getApiKeyAndHeaders(model);
			if (!provider || !auth.ok)
				throw new Error(auth.ok ? `Unknown provider: ${model.provider}` : auth.error);
			const { onToolCall, continuation: _continuation, ...streamOptions } = options ?? {};
			let request: Parameters<NonNullable<SpeculativeActionExtensionDependencies["onDrafterResponse"]>>[2];
			const stream = provider.streamSimple({ ...model, baseUrl: auth.baseUrl ?? model.baseUrl }, llmContext, {
				...streamOptions,
				apiKey: streamOptions.apiKey ?? auth.apiKey,
				onPayload: dependencies.onDrafterResponse
					? async (payload, model) => {
							const next = await streamOptions.onPayload?.(payload, model);
							try {
								const selected = asRecord(next === undefined ? payload : next);
								request = {
									...(selected?.tool_choice === undefined ? {} : { toolChoice: selected.tool_choice }),
									toolNames: Array.isArray(selected?.tools)
										? selected.tools.flatMap((tool) => {
												const definition = asRecord(tool);
												const name = asRecord(definition?.function)?.name ?? definition?.name;
												return typeof name === "string" ? [name] : [];
											})
										: [],
								};
							} catch {
								/* Diagnostics cannot change the provider payload. */
							}
							return next;
						}
					: streamOptions.onPayload,
				headers: { ...auth.headers, ...streamOptions.headers },
				env: { ...auth.env, ...streamOptions.env },
			});
			if (onToolCall) {
				const tracker = new ActorStreamPreviewTracker();
				for await (const update of stream) {
					for (const preview of tracker.observe(update)) {
						try {
							onToolCall({ type: "toolCall", ...preview.call });
						} catch {
							/* Streaming emission cannot abort the underlying drafter completion. */
						}
					}
				}
			}
			const message = await stream.result();
			try {
				dependencies.onDrafterResponse?.(message, streamOptions.sessionId, request);
			} catch {
				/* Reporting cannot change inference. */
			}
			return message;
		});
	const draftModelFor = (actorModel: Model<Api>) => {
		const reference = settings().draftModel;
		const model = reference
			? findExactModelReferenceMatch(reference, latestContext.modelRegistry.getAvailable())
			: actorModel;
		if (!model && reference !== unavailableDraftModel)
			ui?.notify(`Drafter model ${reference} is unavailable; drafting with the active model.`, "warning");
		unavailableDraftModel = model ? undefined : reference;
		return model ?? actorModel;
	};
	const selfSpeculation = new SelfSpeculationCoordinator({
		settings: () => {
			const configured = settings().selfSpeculation;
			return settings().enabled ? configured : { ...configured, enabled: false };
		},
		fetch: dependencies.selfSpeculationFetch,
		// Without reasoning, the Drafter must answer with the calls the Actor's own reasoning is heading for.
		draftFork: async ({ model, context: actorContext, reasoning, content, signal, temperature }) => {
			const message = await drafterBudget.run({
				model: draftModelFor(model),
				context: {
					...actorContext,
					messages: [
						...actorContext.messages,
						{
							role: "user",
							timestamp: Date.now(),
							content: `The assistant has begun its next reply. Its reasoning so far:\n<reasoning>\n${reasoning}\n</reasoning>${content ? `\nIts reply so far:\n${content}` : ""}\nCall exactly the tool or tools it is about to call next, with the arguments it will use.`,
						},
					],
				},
				options: { signal, temperature, onPayload: forceToolChoice(undefined) },
				complete: completeDraft,
			});
			return (
				message?.content.flatMap((item) =>
					item.type === "toolCall" ? [{ tool: item.name, input: item.arguments }] : [],
				) ?? []
			);
		},
	});
	const piToolSettings = loadPiToolSettings(context);
	const patternWorkspaceIdentity = await resolvePatternWorkspaceIdentity(context.cwd);
	const primaryExecutionWorlds = configuration.run(
		() =>
			dependencies.createExecutionWorlds?.({
				cwd: context.cwd,
				autoResizeImages: piToolSettings.autoResizeImages,
				settings,
			}) ?? [],
	);
	let storeRoot =
		configuration.current.storage.root ?? path.join(getAgentDir(), "speculative-action", "process-reuse");
	try {
		await Promise.all(
			[storeRoot, path.dirname(patternAwarePersistenceFile(patternWorkspaceIdentity, getAgentDir()))].map(
				(root) => mkdir(root, { recursive: true, mode: 0o700 }),
			),
		);
		storeRoot = await realpath(storeRoot);
	} catch {
		/* An unavailable cache cannot prevent the original tools from running. */
	}
	configuration.update({
		...configuration.current,
		storage: { ...configuration.current.storage, root: storeRoot },
	});
	const store = { reservedRoot: true } as const;
	const rawProcessExecutor = adaptProcessToolOperations(
		createControlledBashOperations({
			shellPath: getShellConfig(piToolSettings.shellPath).shell,
		}),
	);
	const processBackend = configuration.run(() => new LinuxProcessReuseBackend({ storeRoot, store }));
	const processCoordinator = new ProcessExecutionCoordinator(
		processBackend.completedReplayExecutor(rawProcessExecutor, {
			sourceRoot: context.cwd,
			invocation: (request) =>
				resolvePiToolInvocation(
					"bash",
					{ command: request.command, timeout: request.timeout },
					{
						cwd: request.cwd,
						shellPath: piToolSettings.shellPath,
						environment: definedProcessEnvironment(request.environment),
					},
				)?.process,
		}),
	);
	const workspaceSandbox = configuration.run(
		() => dependencies.createWorkspaceSandboxService?.() ?? new WorkspaceSandboxService(),
	);
	workspaceSandbox.useContentStore(processBackend.store);
	const processWorld = configuration.run(() =>
		createRestorableProcessExecutionWorld({
			backend: processBackend,
			workspaceSandbox,
			coordinator: processCoordinator,
			tools: ["bash"],
			storeRoot,
		}),
	);
	const resourceWorld = createResourceSnapshotExecutionWorld(PI_ACTION_SEMANTICS, {
		maxBytes: () => currentSettings.resourceCacheMaxBytes,
		persistentInputs: { store: processBackend.store, internalCache: true },
	});
	const executionWorlds = [
		...new Set([
			...primaryExecutionWorlds,
			processWorld,
			workspaceSandbox.createExecutionWorld(),
			{ ...resourceWorld, storage: processWorld.storage },
		]),
	];
	const primaryExecutionWorldIDs = new Set(primaryExecutionWorlds.map((world) => world.id));
	const speculativeExecutionWorldEnabled = (backend: string): boolean =>
		primaryExecutionWorldIDs.has(backend)
			? currentSettings.executionRouting.primary
			: currentSettings.executionRouting.nativeFallback;
	const controls = new Set(executionWorlds.flatMap((world) => (world.storage ? [world.storage] : [])));
	const configureExecutionStorage = () => {
		for (const control of controls)
			control.configure({
				maxEntries: currentSettings.executionStoreMaxEntries,
				maxBytes: currentSettings.executionStoreMaxBytes,
			});
	};
	configureExecutionStorage();
	let executionDiagnostics: readonly ExecutionWorldDiagnosticSnapshot[] = [];
	const executionRoutes = (): ExecutionRoutesSnapshot => ({
		worlds: executionDiagnostics,
		actorProcessReplay: processWorld.nativeDiagnostics(
			currentSettings.reuseEnabled && currentSettings.executionRouting.nativeFallback,
		),
		primaryIDs: primaryExecutionWorldIDs,
	});
	const agentTools = new Map(
		[
			...createPiToolDefinitions(context.cwd, {
				read: { autoResizeImages: piToolSettings.autoResizeImages },
				bash: {
					operations: processCoordinator.operations,
					shellPath: piToolSettings.shellPath,
					commandPrefix: piToolSettings.shellCommandPrefix,
				},
			}),
		].map(([name, definition]): [string, AgentTool] => [
			name,
			{
				...definition,
				execute: (callID, input, signal, onUpdate) =>
					definition.execute(callID, input as never, signal, onUpdate as never, latestContext),
			},
		]),
	);
	const selectTool = (tool: AgentTool) =>
		(isStockSdkTool(tool) && agentTools.get(tool.name)) || sdkCallbackTool(tool);
	const visibleMetrics = (): SpeculativeActionMetrics => ({
		...currentMetrics,
		actorProcessReuse: processWorld.actorMetrics(),
		selfSpeculation: selfSpeculation.snapshot(),
	});
	function renderFooter(): void {
		if (!ui) return;
		const m = visibleMetrics();
		const sp = m.tasks > 0 ? toolSpeedup(m) : null;
		const routes = executionRoutes();
		const ready = routes.worlds.filter((w) => w.state === "ready" || w.observation?.state === "ready").length;
		ui.setStatus(STATUS_KEY, `spec:${settings().enabled ? "on" : "off"} · ${sp === null ? "n/a" : `${sp.toFixed(2)}x`} · reused ${m.speculativeHits}/${m.actorActions} · worlds ${ready}/${routes.worlds.length}`);
	}
	const host = (dependencies.createHost ?? createSpeculativeActionHost)(sessionID, {
		cwd: context.cwd,
		configuration,
		getSettings: settings,
		complete: completeDraft,
		drafterBudget,
		draftModel: draftModelFor,
		preflight: ({ toolName }) => latestContext.isProjectTrusted() && pi.getActiveTools().includes(toolName),
		resolveInvocation: async (tool, input, definition) => {
			if (!definition || agentTools.get(tool) !== definition)
				return definition && sdkToolInvocation(definition, latestContext.cwd);
			if (closedSearchEnabled() && PI_CLOSED_SEARCH_TOOLS.includes(tool)) {
				const invocation = (await prepareSearch())?.invocations.get(tool);
				if (invocation) return invocation; // Qualification precedes identity binding; never switch an admitted call.
			}
			return resolvePiToolInvocation(tool, input, {
				cwd: latestContext.cwd,
				environment: piShellEnvironment(latestContext),
				autoResizeImages: piToolSettings.autoResizeImages,
				modelSupportsImages: latestContext.model?.input.includes("image") ?? true,
				shellPath: piToolSettings.shellPath,
				shellCommandPrefix: piToolSettings.shellCommandPrefix,
			});
		},
		executionWorlds,
		provenanceStore: processBackend.store,
		speculativeExecutionWorldEnabled,
		actorForkPlanSource: selfSpeculation.actorForkPlanSource,
		patternStateDirectory: getAgentDir(),
		patternStoreReservedRoot: true,
		patternWorkspaceIdentity,
		onEvent: (event) => {
			currentMetrics = reduceSpeculativeTrace(currentMetrics, event);
			renderFooter();
		},
	});
	const disconnectProbe = host.runtime.subscribe({
		turn_started: ({ startInput, decisionSequence }) =>
			selfSpeculation.startTurn(
				startInput.turnID,
				startInput.actorModel,
				startInput.context,
				decisionSequence,
			),
		candidate_materialized: (candidate) => selfSpeculation.addCandidate(candidate),
		actor_materialized: ({ action }) => selfSpeculation.observeActorAction(action),
		actor_settled: ({ settlement }) => selfSpeculation.observeActorSettlement(settlement),
	});
	const refreshExecutionDiagnostics = (refresh = false): Promise<void> =>
		lifecycle.admit(async () => {
			if (refresh) await resetSearch();
			if (currentSettings.enabled && currentSettings.executionRouting.nativeFallback) {
				processBackend.prewarm();
				workspaceSandbox.prewarm(context.cwd);
			}
			const preparations = [
				closedSearchEnabled() ? prepareSearch() : undefined,
				Promise.resolve().then(() => host.executionWorldDiagnostics(refresh)),
			] as const;
			// A failed provider cannot detach preparation from refresh or shutdown ownership.
			const [, diagnostics] = await Promise.all(preparations).finally(() => Promise.allSettled(preparations));
			executionDiagnostics = diagnostics;
			await recoverSpeculation(() => host.runtime.settingsChanged());
			renderFooter();
		});
	const controller = {
		settings,
		editableSettings: () => normalizeSpeculativeActionSettings(settingsStore.editable()),
		refreshExecutionDiagnostics,
		executionRoutes,
		maintainExecutionStorage: async (operation: "gc" | "clear") => {
			let entries = 0;
			let artifacts = 0;
			let failed = 0;
			for (const control of controls) {
				try {
					const result = await control.maintain(operation);
					entries += result.removedEntries;
					artifacts += result.removedArtifacts;
				} catch {
					failed++;
				}
			}
			await recoverSpeculation(() => refreshExecutionDiagnostics(true));
			return {
				text: `Reusable command history ${operation === "gc" ? "reclaimed" : "cleared"}: ${entries} entries, ${artifacts} artifacts${failed ? `; ${failed} execution worlds failed` : ""}.`,
				failed: failed > 0,
			};
		},
		setSettings: async (value: SpeculativeActionPackageSettings | undefined) => {
			const previous = currentSettings;
			if (value)
				settingsStore.setEffective(
					value,
					normalizeSpeculativeActionSettings(
						settingsStore.scope === "project" ? settingsStore.editable("global") : undefined,
					),
				);
			else settingsStore.clear();
			const effective = settingsStore.effective();
			const updatedConfig = effective?.config;
			configuration.update({ ...updatedConfig, storage: { ...updatedConfig?.storage, root: storeRoot } });
			currentSettings = normalizeSpeculativeActionSettings(effective);
			configureExecutionStorage();
			if (!currentSettings.enabled || !currentSettings.selfSpeculation.enabled) selfSpeculation.reset();
			await recoverSpeculation(() =>
				refreshExecutionDiagnostics(
					previous.searchExecution !== currentSettings.searchExecution ||
						!isDeepStrictEqual(previous.executionRouting, currentSettings.executionRouting) ||
						!isDeepStrictEqual(previous.config, currentSettings.config),
				),
			);
			await settingsStore.flush(); // Applied for this session either way; callers report whether it was saved.
		},
		startTurn: async (messages: AgentMessage[], nextContext: ExtensionContext) => {
			latestContext = nextContext;
			const model = nextContext.model;
			const turn = currentSdkTurn(nextContext);
			if (!model || !turn) return;
			try {
				if (currentTurnID) await host.finishTurn(currentTurnID);
				const turnID = (currentTurnID = `turn_${++turnSequence}`);
				const tools = (turnTools = turn.tools.map(selectTool));
				turn.execute = (tool, args) => {
					const [callID, input, signal] = args;
					const selected = selectTool(tool);
					return host.execute(
						{
							turnID,
							id: callID,
							tool: tool.name,
							args: input,
							tools: tools.map((current) => (current.name === tool.name ? selected : current)),
						},
						signal,
						async (operation) =>
							operation.invocation?.authoritative
								? (
										await operation.invocation.authoritative({
											callID,
											args: operation.input,
											signal: signal ?? new AbortController().signal,
										})
									).result
								: selected.execute(...args),
					);
				};
				const actorContext = {
					systemPrompt: nextContext.getSystemPrompt(),
					messages: convertToLlm(messages),
					tools: [...turnTools],
				};
				releaseActorDispatched();
				actorDispatched = Promise.withResolvers<void>();
				await host.startTurn(
					{
						turnID: currentTurnID,
						actorModel: model,
						context: actorContext,
						actorOptions: nextContext.signal ? { signal: nextContext.signal } : undefined,
						tools: turnTools,
					},
					nextContext.signal,
				);
				if (currentSettings.enabled && currentSettings.executionRouting.nativeFallback) {
					const prewarmCwd = nextContext.cwd;
					setImmediate(() => {
						if (lifecycle.sealed) return;
						processBackend.prewarm();
						workspaceSandbox.prewarm(prewarmCwd);
					});
				}
			} catch {
				releaseActorDispatched();
				// Speculation is optional; the actor request remains authoritative.
			}
		},
		previewActorCall: (
			tool: string,
			callID: string,
			input: unknown,
			signal?: AbortSignal,
		) => {
			const turnID = currentTurnID;
			if (!turnID || signal?.aborted) return;
			void recoverSpeculation(() =>
				host.previewActorCall({ turnID, id: callID, tool, args: input, tools: turnTools }, signal),
			);
		},
		decorateActorPayload: (payload: unknown) => {
			const pendingDispatch = actorDispatched;
			if (pendingDispatch)
				setImmediate(() => {
					if (actorDispatched === pendingDispatch) releaseActorDispatched();
				});
			return selfSpeculation.decorateActorPayload(payload);
		},
		observeActorOutput: (event: Parameters<SelfSpeculationCoordinator["observeActorOutput"]>[0]) => {
			releaseActorDispatched();
			selfSpeculation.observeActorOutput(event);
		},
		finishActorOutput: (toolCalls?: readonly { readonly tool: string; readonly args: unknown }[]) => {
			releaseActorDispatched();
			selfSpeculation.finishActorOutput();
			const turnID = currentTurnID;
			const reconcile = host.reconcileActorOutput;
			if (turnID && toolCalls !== undefined && reconcile)
				void recoverSpeculation(() => reconcile(turnID, toolCalls, turnTools));
		},
		finishTurn: async (terminal = false) => {
			releaseActorDispatched();
			const turnID = currentTurnID ?? (terminal ? lastTurnID : undefined);
			if (!turnID) return;
			if (currentTurnID) {
				currentTurnID = undefined;
				lastTurnID = turnID;
			}
			await recoverSpeculation(() => host.finishTurn(turnID, terminal));
			if (terminal) selfSpeculation.reset();
			else selfSpeculation.endTurn();
			if (terminal) lastTurnID = undefined;
		},
		statusText: () => {
			const s = settings();
			const m = visibleMetrics();
			const sp = m.tasks > 0 ? toolSpeedup(m) : null;
			const ss = selfSpeculation.snapshot();
			return [
				`spec=${s.enabled ? "on" : "off"} reuse=${s.reuseEnabled ? "on" : "off"} drafter=${s.drafterEnabled ? "on" : "off"} pattern=${s.patternAware.enabled ? "on" : "off"} selfSpec=${s.selfSpeculation.enabled ? "on" : "off"}`,
				`reused=${m.speculativeHits}/${m.actorActions} (${m.exactReuseHits} exact, ${m.inputReuseHits} inputs) speedup=${sp === null ? "n/a" : `${sp.toFixed(2)}x`} hidden=${Math.round(m.hiddenComputeMs)}ms/${Math.round(m.toolComputeMs ?? 0)}ms`,
				`drafter=${host.drafterBudgetSnapshot().budget.requests} reqs selfSpec=${ss.forkCompletions}/${ss.forkRequests} forks D3=${ss.verifiedAcceptedDraftTokens}/${ss.verifiedDraftTokens}`,
				...executionRoutes().worlds.map((w) => `${w.id}: ${w.state} (${w.detail})`),
			].join("\n");
		},
		dispose: () => {
			releaseActorDispatched();
			sdk.dispose();
			ui?.setStatus(STATUS_KEY, undefined);
			ui = undefined;
			return lifecycle.dispose(async () => {
				if (executionDiagnostics.some((world) => world.state === "registered")) {
					const updated = await recoverSpeculation(() => host.executionWorldDiagnostics(false));
					if (updated) executionDiagnostics = updated;
				}
				const routes = executionRoutes();
				return Promise.resolve()
					.then(() => settingsStore.flush())
					.finally(() => host.dispose())
					.finally(disconnectProbe)
					.finally(() => workspaceSandbox.dispose())
					.finally(() => selfSpeculation.dispose())
					.finally(resetSearch)
					.finally(() => {
						try {
							dependencies.onMetrics?.(visibleMetrics(), routes);
						} catch {
							/* Reporting cannot change cleanup. */
						}
					});
			});
		},
	} as const;
	const sdk = attachSdkTools(context, [...agentTools.values()], () => pi.getActiveTools());
	await recoverSpeculation(() => refreshExecutionDiagnostics());
	ui = context.ui;
	renderFooter();
	return configuration.bind(controller);
}
async function recoverSpeculation<T>(operation: () => Promise<T>): Promise<T | undefined> {
	try {
		return await operation();
	} catch {
		return undefined;
	}
}
function piShellEnvironment(context: ExtensionContext): Readonly<Record<string, string>> {
	const environment: NodeJS.ProcessEnv = { ...process.env };
	const pathKey = Object.keys(environment).find((key) => key.toLowerCase() === "path") ?? "PATH";
	const binDirectory = path.join(getAgentDir(), "bin");
	const currentPath = environment[pathKey] ?? "";
	if (!currentPath.split(path.delimiter).includes(binDirectory)) {
		environment[pathKey] = [binDirectory, currentPath].filter(Boolean).join(path.delimiter);
	}
	delete environment.PI_SESSION_ID;
	delete environment.PI_SESSION_FILE;
	delete environment.PI_PROVIDER;
	delete environment.PI_MODEL;
	delete environment.PI_REASONING_LEVEL;
	environment.PI_SESSION_ID = context.sessionManager.getSessionId();
	const sessionFile = context.sessionManager.getSessionFile();
	if (sessionFile) environment.PI_SESSION_FILE = sessionFile;
	if (context.model) {
		environment.PI_PROVIDER = context.model.provider;
		environment.PI_MODEL = context.model.id;
	}
	if (context.thinkingLevel) environment.PI_REASONING_LEVEL = context.thinkingLevel;
	return definedProcessEnvironment(environment);
}
function loadPiToolSettings(context: ExtensionContext) {
	const settings = SettingsManager.create(context.cwd, getAgentDir(), {
		projectTrusted: context.isProjectTrusted(),
	});
	return {
		shellPath: settings.getShellPath(),
		shellCommandPrefix: settings.getShellCommandPrefix(),
		autoResizeImages: settings.getImageAutoResize(),
	};
}
async function runCommand(args: string, ctx: ExtensionContext, controller: SpeculativeActionController | undefined): Promise<void> {
	if (!controller) return void ctx.ui.notify("Speculative action runtime is unavailable.", "error");
	const cmd = args.trim().toLowerCase();
	if (cmd === "on" || cmd === "off") {
		const saved = await controller.setSettings({ ...controller.editableSettings(), enabled: cmd === "on" }).then(() => "", (e: unknown) => ` (not saved: ${errorMessage(e)})`);
		const s = controller.settings();
		ctx.ui.notify(`Speculation ${s.enabled ? "on" : "off"}, reuse ${s.reuseEnabled ? "on" : "off"}${saved}.`, saved ? "warning" : "info");
	} else if (cmd === "reset") {
		await controller.setSettings(undefined);
		ctx.ui.notify("Speculative action settings reset.", "info");
	} else if (cmd === "status" || !cmd) {
		await recoverSpeculation(() => controller.refreshExecutionDiagnostics(true));
		ctx.ui.notify(controller.statusText(), "info");
	} else if (cmd === "gc" || cmd === "clear") {
		const report = await recoverSpeculation(() => controller.maintainExecutionStorage(cmd));
		ctx.ui.notify(report?.text ?? "Maintenance failed.", report && !report.failed ? "info" : "warning");
	} else {
		ctx.ui.notify("Usage: /speculative-action [on|off|status|reset|gc|clear]", "warning");
	}
}
function findExactModelReferenceMatch(reference: string, models: readonly Model<Api>[]): Model<Api> | undefined {
	const normalized = reference.trim().toLowerCase();
	if (!normalized) return undefined;
	const canonical = models.filter((m) => `${m.provider}/${m.id}`.toLowerCase() === normalized);
	if (canonical.length === 1) return canonical[0];
	if (canonical.length > 1 || normalized.includes("/")) return undefined;
	const byID = models.filter((m) => m.id.toLowerCase() === normalized);
	return byID.length === 1 ? byID[0] : undefined;
}
