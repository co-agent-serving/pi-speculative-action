import type { AgentToolCall } from "@earendil-works/pi-agent-core";
import { calculateContextTokens } from "@earendil-works/pi-agent-core";
import type {
	Api,
	AssistantMessage,
	Context,
	Model,
	SimpleStreamOptions,
	ToolResultMessage,
} from "@earendil-works/pi-ai";
import { clampThinkingLevel, fauxAssistantMessage } from "@earendil-works/pi-ai";
import type { ActionKey } from "./action-semantics.ts";
import type { DrafterModelOptions } from "./agent-integration.ts";
import type { CallGenerator, CompletedCall, GeneratedCall, GeneratorTurn } from "./call-generators.ts";
import type { DrafterRequestSettings } from "./config-schema.ts";
import {
	clampCandidateLimit,
	DEFAULTS,
	speculativeConfig,
	drafterRequestTemperature,
	normalizeDrafterRequestSettings,
} from "./config-schema.ts";
import type { ToolSettlement } from "./execution-world.ts";
import { canonicalToolObservation } from "./execution-world.ts";
import { BoundedRecencyMap, immutableSnapshot, stableValueHash } from "./primitives.ts";
import { coversDrafterRoot, type PatternPlanSourceController } from "./pattern-plan-source.ts";
import { waitForCompletion } from "./runtime-lifecycle.ts";
import { predictionLearning, SourceRequestSuppressed } from "./settlement.ts";
const DRAFTER_POLICY = Object.freeze({
	maxOutputTokens: 1024,
	minContinuationProbability: 0.25,
	maxPrivateObsChars: 4096,
	truncateHeadFraction: 0.75,
});
export interface DrafterBudgetSnapshot {
	readonly requests: number;
	readonly reportedTokens: number;
	readonly unreportedRequests: number;
}
/** Shared usage accounting; request limits belong to the host and provider. */
export class DrafterTaskBudget {
	private latest = this.empty();
	private active: typeof this.latest | undefined = this.latest;
	async run(input: {
		readonly model: Model<Api>;
		readonly context: Context;
		readonly options?: SimpleStreamOptions;
		readonly complete: (
			model: Model<Api>,
			context: Context,
			options?: SimpleStreamOptions,
		) => Promise<AssistantMessage>;
	}): Promise<AssistantMessage> {
		input.options?.signal?.throwIfAborted();
		const state = (this.active ??= this.latest = this.empty());
		state.requests++;
		state.unreportedRequests++;
		const message = await input.complete(input.model, input.context, input.options);
		const tokens = calculateContextTokens(message.usage);
		if (
			Number.isFinite(tokens) &&
			tokens >= 0 &&
			(tokens > 0 || !["error", "aborted"].includes(message.stopReason))
		) {
			state.reportedTokens += tokens;
			state.unreportedRequests--;
		}
		return message;
	}
	finishTask(): void {
		this.active = undefined;
	}
	snapshot(): DrafterBudgetSnapshot {
		return { ...this.latest };
	}
	private empty() {
		return { requests: 0, reportedTokens: 0, unreportedRequests: 0 };
	}
}
/** Probability calibration follows actual tool context and workflow shape, never argument churn. */
export function drafterOpportunityKey(
	model: Model<Api>, context: Context, schemas?: Readonly<Record<string, string>>,
	hints: readonly { readonly tool: string; readonly horizon?: number }[] = [], kind = "root",
): string {
	const previous = [...context.messages].reverse().find(
		(m) => m.role === "assistant" && m.content.some((part) => part.type === "toolCall"),
	);
	const calls = previous?.role === "assistant"
		? [...new Set(previous.content.flatMap((part) => (part.type === "toolCall" ? [part.name] : [])))].sort()
		: [];
	return JSON.stringify([
		model.provider, model.api, model.baseUrl, model.id, kind,
		stableValueHash(schemas ?? context.tools ?? []), calls,
		[...new Set(hints.map((hint) => JSON.stringify([hint.tool, hint.horizon ?? 0])))].sort(),
	]);
}
interface DrafterBatch {
	readonly model: Model<Api>;
	readonly context: Context;
	readonly options: SimpleStreamOptions;
	readonly key: string;
	readonly budgetPolicy: DrafterRequestSettings;
}
interface DrafterObservation {
	readonly message: ToolResultMessage;
	readonly key: string;
}
interface DrafterCall {
	readonly call: AgentToolCall;
	action?: ActionKey;
	result?: DrafterObservation;
}
export interface DrafterPlanSnapshot {
	readonly budget: DrafterBudgetSnapshot;
}
export function createDrafterPlanSource(
	input: DrafterModelOptions & {
		readonly sessionID: string;
		readonly patternHints?: PatternPlanSourceController["hints"];
	},
) {
	const batches = new WeakMap<GeneratorTurn, Promise<(DrafterBatch & { skipRoot: boolean }) | undefined>>();
	const turnState = new WeakMap<GeneratorTurn, { rootContinuations: number; peerContinuations: number; continued: Set<string> }>();
	const stateFor = (turn: GeneratorTurn) => {
		let state = turnState.get(turn);
		if (!state) turnState.set(turn, (state = { rootContinuations: 0, peerContinuations: 0, continued: new Set() }));
		return state;
	};
	const budget = input.drafterBudget ?? new DrafterTaskBudget();
	// Separate Beta(1, 1) estimates over the latest 32 eligible outcomes per model, depth class, and tool.
	const calibration = new BoundedRecencyMap<
		string,
		{
			matches: number[];
			adoptions: number[];
		}
	>(speculativeConfig().prediction.calibrationBuckets);
	const peerCalibration = new BoundedRecencyMap<string, number[]>(speculativeConfig().prediction.calibrationBuckets);
	const calibrationKey = (batch: DrafterBatch, tool: string, depth = 0) =>
		JSON.stringify([batch.model.id, tool, depth > 0 ? 1 : 0]);
	const probability = (samples: readonly number[] = []) =>
		(samples.reduce((sum, value) => sum + value, 0) +
			speculativeConfig().prediction.calibrationSuccessPrior) /
		(samples.length +
			speculativeConfig().prediction.calibrationSuccessPrior +
			speculativeConfig().prediction.calibrationFailurePrior);
	const observe = (samples: number[], value: number) => {
		samples.push(value);
		if (samples.length > speculativeConfig().prediction.calibrationWindow) samples.shift();
	};
	const completeRequest = async (
		batch: DrafterBatch, context: Context, signal: AbortSignal,
		report: ((tokens: number) => void) | undefined, force?: true | string,
	) => {
		signal.throwIfAborted();
		const options = {
			...batch.options,
			maxTokens: Math.min(batch.options.maxTokens ?? DRAFTER_POLICY.maxOutputTokens, DRAFTER_POLICY.maxOutputTokens),
			deferred: false,
			sessionId: batch.options.sessionId ?? input.sessionID,
			cacheRetention: batch.options.cacheRetention ?? ("short" as const),
		};
		const forced = !options.reasoning && force
			? { onPayload: forceToolChoice(options.onPayload, force === true ? undefined : force) }
			: {};
		const response = await waitForCompletion(
			budget.run({ model: batch.model, context, options: { ...options, ...forced, signal }, complete: input.complete })
				.then((message) => {
					if (!message) return undefined;
					report?.(calculateContextTokens(message.usage));
					if (message.stopReason === "error" || message.stopReason === "aborted")
						throw new Error(message.errorMessage ?? `Drafter stopped with ${message.stopReason}`);
					return message;
				}),
			signal,
		);
		if (response.status !== "completed") return;
		return response.value;
	};
	const prepare = (turn: GeneratorTurn) => {
		const existing = batches.get(turn);
		if (existing) return existing;
		const { startInput, data, settings, signal } = turn;
		const drafter = normalizeDrafterRequestSettings(settings.sourceConfig);
		const ready = (async () => {
			const { draftModel, getDraftOptions } = input;
			const { actorModel, actorOptions } = startInput;
			// Optional pattern hints follow the Actor history to preserve its prefix.
			const patternConfig = settings.sourceConfig?.patternAware;
			const patternDisabled =
				typeof patternConfig === "object" &&
				patternConfig !== null &&
				(patternConfig as { enabled?: unknown }).enabled === false;
			const hasPriorToolHistory = startInput.context.messages.some(
				(message) => message.role === "assistant" && message.content.some((part) => part.type === "toolCall"),
			);
			const hints =
				patternDisabled || (!drafter.drafterPatternHints && !hasPriorToolHistory)
					? []
					: await input
							.patternHints?.({
								sessionID: startInput.sessionID,
								startInput,
								schemaHashes: data.schemaHashes,
								patternIdentities: data.patternIdentities,
								settings,
							})
							.catch(() => []);
			if (signal.aborted) return undefined;
			const selected: Context = settings.tools
				? {
						...startInput.context,
						tools: startInput.context.tools?.filter((tool) => settings.tools!.includes(tool.name)),
					}
				: startInput.context;
			const context: Context =
				drafter.drafterPatternHints && hints?.length
					? {
							...selected,
							messages: [
								...selected.messages,
								{
									role: "user",
									timestamp: Date.now(),
									content: `(Speculation hint, not from the user.) Calls that followed similar steps in this workspace:\n${hints.map((hint) => `- ${hint.tool} ${JSON.stringify(hint.input)}${hint.horizon === undefined ? "" : `; expected after ${hint.horizon} batches`}`).join("\n")}`,
								},
							],
						}
					: selected;
			const model = (typeof draftModel === "function" ? await draftModel(actorModel) : draftModel) ?? actorModel;
			if (signal.aborted) return undefined;
			const key = drafterOpportunityKey(model, startInput.context, data.schemaHashes, hints);
			const configuredDraftOptions = getDraftOptions
				? await getDraftOptions({ actorModel, draftModel: model, actorOptions, signal })
				: actorOptions;
			if (signal.aborted) return undefined;
			const { reasoning: requestedReasoning, ...requestOptions } = configuredDraftOptions ?? {};
			const reasoning = clampThinkingLevel(model, getDraftOptions ? (requestedReasoning ?? "off") : "off");
			return {
				model, context, key, budgetPolicy: drafter,
				options: { ...requestOptions, reasoning: reasoning === "off" ? undefined : reasoning },
				skipRoot: hints?.some(coversDrafterRoot) ?? false,
			};
		})();
		batches.set(turn, ready);
		return ready;
	};
	const draft = async (
		turn: GeneratorTurn,
		batch: DrafterBatch,
		signal: AbortSignal,
		group: string,
		depth = 0,
		after?: string,
		admitted?: () => void,
		pathProbability = 1,
		allowCascade = true,
		peerBucket?: string,
	): Promise<void> => {
		await turn.request("drafter", depth ? "continuation" : "proposal", signal, async (signal, report) => {
			const message = await completeRequest(
				batch,
				batch.context,
				signal,
				report,
				true,
			);
			if (!message) return 0;
			const calls = message.content.filter((item): item is AgentToolCall => item.type === "toolCall");
			if (!calls.length || new Set(calls.map((call) => call.id)).size !== calls.length) return 0;
			const members: (DrafterCall & {
				issued?: GeneratedCall;
				started: number;
				stepProb: number;
				mismatched?: boolean;
				onMismatch?: () => void;
			})[] = [];
			let previousWrite: string | undefined;
			for (const [index, call] of calls.entries()) {
				const bucket = calibrationKey(batch, call.name, depth);
				const samples = calibration.get(bucket);
				const stepProb = probability(samples?.matches);
				const member: (typeof members)[number] = { call, started: performance.now(), stepProb };
				const issued = await turn.issue(
					{
						group,
						id: String(index),
						source: "drafter",
						tool: call.name,
						input: call.arguments,
						depth,
						horizon: depth,
						latestHorizon: depth,
						conditionalProbability: stepProb,
						empiricalProbability: pathProbability * stepProb,
						adoptionProbability: probability(samples?.adoptions),
						onFeedback: (settlement, served) => {
							const result = predictionLearning(settlement, served);
							const row = calibration.getOrCreate(bucket, () => ({ matches: [], adoptions: [] }));
							if (result.matched !== undefined) {
								observe(row.matches, Number(result.matched));
								if (peerBucket)
									observe(peerCalibration.getOrCreate(peerBucket, () => []), Number(result.matched));
								if (!result.matched) {
									member.mismatched = true;
									member.onMismatch?.();
								}
							}
							if (result.adopted !== undefined) observe(row.adoptions, Number(result.adopted));
						},
					},
					{ after, previousWrite, signal },
				);
				member.action = issued?.key;
				member.issued = issued;
				members.push(member);
				if (issued) {
					// The Drafter owns every run whose arguments depend on this private forecast.
					const withdraw = () => {
						const turnDone = depth > 0 ? (turn.continuationSignal ?? turn.signal).aborted : turn.signal.aborted;
						if (!turnDone) void turn.session.release(issued.run.runID);
					};
					if (signal.aborted) withdraw();
					else signal.addEventListener("abort", withdraw, { once: true });
					if (!signal.aborted) admitted?.();
				}
				if (issued && issued.effect !== "observation") previousWrite = issued.run.runID;
			}
			if (signal.aborted) return 0;
			const results = members.map(async (member) => {
				if (!member.issued) return;
				const result = await member.issued.run.completion;
				if (result.status !== "completed") return;
				member.result = privateObservation(member.call, result.output, member.action);
				return { ...member.issued, output: result.output };
			});
			void Promise.all(results).then((peers) => {
				if (!signal.aborted && peers.every((p): p is CompletedCall => !!p)) turn.peers("drafter", peers);
			});
			const maxContinuations = batch.budgetPolicy.drafterMaxDepth;
			const tState = stateFor(turn);
			if (
				allowCascade &&
				depth < batch.budgetPolicy.drafterMaxDepth &&
				tState.rootContinuations < maxContinuations &&
				members.length > 0 &&
				members.every((m) => m.issued)
			) {
				const nextPathProb = pathProbability * Math.max(...members.map((m) => m.stepProb));
				if (nextPathProb >= DRAFTER_POLICY.minContinuationProbability) {
					const continueAfterActual = async () => {
						const parentMismatch = new AbortController();
						for (const m of members) {
							if (m.mismatched) parentMismatch.abort();
							else {
								const prev = m.onMismatch;
								m.onMismatch = () => {
									prev?.();
									parentMismatch.abort();
								};
							}
						}
						const contSignal =
							depth === 0 && turn.continuationSignal
								? AbortSignal.any([turn.continuationSignal, parentMismatch.signal])
								: signal;
						const settled = await Promise.all(results);
						if (contSignal.aborted || settled.some((v) => !v)) return;
						const contKey = stableValueHash(
							members.map((m) => [m.action?.key ?? m.call.name, m.result?.key ?? ""]),
						);
						if (tState.continued.has(contKey) || tState.rootContinuations >= maxContinuations) return;
						tState.continued.add(contKey);
						tState.rootContinuations++;
						const context = continuationContext(
							batch.context,
							message,
							members.map((m) => m.result!.message),
						);
						await draft(
							turn,
							{ ...batch, context },
							contSignal,
							group + "/" + calls.map((c) => c.id).join(",") + "/" + depth,
							depth + 1,
							previousWrite ?? after,
							undefined,
							nextPathProb,
							false,
						);
					};
					void continueAfterActual().catch(() => {});
				}
			}
			return members.filter((m) => m.issued).length;
		});
	};
	const enabled = (turn: GeneratorTurn) =>
		turn.settings.enabled &&
		(turn.settings.drafterEnabled ?? DEFAULTS.drafterEnabled) &&
		turn.settings.tools?.length !== 0;
	const source: CallGenerator = {
		async start(turn) {
			if (!enabled(turn)) return;
			const batch = await prepare(turn);
			if (!batch || turn.signal.aborted) return;
			if (batch.skipRoot) {
				await turn.request("drafter", "proposal", turn.signal, async () => {
					throw new SourceRequestSuppressed({ stage: "source", code: "pattern_covers_root" });
				});
				return;
			}
			const count = clampCandidateLimit(turn.settings.candidateLimit ?? DEFAULTS.candidateLimit);
			const controllers = Array.from({ length: count }, () => new AbortController());
			await Promise.all(
				controllers.map((controller, index) =>
					draft(
						turn,
						{ ...batch, options: { ...batch.options, temperature: drafterRequestTemperature(index, count, batch.budgetPolicy) } },
						AbortSignal.any([turn.signal, controller.signal]),
						"drafter:" + turn.startInput.turnID + ":" + index,
						0, undefined,
						() => {
							if (!controller.signal.aborted && speculativeConfig().prediction.concurrentProposalPolicy === "first_produced")
								for (const peer of controllers) if (peer !== controller) peer.abort();
						},
						1,
						index === 0,
					),
				),
			);
		},
		async peers(turn, source, peers) {
			if (source === "drafter" || !enabled(turn) || !peers.length) return;
			const isPreview = source === "actor_preview";
			const peerSignal = isPreview ? (turn.continuationSignal ?? turn.signal) : turn.signal;
			const batch = await prepare(turn);
			if (!batch || peerSignal.aborted || batch.budgetPolicy.drafterMaxDepth < 1) return;
			const maxContinuations = batch.budgetPolicy.drafterMaxDepth;
			const tState = stateFor(turn);
			if (!isPreview && tState.peerContinuations >= maxContinuations) return;
			const peerBucket = JSON.stringify([batch.model.id, source, ...peers.map((p) => p.key.tool).sort()]);
			const peerProb = isPreview ? 1 : probability(peerCalibration.get(peerBucket));
			if (peerProb < DRAFTER_POLICY.minContinuationProbability) return;
			const calls = peers.map(({ key }, index) => ({
				type: "toolCall" as const, id: "peer:" + index, name: key.tool, arguments: { ...key.input },
			}));
			const obs = peers.map((p, i) => privateObservation(calls[i]!, p.output, p.key));
			const contKey = stableValueHash(peers.map((p, i) => [p.key.key, obs[i]!.key]));
			if (tState.continued.has(contKey)) return;
			const writers = peers.filter((p) => p.effect !== "observation");
			if (writers.length > 1) return;
			tState.continued.add(contKey);
			if (!isPreview) tState.peerContinuations++;
			const context = continuationContext(
				batch.context,
				{ ...fauxAssistantMessage(calls, { stopReason: "toolUse" }), api: batch.model.api, provider: batch.model.provider, model: batch.model.id },
				obs.map((o) => o.message),
			);
			await draft(
				turn, { ...batch, context }, peerSignal,
				"drafter:peer:" + peers.map((p) => p.run.runID).join(","),
				1, writers[0]?.run.runID, undefined, peerProb, false, peerBucket,
			);
		},
	};
	return {
		source,
		finish: () => budget.finishTask(),
		snapshot: (): DrafterPlanSnapshot => ({ budget: budget.snapshot() }),
	};
}
/** Simple streams drop toolChoice for most APIs; spell a forced call on the final payload where the API has one. */
export function forceToolChoice(
	inherited: SimpleStreamOptions["onPayload"],
	tool?: string,
): SimpleStreamOptions["onPayload"] {
	return async (payload, model) => {
		const next = (await inherited?.(payload, model)) ?? payload;
		const forced = !tool
			? FORCED_TOOL_CHOICE[model.api]
			: model.api === "anthropic-messages"
				? { type: "tool", name: tool }
				: model.api === "openai-completions"
					? { type: "function", function: { name: tool } }
					: FORCED_TOOL_CHOICE[model.api]
						? { type: "function", name: tool }
						: undefined;
		return forced && next && typeof next === "object" && "tools" in next
			? { ...next, tool_choice: forced }
			: next;
	};
}
const FORCED_TOOL_CHOICE: Readonly<Record<string, unknown>> = {
	"anthropic-messages": { type: "any" },
	"openai-completions": "required",
	"openai-responses": "required",
	"azure-openai-responses": "required",
	"openai-codex-responses": "required",
};
function truncateObservationContent(content: ToolResultMessage["content"]): ToolResultMessage["content"] {
	let remaining: number = DRAFTER_POLICY.maxPrivateObsChars;
	const out: ToolResultMessage["content"] = [];
	for (const part of content) {
		if (part.type !== "text") {
			out.push(part);
			continue;
		}
		if (remaining <= 0) break;
		if (part.text.length <= remaining) {
			out.push(part);
			remaining -= part.text.length;
		} else {
			const head = Math.max(0, Math.floor(remaining * DRAFTER_POLICY.truncateHeadFraction));
			const tail = Math.max(0, remaining - head);
			out.push({
				type: "text",
				text: `${part.text.slice(0, head)}\n...[truncated ${part.text.length - remaining} chars]...\n${tail ? part.text.slice(-tail) : ""}`,
			});
			remaining = 0;
		}
	}
	return out;
}
function privateObservation(
	call: AgentToolCall,
	output: ToolSettlement,
	action?: ActionKey,
): DrafterObservation {
	const { key, content } = canonicalToolObservation(output, action);
	return {
		key,
		message: {
			role: "toolResult",
			toolCallId: call.id,
			toolName: call.name,
			content: immutableSnapshot(truncateObservationContent(content)),
			isError: output.isError,
			timestamp: Date.now(),
		},
	};
}
function continuationContext(
	context: Context,
	message: AssistantMessage,
	results: ToolResultMessage[],
): Context {
	return { ...context, messages: [...context.messages, message, ...results] };
}
