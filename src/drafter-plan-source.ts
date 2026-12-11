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
import type { DrafterCompleteOptions, DrafterModelOptions } from "./agent-integration.ts";
import type { CallGenerator, CompletedCall, GeneratedCall, GeneratorTurn } from "./call-generators.ts";
import type { DrafterRequestSettings } from "./config-schema.ts";
import {
	clampCandidateLimit,
	DEFAULTS,
	drafterRequestTemperature,
	normalizeDrafterRequestSettings,
} from "./config-schema.ts";
import type { ToolSettlement } from "./execution-world.ts";
import { canonicalToolObservation } from "./execution-world.ts";
import { immutableSnapshot, stableValueHash } from "./primitives.ts";
import { waitForCompletion } from "./runtime-lifecycle.ts";
import { predictionLearning } from "./settlement.ts";
const DRAFTER_POLICY = Object.freeze({
	maxPrivateObsChars: 4096,
	truncateHeadFraction: 0.75,
	assumedInFlightSuccessText: "Command exited with status 0.",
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
		readonly options?: DrafterCompleteOptions;
		readonly complete: (
			model: Model<Api>,
			context: Context,
			options?: DrafterCompleteOptions,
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
interface DrafterBatch {
	readonly model: Model<Api>;
	readonly context: Context;
	readonly options: SimpleStreamOptions;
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
	},
) {
	const batches = new WeakMap<GeneratorTurn, Promise<DrafterBatch | undefined>>();
	const turnState = new WeakMap<
		GeneratorTurn,
		{ rootContinuations: number; peerContinuations: number; continued: Set<string> }
	>();
	const stateFor = (turn: GeneratorTurn) => {
		let state = turnState.get(turn);
		if (!state)
			turnState.set(turn, (state = { rootContinuations: 0, peerContinuations: 0, continued: new Set() }));
		return state;
	};
	const budget = input.drafterBudget ?? new DrafterTaskBudget();
	const completeRequest = async (
		batch: DrafterBatch, context: Context, signal: AbortSignal,
		report: ((tokens: number) => void) | undefined, force?: true | string,
		onToolCall?: (call: AgentToolCall) => void,
		continuation?: boolean,
		singleCall?: boolean,
	) => {
		signal.throwIfAborted();
		const maxOutput = batch.budgetPolicy.drafterMaxOutputTokens;
		const options: DrafterCompleteOptions = {
			...batch.options,
			maxTokens: Math.min(batch.options.maxTokens ?? maxOutput, maxOutput),
			deferred: false,
			sessionId: batch.options.sessionId ?? input.sessionID,
			cacheRetention: batch.options.cacheRetention ?? ("short" as const),
			...(onToolCall ? { onToolCall } : {}),
			...(continuation ? { continuation: true } : {}),
		};
		const forced = !options.reasoning && force
			? { onPayload: forceToolChoice(options.onPayload, force === true ? undefined : force, singleCall) }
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
		const { startInput, settings, signal } = turn;
		const drafter = normalizeDrafterRequestSettings(settings.sourceConfig);
		const ready = (async () => {
			const { draftModel, getDraftOptions } = input;
			const { actorModel, actorOptions } = startInput;
			const context: Context = settings.tools
				? {
						...startInput.context,
						tools: startInput.context.tools?.filter((tool) => settings.tools!.includes(tool.name)),
					}
				: startInput.context;
			const model = (typeof draftModel === "function" ? await draftModel(actorModel) : draftModel) ?? actorModel;
			if (signal.aborted) return undefined;
			const configuredDraftOptions = getDraftOptions
				? await getDraftOptions({ actorModel, draftModel: model, actorOptions, signal })
				: actorOptions;
			if (signal.aborted) return undefined;
			const { reasoning: requestedReasoning, ...requestOptions } = configuredDraftOptions ?? {};
			const reasoning = clampThinkingLevel(model, getDraftOptions ? (requestedReasoning ?? "off") : "off");
			return {
				model, context, budgetPolicy: drafter,
				options: { ...requestOptions, reasoning: reasoning === "off" ? undefined : reasoning },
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
		allowCascade = true,
		llmSignal?: AbortSignal,
		singleCall = false,
	): Promise<void> => {
		const requestSignal = llmSignal ? AbortSignal.any([signal, llmSignal]) : signal;
		await turn.request("drafter", depth ? "continuation" : "proposal", requestSignal, async (reqSignal, report) => {
			const runSignal = llmSignal ? signal : reqSignal;
			const members: (DrafterCall & {
				issued?: GeneratedCall;
				started: number;
				mismatched?: boolean;
				onMismatch?: () => void;
			})[] = [];
			let previousWrite: string | undefined;
			const streamedIDs = new Set<string>();
			let duplicateStreamedID = false;
			let issueChain: Promise<void> = Promise.resolve();
			const enqueueCall = (call: AgentToolCall) => {
				if (streamedIDs.has(call.id)) {
					duplicateStreamedID = true;
					return;
				}
				const index = streamedIDs.size;
				streamedIDs.add(call.id);
				issueChain = issueChain.then(async () => {
					if (runSignal.aborted) return;
					const member: (typeof members)[number] = { call, started: performance.now() };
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
							onRefuted: () => {
								member.mismatched = true;
								member.onMismatch?.();
							},
							onFeedback: (settlement, served) => {
								const result = predictionLearning(settlement, served);
								if (result.matched === false) {
									member.mismatched = true;
									member.onMismatch?.();
								}
							},
						},
						{ after, previousWrite, signal: runSignal },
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
						if (runSignal.aborted) withdraw();
						else runSignal.addEventListener("abort", withdraw, { once: true });
					}
					if (issued && issued.effect !== "observation") previousWrite = issued.run.runID;
				});
			};
			const message = await completeRequest(
				batch,
				batch.context,
				reqSignal,
				report,
				true,
				enqueueCall,
				depth > 0,
				singleCall,
			);
			if (!message) {
				await issueChain;
				return members.filter((m) => m.issued).length;
			}
			const calls = message.content.filter((item): item is AgentToolCall => item.type === "toolCall");
			const uniqueIDs = new Set(calls.map((call) => call.id)).size === calls.length;
			if (!duplicateStreamedID && uniqueIDs) {
				for (const call of calls) {
					if (!streamedIDs.has(call.id)) enqueueCall(call);
				}
			}
			await issueChain;
			if (!calls.length || !uniqueIDs || duplicateStreamedID) return 0;
			if (runSignal.aborted) return 0;
			const results = members.map(async (member) => {
				if (!member.issued) return;
				const result = await member.issued.run.completion;
				if (result.status !== "completed") return;
				member.result = privateObservation(member.call, result.output, member.action);
				return { ...member.issued, output: result.output };
			});
			void Promise.all(results).then((peers) => {
				const peerSignal = turn.continuationSignal ?? turn.signal;
				if (!peerSignal.aborted && peers.every((p): p is CompletedCall => !!p)) turn.peers("drafter", peers);
			});
			const maxContinuations = batch.budgetPolicy.drafterMaxDepth;
			const tState = stateFor(turn);
			if (
				allowCascade &&
				depth < batch.budgetPolicy.drafterMaxDepth &&
				tState.rootContinuations < maxContinuations &&
				members.length > 0 &&
				members.every((m) => Boolean(m.issued))
			) {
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
						false,
					);
				};
				void continueAfterActual().catch(() => {});
			}
			return members.filter((m) => m.issued).length;
		});
	};
	const enabled = (turn: GeneratorTurn) =>
		turn.settings.enabled &&
		(turn.settings.drafterEnabled ?? DEFAULTS.drafterEnabled) &&
		turn.settings.tools?.length !== 0;
	const continueFrom = async (
		turn: GeneratorTurn,
		calls: readonly AgentToolCall[],
		results: readonly ToolResultMessage[],
		contKey: string,
		group: string,
		after?: string,
		temperature?: number,
		llmSignal?: AbortSignal,
		singleCall = false,
	) => {
		const peerSignal = turn.continuationSignal ?? turn.signal;
		const batch = await prepare(turn);
		if (!batch || peerSignal.aborted || llmSignal?.aborted || batch.budgetPolicy.drafterMaxDepth < 1) return;
		const tState = stateFor(turn);
		if (tState.continued.has(contKey)) return;
		tState.continued.add(contKey);
		const context = continuationContext(
			batch.context,
			{
				...fauxAssistantMessage([...calls], { stopReason: "toolUse" }),
				api: batch.model.api,
				provider: batch.model.provider,
				model: batch.model.id,
			},
			[...results],
		);
		const options = temperature === undefined ? batch.options : { ...batch.options, temperature };
		await draft(turn, { ...batch, context, options }, peerSignal, group, 1, after, false, llmSignal, singleCall);
	};
	const source: CallGenerator = {
		async start(turn) {
			if (!enabled(turn)) return;
			const batch = await prepare(turn);
			if (!batch || turn.signal.aborted) return;
			const count = clampCandidateLimit(turn.settings.candidateLimit ?? DEFAULTS.candidateLimit);
			await Promise.all(
				Array.from({ length: count }, (_, index) =>
					draft(
						turn,
						{ ...batch, options: { ...batch.options, temperature: drafterRequestTemperature(index, count, batch.budgetPolicy) } },
						turn.signal,
						"drafter:" + turn.startInput.turnID + ":" + index,
						0, undefined,
						index === 0,
						undefined,
						index > 0,
					),
				),
			);
		},
		async peers(turn, source, peers) {
			if ((source !== "actor_preview" && source !== "self-speculation") || !enabled(turn) || !peers.length) return;
			const tState = stateFor(turn);
			const maxContinuations = normalizeDrafterRequestSettings(turn.settings.sourceConfig).drafterMaxDepth;
			if (tState.peerContinuations >= maxContinuations) return;
			const writers = peers.filter((p) => p.effect !== "observation");
			if (writers.length > 1) return;
			tState.peerContinuations++;
			const calls = peers.map(({ key }, index) => ({
				type: "toolCall" as const, id: "peer:" + index, name: key.tool, arguments: { ...key.input },
			}));
			const obs = peers.map((p, i) => privateObservation(calls[i]!, p.output, p.key));
			await continueFrom(
				turn,
				calls,
				obs.map((o) => o.message),
				stableValueHash(peers.map((p, i) => [p.key.key, obs[i]!.key])),
				"drafter:peer:" + peers.map((p) => p.run.runID).join(","),
				writers[0]?.run.runID,
			);
		},
		async onActorExecuting(turn, action, signal) {
			if (!enabled(turn) || signal.aborted) return;
			const call: AgentToolCall = {
				type: "toolCall",
				id: "inflight:" + action.hash,
				name: action.tool,
				arguments: { ...action.input },
			};
			const syntheticResult: ToolResultMessage = {
				role: "toolResult",
				toolCallId: call.id,
				toolName: call.name,
				content: [{ type: "text", text: DRAFTER_POLICY.assumedInFlightSuccessText }],
				isError: false,
				timestamp: Date.now(),
			};
			await continueFrom(
				turn,
				[call],
				[syntheticResult],
				stableValueHash(["inflight", action.key]),
				"drafter:inflight:" + turn.startInput.turnID + ":" + action.hash,
				undefined,
				0,
				signal,
				true,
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
	singleCall = false,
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
		if (!forced || !next || typeof next !== "object" || !("tools" in next)) return next;
		return singleCall && (model.api.startsWith("openai-") || model.api === "azure-openai-responses")
			? { ...next, tool_choice: forced, parallel_tool_calls: false }
			: { ...next, tool_choice: forced };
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
