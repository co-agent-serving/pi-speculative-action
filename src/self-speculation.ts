import type { Api, AssistantMessageEvent, Context, Model } from "@earendil-works/pi-ai";
import { hash, randomUUID } from "node:crypto";
import type { ActionKey } from "./action-semantics.ts";
import type { CallGenerator, CompletedCall, GeneratedCall } from "./call-generators.ts";
import {
	DEFAULT_SPECULATIVE_CONFIG,
	speculativeConfig,
	nonNegativeNumber,
	positiveMilliseconds,
	settingsParser,
} from "./config-schema.ts";
import {
	errorMessage,
	finiteNumber,
	isFiniteNumber,
	isRecord,
	isSafeCount,
	nonNegativeCount,
	nonNegativeFinite,
	asRecord as record,
	stableStringify,
} from "./primitives.ts";
import type { ActorActionSettlement, MaterializedSpeculativeCandidate } from "./settlement.ts";
import { PendingTasks } from "./runtime-lifecycle.ts";
export interface ActorForkActionCall {
	readonly id: string;
	readonly index: number;
	readonly callID?: string;
	readonly format?: string;
	readonly tool: string;
	readonly input: Readonly<Record<string, unknown>>;
}
export interface ActorForkActionBatch {
	readonly id: string;
	readonly probeAttempt?: number;
	readonly streaming?: boolean;
	readonly calls: readonly ActorForkActionCall[];
}
export interface ActorProbeSnapshot extends Readonly<
	Pick<PendingFork, "generatedText" | "content" | "reasoning" | "outputChunks">
> {
	readonly attempt: number;
}
const FORK_PROBING_POLICY = Object.freeze({
	batchIdHashLength: 32,
	prewarmWaitMaxMs: 3500,
});
interface PendingFork {
	readonly reuseFeedback?: unknown;
	readonly promise: Promise<readonly ActorForkActionBatch[]>;
	readonly resolve: (batches: readonly ActorForkActionBatch[]) => void;
	readonly settled: Promise<void>;
	readonly resolveSettled: () => void;
	readonly controller: AbortController;
	probeController?: AbortController;
	readonly emittedBatchIDs: Set<string>;
	readonly queuedBatches: ActorForkActionBatch[];
	onBatches?: (batches: readonly ActorForkActionBatch[]) => void;
	generatedText: string;
	content: string;
	reasoning: string;
	outputChunks: number;
	lastProbedChunks: number;
	phase: "unbound" | "ready" | "probing" | "settled";
	attempts: number;
	stopped: boolean;
}
/** Single-slot backpressure Actor probe source: probes continuously as new stream deltas arrive while at most one fork is in flight. */
export class ActorForkPlanSource {
	private readonly pending = new Map<string, PendingFork>();
	readonly source: CallGenerator = {
		start: async turn => {
			if (!turn.settings.enabled || !turn.settings.sourceConfig?.actorForkActionEnabled) return;
			const turnID = turn.startInput.turnID;
			const pending = this.pending.get(turnID);
			if (!pending) return;
			const feedback = pending.reuseFeedback;
			await turn.request("self-speculation","proposal",turn.signal, async signal => {
				let count = 0;
				const deliveries: Promise<void>[] = [];
				type TrackedForkRun = {
					readonly promise: Promise<GeneratedCall | undefined>;
					runID?: string;
					done: boolean;
					lastAttempt: number;
				};
				const issuedRuns = new Map<string, TrackedForkRun>();
				let fallbackAttempt = 0;
				const issueBatches = (batches: readonly ActorForkActionBatch[]) => {
					for (const batch of batches) {
						const attempt = batch.probeAttempt ?? ++fallbackAttempt;
						const callPromises: Promise<GeneratedCall | undefined>[] = [];
						for (const call of batch.calls) {
							const sig = stableStringify([call.tool, call.input]);
							const existing = issuedRuns.get(sig);
							if (existing) {
								existing.lastAttempt = Math.max(existing.lastAttempt, attempt);
								callPromises.push(existing.promise);
								continue;
							}
							const promise = turn.issue(
								{ ...call, source: "self-speculation", group: "self-speculation:" + turnID + ":" + batch.id, feedback },
								{ signal },
							);
							const tracked: TrackedForkRun = { promise, done: false, lastAttempt: attempt };
							issuedRuns.set(sig, tracked);
							void promise.then(
								(item) => {
									if (!item) {
										tracked.done = true;
										if (issuedRuns.get(sig) === tracked) issuedRuns.delete(sig);
										return;
									}
									count++;
									tracked.runID = item.run.runID;
									void item.run.completion.then(() => { tracked.done = true; }, () => { tracked.done = true; });
								},
								() => {
									tracked.done = true;
									if (issuedRuns.get(sig) === tracked) issuedRuns.delete(sig);
								},
							);
							callPromises.push(promise);
						}
						// When a probe completes, release still-running work from earlier probes not retained by this probe;
						// already-settled results remain in the session cache for reuse.
						if (!batch.streaming) {
							for (const [sig, tracked] of issuedRuns) {
								if (tracked.done || tracked.lastAttempt >= attempt) continue;
								issuedRuns.delete(sig);
								if (tracked.runID) void turn.session.release(tracked.runID);
								else void tracked.promise.then((item) => { if (item) void turn.session.release(item.run.runID); });
							}
						}
						deliveries.push((async () => {
							const issued = await Promise.all(callPromises);
							if (batch.streaming || !issued.length) return;
							void Promise.all(issued.map(async (p) => {
								const result = await p?.run.completion;
								return p && result?.status === "completed" ? { ...p, output: result.output } : undefined;
							})).then((peers) => {
								if (peers.every((p): p is CompletedCall => !!p)) turn.peers("self-speculation", peers);
							});
						})());
					}
				};
				if (pending.queuedBatches.length) issueBatches(pending.queuedBatches.splice(0));
				if (pending.phase !== "settled" && !signal.aborted) {
					pending.onBatches = issueBatches;
					await new Promise<void>(resolve => {
						const aborted = () => {
							pending.controller.abort();
							resolve();
						};
						signal.addEventListener("abort", aborted, { once: true });
						void pending.settled.then(() => {
							signal.removeEventListener("abort", aborted);
							resolve();
						});
					});
					if (pending.onBatches === issueBatches) pending.onBatches = undefined;
				}
				await Promise.allSettled(deliveries);
				return count;
			});
		},
	};
	startTurn(turnID: string, reuseFeedback?: unknown): void {
		this.closeTurn(turnID);
		const { promise, resolve } = Promise.withResolvers<readonly ActorForkActionBatch[]>();
		const { promise: settled, resolve: resolveSettled } = Promise.withResolvers<void>();
		this.pending.set(turnID, {
			reuseFeedback,
			promise,
			resolve,
			settled,
			resolveSettled,
			controller: new AbortController(),
			emittedBatchIDs: new Set(),
			queuedBatches: [],
			generatedText: "",
			content: "",
			reasoning: "",
			outputChunks: 0,
			lastProbedChunks: 0,
			phase: "unbound",
			attempts: 0,
			stopped: false,
		});
	}
	bindActorRequest(turnID: string): void {
		const pending = this.pending.get(turnID);
		if (pending?.phase === "unbound") pending.phase = "ready";
	}
	observeActorDelta(turnID: string, event: AssistantMessageEvent, claim = true): ActorProbeSnapshot | undefined {
		const pending = this.pending.get(turnID);
		if (!pending || pending.phase === "settled" || pending.phase === "unbound" || pending.stopped) return undefined;
		if ((event.type !== "text_delta" && event.type !== "thinking_delta") || !event.delta)
			return undefined;
		if (event.type === "text_delta") pending.content += event.delta;
		else pending.reasoning += event.delta;
		pending.generatedText += event.delta;
		pending.outputChunks++;
		return claim ? this.claimProbe(pending) : undefined;
	}
	finishProbe(turnID: string): boolean {
		const pending = this.pending.get(turnID);
		if (!pending || pending.phase === "settled") return true;
		if (pending.phase === "probing") pending.phase = "ready";
		return pending.stopped;
	}
	stopProbing(turnID: string): void {
		const pending = this.pending.get(turnID);
		if (!pending || pending.phase === "settled") return;
		pending.stopped = true;
		if (pending.phase !== "probing") this.publish(turnID, []);
	}
	claimPendingProbe(turnID: string): ActorProbeSnapshot | undefined {
		const pending = this.pending.get(turnID);
		return pending ? this.claimProbe(pending) : undefined;
	}
	private claimProbe(pending: PendingFork): ActorProbeSnapshot | undefined {
		if (pending.phase !== "ready" || pending.stopped || pending.outputChunks <= pending.lastProbedChunks)
			return undefined;
		pending.phase = "probing";
		pending.probeController = new AbortController();
		pending.lastProbedChunks = pending.outputChunks;
		pending.attempts++;
		return {
			attempt: pending.attempts,
			generatedText: pending.generatedText,
			content: pending.content,
			reasoning: pending.reasoning,
			outputChunks: pending.outputChunks,
		};
	}
	probeSignal(turnID: string): AbortSignal | undefined {
		const pending = this.pending.get(turnID);
		if (!pending) return undefined;
		return pending.probeController
			? AbortSignal.any([pending.controller.signal, pending.probeController.signal])
			: pending.controller.signal;
	}
	finishActorStream(turnID: string): void {
		const pending = this.pending.get(turnID);
		if (!pending || pending.phase === "settled") return;
		pending.controller.abort();
		this.publish(turnID, []);
	}
	private deliverBatches(turnID: string, batches: readonly ActorForkActionBatch[], settle: boolean): boolean {
		const pending = this.pending.get(turnID);
		if (!pending || pending.phase === "settled") return false;
		const fresh = structuredClone(batches).filter((batch) => {
			const dedupKey = `${batch.probeAttempt ?? ""}:${batch.streaming ? "s" : "f"}:${batch.id}`;
			if (pending.emittedBatchIDs.has(dedupKey)) return false;
			pending.emittedBatchIDs.add(dedupKey);
			return true;
		});
		if (settle) pending.phase = "settled";
		if (fresh.length) {
			if (pending.onBatches) pending.onBatches(fresh);
			else pending.queuedBatches.push(...fresh);
		}
		if (fresh.length || settle) pending.resolve(fresh);
		if (settle) pending.resolveSettled();
		return fresh.length > 0;
	}
	emit(turnID: string, batches: readonly ActorForkActionBatch[]): boolean {
		return this.deliverBatches(turnID, batches, false);
	}
	publish(turnID: string, batches: readonly ActorForkActionBatch[]): void {
		this.deliverBatches(turnID, batches, true);
	}
	closeTurn(turnID: string): void {
		const pending = this.pending.get(turnID);
		if (!pending) return;
		pending.phase = "settled";
		pending.controller.abort();
		pending.resolve([]);
		pending.resolveSettled();
		this.pending.delete(turnID);
	}
	reset(): void {
		for (const turnID of [...this.pending.keys()]) this.closeTurn(turnID);
	}
	waitForBatches(turnID: string, signal: AbortSignal): Promise<readonly ActorForkActionBatch[]> {
		const pending = this.pending.get(turnID);
		if (!pending || signal.aborted) return Promise.resolve([]);
		return new Promise((resolve) => {
			const aborted = () => {
				pending.controller.abort();
				resolve([]);
			};
			signal.addEventListener("abort", aborted, { once: true });
			void pending.promise.then((batches) => {
				signal.removeEventListener("abort", aborted);
				resolve(batches);
			});
		});
	}
}
export function createActorForkPlanSource(): ActorForkPlanSource {
	return new ActorForkPlanSource();
}
export interface SelfSpeculationSettingsInput extends Partial<SelfSpeculationSettings> {}
export interface SelfSpeculationSettings extends Readonly<typeof selfSpeculationDefaults> {
	/** Optional environment variable containing a bearer token for the control plane. */
	readonly apiKeyEnv?: string;
}
const { defaults: selfSpeculationDefaults, parse: parseSettings } = settingsParser(
	DEFAULT_SPECULATIVE_CONFIG.selfSpeculation,
	{
		timeoutMs: positiveMilliseconds,
		forkTemperature: nonNegativeNumber,
		endpoint: httpEndpoint,
		candidatePath: httpPath,
		forkPath: httpPath,
		clearPath: httpPath,
		capabilitiesPath: httpPath,
		forkTransport: (value) => (value === "sidecar" || value === "drafter" ? value : "provider"),
	},
);
export function normalizeSelfSpeculationSettings(value: unknown): SelfSpeculationSettings {
	const input = isRecord(value) ? value : {};
	const result = parseSettings(input, speculativeConfig().selfSpeculation);
	const apiKeyEnv = nonEmptyString(input.apiKeyEnv);
	return apiKeyEnv ? { ...result, apiKeyEnv } : result;
}
export interface SelfSpeculationCoordinatorSnapshot extends ReturnType<
	SelfSpeculationCoordinator["snapshot"]
> {}
export interface SelfSpeculationVerificationOutcome extends ReturnType<typeof parseVerificationOutcome> {}
export interface SelfSpeculationCoordinatorOptions {
	readonly settings: () => SelfSpeculationSettings;
	readonly fetch?: typeof globalThis.fetch;
	readonly requestID?: () => string;
	readonly actorForkPlanSource?: ActorForkPlanSource;
	readonly hasDrafter?: () => boolean;
	readonly draftFork?: (input: {
		readonly model: Model<Api>;
		readonly context: Context;
		readonly reasoning: string;
		readonly content: string;
		readonly signal: AbortSignal;
		readonly temperature: number;
	}) => Promise<readonly Pick<ActorForkActionCall, "tool" | "input">[]>;
}
interface TurnState {
	readonly turnID: string;
	readonly decisionSequence: number;
	readonly model: Model<Api>;
	context?: ReturnType<typeof contextPayload>;
	readonly actorContext: Context;
	readonly settings: SelfSpeculationSettings;
	readonly candidates: Map<string, CandidateRecord>;
	requestID?: string;
	dirty: boolean;
	drafterCovered: boolean;
	flushTask?: Promise<void>;
	forkTask?: Promise<void>;
	providerPayload?: unknown;
	forkContextCached?: boolean;
	forkContextPrewarmFallback?: boolean;
	readonly actorActionKeys: Set<string>;
	readonly forkCandidateKeys: Set<string>;
	readonly agreedForkKeys: Set<string>;
	readonly matchedForkKeys: Set<string>;
	readonly reportedCandidates: Map<string, ReportedCandidate>;
}
/** Unknown until declared; a declaration serves only the kinds it lists as true. */
type ControlPlaneCapabilities = Partial<
	Record<"fork" | "candidates" | "provider" | "cachedContext" | "prewarmedContext" | "forkStream", boolean>
>;
class ControlPlaneHttpError extends Error {
	readonly status: number;
	readonly detail?: string;
	constructor(status: number, detail?: string) {
		super(`self-speculation control plane returned HTTP ${status}${detail ? `: ${detail}` : ""}`);
		this.status = status;
		this.detail = detail;
	}
}
interface ReportedCandidate {
	readonly sources: Set<string>;
	readonly tools: Set<string>;
}
interface CandidateRecord {
	readonly id: string;
	readonly key: string;
	readonly tool: string;
	readonly input: Readonly<Record<string, unknown>>;
	readonly sources: Set<string>;
	readonly provenance: Array<{
		readonly proposalID: string;
		readonly actionID: string;
	}>;
	readonly sequence: number;
	readonly targetDecision: number;
	depth: number;
	horizon: number;
	lastDecision: number;
}
interface ForkReceiptOutcome {
	readonly committed: boolean;
	readonly batches: readonly ActorForkActionBatch[];
}
const COUNTERS = [
	"candidateSubmissions",
	"forkRequests",
	"forkRetries",
	"candidateReceipts",
	"forkCompletions",
	"forkCandidates",
	"forkAgreements",
	"forkExactMatches",
	"submittedDraftTokens",
	"acceptedDraftTokens",
	"verificationRequests",
	"verifiedDraftProposals",
	"verifiedDraftTokens",
	"verifiedAcceptedDraftTokens",
	"verifiedRejectedDraftTokens",
	"unresolvedDraftProposals",
	"unresolvedDraftTokens",
	"forkLatencyMs",
	"forkActionAdoptions",
	"failures",
] as const;
/**
 * Request-scoped decoder-feedback coordinator for a SPORK-capable engine.
 * Network work is serialized and best-effort; it never owns Actor correctness or lifecycle.
 */
export class SelfSpeculationCoordinator {
	private readonly settings: () => SelfSpeculationSettings;
	private readonly fetch: typeof globalThis.fetch;
	private readonly requestID: () => string;
	readonly actorForkPlanSource: ActorForkPlanSource;
	private readonly hasDrafter?: () => boolean;
	private readonly draftFork: SelfSpeculationCoordinatorOptions["draftFork"];
	/** Per service configuration; absent declarations keep the legacy request behavior. */
	private readonly capabilities = new Map<string, ControlPlaneCapabilities>();
	private readonly background = new PendingTasks();
	private readonly pendingCandidates = new Map<number, Map<string, CandidateRecord>>();
	private active?: TurnState;
	private latestStartedDecisionSequence = 0;
	private candidateSequence = 0;
	/** acceptedDraftTokens counts registration acknowledgements; verifiedAcceptedDraftTokens counts target acceptance. */
	private readonly counters = Object.fromEntries(COUNTERS.map((key) => [key, 0])) as Record<
		(typeof COUNTERS)[number],
		number
	>;
	private lastVerification?: SelfSpeculationVerificationOutcome;
	private lastFailure?: string;
	private lastResolvedActorProfile?: string;
	private lastProfileResolutionSource?: string;
	constructor(options: SelfSpeculationCoordinatorOptions) {
		this.settings = options.settings;
		this.fetch = options.fetch ?? globalThis.fetch;
		this.requestID = options.requestID ?? randomUUID;
		this.actorForkPlanSource = options.actorForkPlanSource ?? createActorForkPlanSource();
		this.hasDrafter = options.hasDrafter;
		this.draftFork = options.draftFork;
	}
	startTurn(turnID: string, model: Model<Api>, context: Context, decisionSequence: number): void {
		this.closeActive(true);
		const settings = this.settings();
		if (!settings.enabled || !isSafeCount(decisionSequence, 1)) {
			this.pendingCandidates.clear();
			this.latestStartedDecisionSequence = 0;
			return;
		}
		this.latestStartedDecisionSequence = decisionSequence;
		for (const target of this.pendingCandidates.keys())
			if (target < decisionSequence) this.pendingCandidates.delete(target);
		const candidates = this.pendingCandidates.get(decisionSequence) ?? new Map();
		this.pendingCandidates.delete(decisionSequence);
		this.active = {
			turnID,
			decisionSequence,
			model,
			actorContext: context,
			settings,
			candidates,
			dirty: [...candidates.values()].some(
				(candidate) => settings.forkTransport === "drafter" || hasExternalCandidateSource(candidate),
			),
			drafterCovered:
				!this.hasDrafter?.() ||
				[...candidates.values()].some((candidate) => candidate.sources.has("drafter")),
			actorActionKeys: new Set(),
			forkCandidateKeys: new Set(),
			agreedForkKeys: new Set(),
			matchedForkKeys: new Set(),
			reportedCandidates: new Map(),
		};
		this.actorForkPlanSource.startTurn(turnID);
		if (settings.forkTransport !== "drafter" && !this.capabilities.has(controlPlaneKey(settings)))
			this.negotiate(settings);
	}
	/** Bind exactly one authoritative Actor provider request to the current speculative turn. */
	decorateActorPayload(payload: unknown): unknown {
		const state = this.active;
		if (!state || state.requestID !== undefined) return payload;
		const settings = state.settings;
		const existing = isRecord(payload) ? nonEmptyString(payload[settings.requestIDField]) : undefined;
		state.requestID = existing ?? this.requestID();
		state.providerPayload = cloneSerializable(payload);
		this.actorForkPlanSource.bindActorRequest(state.turnID);
		this.scheduleFlush(state);
		// Only the runtime exposing the control plane accepts these fields; hosted APIs reject unknown ones.
		return settings.forkTransport !== "drafter" &&
			this.capabilities.get(controlPlaneKey(settings))?.provider !== false &&
			originOf(state.model.baseUrl) === originOf(settings.endpoint)
			? providerPayload(payload, settings, state.requestID)
			: payload;
	}
	addCandidate(candidate: MaterializedSpeculativeCandidate<string>): void {
		const state = this.active;
		if (!this.settings().enabled || !this.latestStartedDecisionSequence) return;
		const targetDecisionSequence = candidate.targetDecision;
		if (!isSafeCount(targetDecisionSequence, 1)) return;
		if (targetDecisionSequence < this.latestStartedDecisionSequence) return;
		const candidates =
			state && targetDecisionSequence === state.decisionSequence
				? state.candidates
				: (this.pendingCandidates.get(targetDecisionSequence) ?? new Map<string, CandidateRecord>());
		if (candidates !== state?.candidates) this.pendingCandidates.set(targetDecisionSequence, candidates);
		const record = this.mergeCandidate(candidates, candidate);
		if (state && candidates === state.candidates && record.sources.has("self-speculation")) {
			if (!state.forkCandidateKeys.has(record.key)) {
				state.forkCandidateKeys.add(record.key);
				this.counters.forkCandidates++;
			}
			if (
				[...record.sources].some((source) => source !== "self-speculation") &&
				!state.agreedForkKeys.has(record.key)
			) {
				state.agreedForkKeys.add(record.key);
				this.counters.forkAgreements++;
			}
			this.reconcileForkMatches(state);
		}
		if (candidates !== state?.candidates || !state) return;
		if (!state.drafterCovered && candidate.source === "drafter") {
			state.drafterCovered = true;
			this.scheduleActorProbe(state);
		}
		if (state.settings.forkTransport === "drafter" || hasExternalCandidateSource(record)) {
			state.dirty = true;
			this.scheduleFlush(state);
		}
	}
	/** Release Probe #1 once the Drafter has finished its initial proposal, even if it produced no candidates. */
	observeSourceRequest(turnID: string, source: string): void {
		const state = this.active;
		if (!state || state.turnID !== turnID || source !== "drafter" || state.drafterCovered) return;
		state.drafterCovered = true;
		this.scheduleActorProbe(state);
	}
	private mergeCandidate(
		candidates: Map<string, CandidateRecord>,
		candidate: MaterializedSpeculativeCandidate<string>,
	): CandidateRecord {
		const predictedAction = candidate.predictedAction;
		const existing = candidates.get(predictedAction.key);
		const source = candidate.source || "unknown";
		if (existing) {
			existing.sources.add(source);
			if (
				!existing.provenance.some(
					(item) => item.proposalID === candidate.proposalID && item.actionID === candidate.actionID,
				)
			)
				existing.provenance.push({
					proposalID: candidate.proposalID,
					actionID: candidate.actionID,
				});
			for (const field of ["depth", "horizon"] as const)
				existing[field] = Math.min(existing[field], finiteNumber(candidate[field]) ?? 0);
			existing.lastDecision = Math.max(
				existing.lastDecision,
				candidate.lastDecision,
			);
			return existing;
		} else {
			const record: CandidateRecord = {
				id: actionIdentity(predictedAction.key),
				key: predictedAction.key,
				tool: candidate.tool,
				input: structuredClone(candidate.input),
				sources: new Set([source]),
				provenance: [{ proposalID: candidate.proposalID, actionID: candidate.actionID }],
				sequence: this.candidateSequence++,
				targetDecision: candidate.targetDecision,
				depth: finiteNumber(candidate.depth) ?? 0,
				horizon: finiteNumber(candidate.horizon) ?? 0,
				lastDecision: candidate.lastDecision,
			};
			candidates.set(predictedAction.key, record);
			return record;
		}
	}
	observeActorOutput(event: AssistantMessageEvent): void {
		const state = this.active;
		if (!state || !state.settings.forkEnabled || state.settings.forkTransport === "provider") return;
		if (event.type === "toolcall_start") return this.actorForkPlanSource.stopProbing(state.turnID);
		if (event.type === "done" || event.type === "error") return this.finishActorOutput();
		if (event.type === "text_delta" && !state.drafterCovered) state.drafterCovered = true;
		const snapshot = this.actorForkPlanSource.observeActorDelta(state.turnID, event, state.drafterCovered);
		if (snapshot) this.scheduleActorProbe(state, snapshot);
	}
	/** Pi ends an Actor message with message_end, never a done update: a text-only answer leaves nothing to fork. */
	finishActorOutput(): void {
		if (this.active) this.actorForkPlanSource.finishActorStream(this.active.turnID);
	}
	private scheduleActorProbe(state: TurnState, snapshot?: ActorProbeSnapshot): void {
		if (
			this.active !== state ||
			(!snapshot && state.forkTask) ||
			(!state.requestID && state.settings.forkTransport !== "drafter")
		)
			return;
		const probe = snapshot ?? this.actorForkPlanSource.claimPendingProbe(state.turnID);
		if (!probe) return;
		const settings = state.settings;
		const served =
			settings.forkTransport === "drafter" ? undefined : this.capabilities.get(controlPlaneKey(settings));
		if (served?.fork === false) {
			this.actorForkPlanSource.publish(state.turnID, []);
			return;
		}
		if (probe.attempt > 1) this.counters.forkRetries++;
		this.counters.forkRequests++;
		const signal = this.actorForkPlanSource.probeSignal(state.turnID);
		const sameOrigin = originOf(state.model.baseUrl) === originOf(settings.endpoint);
		const reusePrewarmed =
			!state.forkContextPrewarmFallback && sameOrigin && served?.prewarmedContext === true;
		const reuseCachedContext =
			reusePrewarmed ||
			(probe.attempt > 1 && state.forkContextCached === true && served?.cachedContext === true);
		const fullContext = () =>
			state.providerPayload !== undefined
				? { provider_payload: state.providerPayload }
				: (state.context ??= contextPayload(state.actorContext));
		const isPrewarmMiss = (error: unknown) =>
			error instanceof ControlPlaneHttpError &&
			error.status === 422 &&
			!/no complete tool call/i.test(error.detail ?? "");
		const streamFork = served?.forkStream === true && settings.forkActionEnabled;
		let currentTask: Promise<void> | undefined;
		const onStreamCall = streamFork
			? (call: ActorForkActionCall) => {
					if (this.active !== state || state.forkTask !== currentTask || !settings.forkActionEnabled) return;
					this.actorForkPlanSource.emit(state.turnID, [
						{
							id: sidecarActionBatchID(stableStringify([call])),
							probeAttempt: probe.attempt,
							streaming: true,
							calls: [call],
						},
					]);
				}
			: undefined;
		const sendFork = (ctx: Record<string, unknown>, prewarmWait: boolean) =>
			this.post(
				settings.forkPath,
				{
					request_id: state.requestID,
					model: modelPayload(state.model),
					context: ctx,
					snapshot: {
						attempt: probe.attempt,
						generated_text: probe.generatedText,
						content: probe.content,
						reasoning: probe.reasoning,
						chunk_count: probe.outputChunks,
						output_chunk_count: probe.outputChunks,
					},
					options: {
						...forkPayload(settings),
						...(streamFork ? { stream: true } : {}),
						...(prewarmWait ? { prewarm_wait_ms: Math.min(FORK_PROBING_POLICY.prewarmWaitMaxMs, settings.timeoutMs) } : {}),
					},
				},
				settings,
				signal,
				prewarmWait ? isPrewarmMiss : undefined,
				onStreamCall,
			);
		const prewarmFirst = reusePrewarmed && !state.forkContextCached;
		const task = (
			settings.forkTransport === "drafter"
				? this.draftedFork(state, probe, signal)
				: sendFork(reuseCachedContext ? {} : fullContext(), prewarmFirst)
						.catch((error: unknown) => {
							if (!prewarmFirst || !isPrewarmMiss(error) || signal?.aborted) throw error;
							state.forkContextPrewarmFallback = true;
							return sendFork(fullContext(), false);
						})
						.then((receipt) => {
							state.forkContextCached = true;
							return this.recordReceipt(receipt, state, true, probe.attempt);
						})
		)
			.then((outcome) => {
				if (this.active !== state || state.forkTask !== task) return;
				const exhausted = this.actorForkPlanSource.finishProbe(state.turnID);
				const batches = settings.forkActionEnabled ? (outcome?.batches ?? []) : [];
				if (settings.forkActionEnabled && outcome?.committed && batches.length) {
					if (exhausted) this.actorForkPlanSource.publish(state.turnID, batches);
					else this.actorForkPlanSource.emit(state.turnID, batches);
					this.reconcileForkMatches(state);
					return;
				}
				if (exhausted || !settings.forkActionEnabled) {
					this.actorForkPlanSource.publish(state.turnID, []);
					this.reconcileForkMatches(state);
				}
			})
			.catch((error: unknown) => {
				if (state.forkTask !== task) return;
				if (this.active === state) {
					const status = error instanceof ControlPlaneHttpError ? error.status : undefined;
					if (status === 409) return this.actorForkPlanSource.publish(state.turnID, []);
					if (status === 422 || status === 408 || status === 429 || status === 503) {
						if (status === 422) {
							const noToolCall = /no complete tool call/i.test((error as ControlPlaneHttpError).detail ?? "");
							if (reusePrewarmed && !state.forkContextCached && !noToolCall)
								state.forkContextPrewarmFallback = true;
							else state.forkContextCached = true;
						}
						if (this.actorForkPlanSource.finishProbe(state.turnID))
							this.actorForkPlanSource.publish(state.turnID, []);
						return;
					}
					this.actorForkPlanSource.publish(state.turnID, []);
				}
				if (signal?.aborted) return;
				throw error;
			})
			.finally(() => {
				if (state.forkTask === task) {
					state.forkTask = undefined;
					this.scheduleActorProbe(state);
				}
			});
		currentTask = task;
		state.forkTask = task;
		this.background.track(task);
	}
	/** The Drafter reads the Actor's reasoning so far and names the calls it expects next; no logprobs gate them. */
	private async draftedFork(
		state: TurnState,
		probe: ActorProbeSnapshot,
		signal?: AbortSignal,
	): Promise<ForkReceiptOutcome> {
		if (!this.draftFork) throw new Error("self-speculation Drafter fork is not configured");
		const calls = await this.draftFork({
			model: state.model,
			context: state.actorContext,
			reasoning: probe.reasoning,
			content: probe.content,
			temperature: state.settings.forkTemperature,
			signal: signal ?? AbortSignal.any([]),
		});
		this.counters.forkCompletions++;
		const batches = calls.length
			? [
					{
						id: sidecarActionBatchID(stableStringify(calls)),
						probeAttempt: probe.attempt,
						calls: calls.map((call, index) => ({
							id: `${index}:fork`,
							index,
							...call,
						})),
					},
				]
			: [];
		return { committed: batches.length > 0, batches };
	}
	/** Observe the authoritative Actor action regardless of fork completion order. */
	observeActorAction(action: ActionKey): void {
		const state = this.active;
		if (!state) return;
		const key = action.key;
		state.actorActionKeys.add(key);
		this.reconcileForkMatches(state);
	}
	/** Credit actual consumed producer work, including a retained fork from an earlier turn. */
	observeActorSettlement(settlement: ActorActionSettlement): void {
		if (
			settlement.provider.kind === "speculative" &&
			settlement.matchedPredictions.some((prediction) => prediction.source === "self-speculation")
		)
			this.counters.forkActionAdoptions++;
	}
	endTurn(): void {
		this.closeActive(true);
	}
	/** Clear both the active request and every future-decision candidate. */
	reset(): void {
		this.closeActive(false);
		this.actorForkPlanSource.reset();
		this.pendingCandidates.clear();
		this.latestStartedDecisionSequence = 0;
	}
	private closeActive(preserveForRetry: boolean): void {
		const state = this.active;
		if (state) this.actorForkPlanSource.closeTurn(state.turnID);
		this.active = undefined;
		if (state && preserveForRetry && state.candidates.size) {
			// The active decision owns its bundle exclusively; outstanding submissions keep the old snapshot.
			this.pendingCandidates.set(state.decisionSequence, structuredClone(state.candidates));
		}
		if (!state?.requestID || state.settings.forkTransport === "drafter") return;
		const pending = [state.flushTask, state.forkTask].filter(
			(task): task is Promise<void> => task !== undefined,
		);
		const cleanup = Promise.allSettled(pending)
			.then(() =>
				this.post(state.settings.clearPath, { request_id: state.requestID }, state.settings),
			)
			.then((receipt) => this.recordVerification(receipt, state));
		this.background.track(cleanup);
	}
	snapshot() {
		const snapshot = {
			...this.counters,
			...(this.active?.requestID ? { actorRequestID: this.active.requestID } : {}),
			...(this.lastResolvedActorProfile ? { resolvedActorProfile: this.lastResolvedActorProfile } : {}),
			...(this.lastProfileResolutionSource
				? { profileResolutionSource: this.lastProfileResolutionSource }
				: {}),
			bufferedCandidates:
				(this.active?.candidates.size ?? 0) +
				[...this.pendingCandidates.values()].reduce((total, candidates) => total + candidates.size, 0),
			...(this.counters.verifiedDraftTokens > 0
				? {
						verifiedDraftAcceptanceRate:
							this.counters.verifiedAcceptedDraftTokens / this.counters.verifiedDraftTokens,
					}
				: {}),
			...(this.lastVerification ? { lastVerification: this.lastVerification } : {}),
			...(this.lastFailure ? { lastError: this.lastFailure } : {}),
		};
		return snapshot as Readonly<typeof snapshot>;
	}
	private recordVerification(receipt: unknown, state: TurnState): void {
		const verification = record(record(receipt)?.verification);
		if (!verification || !state.requestID) return;
		try {
			const outcome = parseVerificationOutcome(verification, state.requestID, state.reportedCandidates);
			this.counters.verificationRequests++;
			this.counters.verifiedDraftProposals += outcome.speculativeSteps;
			this.counters.verifiedDraftTokens += outcome.draftedTokens;
			this.counters.verifiedAcceptedDraftTokens += outcome.acceptedTokens;
			this.counters.verifiedRejectedDraftTokens += outcome.rejectedTokens;
			this.counters.unresolvedDraftProposals += outcome.unresolvedProposals;
			this.counters.unresolvedDraftTokens += outcome.unresolvedDraftTokens;
			this.lastVerification = outcome;
		} catch (error) {
			this.counters.failures++;
			this.lastFailure = errorMessage(error);
		}
	}
	async dispose(): Promise<void> {
		this.reset();
		await this.background.drain();
	}
	private scheduleFlush(state: TurnState): void {
		if (
			!state.requestID ||
			state.flushTask ||
			state.settings.forkTransport === "drafter" ||
			this.capabilities.get(controlPlaneKey(state.settings))?.candidates === false
		)
			return;
		state.flushTask = this.flush(state).finally(() => {
			state.flushTask = undefined;
			if (state.dirty && state.requestID && this.active === state) this.scheduleFlush(state);
		});
		this.background.track(state.flushTask);
	}
	private async flush(state: TurnState): Promise<void> {
		while (state.dirty && state.requestID) {
			state.dirty = false;
			const settings = state.settings;
			const eligible =
				settings.forkTransport === "drafter"
					? state.candidates.values()
					: [...state.candidates.values()].filter(hasExternalCandidateSource);
			const candidates = rankedCandidates(eligible).slice(0, settings.maxCandidates);
			if (!candidates.length) continue;
			const receipt = await this.post(
				settings.candidatePath,
				{
					request_id: state.requestID,
					model: modelPayload(state.model),
					max_draft_tokens: settings.maxDraftTokens,
					actor_profile: settings.actorProfile,
					...(settings.draftFormat === "auto" ? {} : { format: settings.draftFormat }),
					...(settings.draftBoundary === "auto" ? {} : { boundary: settings.draftBoundary }),
					candidates: candidates.map(candidatePayload),
				},
				settings,
			);
			this.recordReceipt(receipt, state, false);
			this.counters.candidateSubmissions++;
		}
	}
	private recordReceipt(
		receipt: unknown,
		state: TurnState,
		fork: boolean,
		probeAttempt?: number,
	): ForkReceiptOutcome | undefined {
		if (!isRecord(receipt)) return fork ? { committed: false, batches: [] } : undefined;
		this.counters.candidateReceipts++;
		this.counters.submittedDraftTokens += nonNegativeCount(receipt.draft_token_count);
		this.counters.acceptedDraftTokens += nonNegativeCount(receipt.accepted_token_count);
		if (fork) this.counters.forkCompletions++;
		const details = record(receipt.details);
		const bundle = record(details?.bundle);
		const actionBatches = new Map<string, ActorForkActionBatch>();
		for (const rawCandidate of array(bundle?.candidates)) {
			const candidate = record(rawCandidate);
			if (!candidate) continue;
			const profileResolution = record(candidate.profile);
			const resolvedProfile = record(profileResolution?.profile);
			const resolvedProfileID = nonEmptyString(resolvedProfile?.id);
			const resolutionSource = nonEmptyString(profileResolution?.source);
			if (resolvedProfileID) this.lastResolvedActorProfile = resolvedProfileID;
			if (resolutionSource) this.lastProfileResolutionSource = resolutionSource;
			const sources = uniqueStrings(candidate.sources);
			const candidateIDs = uniqueStrings(candidate.candidate_ids);
			const rawCalls = array(candidate.tool_calls);
			const calls = rawCalls
				.map((value, index) => parsedSidecarActionCall(value, index))
				.filter((value) => value !== undefined);
			for (const candidateID of candidateIDs) {
				const known = state.reportedCandidates.get(candidateID) ?? {
					sources: new Set<string>(),
					tools: new Set<string>(),
				};
				for (const source of sources) known.sources.add(source);
				for (const call of calls) known.tools.add(call.tool);
				state.reportedCandidates.set(candidateID, known);
			}
			if (!fork) continue;
			if (!sources.includes("self-speculation")) continue;
			const forkObservation = record(candidate.fork);
			this.counters.forkLatencyMs += nonNegativeFinite(forkObservation?.total_ms);
			if (!rawCalls.length || calls.length !== rawCalls.length) continue;
			const fingerprint = stableStringify(calls);
			if (actionBatches.has(fingerprint)) continue;
			const batchID = sidecarActionBatchID(fingerprint);
			actionBatches.set(fingerprint, {
				id: batchID,
				...(probeAttempt !== undefined ? { probeAttempt } : {}),
				calls: calls.map((call, index) => ({ id: `${index}:fork`, ...call })),
			});
		}
		if (!fork) return undefined;
		const batches = [...actionBatches.values()].slice(0, state.settings.maxCandidates);
		return { committed: batches.length > 0, batches };
	}
	private reconcileForkMatches(state: TurnState): void {
		for (const key of state.forkCandidateKeys) {
			if (!state.actorActionKeys.has(key) || state.matchedForkKeys.has(key)) continue;
			state.matchedForkKeys.add(key);
			this.counters.forkExactMatches++;
		}
	}
	/** Ask once which requests the endpoint serves; any failure leaves the legacy behavior (everything is attempted). */
	private negotiate(settings: SelfSpeculationSettings): void {
		const key = controlPlaneKey(settings);
		const apiKey = settings.apiKeyEnv ? process.env[settings.apiKeyEnv] : undefined;
		this.capabilities.set(key, {});
		const task = this.fetch(`${settings.endpoint}${settings.capabilitiesPath}`, {
			signal: AbortSignal.timeout(settings.timeoutMs),
			...(apiKey ? { headers: { authorization: `Bearer ${apiKey}` } } : {}),
		})
			.then(async (response) => {
				const body = response.ok ? record(await response.json()) : undefined;
				const declared = record(body?.capabilities);
				if (declared) {
					this.capabilities.set(key, {
						...Object.fromEntries(
							(["fork", "candidates", "provider"] as const).map((name) => [
								name,
								declared[name] === true,
							]),
						),
						cachedContext: body?.cached_context === true,
						prewarmedContext: body?.prewarmed_context === true,
						forkStream: declared.fork_stream === true,
					});
				}
			})
			.catch(() => undefined);
		this.background.track(task);
	}
	private async post(
		path: string,
		payload: Readonly<Record<string, unknown>>,
		settings: SelfSpeculationSettings = this.settings(),
		externalSignal?: AbortSignal,
		ignoreFailure?: (error: unknown) => boolean,
		onStreamCall?: (call: ActorForkActionCall) => void,
	): Promise<unknown> {
		const controller = new AbortController();
		const timeout = setTimeout(() => controller.abort(), settings.timeoutMs);
		const signal = externalSignal ? AbortSignal.any([controller.signal, externalSignal]) : controller.signal;
		try {
			const apiKey = settings.apiKeyEnv ? process.env[settings.apiKeyEnv] : undefined;
			const response = await this.fetch(`${settings.endpoint}${path}`, {
				method: "POST",
				headers: {
					"content-type": "application/json",
					...(apiKey ? { authorization: `Bearer ${apiKey}` } : {}),
				},
				body: JSON.stringify(payload),
				signal,
			});
			if (!response.ok) {
				const errBody = record(await response.json().catch(() => undefined));
				const detail = nonEmptyString(errBody?.detail) ?? nonEmptyString(errBody?.error);
				throw new ControlPlaneHttpError(response.status, detail);
			}
			if (response.status === 204) return undefined;
			const contentType = response.headers?.get("content-type") ?? "";
			if (onStreamCall && response.body && contentType.includes("application/x-ndjson")) {
				return await readForkNdjsonStream(response.body, onStreamCall);
			}
			return await response.json().catch(() => undefined);
		} catch (error) {
			if (
				!externalSignal?.aborted &&
				!(error instanceof ControlPlaneHttpError && error.status === 409) &&
				!ignoreFailure?.(error)
			) {
				this.counters.failures++;
				this.lastFailure = errorMessage(error);
			}
			throw error;
		} finally {
			clearTimeout(timeout);
		}
	}
}
function providerPayload(
	payload: unknown,
	settings: SelfSpeculationSettings,
	requestID: string,
): unknown {
	if (!isRecord(payload)) return payload;
	const identified = { ...payload, [settings.requestIDField]: requestID };
	if (settings.forkTransport === "sidecar") return identified;
	const { temperature, decoder, forced_prefix, async_feedback: _asyncFeedback, ...fork } = forkPayload(settings);
	return {
		...identified,
		self_speculation: {
			fork: settings.forkEnabled,
			fork_transport: settings.forkTransport,
			...fork,
			fork_temperature: temperature,
			fork_decoder: decoder,
			...(forced_prefix === undefined ? {} : { fork_forced_prefix: forced_prefix }),
		},
	};
}
function forkPayload(settings: SelfSpeculationSettings) {
	return {
		actor_profile: settings.actorProfile,
		...(settings.draftFormat === "auto" ? {} : { draft_format: settings.draftFormat }),
		temperature: settings.forkTemperature,
		decoder: settings.forkDecoder,
		...(settings.forkForcedPrefix === "auto" ? {} : { forced_prefix: settings.forkForcedPrefix }),
		max_draft_tokens: settings.maxDraftTokens,
		...(settings.forkMaxTokens > 0 ? { max_tokens: settings.forkMaxTokens } : {}),
		...(settings.forkMaxCalls > 0 ? { max_calls: settings.forkMaxCalls } : {}),
		...(settings.forkActionEnabled ? { async_feedback: true } : {}),
		...(settings.draftBoundary === "auto" ? {} : { draft_boundary: settings.draftBoundary }),
	};
}
function candidatePayload(candidate: CandidateRecord): Readonly<Record<string, unknown>> {
	return {
		id: candidate.id,
		sources: [...candidate.sources].sort(),
		provenance: candidate.provenance,
		tool_call: { name: candidate.tool, arguments: candidate.input },
		score: {
			depth: candidate.depth,
			horizon: candidate.horizon,
			expected_decision_sequence: candidate.targetDecision,
			latest_decision_sequence: candidate.lastDecision,
		},
	};
}
function hasExternalCandidateSource(candidate: CandidateRecord): boolean {
	for (const source of candidate.sources) if (source !== "self-speculation") return true;
	return false;
}
function rankedCandidates(candidates: Iterable<CandidateRecord>) {
	return [...candidates].sort(
		(left, right) =>
			left.horizon - right.horizon ||
			right.sources.size - left.sources.size ||
			left.depth - right.depth ||
			left.sequence - right.sequence,
	);
}
function contextPayload(context: Context) {
	return {
		system_prompt: context.systemPrompt,
		messages: structuredClone(context.messages),
		tools: context.tools?.map(({ name, description, parameters }) => ({
			name,
			description,
			parameters: structuredClone(parameters),
		})),
	};
}
function cloneSerializable(value: unknown): unknown {
	try {
		return structuredClone(value);
	} catch {
		return undefined;
	}
}
function modelPayload(model: Model<Api>): Readonly<Record<string, unknown>> {
	return { provider: model.provider, api: model.api, id: model.id };
}
const originOf = (value: string | undefined) => (URL.canParse(value ?? "") ? new URL(value!).origin : undefined);
function parseVerificationOutcome(
	verification: Readonly<Record<string, unknown>>,
	requestID: string,
	reportedCandidates: ReadonlyMap<string, ReportedCandidate>,
) {
	const rawSteps = verification.steps;
	if (rawSteps !== undefined && !Array.isArray(rawSteps))
		throw new Error("self-speculation verification steps must be an array");
	const steps = (rawSteps ?? []).map((value, index) => {
		const step = record(value);
		if (!step) throw new Error("self-speculation verification step must be an object");
		const tokens = verificationTokenCounts(step);
		const candidateIndex = verificationNumber(step, "candidate_index") ?? index;
		const candidateID =
			step.candidate_id === undefined || step.candidate_id === null ? undefined : nonEmptyString(step.candidate_id);
		if (step.candidate_id !== undefined && step.candidate_id !== null && !candidateID)
			throw new Error("self-speculation verification candidate_id must be a non-empty string");
		const candidateIDs = uniqueStrings([candidateID, ...array(step.candidate_ids)]);
		const reportedSources = uniqueStrings(step.sources);
		const sources = reportedSources.length
			? reportedSources
			: [...new Set(candidateIDs.flatMap((id) => [...(reportedCandidates.get(id)?.sources ?? [])].sort()))];
		return Object.freeze({
			candidateIndex,
			...(candidateID ? { candidateID } : {}),
			candidateIDs: Object.freeze(candidateIDs),
			sources: Object.freeze(sources),
			...tokens,
		});
	});
	const stepDraftedTokens = steps.reduce((total, step) => total + step.draftedTokens, 0);
	const stepAcceptedTokens = steps.reduce((total, step) => total + step.acceptedTokens, 0);
	const stepRejectedTokens = steps.reduce((total, step) => total + step.rejectedTokens, 0);
	const speculativeSteps = verificationNumber(verification, "num_spec_steps") ?? steps.length;
	const tokens = verificationTokenCounts(verification, { draftedTokens: stepDraftedTokens, acceptedTokens: stepAcceptedTokens });
	const { draftedTokens, acceptedTokens, rejectedTokens } = tokens;
	if (
		steps.length > 0 &&
		(speculativeSteps !== steps.length || draftedTokens !== stepDraftedTokens ||
			acceptedTokens !== stepAcceptedTokens || rejectedTokens !== stepRejectedTokens)
	)
		throw new Error("self-speculation verification totals do not match its steps");
	const unresolvedProposals = verificationNumber(verification, "unresolved_proposals") ?? 0;
	const unresolvedDraftTokens = verificationNumber(verification, "unresolved_draft_tokens") ?? 0;
	const meanAcceptanceLength =
		verificationNumber(verification, "mean_acceptance_length", false) ??
		(speculativeSteps > 0 ? 1 + acceptedTokens / speculativeSteps : 1);
	return Object.freeze({
		requestID, speculativeSteps, ...tokens,
		acceptanceRate: draftedTokens > 0 ? acceptedTokens / draftedTokens : 0,
		meanAcceptanceLength, unresolvedProposals, unresolvedDraftTokens,
		steps: Object.freeze(steps),
	});
}
function verificationTokenCounts(
	value: Readonly<Record<string, unknown>>,
	totals?: { draftedTokens: number; acceptedTokens: number },
) {
	const draftedTokens = totals
		? (verificationNumber(value, "num_draft_tokens") ?? totals.draftedTokens)
		: requiredVerificationInteger(value, "drafted_tokens", true);
	const acceptedTokens = totals
		? (verificationNumber(value, "num_accepted_draft_tokens") ?? totals.acceptedTokens)
		: requiredVerificationInteger(value, "accepted_tokens");
	const rejectedTokens =
		verificationNumber(value, totals ? "num_rejected_draft_tokens" : "rejected_tokens") ??
		draftedTokens - acceptedTokens;
	if (acceptedTokens > draftedTokens || acceptedTokens + rejectedTokens !== draftedTokens)
		throw new Error(`self-speculation verification ${totals ? "" : "step "}token counts are inconsistent`);
	return { draftedTokens, acceptedTokens, rejectedTokens };
}
function verificationNumber(record: Readonly<Record<string, unknown>>, field: string, integer = true): number | undefined {
	const value = record[field];
	if (value === undefined || value === null) return undefined;
	if (!isFiniteNumber(value) || value < 0)
		throw new Error(`self-speculation verification ${field} must be a non-negative number`);
	if (integer && !Number.isSafeInteger(value))
		throw new Error(`self-speculation verification ${field} must be an integer`);
	return value;
}
function requiredVerificationInteger(value: Readonly<Record<string, unknown>>, field: string, positive = false): number {
	const number = verificationNumber(value, field);
	if (number === undefined || (positive && number === 0))
		throw new Error(`self-speculation verification ${field} must be ${positive ? "positive" : "present"}`);
	return number;
}
export function httpEndpoint(value: unknown, fallback: string): string {
	const selected = nonEmptyString(value);
	try {
		const url = new URL(selected ?? "");
		return /^https?:\/\//i.test(selected!) && url.hostname && !url.search && !url.hash &&
			!url.username && !url.password && !/[\s\\]/.test(selected!)
			? selected!.replace(/\/+$/u, "")
			: fallback;
	} catch {
		return fallback;
	}
}
const controlPlaneKey = (s: SelfSpeculationSettings): string => JSON.stringify([s.endpoint, s.capabilitiesPath, s.apiKeyEnv]);
export function httpPath(value: unknown, fallback: string): string {
	const selected = nonEmptyString(value);
	return selected && /^\/(?!\/)[^\s\\]*$/.test(selected) ? selected : fallback;
}
const nonEmptyString = (value: unknown): string | undefined =>
	typeof value === "string" && value.trim() ? value.trim() : undefined;
const array = (value: unknown): readonly unknown[] => (Array.isArray(value) ? value : []);
const actionIdentity = (key: string): string => `action:${hash("sha256", key)}`;
function parsedSidecarActionCall(value: unknown, fallbackIndex: number) {
	const call = record(value);
	const tool = nonEmptyString(call?.name);
	const input = record(call?.arguments);
	if (!tool || !input) return undefined;
	const index = isSafeCount(call?.index) ? call.index : fallbackIndex;
	const callID = nonEmptyString(call?.call_id);
	const format = nonEmptyString(call?.format);
	return { index, ...(callID ? { callID } : {}), ...(format ? { format } : {}), tool, input };
}
const sidecarActionBatchID = (fingerprint: string): string =>
	`fork:${hash("sha256", fingerprint).slice(0, FORK_PROBING_POLICY.batchIdHashLength)}`;
const uniqueStrings = (value: unknown): string[] => [
	...new Set(array(value).map(nonEmptyString).filter((item): item is string => item !== undefined)),
];
async function readForkNdjsonStream(
	body: ReadableStream<Uint8Array>,
	onCall: (call: ActorForkActionCall) => void,
): Promise<unknown> {
	const reader = body.getReader();
	const decoder = new TextDecoder();
	let buffer = "";
	let receipt: unknown;
	const handleLine = (line: string) => {
		const trimmed = line.trim();
		if (!trimmed) return;
		let parsed: unknown;
		try {
			parsed = JSON.parse(trimmed);
		} catch {
			return;
		}
		const event = record(parsed);
		if (!event) return;
		if (event.event === "tool_call") {
			const fallbackIndex = isSafeCount(event.index) ? event.index : 0;
			const call = parsedSidecarActionCall(event.call, fallbackIndex);
			if (call) onCall({ id: `${call.index}:fork`, ...call });
		} else if (event.event === "done") {
			receipt = event.receipt;
		} else if (event.event === "error") {
			const status = isSafeCount(event.status) ? event.status : 503;
			throw new ControlPlaneHttpError(status, nonEmptyString(event.detail) ?? nonEmptyString(event.error));
		}
	};
	let finished = false;
	try {
		for (;;) {
			const { done, value } = await reader.read();
			if (done) {
				finished = true;
				break;
			}
			buffer += decoder.decode(value, { stream: true });
			for (let nl = buffer.indexOf("\n"); nl !== -1; nl = buffer.indexOf("\n")) {
				handleLine(buffer.slice(0, nl));
				buffer = buffer.slice(nl + 1);
			}
		}
		buffer += decoder.decode();
		if (buffer) handleLine(buffer);
		return receipt;
	} finally {
		if (!finished) void reader.cancel().catch(() => undefined);
		reader.releaseLock();
	}
}
