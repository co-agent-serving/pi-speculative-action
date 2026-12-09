import { statSync } from "node:fs";
import * as fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import type { ActionKey, ActionSemanticsRegistry } from "./action-semantics.ts";
import {
	DEFAULT_SPECULATIVE_CONFIG,
	nonNegativeInteger,
	probability as probabilitySetting,
	settingsParser,
	speculativeConfig,
} from "./config-schema.ts";
import {
	asRecord,
	BoundedRecencyMap,
	isSafeCount,
	relativeFilesystemPath,
	sha256Digest,
	slash,
	stableStringify,
	stableValueHash,
} from "./primitives.ts";
import { type PredictionSettlement, type ResolutionStage } from "./settlement.ts";

const { defaults: patternAwareDefaults, parse: parsePatternSettings } = settingsParser(
	DEFAULT_SPECULATIVE_CONFIG.pattern,
	{ maxFutureGap: nonNegativeInteger, futureGapCoverage: probabilitySetting },
);

export type PatternAwareSettings = Readonly<typeof patternAwareDefaults>;
export const PATTERN_AWARE_DEFAULTS: PatternAwareSettings = patternAwareDefaults;

type ResultCardinality = "empty" | "singleton" | "few" | "truncated";

export type PatternAwareEventSignature = {
	readonly cardinality?: ResultCardinality;
	readonly tool: string;
	readonly outcome: "success" | "failure";
	readonly operation?: string;
	readonly outputShape?: string;
};

export type OutputLocation = {
	readonly path: string;
	readonly line: number;
};

export type PatternAwareEventInput = {
	readonly patternIdentity?: string;
	readonly sessionID: string;
	readonly turnID: string;
	readonly tool: string;
	readonly input: Record<string, unknown>;
	readonly outcome: "success" | "failure";
	readonly output?: unknown;
	readonly cardinality?: ResultCardinality;
	readonly outputPaths?: ReadonlyArray<string>;
	readonly outputLocations?: ReadonlyArray<OutputLocation>;
	readonly errorClass?: string;
	readonly durationMs: number;
	readonly operation?: string;
	readonly schemaHash?: string;
	readonly learnTarget?: boolean;
};

export type PatternAwareActionSemantics = {
	readonly namespace: string;
	readonly actionKey: (
		tool: string,
		input: Readonly<Record<string, unknown>>,
		schemaHash?: string,
	) => ActionKey | undefined;
	readonly coversInputs?: (speculative: ActionKey, actor: ActionKey) => boolean;
	readonly exists?: (target: string) => boolean;
};

export type PatternAwareEvent = PatternAwareEventInput & {
	readonly sequence: number;
	readonly batchID?: string;
	readonly batchIndex?: number;
	readonly batchSize?: number;
};

export type PatternAwarePath = ReadonlyArray<string | number>;
export type PatternAwareDependencySource = {
	readonly relativeEvent: number;
	readonly field: "input" | "output" | "outputPaths" | "outputLocations";
	readonly path: PatternAwarePath;
	readonly itemPath?: PatternAwarePath;
};
export type PatternAwareDependency = {
	readonly targetPath: PatternAwarePath;
	readonly sources: ReadonlyArray<PatternAwareDependencySource>;
};
export type PatternAwareBinding =
	| (Omit<PatternAwareDependencySource, "itemPath"> & { readonly type: "event" })
	| (Required<PatternAwareDependencySource> & { readonly type: "each" })
	| { readonly type: "constant"; readonly value: unknown };

export type PatternAwareFeedback = {
	readonly issued: number;
	readonly hits: number;
	readonly misses: number;
	readonly rejectedAfterMatch: Readonly<Partial<Record<ResolutionStage, number>>>;
	readonly unobserved: Readonly<Record<string, number>>;
};

export type PatternAwareContinuation = {
	readonly history: ReadonlyArray<PatternAwareEvent>;
	readonly visitedPatternIDs: ReadonlyArray<string>;
	readonly pathProbability: number;
	readonly baseHorizon?: number;
};

export type PatternAwareCandidate = {
	readonly type: "tool_call";
	readonly source: "pattern_aware";
	readonly tool: string;
	readonly input: Record<string, unknown>;
	readonly patternID: string;
	readonly actionIdentity: string;
	readonly supportingPatternIDs: ReadonlyArray<string>;
	readonly horizon: number;
	readonly latestHorizon: number;
	readonly empiricalProbability: number;
	readonly conditionalProbability: number;
	readonly adoptionProbability: number;
	readonly confidence: number;
	readonly immediateConfidence?: number;
	readonly background?: boolean;
	readonly inputCoverage?: boolean;
	readonly dependencies: ReadonlyArray<PatternAwareDependency>;
	readonly continuation: PatternAwareContinuation;
	readonly depth: number;
};

export type PatternAwareObservation = Pick<
	PatternAwareEventInput,
	"output" | "cardinality" | "outputPaths" | "outputLocations" | "errorClass"
>;

export type PatternAwareStoreLease = {
	readonly store: PatternAwareStore;
	readonly release: () => Promise<void>;
};

const PATTERN_FEEDBACK_POLICY = Object.freeze({
	minDemoteSamples: 4,
	minDemoteHitRate: 0.25,
	minCandidateConfidence: 0.2,
});

export function patternAwareActionSemantics(
	registry: ActionSemanticsRegistry,
	cwd: string,
	exists?: (target: string) => boolean,
): PatternAwareActionSemantics {
	cwd = path.resolve(cwd);
	return Object.freeze({
		namespace: stableStringify([
			cwd,
			[...registry.toolNames()].sort().map((tool) => [tool, registry.definition(tool)!.epoch]),
		]),
		actionKey: (tool: string, input: Readonly<Record<string, unknown>>, schemaHash?: string) =>
			registry.buildKey(tool, input, cwd, schemaHash),
		coversInputs: (speculative: ActionKey, actor: ActionKey) => {
			if (
				speculative.tool !== actor.tool ||
				speculative.semanticsEpoch !== actor.semanticsEpoch ||
				speculative.schemaHash !== actor.schemaHash ||
				speculative.executionFingerprint !== actor.executionFingerprint
			)
				return false;
			const definition = registry.definition(speculative);
			return (
				definition?.effect === "observation" &&
				(definition.resourceScope === "content" || definition.resourceScope === "entries") &&
				actor.resources.length > 0 &&
				actor.resources.every((resource) => speculative.resources.includes(resource))
			);
		},
		...(exists ? { exists } : {}),
	});
}

export function patternAwareSettings(value: unknown): PatternAwareSettings {
	return parsePatternSettings(asRecord(value), speculativeConfig().pattern);
}

export function patternAwareAnalyzerKey(settings: PatternAwareSettings): string {
	return stableStringify({
		maxContextLength: settings.maxContextLength,
		maxFutureGap: settings.maxFutureGap,
		minOccurrences: settings.minOccurrences,
		maxPatterns: settings.maxPatterns,
	});
}

export function patternAwarePersistenceFile(workspace: string, stateDirectory?: string) {
	const root = stateDirectory
		? path.resolve(stateDirectory)
		: process.env.PI_STATE_DIR
			? path.resolve(process.env.PI_STATE_DIR)
			: process.platform === "win32"
				? path.join(process.env.LOCALAPPDATA || path.join(os.homedir(), "AppData", "Local"), "pi")
				: path.join(process.env.XDG_STATE_HOME || path.join(os.homedir(), ".local", "state"), "pi");
	return path.join(root, "pattern-aware", `${sha256Digest(path.resolve(workspace)).slice(7, 39)}.json`);
}

function eventSignature(event: Pick<PatternAwareEventInput, "tool" | "patternIdentity" | "outcome" | "operation" | "cardinality">): string {
	return stableStringify({
		t: event.patternIdentity ?? event.tool,
		o: event.outcome,
		...(event.operation ? { op: event.operation } : {}),
		...(event.cardinality ? { c: event.cardinality } : {}),
	});
}

function extractedPaths(event: PatternAwareEventInput): readonly string[] {
	const out: string[] = [];
	const seen = new Set<string>();
	for (const p of event.outputPaths ?? []) {
		if (!seen.has(p)) {
			seen.add(p);
			out.push(p);
		}
	}
	for (const loc of event.outputLocations ?? []) {
		if (!seen.has(loc.path)) {
			seen.add(loc.path);
			out.push(loc.path);
		}
	}
	return out;
}

type LearnedRule = {
	readonly id: string;
	readonly contextKey: string;
	readonly contextLength: number;
	readonly tool: string;
	readonly patternIdentity?: string;
	readonly schemaHash?: string;
	readonly kind: "exact" | "output_path";
	/** Relative index from end of matched context (0 = last event in context) for output_path rules. */
	readonly pathSourceOffset?: number;
	inputTemplate: Record<string, unknown>;
	inputCoverage: boolean;
	occurrences: number;
	minGap: number;
	maxGap: number;
	issued: number;
	hits: number;
	misses: number;
};

type PersistedRuleState = {
	readonly version: 2;
	readonly contextTotals: readonly (readonly [string, number])[];
	readonly rules: readonly LearnedRule[];
};

export class PatternAwareStore {
	private readonly rules = new Map<string, LearnedRule>();
	private readonly byContext = new Map<string, LearnedRule[]>();
	private readonly contextTotals = new Map<string, number>();
	private readonly sessions: BoundedRecencyMap<string, PatternAwareEvent[]>;
	private readonly settings: PatternAwareSettings;
	private readonly persistenceFile?: string;
	private readonly actionSemantics?: PatternAwareActionSemantics;
	private sequence = 0;
	private dirty = false;
	private loading?: Promise<void>;

	constructor(
		settings: PatternAwareSettings,
		persistenceFile?: string,
		actionSemantics?: PatternAwareActionSemantics,
		_reservedRoot = false,
	) {
		this.settings = settings;
		this.persistenceFile = persistenceFile;
		this.actionSemantics = actionSemantics && { ...actionSemantics };
		this.sessions = new BoundedRecencyMap(
			Math.max(1, Math.min(settings.maxPatterns, speculativeConfig().prediction.sessions)),
		);
	}

	get patternCount(): number {
		return this.rules.size;
	}

	load(): Promise<void> {
		return (this.loading ??= this.loadWorkspace());
	}

	private async loadWorkspace(): Promise<void> {
		if (!this.persistenceFile) return;
		const raw = await fs
			.readFile(this.persistenceFile, "utf8")
			.then((text) => JSON.parse(text) as PersistedRuleState)
			.catch(() => undefined);
		if (!raw || raw.version !== 2 || !Array.isArray(raw.rules) || !Array.isArray(raw.contextTotals)) return;
		for (const [k, v] of raw.contextTotals)
			if (typeof k === "string" && isSafeCount(v)) this.contextTotals.set(k, v);
		for (const rule of raw.rules) {
			if (!rule?.id || !rule.contextKey || !rule.tool) continue;
			this.insertRule({ ...rule });
		}
	}

	async flush(): Promise<void> {
		if (!this.dirty || !this.persistenceFile) return;
		this.dirty = false;
		const payload: PersistedRuleState = {
			version: 2,
			contextTotals: [...this.contextTotals.entries()],
			rules: [...this.rules.values()],
		};
		await fs.mkdir(path.dirname(this.persistenceFile), { recursive: true }).catch(() => {});
		await fs.writeFile(this.persistenceFile, JSON.stringify(payload)).catch(() => {});
	}

	observe(input: PatternAwareEventInput): void {
		this.observeBatch([input]);
	}

	observeBatch(inputs: readonly PatternAwareEventInput[]): void {
		if (!inputs.length) return;
		const sessionID = inputs[0]!.sessionID;
		const history = this.sessions.get(sessionID) ?? [];
		const batchID = `b${++this.sequence}`;
		const priorLen = history.length;
		const maxLen = Math.max(1, this.settings.maxContextLength);
		const maxGap = Math.max(0, this.settings.maxFutureGap);
		const added: PatternAwareEvent[] = inputs.map((item, idx) => ({
			...item,
			sequence: ++this.sequence,
			batchID,
			batchIndex: idx,
			batchSize: inputs.length,
		}));

		// Record context totals once for the preceding suffix lengths.
		for (let len = 1; len <= Math.min(maxLen, priorLen); len++) {
			const ctxKey = this.contextKey(history.slice(priorLen - len, priorLen));
			this.contextTotals.set(ctxKey, (this.contextTotals.get(ctxKey) ?? 0) + 1);
		}

		// Learn exact and output-path-bound transitions from prior history to each target in the batch.
		// Deduplicate per target so a single observation never counts multiple times across gaps with identical context.
		for (const target of added) {
			if (target.learnTarget === false) continue;
			const seenExact = new Set<string>();
			const seenPath = new Set<string>();
			for (let gap = 0; gap <= maxGap; gap++) {
				const end = priorLen - gap;
				if (end <= 0) break;
				for (let len = 1; len <= Math.min(maxLen, end); len++) {
					const ctx = history.slice(end - len, end);
					const ctxKey = this.contextKey(ctx);
					this.learnExact(ctxKey, len, gap, target, seenExact);
					this.learnOutputPath(ctx, ctxKey, len, gap, target, seenPath);
				}
			}
		}

		history.push(...added);
		const keep = maxLen + maxGap + 4;
		if (history.length > keep) history.splice(0, history.length - keep);
		this.sessions.set(sessionID, history);
		this.dirty = true;
	}

	observeTurn(): void {
		/* Turn boundaries are already encoded in observeBatch history. */
	}

	finishSession(sessionID: string, _complete?: boolean): void {
		this.sessions.delete(sessionID);
	}

	issued(patternID: string): void {
		const rule = this.rules.get(patternID);
		if (rule) rule.issued++;
	}

	settled(patternID: string, settlement: PredictionSettlement, served?: boolean): void {
		const rule = this.rules.get(patternID);
		if (!rule) return;
		if (settlement.observation !== "observed") return;
		const hit = served === true || settlement.match.matched;
		if (hit) rule.hits++;
		else rule.misses++;
		this.dirty = true;
	}

	predict(
		sessionID: string,
		schemas?: Readonly<Record<string, string>>,
		settings: PatternAwareSettings = this.settings,
		identities?: Readonly<Record<string, string>>,
	): PatternAwareCandidate[] {
		const history = this.sessions.get(sessionID);
		if (!history?.length) return [];
		return this.predictFromHistory(history, [], 1, 0, schemas, settings, identities);
	}

	predictAfterBatch(
		sessionID: string,
		events: readonly PatternAwareEventInput[],
		schemas?: Readonly<Record<string, string>>,
		settings: PatternAwareSettings = this.settings,
		continuation?: {
			readonly visitedPatternIDs?: ReadonlyArray<string>;
			readonly pathProbability?: number;
			readonly baseHorizon?: number;
		},
		identities?: Readonly<Record<string, string>>,
	): PatternAwareCandidate[] {
		const prior = this.sessions.get(sessionID) ?? [];
		const appended: PatternAwareEvent[] = events.map((e, i) => ({
			...e,
			sequence: this.sequence + i + 1,
		}));
		const history = [...prior, ...appended];
		return this.predictFromHistory(
			history,
			continuation?.visitedPatternIDs ?? [],
			continuation?.pathProbability ?? 1,
			continuation?.baseHorizon ?? 1,
			schemas,
			settings,
			identities,
		);
	}

	continue(
		continuation: PatternAwareContinuation,
		event: PatternAwareEventInput,
		schemas?: Readonly<Record<string, string>>,
		_allowRepeat = false,
		settings: PatternAwareSettings = this.settings,
		identities?: Readonly<Record<string, string>>,
	): PatternAwareCandidate[] {
		const nextEvent: PatternAwareEvent = { ...event, sequence: this.sequence + 1 };
		return this.predictFromHistory(
			[...continuation.history, nextEvent],
			continuation.visitedPatternIDs,
			continuation.pathProbability,
			(continuation.baseHorizon ?? 0) + 1,
			schemas,
			settings,
			identities,
		);
	}

	private contextKey(ctx: readonly PatternAwareEvent[]): string {
		return ctx.map(eventSignature).join("\0");
	}

	private insertRule(rule: LearnedRule): void {
		if (!this.rules.has(rule.id) && this.rules.size >= this.settings.maxPatterns) {
			const oldest = this.rules.keys().next().value;
			if (oldest) this.deleteRule(oldest);
		}
		this.rules.set(rule.id, rule);
		let list = this.byContext.get(rule.contextKey);
		if (!list) this.byContext.set(rule.contextKey, (list = []));
		if (!list.includes(rule)) list.push(rule);
	}

	private deleteRule(id: string): void {
		const existing = this.rules.get(id);
		if (!existing) return;
		this.rules.delete(id);
		const list = this.byContext.get(existing.contextKey);
		if (list) {
			const idx = list.indexOf(existing);
			if (idx >= 0) list.splice(idx, 1);
			if (!list.length) this.byContext.delete(existing.contextKey);
		}
	}

	private learnExact(ctxKey: string, ctxLen: number, gap: number, target: PatternAwareEvent, seen: Set<string>): void {
		const inputSig = stableValueHash(target.input);
		const id = `exact:${sha256Digest(`${ctxKey}\0${target.patternIdentity ?? target.tool}\0${inputSig}`).slice(7, 23)}`;
		if (seen.has(id)) return;
		seen.add(id);
		const existing = this.rules.get(id);
		if (existing) {
			existing.occurrences++;
			existing.minGap = Math.min(existing.minGap, gap);
			existing.maxGap = Math.max(existing.maxGap, gap);
			return;
		}
		this.insertRule({
			id,
			contextKey: ctxKey,
			contextLength: ctxLen,
			tool: target.tool,
			...(target.patternIdentity ? { patternIdentity: target.patternIdentity } : {}),
			...(target.schemaHash ? { schemaHash: target.schemaHash } : {}),
			kind: "exact",
			inputTemplate: structuredClone(target.input),
			inputCoverage: false,
			occurrences: 1,
			minGap: gap,
			maxGap: gap,
			issued: 0,
			hits: 0,
			misses: 0,
		});
	}

	private learnOutputPath(
		ctx: readonly PatternAwareEvent[],
		ctxKey: string,
		ctxLen: number,
		gap: number,
		target: PatternAwareEvent,
		seen: Set<string>,
	): void {
		const targetPath = typeof target.input.path === "string" ? target.input.path : undefined;
		if (!targetPath) return;
		let matchedOffset: number | undefined;
		for (let offset = 0; offset < ctx.length; offset++) {
			const source = ctx[ctx.length - 1 - offset]!;
			if (extractedPaths(source).includes(targetPath)) {
				matchedOffset = offset;
				break;
			}
		}
		if (matchedOffset === undefined) return;
		const id = `path:${sha256Digest(`${ctxKey}\0${target.patternIdentity ?? target.tool}\0${matchedOffset}`).slice(7, 23)}`;
		if (seen.has(id)) return;
		seen.add(id);
		const existing = this.rules.get(id);
		const nonPathKeys = Object.fromEntries(Object.entries(target.input).filter(([k]) => k !== "path"));
		if (existing) {
			existing.occurrences++;
			existing.minGap = Math.min(existing.minGap, gap);
			existing.maxGap = Math.max(existing.maxGap, gap);
			// If extra slice arguments (e.g. offset/limit) vary across samples, fall back to bare resource coverage
			// whenever action semantics confirms bare { path } covers the observed call's inputs.
			const prevNonPath = Object.fromEntries(Object.entries(existing.inputTemplate).filter(([k]) => k !== "path"));
			if (stableStringify(prevNonPath) !== stableStringify(nonPathKeys)) {
				if (this.canCoverBarePath(target.tool, targetPath, target.input, target.schemaHash)) {
					existing.inputTemplate = {};
					existing.inputCoverage = true;
				}
			}
			return;
		}
		this.insertRule({
			id,
			contextKey: ctxKey,
			contextLength: ctxLen,
			tool: target.tool,
			...(target.patternIdentity ? { patternIdentity: target.patternIdentity } : {}),
			...(target.schemaHash ? { schemaHash: target.schemaHash } : {}),
			kind: "output_path",
			pathSourceOffset: matchedOffset,
			inputTemplate: nonPathKeys,
			inputCoverage: false,
			occurrences: 1,
			minGap: gap,
			maxGap: gap,
			issued: 0,
			hits: 0,
			misses: 0,
		});
	}

	private canCoverBarePath(
		tool: string,
		samplePath: string,
		sampleInput: Readonly<Record<string, unknown>>,
		schemaHash?: string,
	): boolean {
		if (!this.actionSemantics?.coversInputs) return false;
		const bareKey = this.actionSemantics.actionKey(tool, { path: samplePath }, schemaHash);
		const fullKey = this.actionSemantics.actionKey(tool, sampleInput, schemaHash);
		return Boolean(bareKey && fullKey && this.actionSemantics.coversInputs(bareKey, fullKey));
	}

	private predictFromHistory(
		history: readonly PatternAwareEvent[],
		visited: readonly string[],
		pathProbability: number,
		baseHorizon: number,
		schemas?: Readonly<Record<string, string>>,
		settings: PatternAwareSettings = this.settings,
		identities?: Readonly<Record<string, string>>,
	): PatternAwareCandidate[] {
		const maxLen = Math.max(1, settings.maxContextLength);
		const minOcc = Math.max(1, settings.minOccurrences);
		const byAction = new Map<string, PatternAwareCandidate>();
		const visitedSet = new Set(visited);

		for (let len = Math.min(maxLen, history.length); len >= 1; len--) {
			const ctx = history.slice(history.length - len);
			const ctxKey = this.contextKey(ctx);
			const rules = this.byContext.get(ctxKey);
			if (!rules?.length) continue;
			const total = Math.max(1, this.contextTotals.get(ctxKey) ?? 0);

			for (const rule of rules) {
				if (rule.occurrences < minOcc || visitedSet.has(rule.id)) continue;
				if (schemas && rule.schemaHash && schemas[rule.tool] && schemas[rule.tool] !== rule.schemaHash) continue;
				if (identities && rule.patternIdentity && identities[rule.tool] && identities[rule.tool] !== rule.patternIdentity)
					continue;
				const empirical = Math.min(1, rule.occurrences / total);
				const samples = rule.hits + rule.misses;
				const adoption = samples > 0 ? rule.hits / samples : 1;
				const confidence = pathProbability * empirical * adoption;
				if (confidence < PATTERN_FEEDBACK_POLICY.minCandidateConfidence) continue;
				const background =
					samples >= PATTERN_FEEDBACK_POLICY.minDemoteSamples && adoption < PATTERN_FEEDBACK_POLICY.minDemoteHitRate;

				const inputs: Record<string, unknown>[] = [];
				if (rule.kind === "exact") {
					inputs.push(structuredClone(rule.inputTemplate));
				} else {
					const source = ctx[ctx.length - 1 - (rule.pathSourceOffset ?? 0)];
					if (!source) continue;
					for (const p of extractedPaths(source).slice(0, settings.beamWidth)) {
						if (this.actionSemantics?.exists && !this.actionSemantics.exists(p)) continue;
						inputs.push({ ...rule.inputTemplate, path: p });
					}
				}

				for (const input of inputs) {
					const actionKey = this.actionSemantics?.actionKey(rule.tool, input, schemas?.[rule.tool]);
					const actionIdentity = actionKey?.key ?? stableStringify({ tool: rule.tool, input });
					const existing = byAction.get(actionIdentity);
					if (existing && existing.confidence >= confidence) continue;
					const horizon = baseHorizon + rule.minGap;
					const latestHorizon = baseHorizon + rule.maxGap;
					byAction.set(actionIdentity, {
						type: "tool_call",
						source: "pattern_aware",
						tool: rule.tool,
						input,
						patternID: rule.id,
						actionIdentity,
						supportingPatternIDs: [rule.id],
						horizon,
						latestHorizon,
						empiricalProbability: empirical,
						conditionalProbability: empirical,
						adoptionProbability: adoption,
						confidence,
						...(horizon === 0 ? { immediateConfidence: confidence } : {}),
						...(background ? { background: true } : {}),
						...(rule.inputCoverage ? { inputCoverage: true } : {}),
						dependencies: [],
						continuation: {
							history: history.slice(-maxLen),
							visitedPatternIDs: [...visited, rule.id],
							pathProbability: confidence,
							baseHorizon: horizon,
						},
						depth: visited.length + 1,
					});
				}
			}
		}

		return [...byAction.values()]
			.sort((a, b) => b.confidence - a.confidence || a.horizon - b.horizon)
			.slice(0, Math.max(1, settings.beamWidth));
	}
}

type PooledStore = { readonly store: Promise<PatternAwareStore>; references: number };
const stores = new Map<string, PooledStore>();

export async function acquirePatternAwareStore(
	workspace: string,
	settings: PatternAwareSettings,
	stateDirectory?: string,
	actionSemantics?: PatternAwareActionSemantics,
	reservedRoot = false,
): Promise<PatternAwareStoreLease> {
	settings = { ...settings };
	actionSemantics = actionSemantics && { ...actionSemantics };
	const analyzerKey = patternAwareAnalyzerKey(settings);
	if (actionSemantics && (typeof actionSemantics.namespace !== "string" || !actionSemantics.namespace)) {
		throw new Error("Pattern action semantics require an explicit namespace");
	}
	const semanticsKey = actionSemantics ? JSON.stringify(actionSemantics.namespace) : "default";
	const parsed = path.parse(patternAwarePersistenceFile(workspace, stateDirectory));
	const file = path.join(
		parsed.dir,
		`${parsed.name}.${sha256Digest(`${semanticsKey}\0${analyzerKey}`).slice(7, 19)}${parsed.ext}`,
	);
	const poolKey = `${file}\0${analyzerKey}\0${semanticsKey}\0${reservedRoot}`;
	let pooled = stores.get(poolKey);
	if (!pooled) {
		const store = Promise.resolve(
			new PatternAwareStore(settings, file, actionSemantics, reservedRoot),
		).then(async (value) => {
			await value.load();
			return value;
		});
		pooled = { store, references: 0 };
		stores.set(poolKey, pooled);
	}
	pooled.references++;
	let store: PatternAwareStore;
	try {
		store = await pooled.store;
	} catch (error) {
		pooled.references--;
		if (pooled.references === 0 && stores.get(poolKey) === pooled) stores.delete(poolKey);
		throw error;
	}
	let released: Promise<void> | undefined;
	return {
		store,
		release: () =>
			(released ??= Promise.resolve().then(async () => {
				pooled.references = Math.max(0, pooled.references - 1);
				try {
					await store.flush();
				} finally {
					if (pooled.references === 0 && stores.get(poolKey) === pooled) stores.delete(poolKey);
				}
			})),
	};
}

/** Project bounded path/location facts from the tool's displayed result. */
export function projectPatternAwareObservation(
	output: unknown,
	source: readonly string[] | { tool: string; input: Readonly<Record<string, unknown>>; failed?: boolean } = [],
	resourceRoot?: string,
	outputLocations: readonly OutputLocation[] = [],
): PatternAwareObservation {
	const { maxValueCharacters, maxValueItems } = speculativeConfig().prediction;
	const record = asRecord(output);
	const blocks = Array.isArray(record?.content) ? record.content : undefined;
	const structured = blocks ? record?.details : output;
	const paths = new Set<string>();
	const locations = new Map<string, OutputLocation>();
	let truncated = false;
	let report = false;
	let errorClass: string | undefined;

	const add = (name: string, line?: number) => {
		if (!name || name.length > maxValueCharacters || /[\x00-\x1f\x7f]/.test(name)) return;
		if (paths.size >= maxValueItems && !paths.has(name)) {
			truncated = true;
			return;
		}
		paths.add(name);
		if (line === undefined || !isSafeCount(line, 1)) return;
		const key = JSON.stringify([name, line]);
		if (locations.size < maxValueItems) locations.set(key, { path: name, line });
		else if (!locations.has(key)) truncated = true;
	};

	if ("tool" in source) {
		const { tool, input, failed } = source;
		report = !!blocks && !!resourceRoot && ["grep", "find", "ls", "bash"].includes(tool);
		if (report) {
			const details = asRecord(structured);
			truncated = !!(
				asRecord(details?.truncation)?.truncated ||
				details?.matchLimitReached ||
				details?.entryLimitReached ||
				details?.resultLimitReached ||
				details?.linesTruncated
			);
			const root = path.resolve(resourceRoot!);
			const base = path.resolve(root, tool !== "bash" && typeof input.path === "string" ? input.path : ".");
			let grepBaseIsFile: boolean | undefined;
			let remaining = maxValueCharacters;
			for (const block of blocks!.slice(0, maxValueItems)) {
				if (block?.type !== "text" || typeof block.text !== "string") continue;
				let text = block.text.slice(0, remaining);
				if (text.length < block.text.length) {
					truncated = true;
					if (block.text[text.length] !== "\n") text = text.slice(0, Math.max(0, text.lastIndexOf("\n")));
				}
				remaining -= Math.min(remaining, block.text.length);
				for (const raw of text.split(/\r?\n/)) {
					const clean = raw.replace(/\x1b\[[0-9;]*m/g, "");
					const row = tool === "bash" ? clean.trim() : clean;
					if (failed) errorClass ??= /\b([A-Z]\w*Error|TS\d+|ENOENT|EACCES)\b/.exec(row)?.[1];
					let name: string | undefined;
					let line: number | undefined;
					if (tool === "grep" || tool === "bash") {
						const match = tool === "grep" ? /^(.+?):([1-9]\d*):(?:\s|$)/.exec(row) : diagnosticLocation(row);
						if (match) {
							name = match[1];
							line = Number(match[2]);
						}
					} else if (
						!failed &&
						row &&
						row !== "(empty directory)" &&
						row !== "No files found matching pattern" &&
						!/^\[.*(?:limit reached|truncated).*\]$/i.test(row)
					)
						name = row;
					if (!name) continue;
					if (name.startsWith("file:///")) {
						try {
							name = fileURLToPath(name);
						} catch {
							continue;
						}
					}
					if (
						/^(?:~|\\\\|\/\/)/.test(name) ||
						(/^[a-z][\w+.-]*:/i.test(name) && !(path.sep === "\\" && /^[a-z]:[\\/]/i.test(name))) ||
						(path.sep === "/" && name.includes("\\"))
					)
						continue;
					let target = path.resolve(base, name);
					if (
						tool === "grep" &&
						name === path.basename(base) &&
						relativeFilesystemPath(root, base) !== undefined
					) {
						try {
							grepBaseIsFile ??= statSync(base, { throwIfNoEntry: false })?.isFile() ?? false;
						} catch {
							continue;
						}
						if (grepBaseIsFile) target = base;
					}
					const relative = relativeFilesystemPath(root, target);
					if (relative) add(slash(relative), line);
				}
			}
			truncated ||= blocks!.length > maxValueItems;
		}
	} else {
		report = source.length > 0 || outputLocations.length > 0;
		for (const name of source.slice(0, maxValueItems)) add(normalizeResourcePath(name, resourceRoot));
		for (const { path: p, line } of outputLocations.slice(0, maxValueItems))
			add(normalizeResourcePath(p, resourceRoot), line);
		truncated = source.length > maxValueItems || outputLocations.length > maxValueItems;
	}

	const count = locations.size || paths.size;
	return {
		...(structured !== undefined ? { output: structured } : {}),
		...(errorClass ? { errorClass } : {}),
		...(paths.size ? { outputPaths: [...paths] } : {}),
		...(locations.size ? { outputLocations: [...locations.values()] } : {}),
		...(report
			? { cardinality: truncated ? "truncated" : count === 0 ? "empty" : count === 1 ? "singleton" : "few" }
			: {}),
	};
}

function diagnosticLocation(row: string) {
	const python = /^File "([^"]+)", line ([1-9]\d*)/.exec(row);
	if (python) return python;
	const frame = row.replace(/^at\s+(?:.* \((?=.+\)$)|(?:async )?)|^(?:-->|❯)\s*/, "");
	return (
		/^(.+?\.[\w+-]+):([1-9]\d*)(?::\d+)?(?=[:)\s]|$)/.exec(frame) ??
		/^(.+?\.[\w+-]+)\(([1-9]\d*),\d+\):/.exec(frame)
	);
}

function normalizeResourcePath(value: string, resourceRoot?: string): string {
	if (!resourceRoot) return slash(value);
	const relative = relativeFilesystemPath(path.resolve(resourceRoot), path.resolve(resourceRoot, value));
	return relative ? slash(relative) : slash(value);
}
