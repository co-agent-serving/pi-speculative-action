import path from "node:path";
import {
	actionKeyMatch,
	type ActionEffect,
	type ActionKey,
	type ActionKeyMatch,
} from "./action-semantics.ts";
import { speculativeConfig } from "./config-schema.ts";
import type {
	ExecutionResourceContext,
	SpeculativeExecutionRoute,
	WorldBranch,
	WorldCompatibilityEvidence,
} from "./execution-world.ts";
import { effectCommitFailure, isPoisonedEffectCommit, validateWorldBranch } from "./execution-world.ts";
import { withRetainedFilesystemReadView } from "./filesystem-evidence.ts";
import type {
	ExecutionCall,
	ExecutionSession,
	ExecuteResult,
	RunCompletion,
	SpeculativeRun,
} from "./execution-session.ts";
import {
	cloneSharedData,
	errorDetail,
	estimateStructuredBytes,
	hasErrorCode,
	filesystemPathKey,
	nonNegativeFinite as finiteValue,
	positiveCount,
} from "./primitives.ts";
import { RuntimeLifecycleLane, waitForCompletion } from "./runtime-lifecycle.ts";
import {
	CandidateExecution,
	cause,
	type AuthoritativeResultCapture,
	type CandidatePreflight,
	type CandidateRejection,
	type ResolutionCause,
	type SpeculativeActionSettings,
	type SpeculativeCacheSnapshot,
} from "./settlement.ts";
import { TimelineInterval, type TimelineDependency } from "./task-timing.ts";
interface CandidateStoreEntry {
	readonly id: string;
	readonly key?: ActionKey;
	readonly estimatedBytes: number;
}
interface IndexedEntry<Entry> {
	readonly entry: Entry;
	readonly memberships: Set<string>;
	inputs?: boolean;
	recency: number;
	segment?: "cold" | "hot";
}
interface ResultCacheLimits {
	readonly maxEntries: number;
	readonly maxBytes: number;
}
const inputPartition = (resource: string, descendants = false) =>
	`inputs:${descendants ? "tree" : "path"}:` + filesystemPathKey(resource);

/** Exact calls, reusable inputs and already reconstructed results share one session-local index. */
class CandidateStore<Entry extends CandidateStoreEntry> {
	private readonly entries = new Map<string, IndexedEntry<Entry>>();
	private readonly partitions = new Map<string, Set<IndexedEntry<Entry>>>();
	private recency = 0;
	private record(entry: Entry) {
		const indexed = this.entries.get(entry.id);
		return indexed?.entry === entry ? indexed : undefined;
	}
	has(entry: Entry) {
		return !!this.record(entry);
	}
	isCached(entry: Entry) {
		return Boolean(this.record(entry)?.segment);
	}
	values() {
		return [...this.entries.values()].map(({ entry }) => entry);
	}
	cached() {
		return [...this.entries.values()].filter((row) => row.segment).map(({ entry }) => entry);
	}
	private index(row: IndexedEntry<Entry>, name: string) {
		if (row.memberships.has(name)) return;
		let members = this.partitions.get(name);
		if (!members) this.partitions.set(name, (members = new Set()));
		members.add(row);
		row.memberships.add(name);
	}
	private unindex(row: IndexedEntry<Entry>, name: string) {
		if (!row.memberships.delete(name)) return;
		const members = this.partitions.get(name)!;
		members.delete(row);
		if (!members.size) this.partitions.delete(name);
	}
	insert(entry: Entry) {
		let row = this.entries.get(entry.id);
		if (!row) {
			row = { entry, memberships: new Set(), recency: ++this.recency };
			this.entries.set(entry.id, row);
			if (entry.key) this.index(row, `exact:${entry.key.key}`);
		}
		return row;
	}
	delete(entry: Entry) {
		const row = this.record(entry);
		if (!row) return;
		this.entries.delete(entry.id);
		for (const name of row.memberships) this.unindex(row, name);
	}
	settle(entry: Entry, branch: WorldBranch<unknown>, shared: boolean) {
		const row = this.insert(entry);
		row.segment ??= "cold";
		if (shared && (branch.inputSource || branch.reconstruct)) {
			row.inputs = true;
			if (!branch.inputResources) this.index(row, "inputs:unindexed");
			for (const input of branch.inputResources ?? [])
				this.index(row, inputPartition(input.path, input.descendants));
		}
	}
	indexView(entry: Entry, key: string, retained: boolean) {
		const row = this.record(entry);
		if (!row) return;
		if (retained) this.index(row, `view:${key}`);
		else this.unindex(row, `view:${key}`);
	}
	invalidateInputs(entry: Entry, paths: readonly string[]) {
		const row = this.record(entry);
		if (!row) return;
		for (const path of paths) {
			this.unindex(row, inputPartition(path));
			this.unindex(row, inputPartition(path, true));
		}
	}
	private inputRecords(resources?: readonly string[]) {
		const distances = new Map<IndexedEntry<Entry>, number>();
		const range = speculativeConfig().runtime.inputDistanceRange;
		if (!resources?.length) {
			for (const row of this.entries.values()) if (row.inputs) distances.set(row, range);
			return distances;
		}
		for (const row of this.partitions.get("inputs:unindexed") ?? []) distances.set(row, range);
		for (const resource of resources ?? []) {
			let current = path.resolve(resource);
			for (let depth = 0; ; depth++) {
				const keys = depth
					? [inputPartition(current, true)]
					: [inputPartition(current), inputPartition(current, true)];
				for (const key of keys)
					for (const row of this.partitions.get(key) ?? [])
						distances.set(row, Math.min(distances.get(row) ?? range, depth));
				const parent = path.dirname(current);
				if (parent === current) break;
				current = parent;
			}
		}
		return distances;
	}
	lookupInputs(resources?: readonly string[]) {
		return [...this.inputRecords(resources)]
			.sort(([a, x], [b, y]) => x - y || b.recency - a.recency)
			.map(([{ entry }]) => entry);
	}
	lookup(action: ActionKey, includeInputs = true) {
		const paths = action.resources.flatMap((resource) =>
			action.resourceRoot !== undefined || path.isAbsolute(resource)
				? [path.resolve(action.resourceRoot ?? "", resource)]
				: [],
		);
		const inputs = includeInputs ? this.inputRecords(paths) : new Map<IndexedEntry<Entry>, number>();
		const views = this.partitions.get(`view:${action.key}`);
		const candidates = new Set([
			...(this.partitions.get(`exact:${action.key}`) ?? []),
			...(views ?? []),
			...inputs.keys(),
		]);
		const range = speculativeConfig().runtime.inputDistanceRange;
		const result: { entry: Entry; match: ActionKeyMatch; recency: number }[] = [];
		for (const row of candidates) {
			const match =
				(row.entry.key && actionKeyMatch(row.entry.key, action)) ??
				(views?.has(row) || inputs.has(row)
					? { kind: "inputs" as const, distance: Number.MAX_SAFE_INTEGER - range + (inputs.get(row) ?? 0) }
					: undefined);
			if (match) result.push({ entry: row.entry, match, recency: row.recency });
		}
		return result.sort((a, b) => a.match.distance - b.match.distance || b.recency - a.recency);
	}
	recordHit(entry: Entry, limits: ResultCacheLimits) {
		const row = this.record(entry);
		if (!row?.segment) return;
		row.segment = "hot";
		row.recency = ++this.recency;
		const fraction = speculativeConfig().runtime.hotFraction;
		this.retireExcess(
			[...this.entries.values()].filter((item) => item.segment === "hot"),
			{
				maxEntries: limits.maxEntries && fraction ? Math.max(1, Math.floor(limits.maxEntries * fraction)) : 0,
				maxBytes: Math.floor(limits.maxBytes * fraction),
			},
			(item) => {
				item.segment = "cold";
			},
		);
	}
	hotEntries() {
		let count = 0;
		for (const row of this.entries.values()) if (row.segment === "hot") count++;
		return count;
	}
	trim(limits: ResultCacheLimits, canEvict: (entry: Entry) => boolean) {
		const retired: Entry[] = [];
		this.retireExcess(
			[...this.entries.values()].filter((row) => row.segment),
			limits,
			(row) => {
				this.delete(row.entry);
				retired.push(row.entry);
			},
			canEvict,
		);
		return retired;
	}
	private retireExcess(
		rows: IndexedEntry<Entry>[],
		limits: ResultCacheLimits,
		retire: (row: IndexedEntry<Entry>) => void,
		canEvict?: (entry: Entry) => boolean,
	) {
		let count = rows.length;
		let bytes = rows.reduce((sum, row) => sum + finiteValue(row.entry.estimatedBytes), 0);
		if (count <= limits.maxEntries && bytes <= limits.maxBytes) return;
		rows.sort((a, b) => Number(a.segment === "hot") - Number(b.segment === "hot") || a.recency - b.recency);
		for (const row of rows) {
			if (count <= limits.maxEntries && bytes <= limits.maxBytes) break;
			if (canEvict && !canEvict(row.entry)) continue;
			count--;
			bytes -= finiteValue(row.entry.estimatedBytes);
			retire(row);
		}
	}
}
function inputIndexBytes(branch: WorldBranch<unknown>): number {
	return estimateStructuredBytes(branch.inputResources ?? []);
}
interface ViewResource {
	readonly dispose: () => void | Promise<void>;
	references: number;
}
type ResultView<Output> =
	| {
			readonly ok: true;
			readonly output: Output;
			readonly execution?: TimelineInterval;
			readonly reused?: true;
			readonly compatibility?: WorldBranch<Output>["compatibility"];
			readonly validate?: WorldBranch<Output>["validate"];
			readonly capturedBytes?: number;
			readonly requiresQueryValidation?: true;
			readonly resource?: ViewResource;
	  }
	| {
			readonly ok: false;
			readonly cause: ResolutionCause;
			readonly snapshotScoped?: true;
	  };
type RetainedResultView<Output> = Omit<
	Extract<
		ResultView<Output>,
		{
			ok: true;
		}
	>,
	"ok" | "execution" | "reused"
> & {
	readonly bytes: number;
	readonly execution: TimelineInterval;
};

type EntryPhase = "running" | "settled" | "adopted" | "removed";

interface Entry<Output> extends CandidateStoreEntry {
	call: ExecutionCall;
	route: SpeculativeExecutionRoute;
	work: CandidateExecution<WorldBranch<Output>>;
	parent?: Entry<Output>;
	handles: Set<string>;
	pins: number;
	childPins: number;
	phase: EntryPhase;
	startedAt?: number;
	detached?: boolean;
	authoritative?: boolean;
	preparing?: boolean;
	executionReadyAt?: number;
	unadoptable?: string;
	unadoptableAbort?: AbortController;
	actorWaitWatch?: (signal: AbortSignal) => (() => void) | void;
	joinAborted?: boolean;
	disposed?: boolean;
	inputSource?: object;
	estimatedBytes: number;
	resultViews?: Map<string, RetainedResultView<Output>>;
}
function candidateBranch<Output>(entry: Entry<Output>) {
	const execution = entry.work.execution;
	return execution.status === "succeeded" ? execution.output : undefined;
}
function compatible(evidence: WorldCompatibilityEvidence, key: ActionKey) {
	return evidence.status === "compatible" && evidence.executionFingerprint === key.executionFingerprint;
}
async function resolveResultView<Output>(
	candidate: Entry<Output>,
	actor: ActionKey,
	match: ActionKeyMatch,
	request: Parameters<NonNullable<WorldBranch<Output>["reconstruct"]>>[0],
	mode: "cached" | "output" | "inputs" = "cached",
): Promise<ResultView<Output>> {
	const branch = candidateBranch(candidate)!;
	if (branch.inputsOnly && match.kind !== "inputs" && mode !== "inputs")
		return { ok: false, cause: cause("reconstruction", "input_only_branch") };
	const retained = mode === "cached" && candidate.resultViews?.get(actor.key);
	// A view kept without its proof is served only by a branch that can still commit and validate as a whole.
	if (retained && (retained.validate || !branch.inputsOnly)) {
		const output = cloneSharedData(retained.output);
		if (retained.resource) retained.resource.references++;
		return { ok: true, ...retained, output, reused: true };
	}
	if (!branch.inputsOnly && match.kind === "exact" && mode !== "inputs")
		return { ok: true, output: branch.output };
	let rebuilt: Awaited<ReturnType<NonNullable<typeof branch.reconstruct>>>;
	try {
		const { computation: execution } = await TimelineInterval.measure(async () => {
			rebuilt = await branch.reconstruct?.(request);
		});
		if ((rebuilt?.requiresQueryValidation || mode === "inputs") && !rebuilt?.validate)
			return { ok: false, cause: cause("reconstruction", "query_proof_missing") };
		if (rebuilt?.output === undefined)
			return { ok: false, cause: cause("reconstruction", "view_not_covered") };
		const resource = rebuilt.dispose ? { dispose: rebuilt.dispose.bind(rebuilt), references: 1 } : undefined;
		const result: ResultView<Output> = {
			ok: true,
			output: rebuilt.output,
			execution,
			compatibility: rebuilt.compatibility,
			validate: rebuilt.validate,
			capturedBytes: rebuilt.capturedBytes,
			requiresQueryValidation: rebuilt.requiresQueryValidation,
			resource,
		};
		rebuilt = undefined;
		return result;
	} catch (error) {
		const snapshotScoped =
			(error !== null && typeof error === "object" && "snapshotScoped" in error && error.snapshotScoped === true) ||
			hasErrorCode(error, "ERR_ARTIFACT_LEASE_BUDGET");
		const budgetExhausted = snapshotScoped || hasErrorCode(error, "ERR_RESOURCE_BUDGET");
		return {
			ok: false,
			...(snapshotScoped ? { snapshotScoped: true as const } : {}),
			cause: cause(
				"reconstruction",
				budgetExhausted ? "input_budget_exhausted" : "reconstruction_failed",
				errorDetail(error),
			),
		};
	} finally {
		if (rebuilt?.dispose)
			try {
				await rebuilt.dispose();
			} catch {
				/* A discarded reconstruction cannot change the selected result. */
			}
	}
}

export interface LocalExecutionHooks<Output> {
	settings(): Pick<
		SpeculativeActionSettings,
		"maxConcurrentActions" | "resourceCacheMaxEntries" | "resourceCacheMaxBytes" | "reuseEnabled"
	>;
	effect?(key: ActionKey): ActionEffect | undefined;
	authoritative?(call: ExecutionCall): boolean;
	adoptable?(call: ExecutionCall, key: ActionKey): boolean;
	cacheable?(call: ExecutionCall, key: ActionKey): boolean;
	key(call: ExecutionCall, actor: boolean): Promise<ActionKey | undefined>;
	route(
		call: ExecutionCall,
		key: ActionKey,
		signal: AbortSignal,
		parent?: WorldBranch<Output>,
	): Promise<SpeculativeExecutionRoute | undefined>;
	authorize(
		call: ExecutionCall,
		key: ActionKey,
		route: SpeculativeExecutionRoute,
		signal: AbortSignal,
		recheck: boolean,
	): Promise<CandidatePreflight>;
	fork(
		call: ExecutionCall,
		key: ActionKey,
		route: SpeculativeExecutionRoute,
		runID: string,
		signal: AbortSignal,
		resources: ExecutionResourceContext,
		parent?: WorldBranch<Output>,
	): Promise<WorldBranch<Output>>;
	capture(
		call: ExecutionCall,
		key: ActionKey | undefined,
		signal: AbortSignal,
	): Promise<AuthoritativeResultCapture<Output> | undefined>;
	native(
		call: ExecutionCall,
		key: ActionKey | undefined,
		signal: AbortSignal,
		resources: ExecutionResourceContext,
		dependencies: TimelineDependency[],
	): Promise<Output>;
	reject?(output: Output): boolean;
	writes?(paths: readonly string[]): void;
	observed?(call: ExecutionCall, key: ActionKey, branch?: WorldBranch<Output>): Promise<void>;
	event?(
		call: ExecutionCall,
		id: string,
		route: SpeculativeExecutionRoute,
		state: "running" | "succeeded" | "failed" | "cancelled",
		ms: number,
		branch?: WorldBranch<Output>,
		failure?: ResolutionCause,
	): void;
	rejection?(call: ExecutionCall, rejection: CandidateRejection): void;
}
interface Handle<Output> {
	id: string;
	controller: AbortController;
	parentUsers: number;
	hasParent: boolean;
	startedAt: number;
	released: boolean;
	detached?: boolean;
	settled?: boolean;
	entry?: Entry<Output>;
	completion: Promise<RunCompletion<Output>>;
	detach?: () => void;
}
/** The same resource owners serve authoritative and private executions. Handles own interest in work. */
export class LocalExecutionSession<Output> implements ExecutionSession<Output> {
	private readonly pool = new CandidateStore<Entry<Output>>();
	private readonly lifetime = new RuntimeLifecycleLane();
	private readonly controller = new AbortController();
	private readonly handles = new Map<string, Handle<Output>>();
	private readonly captures = new Set<object>();
	private readonly capturing = new Map<string, Promise<void>>();
	private readonly admitting = new Map<
		string,
		Set<{
			readonly promise: Promise<void>;
			readonly abortUnadoptable?: () => void;
		}>
	>();
	private readonly running = new Set<Entry<Output>>();
	private readonly actorExecuting = new Map<string, number>();
	private readonly adoptedHandles = new Set<string>();
	private lastExclusiveInvalidatedAt = -Infinity;
	private sequence = 0;
	private readonly hooks: LocalExecutionHooks<Output>;
	constructor(hooks: LocalExecutionHooks<Output>) {
		this.hooks = hooks;
	}
	private limits() {
		const settings = this.hooks.settings();
		return {
			maxEntries: settings.reuseEnabled === false ? 0 : positiveCount(settings.resourceCacheMaxEntries),
			maxBytes: settings.resourceCacheMaxBytes ?? speculativeConfig().runtime.resourceCacheMaxBytes,
		};
	}
	private atCapacity() {
		return (
			this.running.size >=
			(this.hooks.settings().maxConcurrentActions ?? speculativeConfig().runtime.maxConcurrentActions)
		);
	}
	private evictRunning(predicate: (entry: Entry<Output>) => boolean, limit = Infinity, allowReferenced = false): number {
		let evicted = 0;
		for (const entry of [...this.running]) {
			if (evicted >= limit) break;
			if (!entry.pins && !this.hasParentUsers(entry) && (allowReferenced || !entry.handles.size) && predicate(entry)) {
				entry.detached = false;
				entry.work.controller.abort();
				this.running.delete(entry);
				evicted++;
			}
		}
		return evicted;
	}
	private ensureCapacity(authoritative = false): boolean {
		while (this.atCapacity() && this.evictRunning((entry) => Boolean(entry.detached) && !entry.authoritative, 1)) {}
		if (authoritative) {
			while (this.atCapacity() && this.evictRunning((entry) => !entry.authoritative, 1, true)) {}
		}
		return !this.atCapacity();
	}
	private nextID() {
		return "run-" + ++this.sequence;
	}
	private disposeBranch(entry: Entry<Output>) {
		if (entry.disposed) return Promise.resolve();
		entry.disposed = true;
		return this.lifetime.release(candidateBranch(entry));
	}
	private effectiveParent(entry: Entry<Output>) {
		let base = entry.parent;
		while (base?.phase === "adopted") base = base.parent;
		return base;
	}
	private isCacheRetained(entry: Entry<Output>) {
		for (let cur: Entry<Output> | undefined = entry; cur; cur = this.effectiveParent(cur))
			if (!this.pool.isCached(cur)) return false;
		return true;
	}
	private dropFromPool(entry: Entry<Output>) {
		for (const key of entry.resultViews?.keys() ?? []) this.setView(entry, key);
		this.pool.delete(entry);
		if (entry.phase !== "adopted") {
			for (const child of this.pool.cached())
				if (!this.isCacheRetained(child)) this.evictFromPool(child);
		}
	}
	private remove(entry: Entry<Output>) {
		if (entry.phase === "removed") return;
		this.running.delete(entry);
		entry.phase = "removed";
		this.dropFromPool(entry);
		for (const id of entry.handles) {
			const handle = this.handles.get(id);
			handle?.detach?.();
			this.handles.delete(id);
		}
		entry.handles.clear();
		void this.disposeBranch(entry);
	}
	private releaseUnreferenced(entry: Entry<Output>) {
		if (entry.pins || entry.handles.size || this.hasParentUsers(entry)) return;
		if (entry.phase === "running") {
			if (entry.detached && !entry.unadoptable && !entry.joinAborted) return;
			if (this.running.has(entry)) entry.work.controller.abort();
			return;
		}
		if (entry.phase === "settled" && !this.isCacheRetained(entry)) {
			this.remove(entry);
		}
	}
	private evictFromPool(entry: Entry<Output>) {
		this.dropFromPool(entry);
		this.releaseUnreferenced(entry);
	}
	private hasParentUsers(entry: Entry<Output>) {
		return (
			entry.childPins > 0 || [...entry.handles].some((id) => (this.handles.get(id)?.parentUsers ?? 0) > 0)
		);
	}
	private trim() {
		for (const entry of this.pool.trim(
			this.limits(),
			(entry) => !entry.pins && entry.phase !== "running",
		))
			this.evictFromPool(entry);
	}
	private releaseView(resource?: ViewResource) {
		if (resource && --resource.references === 0) void this.lifetime.release(resource);
	}
	private setView(entry: Entry<Output>, key: string, view?: RetainedResultView<Output>) {
		const prior = entry.resultViews?.get(key);
		if (view?.resource) view.resource.references++;
		if (view) (entry.resultViews ??= new Map()).set(key, view);
		else entry.resultViews?.delete(key);
		entry.estimatedBytes += (view?.bytes ?? 0) - (prior?.bytes ?? 0);
		this.pool.indexView(entry, key, !!view);
		this.releaseView(prior?.resource);
	}
	private retainView(entry: Entry<Output>, key: ActionKey, view: Extract<ResultView<Output>, { ok: true }>) {
		if (!view.execution || view.reused) return;
		const limits = this.limits();
		if (!limits.maxEntries) return;
		const output = cloneSharedData(view.output);
		const bytes = estimateStructuredBytes(output) + Buffer.byteLength(key.key) + finiteValue(view.capturedBytes);
		let existingViewsBytes = 0;
		for (const item of entry.resultViews?.values() ?? []) existingViewsBytes += item.bytes;
		const baseBytes = entry.estimatedBytes - existingViewsBytes;
		if (baseBytes + bytes > limits.maxBytes) return;
		this.setView(entry, key.key);
		while (
			entry.resultViews?.size &&
			(entry.resultViews.size >= limits.maxEntries || entry.estimatedBytes + bytes > limits.maxBytes)
		)
			this.setView(entry, entry.resultViews.keys().next().value!);
		this.setView(entry, key.key, { ...view, execution: view.execution, output, bytes });
	}
	private borrow(exclude?: Entry<Output>) {
		const leases = new Set<Entry<Output>>();
		const session = this;
		return {
			lookup: function* (path?: string): Iterable<object> {
				if (!session.limits().maxEntries) return;
				for (const entry of [...session.pool.lookupInputs(path ? [path] : undefined), ...session.running]) {
					if (entry === exclude || entry.parent || entry.route.reuse !== "shared_result") continue;
					const source = candidateBranch(entry)?.inputSource ?? entry.inputSource;
					if (!source) continue;
					if (!leases.has(entry)) {
						entry.pins++;
						leases.add(entry);
					}
					yield source;
				}
				yield* session.captures;
			},
			release: () => {
				for (const entry of leases) {
					entry.pins--;
					this.releaseUnreferenced(entry);
				}
				leases.clear();
				this.trim();
			},
		};
	}
	private async view(
		entry: Entry<Output>,
		call: ExecutionCall,
		key: ActionKey,
		match: ActionKeyMatch,
		signal: AbortSignal,
	) {
		const branch = candidateBranch(entry)!;
		const inputs = this.borrow(entry);
		try {
			let mode: "cached" | "output" | "inputs" =
				branch.inputsOnly && match.kind === "exact" ? "inputs" : "cached";
			while (!signal.aborted) {
				const result = await resolveResultView(
					entry,
					key,
					mode === "inputs" ? { kind: "inputs", distance: match.distance } : match,
					{
						action: key,
						args: call.input,
						callID: call.id ?? key.hash,
						signal,
						inputs: inputs.lookup,
					},
					mode,
				);
				if (!result.ok) return result;
				const evidence =
					match.kind === "inputs" && branch.reconstructionScope === "current_action"
						? (result.compatibility ?? branch.compatibility)
						: branch.compatibility;
				if (!compatible(evidence, key)) {
					this.releaseView(result.resource);
					return { ok: false as const, cause: cause("compatibility", "execution_fingerprint_changed") };
				}
				const proof = await validateWorldBranch(
					result.validate ? { validate: result.validate } : branch,
					entry.route.reuse,
				);
				if (proof.status === "valid") return result;
				this.releaseView(result.resource);
				if (proof.status === "stale" && result.reused) {
					this.setView(entry, key.key);
					mode = "output";
				} else if (
					proof.status === "stale" &&
					mode !== "inputs" &&
					branch.reconstructionScope === "current_action" &&
					entry.route.reuse === "shared_result" &&
					(this.hooks.effect?.(key) ?? key.semantics?.effect) === "observation"
				)
					mode = "inputs";
				else return { ok: false as const, cause: proof.cause };
			}
			return { ok: false as const, cause: cause("control", "aborted") };
		} finally {
			inputs.release();
		}
	}
	private canKeepDetached(entry: Entry<Output>) {
		return (
			entry.phase === "running" &&
			!entry.parent &&
			this.limits().maxEntries > 0 &&
			!entry.unadoptable &&
			!entry.joinAborted &&
			!(entry.route.reuse === "exclusive_branch" && (entry.startedAt ?? Infinity) < this.lastExclusiveInvalidatedAt)
		);
	}
	private attach(handle: Handle<Output>, entry: Entry<Output>) {
		handle.entry = entry;
		if (handle.detached) {
			this.handles.delete(handle.id);
			if (!entry.handles.size && this.canKeepDetached(entry)) {
				entry.detached = true;
			} else {
				this.releaseUnreferenced(entry);
			}
			return;
		}
		entry.handles.add(handle.id);
	}
	private makeEntry(
		call: ExecutionCall,
		key: ActionKey | undefined,
		route: SpeculativeExecutionRoute,
		id = this.nextID(),
	): Entry<Output> {
		return {
			call,
			id,
			key,
			route,
			work: new CandidateExecution(route.reuse === "exclusive_branch" ? "exclusive" : "shared"),
			handles: new Set(),
			pins: 0,
			childPins: 0,
			estimatedBytes: 0,
			phase: "running",
			startedAt: performance.now(),
		};
	}
	private retain(entry: Entry<Output>, branch: WorldBranch<Output>, execution: TimelineInterval) {
		const limits = this.limits();
		entry.estimatedBytes = estimateStructuredBytes(branch.output) + inputIndexBytes(branch) + branch.capturedBytes;
		this.running.delete(entry);
		entry.phase = "settled";
		entry.work.succeed(branch, execution, execution.completedAt - execution.startedAt);
		if (
			limits.maxEntries <= 0 ||
			entry.estimatedBytes > limits.maxBytes ||
			(entry.key && this.hooks.cacheable?.(entry.call, entry.key) === false) ||
			(entry.route.reuse === "exclusive_branch" && entry.route.adoptable?.() === false)
		) {
			this.evictFromPool(entry);
			return;
		}
		this.pool.settle(entry, branch, entry.route.reuse === "shared_result");
		this.trim();
	}
	private async keepInputs(
		entry: Entry<Output>,
		branch: WorldBranch<Output>,
		timing: TimelineInterval,
		committed: boolean,
	) {
		const limits = this.limits();
		if (!limits.maxEntries || !limits.maxBytes || entry.parent) return;
		const inputs = await (
			committed ? branch.takeCommittedInputs?.(limits.maxBytes) : branch.takeReadInputs?.(limits.maxBytes)
		)?.catch(() => undefined);
		if (!inputs) return;
		const owner = this.makeEntry(entry.call, undefined, {
			...entry.route,
			backend: inputs.backend,
			isolation: "resource_snapshot",
			reuse: "shared_result",
		});
		owner.work.start(timing.startedAt);
		this.retain(owner, inputs, timing);
	}
	private recheckWrites(key: ActionKey, branch?: WorldBranch<Output>) {
		if ((this.hooks.effect?.(key) ?? key.semantics?.effect) === "observation") return;
		this.adoptedHandles.clear();
		const paths = (branch?.resources ?? key.resources).flatMap((value) =>
			key.resourceRoot || path.isAbsolute(value) ? [path.resolve(key.resourceRoot ?? "", value)] : [],
		);
		if (!paths.length) return;
		this.hooks.writes?.(paths);
		for (const entry of this.pool.cached()) {
			const revoked = candidateBranch(entry)?.invalidateInputs?.(paths);
			if (revoked?.length) this.pool.invalidateInputs(entry, revoked);
		}
	}
	private async run(entry: Entry<Output>, parent?: WorldBranch<Output>) {
		const { call, key, route, id, work } = entry;
		const started = performance.now();
		entry.startedAt = started;
		const inputs = this.borrow(entry);
		let branch: WorldBranch<Output> | undefined;
		try {
			work.start(started);
			this.hooks.event?.(call, id, route, "running", 0);
			const evaluation = await TimelineInterval.measure(
				() =>
					this.hooks.fork(
						call,
						key!,
						route,
						id,
						work.controller.signal,
						{
							inputs: !parent ? inputs.lookup : undefined,
							onInputSource: (source) => {
								entry.inputSource = source;
							},
							onPreparationStart: () => {
								entry.preparing = true;
								entry.executionReadyAt = undefined;
							},
							onExecutionReady: () => {
								entry.preparing = false;
								entry.executionReadyAt ??= performance.now();
							},
							onUnadoptable: (reason) => {
								entry.unadoptable ??= reason;
								entry.unadoptableAbort?.abort();
								if (entry.detached && !entry.pins && !entry.handles.size && !this.hasParentUsers(entry)) {
									entry.detached = false;
									entry.work.controller.abort();
									this.running.delete(entry);
								}
							},
							onActorWait: (watch) => {
								entry.actorWaitWatch = watch;
							},
						},
						parent,
					),
				(b) => b.computationDependencies ?? [],
				{ id, source: "speculation" },
			);
			branch = evaluation.output;
			work.controller.signal.throwIfAborted();
			if (branch.inputsOnly || this.hooks.reject?.(branch.output)) {
				await this.keepInputs(entry, branch, evaluation.computation, false);
				throw new Error("output_rejected");
			}
			if (route.reuse === "exclusive_branch") {
				await this.keepInputs(entry, branch, evaluation.computation, false);
				work.controller.signal.throwIfAborted();
			}
			this.retain(entry, branch, evaluation.computation);
			this.hooks.event?.(call, id, route, "succeeded", performance.now() - started, branch);
		} catch (error) {
			const failure = cause("execution", "candidate_failed", errorDetail(error));
			work.fail(failure, performance.now() - started);
			this.hooks.event?.(
				call,
				id,
				route,
				work.controller.signal.aborted ? "cancelled" : "failed",
				performance.now() - started,
				undefined,
				failure,
			);
			if (branch && !candidateBranch(entry)) await this.lifetime.release(branch);
			this.remove(entry);
		} finally {
			this.running.delete(entry);
			entry.inputSource = undefined;
			inputs.release();
		}
	}
	private async select(
		call: ExecutionCall,
		key: ActionKey,
		signal: AbortSignal,
		actor: boolean,
		parent?: Entry<Output>,
		handle?: Handle<Output>,
		exhausted?: Set<Entry<Output> | string>,
		skipped?: Set<Entry<Output>>,
		includeInputs = actor,
	) {
		if (!this.limits().maxEntries) return;
		const effect = this.hooks.effect?.(key) ?? key.semantics?.effect;
		for (const { entry, match } of this.pool.lookup(key, includeInputs)) {
			if (signal.aborted) return;
			if (skipped?.has(entry)) continue;
			const base = parent ? entry.parent : this.effectiveParent(entry);
			if (entry.phase === "adopted" && entry.route.reuse === "exclusive_branch") continue;
			if (base !== parent || (parent && match.kind === "inputs")) continue;
			if (match.kind === "inputs" && effect !== undefined && effect !== "observation") continue;
			const rebuild = match.kind === "inputs" && candidateBranch(entry)?.reconstructionScope === "current_action" &&
				!entry.resultViews?.has(key.key);
			if (rebuild && (exhausted?.has(entry) || exhausted?.has(entry.route.fingerprint))) continue;
			entry.pins++;
			let lease: ReturnType<typeof entry.work.acquire>;
			let resultView: Extract<ResultView<Output>, { ok: true }> | undefined;
			try {
				const authorization = await this.hooks.authorize(call, key, entry.route, signal, true);
				if (
					signal.aborted ||
					!authorization.ok ||
					!this.limits().maxEntries ||
					entry.phase === "removed" ||
					(entry.phase === "adopted" && entry.route.reuse === "exclusive_branch")
				) {
					if (!authorization.ok)
						this.hooks.rejection?.(call, {
							candidateID: entry.id,
							match,
							cause: cause("authorization", authorization.reason),
						});
					continue;
				}
				const rejectRunning = (rejectionCause: ReturnType<typeof cause>, evictSettled = false) => {
					entry.joinAborted = true;
					if (entry.phase === "running" && !this.hasParentUsers(entry)) entry.work.controller.abort();
					else if (evictSettled && entry.phase === "settled") this.evictFromPool(entry);
					skipped?.add(entry);
					this.hooks.rejection?.(call, { candidateID: entry.id, match, cause: rejectionCause });
				};
				if (actor) {
					if (entry.route.reuse === "exclusive_branch" && entry.route.adoptable?.() === false) {
						rejectRunning(cause("freshness", "process_taints_unaccepted"), true);
						continue;
					}
					lease = entry.work.acquire(this.nextID());
					if (!lease) continue;
				}
				const executionState = entry.work.execution;
				const exclusiveRunning =
					actor && entry.route.reuse === "exclusive_branch" && executionState.status === "running";
				if (exclusiveRunning && entry.unadoptable) {
					rejectRunning(cause("freshness", "process_provenance_indeterminate", entry.unadoptable));
					continue;
				}
				if (exclusiveRunning && entry.preparing && entry.executionReadyAt === undefined) {
					rejectRunning(cause("control", "preparation_incomplete"));
					continue;
				}
				const unadoptableController = exclusiveRunning
					? (entry.unadoptableAbort ??= new AbortController())
					: undefined;
				const waitSignal = unadoptableController
					? AbortSignal.any([signal, unadoptableController.signal])
					: signal;
				const stopActorWait = exclusiveRunning ? entry.actorWaitWatch?.(waitSignal) : undefined;
				let waiting: Awaited<ReturnType<typeof waitForCompletion<Awaited<typeof entry.work.completion>>>>;
				try {
					waiting = await waitForCompletion(entry.work.completion, waitSignal);
				} finally {
					stopActorWait?.();
				}
				if (!signal.aborted && unadoptableController?.signal.aborted) {
					rejectRunning(cause("freshness", "process_provenance_indeterminate", entry.unadoptable));
					continue;
				}
				if (waiting.status !== "completed" || waiting.value.status !== "succeeded" || signal.aborted)
					continue;
				const execution = waiting.value;
				// Timeout is a non-functional execution ceiling: a completed speculative run is soundly reusable
				// across differing timeout budgets only if it finished strictly within the actor's timeout ceiling.
				if (actor && call.tool === "bash") {
					const actorTimeoutSec = call.input.timeout;
					if (typeof actorTimeoutSec === "number" && Number.isFinite(actorTimeoutSec) && actorTimeoutSec > 0) {
						const elapsedMs = Math.max(0, execution.toolExecution.completedAt - execution.toolExecution.startedAt);
						if (elapsedMs >= actorTimeoutSec * 1000) {
							this.hooks.rejection?.(call, {
								candidateID: entry.id,
								match,
								cause: cause("compatibility", "timeout_budget_exceeded"),
							});
							continue;
						}
					}
				}
				const view = await this.view(entry, call, key, match, signal);
				if (!view.ok) {
					if (rebuild && view.cause.code === "input_budget_exhausted")
						exhausted?.add(view.snapshotScoped ? entry : entry.route.fingerprint);
					if (actor && match.kind === "exact" && entry.route.reuse === "exclusive_branch")
						this.evictFromPool(entry);
					if (actor || match.kind === "exact")
						this.hooks.rejection?.(call, { candidateID: entry.id, match, cause: view.cause });
					continue;
				}
				resultView = view;
				signal.throwIfAborted();
				let output = view.output;
				if (actor && entry.route.reuse === "exclusive_branch") {
					let commitFailed = false;
					await withRetainedFilesystemReadView(async () => {
						if (!view.validate) {
							try {
								const committed = await execution.output.commit();
								if (match.kind === "exact") output = committed;
							} catch (error) {
								this.evictFromPool(entry);
								if (isPoisonedEffectCommit(effectCommitFailure(error, "poisoned"))) throw error;
								commitFailed = true;
								return;
							}
						}
						lease!.adopt();
						entry.phase = "adopted";
						this.dropFromPool(entry);
						this.recheckWrites(key, execution.output);
						if (!entry.parent) {
							this.adoptedHandles.add(entry.id);
							for (const handleID of entry.handles) this.adoptedHandles.add(handleID);
						}
						await this.keepInputs(entry, execution.output, execution.toolExecution, true);
					});
					if (commitFailed) continue;
				} else {
					if (actor && !view.validate) {
						try {
							const committed = await execution.output.commit();
							if (match.kind === "exact") output = committed;
						} catch (error) {
							if (isPoisonedEffectCommit(effectCommitFailure(error, "poisoned"))) throw error;
							continue;
						}
					}
					if (handle) this.attach(handle, entry);
					if (this.pool.isCached(entry)) {
						try {
							this.retainView(entry, key, view);
						} catch {
							/* An opaque result cannot be retained. */
						}
						this.pool.recordHit(entry, this.limits());
					}
				}
				if (actor) await this.hooks.observed?.(call, key, execution.output).catch(() => {});
				return {
					output,
					served: true,
					reuseKind: view.execution ? ("inputs" as const) : match.kind,
					producerRunID: entry.id,
					toolExecution: view.execution ?? execution.toolExecution,
					reusedInterval: !view.execution || !!view.reused,
				};
			} finally {
				this.releaseView(resultView?.resource);
				lease?.release();
				entry.pins--;
				if (entry.phase === "adopted" && !this.pool.has(entry) && !entry.pins)
					void this.disposeBranch(entry);
				else this.releaseUnreferenced(entry);
				this.trim();
			}
		}
	}

	speculate(
		call: ExecutionCall,
		options: { after?: string; signal?: AbortSignal } = {},
	): SpeculativeRun<Output> {
		const authoritative = this.hooks.authoritative?.(call) === true;
		const id = this.nextID();
		const controller = new AbortController();
		const rawParent = options.after ? this.handles.get(options.after) : undefined;
		const adoptedLiveParent = Boolean(
			options.after && (!rawParent || rawParent.released) && this.adoptedHandles.has(options.after),
		);
		const parent = adoptedLiveParent ? undefined : rawParent;
		const handle: Handle<Output> = {
			id,
			controller,
			parentUsers: 0,
			hasParent: Boolean(parent),
			startedAt: performance.now(),
			released: false,
			completion: Promise.resolve({ status: "cancelled", reason: "closed" }),
		};
		if (
			this.lifetime.sealed ||
			this.controller.signal.aborted ||
			options.signal?.aborted ||
			(options.after && !adoptedLiveParent && (!parent || parent.released))
		)
			return {
				runID: id,
				completion: Promise.resolve({
					status: "rejected",
					reason: options.after ? "parent_unavailable" : "cancelled",
				}),
			};
		this.handles.set(id, handle);
		if (parent) parent.parentUsers++;
		const abort = () => this.release(id);
		options.signal?.addEventListener("abort", abort, { once: true });
		handle.detach = () => options.signal?.removeEventListener("abort", abort);
		const signal = AbortSignal.any([controller.signal, this.controller.signal]);
		const admission = Promise.withResolvers<void>();
		let waitingKey: string | undefined;
		let admissionRecord:
			| {
					readonly promise: Promise<void>;
					readonly abortUnadoptable?: () => void;
			  }
			| undefined;
		let pinned: Entry<Output> | undefined;
		const admitted = () => {
			admission.resolve();
			if (waitingKey === undefined || !admissionRecord) return;
			const waiters = this.admitting.get(waitingKey);
			waiters?.delete(admissionRecord);
			if (!waiters?.size) this.admitting.delete(waitingKey);
			waitingKey = undefined;
		};
		handle.completion = this.lifetime.track(
			(async (): Promise<RunCompletion<Output>> => {
				try {
					const key = await this.hooks.key(call, false);
					signal.throwIfAborted();
					if (!key) return { status: "rejected", reason: "action_not_keyable" };
					let base: Entry<Output> | undefined;
					if (parent) {
						if (!parent.settled && !this.ensureCapacity(authoritative))
							return { status: "rejected", reason: "concurrency_limit" };
						const ready = await waitForCompletion(parent.completion, signal);
						if (ready.status !== "completed" || ready.value.status !== "completed" || !parent.entry)
							return { status: "rejected", reason: "parent_unavailable" };
						base = parent.entry;
						while (base && (base.route.reuse === "shared_result" || base.phase === "adopted")) base = base.parent;
						if (base) {
							pinned = base;
							pinned.pins++;
							pinned.childPins++;
						}
					}
					if (!base) {
						const opening = this.capturing.get(key.key);
						if (opening) await waitForCompletion(opening, signal);
					}
					// Join any already-pooled candidate (including settled observation inputs) BEFORE registering
					// in `admitting`, so previews/predictions reuse cached snapshots without redundant forks or
					// stealing adoption credit from the original producer.
					const specEffect = this.hooks.effect?.(key) ?? key.semantics?.effect;
					const includeInputs = !base && specEffect === "observation";
					const seen = new Set(this.pool.lookup(key, includeInputs).map(({ entry }) => entry));
					if (seen.size) {
						const joined = await this.select(
							call, key, signal, false, base, handle, new Set(), undefined, includeInputs,
						);
						if (joined) return { status: "completed", ...joined };
						signal.throwIfAborted();
						if ([...seen].some((entry) => entry.joinAborted))
							return { status: "rejected", reason: "preparation_incomplete" };
						const failedExact = [...seen].find(
							(entry) =>
								entry.parent === base &&
								entry.key?.key === key.key &&
								entry.work.execution.status === "failed",
						);
						if (failedExact && failedExact.work.execution.status === "failed")
							return { status: "rejected", reason: failedExact.work.execution.cause.code };
					}
					if (!base) {
						waitingKey = key.key;
						admissionRecord = {
							promise: admission.promise,
							...(this.hooks.adoptable?.(call, key) === false
								? {
										abortUnadoptable: () => {
											if (!handle.parentUsers) controller.abort();
										},
									}
								: {}),
						};
						const waiting = this.admitting.get(key.key) ?? new Set();
						waiting.add(admissionRecord);
						this.admitting.set(key.key, waiting);
					}
					if (
						!this.ensureCapacity(authoritative) &&
						!this.pool.lookup(key, false).some(({ entry }) => entry.parent === base && !seen.has(entry))
					)
						return { status: "rejected", reason: "concurrency_limit" };
					const branch = base && candidateBranch(base);
					const route = await this.hooks.route(call, key, signal, branch);
					signal.throwIfAborted();
					if (!route || (base && (!branch?.checkpoint || route.reuse === "shared_result")))
						return { status: "rejected", reason: "execution_route_missing" };
					if (!base && route.reuse === "exclusive_branch" && (this.actorExecuting.get(key.key) ?? 0) > 0)
						return { status: "rejected", reason: "actor_executing" };
					const permission = await this.hooks.authorize(call, key, route, signal, false);
					signal.throwIfAborted();
					if (!permission.ok) return { status: "rejected", reason: permission.reason };
					signal.throwIfAborted();
					// An authorized duplicate may have finished during route preparation. Validate its sealed result.
					while (true) {
						const fresh = this.pool
							.lookup(key, false)
							.filter(
								({ entry }) =>
									entry.parent === base && !seen.has(entry) && entry.work.execution.status === "succeeded",
							);
						if (!fresh.length) break;
						for (const { entry } of fresh) seen.add(entry);
						const hit = await this.select(call, key, signal, false, base, handle);
						if (hit) return { status: "completed", ...hit };
						signal.throwIfAborted();
					}
					const existing = this.pool
						.lookup(key, false)
						.find(
							({ entry }) =>
								entry.parent === base &&
								entry.work.execution.status === "running" &&
								entry.route.fingerprint === route.fingerprint,
						)?.entry;
					let entry = existing;
					if (!entry) {
						if (!this.ensureCapacity(authoritative)) return { status: "rejected", reason: "concurrency_limit" };
						entry = this.makeEntry(call, key, route, id);
						entry.parent = base;
						if (authoritative) entry.authoritative = true;
						this.pool.insert(entry);
						this.running.add(entry);
						this.attach(handle, entry);
						this.lifetime.track(this.run(entry, branch));
					} else {
						if (authoritative) entry.authoritative = true;
						this.attach(handle, entry);
					}
					admitted();
					const ready = await waitForCompletion(entry.work.completion, signal);
					if (ready.status !== "completed") return { status: "cancelled", reason: "released" };
					const done = ready.value;
					signal.throwIfAborted();
					if (done.status !== "succeeded") return { status: "rejected", reason: done.cause.code };
					if (done.output.inputsOnly) return { status: "rejected", reason: "inputs_only" };
					return {
						status: "completed",
						output: done.output.output,
						toolExecution: done.toolExecution,
						served: !!existing,
						reuseKind: existing && "exact",
						producerRunID: entry.id,
					};
				} catch (error) {
					return {
						status: signal.aborted ? "cancelled" : "rejected",
						reason: signal.aborted ? "released" : errorDetail(error),
					};
				} finally {
					admitted();
					if (pinned) {
						pinned.childPins--;
						if (--pinned.pins === 0 && pinned.phase === "adopted" && !this.pool.has(pinned))
							await this.disposeBranch(pinned);
						else this.releaseUnreferenced(pinned);
					}
					handle.settled = true;
					if (!handle.entry || handle.released) this.release(id);
					if (parent && --parent.parentUsers === 0 && parent.released) this.release(parent.id);
				}
			})(),
		);
		return { runID: id, completion: handle.completion };
	}
	execute(call: ExecutionCall, options: { signal?: AbortSignal } = {}): Promise<ExecuteResult<Output>> {
		return this.lifetime.admit(async () => {
			const signal = options.signal
				? AbortSignal.any([options.signal, this.controller.signal])
				: this.controller.signal;
			signal.throwIfAborted();
			const key = await this.hooks.key(call, true);
			const exhausted = new Set<Entry<Output> | string>();
			const skipped = new Set<Entry<Output>>();
			while (key && this.limits().maxEntries) {
				signal.throwIfAborted();
				const seen = new Set(this.pool.lookup(key, false).map(({ entry }) => entry));
				const selected = await this.select(call, key, signal, true, undefined, undefined, exhausted, skipped);
				if (selected) return selected;
				const opening = this.capturing.get(key.key);
				const effect = this.hooks.effect?.(key) ?? key.semantics?.effect;
				const skipAdmission = effect === "unbounded";
				const admissions: Promise<void>[] = [];
				for (const item of [...(this.admitting.get(key.key) ?? [])]) {
					if (item.abortUnadoptable) item.abortUnadoptable();
					else if (!skipAdmission) admissions.push(item.promise);
				}
				if (opening) admissions.push(opening);
				if (admissions.length) {
					await waitForCompletion(Promise.all(admissions), signal);
					continue;
				}
				if (!this.pool.lookup(key, false).some(({ entry }) => !seen.has(entry) && !skipped.has(entry))) break;
			}
			signal.throwIfAborted();
			if (key) this.actorExecuting.set(key.key, (this.actorExecuting.get(key.key) ?? 0) + 1);
			const id = this.nextID();
			const started = performance.now();
			const ready = Promise.withResolvers<void>();
			if (key) this.capturing.set(key.key, ready.promise);
			let capture: AuthoritativeResultCapture<Output> | undefined;
			let pending: Entry<Output> | undefined;
			try {
				try {
					if (this.limits().maxEntries) {
						const candidate = await this.hooks.capture(call, key, signal).catch(() => undefined);
						if (candidate && exhausted.has(candidate.route.fingerprint)) {
							await Promise.resolve(candidate.dispose()).catch(() => {});
						} else {
							capture = candidate;
						}
					}
					if (key && capture && !capture.inputsOnly && capture.route.reuse === "shared_result") {
						pending = this.makeEntry(call, key, capture.route, id);
						pending.work.start(started);
						this.pool.insert(pending);
					}
				} finally {
					ready.resolve();
					if (key && this.capturing.get(key.key) === ready.promise) this.capturing.delete(key.key);
				}
				const inputs = this.borrow();
				if (capture?.inputSource) this.captures.add(capture.inputSource);
				const dependencies: TimelineDependency[] = [];
				try {
					const { output, computation } = await TimelineInterval.measure(
						() => this.hooks.native(call, key, signal, { inputs: inputs.lookup }, dependencies),
						() => [...dependencies, ...(capture?.computationDependencies ?? [])],
						{ id, source: "actor_result" },
					);
					if (key) this.recheckWrites(key);
					if (
						capture &&
						this.limits().maxEntries &&
						(capture.inputsOnly || capture.inputSource || !this.hooks.reject?.(output))
					) {
						try {
							const branch = await capture.seal(this.hooks.reject?.(output) ? undefined : output);
							const entry = pending ?? this.makeEntry(call, key, capture.route, id);
							if (entry.route.reuse === "exclusive_branch") {
								// The native call has already applied these effects.
								try {
									await this.keepInputs(entry, branch, computation, true);
								} finally {
									void this.lifetime.release(branch);
								}
							} else {
								entry.work.start(computation.startedAt);
								this.retain(entry, branch, computation);
							}
							pending = undefined;
						} catch {
							/* Optional capture cannot change the authoritative result. */
						}
					}
					if (key) await this.hooks.observed?.(call, key).catch(() => {});
					return { output, served: false, toolExecution: computation, producerRunID: id };
				} finally {
					if (pending) {
						pending.work.fail(cause("execution", "actor_result_unavailable"), performance.now() - started);
						this.remove(pending);
					}
					if (capture?.inputSource) this.captures.delete(capture.inputSource);
					await this.lifetime.release(capture);
					inputs.release();
				}
			} finally {
				if (key) {
					const remaining = (this.actorExecuting.get(key.key) ?? 1) - 1;
					if (remaining > 0) this.actorExecuting.set(key.key, remaining);
					else this.actorExecuting.delete(key.key);
				}
			}
		});
	}
	/** Release caller interest; with keepRunning, a running root entry finishes filling the cache until evicted or invalidated. */
	release(id: string, keepRunning = false): void {
		const handle = this.handles.get(id);
		if (!handle) return;
		handle.released = true;
		handle.detach?.();
		if (handle.parentUsers) return;
		const entry = handle.entry;
		if (!entry) {
			if (keepRunning && !handle.hasParent && this.limits().maxEntries > 0) {
				handle.detached = true;
				return;
			}
			this.handles.delete(id);
			handle.controller.abort();
			return;
		}
		this.handles.delete(id);
		if (!keepRunning) handle.controller.abort();
		entry.handles.delete(id);
		if (keepRunning && this.canKeepDetached(entry)) {
			entry.detached = true;
			return;
		}
		this.releaseUnreferenced(entry);
	}
	detach(id: string): void { this.release(id, true); }
	hasRunningExclusive(): boolean {
		for (const entry of this.running) if (!entry.parent && entry.route.reuse === "exclusive_branch") return true;
		return false;
	}
	hasCompleted(key: ActionKey): boolean {
		return this.pool.lookup(key, false).some(({ entry }) => entry.work.execution.status === "succeeded");
	}
	evictRun(id: string): void {
		this.release(id);
		this.evictRunning((entry) => entry.id === id, 1);
	}
	evictExclusiveBefore(timestampMs: number, detachedOnly = false): void {
		if (!detachedOnly) this.lastExclusiveInvalidatedAt = Math.max(this.lastExclusiveInvalidatedAt, timestampMs);
		for (const handle of [...this.handles.values()]) {
			if (!handle.entry && handle.detached && handle.startedAt < timestampMs) this.release(handle.id);
		}
		this.evictRunning(
			(entry) =>
				!entry.parent &&
				entry.route.reuse === "exclusive_branch" &&
				(entry.startedAt ?? Infinity) < timestampMs &&
				(!detachedOnly || Boolean(entry.detached)),
		);
	}
	snapshot(): SpeculativeCacheSnapshot {
		const hot = this.pool.hotEntries();
		const entries = this.pool.cached();
		const exclusive = entries.filter((entry) => entry.route.reuse === "exclusive_branch");
		return {
			cacheCapacity: this.limits().maxEntries,
			cacheByteCapacity: this.limits().maxBytes,
			cacheCold: entries.length - hot,
			cacheHot: hot,
			inFlightJobs: this.running.size,
			resultEntries: entries.length - exclusive.length,
			resultBytes: entries
				.filter((entry) => entry.route.reuse === "shared_result")
				.reduce((sum, entry) => sum + entry.estimatedBytes, 0),
			branchEntries: exclusive.length,
			branchBytes: exclusive.reduce((sum, entry) => sum + entry.estimatedBytes, 0),
			exclusiveCandidates: exclusive.length,
			sharedCandidates: entries.length - exclusive.length,
		};
	}
	async flush() {
		await this.lifetime.drain();
	}
	close() {
		this.controller.abort();
		for (const handle of [...this.handles.values()]) this.release(handle.id);
		for (const entry of this.running) entry.work.controller.abort();
		return this.lifetime.close(async () => {
			await this.lifetime.drain();
			for (const handle of [...this.handles.values()]) if (handle.entry) this.remove(handle.entry);
			for (const entry of this.pool.values()) this.remove(entry);
			this.handles.clear();
		});
	}
}
