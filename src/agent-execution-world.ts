import { filesystemModeType } from "./filesystem-evidence.ts";
import { serialize } from "node:v8";
import type { AgentTool } from "@earendil-works/pi-agent-core";
import { AsyncLocalStorage } from "node:async_hooks";
import type { BigIntStats } from "node:fs";
import fs from "node:fs/promises";
import path from "node:path";
import { PI_ACTION_SEMANTICS, type ActionKey, type ActionSemanticsRegistry } from "./action-semantics.ts";
import { DEFAULTS, speculativeConfig } from "./config-schema.ts";
import { captureContent, contentDigest, type ContentChunkPool, type FileContentVersion } from "./content-chunks.ts";
import type { ProvenanceCertificateStore } from "./reuse-store.ts";
import type {
	ExecutionResourceContext,
	ExecutionScope,
	ExecutionWorld,
	ToolInvocation,
	ToolSettlement,
	WorldBranch,
	WorldCheckpoint,
	WorldOutput,
	WorldResultCapture,
} from "./execution-world.ts";
import {
	effectCapabilitiesCover,
	effectCommitFailure,
	isPoisonedEffectCommit,
	RESOURCE_OBSERVATION_EFFECTS,
} from "./execution-world.ts";
import {
	cachedCapture,
	captureFileDigest,
	type FilesystemReadView,
	mapFilesystem,
	openFilesystemFile,
	sameFilesystemIdentity,
	settledFilesystemStat,
	withFilesystemReadView,
	withRetainedFilesystemReadView,
} from "./filesystem-evidence.ts";
import { containsFilesystemPath, relativeFilesystemPath, resourceBudgetError } from "./primitives.ts";
import {
	captureResourceVersion,
	collectResourceComputation,
	invalidateResourceInputs,
	releaseResourceVersion,
	ResourceInputSession,
	resourceProofBytes,
	ResourceReadView,
	validateResourceVersion,
	type ResourceInput,
	type ResourceInputPersistence,
	type ResourceObservation,
	type ResourceVersionToken,
	type ToolFilesystemOperations,
	type ToolFilesystemStat,
} from "./resource-version.ts";
import { LeaseScope } from "./runtime-lifecycle.ts";
import { cause } from "./settlement.ts";
import { TimelineInterval } from "./task-timing.ts";
const resourceOperationContext = new AsyncLocalStorage<
	| {
			readonly inputs?: (path?: string) => Iterable<object>;
			readonly maxBytes: () => number;
			readonly persistentInputs?: ResourceInputPersistence;
	  }
	| undefined
>();
/** Host tool call supplied to any OS sandbox or safe local substitute. */
export type SpeculativeToolExecutionContext = Parameters<
	NonNullable<WorldBranch<ToolSettlement>["reconstruct"]>
>[0] &
	ExecutionResourceContext & {
		readonly cwd: string;
		readonly tool: AgentTool;
		readonly toolName: string;
		readonly executionScope?: ExecutionScope;
		/** Optional immutable parent state for source-neutral multi-step execution. */
		readonly parentCheckpoint?: WorldCheckpoint;
	};
export type ActorToolExecutionContext = Omit<SpeculativeToolExecutionContext, "action"> & {
	readonly action?: ActionKey;
	readonly executionContext?: ToolInvocation;
};
export type AgentExecutionWorld = ExecutionWorld<
	SpeculativeToolExecutionContext,
	ToolSettlement,
	ActorToolExecutionContext
>;
export type SpeculativeAgentExecutionWorld = AgentExecutionWorld &
	Required<Pick<AgentExecutionWorld, "speculation">>;
/** Observe Actor reads; only explicitly bound operations may execute ahead over sealed resource data. */
export function createResourceSnapshotExecutionWorld(
	actionSemantics: ActionSemanticsRegistry = PI_ACTION_SEMANTICS,
	operations: {
		readonly maxBytes: () => number;
		readonly persistentInputs?: ResourceInputPersistence;
	} = { maxBytes: () => DEFAULTS.resourceCacheMaxBytes },
): AgentExecutionWorld {
	const persistence = operations.persistentInputs;
	const route = {
		capabilities: RESOURCE_OBSERVATION_EFFECTS.capabilities,
		fingerprint: () => "resource-version",
		diagnostics: () => ({
			state: "ready" as const,
			detail: "Bound file inputs and deterministic computations; unbound host results are not reusable",
		}),
	};
	return {
		id: "resource_version",
		observeOperations: ({ inputs, reuseEnabled }, execute) =>
			resourceOperationContext.run(
				reuseEnabled === false
					? undefined
					: {
							inputs,
							maxBytes: operations.maxBytes,
							persistentInputs: persistence,
						},
				execute,
			),
		scope: "fallback",
		isolation: "resource_snapshot",
		observation: {
			...route,
			inputsOnly: () => true,
			capture: async (context) => {
				const invocation =
					context.executionContext ?? (context.action?.executionContext as ToolInvocation | undefined);
				const session = persistence && new ResourceInputSession(persistence, operations.maxBytes());
				try {
					if (invocation?.captureInputs)
						return invocation.captureInputs(context.action, operations.maxBytes(), context.callID, session);
					const root = invocation?.filesystemRoot ?? context.cwd;
					const budget = operations.maxBytes();
					const version = session
						? await session.capture(undefined, root, actionSemantics, budget)
						: await captureResourceVersion(undefined, root, actionSemantics, budget);
					return resourceCapture(
						[version],
						context.action,
						actionSemantics,
						true,
						undefined,
						undefined,
						undefined,
						session,
					);
				} catch (error) {
					await session?.dispose();
					throw error;
				}
			},
		},
		speculation: {
			...route,
			fingerprint: (request) => {
				if (request.action && !readonlyResourceInvocation(request.action, actionSemantics))
					throw new Error("Resource execution requires an explicitly bound read-only operation");
				return route.fingerprint();
			},
			execute: async (context) => {
				const invocation = readonlyResourceInvocation(context.action, actionSemantics);
				const execute = invocation?.filesystem;
				if (!execute || context.parentCheckpoint)
					throw new Error("Resource execution context is not supported");
				await invocation.checkCaptureBudget?.(context);
				const session = persistence && new ResourceInputSession(persistence, operations.maxBytes());
				try {
					const evaluate = () =>
						evaluateResourceQuery(
							undefined,
							context,
							invocation?.filesystemRoot ?? context.cwd,
							(view) => execute(view, context),
							actionSemantics,
							operations.maxBytes(),
							true,
							undefined,
							undefined,
							session,
						);
					const query = await (session ? session.run(evaluate) : evaluate());
					if (!query) throw new Error("resource_snapshot_budget_exceeded");
					return resourceSnapshotBranch(
						{ output: query.output },
						query.versions,
						context.action,
						actionSemantics,
						query.inputSource,
						persistence,
					);
				} finally {
					await session?.dispose();
				}
			},
		},
	};
}
function readonlyResourceInvocation(
	action: ActionKey,
	semantics: ActionSemanticsRegistry,
): ToolInvocation | undefined {
	const invocation = action.executionContext as ToolInvocation | undefined;
	const definition = action.semantics ?? semantics.definition(action);
	return invocation?.filesystem &&
		definition?.effect === "observation" &&
		definition.resourceScope &&
		effectCapabilitiesCover(RESOURCE_OBSERVATION_EFFECTS.capabilities, definition.requirements)
		? invocation
		: undefined;
}
const resourceVersions = new WeakMap<object, () => readonly ResourceVersionToken[]>();
const inputBytes = (versions: readonly ResourceVersionToken[]) =>
	versions.reduce((bytes, token) => bytes + (token.view?.bytes ?? 0), 0);
export type BorrowedFileDigest = Omit<FileContentVersion, "content"> & {
	readonly content?: FileContentVersion["content"];
};
/** A native call borrows and publishes the same file-content records as filesystem tools. */
export class ResourceObjectInputs {
	private readonly reader: ReturnType<ResourceInputSession["fileContentReader"]>;
	private readonly session: ResourceInputSession;
	private readonly captured = new Map<string, ResourceInput>();
	private readonly seen = new Set<string>();
	private readonly persisted = new WeakSet<object>();
	private bytes = 0;
	hits = 0;
	private readonly root: string;
	private readonly workspace: string;
	private readonly signal: AbortSignal;
	private readonly lookup?: ExecutionResourceContext["inputs"];
	private readonly maxEntries: number;

	constructor(
		workspace: string,
		store: ProvenanceCertificateStore,
		signal: AbortSignal,
		lookup?: ExecutionResourceContext["inputs"],
		maxEntries = speculativeConfig().runtime.resourceCacheMaxEntries,
	) {
		this.workspace = workspace;
		this.signal = signal;
		this.lookup = lookup;
		this.maxEntries = maxEntries;
		this.root = path.parse(workspace).root;
		this.session = new ResourceInputSession(
			{ store, internalCache: true, limits: { maxOpenChunks: 0 } },
			speculativeConfig().runtime.resourceCacheMaxBytes,
		);
		this.reader = this.session.fileContentReader(this.root, signal);
	}
	private async *versions(target: string) {
		for (const source of this.lookup?.(target) ?? [])
			for (const token of resourceVersions.get(source)?.() ?? []) {
				const input = token.view?.snapshotInput(target);
				if (input && "content" in input) yield input;
			}
		yield* this.reader(target);
	}
	async borrow(
		target: string,
		stat: BigIntStats,
		destination: ContentChunkPool,
		view?: FilesystemReadView,
	): Promise<FileContentVersion | undefined> {
		return (await this.borrowInternal(target, stat, destination, view, false)) as FileContentVersion | undefined;
	}
	/** Verify persisted/shared digest without restoring immutable blocks when the caller only needs the digest. */
	async borrowDigest(
		target: string,
		stat: BigIntStats,
		destination: ContentChunkPool,
		view?: FilesystemReadView,
	): Promise<BorrowedFileDigest | undefined> {
		return this.borrowInternal(target, stat, destination, view, true);
	}
	private async borrowInternal(
		target: string,
		stat: BigIntStats,
		destination: ContentChunkPool,
		view: FilesystemReadView | undefined,
		digestOnly: boolean,
	): Promise<BorrowedFileDigest | undefined> {
		if (!stat.isFile() || !containsFilesystemPath(this.workspace, target)) return;
		let current = cachedCapture(stat, target);
		if (!current && !settledFilesystemStat(stat, Date.now(), target)) return;
		try {
			for await (const input of this.versions(target)) {
				const persisted = "manifest" in input;
				if (stat.size !== BigInt(persisted ? input.manifest.size : input.content.byteLength)) continue;
				const digest = persisted ? input.manifest.digest : contentDigest(input.content);
				current ??= await captureFileDigest(target, this.session.maxBytes, this.signal, true, view, stat);
				if (!sameFilesystemIdentity(stat, current.stat) || digest !== `sha256:${current.hash}`) continue;
				if (persisted && digestOnly) {
					const borrowed: BorrowedFileDigest = { ...current, shared: true, computation: input.computation };
					this.persisted.add(borrowed);
					return borrowed;
				}
				const { handle, binding, stat: opened } = await openFilesystemFile(target, true);
				try {
					if (!sameFilesystemIdentity(stat, opened)) return;
					const content = persisted
						? await destination.restore(input.manifest, undefined, this.signal)
						: await captureContent(destination, input.content);
					this.signal.throwIfAborted();
					if (!sameFilesystemIdentity(stat, await fs.lstat(target, { bigint: true }))) return;
					const borrowed: FileContentVersion = { ...current, shared: true, content, computation: input.computation };
					if (persisted) this.persisted.add(borrowed);
					return borrowed;
				} finally {
					try {
						await handle.close();
					} finally {
						await binding?.close();
					}
				}
			}
		} catch {
			this.signal.throwIfAborted();
		}
	}
	/** Only publish immutable inputs from the current workspace; each consumer validates its own read. */
	remember(target: string, file: Pick<BorrowedFileDigest, "content" | "computation" | "shared">) {
		if (this.seen.has(target) || !containsFilesystemPath(this.workspace, target)) return;
		const persisted = this.persisted.has(file);
		if (!persisted) {
			if (!file.content || this.captured.size >= this.maxEntries) return;
			if (file.content.byteLength > this.session.maxBytes - this.bytes) return;
		}
		this.seen.add(target);
		if (!persisted && file.content) {
			this.bytes += file.content.byteLength;
			this.captured.set(target, file.computation ? { content: file.content, computation: file.computation } : file.content);
		}
		if (file.shared) this.hits++;
		return true;
	}
	get remainingBytes() {
		return this.session.maxBytes - this.bytes;
	}
	get contents() {
		return this.session.contents;
	}
	async publish(readView?: FilesystemReadView) {
		if (!this.captured.size) return 0;
		return withFilesystemReadView(readView, async (view) => {
			await using owned = new LeaseScope();
			const entries = [...this.captured];
			const maxPartitions = Math.min(2, entries.length);
			const groups: (typeof entries)[] = [];
			const step = Math.max(1, Math.ceil(entries.length / maxPartitions));
			for (let index = 0; index < entries.length; index += step) groups.push(entries.slice(index, index + step));
			const captureGroup = async (
				group: typeof entries,
			): Promise<{ readonly token: ResourceVersionToken; readonly group: typeof entries }[]> => {
				if (!group.length) return [];
				try {
					const token = owned.adopt(
						await this.session.capture(
							undefined,
							this.root,
							PI_ACTION_SEMANTICS,
							this.session.maxBytes,
							new Map(group),
						),
						(item) => item.release(),
					);
					token.view?.seal();
					if (!(await validateResourceVersion([token], true, view)).expired) return [{ token, group }];
				} catch {
					this.signal.throwIfAborted();
				}
				if (group.length === 1) return [];
				const middle = Math.ceil(group.length / 2);
				return [
					...(await captureGroup(group.slice(0, middle))),
					...(await captureGroup(group.slice(middle))),
				];
			};
			const validated = (await mapFilesystem(groups, captureGroup, this.signal)).flat();
			if (!validated.length) return 0;
			const publishItem = async ({
				token,
				group,
			}: {
				readonly token: ResourceVersionToken;
				readonly group: typeof entries;
			}): Promise<number> => {
				if (await this.session.publish(token, this.signal, [], true)) return group.length;
				this.signal.throwIfAborted();
				if (group.length <= 1) return 0;
				const middle = Math.ceil(group.length / 2);
				const split = [
					...(await captureGroup(group.slice(0, middle))),
					...(await captureGroup(group.slice(middle))),
				];
				let count = 0;
				for (const sub of split) count += await publishItem(sub);
				return count;
			};
			return await this.session.configuration.store.withPublication(async () => {
				const counts = await mapFilesystem(validated, publishItem, this.signal);
				this.signal.throwIfAborted();
				return counts.reduce((sum, count) => sum + count, 0);
			});
		});
	}
	[Symbol.asyncDispose]() {
		this.captured.clear();
		this.seen.clear();
		return this.session.dispose();
	}
}
/** Whole queries and independent Actor inputs share proof composition; completed inputs survive consumer failure. */
export async function evaluateResourceQuery<Output>(
	inputs: readonly ResourceVersionToken[] | undefined,
	{
		signal,
		inputs: lookup,
		onInputSource: publish,
	}: ExecutionResourceContext & {
		readonly signal: AbortSignal;
	},
	root: string,
	execute: (view: ResourceReadView) => Promise<Output>,
	semantics: ActionSemanticsRegistry,
	maxBytes: number,
	retainMetadata = false,
	validation?: "prepared" | "output",
	transfer?: (versions: ResourceVersionToken[]) => boolean,
	session?: ResourceInputSession,
	acceptObservation?: (observation: ResourceObservation) => boolean,
) {
	signal.throwIfAborted();
	let sealed: ResourceVersionToken[] | undefined;
	const sealedLeases = new LeaseScope();
	const inputSource = publish && Object.freeze({});
	const discardSealed = () => TimelineInterval.outside(() => sealedLeases.dispose());
	try {
		const result = await withRetainedFilesystemReadView(() =>
			withFilesystemReadView(
				undefined,
				async (fsView) => {
				const queryLeases = new LeaseScope();
				const ownedLeases = new LeaseScope();
				const tempProofLeases = new LeaseScope();
				const recover = session?.reader(root, signal, (token) => {
					queryLeases.adopt(token, releaseResourceVersion);
				});
				const capture = () =>
					session
						? session.capture(undefined, root, semantics, maxBytes)
						: captureResourceVersion(undefined, root, semantics, maxBytes);
				const initial = inputs ? undefined : queryLeases.adopt(await capture(), releaseResourceVersion);
				initial?.view?.seal();
				const versions = inputs ?? [initial!];
				const version = versions[0]!;
				const view = version.view!;
				let missing: Promise<ResourceVersionToken> | undefined;
				let captured: ResourceVersionToken | undefined;
				// Keep the initiating view first: it owns the query's root resolution, even when another source answers first.
				const proofs = new Map<ResourceVersionToken, Map<string, ResourceObservation>>([[version, new Map()]]);
				// For output/speculative queries (which always perform full unmemoized validation before returning
				// or adopting), deduplicate already-validated and in-flight (manager, dependency, fingerprint) checks inside one query.
				const validatedObservations =
					validation !== "prepared"
						? new Map<ResourceVersionToken["manager"], Map<string, string>>()
						: undefined;
				const inflightValidations =
					validation !== "prepared"
						? new Map<
								ResourceVersionToken["manager"],
								Map<string, { fingerprint: string; promise: Promise<void> }>
							>()
						: undefined;
				const coveredBy = (owner: ResourceVersionToken | undefined, input: ResourceVersionToken): boolean => {
					if (
						!owner ||
						input.manager !== owner.manager ||
						input.root !== owner.root ||
						input.physicalRoot !== owner.physicalRoot ||
						input.epoch !== owner.epoch
					)
						return false;
					for (const [key, obs] of input.observations) {
						const existing = owner.observations.get(key);
						if (!existing || existing.fingerprint !== obs.fingerprint || existing.stamp !== obs.stamp)
							return false;
					}
					return true;
				};
				const observe = (
					token: ResourceVersionToken,
					dependencies: ReadonlySet<string> | undefined,
					commit = true,
				) => {
					// A step owns the observations of this read. The enclosing query also validates its other reads.
					const observations = new Map<string, ResourceObservation>();
					for (const key of dependencies ?? token.observations.keys()) {
						const entry = token.observations.get(key);
						if (!entry) throw new Error("resource_input_proof_missing");
						observations.set(key, entry);
					}
					if (commit) {
						const query = proofs.get(token);
						if (query) for (const [key, entry] of observations) query.set(key, entry);
						else proofs.set(token, new Map(observations));
					}
					return { ...token, observations, view: undefined };
				};
				const observeOwner = (
					tokens: readonly ResourceVersionToken[],
					dependencies: ReadonlySet<string> | undefined,
					commit = true,
				) =>
					dependencies
						? [observe(tokens[0]!, dependencies, commit)]
						: tokens.map((token) => observe(token, undefined, commit));
				try {
					return await collectResourceComputation(
						async () => {
							if (inputSource) {
								resourceVersions.set(
									inputSource,
									() => sealed ?? (captured ? [...versions, captured] : versions),
								);
								publish!(inputSource);
							}
							view.assertComplete(true);
							let output: Output;
							let completed = false;
							try {
								output = await view.evaluate(
									execute,
									(dependencies, commit) => observeOwner(versions, dependencies, commit),
									root,
									async function* (target, preparation, cold: boolean | "content" = true) {
										const owners = [
											versions,
											...[...(lookup?.(target) ?? [])].map(
												(source) => resourceVersions.get(source)?.() ?? [],
											),
										];
										for (const tokens of owners)
											for (const token of tokens)
												if (token.view)
													yield {
														view: token.view.readOnly(),
														observed: (dependencies, commit) =>
															dependencies
																? [observe(token, dependencies, commit)]
																: observeOwner(tokens, undefined, commit),
													};
										if (!cold && !preparation) return;
										for await (const token of recover?.(target, preparation, cold === "content") ?? [])
											if (token.view)
												yield {
													view: token.view.readOnly(),
													observed: (dependencies, commit) => [observe(token, dependencies, commit)],
												};
									},
									async () => {
										const token = await (missing ??= capture().then(
											(item) => (captured = ownedLeases.adopt(item, releaseResourceVersion)),
										));
										if (!token.view) throw resourceBudgetError("resource_snapshot_budget_exceeded", true);
										return {
											view: token.view,
											observed: (dependencies, commit) => [observe(token, dependencies, commit)],
										};
									},
									(items) =>
										items.map((input) => {
											if (coveredBy(captured, input)) {
												const query = proofs.get(captured!);
												if (query) for (const [key, entry] of input.observations) query.set(key, entry);
												else proofs.set(captured!, new Map(input.observations));
												return { ...captured!, observations: new Map(input.observations), view: undefined };
											}
											const proof = tempProofLeases.adopt(
												session ? session.retain(input) : input.manager.retain(input),
												releaseResourceVersion,
											);
											observe(proof, undefined);
											return proof;
										}),
									async (items) => {
										if (
											acceptObservation &&
											items.some((proof) =>
												[...proof.observations.values()].some(
													(observation) => !acceptObservation(observation),
												),
											)
										)
											throw new Error("resource_input_changed_in_transaction");
										if (!validatedObservations) {
											await validateResourceInputs(items, true, fsView);
											return;
										}
										const unvalidated: ResourceVersionToken[] = [];
										const waitFor = new Set<Promise<void>>();
										const seenInBatch = new Map<ResourceVersionToken["manager"], Map<string, string>>();
										let conflict = false;
										for (const proof of items) {
											let batchMap = seenInBatch.get(proof.manager);
											if (!batchMap) seenInBatch.set(proof.manager, (batchMap = new Map()));
											const cached = validatedObservations.get(proof.manager);
											const inflight = inflightValidations!.get(proof.manager);
											const isOwnCapture =
												Boolean(captured) &&
												proof.manager === captured!.manager &&
												proof.root === captured!.root &&
												proof.physicalRoot === captured!.physicalRoot &&
												proof.epoch === captured!.epoch;
											let filtered: Map<string, ResourceObservation> | undefined;
											for (const [depKey, obs] of proof.observations) {
												const prev = batchMap.get(depKey);
												if (prev !== undefined && prev !== obs.fingerprint) {
													conflict = true;
													break;
												}
												batchMap.set(depKey, obs.fingerprint);
												if (cached?.get(depKey) === obs.fingerprint) continue;
												if (isOwnCapture && captured!.observations.get(depKey)?.fingerprint === obs.fingerprint)
													continue;
												const pending = inflight?.get(depKey);
												if (pending && pending.fingerprint === obs.fingerprint) {
													waitFor.add(pending.promise);
													continue;
												}
												(filtered ??= new Map()).set(depKey, obs);
											}
											if (conflict) break;
											if (filtered?.size) unvalidated.push({ ...proof, observations: filtered });
										}
										if (conflict) {
											await validateResourceInputs(items, true, fsView);
											return;
										}
										if (unvalidated.length) {
											const run = validateResourceInputs(unvalidated, true, fsView).then(() => {
												for (const proof of unvalidated) {
													let cached = validatedObservations.get(proof.manager);
													if (!cached) validatedObservations.set(proof.manager, (cached = new Map()));
													for (const [depKey, obs] of proof.observations)
														cached.set(depKey, obs.fingerprint);
												}
											});
											const registered: Array<{
												map: Map<string, { fingerprint: string; promise: Promise<void> }>;
												key: string;
												entry: { fingerprint: string; promise: Promise<void> };
											}> = [];
											for (const proof of unvalidated) {
												let inflight = inflightValidations!.get(proof.manager);
												if (!inflight) inflightValidations!.set(proof.manager, (inflight = new Map()));
												for (const [depKey, obs] of proof.observations) {
													const entry = { fingerprint: obs.fingerprint, promise: run };
													inflight.set(depKey, entry);
													registered.push({ map: inflight, key: depKey, entry });
												}
											}
											waitFor.add(
												run.finally(() => {
													for (const { map, key, entry } of registered) {
														if (map.get(key) === entry) map.delete(key);
													}
												}),
											);
										}
										if (waitFor.size) await Promise.all(waitFor);
									},
									session?.memory,
								);
								completed = true;
							} finally {
								await TimelineInterval.outside(async () => {
									if (!completed && !transfer) return;
									try {
										let bytes = captured?.view?.bytes ?? 0;
										captured?.view?.seal();
										const owned = captured ? [captured] : [];
										const coalescedProofs: Array<
											ResourceVersionToken & { observations: Map<string, ResourceObservation> }
										> = [];
										for (const [token, observations] of proofs)
											if (observations.size && token !== captured) {
												const selected =
													observations.size === token.observations.size
														? token
														: { ...token, observations };
												if (!inputs && token === initial && coveredBy(captured, selected)) continue;
												if (!selected.view?.retained) {
													if (coveredBy(captured, selected)) continue;
													let target:
														| (ResourceVersionToken & {
																observations: Map<string, ResourceObservation>;
														  })
														| undefined;
													for (const candidate of coalescedProofs) {
														if (
															candidate.manager !== selected.manager ||
															candidate.root !== selected.root ||
															candidate.physicalRoot !== selected.physicalRoot ||
															candidate.epoch !== selected.epoch
														)
															continue;
														let conflicts = false;
														for (const [key, obs] of selected.observations) {
															const existing = candidate.observations.get(key);
															if (
																existing &&
																(existing.fingerprint !== obs.fingerprint ||
																	existing.stamp !== obs.stamp)
															) {
																conflicts = true;
																break;
															}
														}
														if (!conflicts) {
															target = candidate;
															break;
														}
													}
													if (!target) {
														target = { ...selected, observations: new Map(), view: undefined };
														coalescedProofs.push(target);
													}
													for (const [key, obs] of selected.observations) target.observations.set(key, obs);
													continue;
												}
												const metadataBytes = retainMetadata
													? Math.min(maxBytes - bytes, session?.remainingBytes ?? maxBytes)
													: undefined;
												const proof = ownedLeases.adopt(
													session
														? session.retain(selected, metadataBytes)
														: selected.manager.retain(selected, metadataBytes),
													releaseResourceVersion,
												);
												owned.push(proof);
												bytes += proof.view?.bytes ?? 0;
											}
										if (coalescedProofs.length) {
											const pins = [...new Set(coalescedProofs.map((item) => item.manager))].map((manager) =>
												manager.acquire(),
											);
											try {
												await tempProofLeases.dispose();
												for (const merged of coalescedProofs) {
													const proof = ownedLeases.adopt(
														session ? session.retain(merged) : merged.manager.retain(merged),
														releaseResourceVersion,
													);
													owned.push(proof);
												}
											} finally {
												await Promise.allSettled(pins.map((release) => release()));
											}
										} else {
											await tempProofLeases.dispose();
										}
										if (completed && validation === "output") await validateResourceInputs(owned, true, fsView);
										if (!transfer) signal.throwIfAborted();
										if (
											(!retainMetadata || resourceProofBytes(owned) + bytes <= maxBytes) &&
											(!session || session.bytes <= session.maxBytes)
										) {
											if (captured)
												await session?.publish(
													captured,
													signal,
													[...proofs].map(([token, observations]) => ({
														...token,
														observations,
													})),
												);
											if (!completed) {
												await fsView.verify();
												if (transfer!(owned)) {
													ownedLeases.move();
													sealed = owned;
												}
											} else {
												if (transfer && validation !== "prepared") signal.throwIfAborted();
												const moved = ownedLeases.move();
												if (inputSource) sealedLeases.defer(() => resourceVersions.delete(inputSource));
												sealedLeases.defer(() => moved.dispose());
												sealed = owned;
											}
										} else if (transfer) {
											if (completed && validation !== "prepared") signal.throwIfAborted();
											sealed = [];
										}
									} catch (error) {
										if (completed) throw error;
									}
								});
							}
							return sealed && { output, versions: sealed, inputSource };
						},
						(branch) => branch !== undefined,
					);
				} finally {
					await TimelineInterval.outside(async () => {
						if (inputSource && !sealed) resourceVersions.delete(inputSource);
						await tempProofLeases.dispose();
						await ownedLeases.dispose();
						await queryLeases.dispose();
					});
				}
			},
			discardSealed,
		));
		if (result && (!transfer || !result.versions.length || transfer(result.versions))) {
			sealedLeases.move();
		}
		return result;
	} finally {
		await discardSealed();
	}
}
/** Committed poststates enter the same read view and exact validation as captured inputs. */
export async function createCommittedResourceInputs(
	action: ActionKey,
	root: string,
	inputs: ReadonlyMap<string, ResourceInput>,
	maxBytes: number,
): Promise<
	WorldBranch<ToolSettlement> & {
		readonly inputsOnly: true;
	}
> {
	return withRetainedFilesystemReadView(async () => {
		const version = await captureResourceVersion(undefined, root, PI_ACTION_SEMANTICS, maxBytes, inputs);
		try {
			return resourceSnapshotBranch({ inputsOnly: true }, [version], action, PI_ACTION_SEMANTICS);
		} catch (error) {
			await version.release();
			throw error;
		}
	});
}
export function resourceSnapshotBranch<Outcome extends WorldOutput<ToolSettlement>>(
	outcome: Outcome,
	versions: readonly ResourceVersionToken[],
	action: ActionKey | undefined,
	semantics: ActionSemanticsRegistry,
	inputSource = Object.freeze({}),
	persistence?: ResourceInputPersistence,
) {
	for (const version of versions) version.view?.seal();
	if (
		outcome.inputsOnly &&
		!versions.some((token) => token.view?.resources.length || token.view?.hasPreparedInputs)
	)
		throw new Error("resource_inputs_empty");
	// Input revocation releases data, not the old result's immutable freshness evidence.
	const version = versions[0]!;
	const proofBytes = resourceProofBytes(versions);
	const executionFingerprint = action?.executionFingerprint;
	resourceVersions.set(inputSource, () => versions);
	let owned: readonly ResourceVersionToken[] | undefined = versions;
	const branch: Omit<WorldBranch<ToolSettlement>, "output" | "inputsOnly"> = {
		backend: "resource_version",
		inputSource,
		resources: Object.freeze([]),
		invalidateInputs: (paths) => {
			if (!owned) return [];
			const removed = invalidateResourceInputs(owned, paths);
			if (!removed.length) return removed;
			const remaining = new Set(
				owned.flatMap((token) => token.view?.resources.map((input) => input.path) ?? []),
			);
			return removed.filter((target) => !remaining.has(target));
		},
		inputResources: version.view && versions.flatMap((token) => token.view?.resources ?? []),
		reconstructionScope: "current_action",
		get capturedBytes() {
			return proofBytes + inputBytes(versions);
		},
		executionMetrics: Object.freeze({}),
		compatibility: Object.freeze(
			executionFingerprint === undefined
				? {
						status: "indeterminate",
						backend: "resource_version",
						code: "input_only_capture",
					}
				: {
						status: "compatible",
						backend: "resource_version",
						executionFingerprint,
					},
		),
		validate: async () => {
			const { expired, reason, changed, ...metrics } = await validateResourceInputs(owned);
			return expired
				? {
						status: "stale",
						cause: cause("freshness", reason ?? "resource_changed"),
						metrics,
						...(changed?.length && owned?.some((token) => token.view?.hasPreparedInputs)
							? { reconstruct: true as const }
							: {}),
					}
				: { status: "valid", metrics };
		},
		...(version.view
			? {
					reconstruct: async (
						request: Parameters<NonNullable<WorldBranch<ToolSettlement>["reconstruct"]>>[0],
					) => {
						request.signal.throwIfAborted();
						const invocation = readonlyResourceInvocation(request.action, semantics);
						const execute = invocation?.filesystem;
						const root =
							invocation?.filesystemRoot ??
							(request.action.executionFingerprint === executionFingerprint ? version.root : undefined);
						if (!owned || !execute || !root) return undefined;
						if (
							invocation.requiresCapturedContent &&
							!versions.some((token) => token.view?.hasPreparedInputs || token.view?.hasCapturedFileContent)
						)
							return undefined;
						await invocation.checkCaptureBudget?.(request);
						const maxBytes = Math.max(0, version.view!.remainingBytes - inputBytes(versions.slice(1)));
						const session =
							persistence && maxBytes > 0 ? new ResourceInputSession(persistence, maxBytes) : undefined;
						try {
							const evaluate = () =>
								evaluateResourceQuery(
									versions,
									request,
									root,
									(view) => execute(view, request),
									semantics,
									maxBytes,
									false,
									undefined,
									undefined,
									session,
								);
							const query = await (session ? session.run(evaluate) : evaluate());
							return (
								query &&
								Object.assign(
									resourceSnapshotBranch(
										{ output: query.output },
										query.versions,
										request.action,
										semantics,
										query.inputSource,
										persistence,
									),
									{ requiresQueryValidation: true as const },
								)
							);
						} finally {
							await session?.dispose();
						}
					},
				}
			: {}),
		commit: async () => {
			// Nothing was applied: an input-only branch can only be declined, never poison the Actor call.
			if (outcome.inputsOnly) throw effectCommitFailure(new Error("input_only_branch"), "recoverable");
			if (!owned) throw new Error("resource snapshot is disposed");
			return outcome.output;
		},
		dispose: () => {
			owned = undefined;
			resourceVersions.delete(inputSource);
			return versions.length === 1
				? version.release()
				: Promise.allSettled(versions.map(releaseResourceVersion)).then(() => {});
		},
	};
	return Object.assign(branch, outcome);
}
async function validateResourceInputs(
	tokens?: readonly ResourceVersionToken[],
	revokeUnknown = false,
	filesystem?: FilesystemReadView,
) {
	const result = await validateResourceVersion(tokens, false, filesystem);
	if (result.changed?.length || (result.expired && revokeUnknown))
		for (const token of tokens ?? [])
			for (const view of new Set([token.view, token.inputView?.deref()]))
				view?.invalidate(new Set(result.changed ?? token.observations.keys()));
	if (revokeUnknown && result.expired) throw new Error(result.reason ?? "resource_operation_stale");
	return result;
}
/** One transfer boundary for observed windows, native inputs and explicit Actor preparations. */
function resourceCapture(
	versions: ResourceVersionToken[],
	action: ActionKey | undefined,
	semantics: ActionSemanticsRegistry,
	inputsOnly = false,
	beforeSeal?: () => Promise<void>,
	close?: () => void,
	readInputs = () => versions,
	session?: ResourceInputSession,
	observedResult?: (output: ToolSettlement | undefined) => boolean,
): WorldResultCapture<ToolSettlement> {
	const inputSource = Object.freeze({});
	let phase: "open" | "sealing" | "disposed" = "open";
	resourceVersions.set(inputSource, readInputs);
	const dispose = async () => {
		phase = "disposed";
		if (resourceVersions.delete(inputSource)) close?.();
		await session?.dispose();
		await Promise.allSettled(versions.splice(0).map(releaseResourceVersion));
	};
	return {
		...(inputsOnly ? { inputsOnly: true as const } : {}),
		...(inputsOnly || observedResult ? { inputSource } : {}),
		dispose,
		seal: async (output) => {
			if (phase !== "open") throw new Error("resource_snapshot_capture_consumed");
			phase = "sealing";
			try {
				if (!inputsOnly && !observedResult && output === undefined)
					throw new Error("authoritative_result_missing");
				await beforeSeal?.();
				if (!resourceVersions.has(inputSource)) throw new Error("resource_snapshot_capture_disposed");
				for (const version of versions) version.view?.seal();
				for (const version of versions) await session?.publish(version, undefined, versions);
				if (!resourceVersions.has(inputSource)) throw new Error("resource_snapshot_capture_disposed");
				const branch = resourceSnapshotBranch(
					inputsOnly || (observedResult && !observedResult(output))
						? { inputsOnly: true }
						: { output: output! },
					[...versions],
					action,
					semantics,
					undefined,
					session?.configuration,
				);
				versions.length = 0;
				return branch;
			} finally {
				await dispose();
			}
		},
	};
}
/** Explicit callbacks share inputs; qualified deterministic observations may also retain their complete result. */
export function bindResourceOperation(
	execute: NonNullable<ToolInvocation["filesystem"]>,
	root: string,
	native?: NonNullable<ToolInvocation["authoritative"]>,
	completeObservation: boolean | "single_query" = false,
	checkCaptureBudget?: ToolInvocation["checkCaptureBudget"],
	requiresCapturedContent = false,
): Pick<
	ToolInvocation,
	"authoritative" | "captureInputs" | "filesystem" | "filesystemRoot" | "checkCaptureBudget" | "requiresCapturedContent"
> {
	type Capture = {
		maxBytes: number;
		inputs: Map<string, ResourceInput>;
		versions: ResourceVersionToken[];
		queries: Set<object>;
		session?: ResourceInputSession;
		phase: "available" | "observing" | "incomplete";
	};
	const active = new Map<string, Capture>();
	const bytes = (owned: Capture, inputs = true) =>
		resourceProofBytes(owned.versions) +
		inputBytes(owned.versions) +
		(inputs ? serialize([...owned.inputs]).byteLength : 0);
	return {
		filesystem: execute,
		filesystemRoot: root,
		checkCaptureBudget,
		...(requiresCapturedContent ? { requiresCapturedContent: true } : {}),
		captureInputs: (action, maxBytes, callID, session) => {
			if (active.has(callID) || !Number.isFinite(maxBytes) || maxBytes <= 0)
				throw new Error("resource_snapshot_budget_invalid");
			const owned: Capture = {
				phase: "available",
				maxBytes,
				inputs: new Map(),
				versions: [],
				queries: new Set(),
				session,
			};
			active.set(callID, owned);
			const output =
				completeObservation &&
				process.platform !== "win32" &&
				!!action &&
				PI_ACTION_SEMANTICS.effect(action) === "observation" &&
				effectCapabilitiesCover(
					RESOURCE_OBSERVATION_EFFECTS.capabilities,
					PI_ACTION_SEMANTICS.requirements(action)!,
				);
			return resourceCapture(
				owned.versions,
				action,
				PI_ACTION_SEMANTICS,
				!output,
				async () => {
					if (active.get(callID) === owned) active.delete(callID);
					// Infer entries only for directories this callback actually created.
					const names = new Map(
						[...owned.inputs]
							.filter(([, input]) => input && !(input instanceof Uint8Array) && !Object.keys(input).length)
							.map(([target]) => [target, [] as string[]]),
					);
					for (const target of owned.inputs.keys())
						names.get(path.dirname(target))?.push(path.basename(target));
					for (const [target, entries] of names) owned.inputs.set(target, { names: entries });
					if (owned.inputs.size) {
						const budget = Math.max(0, maxBytes - bytes(owned, false));
						owned.versions.push(
							await (session
								? session.capture(undefined, root, PI_ACTION_SEMANTICS, budget, owned.inputs)
								: captureResourceVersion(undefined, root, PI_ACTION_SEMANTICS, budget, owned.inputs)),
						);
					}
				},
				() => {
					if (active.get(callID) === owned) active.delete(callID);
					owned.inputs.clear();
					owned.queries.clear();
				},
				() => [
					...owned.versions,
					...[...owned.queries].flatMap((source) => resourceVersions.get(source)?.() ?? []),
				],
				session,
				output ? (result) => owned.phase !== "incomplete" && !!result && !result.isError : undefined,
			);
		},
		authoritative: async (request) => {
			const capture = active.get(request.callID);
			const owned = capture?.phase === "available" ? capture : undefined;
			const scope = resourceOperationContext.getStore();
			if (!owned && !scope && native) return native(request);
			if (owned) owned.phase = "observing";
			let observe = !!(owned || scope);
			const unproven = () => {
				if (owned) owned.phase = "incomplete";
				if (completeObservation === "single_query") observe = false;
			};
			const session =
				owned?.session ??
				(scope?.persistentInputs && new ResourceInputSession(scope.persistentInputs, scope.maxBytes()));
			const query = async <Value>(
				execute: (view: ResourceReadView) => Promise<Value>,
				signal = request.signal,
				validation: "prepared" | "output" = "prepared",
			) => {
				if (!observe) return;
				let source: object | undefined;
				const evaluate = () =>
					TimelineInterval.outside(() =>
						evaluateResourceQuery(
							undefined,
							{
								signal,
								inputs: scope?.inputs,
								onInputSource:
									owned &&
									((value) => {
										source = value;
										if (active.get(request.callID) === owned) owned.queries.add(value);
									}),
							},
							root,
							execute,
							PI_ACTION_SEMANTICS,
							owned ? Math.max(0, owned.maxBytes - bytes(owned)) : scope!.maxBytes(),
							true,
							validation,
							(versions) =>
								!!owned && active.get(request.callID) === owned && !!owned.versions.push(...versions),
							session,
						),
					);
				try {
					const result = await (session ? session.run(evaluate) : evaluate());
					if (!result?.versions.length) unproven();
					return result;
				} finally {
					if (source) owned?.queries.delete(source);
				}
			};
			const read = async <Value>(
				execute: (view: ResourceReadView) => Promise<Value>,
				native: () => Promise<Value>,
			) => {
				try {
					await checkCaptureBudget?.(request);
					const result = await query(execute, request.signal, "output");
					if (result) return result.output;
				} catch {
					/* Unproven inputs leave the native operation authoritative. */
				}
				unproven();
				request.signal.throwIfAborted();
				return native();
			};
			const retain = (target: string, input: ResourceInput | string) => {
				if (
					!owned ||
					active.get(request.callID) !== owned ||
					relativeFilesystemPath(root, target) === undefined
				)
					return;
				owned.inputs.delete(target);
				if (typeof input === "string" || input instanceof Uint8Array) {
					if (Buffer.byteLength(input) > owned.maxBytes) return;
					input = Buffer.from(input);
				}
				owned.inputs.set(target, input);
				if (bytes(owned) > owned.maxBytes) owned.inputs.delete(target);
			};
			let effectsStarted = false;
			const host: ToolFilesystemOperations = {
				readFile: (target, maxBytes) =>
					read(
						(view) => view.readFile(target, maxBytes),
						async () => {
							const content = await fs.readFile(target);
							retain(target, content);
							return content.subarray(0, maxBytes);
						},
					),
				access: (target, writable) => {
					if (writable) {
						unproven();
						return fs.access(target, fs.constants.R_OK | fs.constants.W_OK);
					}
					return read(
						(view) => view.access(target),
						() => fs.access(target, fs.constants.R_OK),
					);
				},
				exists: (target) =>
					read(
						(view) => view.exists(target),
						async () => {
							try {
								await fs.access(target);
								return true;
							} catch {
								return false;
							}
						},
					),
				stat: (target, fields, includeSize = true) =>
					read<ToolFilesystemStat>(
						(view) => view.stat(target, fields, includeSize),
						async () => {
							const info = await (fields === "entry" ? fs.lstat(target) : fs.stat(target));
							const kind = filesystemModeType(info.mode);
							const type = kind === "other" ? "special" : kind;
							return {
								isDirectory: () => info.isDirectory(),
								size: includeSize ? info.size : undefined,
								type,
								...(type === "symlink"
									? { link: await fs.readlink(target) }
									: { realPath: await fs.realpath(target) }),
							};
						},
					),
				readdir: (target) =>
					read(
						(view) => view.readdir(target),
						async () => {
							const names = await fs.readdir(target);
							retain(target, { names });
							return names;
						},
					),
				mkdir: async (target) => {
					effectsStarted = true;
					unproven();
					const created = await fs.mkdir(target, { recursive: true });
					if (created)
						for (
							let directory = target;
							relativeFilesystemPath(path.toNamespacedPath(created), path.toNamespacedPath(directory)) !==
							undefined;
							directory = path.dirname(directory)
						) {
							retain(directory, {});
							if (path.dirname(directory) === directory) break;
						}
				},
				writeFile: async (target, content) => {
					effectsStarted = true;
					unproven();
					await fs.writeFile(target, content, "utf-8");
					retain(target, content);
				},
				prepare: async (binding, key, build, consume, hint, signal = request.signal) => {
					let consumption: ReturnType<typeof consume> | undefined;
					const use: typeof consume = (value) => (consumption = (async () => consume(value))());
					try {
						await query((view) => view.prepare(binding, key, build, use, hint, signal), signal);
					} catch (error) {
						unproven();
						if (consumption)
							return consumption.catch(() => {
								throw error;
							});
					}
					if (consumption) return consumption;
					unproven();
					signal.throwIfAborted();
					const resource = await build(host, signal);
					try {
						return await consume(resource.value);
					} finally {
						await resource.dispose();
					}
				},
			};
			try {
				// An observation shares one input budget and publishes one proof for the whole call.
				if (completeObservation === "single_query" && (owned || scope))
					return await read(
						(view) => execute(view, request),
						() => native ? native(request) : execute(host, request),
					);
				return await (native && completeObservation
					? collectResourceComputation(() => execute(host, request))
					: execute(host, request));
			} catch (error) {
				// Only an explicitly supplied observation fallback may repeat an effect-free attempt.
				unproven();
				if (!native || completeObservation !== true || effectsStarted || isPoisonedEffectCommit(error)) throw error;
				request.signal.throwIfAborted();
				return await native(request);
			} finally {
				if (session !== owned?.session) await session?.dispose();
			}
		},
	};
}
