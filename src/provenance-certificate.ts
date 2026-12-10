import { deepFreeze } from "./primitives.ts";
import { projectProcessEnvironment, speculativeConfig } from "./config-schema.ts";
import {
	type ArtifactReference,
	type ChunkedContentManifest,
	parseContentManifest,
	validateArtifact,
} from "./content-chunks.ts";
import { FILESYSTEM_OBSERVATION_FIELDS, type FilesystemObservationField } from "./filesystem-evidence.ts";
import {
	cloneSharedData,
	digestObject,
	nonNegativeCount as finiteTimestamp,
	isRecord,
	isSafeCount,
	isSha256Digest,
	type Sha256Digest,
	sha256Digest,
	stableEqual,
	stableStringify,
} from "./primitives.ts";
import { normalizeTimelineComputation, type SerializedTimelineComputation } from "./task-timing.ts";
import type { WorkspaceDirectoryState, WorkspaceFileMutation } from "./workspace-sandbox.ts";
export { validateArtifact, type ArtifactReference } from "./content-chunks.ts";
export interface SemanticEnvironmentEntry {
	readonly name: string;
	readonly present: boolean;
	readonly valueDigest?: Sha256Digest;
}
export interface InheritedFileDescriptor {
	readonly fd: number;
	readonly type:
		"closed" | "regular" | "null" | "directory" | "pipe" | "socket" | "eventfd" | "tty" | "device" | "other";
	readonly flagsDigest: Sha256Digest;
	readonly endpointDigest?: Sha256Digest;
	readonly contentDigest?: Sha256Digest;
	readonly eof?: boolean;
}
/** Static identity known immediately before one actual exec, independent of its parent shell. */
export interface ExecPrototype {
	readonly executablePath: string;
	/** Kernel invocation path and task name, distinct from the canonical image and argv[0]. */
	readonly invocation?: readonly [path: string, comm: string];
	readonly executableDigest: Sha256Digest;
	/** Digest of exact argv bytes; raw arguments are deliberately not persisted. */
	readonly argvDigest: Sha256Digest;
	readonly logicalCwd: string;
	/** Complete semantic environment; values are stored only as digests. */
	readonly environment: readonly SemanticEnvironmentEntry[];
	readonly environmentComplete: true;
	readonly umask: number;
	readonly processContextDigest: Sha256Digest;
	readonly byteStreamContextDigest?: Sha256Digest;
	readonly silentStderrContextDigest?: Sha256Digest;
	readonly distinctObservedStderr?: true;
	readonly observedOutputStreams?: true;
	readonly silentStderr?: true;
	readonly streamMetadataObserved?: boolean;
	readonly environmentContract?: {
		readonly mode: "exact" | "allowlist" | "denylist" | "isolated";
		readonly keys: readonly string[];
	};
	readonly stdin: {
		readonly type: "closed" | "bytes";
		readonly digest?: Sha256Digest;
		readonly eof: boolean;
	};
	readonly fileDescriptorTableComplete: true;
	readonly inheritedFDs: readonly InheritedFileDescriptor[];
	readonly platformFingerprint: string;
}
/** How the producer established evidence; deliberately excluded from semantic process identity. */
export interface ProcessProducerProof {
	readonly observer: {
		readonly provider: string;
		readonly fingerprint: Sha256Digest;
	};
	readonly execution:
		| {
				readonly authority: "actor";
		  }
		| {
				readonly authority: "speculative";
				readonly confinement: {
					readonly provider: string;
					readonly fingerprint: Sha256Digest;
				};
		  };
}
export type DependencyRole = "input" | "executable" | "shared_object";
export type DynamicDependency =
	/** A non-blocking lock it took: another holder would have refused it. */
	| {
			readonly kind: "lock";
			readonly path: string;
			readonly exclusive: boolean;
	  }
	| {
			readonly kind: "file";
			readonly path: string;
			readonly role: DependencyRole;
			readonly contentDigest: Sha256Digest;
			readonly metadataDigest?: Sha256Digest;
			readonly aliases?: readonly string[];
	  }
	| {
			readonly kind: "directory";
			readonly path: string;
			/** Absent when the run only reached it (a lookup through it, chdir, realpath's readlink): its metadata alone. */
			readonly entriesDigest?: Sha256Digest;
			readonly metadataDigest?: Sha256Digest;
			/** Backend-private names omitted from both capture and validation. */
			readonly excludedEntries?: readonly string[];
	  }
	| {
			readonly kind: "absence";
			readonly path: string;
			/** Optional parent enumeration observed at lookup time. */
			readonly parentEntriesDigest?: Sha256Digest;
			readonly parentExcludedEntries?: readonly string[];
	  }
	| {
			readonly kind: "symlink";
			readonly path: string;
			readonly target: string;
			readonly targetDigest: Sha256Digest;
	  }
	| {
			/** Exact successful stat(2) result; content equality alone cannot prove this observation. */
			readonly kind: "metadata";
			readonly path: string;
			readonly followSymlinks: boolean;
			readonly digest: Sha256Digest;
			/** The fields a partial statx reported, in declaration order; absent means all of them. */
			readonly fields?: readonly FilesystemObservationField[];
	  };
export type ProvenanceTaint = (typeof import("./config-schema.ts").PROVENANCE_TAINTS)[number];
export interface DynamicDependencyCertificate {
	readonly complete: boolean;
	readonly dependencies: readonly DynamicDependency[];
	readonly taints: readonly ProvenanceTaint[];
}
/** Exact state on one side of a replayable workspace transition. */
export type WorkspaceEffectState =
	| {
			readonly kind: "absent";
	  }
	/** `modified` is the file's modification time in nanoseconds, which a replay restores. */
	| {
			readonly kind: "file";
			readonly data: ArtifactReference | ChunkedContentManifest;
			readonly mode: number;
			readonly modified?: string;
	  }
	| ({
			readonly kind: "directory";
	  } & WorkspaceDirectoryState);
export type OrderedEffectEvent =
	| {
			readonly sequence: number;
			readonly kind: "output";
			readonly fd: 1 | 2;
			readonly data: ArtifactReference;
	  }
	| ({
			readonly sequence: number;
			readonly kind: "workspace";
			readonly path: string;
			readonly before: WorkspaceEffectState;
			readonly after: WorkspaceEffectState;
	  } & WorkspaceFileMutation);
export type ExitOutcome =
	| {
			readonly kind: "code";
			readonly code: number;
	  }
	| {
			readonly kind: "signal";
			readonly signal: number;
			readonly coreDumped: boolean;
	  };
export const OUTPUT_STATUS_FLAG_MASK = 0o2000 | 0o4000;
export interface ProcessResultRecord {
	readonly exit: ExitOutcome;
	readonly replayProfile: "buffered_noninteractive";
	readonly streamMetadataObserved?: boolean;
	/** Final O_APPEND | O_NONBLOCK status flags applied to [stdout, stderr] when altered by execution. */
	readonly outputStatusFlags?: readonly [number, number];
	/** Producer process wall time; observational only and never used to authorize replay. */
	readonly observedProcessMs?: number;
	/** Original calculation graph; optional accounting metadata, never replay authority. */
	readonly computation?: SerializedTimelineComputation;
	/** Globally ordered output and filesystem effects. */
	readonly journal: readonly OrderedEffectEvent[];
}
/** Immutable completed-execution evidence indexed by WeakKey and validated into StrongKey. */
export interface ProcessProvenanceCertificate {
	readonly id: Sha256Digest;
	readonly weakKey: Sha256Digest;
	readonly strongKey: Sha256Digest;
	readonly prototype: ExecPrototype;
	readonly producer: ProcessProducerProof;
	readonly dependencyCertificate: DynamicDependencyCertificate;
	readonly result: ProcessResultRecord;
	readonly createdAt: number;
}
export interface ProcessPrototypeInput extends Omit<
	ExecPrototype,
	"argvDigest" | "environment" | "environmentComplete"
> {
	readonly argv: readonly string[] | Uint8Array;
	readonly environment: Readonly<Record<string, string | undefined>>;
}
export function createExecPrototype(input: ProcessPrototypeInput): ExecPrototype {
	const { argv, ...identity } = input;
	const argvDigest = sha256Digest(argv instanceof Uint8Array ? argv : stableStringify(argv));
	const policy = speculativeConfig().processReuse;
	const contract = input.environmentContract ?? {
		mode: policy.environmentMode,
		keys: policy.environmentKeys,
	};
	return normalizePrototype({
		...identity,
		argvDigest,
		environmentComplete: true,
		environmentContract: {
			mode: contract.mode,
			keys: [...contract.keys].sort(),
		},
		environment: Object.entries(
			projectProcessEnvironment(
				Object.fromEntries(
					Object.entries(input.environment).filter(
						(entry): entry is [string, string] => entry[1] !== undefined,
					),
				),
				{
					environmentMode: contract.mode,
					environmentKeys: contract.keys,
					isolatedEnvironment: policy.isolatedEnvironment,
				},
			),
		).map(([name, value]): SemanticEnvironmentEntry =>
			value === undefined
				? { name, present: false }
				: { name, present: true, valueDigest: sha256Digest(value) },
		),
	});
}
/** Project only a producer whose complete trace proved byte-only output and default SIGPIPE behavior. */
export function byteStreamPrototype(prototype: ExecPrototype): ExecPrototype | undefined {
	const context = prototype.byteStreamContextDigest;
	if (
		!context ||
		prototype.inheritedFDs.some(
			(descriptor) =>
				descriptor.fd > 2 || (descriptor.fd > 0 && !["pipe", "socket", "device"].includes(descriptor.type)),
		)
	)
		return;
	return normalizePrototype({
		...prototype,
		processContextDigest: context,
		silentStderrContextDigest: undefined,
		distinctObservedStderr: undefined,
		observedOutputStreams: undefined,
		silentStderr: undefined,
		streamMetadataObserved: false,
		// Every descriptor digest includes the entire context. Re-key stdin too;
		// its own type, flags and identity remain exact inside the projected context.
		inheritedFDs: prototype.inheritedFDs.map((descriptor) => ({
			...(descriptor.fd === 0 || descriptor.type === "device"
				? descriptor
				: { fd: descriptor.fd, type: "pipe" as const }),
			flagsDigest: sha256Digest(context + "\0" + descriptor.fd),
		})),
	});
}
/** Project a byte-only producer whose distinct observed stderr emitted zero bytes; matches any stderr routing. */
export function silentStderrPrototype(prototype: ExecPrototype): ExecPrototype | undefined {
	const context = prototype.silentStderrContextDigest;
	if (
		!context ||
		prototype.inheritedFDs.some(
			(descriptor) =>
				descriptor.fd > 2 || (descriptor.fd > 0 && !["pipe", "socket", "device"].includes(descriptor.type)),
		)
	)
		return;
	return normalizePrototype({
		...prototype,
		processContextDigest: context,
		byteStreamContextDigest: undefined,
		distinctObservedStderr: undefined,
		observedOutputStreams: undefined,
		streamMetadataObserved: false,
		silentStderr: true,
		inheritedFDs: prototype.inheritedFDs.map((descriptor) => ({
			...(descriptor.fd === 0 || (descriptor.fd === 1 && descriptor.type === "device")
				? descriptor
				: descriptor.fd === 2
					? { fd: 2, type: "null" as const }
					: { fd: descriptor.fd, type: "pipe" as const }),
			flagsDigest: sha256Digest(context + "\0" + descriptor.fd),
		})),
	});
}
export function processWeakKey(prototype: ExecPrototype): Sha256Digest {
	return digestObject({ prototype: normalizePrototype(prototype) });
}
export function dependencyPathsetKey(certificate: DynamicDependencyCertificate): Sha256Digest {
	if (normalizedDependencyCertificates.has(certificate)) {
		const cached = cachedPathsetKeys.get(certificate);
		if (cached) return cached;
	}
	const dependencies = normalizedDependencyCertificates.has(certificate)
		? certificate.dependencies
		: normalizeDependencies(certificate.dependencies);
	const key = digestObject(
		dependencies.map((dependency) => {
			const identity = { kind: dependency.kind, path: dependency.path };
			switch (dependency.kind) {
				case "file":
					return {
						...identity,
						role: dependency.role,
						metadata: dependency.metadataDigest !== undefined,
						...(dependency.aliases ? { aliases: dependency.aliases } : {}),
					};
				case "directory":
					return {
						...identity,
						metadata: dependency.metadataDigest !== undefined,
						excludedEntries: dependency.excludedEntries ?? [],
						...(dependency.entriesDigest === undefined ? { listed: false } : {}),
					};
				case "absence":
					return {
						...identity,
						captureParent: dependency.parentEntriesDigest !== undefined,
						parentExcludedEntries: dependency.parentExcludedEntries ?? [],
					};
				case "symlink":
					return identity;
				case "lock":
					return { ...identity, exclusive: dependency.exclusive };
				case "metadata":
					return {
						...identity,
						followSymlinks: dependency.followSymlinks,
						...(dependency.fields ? { fields: dependency.fields } : {}),
					};
			}
		}),
	);
	if (normalizedDependencyCertificates.has(certificate)) cachedPathsetKeys.set(certificate, key);
	return key;
}
export function processStrongKey(
	weakKey: Sha256Digest,
	certificate: DynamicDependencyCertificate,
): Sha256Digest {
	return digestObject({
		weakKey,
		dependencies: normalizeDependencies(certificate.dependencies),
	});
}
export type ProcessCertificateInput = Pick<
	ProcessProvenanceCertificate,
	"prototype" | "producer" | "dependencyCertificate" | "result"
> & {
	readonly createdAt?: number;
};
export function sealProcessCertificate(input: ProcessCertificateInput): ProcessProvenanceCertificate {
	if (normalizedCertificates.has(input)) return input as ProcessProvenanceCertificate;
	const prototype = normalizePrototype(input.prototype);
	const producer = normalizeProducerProof(input.producer);
	const evidence = input.dependencyCertificate;
	const dependencyCertificate: DynamicDependencyCertificate = deepFreeze({
		complete: evidence.complete === true,
		dependencies: normalizeDependencies(evidence.dependencies),
		taints: [...new Set(evidence.taints)].sort(),
	});
	normalizedDependencyCertificates.add(dependencyCertificate);
	const result = normalizeResult(input.result, prototype);
	// These records are already captured and validated; public key functions still normalize raw callers.
	const weakKey = digestObject({ prototype });
	const strongKey = digestObject({
		weakKey,
		dependencies: dependencyCertificate.dependencies,
	});
	const createdAt = finiteTimestamp(input.createdAt ?? Date.now());
	const body = {
		weakKey,
		strongKey,
		prototype,
		producer,
		dependencyCertificate,
		result,
		createdAt,
	};
	const sealed = deepFreeze({ ...body, id: certificateContentKey(body) });
	normalizedCertificates.add(sealed);
	return sealed;
}
export function parseProcessCertificate(value: unknown): ProcessProvenanceCertificate | undefined {
	if (!isRecord(value)) return undefined;
	if (normalizedCertificates.has(value)) return value as unknown as ProcessProvenanceCertificate;
	const candidate = value as Partial<ProcessProvenanceCertificate>;
	if (
		!isSha256Digest(candidate.id) ||
		!candidate.prototype ||
		!candidate.producer ||
		!candidate.dependencyCertificate ||
		!candidate.result
	)
		return undefined;
	try {
		const sealed = sealProcessCertificate(candidate as ProcessProvenanceCertificate);
		if (
			sealed.id !== candidate.id ||
			sealed.weakKey !== candidate.weakKey ||
			sealed.strongKey !== candidate.strongKey
		)
			return undefined;
		return sealed;
	} catch {
		return undefined;
	}
}
function certificateContentKey(certificate: Omit<ProcessProvenanceCertificate, "id">): Sha256Digest {
	const { createdAt: _createdAt, result, ...content } = certificate;
	// Observational timing must not split otherwise identical reusable results.
	const { observedProcessMs: _observedProcessMs, computation: _computation, ...semanticResult } = result;
	return digestObject({ ...content, result: semanticResult });
}
export function referencedArtifacts(
	certificate: Pick<ProcessCertificateInput, "result">,
): readonly ArtifactReference[] {
	const unique = new Map<Sha256Digest, ArtifactReference>();
	for (const event of certificate.result.journal) {
		if (event.kind === "output") unique.set(event.data.digest, event.data);
		else
			for (const state of [event.before, event.after]) {
				if (state.kind === "file")
					for (const reference of "chunks" in state.data ? state.data.chunks : [state.data])
						if (reference) unique.set(reference.digest, reference);
			}
	}
	return [...unique.values()];
}
export function certificateReplayable(
	certificate: Pick<ProcessCertificateInput, "prototype" | "dependencyCertificate" | "result">,
	acceptedTaints: readonly ProvenanceTaint[] = [],
): boolean {
	const stdinReplayable =
		certificate.prototype.stdin.type === "closed" ||
		(isSha256Digest(certificate.prototype.stdin.digest) && certificate.prototype.stdin.eof);
	const accepted = new Set(acceptedTaints);
	return (
		completedResult(certificate.result) &&
		certificate.prototype.inheritedFDs.every((descriptor) => descriptor.fd <= 2) &&
		certificate.dependencyCertificate.complete &&
		certificate.dependencyCertificate.taints.every((taint) => accepted.has(taint)) &&
		certificate.prototype.environmentComplete &&
		certificate.prototype.fileDescriptorTableComplete &&
		stdinReplayable
	);
}
// Only this module's owned, validated records may skip capture, never arbitrary frozen inputs.
const normalizedCertificates = new WeakSet<object>();
const normalizedDependencyCertificates = new WeakSet<DynamicDependencyCertificate>();
const cachedPathsetKeys = new WeakMap<DynamicDependencyCertificate, Sha256Digest>();
const normalizedPrototypes = new WeakSet<ExecPrototype>();
export function isNormalizedCertificate(value: unknown): value is ProcessProvenanceCertificate {
	return typeof value === "object" && value !== null && normalizedCertificates.has(value);
}
export function isNormalizedDependencyCertificate(value: DynamicDependencyCertificate): boolean {
	return normalizedDependencyCertificates.has(value);
}
const standardDescriptorFields = new Set<string>([
	"fd", "type", "flagsDigest", "endpointDigest", "contentDigest", "eof",
] satisfies (keyof InheritedFileDescriptor)[]);
function normalizePrototype(input: ExecPrototype): ExecPrototype {
	if (normalizedPrototypes.has(input)) return input;
	const {
		executablePath,
		executableDigest,
		argvDigest,
		logicalCwd,
		platformFingerprint,
		umask,
		processContextDigest,
		environmentComplete,
		fileDescriptorTableComplete,
		environment: rawEnvironment,
		inheritedFDs: rawDescriptors,
		stdin: rawStdin,
	} = input;
	const invocation = input.invocation ?? [
		executablePath,
		Buffer.from(executablePath.split("/").at(-1)!).subarray(0, 15).toString(),
	];
	if (
		!Array.isArray(invocation) ||
		invocation.length !== 2 ||
		invocation.some((value) => typeof value !== "string" || !value || value.includes("\0"))
	)
		throw new Error("invalid process invocation context");
	const stdin = cloneSharedData({ ...rawStdin });
	if (!environmentComplete) throw new Error("process prototype requires a complete environment");
	if (!fileDescriptorTableComplete) throw new Error("process prototype requires a complete descriptor table");
	if (
		!validLogicalPath(executablePath) ||
		!validLogicalPath(logicalCwd) ||
		typeof platformFingerprint !== "string" ||
		!platformFingerprint
	) {
		throw new Error("process prototype identity is incomplete");
	}
	if (!isSafeCount(umask, 0, 0o777)) throw new Error("process prototype umask is invalid");
	for (const digest of [executableDigest, argvDigest, processContextDigest]) {
		if (!isSha256Digest(digest)) throw new Error("process prototype contains an invalid digest");
	}
	const environmentNames = new Set<string>();
	const environment = [...rawEnvironment]
		.map((entry) => {
			const { name, present } = entry;
			const valueDigest = present ? entry.valueDigest : undefined;
			if (!name || name.includes("=") || name.includes("\0") || (present && !isSha256Digest(valueDigest))) {
				throw new Error("process prototype environment is incomplete");
			}
			if (environmentNames.has(name)) throw new Error(`duplicate semantic environment entry ${name}`);
			environmentNames.add(name);
			return present
				? { name, present: true as const, valueDigest: valueDigest! }
				: { name, present: false as const };
		})
		.sort((left, right) => (left.name < right.name ? -1 : left.name > right.name ? 1 : 0));
	const descriptors = new Set<number>();
	const inheritedFDs = rawDescriptors
		.map((source) => {
			if (
				!isSafeCount(source.fd, 0, 2) ||
				descriptors.has(source.fd) ||
				!Object.keys(source).every((field) => standardDescriptorFields.has(field))
			)
				throw new Error("inherited descriptor state is unsupported");
			for (const digest of [source.flagsDigest, source.endpointDigest, source.contentDigest])
				if (digest !== undefined && !isSha256Digest(digest)) throw new Error("invalid descriptor digest");
			if (!isSha256Digest(source.flagsDigest)) throw new Error("descriptor flags are missing");
			descriptors.add(source.fd);
			return cloneSharedData({ ...source });
		})
		.sort((left, right) => left.fd - right.fd);
	if (
		!rawStdin ||
		typeof stdin.eof !== "boolean" ||
		(stdin.type === "bytes" && !isSha256Digest(stdin.digest)) ||
		(stdin.digest !== undefined && !isSha256Digest(stdin.digest))
	) {
		throw new Error("process stdin identity is invalid");
	}
	if (input.byteStreamContextDigest !== undefined && !isSha256Digest(input.byteStreamContextDigest))
		throw new Error("invalid stream context");
	if (input.silentStderrContextDigest !== undefined && !isSha256Digest(input.silentStderrContextDigest))
		throw new Error("invalid silent-stderr context");
	if (input.distinctObservedStderr !== undefined && input.distinctObservedStderr !== true)
		throw new Error("invalid distinct stderr flag");
	if (input.observedOutputStreams !== undefined && input.observedOutputStreams !== true)
		throw new Error("invalid observed output streams flag");
	if (input.silentStderr !== undefined && input.silentStderr !== true)
		throw new Error("invalid silent-stderr flag");
	if (input.streamMetadataObserved !== undefined && typeof input.streamMetadataObserved !== "boolean")
		throw new Error("invalid stream observation");
	if (
		input.environmentContract &&
		(!["exact", "allowlist", "denylist", "isolated"].includes(input.environmentContract.mode) ||
			!Array.isArray(input.environmentContract.keys) ||
			input.environmentContract.keys.some((key) => typeof key !== "string"))
	)
		throw new Error("invalid environment contract");
	const prototype: ExecPrototype = deepFreeze({
		executablePath,
		invocation: [...invocation] as [string, string],
		executableDigest,
		argvDigest,
		logicalCwd,
		environment,
		environmentComplete: true,
		umask,
		processContextDigest,
		...(input.byteStreamContextDigest ? { byteStreamContextDigest: input.byteStreamContextDigest } : {}),
		...(input.silentStderrContextDigest ? { silentStderrContextDigest: input.silentStderrContextDigest } : {}),
		...(input.distinctObservedStderr === true ? { distinctObservedStderr: true as const } : {}),
		...(input.observedOutputStreams === true ? { observedOutputStreams: true as const } : {}),
		...(input.silentStderr === true ? { silentStderr: true as const } : {}),
		...(input.streamMetadataObserved === false ? { streamMetadataObserved: false } : {}),
		...(input.environmentContract
			? {
					environmentContract: {
						mode: input.environmentContract.mode,
						keys: [...input.environmentContract.keys],
					},
				}
			: {}),
		stdin,
		fileDescriptorTableComplete: true,
		inheritedFDs,
		platformFingerprint,
	});
	normalizedPrototypes.add(prototype);
	return prototype;
}
function normalizeProducerProof(proof: ProcessProducerProof): ProcessProducerProof {
	if (
		!proof ||
		!validProvider(proof.observer?.provider) ||
		!isSha256Digest(proof.observer?.fingerprint) ||
		(proof.execution?.authority !== "actor" && proof.execution?.authority !== "speculative")
	) {
		throw new Error("process producer proof is incomplete");
	}
	if (proof.execution.authority === "actor")
		return deepFreeze({
			observer: { ...proof.observer },
			execution: { authority: "actor" },
		});
	if (
		!validProvider(proof.execution.confinement?.provider) ||
		!isSha256Digest(proof.execution.confinement?.fingerprint)
	) {
		throw new Error("speculative process producer requires confinement proof");
	}
	return deepFreeze({
		observer: { ...proof.observer },
		execution: {
			authority: "speculative",
			confinement: { ...proof.execution.confinement },
		},
	});
}
function validProvider(value: unknown): value is string {
	return typeof value === "string" && value.length > 0 && !value.includes("\0");
}
function normalizeDependencies(dependencies: readonly DynamicDependency[]): DynamicDependency[] {
	const seen = new Map<string, DynamicDependency>();
	for (const source of dependencies) {
		const dependency = { ...source };
		if (dependency.kind === "directory" && Array.isArray(dependency.excludedEntries)) {
			dependency.excludedEntries = Object.freeze([...new Set(dependency.excludedEntries)].sort());
		}
		if (dependency.kind === "absence" && Array.isArray(dependency.parentExcludedEntries)) {
			dependency.parentExcludedEntries = Object.freeze([...new Set(dependency.parentExcludedEntries)].sort());
		}
		validateDependency(dependency);
		const identity = dynamicDependencyIdentity(dependency);
		const existing = seen.get(identity);
		if (existing !== undefined && !stableEqual(existing, dependency))
			throw new Error(`conflicting dependency evidence for ${identity}`);
		seen.set(identity, dependency);
	}
	return [...seen.keys()].sort().map((identity) => seen.get(identity)!);
}
export function dynamicDependencyIdentity(dependency: DynamicDependency): string {
	return dependency.kind === "metadata"
		? `${dependency.kind}:${dependency.followSymlinks ? "follow" : "nofollow"}:${dependency.fields ? `${dependency.fields.join(",")}:` : ""}${dependency.path}`
		: `${dependency.kind}:${dependency.path}`;
}
function validateDependency(dependency: DynamicDependency): void {
	if (!dependency || typeof dependency !== "object") throw new Error("invalid dynamic dependency");
	if (!validLogicalPath(dependency.path)) throw new Error("invalid dependency path");
	if (!validDependencyFields(dependency)) {
		const kind = dependency.kind === "absence" ? "negative" : dependency.kind;
		throw new Error(`invalid ${kind} dependency`);
	}
}
function validDependencyFields(dependency: DynamicDependency): boolean {
	switch (dependency.kind) {
		case "file":
			return (
				["input", "executable", "shared_object"].includes(dependency.role) &&
				isSha256Digest(dependency.contentDigest) &&
				optionalDigest(dependency.metadataDigest) &&
				(dependency.aliases === undefined || validAliases(dependency.aliases, dependency.path))
			);
		case "directory":
			return (
				(dependency.entriesDigest === undefined
					? dependency.metadataDigest !== undefined
					: isSha256Digest(dependency.entriesDigest)) &&
				optionalDigest(dependency.metadataDigest) &&
				validExcludedEntries(dependency.excludedEntries)
			);
		case "absence":
			return (
				optionalDigest(dependency.parentEntriesDigest) &&
				validExcludedEntries(dependency.parentExcludedEntries)
			);
		case "lock":
			return typeof dependency.exclusive === "boolean";
		case "symlink":
			return (
				!!dependency.target && !dependency.target.includes("\0") && isSha256Digest(dependency.targetDigest)
			);
		case "metadata":
			return (
				typeof dependency.followSymlinks === "boolean" &&
				isSha256Digest(dependency.digest) &&
				(dependency.fields === undefined ||
					(Array.isArray(dependency.fields) &&
						dependency.fields.length > 0 &&
						dependency.fields.join() ===
							FILESYSTEM_OBSERVATION_FIELDS.filter((field) => dependency.fields!.includes(field)).join()))
			);
		default:
			throw new Error("invalid dynamic dependency kind");
	}
}
function optionalDigest(value: Sha256Digest | undefined): boolean {
	return value === undefined || isSha256Digest(value);
}
function validExcludedEntries(entries: readonly string[] | undefined): boolean {
	return (
		entries === undefined ||
		(Array.isArray(entries) &&
			entries.every(
				(entry) =>
					typeof entry === "string" &&
					entry.length > 0 &&
					entry !== "." &&
					entry !== ".." &&
					!entry.includes("/") &&
					!entry.includes("\0"),
			))
	);
}
const resultFields = new Set<string>([
	"exit", "replayProfile", "streamMetadataObserved", "outputStatusFlags", "observedProcessMs", "computation", "journal",
] satisfies (keyof ProcessResultRecord)[]);
function completedResult(result: ProcessResultRecord): boolean {
	return !!result.exit && Object.keys(result).every((field) => resultFields.has(field));
}
function normalizeResult(result: ProcessResultRecord, prototype: ExecPrototype): ProcessResultRecord {
	const computation = normalizeTimelineComputation(result.computation);
	if (result.replayProfile !== "buffered_noninteractive") throw new Error("unsupported replay profile");
	if (!completedResult(result)) throw new Error("invalid completed process result");
	if (
		result.exit.kind === "code"
			? !isSafeCount(result.exit.code, 0, 255)
			: result.exit.kind !== "signal" ||
				!isSafeCount(result.exit.signal, 1, 64) ||
				typeof result.exit.coreDumped !== "boolean"
	)
		throw new Error("invalid process exit outcome");
	if (
		result.observedProcessMs !== undefined &&
		(!Number.isFinite(result.observedProcessMs) || result.observedProcessMs < 0)
	) {
		throw new Error("invalid observed process duration");
	}
	const journal = [...result.journal]
		.map((event) => ({ ...event }))
		.sort((left, right) => left.sequence - right.sequence);
	if (prototype.streamMetadataObserved === false && result.streamMetadataObserved !== false)
		throw new Error("stream projection lacks observed evidence");
	if (
		result.outputStatusFlags !== undefined &&
		(result.streamMetadataObserved === false ||
			!Array.isArray(result.outputStatusFlags) ||
			result.outputStatusFlags.length !== 2 ||
			result.outputStatusFlags.some(
				(flags) => !isSafeCount(flags, 0, OUTPUT_STATUS_FLAG_MASK) || (flags & ~OUTPUT_STATUS_FLAG_MASK) !== 0,
			))
	)
		throw new Error("invalid output status flags");
	if (prototype.silentStderr === true) {
		const hasOutput = journal.some((event) => event.kind === "output");
		const hasWorkspace = journal.some((event) => event.kind === "workspace");
		if (
			result.streamMetadataObserved !== false ||
			journal.some((event) => event.kind === "output" && event.fd === 2) ||
			(hasWorkspace && hasOutput)
		)
			throw new Error("silent-stderr projection lacks observed evidence");
	}
	const artifactSizes = new Map<Sha256Digest, number>();
	for (let index = 0; index < journal.length; index++) {
		const event = journal[index]!;
		if (!isSafeCount(event.sequence)) throw new Error("invalid effect sequence");
		if (index > 0 && event.sequence === journal[index - 1]!.sequence)
			throw new Error("duplicate effect sequence");
		if (event.kind === "output") validateArtifact(event.data, artifactSizes);
		else {
			if (!validLogicalPath(event.path)) throw new Error("invalid effect path");
			const before = normalizeWorkspaceEffectState(event.before, artifactSizes);
			const after = normalizeWorkspaceEffectState(event.after, artifactSizes);
			const anchor =
				event.object &&
				journal.find((candidate) => candidate.kind === "workspace" && candidate.path === event.object!.path);
			if (
				event.object &&
				(!validLogicalPath(event.object.path) ||
					typeof event.object.before !== "boolean" ||
					anchor?.kind !== "workspace" ||
					after.kind !== "file" ||
					anchor[event.object.before ? "before" : "after"].kind !== "file" ||
					(!event.object.before && anchor.object))
			)
				throw new Error("invalid file object anchor");
			const predecessor = event.object?.before && anchor?.kind === "workspace" ? anchor.before : before;
			if (
				event.operation !== undefined &&
				(event.operation !== "write_contents" ||
					predecessor.kind !== "file" ||
					after.kind !== "file" ||
					(!event.object && predecessor.mode !== after.mode))
			)
				throw new Error("invalid in-place file effect");
			for (const [aliases, state] of [
				[event.aliases, before],
				[event.afterAliases, after],
			] as const)
				if (aliases !== undefined && (state.kind !== "file" || !validAliases(aliases, event.path)))
					throw new Error("invalid effect alias set");
			if (!event.operation && !event.object && before.kind === after.kind && stableEqual(before, after))
				throw new Error("workspace effect does not change state");
			journal[index] = { ...event, before, after };
		}
	}
	return deepFreeze({
		replayProfile: result.replayProfile,
		...(typeof result.streamMetadataObserved === "boolean"
			? { streamMetadataObserved: result.streamMetadataObserved }
			: {}),
		...(result.outputStatusFlags
			? { outputStatusFlags: [result.outputStatusFlags[0], result.outputStatusFlags[1]] as const }
			: {}),
		...(result.observedProcessMs !== undefined ? { observedProcessMs: result.observedProcessMs } : {}),
		...(computation ? { computation } : {}),
		journal,
		exit: { ...result.exit },
	});
}
function normalizeWorkspaceEffectState(
	state: WorkspaceEffectState,
	artifactSizes: Map<Sha256Digest, number>,
): WorkspaceEffectState {
	if (state.kind === "absent") return { kind: "absent" };
	if (!isSafeCount(state.mode, 0, 0o777)) throw new Error("invalid workspace effect mode");
	if (state.kind === "file" && state.modified !== undefined && !/^(?:0|[1-9]\d{0,19})$/.test(state.modified))
		throw new Error("invalid workspace effect time");
	if (state.kind === "file") {
		if (state.data && "chunks" in state.data) {
			const data = parseContentManifest(state.data);
			for (const reference of data.chunks) if (reference) validateArtifact(reference, artifactSizes);
			return { ...state, data };
		}
		validateArtifact(state.data, artifactSizes);
		return { ...state, data: { ...state.data } };
	}
	if (!isSha256Digest(state.entriesDigest) || !isSafeCount(state.uid) || !isSafeCount(state.gid)) {
		throw new Error("invalid directory effect state");
	}
	return { ...state };
}
function validLogicalPath(value: string): boolean {
	return typeof value === "string" && value.startsWith("/") && !value.includes("\0");
}
function validAliases(aliases: readonly string[], target: string): boolean {
	return (
		Array.isArray(aliases) &&
		aliases.includes(target) &&
		aliases.every((name, index) => validLogicalPath(name) && (index === 0 || name > aliases[index - 1]!))
	);
}
