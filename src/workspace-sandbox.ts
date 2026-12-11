import { createHash, randomUUID } from "node:crypto";
import type { BigIntStats, Stats } from "node:fs";
import {
	chmodSync,
	closeSync,
	constants as fsConstants,
	fchmodSync,
	fstatSync,
	futimesSync,
	lstatSync,
	lutimesSync,
	mkdirSync,
	openSync,
	readFileSync,
	readlinkSync,
	unlinkSync,
	utimesSync,
	writeSync,
} from "node:fs";
import type { FileHandle } from "node:fs/promises";
import {
	access,
	chmod,
	link,
	lstat,
	mkdir,
	mkdtemp,
	open,
	readdir,
	realpath,
	rename,
	rm,
	rmdir,
	symlink,
	unlink,
	utimes,
	writeFile,
} from "node:fs/promises";
import path from "node:path";
import { PI_ACTION_SEMANTICS } from "./action-semantics.ts";
import type {
	ResourceObjectInputs,
	SpeculativeAgentExecutionWorld,
	SpeculativeToolExecutionContext,
} from "./agent-execution-world.ts";
import {
	createCommittedResourceInputs,
	evaluateResourceQuery,
	resourceSnapshotBranch,
} from "./agent-execution-world.ts";
import { currentSpeculativeConfiguration, speculativeConfig } from "./config-schema.ts";
import type { ContentChunkLimits, ContentVersion, FileContentVersion } from "./content-chunks.ts";
import {
	captureContent,
	captureFileContent,
	ChunkedContent,
	contentDigest,
	ContentChunkPool,
	contentMemory,
	ownContent,
	readContent,
	sameContent,
	writeContent,
} from "./content-chunks.ts";
import type {
	ToolInvocation,
	ToolSettlement,
	WorldBranch,
	WorldCheckpoint,
	WorldExecutionMetrics,
} from "./execution-world.ts";
import {
	EffectCommit,
	effectCommitFailure,
	isPoisonedEffectCommit,
	WORKSPACE_PATH_MUTATION_EFFECTS,
} from "./execution-world.ts";
import type { FilesystemObservationEvidence, FilesystemTypeEvidence } from "./filesystem-evidence.ts";
import {
	advanceFilesystemClock,
	assertNoSymlinkPath,
	cachedCapture,
	captureFilesystemEntry,
	fileIdentity,
	FILESYSTEM_OBSERVATION_FIELDS,
	FilesystemCaptureChangedError,
	filesystemEntryType,
	filesystemModeType,
	filesystemMetadataDigest,
	FilesystemReadView,
	mapFilesystem,
	openAnonymousFilesystemFile,
	openFilesystemReadView,
	pinFilesystemObject,
	pinFilesystemObjectSync,
	readFilesystemDirectory,
	rememberCapture,
	sameFilesystemIdentity,
	settledFilesystemStat,
	settleFilesystem,
	sharedWalk,
	FILESYSTEM_METADATA_FIELDS as SNAPSHOT_METADATA_FIELDS,
	withFilesystemReadView,
	withRetainedFilesystemReadView,
} from "./filesystem-evidence.ts";
import type { LinuxOverlayfsMount, LinuxOverlayfsOptions } from "./linux-overlayfs.ts";
import { LinuxOverlayfsCapabilityRegistry, mountLinuxOverlayfs } from "./linux-overlayfs.ts";
import type { Sha256Digest } from "./primitives.ts";
import {
	ignoreMissing,
	containsFilesystemPath,
	digestObject,
	errorMessage,
	estimateStructuredBytes,
	execHostFile,
	filesystemPathKey,
	hasErrorCode,
	isMissing,
	isSafeCount,
	relativeFilesystemPath,
	sha256Digest,
	slash,
	speculativeTempDir,
} from "./primitives.ts";
import { nativeFilesystem } from "./process-startup.mjs";
import type { DynamicDependency } from "./provenance-certificate.ts";
import type { ResourceChangeSet, ResourceInput } from "./resource-version.ts";
import {
	computeStepInView,
	ResourceInputSession,
	ResourceVersionManager,
	type ResourceVersionToken,
	type ToolFilesystemOperations,
} from "./resource-version.ts";
import { ProvenanceCertificateStore } from "./reuse-store.ts";
import { LeaseScope, RuntimeLifecycleLane, waitForCompletion } from "./runtime-lifecycle.ts";
import type { ResourceValidation } from "./settlement.ts";
interface WorkspaceEntryChange {
	readonly changeDigest: string;
	readonly changeTimeMs: number;
}
export interface WorkspaceDirectoryState {
	readonly entriesDigest: Sha256Digest;
	readonly mode: number;
	readonly uid: number;
	readonly gid: number;
}
export type WorkspaceTreeEntry = WorkspaceEntryChange &
	(
		| {
				readonly kind: "file";
				/** Owned byte source when an immutable lower entry is carried into a layered view. */
				readonly contentPath?: string;
				readonly digest: Sha256Digest;
				readonly metadataDigest: Sha256Digest;
				readonly mode: number;
				readonly size: number;
				readonly links: number;
				/** Snapshot-local object identity and its closed set of names. */
				readonly object?: string;
				readonly aliases?: readonly string[];
				readonly modified?: string;
				readonly ownership?: string;
		  }
		| ({
				readonly kind: "directory";
				/** Kernel prestate for observations made after this operation changed the directory's entries. */
				readonly observed?: FilesystemObservationEvidence;
				readonly metadataDigest: Sha256Digest;
		  } & WorkspaceDirectoryState)
		| {
				readonly kind: "symlink";
				readonly target: string;
				readonly targetDigest: Sha256Digest;
		  }
		| {
				readonly kind: "unsupported";
				readonly type: string;
		  }
	);
export type WorkspaceStructureEntry =
	| Omit<
			Extract<
				WorkspaceTreeEntry,
				{
					readonly kind: "file";
				}
			>,
			"digest"
	  >
	| Exclude<
			WorkspaceTreeEntry,
			{
				readonly kind: "file";
			}
	  >;
export interface WorkspaceStructureSnapshot {
	readonly root: string;
	readonly entries: ReadonlyMap<string, WorkspaceStructureEntry>;
	readonly complete: boolean;
}
const aliasIdentities = new WeakMap<readonly string[], Sha256Digest>();
/** A captured alias group is shared by its names; compare its immutable namespace once. */
export function workspaceAliasIdentity(aliases: readonly string[] | undefined): Sha256Digest | undefined {
	if (!aliases) return;
	const identity = aliasIdentities.get(aliases) ?? digestObject(aliases);
	if (Object.isFrozen(aliases)) aliasIdentities.set(aliases, identity);
	return identity;
}
/** A name refers to an object from either endpoint of the same workspace transaction. */
export interface WorkspaceFileMutation {
	readonly operation?: "write_contents";
	readonly object?: {
		readonly path: string;
		readonly before: boolean;
	};
	readonly aliases?: readonly string[];
	/** Closed names of the resulting object, independent of its predecessor's names. */
	readonly afterAliases?: readonly string[];
}
export function projectFileMutation(
	{ operation, object, aliases, afterAliases }: WorkspaceFileMutation,
	project = (name: string) => name,
): WorkspaceFileMutation {
	return Object.fromEntries(
		Object.entries({
			operation,
			object: object && { ...object, path: project(object.path) },
			aliases: aliases?.map(project),
			afterAliases: afterAliases?.map(project),
		}).filter(([, value]) => value !== undefined),
	);
}
/** Apply removals child first and creations parent first, preserving each caller's path order. */
export function orderWorkspaceChanges<Value>(
	values: readonly Value[],
	order: (value: Value) => {
		readonly change: {
			readonly kind?: "file" | "directory";
			readonly after?: unknown;
		};
		readonly depth: number;
		readonly key: string;
	},
): Value[] {
	if (values.length < 2) return [...values];
	return values
		.map((value) => {
			const { change, depth, key } = order(value);
			const removed = change.after === undefined;
			return {
				value,
				key,
				depth: removed ? -depth : depth,
				phase: change.kind === "directory" ? (removed ? 1 : 2) : removed ? 0 : 3,
			};
		})
		.sort(
			(left, right) =>
				left.phase - right.phase || left.depth - right.depth || left.key.localeCompare(right.key),
		)
		.map(({ value }) => value);
}
/** Exact regular-file transition captured around one workspace operation. */
export interface WorkspaceRegularDelta extends WorkspaceFileMutation {
	readonly relativePath: string;
	readonly before?: ContentVersion;
	readonly after?: ContentVersion;
	readonly beforeMode?: number;
	readonly afterMode?: number;
	readonly afterModified?: string;
	/** The identity that stands for the before bytes (see `settledIdentity`): an unchanged file proves its baseline by it. */
	readonly beforeIdentity?: string;
}
export type WorkspaceTransactionDelta =
	| {
			readonly complete: true;
			readonly changes: readonly WorkspaceRegularDelta[];
			readonly before: WorkspaceStructureSnapshot;
			readonly after: WorkspaceStructureSnapshot;
	  }
	| {
			readonly complete: false;
			readonly changes: readonly WorkspaceRegularDelta[];
			readonly reason: string;
			readonly before?: WorkspaceStructureSnapshot;
			readonly after?: WorkspaceStructureSnapshot;
	  };
/**
 * One mutation interval in a workspace. A driver may reject attribution when another interval
 * overlaps, but it must never alter or re-execute the operation itself.
 */
export interface WorkspaceTransactionCapture {
	/** Borrow a bounded copy of an active interval's original regular-file bytes. */
	readonly readBefore?: (relativePath: string, maxBytes: number) => Promise<Uint8Array | undefined>;
	/** An overlapped interval is attributed only by its writer's own account; without one it fails closed. */
	readonly finish: (
		ownership?: () => Promise<WorkspaceTransactionOwnership | undefined>,
	) => Promise<WorkspaceTransactionDelta>;
	/** `unchanged` is valid only when the operation never started mutating this workspace. */
	readonly abort: (unchanged?: true) => Promise<void>;
}
/** What one interval's writer did, from its own trace, in workspace-relative paths. */
export interface WorkspaceTransactionOwnership {
	readonly written: ReadonlySet<string>;
	/** Paths it read, stat'ed, probed or listed, each with the wall-clock milliseconds it last did. */
	readonly observed: ReadonlyMap<string, number>;
	/** Wall-clock milliseconds by which all its processes had exited. */
	readonly endedAt: number;
	/** Whether another writer touched any of these paths while this interval ran, up to `until`. */
	readonly interfered: (paths: ReadonlySet<string>, until: number) => Promise<boolean>;
}
/** Generic mutation journal installed by the concrete workspace implementation. */
export interface WorkspaceTransactionDriver {
	readonly begin: () => Promise<WorkspaceTransactionCapture>;
	/** Release driver-owned journal handles before the enclosing workspace is removed. */
	readonly dispose: () => Promise<void>;
}
/** Content-free structure view supplied by the concrete workspace storage driver. */
export interface WorkspaceStructureDriver {
	readonly capture: () => Promise<WorkspaceStructureSnapshot>;
	readonly retain?: (versions: FilesystemVersionSource) => () => void;
}
async function gitOutput(cwd: string, args: readonly string[]): Promise<string> {
	const { stdout } = await execHostFile("git", ["--no-optional-locks", "-C", cwd, ...args], {
		encoding: "utf8",
		windowsHide: true,
	});
	return stdout.trim();
}
/**
 * Keep learned patterns attached to the repository, even when runners reuse the
 * same checkout path for unrelated projects. Raw remotes never leave this scope.
 */
export async function resolvePatternWorkspaceIdentity(cwd: string): Promise<string> {
	const absoluteCwd = path.resolve(cwd);
	try {
		const layout = await gitOutput(absoluteCwd, [
			"rev-parse",
			"--path-format=absolute",
			"--show-toplevel",
			"--git-common-dir",
		]);
		const [root, commonDirectory] = layout.split(/\r?\n/u);
		if (!root || !commonDirectory) return absoluteCwd;
		let repository = commonDirectory;
		try {
			repository =
				(await gitOutput(absoluteCwd, ["config", "--get", "remote.origin.url"])) || commonDirectory;
		} catch {
			// Local repositories still have a stable common Git directory.
		}
		const relativeCwd = path.relative(root, absoluteCwd);
		const digest = createHash("sha256").update(repository).update("\0").update(relativeCwd).digest("hex");
		return path.join(path.parse(absoluteCwd).root, ".pi-pattern-repositories", digest);
	} catch {
		return absoluteCwd;
	}
}
export interface ExecutionPathProjectionOptions {
	readonly sourceRoot: string;
	readonly workspaceRoot: string;
}
/** Stable logical paths keep certificates independent of disposable worktree names. */
export class ExecutionPathProjection {
	readonly sourceRoot: string;
	readonly workspaceRoot: string;
	constructor(options: ExecutionPathProjectionOptions) {
		this.sourceRoot = path.resolve(options.sourceRoot);
		this.workspaceRoot = path.resolve(options.workspaceRoot);
	}
	toLogical(physicalPath: string): string {
		const physical = path.resolve(physicalPath);
		const relative = relativeFilesystemPath(this.workspaceRoot, physical);
		return relative === undefined ? slash(physical) : slash(path.join(this.sourceRoot, relative));
	}
	toPhysical(logicalPath: string): string | undefined {
		const logical = path.resolve(logicalPath);
		const relative = relativeFilesystemPath(this.sourceRoot, logical);
		if (relative === undefined) return logical;
		const physical = path.resolve(this.workspaceRoot, relative);
		return containsFilesystemPath(this.workspaceRoot, physical) ? physical : undefined;
	}
	isWorkspacePhysical(physicalPath: string): boolean {
		return containsFilesystemPath(this.workspaceRoot, physicalPath);
	}
}
type DirectoryDepth = "entries" | "subtree" | "bounded";
export type WorkspaceDirectoryReads = ReadonlyMap<string, DirectoryDepth>;
export interface WorkspaceSettledFileCache {
	readonly pool: ContentChunkPool;
	readonly maxFileBytes: number;
	get(
		target: string,
		stat: BigIntStats,
		resolvedPath: string | undefined,
		maxBytes: number,
	): FileContentVersion | undefined;
	set(target: string, file: FileContentVersion, takenAtMs: number): void;
}
export interface WorkspaceStructureCaptureOptions {
	readonly maxFiles?: number;
	readonly exclude?: readonly string[];
	readonly observeStat?: (relative: string, stat: BigIntStats, unchanged?: boolean) => void | Promise<void>;
	readonly visitEntry?: (relative: string, entry: FilesystemTypeEvidence) => boolean | Promise<boolean>;
	readonly directories?: ReadonlyMap<string, DirectoryDepth>;
	readonly view?: FilesystemReadView;
	readonly signal?: AbortSignal;
	readonly layered?: true;
	/** Proven internal hard-link counts per `dev:ino` object held by the sandbox substrate outside `root`. */
	readonly internalLinks?: () => Promise<ReadonlyMap<string, number>> | ReadonlyMap<string, number>;
	readonly content?: {
		readonly pool?: ContentChunkPool;
		readonly settledCache?: WorkspaceSettledFileCache;
		readonly maxFileBytes: number;
		readonly maxBytes: number;
		readonly required?: true;
	};
}
interface WorkspaceCapturedVersion {
	readonly captured: Awaited<ReturnType<typeof captureFilesystemEntry>>;
	readonly entry: WorkspaceStructureEntry;
}
export interface WorkspaceContentSnapshot {
	readonly snapshot: WorkspaceStructureSnapshot;
	readonly files: ReadonlyMap<string, FileContentVersion | undefined>;
}
interface WorkspaceCapturedVersions extends WorkspaceContentSnapshot {
	readonly entries: ReadonlyMap<string, WorkspaceCapturedVersion>;
}
/** A boundary retains original file versions; unchanged names share them across all later intervals. */
export async function captureWorkspaceContent(
	snapshot: WorkspaceStructureSnapshot,
	previous: WorkspaceContentSnapshot | undefined,
	read: (
		relative: string,
		entry: Extract<
			WorkspaceStructureEntry,
			{
				kind: "file";
			}
		>,
	) => Promise<FileContentVersion | undefined>,
	options: {
		readonly maxBytes: number;
		readonly memory?: true;
		readonly required?: true;
		readonly baseline?: WorkspaceStructureSnapshot;
		readonly baselineMemory?: (relative: string) => number;
		readonly maxFileBytes?: number;
		readonly signal?: AbortSignal;
	},
): Promise<WorkspaceContentSnapshot> {
	options.signal?.throwIfAborted();
	if (
		previous?.snapshot.entries === snapshot.entries &&
		(!options.required || [...previous.files.values()].every(Boolean))
	)
		return previous;
	const files = new Map<string, FileContentVersion | undefined>();
	let remaining = options.maxBytes;
	await mapFilesystem(
		[...snapshot.entries],
		async ([relative, entry]) => {
			options.signal?.throwIfAborted();
			if (entry.kind !== "file") return;
			if (
				!previous?.files.has(relative) &&
				options.baseline &&
				sameStructureEntry(entry, options.baseline.entries.get(relative), "change")
			) {
				remaining -= options.baselineMemory?.(relative) ?? 0;
				if (remaining < 0) throw new Error("workspace transaction after-state exceeds capture limit");
				return;
			}
			const reused = previous?.files.get(relative);
			const prior =
				reused && sameStructureEntry(entry, previous!.snapshot.entries.get(relative), "change")
					? reused
					: undefined;
			if (entry.size > (options.maxFileBytes ?? Infinity) || (!options.memory && entry.size > remaining)) {
				if (options.required) throw new Error("workspace transaction after-state exceeds capture limit");
				files.set(relative, undefined);
				return;
			}
			if (!options.memory) remaining -= entry.size;
			const content = prior ?? (await read(relative, entry));
			if (content && statChangeDigest(content.stat) !== entry.changeDigest)
				throw new Error(`workspace file version changed: ${relative}`);
			if (options.memory && content) {
				remaining -= contentMemory(content.content);
				if (remaining < 0) throw new Error("workspace transaction after-state exceeds capture limit");
			}
			files.set(relative, content);
		},
		options.signal,
	);
	return { snapshot, files };
}
export interface FilesystemVersionSource {
	readonly watch: (roots: readonly string[]) => void;
	readonly admit?: (
		objects: readonly {
			readonly dev: bigint;
			readonly ino: bigint;
			readonly path: string;
		}[],
	) => boolean;
	readonly version: () => bigint | undefined;
	readonly changes: (
		since: bigint,
		inputs: readonly {
			readonly dev: bigint;
			readonly ino: bigint;
		}[],
	) =>
		| {
				readonly version: bigint;
				readonly objects: ReadonlySet<string>;
				readonly unstable?: ReadonlySet<string>;
		  }
		| undefined;
}
/** Capture inode and directory semantics without reading regular-file contents. */
export async function captureWorkspaceStructure(
	root: string,
	options: WorkspaceStructureCaptureOptions = {},
): Promise<WorkspaceStructureSnapshot> {
	return new WorkspaceStructureCapture(root, options).capture();
}
export type WorkspaceRetryPlan =
	| { readonly kind: "unrecoverable" }
	| { readonly kind: "full" }
	| { readonly kind: "directories"; readonly directories: WorkspaceDirectoryReads };
export class UnprovenWorkspaceRead extends Error {
	readonly plan: WorkspaceRetryPlan;
	constructor(message: string, plan: WorkspaceRetryPlan = { kind: "unrecoverable" }) {
		super(message);
		this.plan = plan;
	}
}

class WorkspaceSizeLimit extends Error {
	readonly paths: string[] = [];
	constructor(entries?: ReadonlyMap<string, WorkspaceCapturedVersion>, maxBytes = 0) {
		super("workspace snapshot exceeds configured limits");
		if (!entries) return;
		const seen = new Set<string>();
		let remaining = BigInt(maxBytes);
		const files = [...entries].filter(([, { captured }]) => captured.info.isFile())
			.sort((a, b) => Number(b[1].captured.info.size - a[1].captured.info.size));
		for (const [name, { captured: { info } }] of files) {
			const id = `${info.dev}:${info.ino}`;
			if (seen.has(id)) continue;
			seen.add(id);
			this.paths.push(name);
			if ((remaining -= info.size) < 0n) return;
		}
		this.paths.length = 0;
	}

	async exceeds(root: string, maxBytes: number, excludes: readonly string[]) {
		if (!this.paths.length || this.paths.some((file) => file.split(path.sep).some((part) => excludes.includes(part)))) return false;
		const names = new Set(this.paths);
		for (const name of this.paths) for (const parent of workspaceAncestors(name)) names.add(parent);
		return withFilesystemReadView(undefined, async (view) => {
			const sample = () => mapFilesystem([...names], (name) => view.stat(path.join(root, name), false));
			const first = await sample();
			const second = await sample();
			const files = new Set(this.paths);
			const objects = new Set<string>();
			let size = 0n;
			let i = 0;
			for (const name of names) {
				const stat = first[i]!;
				if (!sameFilesystemIdentity(stat, second[i++]!)) return false;
				if (!files.has(name)) {
					if (!stat.isDirectory()) return false;
					continue;
				}
				if (!stat.isFile()) return false;
				const id = `${stat.dev}:${stat.ino}`;
				if (!objects.has(id)) size += stat.size;
				objects.add(id);
			}
			return size > BigInt(maxBytes);
		}).catch(() => false);
	}
}

/** Original observations survive only while the kernel proves their objects and names unchanged. */
export class WorkspaceStructureCapture {
	private retained?: WorkspaceCapturedVersions & {
		readonly version: bigint;
		readonly objects: readonly {
			readonly dev: bigint;
			readonly ino: bigint;
		}[];
	};
	private readonly root: string;
	private readonly options: WorkspaceStructureCaptureOptions;
	private readonly versions?: FilesystemVersionSource;
	constructor(
		root: string,
		options: WorkspaceStructureCaptureOptions = {},
		versions?: FilesystemVersionSource,
	) {
		this.root = root;
		this.options = options;
		this.versions = versions;
	}
	clear(): void {
		this.retained = undefined;
	}
	async capture(
		observeStat?: WorkspaceStructureCaptureOptions["observeStat"],
	): Promise<WorkspaceStructureSnapshot> {
		return (await this.captureVersions(observeStat)).snapshot;
	}
	/** Each boundary borrows the original entries and content versions; a later capture replaces only changed entries. */
	async captureVersions(
		observeStat?: WorkspaceStructureCaptureOptions["observeStat"],
		inputs?: ResourceObjectInputs,
	): Promise<WorkspaceCapturedVersions> {
		const options = this.options;
		const absoluteRoot = path.resolve(this.root);
		const retained = this.retained;
		const since = retained?.version ?? this.versions?.version();
		const changes = since === undefined ? undefined : this.versions?.changes(since, retained?.objects ?? []);
		const version = changes?.version;
		const objects = changes?.objects;
		const previous = changes ? retained?.entries : undefined;
		if (retained && objects && !objects.size) {
			this.retained = { ...retained, version: changes!.version };
			if (observeStat)
				await mapFilesystem([...retained.entries], async ([relative, { captured }]) =>
					observeStat(relative, captured.info, true),
				);
			return retained;
		}
		return withFilesystemReadView(options.view, async (view) => {
		const capturedEntries = new Map<string, WorkspaceCapturedVersion>();
		const admission: {
			dev: bigint;
			ino: bigint;
			path: string;
		}[] = [];
		const entries = new Map<string, WorkspaceStructureEntry>();
		const excludes = new Set(options.exclude ?? speculativeConfig().filesystem.excludes);
		const maxFiles = options.maxFiles ?? speculativeConfig().filesystem.maxTreeEntries;
		const required = options.content?.required && options.content;
		let remainingBytes = required ? required.maxBytes : 0;
		const seenFileInodes = required ? new Set<string>() : undefined;
		const pending = [{ relative: "", replaced: false, subtree: false }];
		let files = 0;
		let complete = !this.versions || changes !== undefined;
		for (let cursor = 0; cursor < pending.length;) {
			options.signal?.throwIfAborted();
			const batch = pending.slice(cursor, cursor + speculativeConfig().filesystem.concurrency);
			cursor += batch.length;
			const captured = await mapFilesystem(
				batch,
				async ({ relative, replaced, subtree }) => {
					options.signal?.throwIfAborted();
					subtree ||= options.directories?.get(relative) === "subtree";
					const prior = previous?.get(relative);
					const reused =
						prior && !replaced && !objects!.has(`${prior.captured.info.dev}:${prior.captured.info.ino}`);
					const captured = reused
						? prior.captured
						: await captureFilesystemEntry(path.join(absoluteRoot, relative),
							!options.directories || subtree || options.directories.has(relative) ? "directory" : "identity", view);
					if (!reused)
						admission.push({
							dev: captured.info.dev,
							ino: captured.info.ino,
							path: path.join(absoluteRoot, relative),
						});
					if (!relative && !captured.info.isDirectory())
						throw Object.assign(new Error("workspace root is not a directory"), { code: "ENOTDIR" });
					await (observeStat ?? (!reused ? options.observeStat : undefined))?.(
						relative,
						captured.info,
						previous ? !!reused : undefined,
					);
					const children = captured.entries ?? [];
					const entry = reused ? prior.entry : captureWorkspaceStructureEntry(
						options.directories && captured.info.isDirectory() && !captured.entries ? { ...captured, entries: [] } : captured,
						[...excludes],
					);
					capturedEntries.set(relative, reused ? prior : { captured, entry });
					const moved =
						replaced ||
						(!!prior &&
							(captured.info.dev !== prior.captured.info.dev ||
								captured.info.ino !== prior.captured.info.ino)) ||
						(captured.info.isDirectory() &&
							!!changes?.unstable?.has(`${captured.info.dev}:${captured.info.ino}`));
					return { relative, entry, children, replaced: moved, subtree };
				},
				options.signal,
			);
			for (const { relative, entry, children, replaced, subtree } of captured) {
				if (required && entry.kind === "file") {
					const uniqueInode = !entry.object || !seenFileInodes!.has(entry.object);
					if (entry.object) seenFileInodes!.add(entry.object);
					if (entry.size > required.maxFileBytes || (uniqueInode && (remainingBytes -= entry.size) < 0))
						throw new WorkspaceSizeLimit(capturedEntries, required.maxBytes);
				}
				entries.set(relative, entry);
				for (const child of children.sort((left, right) => left.name.localeCompare(right.name))) {
					if (excludes.has(child.name)) continue;
					if (files + 1 > maxFiles) {
						if (required) throw new WorkspaceSizeLimit();
						complete = false;
						continue;
					}
					files++;
					if (options.visitEntry && !(await options.visitEntry(path.join(relative, child.name), child)))
						continue;
					pending.push({ relative: path.join(relative, child.name), replaced, subtree });
				}
			}
		}
		complete &&= this.versions?.admit?.(admission) !== false;
		const internalLinks = !options.layered && options.internalLinks ? await options.internalLinks() : undefined;
		const snapshot = options.layered
			? { root: absoluteRoot, entries, complete }
			: workspaceStructureSnapshot(absoluteRoot, entries, complete, internalLinks);
		if (required && !snapshot.complete) throw new Error("workspace snapshot exceeds configured limits");
		const content = options.content
			? await captureWorkspaceContent(
					snapshot,
					retained,
					async (relative, entry) => {
						options.signal?.throwIfAborted();
						return (
							await captureWorkspaceFile(
								path.join(absoluteRoot, relative),
								capturedEntries.get(relative)!.captured,
								entry.size,
								view,
								options.content!.pool,
								options.content!.settledCache,
								inputs,
								options.signal,
							)
						).file;
					},
					{ ...options.content, signal: options.signal },
				)
			: { snapshot, files: new Map<string, FileContentVersion | undefined>() };
		// Keep the starting epoch: writes during this walk are visited again on the next capture.
		// A temporarily busy writer cannot revoke the older observations of unrelated objects.
		if (!options.directories && snapshot.complete && version !== undefined)
			this.retained = {
				version,
				...content,
				entries: capturedEntries,
				objects: [
					...new Map(
						[...capturedEntries.values()].map(({ captured: { info } }) => [
							`${info.dev}:${info.ino}`,
							{ dev: info.dev, ino: info.ino },
						]),
					).values(),
				],
			};
		const partial = options.directories && [...capturedEntries.values()].some(
			({ captured }) => captured.info.isDirectory() && !captured.entries,
		);
		return { ...content, snapshot: partial ? { ...snapshot, complete: false } : snapshot, entries: capturedEntries };
		});
	}
}
/** Resolve namespace aliases in the same captured structure, including layered mutation frontiers. */
export function workspaceStructureSnapshot(
	root: string,
	entries: Map<string, WorkspaceStructureEntry>,
	complete: boolean,
	internalLinks?: ReadonlyMap<string, number>,
): WorkspaceStructureSnapshot {
	const objects = new Map<string, string[]>();
	for (const [name, entry] of entries)
		if (entry.kind === "file" && entry.object) {
			const aliases = objects.get(entry.object) ?? [];
			aliases.push(name);
			objects.set(entry.object, aliases);
		}
	for (const [object, names] of objects) {
		// A FUSE overlay reports each name's own link count: one below the names found sharing its object is stale, not a hidden name.
		const links = Math.max(
			...names.map(
				(name) =>
					(
						entries.get(name) as Extract<
							WorkspaceStructureEntry,
							{
								kind: "file";
							}
						>
					).links,
			),
		);
		const internal = internalLinks?.get(object) ?? 0;
		const effectiveLinks = links - internal;
		if (effectiveLinks < 1) {
			complete = false;
			continue;
		}
		if (effectiveLinks < 2 && internal === 0) continue;
		if (effectiveLinks !== names.length) complete = false;
		const aliases =
			effectiveLinks > 1 ? Object.freeze(names.map((name) => path.join(root, name)).sort()) : undefined;
		for (const name of names) {
			const entry = entries.get(name)! as Extract<
				WorkspaceStructureEntry,
				{
					kind: "file";
				}
			>;
			entries.set(name, {
				...entry,
				...(internal > 0 ? { links: effectiveLinks } : {}),
				...(aliases ? { aliases } : {}),
			});
		}
	}
	return Object.freeze({ root, entries, complete });
}
export function captureWorkspaceStructureEntry(
	{ info: stat, link: linkTarget, entries: children }: Awaited<ReturnType<typeof captureFilesystemEntry>>,
	excludeEntries: readonly string[] = [],
): WorkspaceStructureEntry {
	const change = {
		changeDigest: statChangeDigest(stat),
		changeTimeMs: statMilliseconds(stat, "ctime"),
	};
	if (stat.isSymbolicLink()) {
		return {
			kind: "symlink",
			target: linkTarget!,
			targetDigest: sha256Digest(linkTarget!),
			...change,
		};
	}
	if (stat.isDirectory()) {
		const excluded = new Set(excludeEntries);
		const entries = children!.filter((entry) => !excluded.has(entry.name));
		return {
			kind: "directory",
			observed: Object.fromEntries(
				FILESYSTEM_OBSERVATION_FIELDS.map((field) => [field, stat[field]]),
			) as FilesystemObservationEvidence,
			entriesDigest: directoryEntriesDigest(entries),
			metadataDigest: filesystemMetadataDigest(stat),
			...change,
			mode: Number(stat.mode & 511n),
			uid: Number(stat.uid),
			gid: Number(stat.gid),
		};
	}
	if (stat.isFile()) {
		return {
			kind: "file",
			metadataDigest: filesystemMetadataDigest(stat),
			...change,
			mode: process.platform === "win32" ? 0 : Number(stat.mode & 511n),
			size: Number(stat.size),
			links: Number(stat.nlink),
			object: `${stat.dev}:${stat.ino}`,
			modified: String(stat.mtimeNs),
			ownership: `${stat.uid}:${stat.gid}:${stat.mode & 3584n}`,
		};
	}
	return { kind: "unsupported", type: filesystemEntryType(stat), ...change };
}
/** Validated transaction changes, ordered for replay without copying or hashing their bytes. */
interface WorkspaceTransactionEffect {
	readonly logicalPath: string;
	readonly relativePath: string;
	readonly change:
		| (WorkspaceRegularDelta & {
				readonly kind?: "file";
		  })
		| {
				readonly kind: "directory";
				readonly before?: Extract<
					WorkspaceStructureEntry,
					{
						readonly kind: "directory";
					}
				>;
				readonly after?: Extract<
					WorkspaceStructureEntry,
					{
						readonly kind: "directory";
					}
				>;
		  };
}
export interface WorkspaceTransactionDiff {
	readonly effects: readonly WorkspaceTransactionEffect[];
	readonly complete: boolean;
	readonly reason?: string;
}
/**
 * Join a content-addressed transaction delta with content-free inode snapshots. The delta is the
 * authority for regular-file bytes; the snapshots prove that no unsupported inode or metadata
 * transition was hidden by a content-only change detector.
 */
export function diffWorkspaceStructures(
	before: WorkspaceStructureSnapshot,
	after: WorkspaceStructureSnapshot,
	deltas: readonly WorkspaceRegularDelta[],
	projection: ExecutionPathProjection,
): WorkspaceTransactionDiff {
	if (!before.complete || !after.complete) return { effects: [], complete: false, reason: "snapshot_limit" };
	const rootReason = changedRootMetadata(before.entries.get(""), after.entries.get(""));
	if (rootReason) return { effects: [], complete: false, reason: rootReason };
	const byPath = new Map<string, WorkspaceRegularDelta>();
	for (const delta of deltas) {
		const relativePath = path.normalize(delta.relativePath);
		if (
			!relativePath ||
			path.isAbsolute(relativePath) ||
			relativeFilesystemPath(".", relativePath) === undefined
		) {
			return {
				effects: [],
				complete: false,
				reason: `invalid_delta:${delta.relativePath}`,
			};
		}
		if (byPath.has(relativePath))
			return {
				effects: [],
				complete: false,
				reason: `duplicate_delta:${delta.relativePath}`,
			};
		byPath.set(relativePath, delta);
	}
	const effects: WorkspaceTransactionEffect[] = [];
	const names = [...new Set([...before.entries.keys(), ...after.entries.keys(), ...byPath.keys()])].sort();
	const anchors = (snapshot: WorkspaceStructureSnapshot) => {
		const result = new Map<string, string>();
		for (const name of names) {
			const entry = snapshot.entries.get(name);
			if (entry?.kind === "file" && entry.object && !result.has(entry.object)) result.set(entry.object, name);
		}
		return result;
	};
	const originals = anchors(before);
	const results = anchors(after);
	for (const relativePath of names) {
		if (!relativePath) continue;
		const previous = before.entries.get(relativePath);
		const current = after.entries.get(relativePath);
		const delta = byPath.get(relativePath);
		if (delta) {
			const reason = regularDeltaFailure(relativePath, previous, current, delta);
			if (reason) return { effects: [], complete: false, reason };
			let change: WorkspaceRegularDelta =
				current?.kind === "file"
					? {
							...delta,
							afterModified: current.modified,
							afterAliases: (current.aliases ?? [path.join(after.root, relativePath)])
								.map((name) => projection.toLogical(name))
								.sort(),
						}
					: delta;
			if (previous?.kind === "file")
				change = {
					...change,
					aliases: (previous.aliases ?? [path.join(before.root, relativePath)])
						.map((name) => projection.toLogical(name))
						.sort(),
				};
			if (current?.kind === "file" && current.object) {
				const original = originals.get(current.object);
				const anchor = original ?? results.get(current.object)!;
				if (original !== undefined || anchor !== relativePath) {
					if (!byPath.has(anchor))
						return {
							effects: [],
							complete: false,
							reason: `object_anchor_missing:${anchor}`,
						};
					change = {
						...change,
						object: {
							path: projection.toLogical(path.join(after.root, anchor)),
							before: original !== undefined,
						},
					};
				}
				const source = original === undefined ? undefined : before.entries.get(original);
				if (
					source?.kind === "file" &&
					(source.modified !== current.modified || !sameContent(byPath.get(anchor)!.before, delta.after))
				) {
					change = { ...change, operation: "write_contents" };
				}
			}
			effects.push({
				logicalPath: projection.toLogical(path.join(after.root, relativePath)),
				relativePath,
				change,
			});
			continue;
		}
		if (sameStructureEntry(previous, current)) continue;
		if (previous?.kind === "directory" || current?.kind === "directory") {
			if (previous?.kind === "directory" && current?.kind === "directory") {
				if (previous.metadataDigest !== current.metadataDigest) {
					return {
						effects: [],
						complete: false,
						reason: `unsupported_directory_metadata:${relativePath}`,
					};
				}
				continue;
			}
			const logicalPath = projection.toLogical(path.join(after.root, relativePath));
			if (previous === undefined && current?.kind === "directory") {
				effects.push({
					logicalPath,
					relativePath,
					change: { kind: "directory", after: current },
				});
				continue;
			}
			if (previous?.kind === "directory" && current === undefined) {
				effects.push({
					logicalPath,
					relativePath,
					change: { kind: "directory", before: previous },
				});
				continue;
			}
			return {
				effects: [],
				complete: false,
				reason: `unsupported_directory_type_change:${relativePath}`,
			};
		}
		return {
			effects: [],
			complete: false,
			reason: `untracked_inode_transition:${relativePath}`,
		};
	}
	return {
		effects: Object.freeze(
			orderWorkspaceChanges(effects, (effect) => ({
				change: effect.change,
				depth: effect.relativePath.split(path.sep).filter(Boolean).length,
				key: effect.relativePath,
			})),
		),
		complete: true,
	};
}
function regularDeltaFailure(
	relativePath: string,
	previous: WorkspaceStructureEntry | undefined,
	current: WorkspaceStructureEntry | undefined,
	delta: WorkspaceRegularDelta,
): string | undefined {
	if (delta.before === undefined) {
		if (previous !== undefined) return `delta_before_missing:${relativePath}`;
	} else {
		if (previous?.kind !== "file") return `delta_before_type:${relativePath}`;
		if (previous.links > 1 && previous.aliases?.length !== previous.links)
			return `unproven_aliases:${relativePath}`;
		if (delta.beforeMode !== undefined && delta.beforeMode !== previous.mode)
			return `delta_before_mode:${relativePath}`;
		if (delta.before.byteLength !== previous.size) return `delta_before_size:${relativePath}`;
	}
	if (delta.after === undefined)
		return delta.before === undefined || current !== undefined
			? `delta_delete_shape:${relativePath}`
			: undefined;
	if (current?.kind !== "file") return `delta_after_type:${relativePath}`;
	if (previous?.kind === "file" && previous.ownership !== current.ownership)
		return `unsupported_file_ownership:${relativePath}`;
	if (current.links > 1 && current.aliases?.length !== current.links)
		return `unproven_aliases:${relativePath}`;
	if (delta.afterMode !== undefined && delta.afterMode !== current.mode)
		return `delta_after_mode:${relativePath}`;
	if (delta.after.byteLength !== current.size) return `delta_after_size:${relativePath}`;
}
export function snapshotDependency(
	logicalPath: string,
	entry: WorkspaceTreeEntry | undefined,
	parent: WorkspaceTreeEntry | undefined,
	role: Extract<
		DynamicDependency,
		{
			kind: "file";
		}
	>["role"] = "input",
	options: {
		readonly excludedEntries?: readonly string[];
		readonly parentExcludedEntries?: readonly string[];
		readonly listed?: boolean;
	} = {},
): DynamicDependency | undefined {
	if (!entry) {
		return {
			kind: "absence",
			path: logicalPath,
			...(parent?.kind === "directory" ? { parentEntriesDigest: parent.entriesDigest } : {}),
			...(parent?.kind === "directory" && options.parentExcludedEntries?.length
				? {
						parentExcludedEntries: Object.freeze([...options.parentExcludedEntries].sort()),
					}
				: {}),
		};
	}
	switch (entry.kind) {
		case "file":
			return {
				kind: "file",
				path: logicalPath,
				role,
				contentDigest: entry.digest,
				metadataDigest: entry.metadataDigest,
				...(entry.aliases ? { aliases: entry.aliases } : {}),
			};
		case "directory":
			if (options.listed === false)
				return {
					kind: "directory",
					path: logicalPath,
					metadataDigest: entry.metadataDigest,
				};
			return {
				kind: "directory",
				path: logicalPath,
				entriesDigest: entry.entriesDigest,
				metadataDigest: entry.metadataDigest,
				...(options.excludedEntries?.length
					? {
							excludedEntries: Object.freeze([...options.excludedEntries].sort()),
						}
					: {}),
			};
		case "symlink":
			return {
				kind: "symlink",
				path: logicalPath,
				target: entry.target,
				targetDigest: entry.targetDigest,
			};
		case "unsupported":
			return undefined;
	}
}
const STRUCTURE_IDENTITY_FIELDS = {
	file: ["size", "metadataDigest", "object"],
	directory: ["entriesDigest", "metadataDigest"],
	symlink: ["targetDigest"],
	unsupported: ["type"],
} satisfies {
	[Kind in WorkspaceStructureEntry["kind"]]: readonly (keyof Extract<
		WorkspaceStructureEntry,
		{
			kind: Kind;
		}
	>)[];
};
export function sameStructureEntry(
	left: WorkspaceStructureEntry | undefined,
	right: WorkspaceStructureEntry | undefined,
	identity: "semantic" | "change" = "semantic",
): boolean {
	if (left === right) return true;
	if (!left || !right || left.kind !== right.kind) return false;
	return (
		(identity === "change"
			? left.changeDigest === right.changeDigest
			: STRUCTURE_IDENTITY_FIELDS[left.kind].every(
					(field) => Reflect.get(left, field) === Reflect.get(right, field),
				)) &&
		(left.kind !== "file" ||
			workspaceAliasIdentity(left.aliases) === workspaceAliasIdentity((right as typeof left).aliases))
	);
}
function changedRootMetadata(
	before: WorkspaceStructureEntry | undefined,
	after: WorkspaceStructureEntry | undefined,
): string | undefined {
	if (before?.kind !== "directory" || after?.kind !== "directory")
		return "unsupported_workspace_root_transition";
	return before.metadataDigest === after.metadataDigest ? undefined : "unsupported_workspace_root_metadata";
}
export function directoryEntriesDigest(
	entries: readonly (FilesystemTypeEvidence & {
		readonly name: string;
	})[],
): Sha256Digest {
	return digestObject(entries.map((entry) => `${filesystemEntryType(entry)}\0${entry.name}`).sort());
}
/** Kernel-maintained identity/change fields detect writes without making timestamps replay semantics. */
function statMilliseconds(stat: Stats | BigIntStats, field: "ctime" | "mtime"): number {
	const ns = (stat as BigIntStats)[`${field}Ns`];
	if (ns === undefined) return Number(stat[`${field}Ms`]);
	const remainder = ((ns % 1000000000n) + 1000000000n) % 1000000000n;
	return Number((ns - remainder) / 1000000000n) * 1000 + Number(remainder) / 1000000;
}
export function statChangeDigest(stat: Stats | BigIntStats): string {
	return `${stat.dev}:${stat.ino}:${statMilliseconds(stat, "ctime")}:${statMilliseconds(stat, "mtime")}:${stat.mode}:${stat.size}:${stat.nlink}:${filesystemModeType(stat.mode)}`;
}
interface SandboxChangeTarget {
	readonly root: string;
	readonly target: string;
	readonly resource: string;
	/** Validate captured file bytes or directory existence in the same lock, without writing. */
	readonly validationOnly?: true;
	/** Successful access checks on existing inputs must still hold at adoption. */
	readonly accessMode?: number;
}
export interface SandboxFileChange extends SandboxChangeTarget, Omit<WorkspaceRegularDelta, "relativePath"> {
	readonly kind?: "file";
}
export type SandboxDirectoryState = import("./workspace-sandbox.ts").WorkspaceDirectoryState;
export interface SandboxDirectoryChange extends SandboxChangeTarget {
	readonly kind: "directory";
	/** A native mkdir inherits the caller's policy. A private copy-up reproduces the recorded mode. */
	readonly operation?: "mkdir" | "copy_up";
	readonly before?: SandboxDirectoryState;
	readonly after?: SandboxDirectoryState;
}
export type SandboxWorkspaceChange = SandboxFileChange | SandboxDirectoryChange;
interface RegularFileState {
	readonly content: ContentVersion;
	readonly mode: number;
	readonly identity?: BigIntStats;
	readonly settled?: string;
}
export interface SandboxExecutionDelta {
	readonly output: ToolSettlement;
	readonly changes: readonly SandboxWorkspaceChange[];
}
export interface WorkspaceExecutionSnapshot extends SandboxExecutionDelta {
	readonly readInputs?: WorldBranch<ToolSettlement> & {
		readonly inputsOnly: true;
	};
	readonly executionMetrics: WorldExecutionMetrics;
	readonly dispose?: () => Promise<void>;
}
export type WorkspaceSandboxDriver = "auto" | "overlayfs" | "in_memory";
export interface WorkspaceSandboxOptions extends LinuxOverlayfsOptions {
	readonly inputs?: ResourceObjectInputs;
	/** Whether the captured branch can pass Actor adoption under current policy. */
	readonly adoptable?: boolean;
	/** Auto uses an immutable CAS snapshot unless a trace-guarded runtime explicitly qualifies a COW driver. */
	readonly driver?: WorkspaceSandboxDriver;
	/** Root edits and writes run in memory over the workspace itself (default); false always allocates a private workspace. */
	readonly inPlaceMutations?: boolean;
	/** OverlayFS layers over the workspace itself rather than a snapshot, so its files keep their own times and inodes. */
	readonly liveLower?: boolean;
	/** Optional cancellation signal propagated through snapshot capture, materialization, and metadata setup. */
	readonly signal?: AbortSignal;
}
export interface SandboxWorkspaceContext {
	readonly contents?: ContentChunkPool;
	readonly sourceRoot: string;
	readonly sandboxRoot: string;
	readonly processRoot: string;
	readonly baselineFile?: (relative: string) => FileContentVersion | undefined;
	readonly checkpointModified?: () => Iterable<string>;
	/** A traced private read may discover a directory needed by a fresh isolated attempt. */
	readonly processCoverage?: {
		readonly covers: (relative: string, listed: boolean) => boolean;
		readonly observeWrite: () => void;
		readonly plan: () => Exclude<WorkspaceRetryPlan, { readonly kind: "unrecoverable" }> | undefined;
	};
	/** Native metadata for pinned snapshot objects; shared by every process in this private workspace. */
	readonly metadataImage?: string;
	/** Mount policy used to project source access times; adoption must revalidate it. */
	readonly metadataMounts?: string;
	readonly projectMetadata?: (stat: FilesystemObservationEvidence) => FilesystemObservationEvidence;
	/** Map an unmodified live-overlay regular-file stat back to its host lower-inode stat. */
	readonly liveSourceIdentity?: (stat: BigIntStats) => BigIntStats | undefined;
	/** Root entry names owned by the isolation substrate and invisible to effect observation. */
	readonly observationExcludes: readonly string[];
	/** Driver-native content-free structure view shared by outer and nested process observers. */
	readonly structure: WorkspaceStructureDriver;
	/** Content-addressed mutation intervals, independent of any process or tool implementation. */
	readonly transactions: WorkspaceTransactionDriver;
	/** Capture named object/namespace transitions omitted by a content-only change index. */
	readonly captureChanges?: (frontier: readonly string[]) => Promise<readonly SandboxFileChange[]>;
	/** Source notifications since this fork's baseline; lookup hints, never freshness authority. */
	readonly sourceChanges?: () => ResourceChangeSet;
}
/** Storage remains pinned by its allocator; only the observation owner reconstructs its journal. */
export interface SandboxWorkspaceObservation {
	readonly id: string;
	readonly sourceRoot: string;
	readonly sandboxRoot: string;
	readonly processRoot: string;
	readonly baseline: WorkspaceContentSnapshot;
	readonly baselineFrontier: Map<string, RegularFileState | undefined>;
	readonly sourceDevice: bigint;
	readonly initialStructure: WorkspaceStructureSnapshot;
	readonly liveLower?: boolean;
	readonly liveOriginal?: ReadonlyMap<string, BigIntStats>;
	readonly metadata?: Awaited<ReturnType<typeof preserveSnapshotMetadata>> | Awaited<ReturnType<typeof preserveLiveOverlayMetadata>>;
	readonly modes?: ReadonlyMap<string, number>;
	readonly liveBase?: WorkspaceStructureSnapshot;
	readonly overlay?: {
		readonly upperRoot: string;
		readonly device: string;
		readonly baseline: WorkspaceStructureSnapshot;
	};
	readonly clock: {
		readonly path: string;
		readonly links: 0 | 1;
		readonly roots: readonly string[];
	};
	readonly hints: ResourceChangeSet;
}
interface WorkspaceObservation extends SandboxWorkspaceContext, SandboxWorkspaceObservation {
	readonly readBase: (resource: string, maxBytes?: number) => Promise<RegularFileState | undefined>;
}
const workspaceVersions = new WeakMap<
	WorkspaceStructureSnapshot,
	(resource: string) => Promise<ContentVersion | undefined>
>();
const workspaceDigests = new WeakMap<
	WorkspaceStructureSnapshot,
	(resource: string) => Promise<Sha256Digest | undefined>
>();
/** The interval borrows its original version, including after a later writer replaces that name. */
export const workspaceInputVersion = (snapshot: WorkspaceStructureSnapshot, resource: string) =>
	workspaceVersions.get(snapshot)?.(resource);
/** Content digest for a transaction input, reusing settled host file digests on live-lower overlays. */
export const workspaceInputDigest = (snapshot: WorkspaceStructureSnapshot, resource: string) =>
	workspaceDigests.get(snapshot)?.(resource);
function createWorkspaceObservation(
	data: SandboxWorkspaceObservation,
	sourceChanges: () => ResourceChangeSet,
	contents?: ContentChunkPool,
): WorkspaceObservation {
	let workspace!: WorkspaceObservation;
	const readBase = async (resource: string, maxBytes: number) => {
		const file = data.baseline.files.get(resource);
		if (file) {
			if (file.content.byteLength > maxBytes) throw new Error("workspace input exceeds capture limit");
			return {
				content: file.content,
				mode: process.platform === "win32" ? 0 : Number(file.stat.mode & 511n),
				identity: file.stat,
			};
		}
		if (!data.liveLower || !data.liveOriginal) return undefined;
		const expected = data.liveOriginal.get(resource);
		if (!expected || !expected.isFile()) return undefined;
		if (expected.size > BigInt(maxBytes)) throw new Error("workspace input exceeds capture limit");
		const state = await readRegularState(path.join(data.sourceRoot, resource), maxBytes, undefined, contents);
		if (
			!state?.identity ||
			state.identity.dev !== expected.dev ||
			state.identity.ino !== expected.ino ||
			state.identity.size !== expected.size ||
			state.identity.mtimeNs !== expected.mtimeNs ||
			state.identity.ctimeNs !== expected.ctimeNs
		)
			throw new Error("workspace baseline changed during execution");
		return state;
	};
	const versions =
		contents && sharedWalk((resource: string) => readBase(resource, contents.limits.maxLogicalBytes));
	let retainedStructure: (() => Promise<WorkspaceStructureSnapshot>) | undefined;
	const structure: WorkspaceStructureDriver = {
		capture: () => retainedStructure?.() ?? captureSandboxStructure(data),
		retain: (versions) => {
			versions.watch(data.overlay ? data.clock.roots : [data.sandboxRoot]);
			const retained = new WorkspaceStructureCapture(
				data.sandboxRoot,
				{
					maxFiles: speculativeConfig().filesystem.maxTreeEntries,
					exclude: speculativeConfig().filesystem.excludes,
				},
				versions,
			);
			const overlay = data.overlay && createOverlayStructureCapture(data.sandboxRoot, data.overlay, versions);
			const capture = overlay ?? (() => retained.capture());
			retainedStructure = capture;
			return () => {
				retained.clear();
				if (retainedStructure === capture) retainedStructure = undefined;
			};
		},
	};
	let transactionDriver: Promise<WorkspaceTransactionDriver> | undefined;
	let disposal: Promise<void> | undefined;
	workspace = {
		...data,
		contents,
		structure,
		baselineFile: (relative) => data.baseline.files.get(relative),
		checkpointModified: () => data.baselineFrontier.keys(),
		transactions: {
			begin: async () => {
				if (!disposal) {
					const driver = await (transactionDriver ??= createWorkspaceTransactionDriver(workspace));
					if (!disposal) return driver.begin();
				}
				await disposal;
				throw new Error("workspace transaction driver is disposed");
			},
			dispose: () =>
				(disposal ??= transactionDriver?.then((driver) => driver.dispose()) ?? Promise.resolve()),
		},
		sourceChanges,
		observationExcludes: speculativeConfig().filesystem.excludes,
		metadataImage: data.metadata?.image,
		metadataMounts: data.metadata?.mounts,
		projectMetadata: (stat: FilesystemObservationEvidence): FilesystemObservationEvidence => {
			const row =
				data.metadata && "lookupMapping" in data.metadata
					? data.metadata.lookupMapping(stat)
					: data.metadata?.mappings.get(`${stat.dev}:${stat.ino}`);
			if (!row) return { ...stat, dev: data.sourceDevice };
			const [physical, source, atimePolicy] = row;
			const links = source.nlink + stat.nlink - physical.nlink;
			const unchanged =
				stat.size === physical.size && stat.mtimeNs === physical.mtimeNs && stat.ctimeNs === physical.ctimeNs;
			const NS_PER_SECOND = 1_000_000_000n;
			const SECONDS_PER_DAY = 86_400n;
			// Copying gives an object a new ctime, which can spuriously trigger relatime on its first read.
			const copiedAccess =
				unchanged &&
				stat.atimeNs > physical.atimeNs &&
				(atimePolicy === 1 ||
					(atimePolicy === 2 &&
						source.atimeNs > source.mtimeNs &&
						source.atimeNs > source.ctimeNs &&
						stat.atimeNs / NS_PER_SECOND - source.atimeNs / NS_PER_SECOND < SECONDS_PER_DAY));
			return {
				dev: data.sourceDevice,
				ino: source.ino,
				mode: stat.mode === physical.mode ? source.mode : stat.mode,
				nlink: links < 0n ? 0n : links,
				uid: stat.uid === physical.uid ? source.uid : stat.uid,
				gid: stat.gid === physical.gid ? source.gid : stat.gid,
				rdev: stat.rdev === physical.rdev ? source.rdev : stat.rdev,
				size: stat.size === physical.size ? source.size : stat.size,
				blksize: stat.blksize === physical.blksize ? source.blksize : stat.blksize,
				blocks: stat.blocks === physical.blocks && unchanged ? source.blocks : stat.blocks,
				atimeNs: stat.atimeNs === physical.atimeNs || copiedAccess ? source.atimeNs : stat.atimeNs,
				mtimeNs: stat.mtimeNs === physical.mtimeNs ? source.mtimeNs : stat.mtimeNs,
				ctimeNs: stat.ctimeNs === physical.ctimeNs ? source.ctimeNs : stat.ctimeNs,
			};
		},
		liveSourceIdentity: data.liveLower
			? (stat: BigIntStats): BigIntStats | undefined => {
					if (!stat.isFile()) return undefined;
					const row =
						data.metadata && "lookupMapping" in data.metadata
							? data.metadata.lookupMapping(stat)
							: data.metadata?.mappings.get(`${stat.dev}:${stat.ino}`);
					if (!row) return undefined;
					const [physical, source] = row;
					return stat.size === physical.size &&
						stat.mtimeNs === physical.mtimeNs &&
						stat.ctimeNs === physical.ctimeNs &&
						source.isFile()
						? source
						: undefined;
				}
			: undefined,
		captureChanges: (frontier: readonly string[]) => collectSandboxChanges(workspace, frontier),
		readBase: async (
			resource: string,
			maxBytes = contents?.limits.maxLogicalBytes ?? speculativeConfig().filesystem.maxTreeBytes,
		) => {
			const state = await (versions ? versions(resource) : readBase(resource, maxBytes));
			if (state && state.content.byteLength > maxBytes)
				throw new Error("workspace input exceeds capture limit");
			const mode = data.liveBase
				? undefined
				: (data.metadata?.modes.get(slash(resource)) ?? data.modes?.get(slash(resource)));
			return state && mode !== undefined ? { ...state, mode } : state;
		},
	};
	return workspace;
}
async function captureSandboxStructure(
	data: Pick<SandboxWorkspaceObservation, "sandboxRoot" | "overlay" | "clock">,
	fence = false,
	signal?: AbortSignal,
	view?: FilesystemReadView,
): Promise<WorkspaceStructureSnapshot> {
	signal?.throwIfAborted();
	const snapshot = await (data.overlay
		? createOverlayStructureCapture(data.sandboxRoot, data.overlay)()
		: captureWorkspaceStructure(data.sandboxRoot, {
				maxFiles: speculativeConfig().filesystem.maxTreeEntries,
				exclude: speculativeConfig().filesystem.excludes,
				signal,
				view,
			}));
	signal?.throwIfAborted();
	if (fence) {
		const clock = await openWorkspaceChangeClock(data);
		try {
			await advanceWorkspaceChangeClock(clock, snapshot);
		} finally {
			await clock.handle.close();
		}
	}
	return snapshot;
}
async function openWorkspaceChangeClock({
	sandboxRoot,
	clock,
}: Pick<SandboxWorkspaceObservation, "sandboxRoot" | "clock">) {
	const handle = await (clock.links === 0
		? openAnonymousFilesystemFile(clock.path)
		: open(clock.path, fsConstants.O_WRONLY | fsConstants.O_CREAT | (fsConstants.O_NOFOLLOW ?? 0), 0o600));
	try {
		const [workspaceInfo, clockInfo, ...rootInfo] = await Promise.all([
			lstat(sandboxRoot),
			handle.stat(),
			...clock.roots.map((root) => lstat(root)),
		]);
		if (
			!workspaceInfo.isDirectory() ||
			!clockInfo.isFile() ||
			clockInfo.nlink !== clock.links ||
			rootInfo.length === 0 ||
			rootInfo.some((root) => !root.isDirectory() || root.dev !== clockInfo.dev)
		) {
			throw new Error("workspace transaction clock is not private or its backing timestamp domain changed");
		}
		return { handle, identity: clockInfo };
	} catch (error) {
		await handle.close();
		throw error;
	}
}
async function advanceWorkspaceChangeClock(
	clock: Awaited<ReturnType<typeof openWorkspaceChangeClock>> | undefined,
	snapshot: WorkspaceStructureSnapshot,
): Promise<void> {
	let boundary = Number.NEGATIVE_INFINITY;
	for (const entry of snapshot.entries.values()) boundary = Math.max(boundary, entry.changeTimeMs);
	if (!Number.isFinite(boundary)) throw new Error("workspace change clock boundary is unavailable");
	if (!clock) throw new Error("workspace transaction clock is unavailable");
	await advanceFilesystemClock(clock.handle, boundary, clock.identity);
}
export interface SandboxWorkspaceBranchOptions extends WorkspaceSandboxOptions {
	readonly cwd: string;
	readonly action: SpeculativeToolExecutionContext["action"];
	readonly parentCheckpoint?: WorldCheckpoint;
	/** An operation boundary may supply its complete input/effect delta, avoiding a second tree scan. */
	readonly execute: (workspace: SandboxWorkspaceContext) => Promise<ToolSettlement | SandboxExecutionDelta>;
	/** Optional backend metrics collected during execute/capture and sealed into the branch. */
	readonly executionMetrics?: () => WorldExecutionMetrics;
	/** Seal evidence after generic capture; return a complete delta when refining its operation semantics. */
	readonly afterCapture?: (
		workspace: SandboxWorkspaceContext,
		capture: SandboxExecutionDelta,
	) => Promise<readonly SandboxWorkspaceChange[] | void>;
	/** Optional exact freshness proof captured by the operation-specific execution substrate. */
	readonly validate?: () => Promise<ResourceValidation>;
}
export interface PrepareSandboxWorkspaceOptions extends WorkspaceSandboxOptions {
	readonly signal?: AbortSignal;
}
type PrivateSandboxWorkspace = Awaited<ReturnType<WorkspaceSandboxService["createPrivateSandboxWorkspace"]>>;
function regularStructureTransitions(
	before: WorkspaceStructureSnapshot,
	after: WorkspaceStructureSnapshot,
): readonly string[] {
	if (!before.complete || !after.complete) throw new Error("workspace_structure_limit");
	if (before.entries === after.entries) return [];
	const paths: string[] = [];
	for (const relativePath of [...new Set([...before.entries.keys(), ...after.entries.keys()])].sort()) {
		if (!relativePath) continue;
		const previous = before.entries.get(relativePath);
		const current = after.entries.get(relativePath);
		const kind = previous?.kind ?? current?.kind;
		if (sameStructureEntry(previous, current, "change")) continue;
		if ((previous && current && previous.kind !== current.kind) || (kind !== "file" && kind !== "directory"))
			throw new Error(`unsupported_workspace_transition:${relativePath}`);
		if (kind === "file") paths.push(relativePath);
	}
	return Object.freeze(paths);
}
function workspaceAncestors(resource: string): string[] {
	let normalized = path.normalize(resource);
	if (normalized.length > 1 && normalized.endsWith(path.sep)) normalized = normalized.slice(0, -1);
	if (
		normalized.startsWith("/") ||
		normalized.startsWith("\\") ||
		normalized === ".." ||
		normalized.startsWith(`..${path.sep}`) ||
		(process.platform === "win32" && /^[a-zA-Z]:/.test(normalized))
	)
		throw new Error("workspace ownership path escapes workspace");
	if (normalized === ".") return [""];
	const names: string[] = [];
	let end = normalized.length;
	for (;;) {
		names.push(normalized.slice(0, end));
		const slashIdx = normalized.lastIndexOf(path.sep, end - 1);
		if (slashIdx < 0) {
			names.push("");
			return names;
		}
		end = slashIdx;
	}
}
function sameWorkspaceChangeSnapshot(
	left: WorkspaceStructureSnapshot,
	right: WorkspaceStructureSnapshot,
): boolean {
	if (!left.complete || !right.complete || left.entries.size !== right.entries.size) return false;
	if (left.entries === right.entries) return true;
	for (const [relativePath, entry] of left.entries) {
		if (!sameStructureEntry(entry, right.entries.get(relativePath), "change")) return false;
	}
	return true;
}
// Internal staging files are excluded from the captured workspace.
const SANDBOX_STAGING_FILE_PREFIX = ".pi-speculative-";
const WORKSPACE_SANDBOX_CACHE_POLICY = Object.freeze({
	maxWatchers: 8,
	maxSourceBaselines: 4,
	maxBaselinePoolChain: 6,
	maxIncrementalDirtyEntries: 256,
	maxSettledBaselineBytes: 128 * 1024 * 1024,
	maxSettledFileBytes: 16 * 1024 * 1024,
	maxSettledBaselineEntries: 16384,
	maxStagedLiveOverlays: 5,
	atimeShieldMaxTotalBytes: 128 * 1024 * 1024,
	atimeShieldMaxFileBytes: 1024 * 1024,
	maxAtimeShieldLayers: 32,
	abortCheckIntervalMask: 63,
	syncYieldIntervalMask: 1023,
	syncMaterializeDirectMaxBytes: 524288,
	syncMaterializeAsyncChunkMaxBytes: 65536,
});
interface ShieldedOverlayEntry {
	shieldStat: BigIntStats;
	readonly shieldPath: string;
	readonly isDir: boolean;
	readonly sourceIno: bigint;
	readonly expectedNlink: bigint;
	midJson: string;
	endJson: string;
	readonly digestSuffix: string;
	readonly changeTimeMs: number;
}
interface LiveOverlayAtimeShield {
	readonly roots: readonly string[];
	readonly paths: ReadonlySet<string>;
	readonly entries: ReadonlyMap<string, ShieldedOverlayEntry>;
	readonly bySourceIno: ReadonlyMap<bigint, ShieldedOverlayEntry>;
	readonly byShieldIno: ReadonlyMap<bigint, ShieldedOverlayEntry>;
	readonly dirPaths: readonly string[];
}
interface SharedLiveOverlayAtimeShield extends LiveOverlayAtimeShield {
	retain(): (() => Promise<void>) | undefined;
	claimExclusive(): (() => Promise<void>) | undefined;
	releaseOwner(): Promise<void>;
}
interface SourceBaselineEntry {
	readonly capturedAtMs: number;
	readonly maxTreeBytes: number;
	readonly excludesKey: string;
	readonly hasContent: boolean;
	readonly captured: WorkspaceCapturedVersions;
	readonly original: ReadonlyMap<string, BigIntStats>;
	liveOverlayCache?: LiveOverlayBaselineCache;
	atimeShield?: Promise<SharedLiveOverlayAtimeShield | undefined>;
	resolvedAtimeShield?: SharedLiveOverlayAtimeShield;
	readonly baselineCursor?: ResourceVersionToken;
	readonly pools: readonly ContentChunkPool[];
	readonly release: () => Promise<void>;
}
interface StagedLiveOverlay {
	readonly baseline: SourceBaselineEntry;
	readonly versions: ResourceVersionManager;
	readonly cursor: ResourceVersionToken;
	readonly root: string;
	readonly processRoot: string;
	readonly overlay: LinuxOverlayfsMount;
	readonly overlayRootStat: BigIntStats;
	readonly atimeShield: LiveOverlayAtimeShield | undefined;
	readonly pinObject: (target: string) => Promise<BigIntStats>;
	readonly pinObjectSync: (target: string) => BigIntStats;
	readonly leases: LeaseScope;
	readonly close: () => Promise<void>;
}
const LINUX_O_NOATIME =
	(fsConstants as Record<string, number | undefined>).O_NOATIME ??
	(process.platform === "linux" &&
	["x64", "arm64", "ia32", "arm", "riscv64", "ppc64", "s390x"].includes(process.arch)
		? 0o1000000
		: 0);
const POSIX_FILE_TYPE_MASK = 0o170000n;
const POSIX_MODE_MASK = 0o7777n;
const POSIX_PERMISSION_MASK = 0o777n;
const NS_PER_SECOND = 1e9;
const yieldEventLoop = () => new Promise<void>((resolve) => setImmediate(resolve));
type InMemoryFileOverlay = ReadonlyMap<string, { readonly content: ContentVersion; readonly mode: number }>;
export interface WorkspaceCheckpoint {
	readonly token: WorldCheckpoint;
	readonly sourceRoot: string;
	parent?: WorkspaceCheckpoint;
	readonly changes: readonly SandboxWorkspaceChange[];
	committed: boolean;
}
// A handed-out checkpoint outlives its branch. Service disposal also closes every pool.
const retiredWorkspaceCheckpoints = new FinalizationRegistry<() => Promise<void>>((release) => {
	void release().catch(() => {});
});
export interface QualifiedWorkspaceSandboxDriver {
	readonly driver: Extract<WorkspaceSandboxDriver, "in_memory" | "overlayfs">;
	readonly fingerprint: string;
}
/** Bound filesystem operations validate all captured inputs and effects in the commit transaction. */
/** Owns workspace repositories and commit serialization for one extension/runtime lifecycle. */
export class WorkspaceSandboxService {
	readonly configuration = currentSpeculativeConfiguration();
	private store?: ProvenanceCertificateStore;
	private storage?: Promise<{
		readonly store: ProvenanceCertificateStore;
		readonly ownedRoot?: string;
	}>;
	private readonly contents = new Set<ContentChunkPool>();
	private readonly watchers = new Map<string, ResourceVersionManager>();
	private readonly sourceBaselines = new Map<string, SourceBaselineEntry>();
	private readonly baselineWarmups = new Map<string, Promise<void>>();
	private readonly stagedOverlays = new Map<string, StagedLiveOverlay[]>();
	private readonly stagingInFlight = new Map<string, number>();
	private readonly stagingControllers = new Map<string, AbortController>();
	private readonly stagingTasks = new Set<Promise<void>>();
	private readonly liveOverlayOptions = new Map<string, LinuxOverlayfsOptions>();
	private baseline?: {
		readonly pool: ContentChunkPool;
		readonly release: () => Promise<void>;
		readonly files: Map<
			string,
			{
				readonly takenAtMs: number;
				readonly file: FileContentVersion;
				readonly target: string;
			}
		>;
		bytes: number;
	};
	private oversize?: { root: string; witness: WorkspaceSizeLimit };
	/** Checkpoints belong to this service, including its sibling execution worlds. */
	private readonly checkpoints = new WeakMap<WorldCheckpoint, WorkspaceCheckpoint>();
	private readonly lifetime = new RuntimeLifecycleLane();
	private readonly overlayfsCapabilities = new LinuxOverlayfsCapabilityRegistry();
	constructor(store?: ProvenanceCertificateStore) {
		this.store = store;
		this.configuration.bind(this);
	}
	useContentStore(store: ProvenanceCertificateStore): void {
		if (!this.storage) this.store = store;
	}
	private getWatcher(sourceRoot: string, replace = false): ResourceVersionManager {
		const watchKey = filesystemPathKey(sourceRoot);
		const existing = this.watchers.get(watchKey);
		if (existing && !replace) return existing;
		if (existing) {
			existing.close();
			this.watchers.delete(watchKey);
		}
		const shared = new ResourceVersionManager(sourceRoot);
		this.watchers.set(watchKey, shared);
		if (this.watchers.size > WORKSPACE_SANDBOX_CACHE_POLICY.maxWatchers) {
			const oldestKey = this.watchers.keys().next().value!;
			this.watchers.get(oldestKey)?.close();
			this.watchers.delete(oldestKey);
		}
		return shared;
	}
	/** Warm the reusable Linux directory watcher and any configured live overlay pool ahead of capture. */
	prewarm(cwd: string): void {
		if (process.platform !== "linux" || this.lifetime.sealed) return;
		const sourceRoot = path.resolve(cwd);
		const watchKey = filesystemPathKey(sourceRoot);
		if (!this.watchers.has(watchKey)) {
			const shared = this.getWatcher(sourceRoot);
			void shared
				.observeChanges()
				.then((cursor) => cursor.release())
				.catch(() => {
					if (this.watchers.get(watchKey) === shared) {
						shared.close();
						this.watchers.delete(watchKey);
					}
				});
		}
		if (this.liveOverlayOptions.has(watchKey)) {
			if (this.sourceBaselines.has(watchKey)) this.scheduleStageLiveOverlay(sourceRoot, watchKey);
			else
				this.trackBackground(
					this.warmLiveOverlayBaseline(sourceRoot).then(() => this.scheduleStageLiveOverlay(sourceRoot, watchKey)),
				);
		}
	}
	async fingerprint(options: WorkspaceSandboxOptions = {}): Promise<string> {
		this.assertOpen();
		return (await this.resolveDriver(options)).fingerprint;
	}
	async qualify(
		options: WorkspaceSandboxOptions,
		_sourceRoot?: string,
	): Promise<QualifiedWorkspaceSandboxDriver> {
		this.assertOpen();
		return await this.resolveDriver(options);
	}
	branch(
		options: Pick<SandboxWorkspaceBranchOptions, "cwd" | "action" | "parentCheckpoint" | "validate">,
		snapshot: WorkspaceExecutionSnapshot,
	): WorldBranch<ToolSettlement> {
		this.assertOpen();
		return this.createBranch(
			snapshot,
			path.resolve(options.cwd),
			options.action,
			this.checkpoint(options.parentCheckpoint, options.cwd),
			options.validate,
		);
	}
	async withWorkspace<T>(
		cwd: string,
		run: (workspace: SandboxWorkspaceContext) => Promise<T>,
		options: Pick<WorkspaceSandboxOptions, "liveLower"> | string = {},
	): Promise<T> {
		this.assertOpen();
		return this.withPrivateWorkspace(
			cwd,
			"in_memory",
			typeof options === "string" ? {} : { liveLower: options.liveLower },
			run,
		);
	}
	async commitDelta(delta: SandboxExecutionDelta, privateView?: FilesystemReadView): Promise<ToolSettlement> {
		this.assertOpen();
		const changes = ownSandboxChanges(delta.changes);
		const release = retainWorkspaceChanges(changes);
		try {
			return await this.commit({ output: delta.output, changes }, undefined, privateView);
		} finally {
			await release();
		}
	}
	dispose(): Promise<void> {
		return this.lifetime.dispose(async () => {
			for (const controller of this.stagingControllers.values()) controller.abort();
			this.stagingControllers.clear();
			const staged: StagedLiveOverlay[] = [];
			for (const list of this.stagedOverlays.values()) staged.push(...list);
			this.stagedOverlays.clear();
			this.liveOverlayOptions.clear();
			await Promise.allSettled([
				...staged.map((item) => item.close()),
				...this.stagingTasks,
			]);
			const trailing: StagedLiveOverlay[] = [];
			for (const list of this.stagedOverlays.values()) trailing.push(...list);
			this.stagedOverlays.clear();
			if (trailing.length) await Promise.allSettled(trailing.map((item) => item.close()));
			const sourceBaselines = [...this.sourceBaselines.values()];
			this.sourceBaselines.clear();
			this.baselineWarmups.clear();
			await Promise.allSettled(sourceBaselines.map((entry) => entry.release()));
			for (const watcher of this.watchers.values()) watcher.close();
			this.watchers.clear();
			const baseline = this.baseline;
			this.baseline = undefined;
			baseline?.files.clear();
			await baseline?.release().catch(() => {});
			this.overlayfsCapabilities.dispose();
			await Promise.allSettled([...this.contents].map((pool) => pool.dispose()));
			this.contents.clear();
			const storage = await this.storage;
			if (storage?.ownedRoot) {
				await storage.store.dispose();
				await removeOwnedTree(storage.ownedRoot);
			}
		});
	}
	acceptsCheckpoint(checkpoint: WorldCheckpoint, cwd: string): boolean {
		const owned = this.checkpoints.get(checkpoint);
		return (
			!this.lifetime.sealed &&
			!!owned &&
			filesystemPathKey(owned.sourceRoot) === filesystemPathKey(path.resolve(cwd))
		);
	}
	checkpoint(checkpoint: WorldCheckpoint | undefined, cwd: string): WorkspaceCheckpoint | undefined {
		if (checkpoint === undefined) return undefined;
		const owned = this.checkpoints.get(checkpoint);
		if (!owned) throw new Error("Execution world checkpoint belongs to another backend.");
		if (filesystemPathKey(owned.sourceRoot) !== filesystemPathKey(path.resolve(cwd)))
			throw new Error("Execution world checkpoint belongs to another workspace.");
		return owned;
	}
	private async createContentPool(limits?: Partial<ContentChunkLimits>): Promise<ContentChunkPool | undefined> {
		this.assertOpen();
		for (const pool of this.contents) if (pool.closed) this.contents.delete(pool);
		const { store } = await (this.storage ??= this.store
			? Promise.resolve({ store: this.store })
			: mkdtemp(path.join(speculativeTempDir(), "pi-workspace-content-")).then((ownedRoot) => ({
					store: new ProvenanceCertificateStore(ownedRoot),
					ownedRoot,
				})));
		const pool = new ContentChunkPool(store, limits);
		this.contents.add(pool);
		return pool;
	}
	private async retainSettledBaseline(maxBytes: number): Promise<
		| {
				readonly cache: WorkspaceSettledFileCache;
				readonly release: () => Promise<void>;
		  }
		| undefined
	> {
		const maxBaselineBytes = Math.min(maxBytes, WORKSPACE_SANDBOX_CACHE_POLICY.maxSettledBaselineBytes);
		const maxFileBytes = Math.min(maxBaselineBytes, WORKSPACE_SANDBOX_CACHE_POLICY.maxSettledFileBytes);
		const maxEntries = WORKSPACE_SANDBOX_CACHE_POLICY.maxSettledBaselineEntries;
		if (
			!this.baseline ||
			this.baseline.pool.closed ||
			this.baseline.bytes > maxBaselineBytes ||
			this.baseline.files.size > maxEntries
		) {
			const prior = this.baseline;
			this.baseline = undefined;
			prior?.files.clear();
			void prior?.release().catch(() => {});
			const pool = await this.createContentPool({ maxOpenChunks: 0 });
			if (!pool) return undefined;
			this.baseline = { pool, release: pool.retain(), files: new Map(), bytes: 0 };
		}
		const active = this.baseline;
		const release = active.pool.retain();
		const cache: WorkspaceSettledFileCache = {
			pool: active.pool,
			maxFileBytes,
			get(target, stat, resolvedPath, limit) {
				if (active.pool.closed || !stat.isFile() || Number(stat.size) > limit) return undefined;
				const key = `${fileIdentity(stat)}\0${filesystemPathKey(target)}`;
				const cached = active.files.get(key);
				if (!cached) return undefined;
				if (
					cached.target !== target ||
					cached.file.bytesRead !== Number(stat.size) ||
					cached.file.content.byteLength !== Number(stat.size) ||
					!sameFilesystemIdentity(stat, cached.file.stat) ||
					(resolvedPath !== undefined && cached.file.realPath !== resolvedPath) ||
					!settledFilesystemStat(stat, cached.takenAtMs, cached.file.realPath)
				)
					return undefined;
				return { ...cached.file, stat };
			},
			set(target, file, takenAtMs) {
				if (
					active.pool.closed ||
					!file.stat.isFile() ||
					file.bytesRead > maxFileBytes ||
					active.bytes + file.bytesRead > maxBaselineBytes ||
					active.files.size >= maxEntries ||
					!settledFilesystemStat(file.stat, takenAtMs, file.realPath)
				)
					return;
				const key = `${fileIdentity(file.stat)}\0${filesystemPathKey(target)}`;
				if (active.files.has(key)) return;
				active.files.set(key, { takenAtMs, file, target });
				active.bytes += file.bytesRead;
			},
		};
		return { cache, release };
	}
	private async resolveDriver(options: WorkspaceSandboxOptions): Promise<QualifiedWorkspaceSandboxDriver> {
		const requested = options.driver ?? speculativeConfig().filesystem.sandboxDriver;
		if (requested !== "overlayfs")
			return { driver: "in_memory", fingerprint: "immutable-cas-workspace" };
		const capability = await this.overlayfsCapabilities.capability(options);
		if (!capability.available) throw new Error(capability.detail);
		return {
			driver: "overlayfs",
			fingerprint: `immutable-cas-overlayfs:${capability.fingerprint}`,
		};
	}
	createExecutionWorld(options: WorkspaceSandboxOptions = {}): SpeculativeAgentExecutionWorld {
		this.assertOpen();
		// Generic mutations retain an immutable workspace. Process routes
		// qualify a live lower from their invocation cwd to preserve native metadata.
		const resolvedOptions: WorkspaceSandboxOptions =
			options.driver === undefined || options.driver === "overlayfs" ? options : { ...options, driver: "in_memory" };
		return {
			id: "workspace_branch",
			scope: "fallback",
			isolation: "workspace_branch",
			speculation: {
				capabilities: [...WORKSPACE_PATH_MUTATION_EFFECTS.capabilities, "validation.resource_snapshot"],
				acceptsCheckpoint: (checkpoint, cwd) => this.acceptsCheckpoint(checkpoint, cwd),
				fingerprint: async ({ action, effect, parentCheckpoint }) => {
					this.assertOpen();
					if (effect === "observation" && !parentCheckpoint)
						throw new Error("Reads use captured inputs unless based on a private checkpoint");
					if (action && !(action.executionContext as ToolInvocation | undefined)?.filesystem)
						throw new Error("Workspace execution requires an explicitly bound filesystem operation");
					return (await this.resolveDriver(resolvedOptions)).fingerprint;
				},
				prepare: async ({ cwd, signal }) => {
					this.assertOpen();
					throwIfAborted(signal);
					if (resolvedOptions.inPlaceMutations !== false) return;
					await this.prepare(cwd, { ...resolvedOptions, signal });
				},
				execute: async (context) => {
					this.assertOpen();
					return this.executeMutation(context, resolvedOptions);
				},
			},
		};
	}
	private createBranch(
		snapshot: WorkspaceExecutionSnapshot,
		sourceRoot: string,
		action: SpeculativeToolExecutionContext["action"],
		parent?: WorkspaceCheckpoint,
		validate?: () => Promise<ResourceValidation>,
	): WorldBranch<ToolSettlement> {
		const validateParent = validate;
		if (snapshot.readInputs)
			validate = async () => {
				const inputs = await snapshot.readInputs?.validate?.();
				if (inputs && inputs.status !== "valid") return inputs;
				return (await validateParent?.()) ?? inputs!;
			};
		const { changes } = snapshot;
		const { executionFingerprint } = action;
		const backend = "workspace_branch";
		const id = randomUUID();
		const checkpoint = Object.freeze({
			backend,
			id,
			lineage: parent?.token.lineage ?? id,
			depth: (parent?.token.depth ?? -1) + 1,
		});
		const retained: WorkspaceCheckpoint = {
			token: checkpoint,
			sourceRoot,
			parent,
			changes,
			committed: false,
		};
		retiredWorkspaceCheckpoints.register(checkpoint, retainWorkspaceChanges(changes));
		this.checkpoints.set(checkpoint, retained);
		const commit = new EffectCommit<ToolSettlement>();
		const lifetime = new RuntimeLifecycleLane();
		let inputs: Map<string, ResourceInput> | undefined = new Map();
		const release = snapshot.dispose ?? retainWorkspaceChanges(changes);
		let reads: "available" | "claimed" | "transferred" = "available";
		return {
			backend,
			checkpoint,
			output: snapshot.output,
			validate,
			resources: Object.freeze([
				...new Set(changes.filter((change) => !change.validationOnly).map((change) => change.resource)),
			]),
			capturedBytes: changes.reduce((total, change) => total + sandboxChangeBytes(change), 0),
			executionMetrics: Object.freeze({ ...snapshot.executionMetrics }),
			compatibility: Object.freeze({
				status: "compatible" as const,
				backend,
				executionFingerprint,
			}),
			commit: () =>
				lifetime.track(
					commit.run(async () => {
						if (lifetime.sealed)
							throw effectCommitFailure(new Error("workspace branch is disposed"), "recoverable");
						const current = await validate?.();
						if (current && current.status !== "valid")
							throw effectCommitFailure(
								new Error("workspace inputs changed before commit"),
								"recoverable",
								undefined,
								current.cause,
							);
						return this.commit(snapshot, inputs).then((output) => {
							// A proven commit anchors future forks in the live workspace, independently of unadopted ancestors.
							retained.committed = true;
							retained.parent = undefined;
							if (lifetime.sealed) inputs?.clear();
							return output;
						});
					}),
				),
			takeReadInputs: (maxBytes) => {
				if (reads !== "available" || lifetime.sealed || commit.result) return Promise.resolve(undefined);
				reads = "claimed";
				return lifetime.admit(async () => {
					if (snapshot.readInputs && snapshot.readInputs.capturedBytes <= maxBytes) {
						const validity = await snapshot.readInputs.validate?.();
						if (!lifetime.sealed && validity?.status === "valid") {
							reads = "transferred";
							return snapshot.readInputs;
						}
					}
					// Every file this branch read keeps its pre-image until commit; each serves reads while it stays unchanged.
					const preimages = new Map<string, ResourceInput>();
					for (const change of changes)
						if (change.kind !== "directory" && change.before) preimages.set(change.target, change.before);
					if (!preimages.size || lifetime.sealed) return undefined;
					const inputs = await createCommittedResourceInputs(action, sourceRoot, preimages, maxBytes).catch(
						() => undefined,
					);
					// Supplied pre-images use the same exact proof as every other retained input.
					const current = await inputs?.validate?.();
					if (inputs && !lifetime.sealed && current?.status === "valid") return inputs;
					await inputs?.dispose();
					return undefined;
				});
			},
			takeCommittedInputs: async (maxBytes) => {
				if (lifetime.sealed || !retained.committed || !inputs?.size) return undefined;
				const committed = inputs;
				inputs = undefined;
				return lifetime.admit(async () => {
					const branch = await createCommittedResourceInputs(action, sourceRoot, committed, maxBytes);
					if (!lifetime.sealed) return branch;
					await branch.dispose();
					return undefined;
				});
			},
			dispose() {
				inputs?.clear();
				return lifetime.dispose(async () => {
					if (reads !== "transferred") await snapshot.readInputs?.dispose();
					await release();
				});
			},
		};
	}
	private async commit(
		execution: SandboxExecutionDelta,
		inputs?: Map<string, ResourceInput>,
		privateView?: FilesystemReadView,
	): Promise<ToolSettlement> {
		this.assertOpen();
		const { changes } = execution;
		let release: (() => Promise<void>) | undefined;
		const commit = (async () => {
			const contents = await this.createContentPool().catch((error) => {
				throw effectCommitFailure(error, "recoverable");
			});
			release = contents?.retain();
			const readonlySource = !privateView && process.platform === "linux";
			let enteredLocks = false;
			return await withFilesystemReadView(privateView, async (view) => {
				enteredLocks = true;
				return withCommitLocks(
				changes,
				async () => {
					const staged = new Map<SandboxFileChange, string>();
					const descriptors = new Map<SandboxFileChange, FileHandle>();
					const baselines = new Map<
						SandboxWorkspaceChange,
						RegularFileState | SandboxDirectoryState | undefined
					>();
					const applied: SandboxWorkspaceChange[] = [];
					const createdDirectories: string[] = [];
					const parents = new Set<string>();
					const objects = new Map<
						string,
						{
							source: SandboxFileChange;
							write?: SandboxFileChange;
							handle?: FileHandle;
							mode?: number;
						}
					>();
					const openDescriptors = (phase: readonly SandboxWorkspaceChange[]) =>
						mapFilesystem(phase, async (change) => {
							const group = objects.get("1:" + change.target);
							const writing =
								change.kind !== "directory" && !change.validationOnly && change.operation && !change.object;
							if (writing && change.after === undefined)
								throw new Error("A content write cannot delete a file");
							if (change.kind !== "directory" && (group || (writing && change.before !== undefined))) {
								if (!(await view.stat(change.target)).isFile())
									throw new Error("file object predecessor is not regular");
								const descriptor = await open(
									change.target,
									(writing || group?.write ? fsConstants.O_RDWR : fsConstants.O_RDONLY) |
										(fsConstants.O_NOFOLLOW ?? 0) |
										(fsConstants.O_NONBLOCK ?? 0),
								);
								descriptors.set(change, descriptor);
								if (group) group.handle = descriptor;
							}
						});
					const verifyDescriptor = async (change: SandboxWorkspaceChange) => {
						const descriptor = change.kind !== "directory" && descriptors.get(change);
						if (descriptor) {
							const before = baselines.get(change) as RegularFileState | undefined;
							const identity = await descriptor.stat({ bigint: true });
							if (
								!before?.identity ||
								identity.nlink !== BigInt(change.aliases?.length ?? 1) ||
								!sameFilesystemIdentity(before.identity, identity)
							)
								throw new Error("file object predecessor changed: " + change.resource);
						}
					};
					let nativeStarted = false;
					try {
						// Nothing has moved yet: every target is checked at this one moment, over one walk of the directories they share.
						const capture = sharedWalk((target) => captureFilesystemEntry(target, undefined, view));
						await mapFilesystem(changes, (change) => assertCommitTarget(change, capture));
						for (const change of changes)
							if (change.kind !== "directory" && change.object) {
								const reference = change.object;
								const key = `${Number(reference.before)}:${reference.path}`;
								const source = changes.find((candidate) => candidate.target === reference.path);
								if (
									!source ||
									source.kind === "directory" ||
									change.after === undefined ||
									(reference.before
										? source.before === undefined
										: source.after === undefined || source.object)
								)
									throw new Error("file object anchor is unavailable");
								const group = objects.get(key) ?? { source };
								if (reference.before) {
									if (change.operation) {
										if (
											group.write &&
											(!sameContent(group.write.after, change.after) ||
												group.write.afterMode !== change.afterMode)
										)
											throw new Error("inconsistent object contents");
										group.write = change;
									} else if (!sameContent(source.before, change.after))
										throw new Error("object change lacks a write");
									if (source.beforeMode !== change.afterMode) {
										if (group.mode !== undefined && group.mode !== change.afterMode)
											throw new Error("inconsistent object permissions");
										group.mode = change.afterMode;
									}
								} else if (!sameContent(source.after, change.after) || source.afterMode !== change.afterMode)
									throw new Error("inconsistent linked contents");
								objects.set(key, group);
							}
						// Capture directories before writable file handles trigger OverlayFS copy-up and change their times.
						for (const directories of [true, false]) {
							const phase = changes.filter((change) => (change.kind === "directory") === directories);
							// Ambient adapters settle copy-up or read metadata with their handles held; qualified source views need no such preparation.
							if (!directories && !readonlySource) await openDescriptors(phase);
							await mapFilesystem(phase, async (change) => {
								// A file whose identity still stands for the bytes this change replaces needs no rereading to prove them.
								const unchanged =
									change.kind !== "directory" && change.beforeIdentity && change.before
										? await view.stat(change.target).then(
												(info) => (fileIdentity(info) === change.beforeIdentity ? info : undefined),
												() => undefined,
											)
										: undefined;
								const current = unchanged
									? {
											content: (change as SandboxFileChange).before!,
											mode: Number(unchanged.mode & 511n),
											identity: unchanged,
										}
									: change.kind === "directory"
										? await readSandboxDirectoryState(change.target, undefined, view)
										: await readRegularState(change.target, undefined, view, contents);
								baselines.set(change, current);
								if (!matchesSandboxBaseline(change, current))
									throw new Error(`resource changed before commit: ${change.resource}`);
								if (change.accessMode) await access(await view.realpath(change.target), change.accessMode);
								if (change.kind !== "directory" && change.aliases)
									await assertFileAliases(
										change.root,
										change.target,
										change.aliases,
										(current as RegularFileState | undefined)?.identity,
										view,
									);
								await verifyDescriptor(change);
							});
						}
						await view.verify();
						// Read-only source proofs finish before opening writable objects; every adapter validates before staging names.
						if (readonlySource) {
							await openDescriptors(changes.filter((change) => change.kind !== "directory"));
							await mapFilesystem(changes, verifyDescriptor);
						}
						await mapFilesystem(changes, async (change) => {
							if (
								!change.validationOnly &&
								change.kind !== "directory" &&
								!change.operation &&
								!change.object &&
								change.after !== undefined
							) {
								const stagingDir = change.before !== undefined ? path.dirname(change.target) : change.root;
								staged.set(change, await stageAtomicWrite(change.after, change.afterMode, stagingDir));
							}
						});
						await restoreModifiedTimes(
							[...staged].map(([change, temporary]) => [temporary, change.afterModified]),
						);
						// Pin every source name before any destination is removed or replaced; cycles use the same transaction.
						for (const change of changes)
							if (change.kind !== "directory" && change.object) {
								const reference = change.object;
								const group = objects.get(`${Number(reference.before)}:${reference.path}`)!;
								const prior = baselines.get(change) as RegularFileState | undefined;
								const sourceState = baselines.get(group.source) as RegularFileState | undefined;
								if (
									reference.before &&
									prior?.identity &&
									sourceState?.identity &&
									prior.identity.dev === sourceState.identity.dev &&
									prior.identity.ino === sourceState.identity.ino
								)
									continue;
								const source = reference.before ? reference.path : staged.get(group.source)!;
								const linkDir = change.before !== undefined ? path.dirname(change.target) : change.root;
								const temporary = path.join(linkDir, `${SANDBOX_STAGING_FILE_PREFIX}${randomUUID()}.tmp`);
								if (reference.before) nativeStarted = true;
								await link(source, temporary);
								staged.set(change, temporary);
								if (reference.before) {
									const linked = await view.stat(temporary);
									if (linked.dev !== sourceState!.identity!.dev || linked.ino !== sourceState!.identity!.ino)
										throw new Error("file object changed while linking");
								}
							}
						for (const group of objects.values())
							if (group.write || group.mode !== undefined) {
								nativeStarted = true;
								if (group.write) await writeContent(group.handle!, group.write.after!, group.source.before);
								if (group.mode !== undefined && process.platform !== "win32")
									await group.handle!.chmod(group.mode);
							}
						for (const change of orderWorkspaceChanges(
							changes.filter((change) => !change.validationOnly),
							(change) => ({
								change,
								depth: slash(change.resource).split("/").filter(Boolean).length,
								key: filesystemPathKey(change.target),
							}),
						)) {
							await assertCommitTarget(change, (target, read) => captureFilesystemEntry(target, read, view));
							if (change.kind === "directory") {
								if (!change.after) {
									await rmdir(change.target);
									applied.push(change);
								} else if (!change.before) {
									await createParentDirectories(
										change.root,
										change.target,
										view,
										createdDirectories,
										parents,
									);
									const mode = change.operation === "mkdir" ? undefined : change.after.mode;
									await mkdir(change.target, { mode });
									applied.push(change);
									if (mode !== undefined && process.platform !== "win32") await chmod(change.target, mode);
								} else if (process.platform !== "win32" && change.before.mode !== change.after.mode) {
									await chmod(change.target, change.after.mode);
									applied.push(change);
								}
								continue;
							}
							if (change.object && !staged.has(change)) continue;
							if (change.operation && !change.object) {
								// Native writes are authoritative from their first file effect; created parents still roll back.
								await createParentDirectories(change.root, change.target, view, createdDirectories, parents);
								let descriptor = descriptors.get(change);
								if (descriptor) {
									applied.push(change);
								} else {
									// Exclusive creation already gives an empty file; only existing files need truncation.
									descriptor = await open(change.target, "wx", 0o666);
									descriptors.set(change, descriptor);
									applied.push(change);
								}
								await writeContent(descriptor, change.after!, change.before);
								continue;
							}
							applied.push(change);
							const temporary = staged.get(change);
							if (temporary) {
								await createParentDirectories(change.root, change.target, view, createdDirectories, parents);
								const mode = resolveCommitMode(baselines.get(change) as RegularFileState | undefined, change);
								try {
									await replaceFile(temporary, change.target, mode);
								} catch (error) {
									if (
										process.platform !== "win32" ||
										!(change.object || change.aliases) ||
										!hasErrorCode(error, "EPERM")
									)
										throw error;
									// NTFS can deny replacement of an open name while allowing its unlink. Retained handles stay on the old object.
									nativeStarted = true;
									await unlink(change.target);
									await replaceFile(temporary, change.target, mode);
								}
								staged.delete(change);
							} else {
								await rm(change.target, { force: true });
							}
						}
						await restoreModifiedTimes(
							changes.flatMap((change) =>
								change.kind !== "directory" && change.operation
									? [[change.target, change.afterModified] as const]
									: [],
							),
						);
						let directoryBytes = 0;
						const createdEntries = new Map(
							(inputs ? changes : [])
								.filter((change) => change.kind === "directory" && change.operation && change.after)
								.map((change) => [change.target, [] as string[]]),
						);
						if (inputs)
							for (const change of changes)
								if (!change.validationOnly && change.after)
									createdEntries.get(path.dirname(change.target))?.push(path.basename(change.target));
						// Directories are read at once; what their listings retain is decided in order.
						const listed = await mapFilesystem(
							changes.filter(
								(change): change is SandboxDirectoryChange =>
									!change.validationOnly && change.kind === "directory" && !!change.after,
							),
							async (change) => ({
								change,
								names: await verifySandboxDirectoryAfter(change, view),
							}),
						);
						for (const { change, names: observed } of listed) {
							if (!inputs) continue;
							const names = observed ?? createdEntries.get(change.target);
							const bytes = names ? estimateStructuredBytes(names) : 0;
							const retain = directoryBytes + bytes <= speculativeConfig().filesystem.maxTreeBytes;
							if (retain) directoryBytes += bytes;
							inputs.set(change.target, { names: retain ? names : undefined });
						}
						try {
							await view.verify();
						} catch (error) {
							throw effectCommitFailure(error, nativeStarted || applied.length ? "poisoned" : "recoverable");
						}
					} catch (error) {
						inputs?.clear();
						if (
							nativeStarted ||
							isPoisonedEffectCommit(error) ||
							applied.some((change) => change.kind !== "directory" && (change.operation || change.aliases))
						) {
							throw effectCommitFailure(
								error,
								"poisoned",
								"native file write began; its effects cannot be safely replayed or rolled back",
							);
						}
						try {
							await restoreChanges(applied, baselines, view, contents);
							for (const directory of [...new Set(createdDirectories)].sort(
								(left, right) => right.length - left.length,
							)) {
								try {
									await rmdir(directory);
								} catch (error) {
									if (!isMissing(error)) throw error;
								}
							}
						} catch (rollbackError) {
							throw effectCommitFailure(
								new AggregateError([error, rollbackError], "sandbox commit and rollback both failed", {
									cause: error,
								}),
								"poisoned",
								"sandbox commit failed and the original workspace could not be fully restored",
							);
						}
						throw effectCommitFailure(error, "recoverable");
					} finally {
						const closed = await Promise.allSettled(
							[...descriptors.values()].map((descriptor) => descriptor.close()),
						);
						await Promise.all(
							[...staged.values()].map((temporary) => rm(temporary, { force: true }).catch(() => undefined)),
						);
						const failure = closed.find((result) => result.status === "rejected");
						if (failure)
							throw effectCommitFailure(
								failure.reason,
								"poisoned",
								"native file descriptor cleanup failed; completion is unknown",
							);
					}
					if (inputs)
						for (const change of changes)
							if (!change.validationOnly && (change.kind !== "directory" || !change.after))
								inputs.set(change.target, change.kind === "directory" ? null : (change.after ?? null));
					const mutatedRoots = new Set(changes.filter((c) => !c.validationOnly).map((c) => c.root));
					if (mutatedRoots.size && process.platform === "linux" && !this.lifetime.sealed)
						setImmediate(() => {
							for (const root of mutatedRoots) this.prewarm(root);
						});
					return execution.output;
				},
				view,
			);
			}).catch((error) => {
				throw enteredLocks ? error : effectCommitFailure(error, "recoverable");
			});
		})()
			.catch((error) => {
				throw effectCommitFailure(error, "poisoned");
			})
			.finally(() => release?.());
		return this.lifetime.track(commit);
	}
	async fork(options: SandboxWorkspaceBranchOptions): Promise<WorldBranch<ToolSettlement>> {
		this.assertOpen();
		const sourceRoot = path.resolve(options.cwd);
		const parent = this.checkpoint(options.parentCheckpoint, sourceRoot);
		return this.createBranch(
			await this.capture(options, parent),
			sourceRoot,
			options.action,
			parent,
			options.validate,
		);
	}
	async capture(
		options: Omit<SandboxWorkspaceBranchOptions, "action" | "parentCheckpoint">,
		parent?: WorkspaceCheckpoint,
		processDirectories?: WorkspaceDirectoryReads,
	): Promise<WorkspaceExecutionSnapshot> {
		this.assertOpen();
		const sourceRoot = path.resolve(options.cwd);
		const ancestors: SandboxWorkspaceChange[] = [];
		for (let checkpoint = parent; checkpoint; checkpoint = checkpoint.parent)
			ancestors.push(...checkpoint.changes);
		const releaseParent = retainWorkspaceChanges(ancestors);
		let capturedSnapshot: WorkspaceExecutionSnapshot | undefined;
		try {
			const resolvedDriver = await this.resolveDriver(
				options.driver === "auto" || options.driver === undefined
					? { ...options, driver: "in_memory" }
					: options,
			);
			return await this.withPrivateWorkspace(
				sourceRoot,
				resolvedDriver.driver,
				options,
				async (workspace) => {
					const runCapture = async () => {
					options.signal?.throwIfAborted();
					const before = parent
						? await captureSandboxStructure(workspace, true, options.signal)
						: workspace.initialStructure;
					options.signal?.throwIfAborted();
					const result = await options.execute(workspace);
					options.signal?.throwIfAborted();
					const captured =
						"output" in result
							? result
							: {
									output: result,
									changes: await captureWorkspaceChanges(workspace, before),
								};
					const changes = ownSandboxChanges(
						(await options.afterCapture?.(workspace, captured)) ?? captured.changes,
					);
					if (workspace.processCoverage) {
						if (changes.some((change) => !change.validationOnly)) workspace.processCoverage.observeWrite();
						const plan = workspace.processCoverage.plan();
						if (plan)
							throw new UnprovenWorkspaceRead("workspace observation requires another private capture", plan);
						if (!parent && options.adoptable !== false) {
							const result = await options.validate?.();
							if (result?.status !== "valid")
								throw new UnprovenWorkspaceRead(
									result?.cause?.detail ?? result?.cause?.code ?? "private execution is unproven",
								);
						}
					}
					return (capturedSnapshot = {
						output: captured.output,
						changes,
						executionMetrics: { ...options.executionMetrics?.() },
						dispose: retainWorkspaceChanges([...changes, ...ancestors]),
					});
					};
					return resolvedDriver.driver === "in_memory"
						? withRetainedFilesystemReadView(runCapture)
						: runCapture();
				},
				parent,
				processDirectories,
			);
		} catch (error) {
			await capturedSnapshot?.dispose?.();
			throw error;
		} finally {
			await releaseParent();
		}
	}
	private trackBackground(task: Promise<unknown>): void {
		const tracked = task.then(() => undefined, () => undefined);
		this.stagingTasks.add(tracked);
		void tracked.finally(() => {
			this.stagingTasks.delete(tracked);
		});
	}
	private invalidateStagedOverlays(watchKey: string): void {
		const controller = this.stagingControllers.get(watchKey);
		if (controller) {
			this.stagingControllers.delete(watchKey);
			controller.abort();
		}
		const staged = this.stagedOverlays.get(watchKey);
		if (!staged?.length) return;
		this.stagedOverlays.delete(watchKey);
		for (const item of staged) this.trackBackground(item.close());
	}
	private sharedAtimeShield(
		sourceRoot: string,
		baseline: SourceBaselineEntry,
		signal?: AbortSignal,
	): Promise<SharedLiveOverlayAtimeShield | undefined> {
		if (!baseline.atimeShield) {
			baseline.atimeShield = (async () => {
				if (!LINUX_O_NOATIME) return undefined;
				const shieldRoot = await mkdtemp(path.join(speculativeTempDir(), "pi-workspace-shield-"));
				try {
					const built = await prepareLiveOverlayAtimeShield(
						sourceRoot,
						shieldRoot,
						baseline.original,
						baseline.captured.files,
					);
					if (!built) {
						await removeOwnedTree(shieldRoot).catch(() => {});
						return undefined;
					}
					const shared = createSharedAtimeShield(built, () => removeOwnedTree(shieldRoot).catch(() => {}));
					baseline.resolvedAtimeShield = shared;
					return shared;
				} catch {
					await removeOwnedTree(shieldRoot).catch(() => {});
					return undefined;
				}
			})();
		}
		return signal
			? waitForCompletion(baseline.atimeShield, signal).then((res) => {
					signal.throwIfAborted();
					return res.status === "completed" ? res.value : undefined;
				})
			: baseline.atimeShield;
	}
	private async mountLiveOverlayBase(
		sourceRoot: string,
		input: {
			readonly captured: WorkspaceCapturedVersions;
			readonly original: ReadonlyMap<string, BigIntStats>;
			readonly baseline?: SourceBaselineEntry;
		},
		overlayOpts: LinuxOverlayfsOptions,
		leases: LeaseScope,
		signal?: AbortSignal,
	) {
		const root = leases.adopt(await mkdtemp(path.join(speculativeTempDir(), "pi-workspace-")), (dir) => removeOwnedTree(dir));
		const processRoot = path.join(root, "process");
		await mkdir(processRoot);
		let atimeShield: LiveOverlayAtimeShield | undefined;
		if (input.baseline) {
			const shared = await this.sharedAtimeShield(sourceRoot, input.baseline, signal);
			const releaseShield = shared?.retain();
			if (shared && releaseShield) {
				leases.defer(releaseShield);
				atimeShield = shared;
			}
		}
		if (!atimeShield) {
			atimeShield = await prepareLiveOverlayAtimeShield(
				sourceRoot,
				path.join(root, "shield"),
				input.original,
				input.captured.files,
				signal,
			);
		}
		signal?.throwIfAborted();
		const overlay = leases.adopt(
			await mountLinuxOverlayfs({
				lowerRoot: sourceRoot,
				extraLowerDirs: atimeShield ? atimeShield.roots : undefined,
				privateRoot: root,
				options: overlayOpts,
				capabilityRegistry: this.overlayfsCapabilities,
			}),
			(mount) => mount.close(),
		);
		const pins: Awaited<ReturnType<typeof pinFilesystemObject>>[] = [];
		leases.defer(() => settleFilesystem(pins, (handle) => handle.close()));
		const pinObject = async (target: string) => {
			const handle = await pinFilesystemObject(target);
			pins.push(handle);
			return handle.stat;
		};
		const pinObjectSync = (target: string) => {
			const handle = pinFilesystemObjectSync(target);
			pins.push(handle);
			return handle.stat;
		};
		const overlayRootStat = await lstat(overlay.root, { bigint: true });
		if (!(await canSynthesizeLiveOverlay(overlay.root, input.original, overlayRootStat, atimeShield?.paths)))
			return undefined;
		return { root, processRoot, overlay, overlayRootStat, atimeShield, pinObject, pinObjectSync };
	}
	private async finalizeLiveOverlay(
		sourceRoot: string,
		base: NonNullable<Awaited<ReturnType<WorkspaceSandboxService["mountLiveOverlayBase"]>>>,
		input: {
			readonly captured: WorkspaceCapturedVersions;
			readonly original: ReadonlyMap<string, BigIntStats>;
			readonly liveOverlayCache: LiveOverlayBaselineCache;
		},
		native: boolean,
		signal?: AbortSignal,
	) {
		const preseeded = await collectPreseededOverlayStats(
			sourceRoot,
			base.overlay.root,
			base.overlay.upperRoot,
			base.overlayRootStat,
			input.original,
			signal,
			base.atimeShield,
		);
		if (signal?.aborted) return undefined;
		const metadata = await preserveLiveOverlayMetadata(
			sourceRoot,
			base.overlay.root,
			base.overlay.upperRoot,
			base.processRoot,
			native,
			input.original,
			base.overlayRootStat,
			input.liveOverlayCache,
			preseeded?.stats,
			preseeded?.sources,
			preseeded?.synthesizedShield,
			base.pinObject,
			base.pinObjectSync,
			signal,
		);
		let initialStructure = await synthesizeLiveOverlayStructure(
			base.overlay.root,
			input.captured.snapshot,
			input.original,
			base.overlayRootStat,
			input.liveOverlayCache,
			preseeded?.stats,
			preseeded?.synthesizedShield,
			signal,
		);
		if (preseeded?.hasUpper) {
			initialStructure = await createOverlayStructureCapture(base.overlay.root, {
				baseline: initialStructure,
				device: String(base.overlayRootStat.dev),
				upperRoot: base.overlay.upperRoot,
			})();
		}
		const clock = { path: base.overlay.upperRoot, links: 0 as const, roots: [base.overlay.upperRoot, base.overlay.workRoot] };
		const clockHandle = await openWorkspaceChangeClock({ sandboxRoot: base.overlay.root, clock });
		try {
			await advanceWorkspaceChangeClock(clockHandle, initialStructure);
		} finally {
			await clockHandle.handle.close();
		}
		return {
			root: base.root,
			processRoot: base.processRoot,
			overlay: base.overlay,
			overlayRootStat: base.overlayRootStat,
			metadata,
			initialStructure,
		};
	}
	private async mountFastLiveOverlay(
		sourceRoot: string,
		input: {
			readonly captured: WorkspaceCapturedVersions;
			readonly original: ReadonlyMap<string, BigIntStats>;
			readonly liveOverlayCache: LiveOverlayBaselineCache;
			readonly baseline?: SourceBaselineEntry;
		},
		overlayOpts: LinuxOverlayfsOptions,
		leases: LeaseScope,
		native: boolean,
		signal?: AbortSignal,
	) {
		const base = await this.mountLiveOverlayBase(sourceRoot, input, overlayOpts, leases, signal);
		if (!base || signal?.aborted) return undefined;
		return this.finalizeLiveOverlay(sourceRoot, base, input, native, signal);
	}
	private scheduleStageLiveOverlay(sourceRoot: string, watchKey: string): void {
		if (process.platform !== "linux" || this.lifetime.sealed) return;
		const cachedBaseline = this.sourceBaselines.get(watchKey);
		const overlayOpts = this.liveOverlayOptions.get(watchKey);
		if (
			!cachedBaseline ||
			!overlayOpts ||
			!cachedBaseline.liveOverlayCache ||
			!cachedBaseline.captured.snapshot.complete ||
			!cachedBaseline.baselineCursor?.watching
		)
			return;
		const refreshIfStale = (versions: ResourceVersionManager | undefined): boolean => {
			if (!versions || cachedBaseline.baselineCursor?.manager !== versions) return false;
			const delta = versions.changesSince(cachedBaseline.baselineCursor);
			if (!delta.uncertain && delta.paths.length === 0) return false;
			this.invalidateStagedOverlays(watchKey);
			if (!this.baselineWarmups.has(watchKey))
				this.trackBackground(
					this.warmLiveOverlayBaseline(sourceRoot, undefined, true).then(() => {
						if (this.sourceBaselines.get(watchKey) !== cachedBaseline && !this.lifetime.sealed)
							setImmediate(() => this.scheduleStageLiveOverlay(sourceRoot, watchKey));
					}),
				);
			return true;
		};
		if (refreshIfStale(this.watchers.get(watchKey))) return;
		const ready = this.stagedOverlays.get(watchKey)?.length ?? 0;
		const active = this.stagingInFlight.get(watchKey) ?? 0;
		if (active > 0 || ready >= WORKSPACE_SANDBOX_CACHE_POLICY.maxStagedLiveOverlays) return;
		let controller = this.stagingControllers.get(watchKey);
		if (!controller || controller.signal.aborted) {
			controller = new AbortController();
			this.stagingControllers.set(watchKey, controller);
		}
		const signal = controller.signal;
		this.stagingInFlight.set(watchKey, active + 1);
		const task = (async () => {
			const stagedLeases = new LeaseScope();
			let stored = false;
			try {
				if (signal.aborted || this.lifetime.sealed || this.sourceBaselines.get(watchKey) !== cachedBaseline) return;
				const versions = this.getWatcher(sourceRoot);
				if (cachedBaseline.baselineCursor?.manager !== versions || refreshIfStale(versions)) return;
				const cursor = await versions.observeChanges();
				stagedLeases.adopt(cursor, (item) => item.release());
				if (!cursor.watching || signal.aborted || this.lifetime.sealed) return;
				const mounted = await this.mountLiveOverlayBase(
					sourceRoot,
					{
						captured: cachedBaseline.captured,
						original: cachedBaseline.original,
						baseline: cachedBaseline,
					},
					overlayOpts,
					stagedLeases,
					signal,
				);
				const postDelta = versions.changesSince(cursor);
				if (
					!mounted ||
					signal.aborted ||
					this.lifetime.sealed ||
					this.sourceBaselines.get(watchKey) !== cachedBaseline ||
					postDelta.uncertain ||
					postDelta.paths.length > 0
				)
					return;
				let pool = this.stagedOverlays.get(watchKey);
				if (!pool) this.stagedOverlays.set(watchKey, (pool = []));
				if (pool.length >= WORKSPACE_SANDBOX_CACHE_POLICY.maxStagedLiveOverlays) return;
				pool.push({
					baseline: cachedBaseline,
					versions,
					cursor,
					...mounted,
					leases: stagedLeases,
					close: () => stagedLeases.dispose(),
				});
				stored = true;
			} catch {
				// Best-effort background warmup; normal on-demand capture remains authoritative.
			} finally {
				if (!stored) await stagedLeases.dispose().catch(() => {});
				const current = (this.stagingInFlight.get(watchKey) ?? 1) - 1;
				if (current <= 0) this.stagingInFlight.delete(watchKey);
				else this.stagingInFlight.set(watchKey, current);
				if (
					stored &&
					!signal.aborted &&
					!this.lifetime.sealed &&
					(this.stagedOverlays.get(watchKey)?.length ?? 0) < WORKSPACE_SANDBOX_CACHE_POLICY.maxStagedLiveOverlays
				)
					setImmediate(() => this.scheduleStageLiveOverlay(sourceRoot, watchKey));
			}
		})();
		this.trackBackground(task);
	}
	private async claimStagedLiveOverlay(
		sourceRoot: string,
		watchKey: string,
		versions: ResourceVersionManager,
		cachedBaseline: SourceBaselineEntry,
		native: boolean,
		signal?: AbortSignal,
	): Promise<
		| (Awaited<ReturnType<WorkspaceSandboxService["finalizeLiveOverlay"]>> & {
				readonly cursor: ResourceVersionToken;
				readonly leases: LeaseScope;
		  })
		| undefined
	> {
		const pool = this.stagedOverlays.get(watchKey);
		if (!pool?.length) return undefined;
		while (pool.length) {
			const staged = pool.shift()!;
			if (!pool.length) this.stagedOverlays.delete(watchKey);
			let usable = false;
			try {
				if (staged.baseline === cachedBaseline && staged.versions === versions && staged.cursor.watching) {
					const delta = versions.changesSince(staged.cursor);
					if (!delta.uncertain && delta.paths.length === 0) {
						const curOvl = await lstat(staged.overlay.root, { bigint: true });
						usable = curOvl.dev === staged.overlayRootStat.dev && curOvl.ino === staged.overlayRootStat.ino;
					}
				}
			} catch {
				usable = false;
			}
			if (usable) {
				try {
					const finalized = await this.finalizeLiveOverlay(
						sourceRoot,
						staged,
						{
							captured: cachedBaseline.captured,
							original: cachedBaseline.original,
							liveOverlayCache: cachedBaseline.liveOverlayCache!,
						},
						native,
						signal,
					);
					if (finalized) return { ...finalized, cursor: staged.cursor, leases: staged.leases };
				} catch {
					// Fall through to release this staged mount and try the next one or mount fresh.
				}
			}
			this.trackBackground(staged.close());
		}
		return undefined;
	}
	private storeSourceBaseline(
		watchKey: string,
		entry: {
			readonly capturedAtMs: number;
			readonly maxTreeBytes: number;
			readonly excludesKey: string;
			readonly hasContent: boolean;
			readonly captured: WorkspaceCapturedVersions;
			readonly original: ReadonlyMap<string, BigIntStats>;
			readonly liveOverlayCache?: LiveOverlayBaselineCache;
			readonly baselineCursor?: ResourceVersionToken;
			readonly pools: readonly ContentChunkPool[];
			readonly atimeShield?: SharedLiveOverlayAtimeShield;
		},
	): SourceBaselineEntry | undefined {
		if (this.lifetime.sealed) {
			if (entry.baselineCursor) void Promise.resolve(entry.baselineCursor.release()).catch(() => {});
			if (entry.atimeShield) void entry.atimeShield.releaseOwner().catch(() => {});
			return undefined;
		}
		this.invalidateStagedOverlays(watchKey);
		const releases = entry.pools.map((pool) => pool.retain());
		const priorCached = this.sourceBaselines.get(watchKey);
		if (priorCached) void priorCached.release().catch(() => {});
		const { atimeShield: initialShield, ...rest } = entry;
		const stored: SourceBaselineEntry = {
			...rest,
			...(initialShield
				? { atimeShield: Promise.resolve(initialShield), resolvedAtimeShield: initialShield }
				: {}),
			release: async () => {
				const shield = await stored.atimeShield?.catch(() => undefined);
				await Promise.allSettled([
					...releases.map((fn) => fn()),
					...(entry.baselineCursor ? [Promise.resolve(entry.baselineCursor.release())] : []),
					...(shield ? [shield.releaseOwner()] : []),
				]);
			},
		};
		this.sourceBaselines.set(watchKey, stored);
		if (this.sourceBaselines.size > WORKSPACE_SANDBOX_CACHE_POLICY.maxSourceBaselines) {
			const oldestKey = this.sourceBaselines.keys().next().value!;
			this.invalidateStagedOverlays(oldestKey);
			const evicted = this.sourceBaselines.get(oldestKey);
			this.sourceBaselines.delete(oldestKey);
			void evicted?.release().catch(() => {});
		}
		return stored;
	}
	private classifyWatchedBaselineDelta(
		sourceRoot: string,
		cachedBaseline: SourceBaselineEntry,
		versions: ResourceVersionManager,
		excludes: readonly string[],
	): SourceBaselineScan | undefined {
		if (!cachedBaseline.baselineCursor?.watching || cachedBaseline.baselineCursor.manager !== versions)
			return undefined;
		const watched = versions.changesSince(cachedBaseline.baselineCursor);
		if (!watched.uncertain && watched.paths.length === 0) return "unchanged";
		if (watched.uncertain || watched.paths.length > WORKSPACE_SANDBOX_CACHE_POLICY.maxIncrementalDirtyEntries)
			return undefined;
		const dirtyDirSet = new Set<string>();
		const dirtyFileSet = new Set<string>();
		for (const changedPath of watched.paths) {
			const rel = relativeFilesystemPath(sourceRoot, changedPath);
			if (rel === undefined) continue;
			if (rel && rel.split(path.sep).some((seg) => excludes.includes(seg))) continue;
			const prior = cachedBaseline.captured.entries.get(rel);
			if (!prior) {
				const parentRel = rel ? path.dirname(rel) : "";
				const normalizedParent = parentRel === "." ? "" : parentRel;
				if (cachedBaseline.captured.entries.get(normalizedParent)?.entry.kind === "directory") {
					dirtyDirSet.add(normalizedParent);
				} else {
					return undefined;
				}
			} else if (prior.entry.kind === "symlink" || prior.entry.kind === "unsupported") {
				return undefined;
			} else if (prior.entry.kind === "directory") {
				dirtyDirSet.add(rel);
			} else {
				dirtyFileSet.add(rel);
			}
		}
		if (dirtyDirSet.size + dirtyFileSet.size > WORKSPACE_SANDBOX_CACHE_POLICY.maxIncrementalDirtyEntries)
			return undefined;
		return dirtyDirSet.size || dirtyFileSet.size
			? { dirtyDirs: [...dirtyDirSet], dirtyFiles: [...dirtyFileSet] }
			: "unchanged";
	}
	private warmLiveOverlayBaseline(sourceRoot: string, signal?: AbortSignal, refreshStale = false): Promise<void> {
		const watchKey = filesystemPathKey(sourceRoot);
		const existing = this.baselineWarmups.get(watchKey);
		if (existing) return existing;
		const configured = speculativeConfig().filesystem;
		const excludesKey = configured.excludes.join("\0");
		const cached = this.sourceBaselines.get(watchKey);
		const matchesConfig =
			cached && cached.maxTreeBytes === configured.maxTreeBytes && cached.excludesKey === excludesKey;
		if (matchesConfig && !refreshStale) return Promise.resolve();
		const task = (async () => {
			signal?.throwIfAborted();
			const versions = process.platform === "linux" ? this.getWatcher(sourceRoot) : undefined;
			let scan: SourceBaselineScan = "full";
			if (matchesConfig && versions) {
				const fastScan = this.classifyWatchedBaselineDelta(sourceRoot, cached, versions, configured.excludes);
				if (fastScan === "unchanged") return;
				scan =
					fastScan ??
					(await scanSourceBaselineChanges(sourceRoot, cached.captured, cached.capturedAtMs, signal));
				if (scan === "unchanged") return;
			}
			let baselineCursor: ResourceVersionToken | undefined;
			if (versions) {
				const token = await versions.observeChanges().catch(() => undefined);
				if (token?.watching) baselineCursor = token;
				else if (token) await Promise.resolve(token.release()).catch(() => {});
			}
			let captured: WorkspaceCapturedVersions | undefined;
			let original: ReadonlyMap<string, BigIntStats> | undefined;
			let liveOverlayCache: LiveOverlayBaselineCache | undefined;
			let extendedShield: SharedLiveOverlayAtimeShield | undefined;
			let capturedAtMs = Date.now();
			try {
			if (matchesConfig && typeof scan === "object") {
				const refreshed = await withFilesystemReadView(undefined, (view) =>
					refreshSourceBaseline(
						sourceRoot,
						cached.captured,
						scan,
						configured.excludes,
						configured.maxTreeEntries,
						configured.maxTreeBytes,
						view,
						undefined,
						undefined,
						undefined,
						signal,
						false,
					),
				).catch(() => undefined);
				if (refreshed) {
					captured = refreshed.captured;
					capturedAtMs = refreshed.capturedAtMs;
					const patched = patchLiveOverlayCache(
						cached.original,
						cached.liveOverlayCache,
						refreshed.captured,
						refreshed.changed,
						refreshed.removed,
					);
					original = patched.original;
					liveOverlayCache = patched.cache;
					if (cached.resolvedAtimeShield) {
						this.invalidateStagedOverlays(watchKey);
						extendedShield = await extendSharedAtimeShield(
							sourceRoot,
							cached.resolvedAtimeShield,
							refreshed.captured,
							patched.original,
							refreshed.changed,
							refreshed.removed,
							signal,
						).catch(() => undefined);
					}
				}
			}
			if (!captured) {
				capturedAtMs = Date.now();
				captured = await new WorkspaceStructureCapture(sourceRoot, { signal }).captureVersions().catch((error: unknown) => {
					if (error instanceof WorkspaceSizeLimit && error.paths.length)
						this.oversize = { root: sourceRoot, witness: error };
					throw error;
				});
			}
			signal?.throwIfAborted();
			if (!captured.snapshot.complete || this.lifetime.sealed) {
				if (baselineCursor) await Promise.resolve(baselineCursor.release()).catch(() => {});
				return;
			}
			original ??= new Map([...captured.entries].map(([name, item]) => [name, item.captured.info]));
			liveOverlayCache ??= buildLiveOverlayCache(original, captured.snapshot);
			const shieldToStore = extendedShield;
			extendedShield = undefined;
			this.storeSourceBaseline(watchKey, {
				capturedAtMs,
				maxTreeBytes: configured.maxTreeBytes,
				excludesKey,
				hasContent: false,
				captured,
				original,
				liveOverlayCache,
				baselineCursor,
				pools: [],
				atimeShield: shieldToStore,
			});
			} finally {
				if (extendedShield) await extendedShield.releaseOwner().catch(() => {});
			}
		})()
			.catch(() => undefined)
			.finally(() => {
				if (this.baselineWarmups.get(watchKey) === task) this.baselineWarmups.delete(watchKey);
			});
		this.baselineWarmups.set(watchKey, task);
		return task;
	}
	async prepare(
		cwd: string,
		options: PrepareSandboxWorkspaceOptions = {},
	): Promise<QualifiedWorkspaceSandboxDriver> {
		this.assertOpen();
		options.signal?.throwIfAborted();
		const qualified = await this.resolveDriver(options);
		const sourceRoot = path.resolve(cwd);
		if (!(await lstat(sourceRoot)).isDirectory()) throw new Error("workspace root is not a directory");
		options.signal?.throwIfAborted();
		if (qualified.driver === "overlayfs" && options.liveLower && process.platform === "linux") {
			const watchKey = filesystemPathKey(sourceRoot);
			this.liveOverlayOptions.set(watchKey, {
				overlayfsBinary: options.overlayfsBinary,
				fusermountBinary: options.fusermountBinary,
			});
			await this.warmLiveOverlayBaseline(sourceRoot, options.signal);
			this.scheduleStageLiveOverlay(sourceRoot, watchKey);
		}
		return Object.freeze(qualified);
	}
	private inMemoryAncestorOverlay(parent: WorkspaceCheckpoint): {
		readonly overlay: Map<string, { readonly content: ContentVersion; readonly mode: number }>;
		readonly ancestors: readonly SandboxWorkspaceChange[];
	} | undefined {
		const lineage: WorkspaceCheckpoint[] = [];
		for (let current: WorkspaceCheckpoint | undefined = parent; current; current = current.parent) {
			if (current.committed) break;
			lineage.push(current);
		}
		const overlay = new Map<string, { readonly content: ContentVersion; readonly mode: number }>();
		const ancestors: SandboxWorkspaceChange[] = [];
		for (const ancestor of lineage.reverse()) {
			for (const change of ancestor.changes) {
				if (change.validationOnly) continue;
				// Only pure in-place regular-file content updates keep directory listings, symlinks, modes, and existence intact.
				if (
					change.kind === "directory" ||
					change.operation !== "write_contents" ||
					change.before === undefined ||
					change.after === undefined ||
					change.beforeMode === undefined ||
					change.object !== undefined ||
					change.aliases !== undefined ||
					change.afterMode !== undefined ||
					change.afterModified !== undefined
				)
					return undefined;
				ancestors.push(change);
				overlay.set(filesystemPathKey(change.target), { content: change.after, mode: change.beforeMode });
			}
		}
		return { overlay, ancestors };
	}
	private async executeMutation(
		context: SpeculativeToolExecutionContext,
		options: WorkspaceSandboxOptions,
	): Promise<WorldBranch<ToolSettlement>> {
		const execute = (context.action.executionContext as ToolInvocation | undefined)?.filesystem;
		if (!execute) throw new Error("Workspace execution requires an explicitly bound filesystem operation");
		const sourceRoot = path.resolve(context.cwd);
		const parent = this.checkpoint(context.parentCheckpoint, sourceRoot);
		// Root and pure in-place chained mutations keep writes in memory; hard links and structural ancestors need a private workspace.
		if (options.inPlaceMutations !== false) {
			const inherited = parent ? this.inMemoryAncestorOverlay(parent) : { overlay: undefined, ancestors: undefined };
			if (inherited) {
				const releaseAncestors = inherited.ancestors?.length ? retainWorkspaceChanges(inherited.ancestors) : undefined;
				try {
					return this.createBranch(
						await this.executeFilesystemMutation(context, execute, undefined, inherited.overlay, inherited.ancestors),
						sourceRoot,
						context.action,
						parent,
					);
				} catch (error) {
					if (error !== LINKED_INPUT) throw error;
				} finally {
					await releaseAncestors?.();
				}
			}
		}
		return this.fork({
			cwd: sourceRoot,
			action: context.action,
			parentCheckpoint: context.parentCheckpoint,
			...options,
			execute: (workspace) => this.executeFilesystemMutation(context, execute, workspace),
		});
	}
	/** Both substrates capture the same operation delta; only a private workspace performs speculative writes. */
	private async executeFilesystemMutation(
		context: SpeculativeToolExecutionContext,
		execute: NonNullable<ToolInvocation["filesystem"]>,
		workspace?: SandboxWorkspaceContext,
		overlay?: InMemoryFileOverlay,
		ancestors?: readonly SandboxWorkspaceChange[],
	): Promise<WorkspaceExecutionSnapshot> {
		const contents = workspace?.contents ?? (await this.createContentPool());
		const release = contents?.retain();
		let readVersions: ResourceVersionToken[] = [];
		const store = (await this.storage)?.store;
		const session = store
			? new ResourceInputSession({ store }, speculativeConfig().runtime.resourceCacheMaxBytes)
			: undefined;
		return withFilesystemReadView(undefined, async (source) => {
			const sourceRoot = path.resolve(context.cwd);
			await using privateReads = workspace ? FilesystemReadView.ambient() : undefined;
			const view = privateReads ?? source;
			const changes = new Map<string, SandboxWorkspaceChange>();
			const lifetime = new RuntimeLifecycleLane();
			let bytes = 0;
			let failure:
				| {
						error: unknown;
				  }
				| undefined;
			let namespace: Promise<WorkspaceStructureSnapshot> | undefined;
			// A request the tool swallowed still fails the run; requests after it returns are refused.
			const track = <T>(run: () => Promise<T>): Promise<T> =>
				lifetime.admit(async () => {
					try {
						context.signal.throwIfAborted();
						return await run();
					} catch (error) {
						failure ??= { error };
						throw error;
					}
				});
			const record = (key: string, change: SandboxWorkspaceChange) => {
				const retained = bytes - sandboxChangeBytes(changes.get(key)) + sandboxChangeBytes(change);
				if (
					retained > speculativeConfig().filesystem.maxTreeBytes ||
					(!changes.has(key) && changes.size >= speculativeConfig().filesystem.maxTreeEntries)
				)
					throw new Error("Workspace operation exceeds its capture budget");
				changes.set(key, change);
				bytes = retained;
			};
			const located = async (logical: string) => {
				const relative = relativeFilesystemPath(sourceRoot, logical);
				if (relative === undefined || isSnapshotExcluded(slash(relative)))
					throw new Error("Filesystem operation is outside the workspace view");
				const target = path.resolve(sourceRoot, relative);
				const file = path.resolve(workspace?.sandboxRoot ?? sourceRoot, relative);
				await assertNoSymlinkPath(sourceRoot, target, (target, read) =>
					captureFilesystemEntry(target, read, source),
				);
				if (workspace)
					await assertNoSymlinkPath(workspace.sandboxRoot, file, (target, read) =>
						captureFilesystemEntry(target, read, view),
					);
				context.signal.throwIfAborted();
				return {
					file,
					key: filesystemPathKey(target),
					root: sourceRoot,
					target,
					resource: slash(relative),
				};
			};
			const fileInput = async (logical: string) => {
				const { file, key, ...identity } = await located(logical);
				const previous = changes.get(key);
				if (previous?.kind === "directory") throw new Error("Workspace file input changed type");
				// Reuse the preimage until a private write requires reading the new physical state.
				const inherited = !previous && !workspace ? overlay?.get(key) : undefined;
				if (inherited) {
					const disk = await view.stat(file).catch(ignoreMissing);
					if (!disk?.isFile() || disk.nlink > 1n) throw LINKED_INPUT;
				}
				const before =
					previous && (!workspace || previous.validationOnly)
						? previous.before === undefined
							? undefined
							: { content: previous.before, mode: previous.beforeMode! }
						: inherited
							? { content: inherited.content, mode: inherited.mode }
							: await readRegularState(file, undefined, view, contents);
				let aliases: readonly string[] | undefined;
				if (!previous && before && "identity" in before && before.identity && before.identity.nlink > 1n) {
					if (!workspace) throw LINKED_INPUT;
					const snapshot = await (namespace ??= workspace.structure.capture());
					const entry = snapshot.entries.get(path.relative(workspace.sandboxRoot, file));
					if (
						!snapshot.complete ||
						entry?.kind !== "file" ||
						entry.aliases?.length !== Number(before.identity.nlink)
					)
						throw new Error("workspace file alias namespace is not closed");
					aliases = entry.aliases.map((name) =>
						path.resolve(sourceRoot, path.relative(workspace.sandboxRoot, name)),
					);
				}
				const captured: SandboxFileChange = previous ?? {
					...identity,
					validationOnly: true,
					before: before?.content,
					beforeMode: before?.mode,
					...(aliases ? { aliases } : {}),
				};
				record(key, captured);
				return {
					file,
					key,
					captured,
					content: !workspace && !captured.validationOnly ? captured.after : before?.content,
				};
			};
			const directoryInput = async (logical: string) => {
				const { file, key, ...identity } = await located(logical);
				const previous = changes.get(key);
				if (previous && previous.kind !== "directory")
					throw new Error("Workspace directory input changed type");
				const before =
					previous && !workspace
						? (previous.before ?? previous.after)
						: await readSandboxDirectoryState(file, undefined, view);
				// An in-memory mkdir needs only existence; a private mkdir captures its actual final directory state below.
				if (!previous)
					record(key, {
						...identity,
						kind: "directory",
						before,
						...(before
							? { validationOnly: true }
							: {
									operation: "mkdir",
									...(!workspace
										? {
												after: {
													entriesDigest: directoryEntriesDigest([]),
													mode: 0o755,
													uid: 0,
													gid: 0,
												},
											}
										: {}),
								}),
					});
				return { file, key, before };
			};
			const input = async (logical: string) => {
				const { file, key } = await located(logical);
				const known = changes.get(key);
				const directory =
					!workspace && known
						? known.kind === "directory"
						: (await view.stat(file).catch(ignoreMissing))?.isDirectory();
				const exists = directory
					? (await directoryInput(logical)).before !== undefined
					: (await fileInput(logical)).content !== undefined;
				return { file, key, exists };
			};
			let output: ToolSettlement;
			const operations: ToolFilesystemOperations = {
				readFile: (logical, limit) =>
					track(async () => {
						const { content } = await fileInput(logical);
						if (content === undefined) throw new Error("Workspace input does not exist");
						return readContent(content, 0, Math.min(content.byteLength, limit ?? content.byteLength));
					}),
				access: (logical, writable) =>
					track(async () => {
						const { file, key } = await input(logical);
						const mode = fsConstants.R_OK | (writable ? fsConstants.W_OK : 0);
						const captured = changes.get(key)!;
						assertExistingInputPolicy(captured);
						await access(await view.realpath(file), mode);
						if (captured.before !== undefined)
							record(key, {
								...captured,
								accessMode: (captured.accessMode ?? 0) | mode,
							});
					}),
				exists: (logical) => track(async () => (await input(logical)).exists),
				writeFile: (logical, content) =>
					track(async () => {
						const { file, key, captured } = await fileInput(logical);
						// Even an equal-content native write performs permission checks and touches the inode.
						record(key, {
							...captured,
							accessMode: changes.get(key)?.accessMode,
							validationOnly: undefined,
							after: contents ? await captureContent(contents, content) : Buffer.from(content),
							operation: "write_contents",
						});
						if (workspace) await writeFile(file, content, "utf8");
					}),
				mkdir: (logical) =>
					track(async () => {
						for (let directory = path.resolve(logical); ; directory = path.dirname(directory)) {
							if ((await directoryInput(directory)).before || directory === sourceRoot) break;
						}
						if (workspace) await mkdir((await located(logical)).file, { recursive: true });
					}),
				stat: (logical, fields, includeSize = true) =>
					track(async () => {
						const { file, key, exists } = await input(logical);
						if (!exists)
							throw Object.assign(new Error("Workspace input does not exist"), {
								code: "ENOENT",
							});
						const known = changes.get(key)!;
						if (!workspace && known.kind !== "directory" && (!known.validationOnly || overlay?.has(key)))
							return {
								isDirectory: () => false,
								type: "file",
								size: includeSize ? (!known.validationOnly ? known.after?.byteLength : known.before?.byteLength) : undefined,
								realPath: logical,
							};
						const info = await view.stat(file, fields !== "entry");
						const kind = filesystemModeType(info.mode);
						const type = kind === "other" ? "special" : kind;
						return {
							isDirectory: () => info.isDirectory(),
							type,
							size: includeSize ? Number(info.size) : undefined,
							...(type === "symlink" ? { link: await view.readlink(file) } : { realPath: logical }),
						};
					}),
				readdir: (logical) =>
					track(async () => {
						const { file } = await directoryInput(logical);
						const names = new Set(
							await readFilesystemDirectory(file, view)
								.then((entries) => entries.map((entry) => entry.name))
								.catch((error) => {
									if (isMissing(error) && !workspace) return [];
									throw error;
								}),
						);
						if (!workspace)
							for (const change of changes.values())
								if (!change.validationOnly && path.dirname(change.target) === path.resolve(logical))
									names.add(path.basename(change.target));
						return [...names].sort();
					}),
				prepare: async (binding, key, build, consume, hint, signal = context.signal) => {
					const written = (logical: string, scope: string) => {
						if (scope === "binding" || scope === "resolution") return false;
						const target = path.resolve(sourceRoot, logical);
						const key = filesystemPathKey(target);
						const known = changes.get(key);
						if ((known && !known.validationOnly) || overlay?.has(key)) return true;
						const descendants = ["names", "entries", "tree_entries", "tree_content"].includes(scope);
						const overlaps = (change: SandboxWorkspaceChange) =>
							!change.validationOnly &&
							(filesystemPathKey(change.target) === key ||
								(change.kind === "directory"
									? containsFilesystemPath(change.target, target)
									: change.aliases?.some((alias) => filesystemPathKey(alias) === key)) ||
								(descendants && containsFilesystemPath(target, change.target)));
						for (const change of changes.values()) if (overlaps(change)) return true;
						if (ancestors?.some(overlaps)) return true;
						for (
							let parent = this.checkpoint(context.parentCheckpoint, sourceRoot);
							parent;
							parent = parent.parent
						)
							if (!parent.committed && parent.changes.some(overlaps)) return true;
						return false;
					};
					const transactionView = (
						captured: ToolFilesystemOperations,
						dirty = () => {},
					): ToolFilesystemOperations => {
						const select = (logical: string, scope: string) => {
							if (!written(logical, scope)) return captured;
							dirty();
							return operations;
						};
						const overlay: ToolFilesystemOperations = {
							readFile: (target, limit) => select(target, "content").readFile(target, limit),
							access: (target, writable) => select(target, "entry").access(target, writable),
							exists: (target) => select(target, "exists").exists!(target),
							stat: (target, fields, size) => select(target, fields ?? "stat").stat!(target, fields, size),
							readdir: (target) => select(target, "names").readdir!(target),
							prepare: (binding, key, build, use, hint, signal) =>
								captured.prepare!(
									binding,
									key,
									async (view, signal) => {
										let stepBaseline = true;
										const result = await build(
											transactionView(view, () => {
												stepBaseline = false;
												dirty();
											}),
											signal,
										);
										return { ...result, cacheable: stepBaseline && result.cacheable !== false };
									},
									use,
									hint,
									signal,
								),
							computeStep: (request, calculate, signal) =>
								computeStepInView(overlay, request, calculate, signal),
						};
						return overlay;
					};
					const run = () =>
						evaluateResourceQuery(
							undefined,
							{ ...context, signal },
							sourceRoot,
							(captured) =>
								transactionView(captured).prepare!(binding, key, build, async (value) => value, hint, signal),
							PI_ACTION_SEMANTICS,
							speculativeConfig().runtime.resourceCacheMaxBytes,
							true,
							"output",
							(versions) => {
								readVersions.push(...versions);
								return true;
							},
							session,
							(observation) => !written(observation.path, observation.scope),
						);
					const query = await (session ? session.run(run) : run());
					if (!query) throw new Error("workspace_preparation_budget_exceeded");
					return consume(query.output);
				},
				computeStep: (request, calculate, signal) =>
					computeStepInView(operations, request, calculate, signal ?? context.signal),
			};
			try {
				output = await execute(operations, context);
			} finally {
				await lifetime.close(() => {});
				if (failure) throw failure.error;
				context.signal.throwIfAborted();
			}
			if (workspace)
				for (const [key, change] of changes) {
					if (change.kind === "directory" && !change.validationOnly)
						record(key, {
							...change,
							after: await readSandboxDirectoryState((await located(change.target)).file, undefined, view),
						});
					else if (
						change.kind !== "directory" &&
						!change.validationOnly &&
						!sameContent(
							(await readRegularState((await located(change.target)).file, undefined, view, contents))
								?.content,
							change.after,
						)
					) {
						throw new Error("Workspace writes did not settle to their declared bytes");
					}
				}
			const captured = [...changes.values()];
			const readInputs = readVersions.some((token) => token.view?.hasPreparedInputs)
				? resourceSnapshotBranch(
						{ inputsOnly: true as const },
						readVersions,
						context.action,
						PI_ACTION_SEMANTICS,
						undefined,
						session?.configuration,
					)
				: undefined;
			const snapshot = {
				output,
				changes: workspace ? captured : ownSandboxChanges(captured),
				readInputs,
				executionMetrics: {},
				dispose: workspace ? undefined : retainWorkspaceChanges(ancestors?.length ? [...captured, ...ancestors] : captured),
			};
			if (readInputs) readVersions = [];
			return snapshot;
		}).finally(async () => {
			await Promise.allSettled(readVersions.map((token) => token.release()));
			await session?.dispose();
			await release?.();
		});
	}
	private async createPrivateSandboxWorkspace(
		cwd: string,
		driver: QualifiedWorkspaceSandboxDriver["driver"],
		options: WorkspaceSandboxOptions,
		processDirectories?: WorkspaceDirectoryReads,
	) {
		const sourceRoot = path.resolve(cwd);
		options.signal?.throwIfAborted();
		const configured = speculativeConfig().filesystem;
		const prior = this.oversize;
		if (!processDirectories && prior?.root === sourceRoot &&
			await prior.witness.exceeds(sourceRoot, configured.maxTreeBytes, configured.excludes)) throw prior.witness;
		const leases = new LeaseScope();
		const pins: Awaited<ReturnType<typeof pinFilesystemObject>>[] = [];
		const pinObject = async (target: string) => {
			const handle = await pinFilesystemObject(target);
			pins.push(handle);
			return handle.stat;
		};
		const pinObjectSync =
			process.platform === "linux"
				? (target: string) => {
						const handle = pinFilesystemObjectSync(target);
						pins.push(handle);
						return handle.stat;
					}
				: undefined;
		const dispose = () =>
			leases.dispose().catch((error) => {
				throw effectCommitFailure(error, "poisoned");
			});
		try {
			const reuseWatcher = process.platform === "linux";
			let versions: ResourceVersionManager;
			let cursor: ResourceVersionToken;
			if (reuseWatcher) {
				versions = this.getWatcher(sourceRoot);
				cursor = await versions.observeChanges().catch(() => {
					versions = this.getWatcher(sourceRoot, true);
					return versions.observeChanges();
				});
				if (!cursor.watching) {
					await cursor.release();
					versions = this.getWatcher(sourceRoot, true);
					cursor = await versions.observeChanges();
				}
				leases.adopt(cursor, (item) => item.release());
			} else {
				versions = leases.adopt(new ResourceVersionManager(sourceRoot), (item) => item.close());
				cursor = leases.adopt(await versions.observeChanges(), (item) => item.release());
			}
			const contents = await this.createContentPool();
			leases.defer(contents?.retain());
			const nextDirectories = processDirectories && new Map(processDirectories);
			const live = driver === "overlayfs" && Boolean(options.liveLower);
			const watchKey = filesystemPathKey(sourceRoot);
			const excludesKey = configured.excludes.join("\0");
			if (!nextDirectories && reuseWatcher && live) {
				this.liveOverlayOptions.set(watchKey, {
					overlayfsBinary: options.overlayfsBinary,
					fusermountBinary: options.fusermountBinary,
				});
				let warmup = this.baselineWarmups.get(watchKey);
				while (warmup) {
					await waitForCompletion(warmup, options.signal);
					options.signal?.throwIfAborted();
					const next = this.baselineWarmups.get(watchKey);
					warmup = next && next !== warmup ? next : undefined;
				}
				if (
					this.oversize?.root === sourceRoot &&
					this.oversize !== prior &&
					(await this.oversize.witness.exceeds(sourceRoot, configured.maxTreeBytes, configured.excludes))
				)
					throw this.oversize.witness;
			}
			let baselineRefreshResolve: (() => void) | undefined;
			let baselineRefreshTask: Promise<void> | undefined;
			const registerBaselineRefresh = () => {
				if (baselineRefreshTask || nextDirectories || !reuseWatcher || !live || this.lifetime.sealed) return;
				const { promise, resolve } = Promise.withResolvers<void>();
				baselineRefreshTask = promise;
				baselineRefreshResolve = resolve;
				this.baselineWarmups.set(watchKey, promise);
			};
			const finishBaselineRefresh = () => {
				if (!baselineRefreshTask) return;
				if (this.baselineWarmups.get(watchKey) === baselineRefreshTask) this.baselineWarmups.delete(watchKey);
				const resolve = baselineRefreshResolve;
				baselineRefreshTask = undefined;
				baselineRefreshResolve = undefined;
				resolve?.();
			};
			leases.defer(finishBaselineRefresh);
			let captured: WorkspaceCapturedVersions | undefined;
			let original: ReadonlyMap<string, BigIntStats> | undefined;
			let liveOverlayCache: LiveOverlayBaselineCache | undefined;
			let extendedShield: SharedLiveOverlayAtimeShield | undefined;
			leases.defer(() => (extendedShield ? extendedShield.releaseOwner().catch(() => {}) : undefined));
			let sharedView: FilesystemReadView | undefined;
			const cachedBaseline = !nextDirectories && reuseWatcher ? this.sourceBaselines.get(watchKey) : undefined;
			let baselinePools: ContentChunkPool[] | undefined;
			let baselineCapturedAtMs: number | undefined;
			let baselineHasContent = !live;
			const baselineUsable =
				cachedBaseline &&
				(live || cachedBaseline.hasContent) &&
				cachedBaseline.maxTreeBytes === configured.maxTreeBytes &&
				cachedBaseline.excludesKey === excludesKey &&
				cachedBaseline.pools.every((pool) => !pool.closed);
			let baselineScan: SourceBaselineScan = "full";
			if (baselineUsable) {
				const fastScan = this.classifyWatchedBaselineDelta(sourceRoot, cachedBaseline, versions, configured.excludes);
				if (fastScan !== undefined) {
					baselineScan = fastScan;
				} else {
					registerBaselineRefresh();
					baselineScan = await scanSourceBaselineChanges(sourceRoot, cachedBaseline.captured, cachedBaseline.capturedAtMs, options.signal);
				}
			} else {
				registerBaselineRefresh();
			}
			let nextBaselineCursor: ResourceVersionToken | undefined;
			leases.defer(() => (nextBaselineCursor ? Promise.resolve(nextBaselineCursor.release()).catch(() => {}) : undefined));
			const acquireNextBaselineCursor = async () => {
				if (!reuseWatcher || nextDirectories || nextBaselineCursor) return;
				const token = await versions.observeChanges().catch(() => undefined);
				if (token?.watching) nextBaselineCursor = token;
				else if (token) await Promise.resolve(token.release()).catch(() => {});
			};
			if (baselineUsable && baselineScan === "unchanged") {
				for (const pool of cachedBaseline.pools) leases.defer(pool.retain());
				captured = cachedBaseline.captured;
				original = cachedBaseline.original;
				if (live) {
					liveOverlayCache = cachedBaseline.liveOverlayCache ??= buildLiveOverlayCache(original, captured.snapshot);
				}
			} else if (
				baselineUsable &&
				typeof baselineScan === "object" &&
				cachedBaseline.pools.length < WORKSPACE_SANDBOX_CACHE_POLICY.maxBaselinePoolChain
			) {
				registerBaselineRefresh();
				await acquireNextBaselineCursor();
				const captureContent = !live;
				const settledBaseline = captureContent ? await this.retainSettledBaseline(configured.maxTreeBytes) : undefined;
				leases.defer(settledBaseline?.release);
				if (driver !== "overlayfs") {
					sharedView = await openFilesystemReadView();
					leases.defer(() => sharedView!.close());
				}
				const refreshed = await withFilesystemReadView(sharedView, (view) =>
					refreshSourceBaseline(
						sourceRoot,
						cachedBaseline.captured,
						baselineScan,
						configured.excludes,
						configured.maxTreeEntries,
						configured.maxTreeBytes,
						view,
						captureContent ? contents : undefined,
						settledBaseline?.cache,
						options.inputs,
						options.signal,
						captureContent,
					),
				).catch(() => undefined);
				options.signal?.throwIfAborted();
				if (refreshed) {
					captured = refreshed.captured;
					baselineCapturedAtMs = refreshed.capturedAtMs;
					baselineHasContent = captureContent && cachedBaseline.hasContent;
					const patched = patchLiveOverlayCache(
						cachedBaseline.original,
						live ? cachedBaseline.liveOverlayCache : undefined,
						refreshed.captured,
						refreshed.changed,
						refreshed.removed,
					);
					original = patched.original;
					if (live) {
						liveOverlayCache = patched.cache;
						if (cachedBaseline.resolvedAtimeShield) {
							this.invalidateStagedOverlays(watchKey);
							extendedShield = await extendSharedAtimeShield(
								sourceRoot,
								cachedBaseline.resolvedAtimeShield,
								refreshed.captured,
								patched.original,
								refreshed.changed,
								refreshed.removed,
								options.signal,
							).catch(() => undefined);
							options.signal?.throwIfAborted();
						}
					}
					const retainedSet = new Set<ContentChunkPool>(cachedBaseline.pools);
					if (refreshed.usedContents && contents && !contents.closed) retainedSet.add(contents);
					if (settledBaseline && !settledBaseline.cache.pool.closed) retainedSet.add(settledBaseline.cache.pool);
					baselinePools = captureContent ? [...retainedSet] : [];
					for (const pool of cachedBaseline.pools) leases.defer(pool.retain());
				}
			}
			if (!captured) {
				registerBaselineRefresh();
				await acquireNextBaselineCursor();
				if (cachedBaseline && (!live || !cachedBaseline.hasContent)) {
					this.sourceBaselines.delete(watchKey);
					void cachedBaseline.release().catch(() => {});
				}
				const captureContent = !live;
				const settledBaseline = captureContent ? await this.retainSettledBaseline(configured.maxTreeBytes) : undefined;
				leases.defer(settledBaseline?.release);
				if (!sharedView && driver !== "overlayfs") {
					sharedView = await openFilesystemReadView();
					leases.defer(() => sharedView!.close());
				}
				const capturedAtMs = Date.now();
				const capture = () => new WorkspaceStructureCapture(sourceRoot, {
					directories: nextDirectories,
					signal: options.signal,
					view: sharedView,
					...(captureContent
						? {
								content: {
									pool: contents,
									settledCache: settledBaseline?.cache,
									maxBytes: configured.maxTreeBytes,
									maxFileBytes: configured.maxTreeBytes,
									required: true,
								},
							}
						: {}),
				}).captureVersions(undefined, options.inputs);
				captured = await capture().catch((error: unknown) => {
					options.signal?.throwIfAborted();
					if (nextDirectories && (error instanceof WorkspaceSizeLimit || isMissing(error) ||
						hasErrorCode(error, "EACCES") || hasErrorCode(error, "EPERM"))) {
						// An enumerated subtree can exceed the private image budget. Its exact listings still fit independently.
						const subtrees = [...nextDirectories].filter(([, depth]) => depth === "subtree");
						if (subtrees.length) {
							for (const [name] of subtrees) nextDirectories.set(name, "bounded");
							return capture();
						}
					}
					if (!nextDirectories && error instanceof WorkspaceSizeLimit && error.paths.length)
						this.oversize = { root: sourceRoot, witness: error };
					throw error;
				});
				await sharedView?.verify();
				options.signal?.throwIfAborted();
				if (!nextDirectories && this.oversize === prior) this.oversize = undefined;
				if ((!nextDirectories && !captured.snapshot.complete) || (captureContent && [...captured.files.values()].some((file) => !file)))
					throw new Error("workspace snapshot exceeds configured limits");
				baselineCapturedAtMs = capturedAtMs;
				baselineHasContent = captureContent;
				baselinePools = [];
				if (captureContent) {
					if (contents && !contents.closed) baselinePools.push(contents);
					if (settledBaseline && !settledBaseline.cache.pool.closed && settledBaseline.cache.pool !== contents)
						baselinePools.push(settledBaseline.cache.pool);
				}
			}
			original ??= new Map([...captured.entries].map(([name, entry]) => [name, entry.captured.info]));
			if (live) liveOverlayCache ??= buildLiveOverlayCache(original, captured.snapshot);
			let activeBaseline: SourceBaselineEntry | undefined =
				baselineUsable && baselineScan === "unchanged" ? cachedBaseline : undefined;
			if (live && baselineScan !== "unchanged") this.invalidateStagedOverlays(watchKey);
			if (baselinePools && baselineCapturedAtMs !== undefined && !nextDirectories && reuseWatcher && captured.snapshot.complete && !this.lifetime.sealed) {
				const baselineCursor = nextBaselineCursor;
				nextBaselineCursor = undefined;
				const shieldToStore = extendedShield;
				extendedShield = undefined;
				activeBaseline = this.storeSourceBaseline(watchKey, {
					capturedAtMs: baselineCapturedAtMs,
					maxTreeBytes: configured.maxTreeBytes,
					excludesKey,
					hasContent: baselineHasContent,
					captured,
					original,
					liveOverlayCache,
					baselineCursor,
					pools: baselinePools,
					atimeShield: shieldToStore,
				});
			}
			finishBaselineRefresh();
			if (nextBaselineCursor) {
				const orphan = nextBaselineCursor;
				nextBaselineCursor = undefined;
				void Promise.resolve(orphan.release()).catch(() => {});
			}
			options.signal?.throwIfAborted();
			const claimed =
				live && !nextDirectories && reuseWatcher && baselineUsable && baselineScan === "unchanged" && cachedBaseline
					? await this.claimStagedLiveOverlay(
							sourceRoot,
							watchKey,
							versions,
							cachedBaseline,
							process.platform === "linux" && !!options.liveLower,
							options.signal,
						)
					: undefined;
			if (claimed) {
				const ownedLeases = claimed.leases.move();
				leases.defer(() => ownedLeases.dispose());
			}
			options.signal?.throwIfAborted();
			let processRoot: string;
			let sandboxRoot: string;
			let overlay: LinuxOverlayfsMount | undefined;
			let overlayRootStat: BigIntStats | undefined;
			let metadata: Awaited<ReturnType<typeof preserveLiveOverlayMetadata>> | Awaited<ReturnType<typeof preserveSnapshotMetadata>>;
			let initialStructure: WorkspaceStructureSnapshot | undefined;
			let clock: { readonly path: string; readonly links: 0 | 1; readonly roots: string[] };
			let sourceChanges: () => ResourceChangeSet;
			let fastMounted: Awaited<ReturnType<WorkspaceSandboxService["mountFastLiveOverlay"]>> | undefined;
			if (!claimed && live && captured.snapshot.complete && liveOverlayCache) {
				const fastLeases = new LeaseScope();
				try {
					fastMounted = await this.mountFastLiveOverlay(
						sourceRoot,
						{ captured, original, liveOverlayCache, baseline: activeBaseline },
						options,
						fastLeases,
						process.platform === "linux" && !!options.liveLower,
						options.signal,
					);
				} finally {
					if (fastMounted) {
						const ownedFast = fastLeases.move();
						leases.defer(() => ownedFast.dispose());
					} else {
						await fastLeases.dispose().catch(() => {});
					}
				}
			}
			const readyLive = claimed ?? fastMounted;
			if (readyLive) {
				processRoot = readyLive.processRoot;
				overlay = readyLive.overlay;
				sandboxRoot = overlay.root;
				overlayRootStat = readyLive.overlayRootStat;
				metadata = readyLive.metadata;
				initialStructure = readyLive.initialStructure;
				clock = {
					path: overlay.upperRoot,
					links: 0 as const,
					roots: [overlay.upperRoot, overlay.workRoot],
				};
				sourceChanges = () => versions.changesSince(claimed ? claimed.cursor : cursor);
				if (claimed || (!nextDirectories && reuseWatcher && activeBaseline))
					setImmediate(() => this.scheduleStageLiveOverlay(sourceRoot, watchKey));
			} else {
				const root = leases.adopt(await mkdtemp(path.join(speculativeTempDir(), "pi-workspace-")), (dir) =>
					removeOwnedTree(dir),
				);
				processRoot = path.join(root, "process");
				const lowerRoot = path.join(root, "tree");
				await mkdir(processRoot);
				if (!live) await materializeWorkspaceTree(captured, lowerRoot, options.signal);
				options.signal?.throwIfAborted();
				sandboxRoot = lowerRoot;
				overlay =
					driver === "overlayfs"
						? leases.adopt(
								await mountLinuxOverlayfs({
									lowerRoot: live ? sourceRoot : lowerRoot,
									privateRoot: root,
									options,
									capabilityRegistry: this.overlayfsCapabilities,
								}),
								(mount) => mount.close(),
							)
						: undefined;
				if (overlay) sandboxRoot = overlay.root;
				leases.defer(() => settleFilesystem(pins, (handle) => handle.close()));
				overlayRootStat = live ? await lstat(sandboxRoot, { bigint: true }) : undefined;
				metadata = await preserveSnapshotMetadata(
					sourceRoot,
					live ? overlay!.upperRoot : sandboxRoot,
					processRoot,
					process.platform === "linux" && !!options.liveLower,
					original,
					pinObject,
					live ? sandboxRoot : undefined,
					options.signal,
					pinObjectSync,
					!live,
				);
				options.signal?.throwIfAborted();
				clock = overlay
					? {
							path: overlay.upperRoot,
							links: 0 as const,
							roots: [overlay.upperRoot, overlay.workRoot],
						}
					: {
							path: path.join(processRoot, "workspace-transaction.clock"),
							links: 1 as const,
							roots: [sandboxRoot, processRoot],
						};
				const storage = { sandboxRoot, clock };
				sourceChanges = () => versions.changesSince(cursor);
				if (
					!live &&
					process.platform === "linux" &&
					!!options.liveLower &&
					captured.snapshot.complete &&
					metadata.pinnedByResource
				) {
					initialStructure = synthesizeInitialSandboxStructure(
						sandboxRoot,
						captured.snapshot,
						metadata.pinnedByResource,
					);
				}
				if (initialStructure) {
					const clockHandle = await openWorkspaceChangeClock(storage);
					try {
						await advanceWorkspaceChangeClock(clockHandle, initialStructure);
					} finally {
						await clockHandle.handle.close();
					}
				}
				if (!initialStructure) {
					initialStructure = await captureSandboxStructure(storage, true, options.signal, sharedView);
					await sharedView?.verify();
				}
			}
			const storage = { sandboxRoot, clock };
			const data: SandboxWorkspaceObservation = {
				...storage,
				id: randomUUID(),
				sourceRoot,
				processRoot,
				baseline: captured,
				baselineFrontier: new Map(),
				metadata,
				initialStructure,
				liveLower: !!live,
				...(live ? { liveOriginal: original } : {}),
				...(overlay
					? {
							overlay: {
								baseline: initialStructure,
								device: String((overlayRootStat ?? (await lstat(sandboxRoot, { bigint: true }))).dev),
								upperRoot: overlay.upperRoot,
							},
						}
					: {}),
				sourceDevice: original.get("")!.dev,
				hints: sourceChanges(),
			};
			const workspace = leases.adopt(createWorkspaceObservation(data, sourceChanges, contents), (obs) =>
				obs.transactions.dispose(),
			);
			let state: { kind: "covered" | "directories" | "full" } = { kind: "covered" };
			const covers = (relative: string, listed: boolean) => {
				// Only complete directory listings can establish a child name or its absence.
				const parents = workspaceAncestors(listed ? relative : path.dirname(relative)).reverse();
				const first = parents.findIndex((name) => {
					const directory = captured.entries.get(name)?.captured;
					return directory?.info.isDirectory() && !directory.entries;
				});
				if (first < 0) return true;
				for (const name of parents.slice(first)) {
					if (nextDirectories!.size >= configured.maxTreeEntries) { state = { kind: "full" }; break; }
					if (!nextDirectories!.has(name)) nextDirectories!.set(name, "entries");
				}
				if (listed && state.kind !== "full" && !parents.some((name) => nextDirectories!.get(name) === "bounded"))
					nextDirectories!.set(parents[first]!, "subtree");
				if (state.kind === "covered") state = { kind: "directories" };
				return false;
			};
			const processCoverage = nextDirectories && !captured.snapshot.complete ? {
				covers,
				observeWrite: () => {
					if (options.adoptable !== false) state = { kind: "full" };
				},
				plan: () => {
					if (state.kind === "covered") return undefined;
					const changed = [...nextDirectories].some(([name, depth]) => processDirectories!.get(name) !== depth);
					return state.kind === "full" || !changed
						? ({ kind: "full" } as const)
						: ({ kind: "directories", directories: new Map(nextDirectories) } as const);
				},
			} : undefined;
			return { ...workspace, dispose, pinObject, processCoverage };
		} catch (error) {
			await dispose();
			throw error;
		}
	}
	private assertOpen(): void {
		if (this.lifetime.sealed) throw new Error("Workspace sandbox service is disposed");
	}
	private async withPrivateWorkspace<T>(
		cwd: string,
		driver: QualifiedWorkspaceSandboxDriver["driver"],
		overlayOptions: WorkspaceSandboxOptions,
		run: (workspace: PrivateSandboxWorkspace) => Promise<T>,
		checkpoint?: WorkspaceCheckpoint,
		processDirectories?: WorkspaceDirectoryReads,
	): Promise<T> {
		const workspace = await this.createPrivateSandboxWorkspace(cwd, driver, overlayOptions, processDirectories);
		try {
			if (checkpoint) await this.materializeCheckpoint(workspace, checkpoint);
			return await run(workspace);
		} finally {
			await workspace.dispose();
		}
	}
	private async materializeCheckpoint(
		workspace: PrivateSandboxWorkspace,
		checkpoint: WorkspaceCheckpoint,
	): Promise<void> {
		await using view = FilesystemReadView.ambient();
		const lineage: WorkspaceCheckpoint[] = [];
		for (let current: WorkspaceCheckpoint | undefined = checkpoint; current; current = current.parent) {
			lineage.push(current);
		}
		for (const ancestor of lineage.reverse()) {
			const changes = ownSandboxChanges(ancestor.changes, (name) => {
				const relative = relativeFilesystemPath(ancestor.sourceRoot, name);
				if (relative === undefined) throw new Error("checkpoint object escapes workspace");
				return path.resolve(workspace.sandboxRoot, relative);
			});
			// Allocation may precede commit: prove the resulting bytes, namespace and times before skipping an adopted root.
			if (
				ancestor.committed &&
				(
					await mapFilesystem(
						changes.filter((change) => !change.validationOnly),
						async (change) => {
							await assertCommitTarget(change);
							if (change.kind === "directory") {
								await verifySandboxDirectoryAfter(change);
								return true;
							}
							const current = await readRegularState(change.target, undefined, view, workspace.contents);
							if (change.after !== undefined)
								await assertFileAliases(
									change.root,
									change.target,
									change.afterAliases ?? (change.operation ? change.aliases : undefined) ?? [change.target],
									current?.identity,
								);
							return (
								sameSandboxState(
									current,
									change.after === undefined
										? undefined
										: {
												content: change.after,
												mode: change.afterMode ?? change.beforeMode ?? 0,
											},
								) &&
								(process.platform !== "linux" ||
									change.afterModified === undefined ||
									String(current?.identity?.mtimeNs) === change.afterModified)
							);
						},
					).catch(() => [false])
				).every(Boolean)
			)
				continue;
			await this.commit(
				{
					output: { result: { content: [], details: {} }, isError: false },
					changes,
				},
				undefined,
				view,
			);
			for (const change of changes)
				if (!change.validationOnly && change.kind !== "directory") {
					if (change.after !== undefined) await workspace.pinObject(change.target);
					workspace.baselineFrontier.set(
						path.normalize(change.resource),
						await readRegularState(change.target, undefined, view, workspace.contents),
					);
				}
		}
	}
}
function retainWorkspaceChanges(changes: readonly SandboxWorkspaceChange[]): () => Promise<void> {
	const pools = new Set(
		changes
			.flatMap((change) => (change.kind === "directory" ? [] : [change.before, change.after]))
			.filter((value): value is ChunkedContent => value instanceof ChunkedContent)
			.map((value) => value.pool),
	);
	const releases = [...pools].map((pool) => pool.retain());
	return async () => {
		await Promise.all(releases.map((release) => release()));
	};
}
async function captureWorkspaceChanges(
	workspace: WorkspaceObservation,
	before: WorkspaceStructureSnapshot,
): Promise<readonly SandboxWorkspaceChange[]> {
	const after = await workspace.structure.capture();
	const transitions = regularStructureTransitions(before, after);
	const deltas = (await collectSandboxChanges(workspace, transitions)).map(
		({ resource: relativePath, ...change }) => ({ ...change, relativePath }),
	);
	const effects = diffWorkspaceStructures(
		before,
		after,
		deltas,
		new ExecutionPathProjection({
			sourceRoot: workspace.sourceRoot,
			workspaceRoot: workspace.sandboxRoot,
		}),
	);
	if (!sameWorkspaceChangeSnapshot(after, await workspace.structure.capture()))
		throw new Error("workspace changed while capturing effects");
	return sandboxWorkspaceChanges(workspace.sourceRoot, effects);
}
/** Both raw operations and native traces commit the same proven object transitions. */
export function sandboxWorkspaceChanges(
	root: string,
	effects: WorkspaceTransactionDiff,
): SandboxWorkspaceChange[] {
	if (!effects.complete) throw new Error(`workspace effects are incomplete: ${effects.reason ?? "unknown"}`);
	const directory = ({ entriesDigest, mode, uid, gid }: SandboxDirectoryState) => ({
		entriesDigest,
		mode,
		uid,
		gid,
	});
	return effects.effects.map(({ logicalPath: target, relativePath, change }): SandboxWorkspaceChange => {
		const address = { root, target, resource: slash(relativePath) };
		return change.kind !== "directory"
			? { ...change, ...address }
			: {
					kind: "directory",
					...address,
					before: change.before && directory(change.before),
					after: change.after && directory(change.after),
				};
	});
}
const LINKED_INPUT = new Error("linked workspace input");
/** The structure snapshot owns file names, empty directories and object metadata.
 * Pin every translated object until disposal: unlink/recreate must never reuse a saved inode mapping. */
async function captureSnapshotMetadata(sourceRoot: string, copiedRoot = sourceRoot) {
	return withFilesystemReadView(undefined, async (view) => {
		const original = new Map<string, BigIntStats>();
		if (
			!(
				await captureWorkspaceStructure(copiedRoot, {
					maxFiles: speculativeConfig().filesystem.maxTreeEntries,
					exclude: speculativeConfig().filesystem.excludes,
					view,
					observeStat: async (resource, stat) => {
						original.set(
							resource,
							copiedRoot === sourceRoot ? stat : await view.stat(path.join(sourceRoot, resource)),
						);
					},
				})
			).complete
		)
			throw new Error("snapshot metadata namespace is incomplete");
		return original;
	});
}
function buildShieldedEntry(
	shieldStat: BigIntStats,
	isDir: boolean,
	sourceIno: bigint,
	expectedNlink: bigint = shieldStat.nlink,
	shieldPath = "",
): ShieldedOverlayEntry {
	const fields = SNAPSHOT_METADATA_FIELDS.map((f) => JSON.stringify(String(f === "nlink" ? expectedNlink : shieldStat[f])));
	const ctimeMs = statMilliseconds(shieldStat, "ctime");
	return {
		shieldStat, shieldPath, isDir, sourceIno, expectedNlink,
		midJson: fields.slice(META_DEV_INDEX + 1, META_BLKSIZE_INDEX).join(","),
		endJson: fields.slice(META_BLKSIZE_INDEX + 1).join(","),
		digestSuffix: `:${shieldStat.ino}:${ctimeMs}:${statMilliseconds(shieldStat, "mtime")}:${shieldStat.mode}:${shieldStat.size}:${expectedNlink}:${filesystemModeType(shieldStat.mode)}`,
		changeTimeMs: ctimeMs,
	};
}
function createSharedAtimeShield(shield: LiveOverlayAtimeShield, cleanup: () => Promise<void>): SharedLiveOverlayAtimeShield {
	let refs = 1, ownerReleased = false, exclusiveClaimed = false;
	const drop = async () => { if (--refs === 0) await cleanup(); };
	const makeRelease = () => {
		refs++;
		let released = false;
		return async () => { if (!released) { released = true; await drop(); } };
	};
	return {
		...shield,
		retain: () => (refs <= 0 || exclusiveClaimed ? undefined : makeRelease()),
		claimExclusive: () => (refs !== 1 || ownerReleased || exclusiveClaimed ? undefined : ((exclusiveClaimed = true), makeRelease())),
		releaseOwner: async () => { if (!ownerReleased) { ownerReleased = true; await drop(); } },
	};
}
async function extendSharedAtimeShield(
	sourceRoot: string,
	prior: SharedLiveOverlayAtimeShield,
	captured: WorkspaceCapturedVersions,
	original: ReadonlyMap<string, BigIntStats>,
	changed: Iterable<string>,
	removed: Iterable<string>,
	signal?: AbortSignal,
): Promise<SharedLiveOverlayAtimeShield | undefined> {
	if (!LINUX_O_NOATIME || prior.roots.length >= WORKSPACE_SANDBOX_CACHE_POLICY.maxAtimeShieldLayers) return undefined;
	const removedFiles: string[] = [];
	for (const rel of removed) {
		if (!prior.paths.has(rel)) continue;
		const prev = prior.entries.get(rel);
		if (!prev || prev.isDir) return undefined;
		removedFiles.push(rel);
	}
	const maxFileBytes = BigInt(WORKSPACE_SANDBOX_CACHE_POLICY.atimeShieldMaxFileBytes);
	const subset = new Set<string>();
	const forcePaths = new Set<string>();
	const updatedDirs: [string, ShieldedOverlayEntry][] = [];
	for (const rel of changed) {
		if (!rel) continue;
		const src = original.get(rel);
		if (prior.paths.has(rel)) {
			const prev = prior.entries.get(rel);
			if (!src || !prev) return undefined;
			if (prev.isDir) {
				if (!src.isDirectory() || src.mode !== prev.shieldStat.mode) return undefined;
				if (src.nlink !== prev.expectedNlink || src.ino !== prev.sourceIno)
					updatedDirs.push([rel, buildShieldedEntry(prev.shieldStat, true, src.ino, src.nlink, prev.shieldPath)]);
				continue;
			}
			if (!src.isFile() || src.nlink !== 1n || src.size > maxFileBytes) return undefined;
			subset.add(rel);
			forcePaths.add(rel);
		} else if (
			src &&
			src.isFile() &&
			src.nlink === 1n &&
			src.size <= maxFileBytes &&
			!(src.atimeNs > src.mtimeNs && src.atimeNs > src.ctimeNs)
		) {
			subset.add(rel);
		}
	}
	const releaseParent = removedFiles.length ? prior.claimExclusive() : prior.retain();
	if (!releaseParent) return undefined;
	const mergeShield = (built?: LiveOverlayAtimeShield): LiveOverlayAtimeShield => {
		if (!removedFiles.length && !updatedDirs.length && !built) return prior;
		const mergedPaths = new Set<string>(prior.paths);
		const mergedEntries = new Map<string, ShieldedOverlayEntry>(prior.entries);
		const bySourceIno = new Map<bigint, ShieldedOverlayEntry>(prior.bySourceIno);
		const byShieldIno = new Map<bigint, ShieldedOverlayEntry>(prior.byShieldIno);
		const dropOld = (rel: string) => {
			const old = mergedEntries.get(rel);
			if (!old) return;
			if (bySourceIno.get(old.sourceIno) === old) bySourceIno.delete(old.sourceIno);
			if (byShieldIno.get(old.shieldStat.ino) === old) byShieldIno.delete(old.shieldStat.ino);
		};
		for (const rel of removedFiles) {
			dropOld(rel);
			mergedPaths.delete(rel);
			mergedEntries.delete(rel);
			for (const root of prior.roots) {
				try {
					unlinkSync(path.join(root, rel));
				} catch {
					/* File may only exist in a subset of shield layers. */
				}
			}
		}
		for (const [rel, entry] of updatedDirs) {
			dropOld(rel);
			mergedEntries.set(rel, entry);
			bySourceIno.set(entry.sourceIno, entry);
			byShieldIno.set(entry.shieldStat.ino, entry);
		}
		let dirPaths = prior.dirPaths;
		if (built) {
			const extraDirs: string[] = [];
			for (const p of built.paths) mergedPaths.add(p);
			for (const [k, v] of built.entries) {
				if (v.isDir && !prior.entries.has(k)) extraDirs.push(k);
				dropOld(k);
				mergedEntries.set(k, v);
				bySourceIno.set(v.sourceIno, v);
				byShieldIno.set(v.shieldStat.ino, v);
			}
			if (extraDirs.length) dirPaths = [...prior.dirPaths, ...extraDirs];
		}
		return {
			roots: built ? [...built.roots, ...prior.roots] : prior.roots,
			paths: mergedPaths,
			entries: mergedEntries,
			bySourceIno,
			byShieldIno,
			dirPaths,
		};
	};
	if (!subset.size) {
		return createSharedAtimeShield(mergeShield(), releaseParent);
	}
	const deltaRoot = await mkdtemp(path.join(speculativeTempDir(), "pi-workspace-shield-"));
	try {
		const built = await prepareLiveOverlayAtimeShield(
			sourceRoot,
			deltaRoot,
			original,
			captured.files,
			signal,
			subset,
			forcePaths,
		);
		if (!built) {
			await removeOwnedTree(deltaRoot).catch(() => {});
			if (forcePaths.size) {
				await releaseParent().catch(() => {});
				return undefined;
			}
			return createSharedAtimeShield(mergeShield(), releaseParent);
		}
		for (const rel of forcePaths) {
			if (!built.paths.has(rel)) {
				await removeOwnedTree(deltaRoot).catch(() => {});
				await releaseParent().catch(() => {});
				return undefined;
			}
		}
		return createSharedAtimeShield(mergeShield(built), async () => {
			await Promise.allSettled([removeOwnedTree(deltaRoot), releaseParent()]);
		});
	} catch {
		await removeOwnedTree(deltaRoot).catch(() => {});
		await releaseParent().catch(() => {});
		return undefined;
	}
}
async function prepareLiveOverlayAtimeShield(
	sourceRoot: string,
	shieldRoot: string,
	original: ReadonlyMap<string, BigIntStats>,
	capturedFiles: ReadonlyMap<string, FileContentVersion | undefined>,
	signal?: AbortSignal,
	subset?: ReadonlySet<string>,
	forcePaths?: ReadonlySet<string>,
): Promise<LiveOverlayAtimeShield | undefined> {
	if (!LINUX_O_NOATIME) return undefined;
	const candidates: [string, BigIntStats][] = [];
	const maxFileBytes = BigInt(WORKSPACE_SANDBOX_CACHE_POLICY.atimeShieldMaxFileBytes);
	const consider = (resource: string, stat: BigIntStats) => {
		const forced = forcePaths?.has(resource) === true;
		if (
			!resource ||
			!stat.isFile() ||
			stat.nlink !== 1n ||
			stat.size > maxFileBytes ||
			(!forced && stat.atimeNs > stat.mtimeNs && stat.atimeNs > stat.ctimeNs)
		)
			return;
		candidates.push([resource, stat]);
	};
	if (subset) {
		for (const resource of subset) {
			const stat = original.get(resource);
			if (stat) consider(resource, stat);
		}
	} else {
		for (const [resource, stat] of original) consider(resource, stat);
	}
	if (!candidates.length) return undefined;
	candidates.sort(([, l], [, r]) =>
		l.size !== r.size ? (l.size < r.size ? -1 : 1)
			: l.mtimeNs !== r.mtimeNs ? (r.mtimeNs > l.mtimeNs ? 1 : -1)
				: r.ctimeNs > l.ctimeNs ? 1 : r.ctimeNs < l.ctimeNs ? -1 : 0,
	);
	const selected: [string, BigIntStats][] = [];
	let totalBytes = 0;
	for (const entry of candidates) {
		const size = Number(entry[1].size);
		if (totalBytes + size > WORKSPACE_SANDBOX_CACHE_POLICY.atimeShieldMaxTotalBytes) continue;
		selected.push(entry);
		totalBytes += size;
	}
	if (!selected.length) return undefined;
	const createdDirs = new Set<string>(), shieldedPaths = new Set<string>();
	const shieldedEntries = new Map<string, ShieldedOverlayEntry>();
	const bySourceIno = new Map<bigint, ShieldedOverlayEntry>(), byShieldIno = new Map<bigint, ShieldedOverlayEntry>();
	let rootCreated = false;
	const ensureDirSync = (relDir: string) => {
		if (!rootCreated) { mkdirSync(shieldRoot, { recursive: true }); rootCreated = true; }
		if (!relDir || createdDirs.has(relDir)) return;
		for (const ancestor of workspaceAncestors(relDir))
			if (ancestor && !createdDirs.has(ancestor)) { mkdirSync(path.join(shieldRoot, ancestor), { recursive: true }); createdDirs.add(ancestor); }
	};
	for (let i = 0; i < selected.length; i++) {
		if (i > 0 && (i & WORKSPACE_SANDBOX_CACHE_POLICY.syncYieldIntervalMask) === 0) await yieldEventLoop();
		if ((i & WORKSPACE_SANDBOX_CACHE_POLICY.abortCheckIntervalMask) === 0) signal?.throwIfAborted();
		const [resource, stat] = selected[i]!;
		const forced = forcePaths?.has(resource) === true;
		let bytes: Uint8Array | undefined, effectiveStat = stat;
		const cached = capturedFiles.get(resource);
		if (cached) {
			try {
				const liveStat = lstatSync(path.join(sourceRoot, resource), { bigint: true });
				if (sameFilesystemIdentity(stat, liveStat)) {
					if (!forced && liveStat.atimeNs > liveStat.mtimeNs && liveStat.atimeNs > liveStat.ctimeNs) continue;
					effectiveStat = liveStat;
				}
			} catch {}
			bytes = await readContent(cached.content).catch(() => undefined);
		} else {
			let inFd = -1;
			try {
				inFd = openSync(path.join(sourceRoot, resource), fsConstants.O_RDONLY | fsConstants.O_NOFOLLOW | LINUX_O_NOATIME);
				const openedStat = fstatSync(inFd, { bigint: true });
				if (sameFilesystemIdentity(stat, openedStat)) {
					if (!forced && openedStat.atimeNs > openedStat.mtimeNs && openedStat.atimeNs > openedStat.ctimeNs) continue;
					effectiveStat = openedStat;
					bytes = readFileSync(inFd);
				}
			} catch {} finally { if (inFd >= 0) closeSync(inFd); }
		}
		if (!bytes) continue;
		const parent = path.dirname(resource);
		ensureDirSync(parent === "." ? "" : parent);
		const mode = Number(effectiveStat.mode & POSIX_MODE_MASK);
		let outFd = -1;
		try {
			const shieldFile = path.join(shieldRoot, resource);
			outFd = openSync(shieldFile, fsConstants.O_WRONLY | fsConstants.O_CREAT | fsConstants.O_EXCL, mode);
			if (bytes.byteLength > 0) writeSync(outFd, bytes);
			fchmodSync(outFd, mode);
			futimesSync(outFd, Number(effectiveStat.atimeNs) / NS_PER_SECOND, Number(effectiveStat.mtimeNs) / NS_PER_SECOND);
			const entry = buildShieldedEntry(fstatSync(outFd, { bigint: true }), false, effectiveStat.ino, undefined, shieldFile);
			shieldedPaths.add(resource);
			shieldedEntries.set(resource, entry);
			bySourceIno.set(effectiveStat.ino, entry);
			byShieldIno.set(entry.shieldStat.ino, entry);
		} finally { if (outFd >= 0) closeSync(outFd); }
	}
	if (!shieldedPaths.size) {
		if (rootCreated) await rm(shieldRoot, { recursive: true, force: true }).catch(() => undefined);
		return undefined;
	}
	const sortedDirs = [...createdDirs].sort((left, right) => right.length - left.length);
	const dirPaths: string[] = [];
	for (let i = 0; i < sortedDirs.length; i++) {
		if (i > 0 && (i & WORKSPACE_SANDBOX_CACHE_POLICY.syncYieldIntervalMask) === 0) await yieldEventLoop();
		const relDir = sortedDirs[i]!;
		shieldedPaths.add(relDir);
		const dirStat = original.get(relDir);
		if (!dirStat) continue;
		let effectiveDir = dirStat;
		try {
			const liveDirStat = lstatSync(path.join(sourceRoot, relDir), { bigint: true });
			if (sameFilesystemIdentity(dirStat, liveDirStat)) effectiveDir = liveDirStat;
		} catch {}
		const target = path.join(shieldRoot, relDir);
		utimesSync(target, Number(effectiveDir.atimeNs) / NS_PER_SECOND, Number(effectiveDir.mtimeNs) / NS_PER_SECOND);
		chmodSync(target, Number(effectiveDir.mode & POSIX_MODE_MASK));
		const entry = buildShieldedEntry(lstatSync(target, { bigint: true }), true, effectiveDir.ino, effectiveDir.nlink, target);
		shieldedEntries.set(relDir, entry);
		bySourceIno.set(effectiveDir.ino, entry);
		byShieldIno.set(entry.shieldStat.ino, entry);
		dirPaths.push(relDir);
	}
	return { roots: [shieldRoot], paths: shieldedPaths, entries: shieldedEntries, bySourceIno, byShieldIno, dirPaths };
}
async function canSynthesizeLiveOverlay(
	sandboxRoot: string,
	original: ReadonlyMap<string, BigIntStats>,
	overlayRootStat: BigIntStats,
	shieldedPaths?: ReadonlySet<string>,
): Promise<boolean> {
	const rootStat = original.get("");
	if (!rootStat) return false;
	let sample: [string, BigIntStats] | undefined;
	for (const [resource, stat] of original) {
		if (stat.dev !== rootStat.dev) return false;
		if (!sample && resource && !shieldedPaths?.has(resource) && (stat.isFile() || stat.isDirectory()))
			sample = [resource, stat];
	}
	if (!sample) return true;
	const probed = await lstat(path.join(sandboxRoot, sample[0]), { bigint: true }).catch(() => undefined);
	return (
		probed !== undefined &&
		probed.dev === overlayRootStat.dev &&
		probed.ino === sample[1].ino &&
		probed.ctimeNs === sample[1].ctimeNs &&
		probed.mtimeNs === sample[1].mtimeNs
	);
}
export function parseMountAtimePolicy(mounts: string | undefined) {
	const policies = mounts
		? mounts
				.trim()
				.split("\n")
				.map((line) => {
					const fields = line.split(" ");
					return {
						root: fields[4]!.replace(/\\([0-7]{3})/g, (_, octal: string) =>
							String.fromCharCode(Number.parseInt(octal, 8)),
						),
						flags: fields[5]!.split(","),
					};
				})
				.sort((a, b) => b.root.length - a.root.length)
		: [];
	return (target: string, directory: boolean) => {
		const flags = policies.find((mount) => containsFilesystemPath(mount.root, target))?.flags ?? [];
		return flags.includes("noatime") || flags.includes("ro") || (directory && flags.includes("nodiratime"))
			? 1
			: flags.includes("relatime")
				? 2
				: 0;
	};
}
interface LiveOverlayMetaTemplate {
	readonly ino: bigint;
	readonly source: BigIntStats;
	readonly isDir: boolean;
	readonly srcDevIno: string;
	readonly midJson: string;
	readonly endJson: string;
	readonly srcJson: string;
}
interface LiveOverlayDigestTemplate {
	readonly suffix: string;
	readonly changeTimeMs: number;
}
interface LiveOverlayBaselineCache {
	readonly modes: ReadonlyMap<string, number>;
	readonly rowsByIno: ReadonlyMap<bigint, LiveOverlayMetaTemplate>;
	readonly digestTemplates: ReadonlyMap<string, LiveOverlayDigestTemplate>;
}
const META_DEV_INDEX = SNAPSHOT_METADATA_FIELDS.indexOf("dev");
const META_BLKSIZE_INDEX = SNAPSHOT_METADATA_FIELDS.indexOf("blksize");
function serializeMetadataRow(physical: BigIntStats, source: BigIntStats, policy: number): string {
	return JSON.stringify([
		SNAPSHOT_METADATA_FIELDS.map((field) => String(physical[field])),
		SNAPSHOT_METADATA_FIELDS.map((field) => String(source[field])),
		policy,
	]);
}
function liveOverlayMetaTemplate(source: BigIntStats): LiveOverlayMetaTemplate {
	const fields = SNAPSHOT_METADATA_FIELDS.map((field) => JSON.stringify(String(source[field])));
	return {
		ino: source.ino,
		source,
		isDir: source.isDirectory(),
		srcDevIno: `${source.dev}:${source.ino}`,
		midJson: fields.slice(META_DEV_INDEX + 1, META_BLKSIZE_INDEX).join(","),
		endJson: fields.slice(META_BLKSIZE_INDEX + 1).join(","),
		srcJson: `[${fields.join(",")}]`,
	};
}
function liveOverlayDigestTemplate(source: BigIntStats): LiveOverlayDigestTemplate {
	const ctimeMs = statMilliseconds(source, "ctime");
	const mtimeMs = statMilliseconds(source, "mtime");
	return {
		suffix: `:${source.ino}:${ctimeMs}:${mtimeMs}:${source.mode}:${source.size}:${source.nlink}:${filesystemModeType(source.mode)}`,
		changeTimeMs: ctimeMs,
	};
}
function buildLiveOverlayCache(
	original: ReadonlyMap<string, BigIntStats>,
	baseline: WorkspaceStructureSnapshot,
): LiveOverlayBaselineCache {
	const modes = new Map<string, number>();
	const rowsByIno = new Map<bigint, LiveOverlayMetaTemplate>();
	for (const [resource, source] of original) {
		modes.set(slash(resource), process.platform === "win32" ? 0 : Number(source.mode & POSIX_PERMISSION_MASK));
		if (resource === "" || rowsByIno.has(source.ino)) continue;
		rowsByIno.set(source.ino, liveOverlayMetaTemplate(source));
	}
	const digestTemplates = new Map<string, LiveOverlayDigestTemplate>();
	for (const relative of baseline.entries.keys()) {
		if (relative === "") continue;
		const source = original.get(relative);
		if (source) digestTemplates.set(relative, liveOverlayDigestTemplate(source));
	}
	return { modes, rowsByIno, digestTemplates };
}
function patchLiveOverlayCache(
	priorOriginal: ReadonlyMap<string, BigIntStats>,
	priorCache: LiveOverlayBaselineCache | undefined,
	captured: WorkspaceCapturedVersions,
	changed: ReadonlySet<string>,
	removed: ReadonlySet<string>,
): { readonly original: Map<string, BigIntStats>; readonly cache?: LiveOverlayBaselineCache } {
	const original = new Map(priorOriginal);
	for (const rel of removed) original.delete(rel);
	for (const rel of changed) {
		const entry = captured.entries.get(rel);
		if (entry) original.set(rel, entry.captured.info);
		else original.delete(rel);
	}
	if (!priorCache) return { original };
	for (const rel of removed) {
		const prev = rel ? priorOriginal.get(rel) : undefined;
		if (prev && !prev.isDirectory() && prev.nlink > 1n)
			return { original, cache: buildLiveOverlayCache(original, captured.snapshot) };
	}
	for (const rel of changed) {
		const prev = rel ? priorOriginal.get(rel) : undefined;
		if (prev && !prev.isDirectory() && prev.nlink > 1n)
			return { original, cache: buildLiveOverlayCache(original, captured.snapshot) };
	}
	const modes = new Map(priorCache.modes);
	const rowsByIno = new Map(priorCache.rowsByIno);
	const digestTemplates = new Map(priorCache.digestTemplates);
	for (const rel of removed) {
		modes.delete(slash(rel));
		digestTemplates.delete(rel);
		const prev = rel ? priorOriginal.get(rel) : undefined;
		if (prev) rowsByIno.delete(prev.ino);
	}
	for (const rel of changed) {
		const prev = rel ? priorOriginal.get(rel) : undefined;
		const next = captured.entries.get(rel)?.captured.info;
		if (prev && (!next || prev.ino !== next.ino)) rowsByIno.delete(prev.ino);
	}
	for (const rel of changed) {
		const source = captured.entries.get(rel)?.captured.info;
		if (!source) {
			modes.delete(slash(rel));
			digestTemplates.delete(rel);
			continue;
		}
		modes.set(slash(rel), process.platform === "win32" ? 0 : Number(source.mode & POSIX_PERMISSION_MASK));
		if (rel !== "") {
			rowsByIno.set(source.ino, liveOverlayMetaTemplate(source));
			digestTemplates.set(rel, liveOverlayDigestTemplate(source));
		}
	}
	return { original, cache: { modes, rowsByIno, digestTemplates } };
}
async function canSynthesizeShieldOverlay(
	sourceRoot: string,
	sandboxRoot: string,
	overlayRootStat: BigIntStats,
	original: ReadonlyMap<string, BigIntStats>,
	entries: ReadonlyMap<string, ShieldedOverlayEntry>,
): Promise<boolean> {
	let sampleFile: [string, ShieldedOverlayEntry] | undefined;
	let sampleDir: [string, ShieldedOverlayEntry] | undefined;
	for (const [rel, entry] of entries) {
		if (!original.has(rel)) continue;
		if (!entry.isDir && !sampleFile) sampleFile = [rel, entry];
		else if (entry.isDir && !sampleDir) sampleDir = [rel, entry];
		if (sampleFile && sampleDir) break;
	}
	const matches = (probed: BigIntStats | undefined, s: BigIntStats, expectedNlink: bigint) =>
		probed !== undefined &&
		probed.dev === overlayRootStat.dev &&
		probed.ino === s.ino &&
		probed.mode === s.mode &&
		probed.nlink === expectedNlink &&
		probed.size === s.size &&
		probed.ctimeNs === s.ctimeNs &&
		probed.mtimeNs === s.mtimeNs;
	if (sampleFile) {
		const probed = await lstat(path.join(sandboxRoot, sampleFile[0]), { bigint: true }).catch(() => undefined);
		if (!matches(probed, sampleFile[1].shieldStat, sampleFile[1].shieldStat.nlink)) return false;
	}
	if (sampleDir) {
		const [probed, liveSrc] = await Promise.all([
			lstat(path.join(sandboxRoot, sampleDir[0]), { bigint: true }).catch(() => undefined),
			lstat(path.join(sourceRoot, sampleDir[0]), { bigint: true }).catch(() => undefined),
		]);
		const src = liveSrc ?? original.get(sampleDir[0]);
		if (!src || !matches(probed, sampleDir[1].shieldStat, src.nlink)) return false;
	}
	return true;
}
async function collectPreseededOverlayStats(
	sourceRoot: string,
	sandboxRoot: string,
	upperRoot: string,
	overlayRootStat: BigIntStats,
	original: ReadonlyMap<string, BigIntStats>,
	signal?: AbortSignal,
	shield?: LiveOverlayAtimeShield,
): Promise<
	| {
			readonly stats: ReadonlyMap<bigint, BigIntStats>;
			readonly sources: ReadonlyMap<bigint, BigIntStats>;
			readonly hasUpper: boolean;
			readonly synthesizedShield?: LiveOverlayAtimeShield;
	  }
	| undefined
> {
	const topUpper = await readdir(upperRoot);
	const hasShield = Boolean(shield && shield.entries.size > 0);
	if (!topUpper.length && !hasShield) return undefined;
	const bySourceIno = new Map<bigint, BigIntStats>();
	const liveSourcesByIno = new Map<bigint, BigIntStats>();
	const collectRoot = async (layerRoot: string, initial: readonly string[]) => {
		const queue = initial.slice();
		while (queue.length) {
			signal?.throwIfAborted();
			const rel = queue.pop()!;
			const layerPath = path.join(layerRoot, rel);
			const info = await lstat(layerPath, { bigint: true }).catch(() => undefined);
			if (!info) continue;
			const src = original.get(rel);
			if (src && !bySourceIno.has(src.ino)) {
				if (info.isDirectory()) await readdir(path.join(sandboxRoot, rel)).catch(() => undefined);
				const [ovl, curSrc] = await Promise.all([
					lstat(path.join(sandboxRoot, rel), { bigint: true }).catch(() => undefined),
					lstat(path.join(sourceRoot, rel), { bigint: true }).catch(() => undefined),
				]);
				if (ovl) {
					bySourceIno.set(src.ino, ovl);
					if (curSrc && sameFilesystemIdentity(src, curSrc)) liveSourcesByIno.set(src.ino, curSrc);
				}
			}
			if (info.isDirectory()) {
				for (const child of await readdir(layerPath).catch(() => [] as string[]))
					queue.push(path.join(rel, child));
			}
		}
	};
	if (topUpper.length) await collectRoot(upperRoot, topUpper);
	let synthesizedShield: LiveOverlayAtimeShield | undefined;
	if (shield && hasShield) {
		const canSynth =
			process.platform === "linux" &&
			(await canSynthesizeShieldOverlay(sourceRoot, sandboxRoot, overlayRootStat, original, shield.entries));
		if (canSynth) {
			synthesizedShield = shield;
			const dirsToPrime: string[] = [];
			const localLstat = (target: string): BigIntStats | undefined => {
				try {
					return lstatSync(target, { bigint: true });
				} catch {
					return undefined;
				}
			};
			let idx = 0;
			for (const rel of shield.dirPaths) {
				if (idx > 0 && (idx & WORKSPACE_SANDBOX_CACHE_POLICY.syncYieldIntervalMask) === 0) await yieldEventLoop();
				if ((idx++ & WORKSPACE_SANDBOX_CACHE_POLICY.abortCheckIntervalMask) === 0) signal?.throwIfAborted();
				const src = original.get(rel);
				if (!src || bySourceIno.has(src.ino)) continue;
				const curSrc = localLstat(path.join(sourceRoot, rel));
				if (curSrc && !(curSrc.atimeNs > curSrc.mtimeNs && curSrc.atimeNs > curSrc.ctimeNs))
					dirsToPrime.push(rel);
			}
			if (dirsToPrime.length) {
				await mapFilesystem(
					dirsToPrime,
					(rel) => readdir(path.join(sandboxRoot, rel)).catch(() => undefined),
					signal,
				);
			}
			idx = 0;
			for (const [rel, entry] of shield.entries) {
				if (idx > 0 && (idx & WORKSPACE_SANDBOX_CACHE_POLICY.syncYieldIntervalMask) === 0) await yieldEventLoop();
				if ((idx++ & WORKSPACE_SANDBOX_CACHE_POLICY.abortCheckIntervalMask) === 0) signal?.throwIfAborted();
				const src = original.get(rel);
				if (!src || bySourceIno.has(src.ino)) continue;
				const curSrc = localLstat(path.join(sourceRoot, rel));
				if (!curSrc || !sameFilesystemIdentity(src, curSrc)) continue;
				if (curSrc.atimeNs !== src.atimeNs) liveSourcesByIno.set(src.ino, curSrc);
				// Refresh shield atime if an earlier sandbox read triggered relatime on the shared shield lower layer.
				if (
					entry.shieldPath &&
					!(entry.shieldStat.atimeNs > entry.shieldStat.ctimeNs && entry.shieldStat.atimeNs > entry.shieldStat.mtimeNs)
				) {
					const curShield = localLstat(entry.shieldPath);
					if (curShield && curShield.ino === entry.shieldStat.ino && curShield.atimeNs !== entry.shieldStat.atimeNs) {
						const refreshed = buildShieldedEntry(curShield, entry.isDir, entry.sourceIno, entry.expectedNlink, entry.shieldPath);
						entry.shieldStat = refreshed.shieldStat;
						entry.midJson = refreshed.midJson;
						entry.endJson = refreshed.endJson;
					}
				}
				if (entry.isDir && curSrc.nlink !== entry.expectedNlink) {
					liveSourcesByIno.set(src.ino, curSrc);
					bySourceIno.set(
						src.ino,
						Object.assign(Object.create(Object.getPrototypeOf(entry.shieldStat)), entry.shieldStat, {
							dev: overlayRootStat.dev,
							blksize: overlayRootStat.blksize,
							nlink: curSrc.nlink,
						}) as BigIntStats,
					);
				}
			}
		} else {
			for (const shieldRoot of shield.roots) {
				const topShield = await readdir(shieldRoot).catch(() => [] as string[]);
				if (topShield.length) await collectRoot(shieldRoot, topShield);
			}
		}
	}
	return { stats: bySourceIno, sources: liveSourcesByIno, hasUpper: topUpper.length > 0, synthesizedShield };
}
async function preserveLiveOverlayMetadata(
	sourceRoot: string,
	overlayRoot: string,
	upperRoot: string,
	processRoot: string,
	native: boolean,
	original: ReadonlyMap<string, BigIntStats>,
	overlayRootStat: BigIntStats,
	cache: LiveOverlayBaselineCache,
	preseededBySourceIno?: ReadonlyMap<bigint, BigIntStats>,
	liveSourcesByIno?: ReadonlyMap<bigint, BigIntStats>,
	synthesizedShield?: LiveOverlayAtimeShield,
	pin?: (target: string) => Promise<BigIntStats>,
	pinSync?: (target: string) => BigIntStats,
	signal?: AbortSignal,
) {
	signal?.throwIfAborted();
	const mounts = native ? readFileSync("/proc/self/mountinfo", "utf8") : undefined;
	const atimePolicy = parseMountAtimePolicy(mounts);
	const overlayDev = overlayRootStat.dev;
	const overlayBlksize = overlayRootStat.blksize;
	const overlayDevStr = String(overlayDev);
	const overlayBlksizeStr = String(overlayBlksize);
	const fileAtimePolicy = atimePolicy(sourceRoot, false);
	const dirAtimePolicy = atimePolicy(sourceRoot, true);
	const cachedRootSource = original.get("")!;
	const currentRootSource = await lstat(sourceRoot, { bigint: true }).catch(() => undefined);
	// Refresh relatime-only atime advances on the host root so metadata projection does not replay stale checkout atime.
	const rootSource =
		currentRootSource && sameFilesystemIdentity(cachedRootSource, currentRootSource)
			? currentRootSource
			: cachedRootSource;
	const rootPhysKey = `${overlayDevStr}:${overlayRootStat.ino}`;
	const extraMappings = new Map<string, [BigIntStats, BigIntStats, number]>();
	if (native) extraMappings.set(rootPhysKey, [overlayRootStat, rootSource, dirAtimePolicy]);
	const jsonParts: string[] = [];
	if (native) jsonParts.push(serializeMetadataRow(overlayRootStat, rootSource, dirAtimePolicy));
	let i = 0;
	for (const row of cache.rowsByIno.values()) {
		if (i > 0 && (i & WORKSPACE_SANDBOX_CACHE_POLICY.syncYieldIntervalMask) === 0) await yieldEventLoop();
		if ((i++ & WORKSPACE_SANDBOX_CACHE_POLICY.abortCheckIntervalMask) === 0) signal?.throwIfAborted();
		const policy = row.isDir ? dirAtimePolicy : fileAtimePolicy;
		const preseeded = preseededBySourceIno?.get(row.ino);
		if (preseeded) {
			const physKey = `${preseeded.dev}:${preseeded.ino}`;
			if (physKey === rootPhysKey) continue;
			const effectiveSource = liveSourcesByIno?.get(row.ino) ?? row.source;
			if (native) {
				extraMappings.set(physKey, [preseeded, effectiveSource, policy]);
				jsonParts.push(serializeMetadataRow(preseeded, effectiveSource, policy));
			}
			continue;
		}
		const shielded = synthesizedShield?.bySourceIno.get(row.ino);
		if (shielded) {
			if (shielded.shieldStat.ino === overlayRootStat.ino) continue;
			if (native) {
				const liveSrc = liveSourcesByIno?.get(row.ino);
				const srcJson = liveSrc
					? JSON.stringify(SNAPSHOT_METADATA_FIELDS.map((field) => String(liveSrc[field])))
					: row.srcJson;
				jsonParts.push(
					`[["${overlayDevStr}",${shielded.midJson},"${overlayBlksizeStr}",${shielded.endJson}],${srcJson},${policy}]`,
				);
			}
			continue;
		}
		if (row.ino === overlayRootStat.ino) continue;
		if (native) {
			jsonParts.push(
				`[["${overlayDevStr}",${row.midJson},"${overlayBlksizeStr}",${row.endJson}],${row.srcJson},${policy}]`,
			);
		}
	}
	const image = native ? path.join(processRoot, "metadata.json") : undefined;
	if (image) {
		const upperStat = pinSync ? pinSync(upperRoot) : await pin!(upperRoot);
		if (upperStat.dev !== overlayDev || upperStat.ino !== overlayRootStat.ino) {
			const upperKey = `${upperStat.dev}:${upperStat.ino}`;
			extraMappings.set(upperKey, [upperStat, rootSource, dirAtimePolicy]);
			jsonParts.push(serializeMetadataRow(upperStat, rootSource, dirAtimePolicy));
		}
		const parentPhysical = pinSync ? pinSync(path.dirname(overlayRoot)) : await pin!(path.dirname(overlayRoot));
		const parentSource = await withFilesystemReadView(undefined, (view) => view.stat(path.dirname(sourceRoot)));
		const parentPolicy = atimePolicy(path.dirname(sourceRoot), true);
		extraMappings.set(`${parentPhysical.dev}:${parentPhysical.ino}`, [parentPhysical, parentSource, parentPolicy]);
		jsonParts.push(serializeMetadataRow(parentPhysical, parentSource, parentPolicy));
		await writeFile(image, `[${jsonParts.join(",")}]`, { flag: "wx", mode: 0o600 });
	}
	const lookupMapping = (stat: FilesystemObservationEvidence): [BigIntStats, BigIntStats, number] | undefined => {
		const exact = extraMappings.get(`${stat.dev}:${stat.ino}`);
		if (exact) return exact;
		if (!native || stat.dev !== overlayDev) return undefined;
		const shielded = synthesizedShield?.byShieldIno.get(stat.ino);
		if (shielded) {
			const hit = cache.rowsByIno.get(shielded.sourceIno);
			if (!hit) return undefined;
			const src = liveSourcesByIno?.get(shielded.sourceIno) ?? hit.source;
			return [
				{
					...shielded.shieldStat,
					dev: overlayDev,
					blksize: overlayBlksize,
					...(shielded.isDir ? { nlink: shielded.expectedNlink } : {}),
				} as BigIntStats,
				src,
				shielded.isDir ? dirAtimePolicy : fileAtimePolicy,
			];
		}
		const hit = cache.rowsByIno.get(stat.ino);
		if (!hit) return undefined;
		return [
			{ ...hit.source, dev: overlayDev, blksize: overlayBlksize } as BigIntStats,
			hit.source,
			hit.isDir ? dirAtimePolicy : fileAtimePolicy,
		];
	};
	return { image, mounts, mappings: extraMappings, lookupMapping, pinnedByResource: undefined, modes: cache.modes };
}
function projectOverlayEntry(baseEntry: WorkspaceStructureEntry, stat: BigIntStats): WorkspaceStructureEntry {
	const change = { changeDigest: statChangeDigest(stat), changeTimeMs: statMilliseconds(stat, "ctime") };
	if (baseEntry.kind === "file") return { ...baseEntry, ...change, object: `${stat.dev}:${stat.ino}` };
	if (baseEntry.kind === "directory") {
		return {
			...baseEntry,
			...change,
			...(baseEntry.observed
				? {
						observed: Object.fromEntries(
							FILESYSTEM_OBSERVATION_FIELDS.map((field) => [field, stat[field]]),
						) as FilesystemObservationEvidence,
					}
				: {}),
		};
	}
	return { ...baseEntry, ...change };
}
async function synthesizeLiveOverlayStructure(
	sandboxRoot: string,
	baseline: WorkspaceStructureSnapshot,
	original: ReadonlyMap<string, BigIntStats>,
	overlayRootStat: BigIntStats,
	cache: LiveOverlayBaselineCache,
	preseededBySourceIno?: ReadonlyMap<bigint, BigIntStats>,
	synthesizedShield?: LiveOverlayAtimeShield,
	signal?: AbortSignal,
): Promise<WorkspaceStructureSnapshot> {
	const overlayDev = overlayRootStat.dev;
	const overlayDevStr = String(overlayDev);
	const overlayBlksize = overlayRootStat.blksize;
	const entries = new Map<string, WorkspaceStructureEntry>();
	let i = 0;
	for (const [relative, baseEntry] of baseline.entries) {
		if (i > 0 && (i & WORKSPACE_SANDBOX_CACHE_POLICY.syncYieldIntervalMask) === 0) await yieldEventLoop();
		if ((i & WORKSPACE_SANDBOX_CACHE_POLICY.abortCheckIntervalMask) === 0) signal?.throwIfAborted();
		i++;
		if (relative === "") {
			entries.set(relative, projectOverlayEntry(baseEntry, overlayRootStat));
			continue;
		}
		const source = original.get(relative);
		const tpl = cache.digestTemplates.get(relative);
		if (!source || !tpl) return baseline;
		const preseeded = preseededBySourceIno?.get(source.ino);
		if (preseeded) {
			const projected = projectOverlayEntry(baseEntry, preseeded);
			entries.set(
				relative,
				projected.kind === "file" && projected.aliases
					? { ...projected, aliases: Object.freeze(projected.aliases.map((p) => path.join(sandboxRoot, path.relative(baseline.root, p)))) }
					: projected,
			);
			continue;
		}
		const shielded = synthesizedShield?.bySourceIno.get(source.ino);
		const suffix = shielded ? shielded.digestSuffix : tpl.suffix;
		const changeTimeMs = shielded ? shielded.changeTimeMs : tpl.changeTimeMs;
		const ino = shielded ? shielded.shieldStat.ino : source.ino;
		const change = { changeDigest: `${overlayDevStr}${suffix}`, changeTimeMs };
		entries.set(
			relative,
			baseEntry.kind === "file"
				? {
						...baseEntry,
						...change,
						object: `${overlayDevStr}:${ino}`,
						...(baseEntry.aliases
							? { aliases: Object.freeze(baseEntry.aliases.map((p) => path.join(sandboxRoot, path.relative(baseline.root, p)))) }
							: {}),
					}
				: baseEntry.kind === "directory"
					? {
							...baseEntry,
							...change,
							...(baseEntry.observed
								? {
										observed: shielded
											? {
													...Object.fromEntries(
														FILESYSTEM_OBSERVATION_FIELDS.map((field) => [
															field,
															field === "nlink" ? shielded.expectedNlink : shielded.shieldStat[field],
														]),
													),
													dev: overlayDev,
													blksize: overlayBlksize,
												} as FilesystemObservationEvidence
											: { ...baseEntry.observed, dev: overlayDev, blksize: overlayBlksize },
									}
								: {}),
						}
					: { ...baseEntry, ...change },
		);
	}
	return Object.freeze({ root: sandboxRoot, entries, complete: baseline.complete });
}
async function preserveSnapshotMetadata(
	sourceRoot: string,
	sandboxRoot: string,
	processRoot: string,
	native: boolean,
	captured?: ReadonlyMap<string, BigIntStats>,
	pin?: (target: string) => Promise<BigIntStats>,
	mergedRoot?: string,
	signal?: AbortSignal,
	pinSync?: (target: string) => BigIntStats,
	directoriesPreCreated = false,
) {
	signal?.throwIfAborted();
	const original = captured ?? (await captureSnapshotMetadata(sourceRoot));
	const names = [...original.keys()].sort((a, b) => a.length - b.length);
	const mounts = native ? readFileSync("/proc/self/mountinfo", "utf8") : undefined;
	const atimePolicy = parseMountAtimePolicy(mounts);
	// Check each parent before populating its children: a stale checkout may contain a symlink in its place.
	const resourceDepth = (resource: string) => (resource ? slash(resource).split("/").length : 0);
	const directoryLevels = new Map<number, string[]>();
	for (const resource of names)
		if (original.get(resource)!.isDirectory()) {
			const depth = resourceDepth(resource);
			const group = directoryLevels.get(depth);
			if (group) group.push(resource);
			else directoryLevels.set(depth, [resource]);
		}
	const linuxSync = process.platform === "linux";
	const lstatIfPresentSync = (target: string): BigIntStats | undefined => {
		try { return lstatSync(target, { bigint: true }); } catch (error) { if (isMissing(error)) return undefined; throw error; }
	};
	const runItems = async <T>(items: readonly T[], syncFn: (item: T) => void, asyncFn: (item: T) => Promise<void>) => {
		if (!linuxSync) return mapFilesystem(items, asyncFn, signal);
		for (let i = 0; i < items.length; i++) {
			if (i > 0 && (i & WORKSPACE_SANDBOX_CACHE_POLICY.syncYieldIntervalMask) === 0) await yieldEventLoop();
			if ((i & WORKSPACE_SANDBOX_CACHE_POLICY.abortCheckIntervalMask) === 0) signal?.throwIfAborted();
			syncFn(items[i]!);
		}
	};
	if (!(linuxSync && directoriesPreCreated)) {
		for (const [, level] of [...directoryLevels].sort(([a], [b]) => a - b)) {
			signal?.throwIfAborted();
			await runItems(
				level,
				(r) => {
					const t = path.join(sandboxRoot, r), c = lstatIfPresentSync(t);
					if (!c) mkdirSync(t); else if (!c.isDirectory()) throw new Error(`snapshot directory type changed: ${r}`);
				},
				async (r) => {
					const t = path.join(sandboxRoot, r), c = await lstat(t).catch((e) => (isMissing(e) ? undefined : Promise.reject(e)));
					if (!c) await mkdir(t); else if (!c.isDirectory()) throw new Error(`snapshot directory type changed: ${r}`);
				},
			);
		}
	}
	signal?.throwIfAborted();
	const translated: [string, BigIntStats][] = [];
	const seenObjects = new Set<string>();
	const reversed = [...names].reverse();
	const currentStats: (BigIntStats | undefined)[] = linuxSync
		? new Array(reversed.length)
		: await mapFilesystem(reversed, (r) => lstat(path.join(sandboxRoot, r), { bigint: true }).catch((e) => (isMissing(e) ? undefined : Promise.reject(e))), signal);
	if (linuxSync) {
		for (let i = 0; i < reversed.length; i++) {
			if (i > 0 && (i & WORKSPACE_SANDBOX_CACHE_POLICY.syncYieldIntervalMask) === 0) await yieldEventLoop();
			if ((i & WORKSPACE_SANDBOX_CACHE_POLICY.abortCheckIntervalMask) === 0) signal?.throwIfAborted();
			currentStats[i] = lstatIfPresentSync(path.join(sandboxRoot, reversed[i]!));
		}
	}
	const nonDirectories: [string, BigIntStats, BigIntStats][] = [];
	const directoryModes = new Map<number, [string, BigIntStats, BigIntStats][]>();
	for (const [index, resource] of reversed.entries()) {
		const current = currentStats[index];
		if (!current) continue; // A warmup can predate this name; exact input validation still decides adoption.
		const objKey = `${current.dev}:${current.ino}`;
		if (seenObjects.has(objKey)) continue;
		const source = original.get(resource)!;
		if ((source.mode & POSIX_FILE_TYPE_MASK) !== (current.mode & POSIX_FILE_TYPE_MASK)) throw new Error(`snapshot object type changed: ${resource}`);
		if (source.uid !== current.uid || source.gid !== current.gid) throw new Error(`snapshot object ownership differs: ${resource}`);
		seenObjects.add(objKey);
		const target = path.join(sandboxRoot, resource);
		translated.push([target, source]);
		if (source.isDirectory()) {
			const depth = resourceDepth(resource);
			const group = directoryModes.get(depth);
			if (group) group.push([target, source, current]);
			else directoryModes.set(depth, [[target, source, current]]);
		} else nonDirectories.push([target, source, current]);
	}
	const dirtyTimes: [string, bigint][] = [];
	const needsMode = (s: BigIntStats, c: BigIntStats) => !s.isSymbolicLink() && (c.mode & POSIX_MODE_MASK) !== (s.mode & POSIX_MODE_MASK);
	const needsTimes = (s: BigIntStats, c: BigIntStats) => c.atimeNs !== s.atimeNs || c.mtimeNs !== s.mtimeNs;
	const applyMetaSync = ([t, s, c]: [string, BigIntStats, BigIntStats]) => {
		if (needsMode(s, c)) chmodSync(t, Number(s.mode & POSIX_MODE_MASK));
		if (needsTimes(s, c)) {
			(s.isSymbolicLink() ? lutimesSync : utimesSync)(t, Number(s.atimeNs) / NS_PER_SECOND, Number(s.mtimeNs) / NS_PER_SECOND);
			dirtyTimes.push([t, s.mtimeNs]);
		}
	};
	const applyMetaAsync = async ([t, s, c]: [string, BigIntStats, BigIntStats]) => {
		if (needsMode(s, c)) await chmod(t, Number(s.mode & POSIX_MODE_MASK));
		if (needsTimes(s, c)) {
			if (!s.isSymbolicLink()) await utimes(t, Number(s.atimeNs) / NS_PER_SECOND, Number(s.mtimeNs) / NS_PER_SECOND);
			dirtyTimes.push([t, s.mtimeNs]);
		}
	};
	await runItems(nonDirectories, applyMetaSync, applyMetaAsync);
	// Set parent modes last so a read-only directory cannot prevent its own snapshot from being populated.
	for (const [, level] of [...directoryModes].sort(([a], [b]) => b - a)) {
		signal?.throwIfAborted();
		await runItems(level, applyMetaSync, applyMetaAsync);
	}
	signal?.throwIfAborted();
	if (dirtyTimes.length) await restoreModifiedTimes(dirtyTimes);
	signal?.throwIfAborted();
	let rows: [BigIntStats, BigIntStats, number][];
	let pinnedByResource: Map<string, BigIntStats> | undefined;
	if (linuxSync && pinSync && !mergedRoot) {
		rows = [];
		const pinnedByPhysicalObj = new Map<string, BigIntStats>();
		for (let i = 0; i < translated.length; i++) {
			if (i > 0 && (i & WORKSPACE_SANDBOX_CACHE_POLICY.syncYieldIntervalMask) === 0) await yieldEventLoop();
			if ((i & WORKSPACE_SANDBOX_CACHE_POLICY.abortCheckIntervalMask) === 0) signal?.throwIfAborted();
			const [target, source] = translated[i]!;
			if (!native && !source.isFile()) continue;
			const physical = pinSync(target);
			pinnedByPhysicalObj.set(`${physical.dev}:${physical.ino}`, physical);
			if (native) rows.push([physical, source, atimePolicy(path.join(sourceRoot, path.relative(sandboxRoot, target)), source.isDirectory())]);
		}
		if (native) {
			pinnedByResource = new Map<string, BigIntStats>();
			for (let i = 0; i < reversed.length; i++) {
				const current = currentStats[i];
				const physical = current && pinnedByPhysicalObj.get(`${current.dev}:${current.ino}`);
				if (physical) pinnedByResource.set(reversed[i]!, physical);
			}
		}
	} else {
		rows = (await mapFilesystem(
			translated.filter(([, source]) => native || Boolean(pin && source.isFile())),
			async ([target, source]): Promise<[BigIntStats, BigIntStats, number][]> => {
				const physical = await pin!(target);
				if (!native) return [];
				const relative = path.relative(sandboxRoot, target);
				const policy = atimePolicy(path.join(sourceRoot, relative), source.isDirectory());
				const entries: [BigIntStats, BigIntStats, number][] = [[physical, source, policy]];
				if (mergedRoot) {
					const merged = await pin!(path.join(mergedRoot, relative));
					if (merged.dev !== physical.dev || merged.ino !== physical.ino) entries.push([merged, source, policy]);
				}
				return entries;
			},
			signal,
		)).flat();
	}
	const image = native ? path.join(processRoot, "metadata.json") : undefined;
	if (image) {
		rows.push([
			pinSync ? pinSync(path.dirname(sandboxRoot)) : await pin!(path.dirname(sandboxRoot)),
			await withFilesystemReadView(undefined, (view) => view.stat(path.dirname(sourceRoot))),
			atimePolicy(path.dirname(sourceRoot), true),
		]);
		await writeFile(
			image,
			JSON.stringify(rows.map(([physical, source, policy]) => [
				...[physical, source].map((stat) => SNAPSHOT_METADATA_FIELDS.map((field) => String(stat[field]))),
				policy,
			])),
			{ flag: "wx", mode: 0o600 },
		);
	}
	return {
		image, mounts, mappings: new Map(rows.map((row) => [`${row[0].dev}:${row[0].ino}`, row])), pinnedByResource,
		modes: new Map([...original].map(([name, stat]) => [slash(name), process.platform === "win32" ? 0 : Number(stat.mode & POSIX_PERMISSION_MASK)])),
	};
}
type SourceBaselineScan = "unchanged" | "full" | { readonly dirtyDirs: readonly string[]; readonly dirtyFiles: readonly string[] };

async function scanSourceBaselineChanges(
	sourceRoot: string,
	captured: WorkspaceCapturedVersions,
	capturedAtMs: number,
	signal?: AbortSignal,
): Promise<SourceBaselineScan> {
	const dirtyDirs: string[] = [];
	const dirtyFiles: string[] = [];
	let i = 0;
	for (const [relative, { captured: prior, entry }] of captured.entries) {
		if (i > 0 && (i & WORKSPACE_SANDBOX_CACHE_POLICY.syncYieldIntervalMask) === 0) await yieldEventLoop();
		if ((i++ & WORKSPACE_SANDBOX_CACHE_POLICY.abortCheckIntervalMask) === 0) signal?.throwIfAborted();
		const fullPath = relative ? path.join(sourceRoot, relative) : sourceRoot;
		let current: BigIntStats | undefined;
		try { current = lstatSync(fullPath, { bigint: true }); } catch {}
		if (current && sameFilesystemIdentity(prior.info, current)) {
			if (current.isSymbolicLink()) {
				try { if (readlinkSync(fullPath) === prior.link) continue; } catch {}
			} else if (settledFilesystemStat(current, capturedAtMs, fullPath)) continue;
		}
		if ((!relative && (!current || !current.isDirectory())) || entry.kind === "symlink" || entry.kind === "unsupported")
			return "full";
		(entry.kind === "directory" ? dirtyDirs : dirtyFiles).push(relative);
		if (dirtyDirs.length + dirtyFiles.length > WORKSPACE_SANDBOX_CACHE_POLICY.maxIncrementalDirtyEntries) return "full";
	}
	return dirtyDirs.length || dirtyFiles.length ? { dirtyDirs, dirtyFiles } : "unchanged";
}

async function captureWorkspaceFile(
	target: string,
	capturedEntry: Awaited<ReturnType<typeof captureFilesystemEntry>>,
	size: number,
	view: FilesystemReadView,
	pool: ContentChunkPool | undefined,
	settled: WorkspaceSettledFileCache | undefined,
	inputs: ResourceObjectInputs | undefined,
	signal?: AbortSignal,
): Promise<{ readonly file: FileContentVersion; readonly usedPool: boolean }> {
	const stat = capturedEntry.info;
	const borrowed = pool && (await inputs?.borrow(target, stat, pool, view));
	if (borrowed) return { file: borrowed, usedPool: true };
	const cached = settled?.get(target, stat, capturedEntry.resolvedPath, size);
	if (cached) return { file: cached, usedPool: false };
	const capturePool = settled && size <= settled.maxFileBytes ? settled.pool : pool;
	const takenAtMs = Date.now();
	const file = await captureFileContent(
		target, size, capturePool,
		{ stat, view, ...(capturedEntry.resolvedPath ? { realPath: capturedEntry.resolvedPath } : {}) },
		signal,
	);
	if (settled && capturePool === settled.pool) settled.set(target, file, takenAtMs);
	return { file, usedPool: !!pool && capturePool === pool };
}

/** Incrementally refresh only changed directories/files from a settled baseline, failing closed to full capture. */
async function refreshSourceBaseline(
	sourceRoot: string,
	prior: WorkspaceCapturedVersions,
	scan: { readonly dirtyDirs: readonly string[]; readonly dirtyFiles: readonly string[] },
	excludes: readonly string[],
	maxFiles: number,
	maxTreeBytes: number,
	view: FilesystemReadView,
	contents: ContentChunkPool | undefined,
	settledCache: WorkspaceSettledFileCache | undefined,
	inputs: ResourceObjectInputs | undefined,
	signal?: AbortSignal,
	captureContent = true,
): Promise<
	| {
			readonly captured: WorkspaceCapturedVersions;
			readonly capturedAtMs: number;
			readonly usedContents: boolean;
			readonly changed: ReadonlySet<string>;
			readonly removed: ReadonlySet<string>;
	  }
	| undefined
> {
	const capturedAtMs = Date.now();
	const nextEntries = new Map(prior.entries);
	const nextFiles = new Map(prior.files);
	const excludeSet = new Set(excludes);
	const removed = new Set<string>();
	const changed = new Set<string>();
	const bfsQueue: string[] = [];
	let usedContents = false;
	const removeSubtree = (prefix: string) => {
		const isDir = nextEntries.get(prefix)?.entry.kind === "directory";
		nextEntries.delete(prefix);
		nextFiles.delete(prefix);
		if (!isDir) return;
		const childPrefix = prefix + path.sep;
		for (const key of nextEntries.keys())
			if (key.startsWith(childPrefix)) { nextEntries.delete(key); nextFiles.delete(key); removed.add(key); }
	};
	const readFile = async (relative: string, capturedEntry: Awaited<ReturnType<typeof captureFilesystemEntry>>) => {
		const size = Number(capturedEntry.info.size);
		if (size > maxTreeBytes) return undefined;
		const res = await captureWorkspaceFile(path.join(sourceRoot, relative), capturedEntry, size, view, contents, settledCache, inputs, signal);
		if (res.usedPool) usedContents = true;
		return res.file;
	};
	for (const dir of [...scan.dirtyDirs].sort((a, b) => a.length - b.length)) {
		signal?.throwIfAborted();
		if (!nextEntries.has(dir)) continue;
		const priorDir = prior.entries.get(dir)!;
		const capturedDir = await captureFilesystemEntry(dir ? path.join(sourceRoot, dir) : sourceRoot, "directory", view).catch(() => undefined);
		if (!capturedDir?.info.isDirectory() || capturedDir.info.dev !== priorDir.captured.info.dev || capturedDir.info.ino !== priorDir.captured.info.ino)
			return undefined;
		nextEntries.set(dir, { captured: capturedDir, entry: captureWorkspaceStructureEntry(capturedDir, excludes) });
		changed.add(dir);
		const newChildren = new Set((capturedDir.entries ?? []).filter((c) => !excludeSet.has(c.name)).map((c) => c.name));
		for (const oldChild of priorDir.captured.entries ?? []) {
			if (excludeSet.has(oldChild.name) || newChildren.has(oldChild.name)) continue;
			const rel = dir ? path.join(dir, oldChild.name) : oldChild.name;
			removed.add(rel);
			removeSubtree(rel);
		}
		for (const name of newChildren) {
			const rel = dir ? path.join(dir, name) : name;
			if (!prior.entries.has(rel)) bfsQueue.push(rel);
		}
	}
	for (let cursor = 0; cursor < bfsQueue.length; cursor++) {
		signal?.throwIfAborted();
		const rel = bfsQueue[cursor]!;
		const capturedEntry = await captureFilesystemEntry(path.join(sourceRoot, rel), "directory", view).catch(() => undefined);
		if (!capturedEntry) return undefined;
		const entry = captureWorkspaceStructureEntry(capturedEntry, excludes);
		if (entry.kind === "unsupported") return undefined;
		nextEntries.set(rel, { captured: capturedEntry, entry });
		removed.delete(rel);
		changed.add(rel);
		if (nextEntries.size - 1 > maxFiles) return undefined;
		if (entry.kind === "file" && captureContent) {
			const file = await readFile(rel, capturedEntry);
			if (!file || statChangeDigest(file.stat) !== entry.changeDigest) return undefined;
			nextFiles.set(rel, file);
		} else if (entry.kind === "directory") {
			for (const child of capturedEntry.entries ?? []) if (!excludeSet.has(child.name)) bfsQueue.push(path.join(rel, child.name));
		}
	}
	for (const rel of scan.dirtyFiles) {
		signal?.throwIfAborted();
		if (removed.has(rel) || !nextEntries.has(rel)) continue;
		const capturedEntry = await captureFilesystemEntry(path.join(sourceRoot, rel), "directory", view).catch(() => undefined);
		if (!capturedEntry?.info.isFile()) return undefined;
		const entry = captureWorkspaceStructureEntry(capturedEntry, excludes);
		if (captureContent) {
			const file = await readFile(rel, capturedEntry);
			if (!file || statChangeDigest(file.stat) !== entry.changeDigest) return undefined;
			nextFiles.set(rel, file);
		}
		nextEntries.set(rel, { captured: capturedEntry, entry });
		changed.add(rel);
	}
	if (nextEntries.size - 1 > maxFiles) return undefined;
	let structureEntries: Map<string, WorkspaceStructureEntry>;
	let needAliasResolve = captureContent;
	if (captureContent) {
		let totalBytes = 0;
		const seenInodes = new Set<string>();
		structureEntries = new Map<string, WorkspaceStructureEntry>();
		for (const [rel, { entry }] of nextEntries) {
			if (entry.kind === "file") {
				const uniqueInode = !entry.object || !seenInodes.has(entry.object);
				if (entry.object) seenInodes.add(entry.object);
				if (!nextFiles.get(rel) || (uniqueInode && (totalBytes += entry.size) > maxTreeBytes)) return undefined;
			}
			structureEntries.set(rel, entry);
		}
	} else {
		structureEntries = new Map(prior.snapshot.entries);
		for (const rel of removed) {
			const prev = prior.snapshot.entries.get(rel);
			if (prev?.kind === "file" && (prev.links !== 1 || prev.aliases)) needAliasResolve = true;
			structureEntries.delete(rel);
		}
		for (const rel of changed) {
			const prev = prior.snapshot.entries.get(rel);
			if (prev?.kind === "file" && (prev.links !== 1 || prev.aliases)) needAliasResolve = true;
			const item = nextEntries.get(rel);
			if (item) {
				if (item.entry.kind === "file" && item.entry.links !== 1) needAliasResolve = true;
				structureEntries.set(rel, item.entry);
			} else structureEntries.delete(rel);
		}
	}
	await view.verify();
	const snapshot = needAliasResolve
		? workspaceStructureSnapshot(sourceRoot, structureEntries, true)
		: Object.freeze({ root: sourceRoot, entries: structureEntries, complete: true });
	return snapshot.complete ? { captured: { snapshot, files: nextFiles, entries: nextEntries }, capturedAtMs, usedContents, changed, removed } : undefined;
}
function synthesizeInitialSandboxStructure(
	sandboxRoot: string,
	baseline: WorkspaceStructureSnapshot,
	pinnedStats: ReadonlyMap<string, BigIntStats>,
): WorkspaceStructureSnapshot | undefined {
	if (pinnedStats.size !== baseline.entries.size) return undefined;
	const entries = new Map<string, WorkspaceStructureEntry>();
	for (const [relative, baseEntry] of baseline.entries) {
		const stat = pinnedStats.get(relative);
		if (!stat) return undefined;
		const change = {
			changeDigest: statChangeDigest(stat),
			changeTimeMs: statMilliseconds(stat, "ctime"),
		};
		if (baseEntry.kind === "symlink") {
			if (!stat.isSymbolicLink()) return undefined;
			entries.set(relative, { ...baseEntry, ...change });
		} else if (baseEntry.kind === "directory") {
			if (!stat.isDirectory()) return undefined;
			entries.set(relative, {
				...baseEntry,
				observed: Object.fromEntries(
					FILESYSTEM_OBSERVATION_FIELDS.map((field) => [field, stat[field]]),
				) as FilesystemObservationEvidence,
				metadataDigest: filesystemMetadataDigest(stat),
				...change,
				mode: Number(stat.mode & 511n),
				uid: Number(stat.uid),
				gid: Number(stat.gid),
			});
		} else if (baseEntry.kind === "file") {
			if (!stat.isFile()) return undefined;
			entries.set(relative, {
				kind: "file",
				metadataDigest: filesystemMetadataDigest(stat),
				...change,
				mode: process.platform === "win32" ? 0 : Number(stat.mode & 511n),
				size: Number(stat.size),
				links: Number(stat.nlink),
				object: `${stat.dev}:${stat.ino}`,
				modified: String(stat.mtimeNs),
				ownership: `${stat.uid}:${stat.gid}:${stat.mode & 3584n}`,
			});
		} else {
			return undefined;
		}
	}
	return workspaceStructureSnapshot(sandboxRoot, entries, baseline.complete);
}
async function createWorkspaceTransactionDriver(
	workspace: ReturnType<typeof createWorkspaceObservation>,
): Promise<WorkspaceTransactionDriver> {
	// Each interval borrows the domain's original versions. Its writer later attributes overlapping changes.
	interface Capture {
		status: "exclusive" | "overlapping" | "contaminated";
		readonly before?: WorkspaceStructureSnapshot;
		readonly versions?: WorkspaceContentSnapshot;
		readonly racing: readonly string[];
	}
	const { sandboxRoot } = workspace;
	// Discard the entire unaccepted snapshot if a name disappears or an observed object changes during capture.
	const captureStructure = async (attempt = 1): Promise<WorkspaceStructureSnapshot> => {
		const last = attempt >= speculativeConfig().filesystem.stabilityAttempts;
		const snapshot = await workspace.structure.capture().catch((error: unknown) => {
			if (last || !(isMissing(error) || error instanceof FilesystemCaptureChangedError)) throw error;
		});
		return snapshot && (snapshot.complete || last) ? snapshot : captureStructure(attempt + 1);
	};
	let versions: WorkspaceContentSnapshot = {
		snapshot: workspace.initialStructure,
		files: new Map(),
	};
	let fenced = versions.snapshot.complete && !workspace.liveLower;
	const active = new Set<Capture>();
	const lock = new RuntimeLifecycleLane();
	let poisonReason = versions.snapshot.complete ? undefined : "workspace_structure_limit";
	let clock: Awaited<ReturnType<typeof openWorkspaceChangeClock>> | undefined;
	const retain = (snapshot: WorkspaceStructureSnapshot, capture = true) =>
		captureWorkspaceContent(
			snapshot,
			versions,
			async (resource, entry) =>
				capture
					? captureFileContent(
							path.resolve(sandboxRoot, resource),
							Math.min(
								entry.size,
								workspace.contents?.limits.maxLogicalBytes ?? speculativeConfig().filesystem.maxTreeBytes,
							),
							workspace.contents,
							{ digest: false },
						)
					: undefined,
			{
				maxBytes: speculativeConfig().filesystem.maxTreeBytes,
				memory: workspace.contents ? true : undefined,
				required: true,
				baseline: workspace.initialStructure,
				baselineMemory: (resource) => contentMemory(workspace.baselineFrontier.get(resource)?.content),
			},
		);
	const readVersion = async (
		original: WorkspaceContentSnapshot,
		resource: string,
		current = false,
	): Promise<RegularFileState | undefined> => {
		if (original.snapshot.entries.get(resource)?.kind !== "file") return;
		if (!original.files.has(resource))
			return workspace.baselineFrontier.has(resource)
				? workspace.baselineFrontier.get(resource)
				: workspace.readBase(resource);
		const file = original.files.get(resource);
		if (file)
			return {
				content: file.content,
				identity: file.stat,
				mode: process.platform === "win32" ? 0 : Number(file.stat.mode & 511n),
			};
		if (current)
			return readRegularState(path.resolve(sandboxRoot, resource), undefined, undefined, workspace.contents);
		throw new Error("workspace transaction input is unavailable");
	};
	if (!poisonReason) {
		try {
			clock = await openWorkspaceChangeClock(workspace);
		} catch (error) {
			poisonReason = `workspace_transaction_clock:${errorMessage(error)}`;
		}
	}
	const begin = (): Promise<WorkspaceTransactionCapture> =>
		lock.serialize(async () => {
			const overlapped = active.size > 0;
			for (const other of active) if (other.status === "exclusive") other.status = "overlapping";
			const start = poisonReason
				? undefined
				: await captureBefore(overlapped).catch((error) => {
						poisonReason = `workspace_transaction_sync:${errorMessage(error)}`;
						return undefined;
					});
			const capture: Capture = {
				status: overlapped ? "overlapping" : "exclusive",
				before: start && { ...start.versions.snapshot },
				versions: start?.versions,
				racing: start?.racing ?? [],
			};
			const input = async (resource: string, maxBytes = Infinity) => {
				if (capture.status === "contaminated" || !capture.before)
					throw new Error("workspace transaction input is unavailable");
				const entry = capture.before.entries.get(resource);
				if (entry?.kind === "file" && entry.size > maxBytes)
					throw new Error("workspace transaction input exceeds capture limit");
				return (await readVersion(capture.versions!, resource))?.content;
			};
			const inputDigest = async (resource: string): Promise<Sha256Digest | undefined> => {
				if (capture.status === "contaminated" || !capture.before)
					throw new Error("workspace transaction input is unavailable");
				const entry = capture.before.entries.get(resource);
				if (entry?.kind !== "file") return undefined;
				const versions = capture.versions!;
				const expected =
					workspace.liveLower && !versions.files.has(resource) && !workspace.baselineFrontier.has(resource)
						? workspace.liveOriginal?.get(resource)
						: undefined;
				if (expected?.isFile() && Number(expected.size) === entry.size) {
					const fullPath = path.join(workspace.sourceRoot, resource);
					const cached = cachedCapture(expected, fullPath);
					if (cached) return `sha256:${cached.hash}`;
					const takenAtMs = Date.now();
					const state = await readVersion(versions, resource);
					if (!state || state.content.byteLength !== entry.size) return undefined;
					const digest = contentDigest(state.content);
					if (state.identity && settledFilesystemStat(state.identity, takenAtMs, fullPath))
						rememberCapture({ identity: fileIdentity(state.identity), hash: digest.slice(7) }, takenAtMs);
					if (
						state.identity &&
						state.identity.size === expected.size &&
						state.identity.mtimeNs === expected.mtimeNs &&
						state.identity.ctimeNs === expected.ctimeNs &&
						settledFilesystemStat(expected, takenAtMs, fullPath)
					)
						rememberCapture({ identity: fileIdentity(expected), hash: digest.slice(7) }, takenAtMs);
					return digest;
				}
				const content = (await readVersion(versions, resource))?.content;
				return content && content.byteLength === entry.size ? contentDigest(content) : undefined;
			};
			if (capture.before) {
				workspaceVersions.set(capture.before, input);
				workspaceDigests.set(capture.before, inputDigest);
			}
			active.add(capture);
			return {
				readBefore: (resource, maxBytes) =>
					lock.serialize(async () => {
						if (!active.has(capture)) throw new Error("workspace transaction input is unavailable");
						if (!isSafeCount(maxBytes)) throw new Error("workspace transaction input budget is invalid");
						const content = await input(resource, maxBytes);
						if (content && content.byteLength > maxBytes)
							throw new Error("workspace transaction input exceeds capture limit");
						return content && readContent(content, 0, content.byteLength);
					}),
				finish: (ownership) => finish(capture, ownership),
				abort: (unchanged) => abort(capture, unchanged),
			};
		});
	/**
	 * Attribute an overlapped interval by its writer's trace: its changes are the paths it wrote, other changes are foreign and
	 * must not reach what it observed, and nothing may touch its own paths after it ended or while it ran.
	 */
	async function finish(
		capture: Capture,
		ownership?: () => Promise<WorkspaceTransactionOwnership | undefined>,
	): Promise<WorkspaceTransactionDelta> {
		const settled = await lock.serialize(async () => {
			if (!active.delete(capture)) return { reason: "transaction_already_settled" };
			if (capture.status === "contaminated" || (capture.status === "overlapping" && !ownership))
				return { reason: "overlapping_workspace_transaction" };
			if (!capture.before) return { reason: poisonReason ?? "workspace_transaction_unavailable" };
			try {
				const { versions } = await captureBefore(capture.status === "overlapping");
				const after = versions.snapshot;
				return {
					after,
					versions,
					capturedAt: Date.now(),
					paths: regularStructureTransitions(capture.before, after),
				};
			} catch (error) {
				return {
					reason: `workspace_transaction_capture:${errorMessage(error)}`,
					before: capture.before,
				};
			}
		});
		if (settled.reason !== undefined)
			return {
				complete: false,
				changes: [],
				reason: settled.reason,
				before: settled.before,
			};
		const { after, capturedAt, paths } = settled;
		const before = capture.before!;
		const owned: WorkspaceTransactionOwnership | undefined =
			capture.status === "overlapping"
				? await ownership!().catch(() => undefined)
				: {
						written: new Set(paths),
						observed: new Map(),
						endedAt: capturedAt,
						interfered: async () => false,
					};
		const incomplete = (reason: string) => ({
			complete: false,
			changes: [],
			reason,
			before,
			after,
		});
		if (!owned) return incomplete("overlapping_workspace_transaction");
		const hasOwnedWrites = owned.written.size > 0;
		// A writer owns the objects it named at either endpoint, including every alias and moved descendant.
		const named = hasOwnedWrites
			? (resource: string) =>
					workspaceAncestors(resource).some((name) => owned.written.has(name) || owned.written.has(slash(name)))
			: () => false;
		const objects = new Set<string>();
		if (hasOwnedWrites) {
			for (const snapshot of [before, after])
				for (const [name, entry] of snapshot.entries)
					if (entry.kind === "file" && entry.object && named(name)) objects.add(entry.object);
		}
		const mine = hasOwnedWrites
			? (resource: string) =>
					named(resource) ||
					[before, after].some((snapshot) => {
						const entry = snapshot.entries.get(resource);
						return entry?.kind === "file" && !!entry.object && objects.has(entry.object);
					})
			: () => false;
		const own = hasOwnedWrites ? paths.filter(mine) : [];
		const ownNames = new Set(own);
		const racing = new Set(capture.racing);
		// A foreign change reaches what it saw only if it came no later than its last look at the name or at the directory holding it.
		if (racing.size || paths.length > ownNames.size) {
			const seen = (resource: string) =>
				Math.max(
					owned.observed.get(resource) ?? -Infinity,
					owned.observed.get(path.dirname(resource).replace(/^\.$/, "")) ?? -Infinity,
				);
			for (const foreign of new Set([...racing, ...paths.filter((resource) => !ownNames.has(resource))])) {
				const changed = racing.has(foreign) ? undefined : after.entries.get(foreign)?.changeTimeMs;
				if (seen(foreign) > -Infinity && (changed === undefined || Math.floor(changed) <= seen(foreign)))
					return incomplete(`overlapping_workspace_input:${foreign}`);
			}
		}
		if (!hasOwnedWrites) {
			return {
				complete: true,
				changes: [],
				before,
				after: capture.status === "overlapping" ? before : after,
			};
		}
		const late = own.find(
			(resource) => Math.floor(after.entries.get(resource)?.changeTimeMs ?? -Infinity) > owned.endedAt,
		);
		if (late !== undefined) return incomplete(`overlapping_workspace_write:${late}`);
		const targets = new Set([...owned.written, ...own].flatMap(workspaceAncestors));
		if (targets.size && (await owned.interfered(targets, capturedAt)))
			return incomplete("overlapping_workspace_write");
		let changes: WorkspaceRegularDelta[];
		try {
			let beforeBytes = 0;
			let afterBytes = 0;
			// Its own paths' endpoints are independent reads; they are judged in order, the first that fails deciding.
			const captured = await mapFilesystem(
				own,
				async (relativePath): Promise<string | WorkspaceRegularDelta> => {
					if (
						capture.versions!.files.has(relativePath) &&
						!capture.versions!.files.get(relativePath) &&
						before.entries.get(relativePath)?.kind === "file"
					)
						return `overlapping_workspace_before:${relativePath}`;
					const previous = await readVersion(capture.versions!, relativePath);
					const entry = after.entries.get(relativePath);
					const current = await readVersion(settled.versions, relativePath, true);
					beforeBytes += contentMemory(previous?.content);
					afterBytes += contentMemory(current?.content);
					if (Math.max(beforeBytes, afterBytes) > speculativeConfig().filesystem.maxTreeBytes)
						return "workspace transaction exceeds memory budget";
					if (
						entry?.kind === "file" &&
						(!current?.identity || statChangeDigest(current.identity) !== entry.changeDigest)
					)
						return `overlapping_workspace_write:${relativePath}`;
					return {
						relativePath,
						...(previous ? { before: previous.content, beforeMode: previous.mode } : {}),
						...(current ? { after: current.content, afterMode: current.mode } : {}),
					};
				},
			);
			const failure = captured.find((change): change is string => typeof change === "string");
			if (failure !== undefined) return incomplete(failure);
			changes = captured as WorkspaceRegularDelta[];
		} catch (error) {
			return incomplete(`workspace_transaction_capture:${errorMessage(error)}`);
		}
		let nextAfter = after;
		if (capture.status === "overlapping") {
			const entries = new Map(before.entries);
			// Both object names and their owned directories advance together; everything else stays as it began.
			for (const name of new Set([...before.entries.keys(), ...after.entries.keys()])) {
				const entry = after.entries.get(name);
				const previous = before.entries.get(name);
				if (!ownNames.has(name) && ((entry ?? previous)?.kind !== "directory" || !mine(name))) continue;
				if (entry) entries.set(name, entry);
				else entries.delete(name);
			}
			nextAfter = workspaceStructureSnapshot(after.root, entries, after.complete);
		}
		return {
			complete: true,
			changes,
			before,
			after: nextAfter,
		};
	}
	async function captureBefore(overlapped = false): Promise<{
		readonly versions: WorkspaceContentSnapshot;
		readonly racing: readonly string[];
	}> {
		try {
			for (let attempt = 0; attempt < speculativeConfig().filesystem.stabilityAttempts; attempt++) {
				const current = await captureStructure();
				if (fenced && sameWorkspaceChangeSnapshot(current, versions.snapshot))
					return { versions, racing: [] };
				await advanceWorkspaceChangeClock(clock, current);
				const checkpoint = await captureStructure();
				if (!sameWorkspaceChangeSnapshot(current, checkpoint)) continue;
				regularStructureTransitions(versions.snapshot, checkpoint);
				fenced = false;
				versions = await retain(checkpoint);
				const verified = await captureStructure();
				if (!sameWorkspaceChangeSnapshot(checkpoint, verified)) continue;
				fenced = true;
				return { versions, racing: [] };
			}
			throw new Error("workspace did not stabilize before transaction execution");
		} catch (error) {
			if (!overlapped) throw error;
			// A still-moving start keeps its racing names unread until their writers can prove ownership.
			const current = await captureStructure();
			await advanceWorkspaceChangeClock(clock, current);
			const before = await captureStructure();
			const racing = regularStructureTransitions(current, before);
			regularStructureTransitions(versions.snapshot, before);
			fenced = false;
			versions = await retain(before, false);
			return { versions, racing };
		}
	}
	const abort = (capture: Capture, unchanged?: true): Promise<void> =>
		lock.serialize(async () => {
			if (active.delete(capture) && !unchanged) for (const other of active) other.status = "contaminated";
		});
	const dispose = (): Promise<void> =>
		lock.serialize(async () => {
			for (const capture of active) capture.status = "contaminated";
			active.clear();
			const closingClock = clock;
			clock = undefined;
			await closingClock?.handle.close();
		});
	return { begin, dispose };
}
/** Remove a tree this process owns, whatever modes a command left in it: a directory without owner write or search keeps its entries. */
const removeOwnedTree = async (target: string): Promise<void> => {
	if (process.platform !== "win32") {
		try {
			await execHostFile("/bin/rm", ["-rf", "--", target], { windowsHide: true });
			return;
		} catch {
			/* Fall back to permission grant + fs.rm when /bin/rm fails (e.g. read-only dir) or is absent. */
		}
	}
	await rm(target, { recursive: true, force: true }).catch(async (error: unknown) => {
		if (!hasErrorCode(error, "EACCES")) throw error;
		const grant = async (directory: string): Promise<void> => {
			if (!(await lstat(directory).catch(() => undefined))?.isDirectory()) return;
			await chmod(directory, 0o700).catch(() => {});
			for (const entry of await readFilesystemDirectory(directory).catch(() => []))
				if (entry.isDirectory()) await grant(path.join(directory, entry.name));
		};
		await grant(target);
		await rm(target, { recursive: true, force: true });
	});
};
function throwIfAborted(signal?: AbortSignal): void {
	if (!signal?.aborted) return;
	throw signal.reason instanceof Error ? signal.reason : new Error("sandbox preparation aborted");
}
/** Case-insensitive volumes, and win32 trailing dots and spaces, spell the same excluded entry differently. */
const snapshotSegment =
	process.platform === "win32"
		? (segment: string) => segment.replace(/[. ]+$/u, "").toLowerCase()
		: process.platform === "darwin"
			? (segment: string) => segment.toLowerCase()
			: (segment: string) => segment;
function isSnapshotExcluded(relative: string): boolean {
	return relative
		.split("/")
		.map(snapshotSegment)
		.some(
			(segment) =>
				(speculativeConfig().filesystem.excludes as readonly string[]).includes(segment) ||
				(segment.startsWith(SANDBOX_STAGING_FILE_PREFIX) && segment.endsWith(".tmp")),
		);
}
async function collectSandboxChanges(
	workspace: ReturnType<typeof createWorkspaceObservation>,
	frontier: readonly string[],
): Promise<readonly SandboxFileChange[]> {
	return withFilesystemReadView(undefined, async (view) => {
		const resources = [...new Set(frontier)]
			.filter((resource) => !isSnapshotExcluded(slash(resource)))
			.sort();
		// Changed files share their directories: each is walked once, and the files are read concurrently.
		const capture = sharedWalk(captureFilesystemEntry);
		// Changed files share their directories: each is walked once, and the files are read concurrently.
		const source = sharedWalk((target) => captureFilesystemEntry(target, undefined, view));
		return mapFilesystem(resources, async (resource): Promise<SandboxFileChange> => {
			if (!resource || path.isAbsolute(resource) || resource.split("/").includes(".."))
				throw new Error(`invalid sandbox change path: ${resource}`);
			const target = path.resolve(workspace.sourceRoot, resource);
			const sandboxTarget = path.resolve(workspace.sandboxRoot, resource);
			if (
				!containsFilesystemPath(workspace.sourceRoot, target) ||
				!containsFilesystemPath(workspace.sandboxRoot, sandboxTarget)
			)
				throw new Error(`sandbox change escapes workspace: ${resource}`);
			await assertNoSymlinkPath(workspace.sourceRoot, target, source);
			await assertNoSymlinkPath(workspace.sandboxRoot, sandboxTarget, capture);
			const before = workspace.baselineFrontier.has(resource)
				? workspace.baselineFrontier.get(resource)
				: await workspace.readBase(resource);
			const after = await readRegularState(sandboxTarget, undefined, undefined, workspace.contents);
			return {
				root: workspace.sourceRoot,
				target,
				resource,
				before: before?.content,
				after: after?.content,
				beforeMode: before?.mode,
				afterMode: after?.mode,
				afterModified: after?.identity && String(after.identity.mtimeNs),
				...(before?.settled ? { beforeIdentity: before.settled } : {}),
			};
		});
	});
}
/** Changed upper objects select the merged paths to read; actual directory names
 * decide visibility without a second implementation of OverlayFS whiteouts. */
function createOverlayStructureCapture(
	sandboxRoot: string,
	{ baseline, device, upperRoot }: NonNullable<SandboxWorkspaceObservation["overlay"]>,
	versions?: FilesystemVersionSource,
) {
	const capture = new WorkspaceStructureCapture(
		upperRoot,
		{
			maxFiles: speculativeConfig().filesystem.maxTreeEntries,
			layered: true,
			visitEntry: (relative) => !isSnapshotExcluded(slash(relative)),
			observeStat: (relative, stat) => {
				if (!stat.isDirectory() && !stat.isFile() && !(stat.isCharacterDevice() && stat.rdev === 0n))
					throw new Error(`unsupported OverlayFS upper inode: ${relative}`);
			},
		},
		versions,
	);
	let previous:
		| {
				readonly upper: WorkspaceStructureSnapshot;
				readonly merged: WorkspaceStructureSnapshot;
				readonly listings: ReadonlyMap<string, ReadonlySet<string>>;
		  }
		| undefined;
	return async (): Promise<WorkspaceStructureSnapshot> => {
		const retained = previous;
		const upper = await capture.capture();
		if (retained?.upper === upper) return retained.merged;
		if (!upper.complete) throw new Error("OverlayFS structure frontier is incomplete");
		const entries = new Map(
			[...baseline.entries].map(([name, entry]) => [
				name,
				entry.kind === "file" && entry.object
					? { ...entry, object: `${device}:${entry.object.split(":")[1]}` }
					: entry,
			]),
		);
		const refresh = new Set<string>();
		const dirty = new Set<string>();
		const listings = new Map<string, ReadonlySet<string>>();
		for (const [resource, entry] of upper.entries)
			for (const name of workspaceAncestors(resource)) {
				refresh.add(name);
				if (retained?.upper.entries.get(resource) !== entry) dirty.add(name);
			}
		await mapFilesystem([...refresh], async (resource) => {
			let entry: WorkspaceStructureEntry | undefined;
			if (retained && !dirty.has(resource)) {
				entry = retained.merged.entries.get(resource);
				listings.set(resource, retained.listings.get(resource)!);
			} else {
				const captured = await captureFilesystemEntry(path.join(sandboxRoot, resource), "directory").catch(
					(error) => {
						if (!isMissing(error)) throw error;
					},
				);
				entry = captured
					? captureWorkspaceStructureEntry(captured, resource ? [] : speculativeConfig().filesystem.excludes)
					: undefined;
				listings.set(resource, new Set(captured?.entries?.map((child) => child.name)));
			}
			if (entry) entries.set(resource, entry);
			else entries.delete(resource);
		});
		for (const name of entries.keys())
			for (let current = name; current; current = path.dirname(current).replace(/^\.$/, "")) {
				const names = listings.get(path.dirname(current).replace(/^\.$/, ""));
				if (names && !names.has(path.basename(current))) {
					entries.delete(name);
					break;
				}
			}
		const merged = workspaceStructureSnapshot(
			sandboxRoot,
			entries,
			baseline.complete && entries.size - 1 <= speculativeConfig().filesystem.maxTreeEntries,
		);
		previous = { upper, merged, listings };
		return merged;
	};
}
async function assertCommitTarget(
	change: SandboxWorkspaceChange,
	capture?: typeof captureFilesystemEntry,
): Promise<void> {
	const root = path.resolve(change.root);
	const target = path.resolve(change.target);
	if (
		!containsFilesystemPath(root, target) ||
		(target === root && !change.validationOnly) ||
		target !== path.resolve(root, change.resource) ||
		isSnapshotExcluded(slash(change.resource))
	) {
		throw new Error(`sandbox commit path escapes workspace: ${change.resource}`);
	}
	if (
		change.kind === "directory" &&
		change.operation &&
		(!change.after || (change.operation === "mkdir" && change.before))
	) {
		throw new Error("Native directory creation requires an absent baseline and a sealed result");
	}
	if (change.kind !== "directory")
		for (const name of [
			...(change.aliases ?? []),
			...(change.afterAliases ?? []),
			...(change.object ? [change.object.path] : []),
		]) {
			if (!path.isAbsolute(name) || !containsFilesystemPath(root, name) || path.resolve(name) === root)
				throw new Error("file object name escapes workspace");
		}
	await assertNoSymlinkPath(root, target, capture);
}
export async function readRegularState(
	target: string,
	maxBytes?: number,
	view?: FilesystemReadView,
	contents?: ContentChunkPool,
): Promise<RegularFileState | undefined> {
	try {
		const limit = Math.min(
			maxBytes ?? Infinity,
			contents?.limits.maxLogicalBytes ?? speculativeConfig().filesystem.maxTreeBytes,
		);
		const captured = await captureFileContent(target, limit, contents, {
			digest: false,
			view,
		});
		return {
			content: captured.content,
			mode: process.platform === "win32" ? 0 : Number(captured.stat.mode & 511n),
			identity: captured.stat,
		};
	} catch (error) {
		if (isMissing(error)) return undefined;
		throw error;
	}
}
export async function assertFileAliases(
	root: string,
	target: string,
	aliases: readonly string[],
	identity?: BigIntStats,
	view = FilesystemReadView.ambient(),
): Promise<void> {
	if (!identity || identity.nlink !== BigInt(aliases.length) || !aliases.includes(target))
		throw new Error("file alias set changed");
	for (const alias of aliases) {
		await assertNoSymlinkPath(root, alias, (target, read) => captureFilesystemEntry(target, read, view));
		if (!sameFilesystemIdentity(identity, await view.stat(alias)))
			throw new Error("file alias identity changed");
	}
}
/** Capture a directory without following links and reject concurrent namespace changes. */
export async function readSandboxDirectoryState(
	target: string,
	captureNames?: (names: readonly string[]) => void,
	view?: FilesystemReadView,
): Promise<SandboxDirectoryState | undefined> {
	try {
		const { info, entries } = await captureFilesystemEntry(target, "directory", view);
		if (!entries) throw new Error(`sandbox resource is not a real directory: ${target}`);
		captureNames?.(entries.map((entry) => entry.name));
		return {
			entriesDigest: directoryEntriesDigest(entries),
			mode: Number(info.mode & 511n),
			uid: Number(info.uid),
			gid: Number(info.gid),
		};
	} catch (error) {
		if (isMissing(error)) return undefined;
		throw error;
	}
}
export function matchesSandboxBaseline(
	change: SandboxWorkspaceChange,
	state: RegularFileState | SandboxDirectoryState | undefined,
): boolean {
	if (change.kind === "directory")
		return change.validationOnly ? !!state === !!change.before : sameSandboxState(state, change.before);
	return sameSandboxState(state, change.before && { content: change.before, mode: change.beforeMode ?? 0 });
}
export function sameSandboxState(
	left: RegularFileState | SandboxDirectoryState | undefined,
	right: RegularFileState | SandboxDirectoryState | undefined,
): boolean {
	if (!left || !right) return left === right;
	if ("content" in left || "content" in right)
		return (
			"content" in left &&
			"content" in right &&
			sameContent(left.content, right.content) &&
			(right.mode === 0 || sameExecutableMode(left.mode, right.mode))
		);
	return (
		left.entriesDigest === right.entriesDigest &&
		left.mode === right.mode &&
		left.uid === right.uid &&
		left.gid === right.gid
	);
}
async function verifySandboxDirectoryAfter(
	change: SandboxDirectoryChange,
	view = FilesystemReadView.ambient(),
): Promise<readonly string[] | undefined> {
	// Native mkdir observes existence; subsequent new-entry reads/access need their own proof.
	let names: readonly string[] | undefined;
	if (change.operation === "copy_up") {
		const actual = await view.stat(change.target);
		if (
			!actual.isDirectory() ||
			Number(actual.mode & 0o777n) !== change.after?.mode ||
			Number(actual.uid) !== change.after.uid ||
			Number(actual.gid) !== change.after.gid
		)
			throw new Error(`private directory permissions changed while committing: ${change.resource}`);
		return;
	}
	const same = change.operation
		? (await view.stat(change.target)).isDirectory()
		: sameSandboxState(
				await readSandboxDirectoryState(
					change.target,
					(captured) => {
						names = captured;
					},
					view,
				),
				change.after,
			);
	if (!same) throw new Error(`directory changed while committing: ${change.resource}`);
	return names;
}
function assertExistingInputPolicy(change: SandboxWorkspaceChange): void {
	// Default ACLs and other inherited creation policy are not observable through this binding.
	if (!change.validationOnly && change.before === undefined)
		throw new Error("Created input permissions require authoritative execution");
}
function sandboxChangeBytes(change: SandboxWorkspaceChange | undefined): number {
	return !change || change.kind === "directory"
		? 0
		: contentMemory(change.before) + contentMemory(change.after);
}
/** Take ownership once, before cleanup or commit locks can yield to a retained caller reference. */
function ownSandboxChanges(
	changes: readonly SandboxWorkspaceChange[],
	project = (name: string) => path.resolve(name),
): SandboxWorkspaceChange[] {
	const result = new Map<string, SandboxWorkspaceChange>();
	for (const change of changes) {
		const key = filesystemPathKey(change.target);
		const previous = result.get(key);
		if (!previous) {
			result.set(key, change);
			continue;
		}
		if (
			filesystemPathKey(previous.root) !== filesystemPathKey(change.root) ||
			(previous.kind === "directory") !== (change.kind === "directory") ||
			previous.validationOnly !== change.validationOnly ||
			previous.operation !== change.operation ||
			(previous.kind !== "directory" &&
				change.kind !== "directory" &&
				JSON.stringify(projectFileMutation(previous)) !== JSON.stringify(projectFileMutation(change)))
		) {
			throw new Error(`inconsistent sandbox baseline: ${change.resource}`);
		}
		const same =
			previous.kind === "directory" && change.kind === "directory"
				? sameSandboxState(previous.before, change.before)
				: previous.kind !== "directory" &&
					change.kind !== "directory" &&
					sameContent(previous.before, change.before) &&
					(previous.beforeMode === undefined ||
						change.beforeMode === undefined ||
						sameExecutableMode(previous.beforeMode, change.beforeMode));
		if (!same) throw new Error(`inconsistent sandbox baseline: ${change.resource}`);
		const baseline =
			previous.kind === "directory"
				? { before: previous.before }
				: {
						before: previous.before,
						beforeMode: previous.beforeMode,
						beforeIdentity: previous.beforeIdentity,
					};
		result.set(key, {
			...change,
			...baseline,
			accessMode: (previous.accessMode ?? 0) | (change.accessMode ?? 0),
		} as SandboxWorkspaceChange);
	}
	return [...result.values()]
		.map((change): SandboxWorkspaceChange => {
			const target = {
				root: project(change.root),
				target: project(change.target),
			};
			return change.kind === "directory"
				? {
						...change,
						...target,
						before: change.before && { ...change.before },
						after: change.after && { ...change.after },
					}
				: {
						...change,
						...target,
						...projectFileMutation(change, project),
						before: ownContent(change.before),
						after: ownContent(change.after),
					};
		})
		.sort((left, right) => filesystemPathKey(left.target).localeCompare(filesystemPathKey(right.target)));
}
async function restoreChanges(
	changes: readonly SandboxWorkspaceChange[],
	baselines: ReadonlyMap<SandboxWorkspaceChange, RegularFileState | SandboxDirectoryState | undefined>,
	view: FilesystemReadView,
	contents?: ContentChunkPool,
): Promise<void> {
	const errors: unknown[] = [];
	for (const change of [...changes].reverse()) {
		try {
			await assertCommitTarget(change, (target, read) => captureFilesystemEntry(target, read, view));
			const baseline = baselines.get(change);
			if (change.kind === "directory") {
				const directory = baseline as SandboxDirectoryState | undefined;
				if (!directory) {
					try {
						await rmdir(change.target);
					} catch (error) {
						if (!isMissing(error)) throw error;
					}
				} else {
					const current = await readSandboxDirectoryState(change.target, undefined, view);
					if (!current) {
						await createParentDirectories(change.root, change.target, view);
						await mkdir(change.target, { mode: directory.mode });
					}
					if (process.platform !== "win32") await chmod(change.target, directory.mode);
				}
				continue;
			}
			const file = baseline as RegularFileState | undefined;
			if (!file) await rm(change.target, { force: true });
			else {
				const temporary = await stageAtomicWrite(file.content, file.mode, change.root);
				try {
					await createParentDirectories(change.root, change.target, view);
					await replaceFile(temporary, change.target, file.mode);
				} finally {
					await rm(temporary, { force: true }).catch(() => undefined);
				}
			}
		} catch (error) {
			errors.push(error);
		}
	}
	for (const change of changes) {
		try {
			const baseline = baselines.get(change);
			const current =
				change.kind === "directory"
					? await readSandboxDirectoryState(change.target, undefined, view)
					: await readRegularState(change.target, undefined, view, contents);
			if (!sameSandboxState(current, baseline))
				throw new Error(`sandbox rollback did not restore: ${change.resource}`);
		} catch (error) {
			errors.push(error);
		}
	}
	if (errors.length > 0) throw new AggregateError(errors, "failed to restore sandbox commit changes");
}
function resolveCommitMode(
	current: RegularFileState | undefined,
	change: SandboxFileChange,
): number | undefined {
	if (process.platform === "win32") return undefined;
	if (change.afterMode === undefined) return current?.mode ?? 0o644;
	if (!current || change.beforeMode === undefined) return change.afterMode;
	if (sameExecutableMode(change.beforeMode, change.afterMode)) return current.mode;
	return isExecutableMode(change.afterMode)
		? current.mode | (change.afterMode & 0o111)
		: current.mode & ~0o111;
}
function sameExecutableMode(left: number, right: number): boolean {
	return isExecutableMode(left) === isExecutableMode(right);
}
function isExecutableMode(mode: number): boolean {
	return (mode & 0o111) !== 0;
}
async function stageAtomicWrite(
	content: ContentVersion,
	mode: number | undefined,
	stagingDirectory: string,
): Promise<string> {
	await mkdir(stagingDirectory, { recursive: true });
	const temporary = path.join(stagingDirectory, `${SANDBOX_STAGING_FILE_PREFIX}${randomUUID()}.tmp`);
	const fileMode = process.platform === "win32" ? undefined : mode;
	const handle = await open(temporary, "wx", fileMode ?? 0o600);
	let staged = false;
	try {
		await writeContent(handle, content);
		await handle.sync();
		if (fileMode !== undefined) await handle.chmod(fileMode);
		staged = true;
		return temporary;
	} finally {
		await handle.close().catch(() => undefined);
		if (!staged) await rm(temporary, { force: true }).catch(() => undefined);
	}
}
export async function createParentDirectories(
	sourceRoot: string,
	target: string,
	view: FilesystemReadView,
	created?: string[],
	ensured?: Set<string>,
): Promise<void> {
	const root = path.resolve(sourceRoot);
	const parent = path.dirname(path.resolve(target));
	const relative = relativeFilesystemPath(root, parent);
	if (relative === undefined) throw new Error(`sandbox commit path escapes workspace: ${target}`);
	let current = root;
	for (const segment of relative.split(path.sep).filter(Boolean)) {
		current = path.join(current, segment);
		if (ensured?.has(current)) continue; // This commit made or found it real; each change's own path check precedes this.
		try {
			await mkdir(current);
			created?.push(current);
		} catch (error) {
			if (!hasErrorCode(error, "EEXIST")) throw error;
			const info = await view.stat(current);
			if (info.isSymbolicLink() || !info.isDirectory()) {
				throw new Error(`sandbox commit parent is not a real directory: ${current}`, { cause: error });
			}
		}
		ensured?.add(current);
	}
}
/** Give files back the modification times their producers left, which later readers may have observed. Node sets only
 * microseconds, so Linux uses the shared native binding or coreutils; elsewhere a file keeps its commit's time. */
const nativeRestoreTimeBuffer = Buffer.allocUnsafe(8192);
export async function restoreModifiedTimes(
	files: readonly (readonly [target: string, modified: bigint | string | undefined])[],
): Promise<void> {
	const pairs: string[] = [];
	for (const [target, modified] of files) {
		let sec: bigint;
		let nsec: bigint;
		if (typeof modified === "bigint") {
			if (modified < 0n) continue;
			sec = modified / 1_000_000_000n;
			nsec = modified % 1_000_000_000n;
		} else if (modified && /^\d+$/.test(modified)) {
			const ns = BigInt(modified);
			sec = ns / 1_000_000_000n;
			nsec = ns % 1_000_000_000n;
		} else continue;
		if (nativeFilesystem) {
			const pathBytes = Buffer.byteLength(target);
			const total = 17 + pathBytes;
			const record =
				total <= nativeRestoreTimeBuffer.length
					? nativeRestoreTimeBuffer.subarray(0, total)
					: Buffer.allocUnsafe(total);
			record.writeBigInt64LE(sec, 0);
			record.writeBigInt64LE(nsec, 8);
			record.write(target, 16, pathBytes, "utf8");
			record[16 + pathBytes] = 0;
			if (nativeFilesystem(-3, record) !== 0) throw new Error(`could not restore modification time: ${target}`);
		} else {
			pairs.push(`@${sec}.${String(nsec).padStart(9, "0")}`, target);
		}
	}
	for (
		let start = 0;
		process.platform === "linux" && start < pairs.length;
		start += speculativeConfig().filesystem.timestampRestoreBatch
	)
		await execHostFile("sh", [
			"-c",
			'while [ $# -gt 0 ]; do touch -chm -d "$1" -- "$2" || exit; shift 2; done',
			"sh",
			...pairs.slice(start, start + speculativeConfig().filesystem.timestampRestoreBatch),
		]);
}
async function replaceFile(temporary: string, target: string, mode?: number): Promise<void> {
	await rename(temporary, target);
	if (mode !== undefined && process.platform !== "win32") await chmod(target, mode);
}
let cachedCodingAgent: Promise<typeof import("@earendil-works/pi-coding-agent")> | undefined;
/** Root and every proven file name share the native queue; resolved keys give all transactions one strict order. */
async function withCommitLocks<T>(
	changes: readonly SandboxWorkspaceChange[],
	run: () => Promise<T>,
	view: FilesystemReadView,
): Promise<T> {
	if (!changes.length) return run();
	try {
		const names = [
			...new Set(
				changes
					.flatMap((change) => [
						change.root,
						change.target,
						...(change.kind === "directory"
							? []
							: [...(change.aliases ?? []), ...(change.object ? [change.object.path] : [])]),
					])
					.map((name) => path.resolve(name)),
			),
		];
		const resolve = () =>
			mapFilesystem(names, (name) =>
				view.realpath(name).catch((error) => {
					if (isMissing(error) || hasErrorCode(error, "ENOTDIR")) return name;
					throw error;
				}),
			);
		const keys = await resolve();
		const { withFileMutationQueue } = await (cachedCodingAgent ??= import("@earendil-works/pi-coding-agent"));
		const apply = async () => {
			if ((await resolve()).some((key, index) => key !== keys[index]))
				throw new Error("commit file names changed while waiting");
			return run();
		};
		return await [...new Set(keys)]
			.sort()
			.reduceRight((next, key) => () => withFileMutationQueue(key, next), apply)();
	} catch (error) {
		throw effectCommitFailure(error, "recoverable");
	}
}
/** Materialize the same immutable content records used by reads and transaction deltas. */
async function materializeWorkspaceTree(
	tree: WorkspaceContentSnapshot,
	root: string,
	signal?: AbortSignal,
): Promise<void> {
	signal?.throwIfAborted();
	await mkdir(root);
	const absRoot = path.resolve(root);
	const rootPrefix = absRoot.endsWith(path.sep) ? absRoot : absRoot + path.sep;
	const directories = new Map<number, string[]>();
	const objects = new Map<string, string>();
	const primaryFiles: { target: string; mode: number; content: FileContentVersion["content"] }[] = [];
	const linkedFiles: { source: string; target: string }[] = [];
	const symlinks: { relative: string; linkTarget: string; target: string }[] = [];
	for (const [relative, entry] of tree.snapshot.entries) {
		if (!relative) continue;
		const target =
			!path.isAbsolute(relative) && !relative.includes("..")
				? path.join(absRoot, relative)
				: path.resolve(absRoot, relative);
		if (!target.startsWith(rootPrefix) || (relative.includes("..") && !containsFilesystemPath(absRoot, target)))
			throw new Error("snapshot entry escapes workspace");
		if (entry.kind === "directory") {
			let depth = 1;
			for (let i = 0; i < relative.length; i++) {
				const ch = relative.charCodeAt(i);
				if (ch === 47 || ch === 92) depth++;
			}
			const group = directories.get(depth);
			if (group) group.push(target);
			else directories.set(depth, [target]);
		} else if (entry.kind === "file") {
			const captured = tree.files.get(relative);
			if (!captured) throw new Error(`snapshot file unavailable: ${relative}`);
			if (entry.links > 1 && entry.aliases?.length !== entry.links)
				throw new Error("workspace hardlink namespace is not closed");
			const existing = entry.object && objects.get(entry.object);
			if (existing) linkedFiles.push({ source: existing, target });
			else {
				primaryFiles.push({ target, mode: entry.mode, content: captured.content });
				if (entry.object) objects.set(entry.object, target);
			}
		} else if (entry.kind === "symlink") {
			const resolved = path.resolve(path.dirname(path.join(tree.snapshot.root, relative)), entry.target);
			if (path.isAbsolute(entry.target) || !containsFilesystemPath(tree.snapshot.root, resolved))
				throw new Error("snapshot symlink escapes workspace");
			symlinks.push({ relative, linkTarget: entry.target, target });
		} else throw new Error(`unsupported snapshot entry: ${relative}`);
	}
	for (const [, level] of [...directories].sort(([a], [b]) => a - b)) {
		signal?.throwIfAborted();
		if (process.platform === "linux") {
			for (let i = 0; i < level.length; i++) {
				if (i > 0 && (i & WORKSPACE_SANDBOX_CACHE_POLICY.syncYieldIntervalMask) === 0) await yieldEventLoop();
				if ((i & WORKSPACE_SANDBOX_CACHE_POLICY.abortCheckIntervalMask) === 0) signal?.throwIfAborted();
				mkdirSync(level[i]!, { recursive: true });
			}
		} else {
			await mapFilesystem(level, (target) => mkdir(target, { recursive: true }), signal);
		}
	}
	signal?.throwIfAborted();
	const writeExclusiveSync = (target: string, mode: number, data?: Uint8Array) => {
		const fd = openSync(target, fsConstants.O_WRONLY | fsConstants.O_CREAT | fsConstants.O_EXCL, mode);
		try {
			if (data) {
				for (let written = 0; written < data.length; ) {
					const count = writeSync(fd, data, written, data.length - written);
					if (!count) throw new Error("content write made no progress");
					written += count;
				}
			}
		} finally {
			closeSync(fd);
		}
	};
	const asyncPrimaryFiles: typeof primaryFiles = [];
	if (process.platform === "linux") {
		for (let i = 0; i < primaryFiles.length; i++) {
			if (i > 0 && (i & WORKSPACE_SANDBOX_CACHE_POLICY.syncYieldIntervalMask) === 0) await yieldEventLoop();
			if ((i & WORKSPACE_SANDBOX_CACHE_POLICY.abortCheckIntervalMask) === 0) signal?.throwIfAborted();
			const item = primaryFiles[i]!;
			const { target, mode, content } = item;
			if (content.byteLength <= WORKSPACE_SANDBOX_CACHE_POLICY.syncMaterializeDirectMaxBytes) {
				const direct =
					content.byteLength === 0
						? undefined
						: content instanceof Uint8Array
							? content
							: content.pool.readDirect(content.manifest);
				if (content.byteLength === 0 || direct) {
					writeExclusiveSync(target, mode, direct);
					continue;
				}
			}
			asyncPrimaryFiles.push(item);
		}
	} else {
		asyncPrimaryFiles.push(...primaryFiles);
	}
	if (asyncPrimaryFiles.length) {
		await mapFilesystem(
			asyncPrimaryFiles,
			async ({ target, mode, content }) => {
				signal?.throwIfAborted();
				if (
					process.platform === "linux" &&
					content.byteLength <= WORKSPACE_SANDBOX_CACHE_POLICY.syncMaterializeAsyncChunkMaxBytes
				) {
					const block = content.byteLength > 0 ? await readContent(content, 0, content.byteLength) : undefined;
					signal?.throwIfAborted();
					writeExclusiveSync(target, mode, block);
					return;
				}
				await using handle = await open(target, "wx", mode);
				await writeContent(handle, content);
			},
			signal,
		);
	}
	signal?.throwIfAborted();
	await mapFilesystem(linkedFiles, ({ source, target }) => link(source, target), signal);
	signal?.throwIfAborted();
	await mapFilesystem(
		symlinks,
		async ({ relative, linkTarget, target }) => {
			const resolved = path.resolve(path.dirname(path.join(tree.snapshot.root, relative)), linkTarget);
			const destination = await realpath(path.join(tree.snapshot.root, relative)).catch((error) => {
				if (isMissing(error)) return resolved;
				throw error;
			});
			if (!containsFilesystemPath(tree.snapshot.root, destination))
				throw new Error("snapshot symlink escapes workspace");
			await symlink(linkTarget, target);
		},
		signal,
	);
}
