import { AsyncLocalStorage } from "node:async_hooks";
import { createHash, randomUUID } from "node:crypto";
import {
	closeSync,
	constants,
	fstatSync,
	mkdirSync,
	openSync,
	readSync,
	renameSync,
	statSync,
	unlinkSync,
	utimesSync,
	writeSync,
} from "node:fs";
import {
	mkdir,
	open,
	readdir,
	rename,
	rm,
	stat,
	utimes,
	writeFile,
	type FileHandle,
} from "node:fs/promises";
import path from "node:path";
import { DatabaseSync, type SQLInputValue, type SQLOutputValue } from "node:sqlite";
import { setTimeout as delay } from "node:timers/promises";
import {
	currentSpeculativeConfiguration,
	nonNegativeNumber,
	positiveInteger,
	speculativeConfig,
} from "./config-schema.ts";
import {
	CONTENT_CHUNK_BYTES as ARTIFACT_BLOCK_BYTES,
	validateArtifact,
	type ArtifactReference,
} from "./content-chunks.ts";
import {
	createSealedArtifactImage,
	FilesystemObjectLease,
	type FilesystemReadView,
	mapFilesystem,
	openArtifactImage,
	openFilesystemFile,
	sameFilesystemIdentity,
	sealArtifactImage,
	withFilesystemReadView,
	type FilesystemObjectHandle,
	type FilesystemObjectTransfer,
} from "./filesystem-evidence.ts";
import {
	hasErrorCode,
	ignoreMissing,
	digestObject,
	filesystemPathKey,
	isSafeCount,
	isSha256Digest,
	isMissing as missing,
	sha256Digest,
	sha256DigestAsync,
	stableStringify,
	type Sha256Digest,
} from "./primitives.ts";
import {
	certificateReplayable,
	parseProcessCertificate,
	referencedArtifacts,
	type ProcessProvenanceCertificate,
	type ProvenanceTaint,
} from "./provenance-certificate.ts";
import { RuntimeLifecycleLane, waitForCompletion } from "./runtime-lifecycle.ts";
/** maxCertificates is the shared metadata-record limit, including persistent input versions. */
export interface ProvenanceStoreLimits {
	readonly maxCertificates: number;
	readonly maxBytes: number;
}
export interface ProvenanceStoreOptions extends Partial<ProvenanceStoreLimits> {
	readonly gcIntervalMs?: number;
	readonly orphanGraceMs?: number;
	/** Configuration already reserved this root; runtime publication must never recreate its ancestors. */
	readonly reservedRoot?: boolean;
	/** Independent of retention: over-budget stores must still be readable for collection. */
	readonly maxReadBytes?: number;
	/** Taints the publisher accepted: retention and stats keep what its lookups can still replay. */
	readonly acceptedTaints?: readonly ProvenanceTaint[];
}
export interface ProvenanceStoreStats {
	readonly certificates: number;
	readonly artifacts: number;
	readonly orphanArtifacts: number;
	readonly inputVersions: number;
	readonly totalBytes: number;
	readonly overBudget: boolean;
}
export interface ProvenanceStoreGCResult {
	readonly removedCertificates: number;
	readonly removedArtifacts: number;
	readonly removedBytes: number;
	readonly removedInputVersions: number;
}
export interface StoredInputVersion {
	readonly id: Sha256Digest;
	readonly createdAt: number;
	readonly payload: unknown;
	readonly artifacts: readonly ArtifactReference[];
}
const metadataDDL = {
	changes: "CREATE TABLE changes(path TEXT PRIMARY KEY, revision INTEGER NOT NULL)",
	certificates: "CREATE TABLE certificates(id TEXT PRIMARY KEY, value TEXT NOT NULL, weakKey TEXT NOT NULL, executable TEXT NOT NULL, createdAt REAL NOT NULL)",
	candidates: "CREATE INDEX candidates ON certificates(executable, weakKey, createdAt DESC, id DESC)",
	input_versions: "CREATE TABLE input_versions(id TEXT PRIMARY KEY, root TEXT NOT NULL, value TEXT NOT NULL)",
	input_versions_root: "CREATE INDEX input_versions_root ON input_versions(root)",
	input_preparations: `CREATE TABLE input_preparations(
		root TEXT NOT NULL, binding TEXT NOT NULL, prep_key TEXT NOT NULL,
		input_id TEXT NOT NULL REFERENCES input_versions(id) ON DELETE CASCADE, updated_at INTEGER NOT NULL,
		PRIMARY KEY (root, binding, prep_key, input_id)
	) WITHOUT ROWID`,
	input_preparations_recent: "CREATE INDEX input_preparations_recent ON input_preparations(root, binding, prep_key, updated_at DESC, input_id DESC)",
	input_preparations_owner: "CREATE INDEX input_preparations_owner ON input_preparations(input_id)",
};
/** An empty database may be initialized. Any existing schema must match in full. */
function hasMetadataSchema(database: DatabaseSync): boolean {
	const objects = database.prepare("SELECT name, sql FROM sqlite_master WHERE name NOT GLOB 'sqlite_*'").all();
	if (!objects.length) return false;
	const matches = objects.length === Object.keys(metadataDDL).length && objects.every(({ name, sql }) =>
		Object.hasOwn(metadataDDL, String(name)) && metadataDDL[name as keyof typeof metadataDDL] === sql
	);
	if (!matches)
		throw Object.assign(new Error("incompatible provenance store schema"), { code: "ERR_PROVENANCE_SCHEMA" });
	return true;
}
/** Immutable effects; use store.artifacts to participate in a shared store's publication and retention lifecycle. */
export class ArtifactCAS {
	readonly root: string;
	private readonly publish: (
		target: string,
		bytes: Uint8Array,
		reservedRoot?: string,
		readView?: FilesystemReadView,
	) => Promise<boolean>;
	private readonly readers = new Set<ArtifactReadView>();
	private readonly capture = new AsyncLocalStorage<ArtifactReadView>();
	private readonly inflightPuts = new Map<string, Promise<ArtifactReference>>();
	constructor(
		root: string,
		publish: (
			target: string,
			bytes: Uint8Array,
			reservedRoot?: string,
			readView?: FilesystemReadView,
		) => Promise<boolean> = publishImmutable,
	) {
		this.root = path.resolve(root);
		this.publish = publish;
	}
	get capturing(): boolean {
		return !!this.capture.getStore();
	}
	async put(value: string | Uint8Array): Promise<ArtifactReference> {
		const bytes = Buffer.from(value);
		const reference = Object.freeze({
			digest: await sha256DigestAsync(bytes),
			size: bytes.byteLength,
		});
		const target = this.artifactPath(reference.digest);
		const captured = this.capture.getStore();
		if (captured) {
			await captured.addOwned(reference, bytes);
			return reference;
		}
		const pending = this.inflightPuts.get(reference.digest);
		if (pending) return pending;
		const work = this.publish(target, bytes).then(() => reference);
		this.inflightPuts.set(reference.digest, work);
		try {
			return await work;
		} finally {
			if (this.inflightPuts.get(reference.digest) === work) this.inflightPuts.delete(reference.digest);
		}
	}
	/** A producer owns its versions directly. Only an accepted persistent root writes them to history. */
	async withCapture<T>(operation: () => Promise<T>, limits: Partial<ArtifactReadLimits>): Promise<T> {
		if (this.capture.getStore()) return operation();
		const view = new ArtifactReadView(this, limits);
		try {
			return await this.capture.run(view, operation);
		} finally {
			await view.dispose();
		}
	}
	async materialize(
		references: readonly ArtifactReference[],
		source = this.capture.getStore(),
	): Promise<void> {
		if (!source) return;
		const pending = [...new Map(references.map((reference) => [reference.digest, reference])).values()].filter(
			(reference) => source.has(reference),
		);
		if (!pending.length) return;
		await withFilesystemReadView(undefined, (readView) =>
			mapFilesystem(pending, async (reference) => {
				const direct = source.readDirect(reference);
				if (direct) {
					await this.publish(this.artifactPath(reference.digest), direct, undefined, readView);
					return;
				}
				const blocks: Buffer[] = [];
				for (let offset = 0; offset < reference.size; offset += ARTIFACT_BLOCK_BYTES)
					blocks.push(
						await source.readRange(
							reference,
							offset,
							Math.min(ARTIFACT_BLOCK_BYTES, reference.size - offset),
						),
					);
				await this.publish(
					this.artifactPath(reference.digest),
					Buffer.concat(blocks, reference.size),
					undefined,
					readView,
				);
			}),
		);
	}
	async share(references: readonly ArtifactReference[], source: ArtifactReadView): Promise<void> {
		const captured = this.capture.getStore();
		if (captured) {
			if (!(await captured.restore(references, source))) throw new Error("owned artifact is unavailable");
		} else await this.materialize(references, source);
	}
	async get(reference: ArtifactReference, signal?: AbortSignal): Promise<Buffer | undefined> {
		validateArtifact(reference);
		return verifyArtifact(
			reference,
			await readOptional(this.artifactPath(reference.digest), reference.size, signal),
		);
	}
	/** Availability hint only; publication and adoption verify content. */
	async has(reference: ArtifactReference): Promise<boolean> {
		const info = await withFilesystemReadView(undefined, (view) =>
			view.stat(this.artifactPath(reference.digest), true).catch((error): undefined => {
				if (!missing(error)) throw error;
			}),
		);
		return info?.isFile() === true && info.size === BigInt(reference.size);
	}
	/** Load and integrity-check a complete effect closure before any replay side effect begins. */
	async load(
		references: readonly ArtifactReference[],
		signal?: AbortSignal,
		retained?: ArtifactSource,
		limits?: Partial<ArtifactReadLimits>,
	): Promise<VerifiedArtifactClosure | undefined> {
		const view = new ArtifactReadView(this, limits, () => this.readers.delete(view));
		let complete = false;
		this.readers.add(view);
		try {
			complete = await view.restore(references, retained ?? this.capture.getStore(), signal);
			return complete ? view : undefined;
		} finally {
			if (!complete) await view.dispose();
		}
	}
	async dispose(): Promise<void> {
		await Promise.all([...this.readers].map((view) => view.dispose()));
	}
	artifactPath(digest: Sha256Digest): string {
		const hex = digestHex(digest);
		return path.join(this.root, "sha256", hex.slice(0, 2), hex.slice(2));
	}
}
export interface VerifiedArtifactClosure {
	readonly artifacts: number;
	readonly bytes: number;
	/** Each consumer owns its copy; callbacks cannot mutate a retained result's verified bytes. */
	readonly read: (reference: ArtifactReference) => Buffer;
	readonly readRange: (reference: ArtifactReference, offset: number, length: number) => Promise<Buffer>;
	readonly memoryBytes: number;
	readonly lend: (retain?: boolean) => {
		readonly transfer: readonly ArtifactTransfer[];
		readonly release: () => void;
	};
	readonly dispose: () => Promise<void>;
}
export type ArtifactTransfer = {
	readonly reference: ArtifactReference;
} & (
	| {
			readonly object: FilesystemObjectTransfer;
	  }
	| {
			readonly bytes: Uint8Array;
	  }
);
export type ArtifactSource = VerifiedArtifactClosure | readonly ArtifactTransfer[];
interface ArtifactReadLimits {
	readonly maxReadBytes: number;
	readonly maxStoredBytes: number;
	readonly maxOpenChunks: number;
}
/** One verified content lease, shared by effect closures and input chunks. Linux owns objects; other adapters retain their existing byte images. */
export class ArtifactReadView implements VerifiedArtifactClosure {
	private storedBytes = 0;
	private descriptors = 0;
	private pendingDescriptors = 0;
	private readonly lifetime = new RuntimeLifecycleLane();
	private readonly values = new Map<
		Sha256Digest,
		{
			readonly reference: ArtifactReference;
			readonly object?: FilesystemObjectLease;
			readonly image?: Buffer;
			readonly inMemory?: boolean;
			owners: number;
		}
	>();
	private readonly cas: ArtifactCAS;
	private readonly released?: () => void;
	private readonly limits: ArtifactReadLimits;
	constructor(cas: ArtifactCAS, limits: Partial<ArtifactReadLimits> = {}, released?: () => void) {
		this.cas = cas;
		this.released = released;
		this.limits = Object.freeze({
			maxReadBytes: limits.maxReadBytes ?? speculativeConfig().filesystem.maxReadBytes,
			maxStoredBytes: limits.maxStoredBytes ?? speculativeConfig().filesystem.maxStoredBytes,
			maxOpenChunks: limits.maxOpenChunks ?? speculativeConfig().filesystem.maxOpenChunks,
		});
		if (Object.values(this.limits).some((value) => !isSafeCount(value)))
			throw new Error("invalid artifact lease budget");
	}
	get maxReadBytes(): number {
		return this.limits.maxReadBytes;
	}
	get artifacts(): number {
		return this.values.size;
	}
	get bytes(): number {
		return this.storedBytes;
	}
	get memoryBytes(): number {
		let sum = 0;
		for (const { image } of this.values.values()) sum += 128 + (image?.length ?? 0);
		return sum;
	}
	has(reference: ArtifactReference): boolean {
		return this.values.get(reference.digest)?.reference.size === reference.size;
	}
	readDirect(reference: ArtifactReference): Buffer | undefined {
		if (this.lifetime.sealed) return undefined;
		const entry = this.values.get(reference.digest);
		return entry?.reference.size === reference.size ? entry.image : undefined;
	}
	checkBudget(reference: ArtifactReference): void {
		validateArtifact(reference);
		if (!this.has(reference) && this.bytes + reference.size > this.limits.maxStoredBytes)
			throw Object.assign(new Error("artifact stored-byte budget exceeded"), { code: "ERR_ARTIFACT_LEASE_BUDGET" });
	}
	async restore(
		references: readonly ArtifactReference[],
		transfers?: ArtifactSource,
		signal?: AbortSignal,
	): Promise<boolean> {
		if (transfers && !(transfers instanceof ArtifactReadView) && "lend" in transfers) {
			const loan = transfers.lend();
			try {
				return await this.restore(references, loan.transfer, signal);
			} finally {
				loan.release();
			}
		}
		const sizes = new Map<Sha256Digest, number>();
		for (const reference of references) validateArtifact(reference, sizes);
		const source = transfers instanceof ArtifactReadView ? transfers : undefined;
		const supplied =
			transfers && !source
				? new Map((transfers as readonly ArtifactTransfer[]).map((value) => [value.reference.digest, value]))
				: undefined;
		if (supplied && supplied.size !== (transfers as readonly ArtifactTransfer[]).length)
			throw new Error("duplicate artifact transfer");
		if (supplied) {
			for (const digest of sizes.keys()) {
				if (!supplied.has(digest)) return false;
			}
		}
		let complete = true;
		await mapFilesystem(
			[...sizes],
			async ([digest, size]) => {
				if (!complete) return;
				const retained = supplied?.get(digest);
				if (!(await this.add({ digest, size }, signal, source ?? retained))) complete = false;
			},
			signal,
		);
		if (!complete) return false;
		signal?.throwIfAborted();
		return true;
	}
	private commitValue(
		reference: ArtifactReference,
		entry: { object?: FilesystemObjectLease; image?: Buffer; inMemory?: boolean },
	): boolean {
		if (this.values.has(reference.digest)) {
			if (!this.has(reference)) throw new Error("conflicting artifact size");
			return false;
		}
		this.checkBudget(reference);
		if (entry.object) this.descriptors++;
		this.values.set(reference.digest, {
			reference: Object.freeze({ ...reference }),
			...entry,
			owners: 1,
		});
		this.storedBytes += reference.size;
		return true;
	}
	private async sealToImage(
		bytes: Buffer,
		signal?: AbortSignal,
	): Promise<{ handle: FilesystemObjectHandle; stat: Awaited<ReturnType<FilesystemObjectHandle["stat"]>> }> {
		if (bytes.length <= ARTIFACT_BLOCK_BYTES) return createSealedArtifactImage(bytes);
		const snapshot = await openArtifactImage();
		try {
			for (let offset = 0; offset < bytes.length; offset += ARTIFACT_BLOCK_BYTES) {
				signal?.throwIfAborted();
				await snapshot.writeFile(bytes.subarray(offset, offset + ARTIFACT_BLOCK_BYTES));
			}
			if (!sealArtifactImage(snapshot.fd, true)) throw new Error("artifact image sealing failed");
			return { handle: snapshot, stat: await snapshot.stat({ bigint: true }) };
		} catch (error) {
			await snapshot.close();
			throw error;
		}
	}
	/** Internal fast path for freshly-allocated, already-hashed immutable buffers owned by this store/pool. */
	addOwned(reference: ArtifactReference, bytes: Buffer, signal?: AbortSignal): Promise<boolean> {
		return this.lifetime.admit(async () => {
			signal?.throwIfAborted();
			validateArtifact(reference);
			if (bytes.length !== reference.size) throw new Error("artifact integrity check failed: length");
			if (this.values.has(reference.digest)) {
				if (!this.has(reference)) throw new Error("conflicting artifact size");
				return true;
			}
			this.checkBudget(reference);
			const pin =
				process.platform === "linux" && this.descriptors + this.pendingDescriptors < this.limits.maxOpenChunks;
			if (!pin) {
				this.commitValue(reference, { image: bytes });
				return true;
			}
			this.pendingDescriptors++;
			let handle: FilesystemObjectHandle | undefined;
			try {
				const sealed = await this.sealToImage(bytes, signal);
				handle = sealed.handle;
				signal?.throwIfAborted();
				const object = new FilesystemObjectLease(handle, sealed.stat, true);
				if (this.commitValue(reference, { object, inMemory: true })) handle = undefined;
				return true;
			} finally {
				this.pendingDescriptors--;
				await handle?.close();
			}
		});
	}
	async add(
		reference: ArtifactReference,
		signal?: AbortSignal,
		supplied?: ArtifactTransfer | ArtifactReadView,
	): Promise<boolean> {
		return this.lifetime.admit(async () => {
			signal?.throwIfAborted();
			validateArtifact(reference);
			if (supplied instanceof ArtifactReadView && supplied.lifetime.sealed)
				throw new Error("artifact lease is closed");
			if (this.values.has(reference.digest)) {
				if (!this.has(reference)) throw new Error("conflicting artifact size");
				return true;
			}
			this.checkBudget(reference);
			if (supplied instanceof ArtifactReadView) {
				if (supplied.has(reference)) {
					const value = supplied.value(reference);
					if (!value.object || this.descriptors + this.pendingDescriptors < this.limits.maxOpenChunks) {
						value.owners++;
						if (value.object) this.descriptors++;
						this.values.set(reference.digest, value);
						this.storedBytes += reference.size;
						return true;
					}
					const bytes = Buffer.allocUnsafe(reference.size);
					await value.object.borrow(async (handle) => {
						if (value.inMemory) {
							for (let count = 0; count < bytes.length; ) {
								const n = readSync(handle.fd, bytes, count, bytes.length - count, count);
								if (!n) throw new Error("artifact truncated");
								count += n;
							}
						} else await readArtifactRange(handle, bytes, 0, signal);
					});
					signal?.throwIfAborted();
					this.commitValue(reference, { image: bytes });
					return true;
				}
				supplied = undefined;
			}
			if (
				supplied &&
				(supplied.reference.digest !== reference.digest || supplied.reference.size !== reference.size)
			)
				throw new Error("artifact transfer identity mismatch");
			if (supplied && "object" in supplied)
				throw new Error("descriptor transfers are unsupported; use CAS artifacts");
			const pin =
				process.platform === "linux" && this.descriptors + this.pendingDescriptors < this.limits.maxOpenChunks;
			if (pin) this.pendingDescriptors++;
			let handle: FilesystemObjectHandle | undefined;
			let snapshot: FileHandle | undefined;
			try {
				if (process.platform === "linux" && !supplied && pin && reference.size <= ARTIFACT_BLOCK_BYTES) {
					const fastBytes = await withFilesystemReadView(undefined, (view) =>
						readOptionalFast(this.cas.artifactPath(reference.digest), reference.size, view),
					);
					signal?.throwIfAborted();
					if (!fastBytes) return false;
					if (fastBytes.length !== reference.size)
						throw new Error("artifact integrity check failed: length");
					if (sha256Digest(fastBytes) !== reference.digest)
						throw new Error(`artifact integrity check failed for ${reference.digest}`);
					const sealed = await createSealedArtifactImage(fastBytes);
					handle = sealed.handle;
					signal?.throwIfAborted();
					const object = new FilesystemObjectLease(handle, sealed.stat, true);
					if (this.commitValue(reference, { object, inMemory: true })) handle = undefined;
					return true;
				}
				let image =
					supplied && "bytes" in supplied
						? Buffer.from(supplied.bytes)
						: !supplied && !pin
							? await readOptional(this.cas.artifactPath(reference.digest), reference.size, signal)
							: undefined;
				if (!image && pin) handle = await openArtifactFile(this.cas.artifactPath(reference.digest));
				if (!image && !handle) return false;
				const stat = handle && (await handle.stat({ bigint: true }));
				if (
					(image && image.length !== reference.size) ||
					(stat && (!stat.isFile() || stat.size !== BigInt(reference.size)))
				)
					throw new Error("artifact integrity check failed: length");
				if (image && !pin) {
					if ((await sha256DigestAsync(image)) !== reference.digest)
						throw new Error(`artifact integrity check failed for ${reference.digest}`);
				} else if (image && pin) {
					const [digest, sealed] = await Promise.all([
						sha256DigestAsync(image),
						this.sealToImage(image, signal),
					]);
					handle = sealed.handle;
					if (digest !== reference.digest)
						throw new Error(`artifact integrity check failed for ${reference.digest}`);
					image = undefined;
				} else {
					snapshot = await openArtifactImage();
					const hash = createHash("sha256");
					for (let offset = 0; offset < reference.size; offset += ARTIFACT_BLOCK_BYTES) {
						signal?.throwIfAborted();
						const block = Buffer.allocUnsafe(Math.min(ARTIFACT_BLOCK_BYTES, reference.size - offset));
						await readArtifactRange(handle!, block, offset, signal);
						hash.update(block);
						await snapshot.writeFile(block);
					}
					if (`sha256:${hash.digest("hex")}` !== reference.digest)
						throw new Error(`artifact integrity check failed for ${reference.digest}`);
					if (!sealArtifactImage(snapshot.fd, true)) throw new Error("artifact image sealing failed");
					await handle?.close();
					handle = snapshot;
					snapshot = undefined;
				}
				const handleStat = handle && (await handle.stat({ bigint: true }));
				signal?.throwIfAborted();
				const object = handle && new FilesystemObjectLease(handle, handleStat!, true);
				if (this.commitValue(reference, { object, image })) handle = undefined;
				return true;
			} finally {
				if (pin) this.pendingDescriptors--;
				try {
					await snapshot?.close();
				} finally {
					await handle?.close();
				}
			}
		});
	}
	read(reference: ArtifactReference): Buffer {
		if (this.lifetime.sealed) throw new Error("artifact lease is closed");
		const value = this.value(reference);
		const result = this.range(reference, 0, reference.size);
		if (value.image) value.image.copy(result);
		else
			for (let count = 0; count < result.length;) {
				const read = readSync(value.object!.handle.fd, result, count, result.length - count, count);
				if (!read) throw new Error("artifact truncated");
				count += read;
			}
		return result;
	}
	readRange(reference: ArtifactReference, offset: number, length: number): Promise<Buffer> {
		return this.lifetime.admit(async () => {
			const value = this.value(reference);
			const result = this.range(reference, offset, length);
			if (value.image) value.image.copy(result, 0, offset, offset + length);
			else if (value.inMemory)
				for (let count = 0; count < length;) {
					const n = readSync(value.object!.handle.fd, result, count, length - count, offset + count);
					if (!n) throw new Error("artifact truncated");
					count += n;
				}
			else await readArtifactRange(value.object!.handle, result, offset);
			return result;
		});
	}
	lend(_retain = true) {
		const transfer: ArtifactTransfer[] = [...this.values.values()].map(({ reference }) => ({
			reference,
			bytes: this.read(reference),
		}));
		return { transfer, release: () => {} };
	}
	dispose(): Promise<void> {
		return this.lifetime.dispose(async () => {
			await Promise.all(
				[...this.values.values()].map((value) => (--value.owners ? undefined : value.object?.dispose())),
			);
			this.values.clear();
			this.descriptors = 0;
			this.storedBytes = 0;
			this.released?.();
		});
	}
	private value(reference: ArtifactReference) {
		const value = this.values.get(reference.digest);
		if (!value || value.reference.size !== reference.size)
			throw new Error(`artifact is outside the verified closure: ${reference.digest}`);
		return value;
	}
	private range(reference: ArtifactReference, offset: number, length: number): Buffer {
		if (
			!isSafeCount(offset) ||
			!isSafeCount(length) ||
			offset + length > reference.size ||
			length > this.maxReadBytes
		)
			throw new Error("artifact read budget exceeded");
		return Buffer.allocUnsafe(length);
	}
}
/** Certificate metadata and its indexes share one cross-process transaction; immutable payloads remain in the CAS. */
export class ProvenanceCertificateStore {
	readonly configuration = currentSpeculativeConfiguration();
	readonly root: string;
	readonly artifacts: ArtifactCAS;
	private limitsValue: Partial<ProvenanceStoreLimits> = {};
	private readonly options: ProvenanceStoreOptions;
	private readonly acceptedTaints?: readonly ProvenanceTaint[];
	private readonly reservedRoot: boolean;
	private readonly lifecycle = new RuntimeLifecycleLane();
	private readonly stopped = new AbortController();
	private collection?: Promise<ProvenanceStoreGCResult>;
	private maintenance?: NodeJS.Timeout;
	private maintenanceIntervalMs?: number;
	private readonly publication = new AsyncLocalStorage<{
		database: DatabaseSync;
		touched: Set<string>;
		verifiedSizes: Map<string, number>;
		statements: Map<string, ReturnType<DatabaseSync["prepare"]>>;
		preparedUpdates: Array<{ readonly root: string; readonly composite: string; readonly id: Sha256Digest }>;
		active: boolean;
	}>();
	private control?: DatabaseSync;
	private readonlyDb?: {
		readonly db: DatabaseSync;
		readonly dev: bigint;
		readonly ino: bigint;
		readonly statements: Map<string, ReturnType<DatabaseSync["prepare"]>>;
		schemaVersion?: number;
	};
	private readonly inputEntrySummaries = new Map<
		Sha256Digest,
		readonly (readonly [name: string, kind: string, hasContent: boolean])[]
	>();
	private readonly lastInputCatalogs = new Map<
		string,
		{
			readonly idsKey: string;
			readonly ids: readonly Sha256Digest[];
			readonly paths: ReadonlyMap<string, readonly number[]>;
			readonly contentPaths: ReadonlyMap<string, readonly number[]>;
		}
	>();
	private readonly lastPreparedCatalogs = new Map<
		string,
		{
			revision: number;
			readonly byKey: Map<string, Sha256Digest[]>;
		}
	>();
	private certIndex?: {
		readonly dev: bigint;
		readonly ino: bigint;
		readonly revision: number;
		readonly executables: ReadonlySet<string>;
		readonly keys: ReadonlySet<string>;
	};
	constructor(root: string, options: ProvenanceStoreOptions = {}) {
		this.options = options;
		this.root = path.resolve(root);
		this.configure(options);
		this.reservedRoot = options.reservedRoot === true;
		this.artifacts = new ArtifactCAS(path.join(this.root, "cas"), (target, bytes, _reservedRoot, readView) => {
			if (this.publication.getStore()?.verifiedSizes.get(target) === bytes.byteLength) return Promise.resolve(false);
			return this.exclusive(
				async () => {
					if (this.publication.getStore()?.verifiedSizes.get(target) === bytes.byteLength) return false;
					const created = await publishImmutable(
						target,
						bytes,
						this.reservedRoot ? this.root : undefined,
						readView,
					);
					this.publication.getStore()?.verifiedSizes.set(target, bytes.byteLength);
					return created;
				},
				[this.objectKey(target)],
			);
		});
		this.acceptedTaints = options.acceptedTaints && Object.freeze([...options.acceptedTaints]);
		this.configuration.bind(this);
	}
	get limits(): ProvenanceStoreLimits {
		const defaults = this.configuration.current.storage;
		return {
			maxCertificates: this.limitsValue.maxCertificates ?? defaults.maxCertificates,
			maxBytes: this.limitsValue.maxBytes ?? defaults.maxBytes,
		};
	}
	private get gcIntervalMs(): number {
		return nonNegativeNumber(this.options.gcIntervalMs, this.configuration.current.storage.gcIntervalMs);
	}
	private get orphanGraceMs(): number {
		return nonNegativeNumber(this.options.orphanGraceMs, this.configuration.current.storage.orphanGraceMs);
	}
	private get maxReadBytes(): number {
		return positiveInteger(this.options.maxReadBytes, this.configuration.current.storage.maxBytes);
	}
	get signal(): AbortSignal {
		return this.stopped.signal;
	}
	/** Own the complete read, including input proofs and their handle cleanup. */
	read<T>(operation: (signal: AbortSignal) => Promise<T>, signal?: AbortSignal): Promise<T> {
		const execute = () => {
			const combined = AbortSignal.any([
				...(this.publication.getStore()?.active ? [] : [this.signal]),
				...(signal ? [signal] : []),
			]);
			combined.throwIfAborted();
			return operation(combined);
		};
		// An admitted publication owns its remaining finite reads through shutdown.
		return this.publication.getStore()?.active
			? this.lifecycle.track(Promise.resolve().then(execute))
			: this.lifecycle.admit(execute);
	}
	loadArtifacts(
		references: readonly ArtifactReference[],
		signal?: AbortSignal,
		retained?: ArtifactSource,
	): Promise<VerifiedArtifactClosure | undefined> {
		return this.read(
			(signal) =>
				this.artifacts.load(references, signal, retained, {
					maxStoredBytes: this.limits.maxBytes,
				}),
			signal,
		);
	}
	/** A finite publication owns its payloads until sealing; other processes cannot collect between its writes. */
	withPublication<T>(operation: () => Promise<T>, owned = false): Promise<T> {
		return this.artifacts.capturing
			? operation()
			: owned
				? this.read(() =>
						this.artifacts.withCapture(operation, {
							maxStoredBytes: this.limits.maxBytes,
							maxOpenChunks: 0,
						}),
					)
				: this.exclusive(() => operation());
	}
	configure(limits: Partial<ProvenanceStoreLimits>): void {
		this.limitsValue = Object.freeze({
			maxCertificates: positiveInteger(limits.maxCertificates, this.limitsValue.maxCertificates),
			maxBytes: positiveInteger(limits.maxBytes, this.limitsValue.maxBytes),
		});
		this.maintain();
	}
	async put(certificate: ProcessProvenanceCertificate): Promise<boolean> {
		const owned = parseProcessCertificate(certificate);
		if (!owned) throw new Error("invalid process provenance certificate");
		return this.publishRoot(`certificate:${owned.id}`, referencedArtifacts(owned), (database) => {
			const stored = decodeCertificate(
				database.prepare("SELECT value FROM certificates WHERE id = ?").get(owned.id)?.value,
			);
			const valid = stored?.id === owned.id;
			if (!valid) writeCertificate(database, owned);
			return !valid;
		});
	}
	get(id: Sha256Digest, signal?: AbortSignal): Promise<ProcessProvenanceCertificate | undefined> {
		return this.record("certificates", id, decodeCertificate, signal);
	}
	/** Input metadata shares certificate publication, retention, and crash recovery; it grants no execution authority. */
	async putInputVersion(
		payload: unknown,
		artifacts: readonly ArtifactReference[],
	): Promise<StoredInputVersion> {
		const body = {
			createdAt: Date.now(),
			payload,
			artifacts,
		};
		const canonical = stableStringify(body);
		const id = sha256Digest(canonical);
		const encoded = `${canonical.slice(0, -1)},"id":"${id}"}`;
		if (
			Buffer.byteLength(encoded) > speculativeConfig().storage.maxRecordBytes ||
			artifacts.length > speculativeConfig().filesystem.maxManifestChunks
		)
			throw Object.assign(new Error("input version exceeds record budget"), {
				code: "ERR_ARTIFACT_LEASE_BUDGET",
			});
		const record = decodeInputVersion(encoded, id);
		if (!record) throw new Error("invalid persistent input version");
		return this.publishRoot(`input:${id}`, record.artifacts, (database) => {
			const input = record.payload as { root: string; preparations: readonly { binding: string; key: string }[] };
			if (typeof input?.root !== "string" || !Array.isArray(input.preparations))
				throw new Error("invalid persistent input scope");
			this.statement(database, "INSERT OR REPLACE INTO input_versions(id, root, value) VALUES (?, ?, ?)")
				.run(id, input.root, encoded);
			const index = this.statement(database, "INSERT OR IGNORE INTO input_preparations VALUES (?, ?, ?, ?, ?)");
			const activePub = this.publication.getStore();
			for (const { binding, key } of input.preparations) {
				if (typeof binding !== "string" || typeof key !== "string") throw new Error("invalid preparation key");
				const prepKey = digestObject(key);
				index.run(input.root, binding, prepKey, id, record.createdAt);
				activePub?.preparedUpdates.push({ root: input.root, composite: `${binding}\0${prepKey}`, id });
			}
			this.rememberInputEntrySummary(id, record.payload);
			return record;
		});
	}
	getInputVersion(id: Sha256Digest, signal?: AbortSignal): Promise<StoredInputVersion | undefined> {
		return this.record("input_versions", id, decodeInputVersion, signal);
	}
	async findPreparedInputCandidates(query: {
		root: string;
		binding: string;
		prepKey: string;
		limit?: number;
	}, signal?: AbortSignal): Promise<readonly StoredInputVersion[]> {
		const limit = query.limit ?? this.configuration.current.filesystem.maxHistoryEntries;
		if (!isSafeCount(limit, 1, this.configuration.current.filesystem.maxHistoryEntries))
			throw new Error("invalid input discovery limit");
		const candidates: StoredInputVersion[] = [];
		for await (const record of this.records(
			`SELECT i.id, i.value FROM input_preparations p JOIN input_versions i ON i.id = p.input_id
			 WHERE p.root = ? AND p.binding = ? AND p.prep_key = ?
			 ORDER BY p.updated_at DESC, p.input_id DESC LIMIT ?`,
			[query.root, query.binding, query.prepKey, limit], decodeInputVersion, signal,
		)) candidates.push(record);
		return candidates;
	}
	/** One revision-keyed index supplies preparation candidate hints for a whole resource query. */
	async preparedInputIndex(root: string, limit: number, signal: AbortSignal) {
		if (!isSafeCount(limit, 1, this.configuration.current.filesystem.maxHistoryEntries))
			throw new Error("invalid input discovery limit");
		const revisionRows = await this.query("SELECT revision FROM changes WHERE path = ''", [], signal);
		const revision = revisionRows.length ? Number(revisionRows[0]?.revision ?? 0) : -1;
		if (revision < 0) return (_binding: string, _prepKey: string): readonly Sha256Digest[] => [];
		let catalog = this.lastPreparedCatalogs.get(root);
		if (!catalog || catalog.revision !== revision) {
			const pageSize = Math.max(1, Math.min(2048, Math.floor(this.maxReadBytes / 512)));
			const byKey = new Map<string, Sha256Digest[]>();
			const seenPerKey = new Map<string, Set<Sha256Digest>>();
			for (let offset = 0; ; offset += pageSize) {
				const page = await this.query(
					`SELECT binding, prep_key, input_id FROM input_preparations
					 WHERE root = ?
					 ORDER BY updated_at DESC, input_id DESC
					 LIMIT ? OFFSET ?`,
					[root, pageSize, offset],
					signal,
				);
				for (const row of page) {
					if (
						typeof row.binding !== "string" ||
						typeof row.prep_key !== "string" ||
						!isSha256Digest(row.input_id)
					)
						continue;
					const composite = `${row.binding}\0${row.prep_key}`;
					let seen = seenPerKey.get(composite);
					if (!seen) seenPerKey.set(composite, (seen = new Set()));
					if (seen.has(row.input_id)) continue;
					seen.add(row.input_id);
					let list = byKey.get(composite);
					if (!list) byKey.set(composite, (list = []));
					list.push(row.input_id);
				}
				if (page.length < pageSize) break;
			}
			catalog = { revision, byKey };
			this.lastPreparedCatalogs.delete(root);
			this.lastPreparedCatalogs.set(root, catalog);
			while (this.lastPreparedCatalogs.size > 32) {
				const oldest = this.lastPreparedCatalogs.keys().next().value;
				if (!oldest) break;
				this.lastPreparedCatalogs.delete(oldest);
			}
		}
		const { byKey } = catalog;
		return (binding: string, prepKey: string): readonly Sha256Digest[] => {
			const list = byKey.get(`${binding}\0${prepKey}`);
			return list ? (list.length <= limit ? list : list.slice(0, limit)) : [];
		};
	}
	/** Finite discovery hints, newest publication first; every row still needs current input and CAS validation. */
	async *candidatesInputVersions(root: string, limit: number, signal?: AbortSignal): AsyncGenerator<StoredInputVersion> {
		if (!isSafeCount(limit, 1, this.configuration.current.filesystem.maxHistoryEntries))
			throw new Error("invalid input discovery limit");
		yield* this.records(
			"SELECT id, value FROM input_versions WHERE root = ? ORDER BY rowid DESC LIMIT ?",
			[root, limit],
			decodeInputVersion,
			signal,
		);
	}
	private touchInputEntrySummary(
		id: Sha256Digest,
		summary: readonly (readonly [string, string, boolean])[],
	): readonly (readonly [string, string, boolean])[] {
		this.inputEntrySummaries.delete(id);
		this.inputEntrySummaries.set(id, summary);
		const maxCached = Math.max(this.configuration.current.filesystem.maxHistoryEntries * 4, 64);
		while (this.inputEntrySummaries.size > maxCached) {
			const oldest = this.inputEntrySummaries.keys().next().value;
			if (!oldest) break;
			this.inputEntrySummaries.delete(oldest);
		}
		return summary;
	}
	private rememberInputEntrySummary(
		id: Sha256Digest,
		payload: unknown,
	): readonly (readonly [string, string, boolean])[] {
		const rawEntries = (payload as { entries?: unknown } | null)?.entries;
		const summary: (readonly [string, string, boolean])[] = [];
		if (Array.isArray(rawEntries)) {
			for (const item of rawEntries) {
				if (!Array.isArray(item) || typeof item[0] !== "string") continue;
				const meta = item[1] as { type?: unknown; content?: unknown } | null | undefined;
				const kind = typeof meta?.type === "string" ? meta.type : "";
				const hasContent =
					meta !== null && typeof meta === "object" && meta.content !== undefined && meta.content !== null;
				summary.push([item[0], kind, hasContent]);
			}
		}
		return this.touchInputEntrySummary(id, summary);
	}
	private async queryInputSummaries(
		ids: readonly Sha256Digest[],
		signal: AbortSignal,
	): Promise<readonly (readonly [Sha256Digest, readonly (readonly [string, string, boolean])[]])[]> {
		const buildSql = (validated: boolean) => `
			SELECT
				i.id AS id,
				(
					SELECT json_group_array(json_array(
						e.value ->> 0,
						e.value ->> '$[1].type',
						IFNULL(json_type(e.value, '$[1].content'), 'null') <> 'null'
					))
					FROM json_each(${validated ? "CASE WHEN json_valid(i.value) THEN i.value END" : "i.value"}, '$.payload.entries') AS e
					WHERE e.type = 'array'
				) AS entries
			FROM input_versions AS i
			WHERE i.id IN (SELECT value FROM json_each(?))`;
		const loadSingleSliced = async (
			id: Sha256Digest,
		): Promise<readonly [Sha256Digest, readonly (readonly [string, string, boolean])[]]> => {
			const summary: (readonly [string, string, boolean])[] = [];
			const step = Math.max(1, Math.floor(this.maxReadBytes / 256));
			for (let offset = 0; ; offset += step) {
				const slice = await this.query(
					`SELECT
						e.value ->> 0 AS p,
						e.value ->> '$[1].type' AS k,
						IFNULL(json_type(e.value, '$[1].content'), 'null') <> 'null' AS c
					FROM input_versions AS i,
						json_each(CASE WHEN json_valid(i.value) THEN i.value END, '$.payload.entries') AS e
					WHERE i.id = ? AND e.type = 'array'
					LIMIT ? OFFSET ?`,
					[id, step, offset],
					signal,
				);
				for (const item of slice) {
					if (typeof item.p === "string")
						summary.push([item.p, typeof item.k === "string" ? item.k : "", item.c === 1]);
				}
				if (slice.length < step) break;
			}
			return [id, this.touchInputEntrySummary(id, summary)] as const;
		};
		const loadChunk = async (
			chunk: readonly Sha256Digest[],
		): Promise<readonly (readonly [Sha256Digest, readonly (readonly [string, string, boolean])[]])[]> => {
			if (!chunk.length) return [];
			const param = [JSON.stringify(chunk)];
			let rows: Record<string, SQLOutputValue>[];
			try {
				rows = await this.query(buildSql(false), param, signal);
			} catch (error) {
				if (error instanceof Error && error.message.includes("SQLite read result budget exceeded")) {
					if (chunk.length === 1) return [await loadSingleSliced(chunk[0]!)];
					const mid = Math.ceil(chunk.length / 2);
					return [...(await loadChunk(chunk.slice(0, mid))), ...(await loadChunk(chunk.slice(mid)))];
				}
				if (!(error instanceof Error) || !/json/i.test(error.message)) throw error;
				rows = await this.query(buildSql(true), param, signal);
			}
			const results: [Sha256Digest, readonly (readonly [string, string, boolean])[]][] = [];
			for (const row of rows) {
				const id = row.id;
				if (!isSha256Digest(id)) continue;
				const summary: (readonly [string, string, boolean])[] = [];
				if (typeof row.entries === "string" && row.entries !== "[]") {
					try {
						const parsed = JSON.parse(row.entries) as unknown;
						if (Array.isArray(parsed)) {
							for (const item of parsed) {
								if (!Array.isArray(item) || typeof item[0] !== "string") continue;
								summary.push([item[0], typeof item[1] === "string" ? item[1] : "", item[2] === 1]);
							}
						}
					} catch {
						// Keep an empty summary for malformed entry projections.
					}
				}
				results.push([id, this.touchInputEntrySummary(id, summary)]);
			}
			return results;
		};
		const batchSize = Math.max(1, Math.min(ids.length, Math.floor(this.maxReadBytes / 512)));
		const all: (readonly [Sha256Digest, readonly (readonly [string, string, boolean])[]])[] = [];
		for (let offset = 0; offset < ids.length; offset += batchSize) {
			all.push(...(await loadChunk(ids.slice(offset, offset + batchSize))));
		}
		return all;
	}
	/** One read snapshot supplies path hints for a whole resource query, filtering by path before capping at limit. */
	async inputPathIndex(root: string, limit: number, signal: AbortSignal) {
		if (!isSafeCount(limit, 1, this.configuration.current.filesystem.maxHistoryEntries))
			throw new Error("invalid input discovery limit");
		const idPageSize = Math.max(1, Math.min(512, Math.floor(this.maxReadBytes / 160)));
		const ids: Sha256Digest[] = [];
		for (let cursor: number | bigint | undefined; ; ) {
			const page = await this.query(
				cursor === undefined
					? "SELECT rowid AS r, id FROM input_versions WHERE root = ? ORDER BY rowid DESC LIMIT ?"
					: "SELECT rowid AS r, id FROM input_versions WHERE root = ? AND rowid < ? ORDER BY rowid DESC LIMIT ?",
				cursor === undefined ? [root, idPageSize] : [root, cursor, idPageSize],
				signal,
			);
			for (const { id } of page) {
				if (isSha256Digest(id)) ids.push(id);
			}
			if (page.length < idPageSize) break;
			const tail = page.at(-1)?.r;
			if (typeof tail !== "number" && typeof tail !== "bigint") break;
			cursor = tail;
		}
		const idsKey = ids.join(",");
		let catalog = this.lastInputCatalogs.get(root);
		if (!catalog || catalog.idsKey !== idsKey) {
			const summaries = new Map<Sha256Digest, readonly (readonly [string, string, boolean])[]>();
			const missingIds: Sha256Digest[] = [];
			for (const id of ids) {
				const cachedSummary = this.inputEntrySummaries.get(id);
				if (cachedSummary) {
					this.touchInputEntrySummary(id, cachedSummary);
					summaries.set(id, cachedSummary);
				} else {
					missingIds.push(id);
				}
			}
			if (missingIds.length) {
				for (const [id, summary] of await this.queryInputSummaries(missingIds, signal))
					summaries.set(id, summary);
			}
			const paths = new Map<string, number[]>();
			const contentPaths = new Map<string, number[]>();
			for (let rank = 0; rank < ids.length; rank++) {
				const summary = summaries.get(ids[rank]!);
				if (!summary) continue;
				for (const [name, kind, hasContent] of summary) {
					const key = kind === "alias" ? `tree:${name}` : name;
					const list = paths.get(key);
					if (list) {
						if (list.at(-1) !== rank) list.push(rank);
					} else paths.set(key, [rank]);
					if (kind !== "alias" && hasContent) {
						const clist = contentPaths.get(name);
						if (clist) {
							if (clist.at(-1) !== rank) clist.push(rank);
						} else contentPaths.set(name, [rank]);
					}
				}
			}
			catalog = { idsKey, ids, paths, contentPaths };
			this.lastInputCatalogs.delete(root);
			this.lastInputCatalogs.set(root, catalog);
			while (this.lastInputCatalogs.size > 32) {
				const oldest = this.lastInputCatalogs.keys().next().value;
				if (!oldest) break;
				this.lastInputCatalogs.delete(oldest);
			}
		}
		const { ids: catalogIds, paths, contentPaths } = catalog;
		return (target: string, contentOnly = false) => {
			const lists: (readonly number[])[] = [];
			const direct = (contentOnly ? contentPaths : paths).get(target);
			if (direct?.length) lists.push(direct);
			for (let current = target; ; ) {
				const tree = paths.get(`tree:${current}`);
				if (tree?.length) lists.push(tree);
				const parent = filesystemPathKey(path.dirname(current));
				if (current === parent) break;
				current = parent;
			}
			const out = new Set<Sha256Digest>();
			if (!lists.length) return out;
			if (lists.length === 1) {
				for (const rank of lists[0]!) {
					out.add(catalogIds[rank]!);
					if (out.size >= limit) break;
				}
				return out;
			}
			const merged = lists.flat().sort((a, b) => a - b);
			for (const rank of merged) {
				out.add(catalogIds[rank]!);
				if (out.size >= limit) break;
			}
			return out;
		};
	}
	async findByWeakKey(
		weakKey: Sha256Digest,
		executablePath: string,
		excludedCertificates?: ReadonlySet<Sha256Digest>,
	): Promise<readonly ProcessProvenanceCertificate[]> {
		const certificates: ProcessProvenanceCertificate[] = [];
		for await (const certificate of this.candidatesByWeakKey(weakKey, executablePath, excludedCertificates))
			certificates.push(certificate);
		return certificates;
	}
	/** Indexes only select candidates; every yielded certificate still verifies its complete identity. */
	async *candidatesByWeakKey(
		weakKey: Sha256Digest,
		executablePath: string,
		excludedCertificates?: ReadonlySet<Sha256Digest>,
		signal?: AbortSignal,
	): AsyncGenerator<ProcessProvenanceCertificate> {
		for await (const certificate of this.records(
			"SELECT id, value FROM certificates WHERE weakKey = ? AND executable = ? ORDER BY createdAt DESC, id DESC",
			[weakKey, executablePath],
			decodeCertificate,
			signal,
		))
			if (certificate.weakKey === weakKey && !excludedCertificates?.has(certificate.id)) yield certificate;
	}
	async hasWeakKey(weakKey: Sha256Digest, executablePath: string, signal?: AbortSignal): Promise<boolean> {
		try {
			const pub = this.publication.getStore();
			if (pub?.active)
				return Boolean(pub.database.prepare("SELECT 1 FROM certificates WHERE weakKey = ? AND executable = ? LIMIT 1").all(weakKey, executablePath).length);
			return Boolean((await this.read((s) => this.certificateIndex(s), signal))?.keys.has(`${executablePath}\0${weakKey}`));
		} catch (error) {
			if (hasErrorCode(error, "ERR_PROVENANCE_SCHEMA")) throw error;
			return false;
		}
	}
	/** An unavailable optional cache is a miss; live handoffs have their own availability check. */
	async mayHaveCertificates(executablePath?: string, signal?: AbortSignal): Promise<boolean> {
		try {
			const pub = this.publication.getStore();
			if (pub?.active)
				return Boolean((executablePath === undefined
					? pub.database.prepare("SELECT 1 FROM certificates LIMIT 1").all()
					: pub.database.prepare("SELECT 1 FROM certificates WHERE executable = ? LIMIT 1").all(executablePath)).length);
			const index = await this.read((s) => this.certificateIndex(s), signal);
			return Boolean(index && (executablePath === undefined ? index.executables.size > 0 : index.executables.has(executablePath)));
		} catch (error) {
			if (hasErrorCode(error, "ERR_PROVENANCE_SCHEMA")) throw error;
			return false;
		}
	}
	/** Physical snapshots include uncommitted crash debris; a metadata revision cannot cache them. */
	async stats(_refresh = false): Promise<ProvenanceStoreStats> {
		const limits = this.limits;
		const inventory = await this.inventory();
		const referenced = new Set(
			inventory.roots.flatMap((record) => record.references?.map((reference) => reference.digest) ?? []),
		);
		const totalBytes = inventory.objects.reduce((total, record) => total + record.bytes, 0);
		const artifacts = inventory.objects.filter((record) => record.path).length;
		return Object.freeze({
			certificates: inventory.roots.filter((record) => record.kind !== "input").length,
			inputVersions: inventory.roots.filter((record) => record.kind === "input").length,
			artifacts,
			totalBytes,
			orphanArtifacts: artifacts - [...referenced].filter((digest) => inventory.artifacts.has(digest)).length,
			overBudget: inventory.roots.length > limits.maxCertificates || totalBytes > limits.maxBytes,
		});
	}
	gc(): Promise<ProvenanceStoreGCResult> {
		// Later publications are marked in the shared transaction log, so this finite inventory never restarts.
		return (this.collection ??= this.publication.exit(() =>
			this.lifecycle
				.admit(async () => {
					const revision = Number(
						(await this.query("SELECT revision FROM changes WHERE path = ''", []))[0]?.revision ?? 0,
					);
					return this.collect(await this.inventory(), revision);
				})
				.finally(() => {
					this.collection = undefined;
				}),
		));
	}
	/** Flush and release the connection; subsequent operations may reopen it. */
	async drain(): Promise<void> {
		clearTimeout(this.maintenance);
		this.maintenance = undefined;
		await this.lifecycle.drain();
		if (this.lifecycle.sealed) return this.dispose();
		await this.lifecycle.serialize(() => this.closeDatabase());
	}
	dispose(): Promise<void> {
		this.stopped.abort(new Error("provenance store is closed"));
		clearTimeout(this.maintenance);
		this.maintenance = undefined;
		return this.lifecycle.dispose(async () => {
			await this.artifacts.dispose();
			await this.closeDatabase();
		});
	}
	private async closeDatabase(): Promise<void> {
		clearTimeout(this.maintenance);
		this.maintenance = undefined;
		this.readonlyDb?.db.close();
		this.readonlyDb = undefined;
		this.certIndex = undefined;
		this.control?.close();
		this.control = undefined;
	}
	private maintain(): void {
		const interval = this.gcIntervalMs;
		if (this.maintenanceIntervalMs !== interval) {
			clearInterval(this.maintenance);
			this.maintenance = undefined;
		}
		if (!this.control || this.maintenance || !interval || this.lifecycle.sealed) return;
		this.maintenanceIntervalMs = interval;
		this.publication.exit(() => {
			this.maintenance = setInterval(() => {
				void this.gc().catch(() => undefined);
			}, interval).unref();
		});
	}
	async clear(): Promise<ProvenanceStoreGCResult> {
		return this.exclusive(
			async (database) => {
				const before = await this.inventory(database);
				await mapFilesystem(await this.payloadRoots(), (root) => rm(root, { recursive: true, force: true }));
				database.exec(
					"DELETE FROM certificates; DELETE FROM input_versions; DELETE FROM changes WHERE path <> ''",
				);
				this.inputEntrySummaries.clear();
				this.lastInputCatalogs.clear();
				this.lastPreparedCatalogs.clear();
				this.certIndex = undefined;
				clearDecodedCertificateCache();
				return {
					removedCertificates: before.roots.filter((record) => record.kind !== "input").length,
					removedInputVersions: before.roots.filter((record) => record.kind === "input").length,
					removedArtifacts: before.objects.filter((record) => record.path).length,
					removedBytes: before.objects.reduce((total, record) => total + record.bytes, 0),
				};
			},
			[".clear"],
		);
	}
	private async collect(inventory: StoreInventory, revision: number): Promise<ProvenanceStoreGCResult> {
		const retained = new Set<string>();
		const result = {
			removedCertificates: 0,
			removedInputVersions: 0,
			removedArtifacts: 0,
			removedBytes: 0,
		};
		const cutoff = Date.now() - this.orphanGraceMs;
		let retainedBytes = 0;
		let retainedCertificates = 0;
		for (const record of [...inventory.roots].sort((left, right) => right.createdAt - left.createdAt)) {
			if (!record.references) continue;
			const references = record.references.map((reference) =>
				inventory.artifacts.get(reference.digest)?.bytes === reference.size
					? inventory.artifacts.get(reference.digest)
					: undefined,
			);
			if (references.some((reference) => !reference)) continue;
			const addedBytes =
				record.bytes +
				references.reduce(
					(total, reference) => total + (retained.has(reference!.key) ? 0 : reference!.bytes),
					0,
				);
			if (
				retainedCertificates >= this.limits.maxCertificates ||
				retainedBytes + addedBytes > this.limits.maxBytes
			)
				continue;
			retainedBytes += addedBytes;
			retainedCertificates++;
			retained.add(record.key);
			for (const reference of references) retained.add(reference!.key);
		}
		// Each certificate (including its index) or payload is one transaction. Publishers can run between objects.
		for (const record of inventory.objects)
			if (!retained.has(record.key))
				await this.exclusive(async (database) => {
					if ([".clear", record.key].some((key) => changeRevision(database, key) > revision)) return;
					if (record.path) {
						const current = await stat(record.path).catch(ignoreMissing);
						if (record.digest && (record.modifiedAt > cutoff || (current?.mtimeMs ?? 0) > cutoff)) return;
						if (current) {
							await rm(record.path, { force: true });
							result.removedArtifacts++;
							result.removedBytes += current.size;
						}
					} else if (/^(certificate|input):/.test(record.key)) {
						const table = record.key.startsWith("input:") ? "input_versions" : "certificates";
						const removed = Number(
							database
								.prepare(`DELETE FROM ${table} WHERE id = ?`)
								.run(record.key.slice(record.key.indexOf(":") + 1)).changes,
						);
						if (table === "input_versions") result.removedInputVersions += removed;
						else result.removedCertificates += removed;
						result.removedBytes += removed ? record.bytes : 0;
					}
					database.prepare("DELETE FROM changes WHERE path = ?").run(record.key);
				});
		await mapFilesystem(inventory.retiredRoots, (root) => rm(root, { recursive: true, force: true }));
		return result;
	}
	private async inventory(control?: DatabaseSync): Promise<StoreInventory> {
		const read = (sql: string) =>
			control ? Promise.resolve(control.prepare(sql).all()) : this.query(sql, []);
		const records: StoredRoot[] = (
			await read(
				"SELECT 'certificate' AS kind, id, value FROM certificates UNION ALL SELECT 'input', id, value FROM input_versions",
			)
		).map(({ kind: storedKind, id, value }) => {
			const kind = storedKind === "certificate" ? "certificate" : "input";
			const record = kind === "certificate" ? decodeCertificate(value) : decodeInputVersion(value);
			const valid = record?.id === id;
			const references = !valid
				? undefined
				: kind === "input"
					? (record as StoredInputVersion).artifacts
					: certificateReplayable(
								record as ProcessProvenanceCertificate,
								this.acceptedTaints ?? speculativeConfig().processReuse.replayAcceptedTaints,
						  )
						? referencedArtifacts(record as ProcessProvenanceCertificate)
						: undefined;
			return {
				key: `${kind}:${id}`,
				kind,
				bytes: Buffer.byteLength(String(value)),
				modifiedAt: 0,
				createdAt: record?.createdAt ?? 0,
				references,
			};
		});
		const keys = await read("SELECT path FROM changes WHERE path NOT IN ('', '.clear')");
		const roots = await this.payloadRoots();
		const paths = (await mapFilesystem(roots, filesUnder)).flat();
		const artifacts = new Map<Sha256Digest, StoredFile>();
		const objects: StoredFile[] = [
			...records,
			...(
				await mapFilesystem(paths, async (target) => {
					const value = await stat(target).catch(ignoreMissing);
					const key = this.objectKey(target);
					const match = /^cas\/sha256\/([0-9a-f]{2})\/([0-9a-f]{62})$/.exec(key);
					if (!value) return [];
					const digest = match ? (`sha256:${match[1]}${match[2]}` as Sha256Digest) : undefined;
					const record = {
						key,
						path: target,
						bytes: value.size,
						modifiedAt: value.mtimeMs,
						digest,
					};
					if (digest) artifacts.set(digest, record);
					return [record];
				})
			).flat(),
		];
		const present = new Set(objects.map((record) => record.key));
		for (const { path: key } of keys)
			if (typeof key === "string" && !present.has(key)) objects.push({ key, bytes: 0, modifiedAt: 0 });
		return { roots: records, artifacts, objects, retiredRoots: roots.slice(1) };
	}
	private async payloadRoots(): Promise<readonly string[]> {
		return [
			this.artifacts.root,
			...((await readdir(this.root).catch(ignoreMissing)) ?? [])
				.filter((name) => /^\.clear-[0-9a-f-]{36}$/.test(name))
				.map((name) => path.join(this.root, name)),
		];
	}
	private objectKey(target: string): string {
		return path.relative(this.root, target).split(path.sep).join("/");
	}
	private statement(database: DatabaseSync, sql: string) {
		const active = this.publication.getStore();
		if (!active || active.database !== database) return database.prepare(sql);
		let prepared = active.statements.get(sql);
		if (!prepared) {
			prepared = database.prepare(sql);
			active.statements.set(sql, prepared);
		}
		return prepared;
	}
	/** A persistent root adopts existing versions under the same metadata transaction. */
	private publishRoot<T>(
		key: string,
		references: readonly ArtifactReference[],
		publish: (database: DatabaseSync) => T | Promise<T>,
	): Promise<T> {
		return this.exclusive(
			async (database) => {
				if (references.length) {
					const sizes = new Map<Sha256Digest, number>();
					for (const reference of references) validateArtifact(reference, sizes);
					let totalBytes = 0;
					for (const size of sizes.values()) {
						totalBytes += size;
						if (totalBytes > this.limits.maxBytes)
							throw Object.assign(new Error("artifact stored-byte budget exceeded"), {
								code: "ERR_ARTIFACT_LEASE_BUDGET",
							});
					}
				}
				const result = await publish(database);
				if (references.length) {
					await this.artifacts.materialize(references);
					const verified = this.publication.getStore()?.verifiedSizes;
					const unverified = verified
						? references.filter(
								(reference) =>
									verified.get(this.artifacts.artifactPath(reference.digest)) !== reference.size,
							)
						: references;
					if (unverified.length) {
						const closure = await this.read((signal) =>
							this.artifacts.load(unverified, signal, undefined, {
								maxStoredBytes: this.limits.maxBytes,
								maxOpenChunks: 0,
							}),
						);
						if (!closure) throw new Error("persistent root artifacts are unavailable");
						await closure.dispose();
						for (const reference of unverified)
							verified?.set(this.artifacts.artifactPath(reference.digest), reference.size);
					}
				}
				return result;
			},
			[key, ...references.map((reference) => this.objectKey(this.artifacts.artifactPath(reference.digest)))],
		);
	}
	private async record<
		T extends {
			readonly id: Sha256Digest;
		},
	>(
		table: "certificates" | "input_versions",
		id: Sha256Digest,
		decode: (value: unknown) => T | undefined,
		signal?: AbortSignal,
	): Promise<T | undefined> {
		digestHex(id);
		const value = (
			await this.query(`SELECT value FROM ${table} WHERE id = ?`, [id], signal)
		)[0]?.value;
		const record = decode(value);
		if (value !== undefined && record?.id !== id) throw new Error(`record integrity check failed for ${id}`);
		return record;
	}
	/** One read snapshot supplies each finite candidate set; exact dependency validation still grants adoption. */
	private async *records<
		T extends {
			readonly id: Sha256Digest;
		},
	>(
		sql: string,
		parameters: SQLInputValue[],
		decode: (value: unknown) => T | undefined,
		signal?: AbortSignal,
	): AsyncGenerator<T> {
		for (const { id, value } of await this.query(sql, parameters, signal)) {
			signal?.throwIfAborted();
			this.signal.throwIfAborted();
			const record = decode(value);
			if (record?.id === id) yield record;
		}
	}
	/** A lookup opens existing metadata read-only. */
	private query(
		sql: string,
		parameters: SQLInputValue[],
		signal?: AbortSignal,
	): Promise<Record<string, SQLOutputValue>[]> {
		return this.read(async (signal) => {
			const publication = this.publication.getStore();
			if (publication?.active) return publication.database.prepare(sql).all(...parameters);
			const rows = await this.queryReadonly(sql, parameters, signal);
			signal.throwIfAborted();
			return rows ?? [];
		}, signal);
	}
	private async openReadonly(signal: AbortSignal) {
		const target = path.join(this.root, "metadata.sqlite");
		let present: ReturnType<typeof statSync> | undefined;
		if (process.platform === "linux") {
			try {
				present = statSync(target, { bigint: true });
			} catch (error) {
				if (!missing(error)) throw error;
				present = undefined;
			}
		} else {
			present = await stat(target, { bigint: true }).catch(ignoreMissing);
		}
		if (!present) {
			this.readonlyDb?.db.close();
			this.readonlyDb = undefined;
			this.certIndex = undefined;
			return undefined;
		}
		signal.throwIfAborted();
		if (this.readonlyDb?.dev !== present.dev || this.readonlyDb?.ino !== present.ino) {
			this.readonlyDb?.db.close();
			this.readonlyDb = undefined;
			this.lastPreparedCatalogs.clear();
			this.certIndex = undefined;
			const opened = new DatabaseSync(target, { readOnly: true });
			opened.exec("PRAGMA query_only=ON");
			this.readonlyDb = { db: opened, dev: present.dev, ino: present.ino, statements: new Map() };
		}
		const handle = this.readonlyDb!;
		const prepareCached = (query: string) => {
			let stmt = handle.statements.get(query);
			if (!stmt) {
				stmt = handle.db.prepare(query);
				if (handle.statements.size >= 64) handle.statements.clear();
				handle.statements.set(query, stmt);
			}
			return stmt;
		};
		return { handle, prepareCached };
	}
	private async certificateIndex(signal: AbortSignal) {
		const opened = await this.openReadonly(signal);
		if (!opened) return undefined;
		const { handle, prepareCached } = opened;
		const sv = Number((prepareCached("PRAGMA schema_version").get() as { schema_version?: number | bigint } | undefined)?.schema_version ?? -1);
		if (handle.schemaVersion !== sv) {
			if (!hasMetadataSchema(handle.db)) return undefined;
			handle.schemaVersion = sv;
			this.certIndex = undefined;
		}
		const readRev = () => Number((prepareCached("SELECT revision FROM changes WHERE path = ''").get() as { revision?: number | bigint } | undefined)?.revision ?? 0);
		if (this.certIndex?.dev === handle.dev && this.certIndex.ino === handle.ino && this.certIndex.revision === readRev())
			return this.certIndex;
		handle.db.exec("BEGIN");
		try {
			const revision = readRev();
			const executables = new Set<string>();
			const keys = new Set<string>();
			for (const row of prepareCached("SELECT executable, weakKey FROM certificates").iterate()) {
				signal.throwIfAborted();
				const exe = String(row.executable ?? "");
				executables.add(exe);
				keys.add(`${exe}\0${String(row.weakKey ?? "")}`);
			}
			return (this.certIndex = { dev: handle.dev, ino: handle.ino, revision, executables, keys });
		} finally {
			if (handle.db.isTransaction) handle.db.exec("ROLLBACK");
		}
	}
	private async queryReadonly(
		sql: string,
		parameters: SQLInputValue[],
		signal: AbortSignal,
	): Promise<Record<string, SQLOutputValue>[] | undefined> {
		const opened = await this.openReadonly(signal);
		if (!opened) return;
		const { handle, prepareCached } = opened;
		const database = handle.db;
		database.exec("BEGIN");
		try {
			const schemaVersion = Number(
				(prepareCached("PRAGMA schema_version").get() as { schema_version?: number | bigint } | undefined)
					?.schema_version ?? -1,
			);
			if (handle.schemaVersion !== schemaVersion) {
				if (!hasMetadataSchema(database)) return;
				handle.schemaVersion = schemaVersion;
			}
			const rows: Record<string, SQLOutputValue>[] = [];
			let bytes = 0;
			const maxReadBytes = this.maxReadBytes;
			for (const row of prepareCached(sql).iterate(...parameters)) {
				signal.throwIfAborted();
				bytes += sqliteRowBytes(row);
				if (bytes > maxReadBytes) throw new Error("SQLite read result budget exceeded");
				rows.push(row);
			}
			return rows;
		} finally {
			if (database.isTransaction) database.exec("ROLLBACK");
		}
	}
	private async exclusive<T>(
		operation: (database: DatabaseSync) => Promise<T>,
		touched: readonly string[] = [],
		signal?: AbortSignal,
	): Promise<T> {
		const publication = this.publication.getStore();
		if (publication?.active) {
			const value = await operation(publication.database);
			for (const key of touched) publication.touched.add(key);
			return value;
		}
		const admission = AbortSignal.any([
			this.stopped.signal,
			AbortSignal.timeout(speculativeConfig().storage.sqliteTimeoutMs),
			...(signal ? [signal] : []),
		]);
		let admitted = false;
		const task = this.lifecycle.serialize(async () => {
			admission.throwIfAborted();
			const database = (this.control ??= await this.open(admission));
			this.maintain();
			await sqliteReady(() => {
				database.exec("BEGIN IMMEDIATE");
				admitted = true;
			}, admission);
			const publication = {
				database,
				touched: new Set(touched),
				verifiedSizes: new Map<string, number>(),
				statements: new Map<string, ReturnType<DatabaseSync["prepare"]>>(),
				preparedUpdates: [] as Array<{ readonly root: string; readonly composite: string; readonly id: Sha256Digest }>,
				active: true,
			};
			// Cancellation ends at admission. Finish owned filesystem work before releasing the transaction.
			try {
				const value = await this.publication.run(publication, () => operation(database));
				const prevVersion = changeRevision(database);
				const version = prevVersion + 1;
				const update = this.statement(
					database,
					"INSERT INTO changes VALUES (?, ?) ON CONFLICT(path) DO UPDATE SET revision=excluded.revision",
				);
				for (const key of ["", ...publication.touched]) update.run(key, version);
				database.exec("COMMIT");
				if (!publication.touched.has(".clear") && this.lastPreparedCatalogs.size) {
					const deletedInput = [...publication.touched].some((key) => key.startsWith("input:")) && !publication.preparedUpdates.length;
					if (!deletedInput) {
						for (const [root, catalog] of this.lastPreparedCatalogs) {
							if (catalog.revision !== prevVersion) continue;
							for (const item of publication.preparedUpdates) {
								if (item.root !== root) continue;
								let list = catalog.byKey.get(item.composite);
								if (!list) catalog.byKey.set(item.composite, [item.id]);
								else if (!list.includes(item.id)) list.unshift(item.id);
							}
							catalog.revision = version;
						}
					}
				}
				return value;
			} catch (error) {
				if (database.isTransaction) database.exec("ROLLBACK");
				throw error;
			} finally {
				publication.active = false;
			}
		});
		const result = await waitForCompletion(task, admission);
		if (result.status !== "completed") {
			if (admitted) return task;
			throw admission.reason;
		}
		return result.value;
	}
	private async open(signal: AbortSignal): Promise<DatabaseSync> {
		if (!this.reservedRoot) await mkdir(this.root, { recursive: true });
		const database = new DatabaseSync(path.join(this.root, "metadata.sqlite"));
		try {
			await sqliteReady(() => database.exec("PRAGMA auto_vacuum=FULL; PRAGMA journal_mode=WAL"), signal);
			database.exec("PRAGMA synchronous=NORMAL; PRAGMA foreign_keys=ON");
			await sqliteReady(() => database.exec("BEGIN IMMEDIATE"), signal);
			if (!hasMetadataSchema(database))
				for (const ddl of Object.values(metadataDDL))
					database.exec(ddl.replace(/^(CREATE (?:TABLE|INDEX)) /, "$1 IF NOT EXISTS "));
			database.exec("INSERT OR IGNORE INTO changes VALUES ('', 0); COMMIT");
			return database;
		} catch (error) {
			database.close();
			throw error;
		}
	}
}
interface StoredFile {
	readonly key: string;
	readonly path?: string;
	readonly bytes: number;
	readonly modifiedAt: number;
	readonly digest?: Sha256Digest;
}
interface StoredRoot extends StoredFile {
	readonly kind: "certificate" | "input";
	readonly references?: readonly ArtifactReference[];
	readonly createdAt: number;
}
interface StoreInventory {
	readonly roots: readonly StoredRoot[];
	readonly artifacts: ReadonlyMap<Sha256Digest, StoredFile>;
	readonly objects: readonly StoredFile[];
	readonly retiredRoots: readonly string[];
}
async function filesUnder(root: string): Promise<readonly string[]> {
	try {
		return (await readdir(root, { recursive: true, withFileTypes: true }))
			.filter((entry) => entry.isFile())
			.map((entry) => path.join(entry.parentPath, entry.name));
	} catch (error) {
		if (missing(error)) return [];
		throw error;
	}
}
function changeRevision(database: DatabaseSync, key = ""): number {
	return Number(database.prepare("SELECT revision FROM changes WHERE path = ?").get(key)?.revision ?? 0);
}
function writeCertificate(database: DatabaseSync, certificate: ProcessProvenanceCertificate): void {
	database
		.prepare("INSERT OR REPLACE INTO certificates VALUES (?, ?, ?, ?, ?)")
		.run(
			certificate.id,
			stableStringify(certificate),
			certificate.weakKey,
			certificate.prototype.executablePath,
			certificate.createdAt,
		);
}
/** Native transactions recover on process exit. Busy acquisition yields; filesystem work stays asynchronous. */
async function sqliteReady<T>(run: () => T, signal: AbortSignal): Promise<T> {
	const policy = speculativeConfig().storage;
	for (
		let wait = policy.sqliteRetryInitialMs;
		;
		wait = Math.min(wait * policy.sqliteRetryMultiplier, policy.sqliteRetryMaxMs)
	) {
		signal.throwIfAborted();
		try {
			return run();
		} catch (error) {
			if (
				![5, 6].includes(
					Number(
						(
							error as {
								errcode?: number;
							}
						).errcode,
					) & 0xff,
				)
			)
				throw error;
			await delay(wait);
		}
	}
}
const ensuredImmutableDirs = new Set<string>();
function ensureImmutableDir(directory: string, reservedRoot?: string): void {
	const cacheKey = `${reservedRoot ?? ""}\0${directory}`;
	if (ensuredImmutableDirs.has(cacheKey)) return;
	if (!reservedRoot) mkdirSync(directory, { recursive: true });
	else {
		const relative = path.relative(reservedRoot, directory);
		if (!relative || relative.startsWith("..") || path.isAbsolute(relative))
			throw new Error("artifact publication escapes reserved cache");
		let current = reservedRoot;
		for (const segment of relative.split(path.sep)) {
			current = path.join(current, segment);
			try {
				mkdirSync(current);
			} catch (error) {
				if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
			}
		}
	}
	if (ensuredImmutableDirs.size >= 1024) ensuredImmutableDirs.clear();
	ensuredImmutableDirs.add(cacheKey);
}
async function readOptionalFast(
	target: string,
	size: number,
	readView?: FilesystemReadView,
): Promise<Buffer | undefined> {
	if (process.platform === "linux" && readView?.isNativeFastStat && size <= ARTIFACT_BLOCK_BYTES) {
		let info: ReturnType<typeof fstatSync>;
		try {
			info = await readView.stat(target, true);
		} catch (error) {
			if (missing(error)) return undefined;
			return readOptional(target, size, undefined, readView);
		}
		if (!info.isFile()) return readOptional(target, size, undefined, readView);
		if (info.size !== BigInt(size)) return undefined;
		let binding: FilesystemObjectHandle | undefined;
		let dataFd: number | undefined;
		try {
			binding = await readView.pin(target, true);
			const before = fstatSync(binding.fd, { bigint: true });
			if (!before.isFile()) return readOptional(target, size, undefined, readView);
			if (before.size !== BigInt(size)) return undefined;
			const flags =
				constants.O_RDONLY |
				(constants.O_NONBLOCK ?? 0) |
				(before.uid === BigInt(process.getuid!()) ? constants.O_NOATIME : 0);
			dataFd = openSync(`/proc/self/fd/${binding.fd}`, flags);
			if (!sameFilesystemIdentity(before, fstatSync(dataFd, { bigint: true }))) return undefined;
			const buf = Buffer.allocUnsafe(size + 1);
			let offset = 0;
			while (offset < buf.length) {
				const n = readSync(dataFd, buf, offset, buf.length - offset, offset);
				if (!n) break;
				offset += n;
			}
			return offset === buf.length ? buf : buf.subarray(0, offset);
		} catch (error) {
			if (missing(error)) return undefined;
			return readOptional(target, size, undefined, readView);
		} finally {
			if (dataFd !== undefined) closeSync(dataFd);
			await binding?.close();
		}
	}
	return readOptional(target, size, undefined, readView);
}
/** Preserve verified objects; a new complete publication atomically replaces a corrupt copy. */
async function publishImmutable(
	target: string,
	bytes: Uint8Array,
	reservedRoot?: string,
	readView?: FilesystemReadView,
): Promise<boolean> {
	if ((await readOptionalFast(target, bytes.byteLength, readView))?.equals(bytes)) {
		const now = new Date(); // Referencing the same object restarts its orphan grace.
		try {
			if (process.platform === "linux") utimesSync(target, now, now);
			else await utimes(target, now, now);
			return false;
		} catch (error) {
			if (!missing(error)) throw error;
		}
	}
	const dir = path.dirname(target);
	const cacheKey = `${reservedRoot ?? ""}\0${dir}`;
	const temporary = path.join(
		dir,
		`.${path.basename(target)}.${process.pid}.${randomUUID()}.tmp`,
	);
	ensureImmutableDir(dir, reservedRoot);
	if (process.platform === "linux" && bytes.byteLength <= ARTIFACT_BLOCK_BYTES) {
		const openTemp = () => openSync(temporary, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL, 0o666);
		let fd: number;
		try {
			fd = openTemp();
		} catch (error) {
			if (!missing(error)) throw error;
			ensuredImmutableDirs.delete(cacheKey);
			ensureImmutableDir(dir, reservedRoot);
			fd = openTemp();
		}
		let renamed = false;
		try {
			try {
				for (let offset = 0; offset < bytes.byteLength; ) {
					const written = writeSync(fd, bytes, offset, bytes.byteLength - offset);
					if (!written) throw new Error("artifact write made no progress");
					offset += written;
				}
			} finally {
				closeSync(fd);
			}
			renameSync(temporary, target);
			renamed = true;
			return true;
		} finally {
			if (!renamed) {
				try {
					unlinkSync(temporary);
				} catch (error) {
					if (!missing(error)) throw error;
				}
			}
		}
	}
	// Exclusive creation grants cleanup ownership; an existing temporary belongs to another publisher.
	let file: FileHandle;
	try {
		file = await open(temporary, "wx");
	} catch (error) {
		if (!missing(error)) throw error;
		ensuredImmutableDirs.delete(cacheKey);
		ensureImmutableDir(dir, reservedRoot);
		file = await open(temporary, "wx");
	}
	let renamed = false;
	try {
		try {
			await writeFile(file, bytes);
		} finally {
			await file.close();
		}
		await rename(temporary, target);
		renamed = true;
		return true;
	} finally {
		if (!renamed) await rm(temporary, { force: true });
	}
}
class LruByteCache<V> {
	private readonly map = new Map<string, { readonly value: V; readonly bytes: number }>();
	private bytes = 0;
	private readonly maxEntries: number;
	private readonly maxBytes: number;
	constructor(maxEntries: number, maxBytes: number) {
		this.maxEntries = maxEntries;
		this.maxBytes = maxBytes;
	}
	get(key: string): V | undefined {
		const entry = this.map.get(key);
		if (!entry) return undefined;
		this.map.delete(key);
		this.map.set(key, entry);
		return entry.value;
	}
	set(key: string, value: V, bytes: number): void {
		if (bytes > this.maxBytes / 2 || this.map.has(key)) return;
		while (this.map.size >= this.maxEntries || this.bytes + bytes > this.maxBytes) {
			const oldest = this.map.entries().next().value;
			if (!oldest) break;
			this.map.delete(oldest[0]);
			this.bytes -= oldest[1].bytes;
		}
		this.map.set(key, { value, bytes });
		this.bytes += bytes;
	}
	clear(): void {
		this.map.clear();
		this.bytes = 0;
	}
}
const decodedCertificateCache = new LruByteCache<{
	readonly cert: ProcessProvenanceCertificate;
	readonly maxManifestChunks: number;
}>(128, 8 * 1024 * 1024);
const decodedInputVersionCache = new LruByteCache<{
	readonly record: StoredInputVersion;
	readonly byteLength: number;
}>(256, 8 * 1024 * 1024);
function clearDecodedCertificateCache(): void {
	decodedCertificateCache.clear();
	decodedInputVersionCache.clear();
}
function certificateMaxManifestChunks(cert: ProcessProvenanceCertificate): number {
	let max = 0;
	for (const event of cert.result.journal) {
		if (event.kind !== "workspace") continue;
		for (const state of [event.before, event.after]) {
			if (state.kind === "file" && "chunks" in state.data && state.data.chunks.length > max)
				max = state.data.chunks.length;
		}
	}
	return max;
}
function decodeCertificate(value: unknown): ProcessProvenanceCertificate | undefined {
	if (typeof value !== "string") return undefined;
	const cached = decodedCertificateCache.get(value);
	if (cached)
		return cached.maxManifestChunks <= speculativeConfig().filesystem.maxManifestChunks ? cached.cert : undefined;
	try {
		const parsed = parseProcessCertificate(JSON.parse(value));
		if (parsed)
			decodedCertificateCache.set(
				value,
				{ cert: parsed, maxManifestChunks: certificateMaxManifestChunks(parsed) },
				value.length,
			);
		return parsed;
	} catch {
		return undefined;
	}
}
function decodeInputVersion(value: unknown, writtenID?: Sha256Digest): StoredInputVersion | undefined {
	if (typeof value !== "string") return undefined;
	const maxRecordBytes = speculativeConfig().storage.maxRecordBytes;
	const maxManifestChunks = speculativeConfig().filesystem.maxManifestChunks;
	const cached = decodedInputVersionCache.get(value);
	if (cached) {
		if (
			cached.byteLength > maxRecordBytes ||
			cached.record.artifacts.length > maxManifestChunks ||
			(writtenID !== undefined && cached.record.id !== writtenID)
		)
			return undefined;
		return cached.record;
	}
	try {
		const byteLength = Buffer.byteLength(value);
		if (byteLength > maxRecordBytes) return;
		const record = JSON.parse(value) as StoredInputVersion;
		const { id, ...body } = record;
		if (
			Object.keys(record).some((key) => !["id", "createdAt", "payload", "artifacts"].includes(key)) ||
			!Number.isFinite(record.createdAt) ||
			!isSha256Digest(id) ||
			(writtenID ?? digestObject(body)) !== id ||
			!Array.isArray(record.artifacts) ||
			record.artifacts.length > maxManifestChunks
		)
			return;
		const sizes = new Map<Sha256Digest, number>();
		for (const reference of record.artifacts) validateArtifact(reference, sizes);
		if (sizes.size !== record.artifacts.length) return;
		decodedInputVersionCache.set(value, { record, byteLength }, byteLength);
		return record;
	} catch {
		return undefined;
	}
}
/** Named cache objects may alias source inputs. The returned reader retains the verified noatime mount. */
async function openArtifactFile(target: string, readView?: FilesystemReadView): Promise<FileHandle | undefined> {
	return withFilesystemReadView(
		readView,
		async (view) => {
			const opened = await openFilesystemFile(target, false, view).catch((error): undefined => {
				if (!missing(error)) throw error;
			});
			if (!opened) return;
			try {
				await opened.binding?.close();
				return opened.handle;
			} catch (error) {
				await opened.handle.close();
				throw error;
			}
		},
		async (handle) => {
			await handle?.close();
		},
	);
}
async function readArtifactRange(
	file: FilesystemObjectHandle,
	bytes: Buffer,
	position: number,
	signal?: AbortSignal,
	exact = true,
): Promise<Buffer> {
	let offset = 0;
	while (offset < bytes.length) {
		signal?.throwIfAborted();
		const { bytesRead } = await file.read!(bytes, offset, bytes.length - offset, position + offset);
		if (!bytesRead) break;
		offset += bytesRead;
	}
	signal?.throwIfAborted();
	if (exact && offset !== bytes.length) throw new Error("artifact truncated");
	return offset === bytes.length ? bytes : bytes.subarray(0, offset);
}
/** One extra byte proves a size mismatch without loading an arbitrarily enlarged corrupt object. */
async function readOptional(
	target: string,
	size: number,
	signal?: AbortSignal,
	readView?: FilesystemReadView,
): Promise<Buffer | undefined> {
	signal?.throwIfAborted();
	await using file = await openArtifactFile(target, readView);
	return file && (await readArtifactRange(file, Buffer.allocUnsafe(size + 1), 0, signal, false));
}
async function verifyArtifact(reference: ArtifactReference, bytes?: Buffer): Promise<Buffer | undefined> {
	if (bytes && (bytes.byteLength !== reference.size || (await sha256DigestAsync(bytes)) !== reference.digest))
		throw new Error(`artifact integrity check failed for ${reference.digest}`);
	return bytes;
}
const SQLITE_ROW_OVERHEAD_BYTES = 32;
const SQLITE_SCALAR_BYTES = 8;
function sqliteRowBytes(row: Record<string, SQLOutputValue>): number {
	let total = SQLITE_ROW_OVERHEAD_BYTES;
	for (const key in row) {
		total += key.length;
		const value = row[key];
		if (typeof value === "string") total += value.length;
		else if (value instanceof Uint8Array) total += value.byteLength;
		else total += SQLITE_SCALAR_BYTES;
	}
	return total;
}
function digestHex(digest: Sha256Digest): string {
	if (!isSha256Digest(digest)) throw new Error("invalid sha256 digest");
	return digest.slice("sha256:".length);
}
