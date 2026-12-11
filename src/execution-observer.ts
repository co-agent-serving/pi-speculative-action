import type { BigIntStats } from "node:fs";
import { lstat } from "node:fs/promises";
import path from "node:path";
import { speculativeConfig } from "./config-schema.ts";
import {
	composeUnixTimestampNs,
	FILESYSTEM_OBSERVATION_FIELDS,
	type FilesystemObservationField,
	filesystemObservationDigest,
} from "./filesystem-evidence.ts";
import { type Sha256Digest, containsLogicalPath, sha256Digest, stableEqual } from "./primitives.ts";
import { forkedProcessScheduling } from "./process-context.mjs";
import { type DependencyRole, type ProvenanceTaint } from "./provenance-certificate.ts";
// Linux new_utsname contains six 65-byte fields, including their padding.
export const UTSNAME_BYTES = 6 * 65;
import { OUTPUT_STATUS_FLAG_MASK } from "./provenance-certificate.ts";

export type ObservedProcessPath =
	/** `listed` when its entries reached the run: it read them, or a removal or rename found some. */
	| {
			readonly path: string;
			readonly role: DependencyRole;
			readonly listed?: true;
			/** Uniform non-writing lookup error; the dependency walker must independently prove the failing component. */
			readonly lookupFailure?: "ENOENT" | "ENOTDIR";
	  }
	| ({
			readonly path: string;
			readonly role: "metadata";
			readonly followSymlinks: boolean;
			readonly afterWrite?: true;
	  } & StatObservation);
export interface ExecutionObservation {
	readonly streamMetadataObserved?: boolean;
	/** Final O_APPEND | O_NONBLOCK status flags on [stdout, stderr] when altered during execution. */
	readonly outputStatusFlags?: readonly [number, number];
	/** True when any traced process attempted to connect to the host subcomputation channel. */
	readonly controlledSocketUsed?: boolean;
	readonly output?: readonly {
		readonly fd: 1 | 2;
		readonly data: Buffer;
	}[];
	readonly complete: boolean;
	readonly paths: readonly ObservedProcessPath[];
	readonly taints: readonly ProvenanceTaint[];
	readonly tracedProcesses: number;
	/** Every process its trace holds, a brokered run's launcher among them. */
	readonly pids?: readonly number[];
	readonly incompleteReasons: readonly string[];
	/** Conflicting observations require an enclosing transaction to prove the private object vanished. */
	readonly metadataChanges?: readonly string[];
	/** Bounded diagnostic names only; never dependency evidence or a completeness condition. */
	readonly unsupportedSyscalls?: readonly string[];
	readonly unsupportedSyscallsTruncated?: true;
	/** Workspace paths, relative to it, the traced processes created, removed, renamed or opened to write. */
	readonly written?: readonly string[];
	/** Paths outside the workspace it wrote, which a private branch took. */
	readonly external?: readonly string[];
	/** Locks it took without waiting, or found free: each holds while no one else holds one. */
	readonly locks?: readonly {
		readonly path: string;
		readonly exclusive: boolean;
	}[];
}
export interface ExecutionObservationOptions {
	/** Authenticated host subcomputation channel; its input evidence is imported by the caller. */
	readonly controlledSocket?: string;
	readonly dispatcherSocket?: string;
	readonly platformFingerprint?: string;
	readonly scheduling?: {
		readonly policy: number;
		readonly priority: number;
		readonly resetOnFork?: "unprobed";
	};
	/** A native exec boundary in this trace; the original execution owns all records. */
	readonly execution?: {
		readonly pid: number;
		readonly start: number;
	};
	readonly captureOutput?: true;
	/** Original output OFDs stay in the domain; their observed status must end as it began. */
	readonly outputFlags?: readonly [number, number];
	/** Exact root launch alias; the prototype separately binds the installed executable bytes. */
	readonly launchPath?: string;
	/** Writes owned by a brokered launcher and its descendants: relative workspace names or absolute external paths. */
	readonly brokeredWrites?: (pid: number) => readonly string[] | undefined;
	/** These original records already belong to child evidence imported by the caller. */
	readonly fileEvidence?: (record: object) => boolean;
	/** The session's private branch, where a descriptor on a copy shows the copy: it stands for the host path it shadows. */
	readonly privateUpper?: string;
	/** Bounded prefix lookup for running work; its evidence is always incomplete. */
	readonly previewBytes?: number;
	/**
	 * Workspace roots whose driver-specific unsupported errors must invalidate adoption. This keeps
	 * a COW substrate from changing a command result when the Actor filesystem supports the syscall.
	 */
	readonly guardFilesystemSemanticsWithin?: readonly string[];
	/** The capture sockets serving the traced command's output (`socket:[inode]`): naming them reveals no outside peer. */
	readonly outputEndpoints?: readonly string[];
	/** Paths proven to be exclusively created and removed within this execution with zero net host effect. */
	readonly ephemeralPaths?: ReadonlySet<string>;
}
// Linux x86-64 syscall numbers carried by the collector ABI.
// Each row starts at its first Linux x86-64 syscall number. Gaps have no entry.
const syscallNames: Readonly<Record<number, string>> = Object.fromEntries(
	`0 read write open close stat fstat lstat
8 lseek mmap mprotect
16 ioctl pread64 pwrite64 readv writev access pipe
28 madvise shmget shmat shmctl dup dup2
39 getpid sendfile socket connect accept sendto recvfrom sendmsg recvmsg
48 shutdown bind listen getsockname getpeername socketpair setsockopt getsockopt
56 clone fork vfork execve
61 wait4 kill uname
64 semget semop semctl shmdt msgget msgsnd msgrcv msgctl fcntl flock fsync fdatasync
76 truncate ftruncate getdents
80 chdir fchdir rename mkdir rmdir creat link unlink symlink readlink chmod
91 fchmod chown fchown lchown
97 getrlimit getrusage sysinfo
101 ptrace
105 setuid setgid
110 getppid getpgrp
113 setreuid setregid
116 setgroups setresuid
119 setresgid
121 getpgid setfsuid setfsgid getsid capget capset
132 utime mknod
135 personality
137 statfs fstatfs
143 sched_getparam
145 sched_getscheduler
155 pivot_root
157 prctl
160 setrlimit chroot
163 acct
165 mount umount2 swapon swapoff reboot sethostname setdomainname
175 init_module delete_module
179 quotactl
186 gettid
188 setxattr lsetxattr fsetxattr getxattr lgetxattr fgetxattr listxattr
195 llistxattr flistxattr removexattr lremovexattr fremovexattr tkill
202 futex
204 sched_getaffinity
206 io_setup
209 io_submit
212 lookup_dcookie
217 getdents64
220 semtimedop fadvise64
234 tgkill utimes
240 mq_open
242 mq_timedsend mq_timedreceive
246 kexec_load
248 add_key request_key keyctl
257 openat mkdirat mknodat fchownat futimesat newfstatat unlinkat renameat linkat
266 symlinkat readlinkat fchmodat faccessat
272 unshare
275 splice tee
278 vmsplice
280 utimensat
285 fallocate
288 accept4
292 dup3 pipe2
295 preadv pwritev
298 perf_event_open recvmmsg
302 prlimit64 name_to_handle_at open_by_handle_at
307 sendmmsg setns
310 process_vm_readv process_vm_writev
313 finit_module
316 renameat2 seccomp
321 bpf execveat userfaultfd
326 copy_file_range
327 preadv2 pwritev2 pkey_mprotect
332 statx
424 pidfd_send_signal io_uring_setup io_uring_enter io_uring_register open_tree
429 move_mount fsopen fsconfig fsmount fspick pidfd_open clone3 close_range
437 openat2 pidfd_getfd faccessat2
442 mount_setattr
452 fchmodat2`
		.split("\n")
		.flatMap((row) => {
			const [first, ...names] = row.split(" ");
			return names.map((name, i) => [Number(first) + i, name]);
		}),
);

interface FileIdentity {
	inode: bigint;
	device: number;
	mode: number;
	flags: number;
}
function identity(data: Buffer, offset: number): FileIdentity | undefined {
	const inode = data.readBigUInt64LE(offset);
	if (!inode) return;
	return {
		inode,
		device: data.readUInt32LE(offset + 8),
		mode: data.readUInt16LE(offset + 12),
		flags: data.readUInt32LE(offset + 16),
	};
}
function objectKey(file?: FileIdentity) {
	return file && file.device + ":" + file.inode;
}
function endpoint(file?: FileIdentity) {
	const type = file && file.mode & 0xf000;
	if (type === 0x1000 || type === 0xc000)
		return (type === 0x1000 ? "pipe" : "socket") + ":[" + file!.inode + "]";
}
type BinaryRecord = {
	pid: number;
	at: number;
	start: number;
	order: number;
	name: string;
	args: bigint[];
	layout: number;
	operands: (string | undefined)[];
	anchors: (FileIdentity | undefined)[];
	resolved: { path: string; file?: FileIdentity }[];
	result?: number;
	file?: FileIdentity;
	second?: FileIdentity;
	lock?: number;
	paths?: string[];
	child?: number;
	childTgid?: number;
	parentTgid?: number;
	sharedFiles?: boolean;
	sharedFS?: boolean;
	previous?: number;
	broker?: boolean;
	image?: string;
	socket?: string;
	addressFamily?: number;
	output?: Buffer[];
	stat?: StatObservation;
	nullDevice?: boolean;
	capabilityTarget?: number;
	statusFlags?: number;
	pathErrors?: number;
	incomplete?: string;
	pending?: boolean;
	notified?: boolean;
	response?: { readonly valid: boolean; readonly expected?: number };
	returned?: boolean;
	virtual?: string;
	descriptorPath?: string;
	unsupported?: { name?: string };
	utsFingerprint?: Sha256Digest;
	beforeExec?: BinaryRecord;
	exec?: boolean;
};
type TraceFile = { pid: number; lines: BinaryRecord[] };
type StatObservation = {
	readonly digest: Sha256Digest;
	readonly fields?: readonly FilesystemObservationField[];
	readonly atimeNs?: bigint;
	readonly nonAtimeDigest?: Sha256Digest;
};
function isSelfRelatimeAdvance(
	before: Pick<StatObservation, "atimeNs" | "nonAtimeDigest">,
	after: Pick<StatObservation, "atimeNs" | "nonAtimeDigest">,
	selfOpened: boolean,
): boolean {
	return (
		selfOpened &&
		before.nonAtimeDigest !== undefined &&
		before.nonAtimeDigest === after.nonAtimeDigest &&
		before.atimeNs !== undefined &&
		after.atimeNs !== undefined &&
		after.atimeNs > before.atimeNs
	);
}
const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
function pathname(bytes: Buffer) {
	const value = decoder.decode(bytes.at(-1) === 0 ? bytes.subarray(0, -1) : bytes);
	if (value.includes("\0")) throw new Error("invalid execution pathname");
	return value;
}
function isStat(name: string) {
	return ["stat", "lstat", "fstat", "newfstatat", "statx"].includes(name);
}
function isOpen(name: string) {
	return ["open", "openat", "openat2", "creat"].includes(name);
}
function isExec(name: string) {
	return name === "execve" || name === "execveat";
}
function physicalName(value: string, upper?: string) {
	return upper && value.startsWith(upper + "/") ? value.slice(upper.length) : value;
}
function appendGrouped<K, V>(map: Map<K, V[]>, key: K, value: V) {
	const values = map.get(key);
	if (values) values.push(value);
	else map.set(key, [value]);
}
/** One kernel fence ends on a record boundary. Individual file reads can split either header or body. */
function* executionFrames(chunks: Iterable<Buffer>, maxBody: number) {
	let carry: Buffer | undefined;
	for (const chunk of chunks) {
		const bytes: Buffer = carry ? Buffer.concat([carry, chunk]) : chunk;
		let start = 0;
		while (bytes.length - start >= 48) {
			const size = bytes.readUInt32LE(start + 40);
			if (size > maxBody) throw new Error("invalid execution record envelope");
			const end = start + Math.ceil((48 + size) / 8) * 8;
			if (end > bytes.length) break;
			yield bytes.subarray(start, end);
			start = end;
		}
		carry = start === bytes.length ? undefined : Buffer.from(bytes.subarray(start));
	}
	if (carry) throw new Error("truncated execution record");
}
export function executionRecords(read: () => Iterable<Buffer>, privateUpper?: string) {
	const journal: BinaryRecord[] = [];
	const unsupportedCalls = new Map<bigint, { name?: string }>();
	const calls = new Map<bigint, BinaryRecord>();
	const executing = new Map<number, BinaryRecord>();
	const inputs = new Map<
		string,
		{ image?: string; sealed: boolean; links: readonly (readonly [string, string])[] }
	>();
	const inputFrames = new Map<bigint, { chunks: Buffer[]; bytes: number }>();
	const epoch = Date.now() - Number(process.hrtime.bigint()) / 1e6;
	let failure: Error | undefined;
	let domain: bigint | undefined;
	const complete = (id: bigint, record: BinaryRecord) => {
		if (!record.returned || (record.notified && !record.response)) return;
		if (
			record.response &&
			(!record.response.valid ||
				(record.response.expected !== undefined && record.result !== record.response.expected))
		)
			record.incomplete = "native_metadata_response_changed";
		record.pending = false;
		calls.delete(id);
	};
	return {
		journal,
		get inputs(): ReadonlyMap<string, ReturnType<typeof inputs.get>> {
			if (failure) throw failure;
			if (inputFrames.size) throw new Error("incomplete execution input record");
			return inputs;
		},
		read() {
			if (failure) throw failure;
			try {
				const { nativeBuild, processReuse } = speculativeConfig();
				for (const frame of executionFrames(read(), nativeBuild.domainEventBytes)) {
					const owner = frame.readBigUInt64LE(0);
					const task = frame.readBigUInt64LE(8);
					const stamp = Number(frame.readBigUInt64LE(16)) / 1e6;
					const id = frame.readBigUInt64LE(24);
					const kind = Number(frame.readBigUInt64LE(32));
					const size = frame.readUInt32LE(40);
					const error = frame.readInt32LE(44);
					domain ??= owner;
					if (!id || !task || owner !== domain) throw new Error("invalid execution record envelope");
					const body = frame.subarray(48, 48 + size);
					const pid = Number(task & 0xffffffffn);
					if ([10, 11, 138, 139].includes(kind)) {
						let frame = inputFrames.get(id);
						if (error || !size || !!frame !== ((kind & 127) === 11))
							throw new Error("invalid native input frame");
						if (!frame) inputFrames.set(id, (frame = { chunks: [], bytes: 0 }));
						frame.bytes += size;
						frame.chunks.push(Buffer.from(body));
						if (
							frame.bytes > speculativeConfig().nativeBuild.domainInputBytes ||
							inputFrames.size > speculativeConfig().nativeBuild.domainInputFrames
						)
							throw new Error("native input record exceeds its bound");
						if (!(kind & 128)) continue;
						const row = JSON.parse(decoder.decode(Buffer.concat(frame.chunks))) as {
							path: string;
							image?: string;
							sealed?: boolean;
							ambiguous?: boolean;
							links?: [string, string][];
						};
						inputFrames.delete(id);
						if (typeof row.path !== "string" || !path.posix.isAbsolute(row.path) || row.path.includes("\0"))
							throw new Error("invalid native input pathname");
						const previous = inputs.get(row.path);
						if (row.ambiguous === true) {
							if (previous) inputs.set(row.path, { sealed: false, links: [] });
							continue;
						}
						if (
							typeof row.image !== "string" ||
							!/^[0-9a-f]{16}$/.test(row.image) ||
							typeof row.sealed !== "boolean" ||
							!Array.isArray(row.links) ||
							row.links.length > speculativeConfig().filesystem.maxSymlinkDepth ||
							row.links.some(
								(link) =>
									!Array.isArray(link) ||
									link.length !== 2 ||
									typeof link[0] !== "string" ||
									!path.posix.isAbsolute(link[0]) ||
									typeof link[1] !== "string" ||
									link.some((value) => value.includes("\0")),
							)
						)
							throw new Error("invalid native input index");
						if (!previous && inputs.size >= speculativeConfig().processReuse.maxObservedInputs)
							throw new Error("native input index exceeds its bound");
						const agreeing = previous?.image === row.image && stableEqual(previous.links, row.links);
						if (agreeing && previous!.sealed === row.sealed) continue;
						inputs.set(
							row.path,
							previous && !agreeing
								? { sealed: false, links: [] }
								: { image: row.image, sealed: row.sealed, links: row.links },
						);
						continue;
					}
					const append = (name: string): BinaryRecord => {
						if (journal.length >= processReuse.maxTraceRecords) throw new Error("execution_record_limit");
						const record: BinaryRecord = {
							pid,
							start: stamp,
							order: stamp,
							at: epoch + stamp,
							name,
							layout: 0,
							args: [],
							anchors: [],
							operands: [],
							resolved: [],
						};
						journal.push(record);
						return record;
					};
					if (kind === 26 || kind === 27) {
						if (error || size !== (kind === 26 ? 8 : 0)) throw new Error("invalid unsupported syscall record");
						let call = unsupportedCalls.get(id);
						if (!call) unsupportedCalls.set(id, (call = {}));
						if (kind === 26) {
							if (call.name) throw new Error("duplicate unsupported syscall definition");
							const nr = body.readBigUInt64LE();
							call.name = syscallNames[Number(nr)] ?? "syscall_" + nr;
						}
						append("unsupported_syscall").unsupported = call;
						continue;
					}
					if (kind === 24 && !error && size === 32) {
						const record = append(body.readUInt32LE(28) ? "descriptor_write" : "descriptor_read");
						record.anchors = [identity(body, 0)];
						record.args = [BigInt(body.readUInt32LE(24))];
						record.result = 0;
						continue;
					}
					if (kind === 13 || kind === 14 || kind === 15 || kind === 12) {
						if (error) throw new Error("unreadable execution lifecycle record");
						if (kind === 13 && size === 16) {
							const event = append("forked");
							event.child = body.readUInt32LE();
							event.parentTgid = Number(task >> 32n);
							event.childTgid = body.readUInt32LE(4);
							event.sharedFiles = Boolean(body.readUInt32LE(12));
							event.sharedFS = Boolean(body.readUInt32LE(8));
						} else if (kind === 14 && size > 32) {
							const event = append("image");
							event.file = identity(body, 0);
							event.previous = body.readUInt32LE(24);
							event.broker = Boolean(body.readUInt32LE(28));
							event.image = physicalName(pathname(body.subarray(32)), privateUpper);
							event.beforeExec = executing.get(event.previous);
							if (event.beforeExec) {
								event.beforeExec.exec = true;
								event.incomplete = event.beforeExec.incomplete;
							}
							executing.delete(event.previous);
						} else if (kind === 15 && size === 4) {
							append("terminated").result = body.readInt32LE();
							executing.delete(pid);
						} else if (kind === 12 && size === 16) {
							const name = syscallNames[Number(body.readBigUInt64LE())];
							if (!name) throw new Error("unknown PID observation");
							append(name).result = Number(body.readBigInt64LE(8));
						} else throw new Error("invalid execution lifecycle record");
						continue;
					}
					if (kind === 16) {
						if (error || size !== 104 || calls.has(id)) throw new Error("invalid execution call");
						const name = syscallNames[body.readUInt32LE()];
						if (!name) throw new Error("unknown execution syscall " + body.readUInt32LE());
						const record = append(name);
						record.pending = true;
						record.layout = body.readUInt32LE(4);
						record.args = Array.from({ length: 6 }, (_, index) => body.readBigUInt64LE(8 + 8 * index));
						record.anchors = [identity(body, 56), identity(body, 80)];
						calls.set(id, record);
						if (isExec(name)) executing.set(pid, record);
						continue;
					}
					const record = calls.get(id);
					if (!record) throw new Error("execution record has no matching entry");
					if (error) {
						if (kind === 17 || kind === 18) {
							record.pathErrors = (record.pathErrors ?? 0) | (1 << (kind - 17));
							continue;
						}
						record.incomplete = "unreadable_execution_record:" + record.name;
						if (kind === 20 || kind === 6) {
							record.returned = true;
							complete(id, record);
						}
						continue;
					}
					if (kind === 17 || kind === 18) {
						record.operands[kind - 17] = pathname(body);
						record.pathErrors = (record.pathErrors ?? 0) & ~(1 << (kind - 17));
					} else if (kind === 23 && size > 24)
						record.resolved.push({
							path: physicalName(pathname(body.subarray(24)), privateUpper),
							file: identity(body, 0),
						});
					else if (kind === 22 && size >= 2) {
						record.addressFamily = body.readUInt16LE();
						if (record.addressFamily === 1) {
							const end = body.indexOf(0, 2);
							record.socket = pathname(body.subarray(2, end < 0 ? size : end));
						}
					} else if (kind === 21) (record.output ??= []).push(Buffer.from(body));
					else if (kind === 25 && !size && isExec(record.name))
						record.incomplete = "exec_projection_unproven";
					else if (
						kind === 0 &&
						size === 80 &&
						body.readUInt32LE(8) === record.pid &&
						syscallNames[body.readUInt32LE(16)] === record.name &&
						!record.notified
					)
						record.notified = true;
					else if (kind === 1 || kind === 7) {
						const value = physicalName(pathname(body), privateUpper);
						if (kind === 1) record.virtual = value;
						else record.descriptorPath = value;
					} else if (kind === 4 && size === 24 && !record.response) {
						const flags = body.readUInt32LE(20);
						const responseError = body.readInt32LE(16);
						record.response =
							flags > 1 || responseError > 0
								? { valid: false }
								: flags & 1
									? { valid: true }
									: { valid: true, expected: responseError || Number(body.readBigInt64LE(8)) };
						complete(id, record);
					} else if (kind === 5 || kind === 9) {
						if (kind === 5) record.incomplete = "native_metadata_rejected";
						else if (!record.exec) record.incomplete = "interrupted_execution_call:" + record.name;
						record.pending = false;
						calls.delete(id);
					} else if (kind === 20 && size === 64 && !record.returned) {
						record.result = Number(body.readBigInt64LE());
						record.file = identity(body, 8);
						record.second = identity(body, 32);
						record.lock = body.readInt32LE(56);
						if (record.name === "capget") record.capabilityTarget = body.readUInt32LE(60);
						if (record.name === "ioctl" || record.name === "fcntl")
							record.statusFlags = body.readUInt32LE(60);
						record.returned = true;
						record.order = stamp;
						complete(id, record);
					} else if (
						kind === 6 &&
						size >= 32 &&
						!record.returned &&
						syscallNames[Number(body.readBigUInt64LE())] === record.name &&
						body.readUInt32LE(24) === size - 32
					) {
						record.result = Number(body.readBigInt64LE(8));
						if (record.result === 0 && record.name === "uname") {
							if (size !== 32 + UTSNAME_BYTES) throw new Error("invalid uname result");
							record.utsFingerprint = sha256Digest(body.subarray(32));
						}
						if (record.result === 0 && isStat(record.name)) {
							const stat = body.subarray(32);
							const extended = record.name === "statx";
							if (stat.length !== (extended ? 256 : 144)) throw new Error("invalid stat ABI");
							record.stat = nativeStatObservation(stat, extended);
							record.nullDevice =
								((extended ? stat.readUInt16LE(28) : stat.readUInt32LE(24)) & 0xf000) === 0x2000 &&
								(extended
									? stat.readUInt32LE(128) === 1 && stat.readUInt32LE(132) === 3
									: stat.readBigUInt64LE(40) === 259n);
						}
						record.returned = true;
						record.order = stamp;
						complete(id, record);
					} else throw new Error("unexpected execution frame " + kind);
				}
			} catch (error) {
				journal.length = 0;
				unsupportedCalls.clear();
				calls.clear();
				executing.clear();
				inputs.clear();
				inputFrames.clear();
				throw (failure = error instanceof Error ? error : new Error(String(error)));
			}
		},
	};
}

function nativeStatObservation(bytes: Buffer, extended: boolean): StatObservation {
	const integer = (offset: number, size = 8, signed = false) => {
		if (size === 2) return BigInt(bytes.readUInt16LE(offset));
		if (size === 4) return BigInt(bytes.readUInt32LE(offset));
		return signed ? bytes.readBigInt64LE(offset) : bytes.readBigUInt64LE(offset);
	};
	const time = (offset: number) =>
		composeUnixTimestampNs(integer(offset, 8, true), integer(offset + 8, extended ? 4 : 8));
	const device = (offset: number) => linuxDevice(integer(offset, 4), integer(offset + 4, 4));
	const values = extended
		? {
				dev: device(136),
				ino: integer(32),
				mode: integer(28, 2),
				nlink: integer(16, 4),
				uid: integer(20, 4),
				gid: integer(24, 4),
				rdev: device(128),
				size: integer(40),
				blksize: integer(4, 4),
				blocks: integer(48),
				atimeNs: time(64),
				mtimeNs: time(112),
				ctimeNs: time(96),
			}
		: {
				dev: integer(0),
				ino: integer(8),
				nlink: integer(16),
				mode: integer(24, 4),
				uid: integer(28, 4),
				gid: integer(32, 4),
				rdev: integer(40),
				size: integer(48, 8, true),
				blksize: integer(56, 8, true),
				blocks: integer(64, 8, true),
				atimeNs: time(72),
				mtimeNs: time(88),
				ctimeNs: time(104),
			};
	const mask = extended ? bytes.readUInt32LE(0) : 0x7ff;
	const masks: Partial<Record<FilesystemObservationField, number>> = {
		mode: 3,
		nlink: 4,
		uid: 8,
		gid: 16,
		atimeNs: 32,
		mtimeNs: 64,
		ctimeNs: 128,
		ino: 256,
		size: 512,
		blocks: 1024,
	};
	const fields =
		mask & ~0x3ffff || (mask & 0x7ff) === 0x7ff
			? FILESYSTEM_OBSERVATION_FIELDS
			: FILESYSTEM_OBSERVATION_FIELDS.filter((name) => mask & (masks[name] ?? 0));
	const nonAtimeFields = fields.includes("atimeNs") ? fields.filter((name) => name !== "atimeNs") : undefined;
	return {
		digest: filesystemObservationDigest(values, fields),
		...(fields.length < FILESYSTEM_OBSERVATION_FIELDS.length ? { fields } : {}),
		...(nonAtimeFields?.length
			? { atimeNs: values.atimeNs, nonAtimeDigest: filesystemObservationDigest(values, nonAtimeFields) }
			: {}),
	};
}
function linuxDevice(major: bigint, minor: bigint): bigint {
	return ((major & 0xfffn) << 8n) | (minor & 0xffn) | ((minor & ~0xffn) << 12n) | ((major & ~0xfffn) << 32n);
}
function sameKernelFile(file: FileIdentity, stat: Pick<BigIntStats, "dev" | "ino">) {
	return file.inode === stat.ino && linuxDevice(BigInt(file.device >>> 20), BigInt(file.device & 0xfffff)) === stat.dev;
}
/** Match the kernel's installed image to the file stat taken while this exec was stopped. */
export function installedImageStart(events: readonly BinaryRecord[], image: { dev: bigint; ino: bigint }): number {
	let start = -1;
	for (const [index, { name, broker, file }] of events.entries()) {
		if (name !== "image" || broker || !file || !sameKernelFile(file, image)) continue;
		if (start >= 0) return -1;
		start = index;
	}
	return start;
}
export interface TracedWrite {
	readonly paths?: readonly string[];
	readonly at: number;
	readonly opened: boolean;
	readonly mapped?: true;
	readonly pid?: number;
}
export interface TraceTailIndex {
	readonly byPid: ReadonlyMap<number, readonly BinaryRecord[]>;
	readonly parents: ReadonlyMap<number, number>;
	readonly replaced: ReadonlySet<number>;
}
export interface TraceTail extends AsyncDisposable {
	readonly writes: readonly TracedWrite[];
	readonly seen: ReadonlyMap<string, number>;
	readonly unsafe: boolean;
	readonly blockingTaints?: ReadonlySet<ProvenanceTaint>;
	readonly metadataChangedPaths?: ReadonlySet<string>;
	readonly readPaths?: ReadonlySet<string>;
	readonly writtenPaths?: ReadonlySet<string>;
	readonly records: readonly TraceFile[];
	readonly index?: TraceTailIndex;
	journal(pid: number): readonly BinaryRecord[] | undefined;
	read(): Promise<TraceTail>;
}
function writesFile(record: BinaryRecord) {
	if (record.name === "descriptor_write") return (record.anchors[0]?.mode ?? 0) >> 12 === 8;
	if (isOpen(record.name)) {
		const flags = Number(record.args[record.name === "open" ? 1 : 2] ?? 0n);
		return record.name === "creat" || !!(flags & (3 | 64 | 512));
	}
	return writeCalls.has(record.name);
}
const discardDevices = new Map([["/dev/null", 3n], ["/dev/zero", 5n], ["/dev/full", 7n]]);
const writeCalls = new Set(
	"truncate ftruncate rename renameat renameat2 link linkat symlink symlinkat mknod mknodat unlink unlinkat mkdir mkdirat rmdir utime utimes utimensat futimesat chmod fchmod fchmodat fchmodat2 chown lchown fchown fchownat descriptor_write write writev pwrite64 pwritev pwritev2 fallocate sendfile copy_file_range splice tee mmap".split(
		" ",
	),
);
function fileIoctl(record: BinaryRecord) {
	return (
		record.name === "ioctl" &&
		(record.result ?? -1) >= 0 &&
		(record.anchors[0]?.mode ?? 0) >> 12 === 8 &&
		![0x5450n, 0x5451n].includes(record.args[1]!)
	);
}
function filePath(name?: string) {
	return name?.startsWith("/") && !name.startsWith("/memfd:") && !name.endsWith(" (deleted)")
		? name
		: undefined;
}
function lookupPath(name: string, base?: string) {
	const value = name.startsWith("/") ? name : base && base + "/" + name;
	// '..' must be walked against the symlink evidence.
	return (
		value &&
		"/" +
			value
				.split("/")
				.filter((piece) => piece && piece !== ".")
				.join("/")
	);
}
export function traceTail(
	source: ReturnType<typeof executionRecords> | TraceTail,
	cwd: string,
	options: {
		execution?: { pid: number; start: number };
		rootPid?: () => number | undefined;
		launchPath?: string;
	} = {},
): TraceTail {
	const positions = new Map<number, number>();
	const files = new Map<number, BinaryRecord[]>();
	const parents = new Map<number, number>();
	const replaced = new Set<number>();
	const seen = new Map<string, number>();
	const writes: TracedWrite[] = [];
	const cwds = new Map<number, { value: string }>();
	const names = new Map<string, string>();
	const members = new Set<number>();
	const pending = new Set<BinaryRecord>();
	const blockingTaints = new Set<ProvenanceTaint>();
	const writtenPaths = new Set<string>();
	const readPaths = new Set<string>();
	const liveStats = new Map<string, StatObservation>();
	const metadataChangedPaths = new Set<string>();
	let targetStarted = Boolean(options.execution || options.launchPath);
	let offset = 0;
	let closed = false;
	let unsafe = false;
	let reading: Promise<TraceTail> | undefined;
	if (options.execution) positions.set(options.execution.pid, options.execution.start);
	function paths(record: BinaryRecord, current: string): string[] | undefined {
		if (record.name === "descriptor_read" || record.name === "descriptor_write") {
			const name = names.get(objectKey(record.anchors[0]) ?? "");
			return name ? [name] : [];
		}
		if (record.name === "image")
			return [
				...new Set(
					[...(record.beforeExec ? (paths(record.beforeExec, current) ?? []) : []), record.image].filter(
						(x): x is string => !!filePath(x),
					),
				),
			];
		if (record.virtual && !(record.layout & 0xf00))
			return filePath(record.virtual) ? [lookupPath(record.virtual)!] : [];
		const found: string[] = [];
		for (let slot = 0; slot < 2; slot++) {
			const name = record.operands[slot];
			const arg = (record.layout >> (12 + 4 * slot)) & 15;
			const fd = arg ? Number(BigInt.asIntN(32, record.args[arg - 1]!)) : -100;
			const key = objectKey(record.anchors[slot]);
			const base = fd === -100 ? current : key && names.get(key);
			if (name) {
				const value = lookupPath(name, base);
				if (!value) {
					if ((record.result ?? -1) < 0 && fd !== -100 && !key) continue;
					return;
				}
				found.push(value);
			} else if (
				arg &&
				(record.name === "fstat" ||
					record.name === "fchdir" ||
					record.name.startsWith("getdents") ||
					isStat(record.name) ||
					isExec(record.name) ||
					writesFile(record) ||
					record.name === "flock" ||
					record.name === "fcntl")
			) {
				const value =
					(record.name.startsWith("getdents") && base) ||
					filePath(record.descriptorPath) ||
					(fd >= 0 ? base : undefined);
				if (value) found.push(value);
			}
		}
		if (!found.length && record.descriptorPath && filePath(record.descriptorPath))
			found.push(record.descriptorPath);
		return found;
	}
	function consume(record: BinaryRecord) {
		let current = cwds.get(record.pid);
		if (!current) cwds.set(record.pid, (current = { value: cwd }));
		if (Array.isArray(source.journal)) record.paths = paths(record, current.value);
		if (record.child) cwds.set(record.child, record.sharedFS ? current : { ...current });
		const ok = record.result !== undefined && record.result >= 0;
		if (ok && (record.name === "chdir" || record.name === "fchdir")) {
			if (record.paths?.[0]) current.value = record.paths[0];
			else {
				unsafe = true;
				if (targetStarted && !record.broker) blockingTaints.add("trace_incomplete");
			}
		}
		if (ok && isOpen(record.name)) {
			const key = objectKey(record.file);
			const value =
				record.paths?.[0] ??
				record.resolved.find((entry) => filePath(entry.path) && objectKey(entry.file) === key)?.path;
			if (key && value) names.set(key, value);
		}
		for (const name of record.paths ?? []) seen.set(name, Math.max(seen.get(name) ?? 0, record.at));
		if (ok && writesFile(record) && (record.paths?.length || !endpoint(record.anchors[0]))) {
			writes.push({
				paths: record.paths?.length ? record.paths : undefined,
				at: record.at,
				pid: record.pid,
				opened: isOpen(record.name) || record.name === "mmap",
				...(record.name === "mmap" ? { mapped: true } : {}),
			});
			for (const target of record.paths ?? []) {
				const dir = path.posix.dirname(target);
				writtenPaths.add(target);
				writtenPaths.add(dir);
				readPaths.delete(target);
				readPaths.delete(dir);
				metadataChangedPaths.delete(target);
				metadataChangedPaths.delete(dir);
			}
		} else if (
			ok &&
			targetStarted &&
			!record.broker &&
			(isOpen(record.name) || isExec(record.name))
		) {
			for (const target of record.paths ?? []) {
				if (!writtenPaths.has(target)) readPaths.add(target);
			}
		}
		// `exec_projection_unproven` marks rewritten AT_EXECFN on execve; all writes remain fully traced.
		unsafe ||=
			!!record.unsupported ||
			(!!record.incomplete && record.incomplete !== "exec_projection_unproven") ||
			(ok && (fileIoctl(record) || unsafeCalls.has(record.name)));
		if (record.name === "image" && !record.broker) targetStarted = true;
		if (targetStarted && !record.broker && !(record.result !== undefined && [-512, -513, -514, -516].includes(record.result))) {
			if (record.incomplete) blockingTaints.add("trace_incomplete");
			if (
				record.unsupported ||
				(unmodeled.has(record.name) && !(record.name === "io_uring_setup" && record.result === -1)) ||
				fileIoctl(record) ||
				(ok && unsafeCalls.has(record.name))
			)
				blockingTaints.add("unsupported_syscall");
			if (ipcCalls.has(record.name)) blockingTaints.add("ipc");
			if (
				(record.name === "socket" && record.args[0] !== 1n) ||
				(record.name === "connect" && record.addressFamily !== undefined && record.addressFamily !== 1)
			)
				blockingTaints.add("network");
			if (ok && isStat(record.name) && record.stat && record.paths?.length === 1) {
				const target = record.paths[0]!;
				if (!writtenPaths.has(target)) {
					const follow = record.name !== "lstat" && !(Number(record.args[record.name === "statx" ? 2 : 3] ?? 0n) & 0x100);
					const statKey = `${target}\0${follow ? "1" : "0"}\0${record.stat.fields?.join(",") ?? ""}`;
					const prev = liveStats.get(statKey);
					if (
						prev !== undefined &&
						prev.digest !== record.stat.digest &&
						!isSelfRelatimeAdvance(prev, record.stat, readPaths.has(target))
					)
						metadataChangedPaths.add(target);
					liveStats.set(statKey, record.stat);
				}
			}
		}
	}
	async function advance() {
		if (closed) throw new Error("execution trace closed");
		let fresh: BinaryRecord[];
		if (Array.isArray(source.journal)) {
			const native = source as ReturnType<typeof executionRecords>;
			native.read();
			fresh = native.journal.slice(offset);
			offset = native.journal.length;
		} else {
			const parent = await (source as TraceTail).read();
			fresh = [];
			for (const [pid, start] of positions) {
				const items = parent.journal(pid)?.slice(start) ?? [];
				positions.set(pid, start + items.length);
				for (const record of items) {
					fresh.push(record);
					if (record.child && !positions.has(record.child)) positions.set(record.child, 0);
				}
			}
			fresh.sort((a, b) => a.start - b.start);
		}
		const owner = options.rootPid?.();
		if (owner && !positions.has(owner)) positions.set(owner, 0);
		const ready: BinaryRecord[] = [];
		for (const record of fresh) {
			if (owner && !positions.has(record.pid)) continue;
			if (owner && record.child) positions.set(record.child, 0);
			if (options.launchPath) {
				if (
					!members.size &&
					!record.broker &&
					record.name === "image" &&
					(record.image === options.launchPath || record.beforeExec?.operands.includes(options.launchPath))
				)
					members.add(record.pid);
				if (!members.has(record.pid)) continue;
				if (record.child) members.add(record.child);
			}
			appendGrouped(files, record.pid, record);
			if (record.child) parents.set(record.child, record.pid);
			if (record.name === "image" && record.previous && record.previous !== record.pid)
				replaced.add(record.previous);
			if (!record.pending) ready.push(record);
			else pending.add(record);
		}
		for (const record of pending)
			if (!record.pending) {
				pending.delete(record);
				ready.push(record);
			}
		for (const record of ready.sort((a, b) => a.order - b.order)) consume(record);
		return tail;
	}
	const tail: TraceTail = {
		writes,
		seen,
		blockingTaints,
		metadataChangedPaths,
		readPaths,
		writtenPaths,
		get unsafe() {
			return (
				unsafe ||
				[...pending].some(
					(record) => writesFile(record) || unsafeCalls.has(record.name) || record.name === "ioctl",
				)
			);
		},
		get records() {
			return [...files].map(([pid, lines]) => ({ pid, lines }));
		},
		index: { byPid: files, parents, replaced },
		journal(pid) {
			return files.get(pid);
		},
		read() {
			return (reading ??= advance().finally(() => {
				reading = undefined;
			}));
		},
		async [Symbol.asyncDispose]() {
			closed = true;
			await reading;
		},
	};
	return tail;
}
const unsafeCalls = new Set(
	"mount umount2 move_mount pivot_root chroot setns unshare io_uring_setup io_submit setxattr lsetxattr fsetxattr removexattr lremovexattr fremovexattr".split(
		" ",
	),
);

const networkCalls = new Set(
	"socket socketpair connect bind listen shutdown accept accept4 sendto recvfrom sendmsg recvmsg sendmmsg recvmmsg getsockname getpeername getsockopt setsockopt".split(
		" ",
	),
);
const ipcCalls = new Set(
	"msgget msgsnd msgrcv msgctl semget semctl semop semtimedop shmat shmget shmdt shmctl mq_open mq_timedsend mq_timedreceive".split(
		" ",
	),
);
const confinedCalls = new Set(
	"setuid setgid setreuid setregid setgroups setresuid setresgid setfsuid setfsgid fsopen fsconfig fsmount fspick open_tree mount_setattr seccomp capget capset mount umount2 move_mount pivot_root chroot swapon swapoff reboot sethostname setdomainname kexec_load init_module finit_module delete_module unshare setns perf_event_open bpf userfaultfd keyctl add_key request_key ptrace process_vm_readv process_vm_writev open_by_handle_at name_to_handle_at quotactl acct lookup_dcookie io_setup io_submit io_uring_setup io_uring_enter io_uring_register personality".split(
		" ",
	),
);
const unmodeled = new Set(
	"fallocate splice tee fgetxattr flistxattr fremovexattr fsetxattr getxattr lgetxattr listxattr llistxattr lremovexattr lsetxattr removexattr setxattr".split(
		" ",
	),
);
const LINUX_O_CREAT = 0o100;
const LINUX_O_CREAT_EXCL = 0o300;
const LINUX_AT_REMOVEDIR = 0x200;
const EPHEMERAL_ESCAPE_CALLS = new Set([
	"rename", "renameat", "renameat2", "link", "linkat", "symlink", "symlinkat", "mknod", "mknodat", "mount", "umount2", "move_mount",
]);
function isIgnoredDeviceTarget(target: string, stableDevices: readonly string[]): boolean {
	return stableDevices.includes(target) || /^\/(?:dev\/fd|proc\/(?:self|thread-self|\d+)\/fd)\/\d+$/.test(target);
}
/**
 * Prove whether every non-device write in an execution subtree only touched paths that were
 * exclusively created, never escaped via rename/link, never touched outside the subtree, and
 * removed before exit. Caller must still confirm returned top-level paths are ENOENT on disk.
 */
export function findEphemeralSubtreeWrites(
	snap: TraceTail,
	stableDevices: readonly string[],
	execution?: { readonly pid: number; readonly start: number },
): Set<string> | undefined {
	const byPid = snap.index?.byPid;
	if (!byPid) return undefined;
	const selected = new Map<number, number>();
	const ordered: BinaryRecord[] = [];
	if (execution) {
		if (!byPid.has(execution.pid)) return undefined;
		selected.set(execution.pid, execution.start);
		for (const [pid, start] of selected) {
			for (const record of byPid.get(pid)?.slice(start) ?? []) {
				if (record.child && !selected.has(record.child)) selected.set(record.child, 0);
				if (!record.broker) ordered.push(record);
			}
		}
	} else {
		for (const [pid, lines] of byPid) {
			selected.set(pid, 0);
			for (const record of lines) if (!record.broker) ordered.push(record);
		}
	}
	ordered.sort((a, b) => a.order - b.order);
	const writtenPaths = new Set<string>();
	for (const record of ordered) {
		const ok = record.result !== undefined && record.result >= 0;
		if (!ok || !writesFile(record)) continue;
		if (!record.paths?.length) {
			if (!endpoint(record.anchors[0])) return undefined;
			continue;
		}
		for (const target of record.paths) {
			if (!isIgnoredDeviceTarget(target, stableDevices)) writtenPaths.add(target);
		}
	}
	if (!writtenPaths.size) return writtenPaths;
	if (execution) {
		for (const [pid, lines] of byPid) {
			const cutoff = selected.get(pid);
			const end = cutoff === undefined ? lines.length : cutoff;
			for (let i = 0; i < end; i++) {
				for (const target of lines[i]!.paths ?? []) {
					if (writtenPaths.has(target)) return undefined;
				}
			}
		}
	}
	const states = new Map<string, "absent" | "file" | "dir">();
	const completed = new Set<string>();
	for (const record of ordered) {
		if (record.incomplete || record.unsupported || record.pending) {
			if (!record.paths?.length || record.paths.some((p) => writtenPaths.has(p))) return undefined;
			continue;
		}
		if (!record.paths?.length) continue;
		const ok = record.result !== undefined && record.result >= 0;
		const { name, args } = record;
		for (const target of record.paths) {
			if (!writtenPaths.has(target)) continue;
			if (EPHEMERAL_ESCAPE_CALLS.has(name)) return undefined;
			const state = states.get(target) ?? "absent";
			if (!ok) {
				if (state === "absent" && record.result !== -2 && record.result !== -20) return undefined;
				continue;
			}
			const openFlags = name === "open" ? Number(args[1] ?? 0n) : name === "openat" ? Number(args[2] ?? 0n) : 0;
			const parentOwnedDir = states.get(path.posix.dirname(target)) === "dir";
			const isExclFileCreate =
				((name === "open" || name === "openat") &&
					((openFlags & LINUX_O_CREAT_EXCL) === LINUX_O_CREAT_EXCL ||
						(parentOwnedDir && (openFlags & LINUX_O_CREAT) !== 0))) ||
				(parentOwnedDir && name === "creat");
			const isDirCreate = name === "mkdir" || name === "mkdirat";
			const isFileRemove =
				name === "unlink" || (name === "unlinkat" && (Number(args[2] ?? 0n) & LINUX_AT_REMOVEDIR) === 0);
			const isDirRemove =
				name === "rmdir" || (name === "unlinkat" && (Number(args[2] ?? 0n) & LINUX_AT_REMOVEDIR) !== 0);
			if (state === "absent") {
				if (isExclFileCreate) states.set(target, "file");
				else if (isDirCreate) states.set(target, "dir");
				else return undefined;
			} else if (state === "file") {
				if (isFileRemove) {
					states.set(target, "absent");
					completed.add(target);
				} else if (isExclFileCreate || isDirCreate || isDirRemove) return undefined;
			} else {
				if (isDirRemove) {
					states.set(target, "absent");
					completed.add(target);
				} else if (isExclFileCreate || isDirCreate || isFileRemove) return undefined;
			}
		}
	}
	for (const target of writtenPaths) {
		if (states.get(target) !== "absent" || !completed.has(target)) return undefined;
	}
	return writtenPaths;
}
export async function observeExecution(
	source: TraceTail,
	executable: string,
	cwd: string,
	options: ExecutionObservationOptions = {},
): Promise<ExecutionObservation> {
	const snap = await source.read();
	let byPid: ReadonlyMap<number, readonly BinaryRecord[]>;
	let parents: ReadonlyMap<number, number>;
	let replaced: ReadonlySet<number>;
	if (snap.index) {
		({ byPid, parents, replaced } = snap.index);
	} else {
		const builtParents = new Map<number, number>();
		const builtReplaced = new Set<number>();
		byPid = new Map(snap.records.map((file) => [file.pid, file.lines]));
		for (const file of snap.records)
			for (const record of file.lines) {
				if (record.child) builtParents.set(record.child, file.pid);
				if (record.name === "image" && record.previous && record.previous !== record.pid)
					builtReplaced.add(record.previous);
			}
		parents = builtParents;
		replaced = builtReplaced;
	}
	const target = options.launchPath ?? path.posix.resolve(cwd, executable);
	let root = options.execution;
	if (!root) {
		const candidates: { pid: number; start: number; depth: number }[] = [];
		for (const [pid, lines] of byPid) {
			const start = lines.findIndex(
				(record) =>
					record.name === "image" &&
					!record.broker &&
					(record.paths?.includes(target) || record.image === target),
			);
			if (start < 0) continue;
			let parent = pid;
			const visited = new Set<number>();
			while (parents.has(parent) && !visited.has(parent)) {
				visited.add(parent);
				parent = parents.get(parent)!;
			}
			candidates.push({ pid, start, depth: visited.size });
		}
		candidates.sort((a, b) => a.depth - b.depth);
		if (candidates[0]?.depth !== candidates[1]?.depth) root = candidates[0];
	}
	if (!root || !byPid.has(root.pid))
		return {
			complete: false,
			paths: [],
			taints: ["trace_incomplete"],
			tracedProcesses: 0,
			incompleteReasons: [root ? "execution_trace_missing" : "target_exec_not_found"],
		};
	const selected = new Map([[root.pid, root.start]]);
	const incomplete = new Set<string>(options.previewBytes === undefined ? [] : ["preview_only"]);
	const ordered: BinaryRecord[] = [];
	for (const [pid, start] of selected) {
		const lines = byPid.get(pid);
		if (!replaced.has(pid) && !lines?.some((line) => line.name === "terminated"))
			incomplete.add("process_exit_unproven:" + pid);
		for (const record of lines?.slice(start) ?? []) {
			if (record.child && !selected.has(record.child)) selected.set(record.child, 0);
			ordered.push(record);
		}
	}
	if (selected.size > 1) ordered.sort((a, b) => a.order - b.order);
	const taints = new Set<ProvenanceTaint>(["clock", "random"]);
	const diagnostics = new Set<string>();
	let truncated = false;
	const unsupported = (name: string) => {
		taints.add("unsupported_syscall");
		if (diagnostics.size < speculativeConfig().processReuse.diagnosticSyscalls)
			diagnostics.add(name.slice(0, speculativeConfig().processReuse.syscallNameCharacters));
		else if (!diagnostics.has(name)) truncated = true;
	};
	const roots = (options.guardFilesystemSemanticsWithin ?? []).map((name) => path.posix.resolve(name));
	const relative = (name: string) => {
		const root = roots.find((root) => containsLogicalPath(root, name));
		return root === undefined ? undefined : path.posix.relative(root, name);
	};
	const written = new Set<string>();
	const external = new Set<string>();
	const sinks = new Map<string, BigIntStats | undefined>();
	const mapped = new Map<string, DependencyRole>();
	const failures = new Map<string, "ENOENT" | "ENOTDIR" | undefined>();
	const listed = new Set<string>();
	const changed = new Set<string>();
	const metadata = new Map<
		string,
		Extract<ObservedProcessPath, { role: "metadata" }> & Pick<StatObservation, "atimeNs" | "nonAtimeDigest">
	>();
	const locks = new Map<string, boolean>();
	const privateChannels = new Set<string>();
	const opened = new Map<string, string | undefined>();
	const openedPaths = new Set<string>();
	const output: { fd: 1 | 2; data: Buffer }[] = [];
	let outputBytes = 0;
	let lastOutputEnd = -Infinity;
	let streamMetadataObserved = false;
	const ephemeral = options.ephemeralPaths;
	const add = (name: string, role: DependencyRole, failure?: "ENOENT" | "ENOTDIR") => {
		if (mapped.get(name) !== "executable") mapped.set(name, role);
		failures.set(name, failures.has(name) && failures.get(name) !== failure ? undefined : failure);
	};
	const mutation = (name: string) => {
		if (ephemeral?.has(name)) return;
		const local = relative(name);
		if (local !== undefined) written.add(local);
		else external.add(name);
	};
	const controls = new Set([options.controlledSocket, options.dispatcherSocket].filter(Boolean));
	let controlledSocketUsed = false;
	const streamFlags = new Map(options.outputEndpoints?.map((name, i) => [name, options.outputFlags?.[i]]));
	for (const record of ordered) {
		const { name, args, pid, result, anchors } = record;
		const ok = result !== undefined && result >= 0;
		if (record.unsupported) {
			if (!record.unsupported.name) incomplete.add("unresolved_syscall_reference");
			unsupported(record.unsupported.name ?? "unresolved_syscall_reference");
			continue;
		}
		const emptyPathStat =
			(name === "statx" || name === "newfstatat") &&
			result === 0 &&
			record.pathErrors === 1 &&
			!record.operands[0] &&
			((args[name === "statx" ? 2 : 3] ?? 0n) & 0x1000n) !== 0n &&
			Boolean(record.descriptorPath) &&
			Boolean(record.anchors[0]) &&
			record.resolved.length === 0;
		if (record.pathErrors && !emptyPathStat && (!record.virtual || record.layout & 0xf00))
			incomplete.add("unreadable_path:" + name);
		if (record.incomplete || (record.pending && !record.exec)) {
			incomplete.add(record.incomplete ?? "unfinished:" + name);
			continue;
		}
		if (result !== undefined && [-512, -513, -514, -516].includes(result)) continue;
		if (record.exec || name === "forked" || name === "terminated") continue;
		if (name === "image") {
			if (record !== byPid.get(root.pid)?.[root.start] || !options.launchPath) {
				for (const file of record.paths ?? []) add(file, "executable");
			}
			continue;
		}
		const fd = Number(BigInt.asIntN(32, args[0] ?? 0n));
		const file = anchors[0];
		// A broker can confirm an earlier open after a live reader has consumed the fd use.
		const writes = writesFile(record);
		const bound =
			writes && !isOpen(name) && !record.operands.some(Boolean) && opened.get(objectKey(file) ?? "");
		const paths = record.paths?.length || !bound ? record.paths : [bound];
		if (ok && (writes || (name === "descriptor_write" && paths?.length))) {
			if (!paths?.length && !endpoint(file)) {
				taints.add("untracked_fd");
				incomplete.add("unresolved_fd_write");
			}
			for (const target of paths ?? []) {
				const sink = isOpen(name) ? record.file : ["descriptor_write", "write", "writev"].includes(name) ? file : undefined;
				const minor = discardDevices.get(target);
				if (sink && (sink.mode & 0xf000) === 0x2000 && minor !== undefined &&
					speculativeConfig().processReuse.stableDevices.includes(target)) {
					if (!sinks.has(target)) sinks.set(target, await lstat(target, { bigint: true }).catch(() => undefined));
					const stat = sinks.get(target);
					if (stat?.isCharacterDevice() && stat.rdev === linuxDevice(1n, minor) && sameKernelFile(sink, stat)) continue;
				}
				// Reopening /dev/fd/N or /proc/*/fd/N writes to the referenced kernel object (e.g. a jobserver pipe), not a host path.
				if (sink && /^\/(?:dev\/fd|proc\/(?:self|thread-self|\d+)\/fd)\/\d+$/.test(target)) {
					const kind = sink.mode & 0xf000;
					if (kind === 0x1000 || kind === 0xc000) {
						const ep = endpoint(sink);
						if (!ep || (!privateChannels.has(ep) && !(options.outputEndpoints?.includes(ep) ?? false)))
							taints.add(kind === 0xc000 ? "network" : "ipc");
						continue;
					}
					if (kind === 0x2000) {
						let matchedDiscard = false;
						for (const [devPath, devMinor] of discardDevices) {
							if (!speculativeConfig().processReuse.stableDevices.includes(devPath)) continue;
							if (!sinks.has(devPath)) sinks.set(devPath, await lstat(devPath, { bigint: true }).catch(() => undefined));
							const stat = sinks.get(devPath);
							if (stat?.isCharacterDevice() && stat.rdev === linuxDevice(1n, devMinor) && sameKernelFile(sink, stat)) {
								matchedDiscard = true;
								break;
							}
						}
						if (matchedDiscard) continue;
					}
				}
				mutation(target);
			}
		}
		const channel = endpoint(file) ?? (isStat(name) ? record.descriptorPath : undefined);
		const destination = channel ? (options.outputEndpoints?.indexOf(channel) ?? -1) : -1;
		if (name === "descriptor_read" || name === "descriptor_write") {
			if (name === "descriptor_read" && (destination >= 0 || (!options.outputEndpoints && (fd === 1 || fd === 2))))
				streamMetadataObserved = true;
			if (channel && !privateChannels.has(channel) && destination < 0 && fd > 2) {
				taints.add((file!.mode & 0xf000) === 0xc000 ? "network" : "ipc");
			} else if (file && (file.mode & 0xf000) === 0x8000 && !opened.has(objectKey(file)!)) {
				taints.add("untracked_fd");
			}
			continue;
		}
		const socketQuery = ["getsockname", "getpeername", "getsockopt"].includes(name);
		if (
			(destination >= 0 || (!options.outputEndpoints && (fd === 1 || fd === 2))) &&
			(isStat(name) || ["ioctl", "fcntl", "lseek", "setsockopt", "fadvise64", "fsync", "fdatasync"].includes(name) || socketQuery)
		)
			streamMetadataObserved = true;
		if (isOpen(name) && ok) {
			const key = objectKey(record.file);
			if (key) opened.set(key, paths?.[0]);
			for (const target of paths ?? []) openedPaths.add(target);
		}
		if (isExec(name) && ok) for (const target of paths ?? []) openedPaths.add(target);
		if ((name === "pipe" || name === "pipe2" || name === "socketpair") && ok)
			for (const file of [record.file, record.second]) {
				const key = endpoint(file);
				if (key) privateChannels.add(key);
			}
		if (name === "connect" && record.addressFamily === 1 && record.socket?.startsWith("/")) {
			if (options.controlledSocket && record.socket === options.controlledSocket) controlledSocketUsed = true;
			if (ok && controls.has(record.socket) && channel) {
				privateChannels.add(channel);
				continue;
			}
			if (result === -2 || result === -111 || result === -13) {
				add(record.socket, "input", result === -2 ? "ENOENT" : undefined);
				continue;
			}
		}
		if (
			networkCalls.has(name) &&
			!((name === "socket" || name === "socketpair") && args[0] === 1n) &&
			!(socketQuery && (destination >= 0 || (result === -88 && file))) &&
			!(
				channel &&
				privateChannels.has(channel) &&
				!["connect", "bind", "listen", "accept", "accept4", "sendmmsg"].includes(name) &&
				(name !== "sendto" || (args[4] === 0n && args[5] === 0n)) &&
				(name !== "sendmsg" || args[5] === 0n)
			)
		)
			taints.add("network");
		if (ipcCalls.has(name)) taints.add("ipc");
		if (["kill", "tkill", "tgkill", "pidfd_send_signal"].includes(name)) {
			taints.add("pid_observation");
			if (name === "pidfd_send_signal" || !selected.has(Number(BigInt.asIntN(32, args[0]!))))
				taints.add("ipc");
		}
		if ((name === "clone" || name === "clone3") && (args[0] ?? 0n) & 0x7e020080n)
			taints.add("confinement_observation");
		if (["getpid", "getppid", "gettid", "getpgrp", "getsid", "getpgid", "pidfd_open", "pidfd_getfd"].includes(name))
			taints.add("pid_observation");
		if (name === "wait4" && ok && result > 0) {
			taints.add("pid_observation");
			if (!selected.has(result)) taints.add("ipc");
		}
		if (
			name === "uname" &&
			ok &&
			(!options.platformFingerprint || record.utsFingerprint !== options.platformFingerprint)
		)
			unsupported(name);
		// The same live memory, load and CPU counters are exposed through procfs and sysfs.
		const schedRead =
			name === "sched_getaffinity" || name === "sched_getparam" || name === "sched_getscheduler";
		if (name === "sysinfo" || name === "getrusage" || schedRead) taints.add("clock");
		if (schedRead && args[0] !== 0n) {
			taints.add("pid_observation");
			if (!selected.has(Number(BigInt.asIntN(32, args[0]!)))) taints.add("ipc");
		}
		if ((name === "sched_getscheduler" || name === "sched_getparam") && ok) {
			const target = args[0] === 0n ? pid : Number(BigInt.asIntN(32, args[0]!));
			const sched = options.scheduling;
			const expected = sched ? (target === root.pid ? sched : forkedProcessScheduling(sched)) : undefined;
			const schedProven =
				expected !== undefined &&
				selected.has(target) &&
				(sched!.policy & ~0x40000000) !== 6 &&
				!(sched!.resetOnFork === "unprobed" && target !== root.pid);
			if (
				!schedProven ||
				(name === "sched_getscheduler"
					? result !== expected.policy
					: record.lock === undefined || record.lock < 0 || record.lock !== expected.priority)
			)
				unsupported(name);
		}
		if (
			(name === "fadvise64" || name === "fsync" || name === "fdatasync") &&
			!opened.has(objectKey(file) ?? "") &&
			!(channel && (fd <= 2 || privateChannels.has(channel)))
		)
			taints.add("untracked_fd");
		if (record.capabilityTarget && record.capabilityTarget !== pid) taints.add("pid_observation");
		if (name === "io_uring_setup" && result === -1) continue;
		if (
			!(name === "capget" && record.lock === 0 && ok) &&
			(confinedCalls.has(name) ||
				result === -1 ||
				result === -13 ||
				(name === "prctl" && ![15n, 16n, 0x53564d41n].includes(args[0]!)) ||
				((name === "prlimit64" || name === "getrlimit") && args[name === "prlimit64" ? 1 : 0] === 4n && ok))
		)
			taints.add("confinement_observation");
		if (unmodeled.has(name) || fileIoctl(record)) unsupported(name);
		if (
			roots.length &&
			[-18, -95, -38].includes(result ?? 0) &&
			paths?.some((x) => relative(x) !== undefined)
		) {
			unsupported(name);
			incomplete.add("filesystem_semantics:" + name + ":" + pid);
		}
		if (
			options.captureOutput &&
			destination >= 0 &&
			ok &&
			result > 0 &&
			["write", "writev", "sendto", "sendmsg", "sendfile", "splice", "vmsplice"].includes(name)
		) {
			if (record.start < lastOutputEnd) incomplete.add("concurrent_output_order_unproven");
			lastOutputEnd = Math.max(lastOutputEnd, record.order);
			const chunks = record.output ?? [];
			const bytes = chunks.reduce((sum, b) => sum + b.length, 0);
			if (bytes !== result || (outputBytes += bytes) > speculativeConfig().processReuse.traceOutputBytes)
				incomplete.add("output_bytes_unproven");
			else
				output.push({
					fd: destination === 0 ? 1 : 2,
					data: chunks.length === 1 ? chunks[0]! : Buffer.concat(chunks),
				});
		}
		const cmd = Number(args[1] ?? 0n);
		const lockCommand = name === "fcntl" && [5, 6, 7, 36, 37, 38].includes(cmd);
		if (lockCommand || name === "flock") {
			const query = lockCommand && (cmd === 5 || cmd === 36);
			const release = name === "flock" ? !!(cmd & 8) : !query && record.lock === 2;
			if (!release && ((name === "flock" && cmd & 4) || (lockCommand && cmd !== 7 && cmd !== 38))) {
				const target = paths?.[0];
				if (ok && target && (!query || record.lock === 2))
					locks.set(target, !!locks.get(target) || (name === "flock" ? !!(cmd & 2) : record.lock !== 0));
				else taints.add("ipc");
			}
		}
		if (destination >= 0 && channel && ok && name === "ioctl" && cmd === 0x5421)
			streamFlags.set(channel, record.statusFlags);
		if (name === "fcntl" && !lockCommand && ![0, 1, 2, 1030].includes(cmd)) {
			const known =
				opened.has(objectKey(file) ?? "") ||
				fd <= 2 ||
				destination >= 0 ||
				(channel && privateChannels.has(channel));
			if (![3, 4].includes(cmd) || !known) unsupported(name);
			if (destination >= 0 && channel && ok) {
				const flags = streamFlags.get(channel);
				if (cmd === 3 && flags !== undefined && (flags & OUTPUT_STATUS_FLAG_MASK) !== (result & OUTPUT_STATUS_FLAG_MASK))
					incomplete.add("output_status_changed_outside_execution");
				if (cmd === 4) streamFlags.set(channel, record.statusFlags);
			}
		}
		if (name === "getdents" || name === "getdents64") {
			if (ok && paths?.length) {
				if (!ephemeral?.has(paths[0]!)) {
					listed.add(paths[0]!);
					add(paths[0]!, "input");
					taints.add("descriptor_observation");
				}
			} else if (ok) {
				unsupported(name);
				incomplete.add("unmodeled_metadata:" + name + ":" + pid);
			}
			continue;
		}
		if (options.fileEvidence?.(record)) continue;
		if (isStat(name) && ok) {
			if (
				record.nullDevice ||
				(!paths?.length && file && (file.mode & 0xf000) !== 0x8000 && (file.mode & 0xf000) !== 0x4000)
			) {
				taints.add("descriptor_observation");
				continue;
			}
			if (!record.stat || !paths?.length) {
				unsupported(name);
				incomplete.add("unparsed_metadata:" + name + ":" + pid);
				continue;
			}
			const followSymlinks = name !== "lstat" && !(Number(args[name === "statx" ? 2 : 3] ?? 0n) & 0x100);
			for (const path of paths) {
				if (ephemeral?.has(path)) continue;
				const key = [path, followSymlinks, record.stat.fields?.join(",")].join("\0");
				const afterWrite = external.has(path) || written.has(relative(path) ?? "\0");
				const before = metadata.get(key);
				if (afterWrite && before) continue;
				const alreadyNonAtime =
					before !== undefined &&
					before.nonAtimeDigest !== undefined &&
					before.digest === before.nonAtimeDigest;
				const sameMetadata =
					before !== undefined &&
					(alreadyNonAtime
						? record.stat.nonAtimeDigest === before.nonAtimeDigest &&
							(record.stat.atimeNs === undefined ||
								before.atimeNs === undefined ||
								record.stat.atimeNs >= before.atimeNs)
						: before.digest === record.stat.digest);
				if (before && !sameMetadata) {
					if (isSelfRelatimeAdvance(before, record.stat, openedPaths.has(path))) {
						taints.add("clock");
						const nonAtimeFields = (before.fields ?? FILESYSTEM_OBSERVATION_FIELDS).filter((f) => f !== "atimeNs");
						metadata.set(key, {
							path,
							role: "metadata",
							followSymlinks,
							digest: before.nonAtimeDigest!,
							fields: nonAtimeFields,
							atimeNs: record.stat.atimeNs,
							nonAtimeDigest: before.nonAtimeDigest,
							...(afterWrite ? { afterWrite: true } : {}),
						});
						continue;
					}
					changed.add(path);
				}
				if (alreadyNonAtime && sameMetadata) {
					metadata.set(key, { ...before, atimeNs: record.stat.atimeNs ?? before.atimeNs });
					continue;
				}
				metadata.set(key, {
					path,
					role: "metadata",
					followSymlinks,
					...record.stat,
					...(afterWrite ? { afterWrite: true } : {}),
				});
			}
			continue;
		}
		if (record.operands.length && !paths) incomplete.add("unresolved_pathname:" + name + ":" + pid);
		const failure =
			paths?.length === 1 && !writesFile(record)
				? result === -2
					? "ENOENT"
					: result === -20
						? "ENOTDIR"
						: undefined
				: undefined;
		if (name === "fcntl" || name === "flock" || name === "fsync" || name === "fdatasync" || name === "statfs" || name === "fstatfs") continue;
		for (const file of paths ?? []) {
			if (ephemeral?.has(file)) continue;
			add(file, isExec(name) ? "executable" : "input", failure);
			if (
				(result === -39 || result === -17) &&
				["rmdir", "unlinkat", "rename", "renameat", "renameat2"].includes(name)
			)
				listed.add(file);
		}
	}
	let outputStatusFlags: readonly [number, number] | undefined;
	if (options.outputFlags && options.outputEndpoints?.length === 2) {
		const finalFlags: number[] = [];
		for (const name of options.outputEndpoints) {
			const flags = streamFlags.get(name);
			if (flags === undefined) {
				incomplete.add("output_status_changed_during_execution");
				break;
			}
			finalFlags.push(flags & OUTPUT_STATUS_FLAG_MASK);
		}
		if (
			finalFlags.length === 2 &&
			(finalFlags[0] !== (options.outputFlags[0] & OUTPUT_STATUS_FLAG_MASK) ||
				finalFlags[1] !== (options.outputFlags[1] & OUTPUT_STATUS_FLAG_MASK))
		)
			outputStatusFlags = [finalFlags[0]!, finalFlags[1]!];
	}
	for (const pid of selected.keys())
		for (const item of options.brokeredWrites?.(pid) ?? []) {
			if (path.posix.isAbsolute(item)) external.add(item);
			else written.add(item);
		}
	if (ephemeral?.size) {
		for (const target of ephemeral) {
			if (!ephemeral.has(path.posix.dirname(target))) add(target, "input", "ENOENT");
		}
	}
	const touched = new Set(
		[
			...external,
			...(ephemeral ?? []),
			...[...written].flatMap((name) => roots.map((root) => path.posix.join(root, name))),
		].flatMap((name) => [name, path.posix.dirname(name)]),
	);
	const metadataChanges = [...changed].filter((name) => !touched.has(name)).sort();
	if (incomplete.size) taints.add("trace_incomplete");
	return {
		complete: !incomplete.size,
		paths: [
			...[...mapped].map(([name, role]) => ({
				path: name,
				role: sharedObjectRole(name, role),
				...(listed.has(name) ? { listed: true as const } : {}),
				...(failures.get(name) ? { lookupFailure: failures.get(name)! } : {}),
			})),
			...[...metadata.values()].map(({ atimeNs: _a, nonAtimeDigest: _n, ...entry }) => entry),
		].sort((a, b) => a.path.localeCompare(b.path)),
		taints: [...taints].sort(),
		pids: [...selected.keys()],
		tracedProcesses: selected.size,
		incompleteReasons: [...incomplete].sort(),
		streamMetadataObserved,
		...(outputStatusFlags ? { outputStatusFlags } : {}),
		...(controlledSocketUsed ? { controlledSocketUsed: true } : {}),
		...(options.captureOutput ? { output } : {}),
		...(diagnostics.size ? { unsupportedSyscalls: [...diagnostics].sort() } : {}),
		...(truncated ? { unsupportedSyscallsTruncated: true } : {}),
		...(metadataChanges.length ? { metadataChanges } : {}),
		written: [...written].sort(),
		external: [...external].sort(),
		locks: [...locks].map(([path, exclusive]) => ({ path, exclusive })),
	};
}

/** Whether writes reached `targets` within [since, until], or held one open to write by `until`. An unresolvable write counts. */
export function writesWithin(
	writes: readonly TracedWrite[],
	targets: ReadonlySet<string>,
	since: number,
	until: number,
): boolean {
	return writes.some(
		({ paths, at, opened }) =>
			at <= until && (opened || at >= since) && (!paths || paths.some((target) => targets.has(target))),
	);
}
function sharedObjectRole(observedPath: string, role: DependencyRole): DependencyRole {
	return role === "input" && /(?:^|\/)lib[^/]*\.so(?:\.|$)/.test(observedPath) ? "shared_object" : role;
}
