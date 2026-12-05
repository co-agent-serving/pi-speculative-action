import { appendFile, mkdir, readFile, symlink, unlink, writeFile } from "node:fs/promises";
import path from "node:path";
import { afterEach, expect, onTestFinished, test, vi } from "vitest";
import { resolveSpeculativeConfig, withSpeculativeConfig } from "../src/config-schema.ts";
import { sha256Digest } from "../src/process-reuse.ts";
import {
	cachedCapture,
	captureFileDigest,
	captureStableFile,
	hashExecutableFile,
	settledFilesystemStat,
} from "../src/filesystem-evidence.ts";
import * as observer from "../src/execution-observer.ts";
import os from "node:os";
import { loadOutputEvents } from "../src/linux-process-effects.ts";
import { systemHost } from "./agent-system-fixture.ts";
import { createLinuxProcessBenchmark, textOutput } from "./linux-process-fixture.ts";
import { executionRecords, observeExecution, traceTail, writesWithin, type ExecutionObservation } from "../src/execution-observer.ts";
import { disposable, gated } from "./async.ts";
import { temporaryDirectories } from "./filesystem.ts";
import { effectCommitFailure } from "../src/execution-world.ts";
import {
	ProcessHandoffOwnership,
	ProcessHandoffRegistry,
	ProcessReusePlanner,
	captureAbsenceDependency,
	captureFileDependency,
	validateDynamicDependencyCertificate,
	ProvenanceCertificateStore,
	digestObject,
	processWeakKey,
	sealProcessCertificate,
	type ProcessResultRecord,
} from "../src/process-reuse.ts";
import { forkedProcessScheduling } from "../src/process-context.mjs";
import { PROCESS_CERTIFICATE } from "./process-fixture.ts";

const directories = temporaryDirectories("pi-reuse-system-");
const contract = { sink: "buffered" as const, orderedJournal: true, transactionalEffects: true };
afterEach(async () => {
	vi.restoreAllMocks();
	await directories.dispose();
});

test("only complete exit outcomes can be published and recovered from the process store", async () => {
	await using store = disposable(new ProvenanceCertificateStore(await directories.create()));
	const planner = new ProcessReusePlanner({ store });
	const publish = async (exit: unknown) => planner.publishCompleted(sealProcessCertificate({
		...PROCESS_CERTIFICATE, result: { ...PROCESS_CERTIFICATE.result, exit } as ProcessResultRecord,
	}));
	const request = { weakKey: PROCESS_CERTIFICATE.weakKey, executablePath: PROCESS_CERTIFICATE.prototype.executablePath,
		contract };
	for (const exit of [
		{ kind: "code", code: -1 },
		{ kind: "code", code: 256 },
		{ kind: "signal", signal: 0, coreDumped: false },
		{ kind: "signal", signal: 65, coreDumped: false },
		{ kind: "signal", signal: 9 },
		{ kind: "unknown", code: 0 },
	])
		await expect(publish(exit)).rejects.toThrow("invalid process exit outcome");
	expect(await planner.plan(request)).toMatchObject({ kind: "miss" });
	expect((await store.stats()).certificates).toBe(0);
	for (const exit of [{ kind: "code", code: 255 }, { kind: "signal", signal: 64, coreDumped: true }]) {
		expect(await publish(exit)).toBe(true);
		const plan = await planner.plan(request);
		try {
			expect(plan).toMatchObject({ kind: "completed_replay", certificate: { result: { exit } } });
		} finally {
			if (plan.kind === "completed_replay") await plan.artifacts.dispose();
		}
		await store.clear();
	}
});

function executionTrace() {
	const frames: Buffer[] = [];
	const native = executionRecords(() => frames.splice(0), "/private");
	const tail = traceTail(native, "/work");
	onTestFinished(() => tail[Symbol.asyncDispose]());
	let id = 0;
	let stamp = 0;
	const frame = (kind: number, key: number, data: Buffer, pid = 101) => {
		const record = Buffer.alloc((48 + data.length + 7) & ~7);
		record.writeBigUInt64LE(1n);
		record.writeBigUInt64LE(BigInt(pid), 8);
		record.writeBigUInt64LE(BigInt(++stamp) * 1000n, 16);
		record.writeBigUInt64LE(BigInt(key), 24);
		record.writeBigUInt64LE(BigInt(kind), 32);
		record.writeUInt32LE(data.length, 40);
		data.copy(record, 48);
		frames.push(record);
	};
	const begin = (
		nr: number,
		layout: number,
		args: number[],
		paths: string[],
		anchor: number | { inode: number; mode: number } = 0,
		pid = 101,
	) => {
		const key = ++id;
		const data = Buffer.alloc(104);
		data.writeUInt32LE(nr);
		data.writeUInt32LE(layout, 4);
		args.forEach((arg, i) => data.writeBigInt64LE(BigInt(arg), 8 + 8 * i));
		if (anchor) {
			const { inode, mode } = typeof anchor === "number" ? { inode: anchor, mode: 0xc000 } : anchor;
			data.writeBigUInt64LE(BigInt(inode), 56);
			data.writeUInt16LE(mode, 68);
		}
		frame(16, key, data, pid);
		paths.forEach((path, index) => frame(17 + index, key, Buffer.from(path + "\0"), pid));
		return key;
	};
	const finish = (key: number, result: number, pid = 101, inode = 0, mode = 0, lock = 0) => {
		const data = Buffer.alloc(64);
		data.writeBigInt64LE(BigInt(result));
		data.writeBigUInt64LE(BigInt(inode), 8);
		data.writeUInt16LE(mode, 20);
		data.writeInt32LE(lock, 56);
		frame(20, key, data, pid);
	};
	const image = (name: string, pid = 101) => {
		const head = Buffer.alloc(32);
		head.writeUInt32LE(pid, 24);
		frame(14, ++id, Buffer.concat([head, Buffer.from(name + "\0")]), pid);
	};
	const exit = (pid = 101) => frame(15, ++id, Buffer.alloc(4), pid);
	return { frame, frames, source: native, tail, begin, finish, image, exit };
}

/** Feed additional fault evidence into the native Actor, preserving its entire observed execution. */
async function verifyActorDenial(fault: ExecutionObservation, reason: string) {
	if (process.platform !== "linux") return;
	await using fixture = disposable(await createLinuxProcessBenchmark("pi-wire-refusal-", "in_memory", {}, os.homedir()));
	await using host = disposable(systemHost(fixture.workspace, [fixture.tool], {
		executionWorlds: [fixture.world],
		config: { processReuse: { replayAcceptedTaints: ["clock", "random", "pid_observation", "descriptor_observation"] } },
		resolveInvocation: (_tool, input) => fixture.invocation(input as Record<string, unknown>),
	}, { enabled: false, prepareObservedOperations: false }));
	const observe = observer.observeExecution;
	const injected = vi.spyOn(observer, "observeExecution").mockImplementation(async (...args) => {
		const native = await observe(...args);
		return {
			...native, complete: native.complete && fault.complete,
			incompleteReasons: [...native.incompleteReasons, ...fault.incompleteReasons],
			taints: [...native.taints, ...fault.taints], paths: [...native.paths, ...fault.paths],
			written: [...native.written ?? [], ...fault.written ?? []],
			metadataChanges: [...native.metadataChanges ?? [], ...fault.metadataChanges ?? []],
		};
	});
	try {
		await fixture.prepare();
		await host.start();
		for (let iteration = 0; iteration < 2; iteration++)
			expect(textOutput(await host.execute("bash", { command: "printf native" }))).toBe("native");
		expect(fixture.backend.actorMetrics()).toMatchObject({
			wholeCommandPublished: 0, wholeCommandHits: 0, lastError: expect.stringContaining(reason),
		});
	} finally {
		injected.mockRestore();
	}
}
/** External read-only worker fixture. Its only filesystem input is its installed image. */
async function consumeObservedProcess(image: string, observed: ExecutionObservation) {
	expect(observed.paths).toEqual([{ path: image, role: "executable" }]);
	for (const effects of [observed.written, observed.external, observed.locks, observed.metadataChanges])
		expect(effects ?? []).toHaveLength(0);
	const root = await directories.create();
	const executable = path.join(root, "program");
	await writeFile(executable, "wire fixture");
	const { dependency } = await captureFileDependency(executable, image, "executable");
	await using store = disposable(new ProvenanceCertificateStore(path.join(root, "receipts")));
	const planner = new ProcessReusePlanner({ store });
	const journal = await Promise.all((observed.output ?? []).map(async ({ fd, data }, sequence) => ({
		kind: "output" as const, sequence, fd, data: await store.artifacts.put(data),
	})));
	const prototype = { ...PROCESS_CERTIFICATE.prototype, executablePath: image, executableDigest: dependency.contentDigest };
	const certificate = sealProcessCertificate({
		...PROCESS_CERTIFICATE, prototype, dependencyCertificate: {
			complete: observed.complete, dependencies: [dependency], taints: observed.taints,
		},
		result: { ...PROCESS_CERTIFICATE.result, streamMetadataObserved: observed.streamMetadataObserved, journal },
	});
	const accepted = ["clock", "random"] as const;
	return await withSpeculativeConfig(resolveSpeculativeConfig({ processReuse: { replayAcceptedTaints: [...accepted] } }), async () => {
		const published = await planner.publishCompleted(certificate, accepted);
		const plan = await planner.plan({
			weakKey: certificate.weakKey, executablePath: image,
			contract,
			validation: { acceptedTaints: [...accepted], resolvePath: name => name === image ? executable : undefined },
		});
		if (plan.kind !== "completed_replay") return { published, served: false };
		await using artifacts = disposable(plan.artifacts);
		return { published, served: true, output: loadOutputEvents(artifacts, plan.certificate.result.journal) };
	});
}
test("attributes domain-interned syscalls to each image that uses them", async () => {
	const { tail, frame, image, exit } = executionTrace();
	image("/tools/launcher");
	const number = Buffer.alloc(8);
	for (const nr of [10, 329, 70000]) {
		number.writeBigUInt64LE(BigInt(nr));
		frame(26, nr, number);
	}
	image("/tools/child", 102);
	await using child = traceTail(tail, "/work", { execution: { pid: 102, start: 0 } });
	expect((await child.read()).unsafe).toBe(false);
	for (const id of [10, 70000, 70001]) frame(27, id, Buffer.alloc(0), 102);
	number.writeBigUInt64LE(70001n);
	frame(26, 70001, number);
	exit(102);
	expect((await child.read()).unsafe).toBe(true);
	const result = await observeExecution(child, "/tools/child", "/work");
	expect(result.complete, result.incompleteReasons.join(",")).toBe(true);
	expect(result.taints).toContain("unsupported_syscall");
	expect(result.unsupportedSyscalls).toEqual(["mprotect", "syscall_70000", "syscall_70001"]);
	expect(await consumeObservedProcess("/tools/child", result)).toEqual({ published: false, served: false });
});

test("matches the observed uname bytes against the replay platform", async () => {
	const { tail, frame, image, begin, exit } = executionTrace();
	image("/tools/shell");
	const uts = Buffer.alloc(390);
	uts.write("Linux");
	const returned = Buffer.alloc(32 + uts.length);
	returned.writeBigUInt64LE(63n);
	returned.writeUInt32LE(uts.length, 24);
	uts.copy(returned, 32);
	frame(6, begin(63, 1, [0], []), returned);
	exit();
	const observe = (platformFingerprint: string) =>
		observeExecution(tail, "/tools/shell", "/work", { platformFingerprint });
	const exact = await observe(sha256Digest(uts));
	expect(exact.taints).not.toContain("unsupported_syscall");
	expect(await consumeObservedProcess("/tools/shell", exact)).toMatchObject({ published: true, served: true });
	uts[65] = 1;
	const different = await observe(sha256Digest(uts));
	expect(different.unsupportedSyscalls).toEqual(["uname"]);
	expect(await consumeObservedProcess("/tools/shell", different)).toEqual({ published: false, served: false });
});

test.for([false, true])("resolves fd writes when the broker confirms the open later (read early=%s)", { timeout: 60000 }, async (early) => {
	const { tail, frame, image, begin, finish, exit } = executionTrace();
	image("/tools/writer");
	const opening = begin(257, 0x1021, [-100, 0, 0], ["marker"]);
	const request = Buffer.alloc(80);
	request.writeUInt32LE(101, 8);
	request.writeInt32LE(257, 16);
	frame(0, opening, request);
	finish(opening, 7, 101, 71, 0x8000);
	await tail.read();
	const use = Buffer.alloc(32);
	use.writeBigUInt64LE(71n);
	use.writeUInt16LE(0x8000, 12);
	use.writeUInt32LE(7, 24);
	use.writeUInt32LE(1, 28);
	frame(24, 100, use);
	if (early) await tail.read();
	const reply = Buffer.alloc(24);
	reply.writeBigInt64LE(7n, 8);
	frame(4, opening, reply);
	exit();
	const observation = await observeExecution(tail, "/tools/writer", "/work", {
		guardFilesystemSemanticsWithin: ["/work"],
	});
	expect(observation.complete, observation.incompleteReasons.join(",")).toBe(true);
	expect(observation.written).toEqual(["marker"]);
	expect(observation.taints).not.toContain("untracked_fd");
	await verifyActorDenial(observation, "unsealed_writes");
});

test.for([
	[77, "ftruncate"], [91, "fchmod"], [93, "fchown"], [280, "utimensat"], [9, "mmap"],
] as const)("requires a resolved path for a successful inherited fd mutation (%s)", { timeout: 60000 }, async ([nr]) => {
	const { tail, image, begin, finish, exit } = executionTrace();
	image("/tools/writer");
	const layout = nr === 9 ? 0x5001 : nr === 280 ? 0x1021 : 0x1001;
	const args = nr === 9 ? [0, 4096, 2, 1, 7, 0] : [7, 0, 0, 0];
	const operands = nr === 280 ? [""] : [];
	const inherited = { mode: 0x8000, inode: 71 };
	finish(begin(nr, layout, args, operands, inherited), -9);
	finish(begin(nr, layout, args, operands, { mode: 0x1000, inode: 72 }), 0);
	finish(begin(257, 0x1021, [-100, 0, 0], ["known"]), 8, 101, 73, 0x8000);
	finish(begin(nr, layout, args, operands, { mode: 0x8000, inode: 73 }), 0);
	const options = { guardFilesystemSemanticsWithin: ["/work"] };
	const before = await observeExecution(tail, "/tools/writer", "/work", options);
	expect(before.incompleteReasons).not.toContain("unresolved_fd_write");
	expect(before.taints).not.toContain("untracked_fd");
	expect(before.written).toEqual(["known"]);
	finish(begin(nr, layout, args, operands, inherited), 0);
	exit();
	const after = await observeExecution(tail, "/tools/writer", "/work", options);
	expect(after.complete).toBe(false);
	expect(after.taints).toContain("untracked_fd");
	expect(after.incompleteReasons).toEqual(["unresolved_fd_write"]);
	await verifyActorDenial(after, "unresolved_fd_write");
});

test.for([undefined, "/tmp/other/socket", "/tmp/pi-step-test/socket"])(
	"only the authenticated subcompute endpoint bypasses socket taint (%s)",
	async (controlledSocket) => {
		const { frame, tail, begin, finish, image, exit } = executionTrace();
		image("/tools/client");
		finish(begin(41, 1, [1, 1], []), 3);
		const connect = begin(42, 0x1001, [3], [], 31);
		frame(22, connect, Buffer.concat([Buffer.from([1, 0]), Buffer.from("/tmp/pi-step-test/socket\0")]));
		finish(connect, 0);
		finish(begin(1, 0x1001, [3], [], 31), 7);
		finish(begin(0, 0x1001, [3], [], 31), 5);
		exit();
		const observation = await observeExecution(tail, "/tools/client", "/work", { controlledSocket });
		const authenticated = controlledSocket === "/tmp/pi-step-test/socket";
		expect(observation.taints.includes("network")).toBe(!authenticated);
		expect(await consumeObservedProcess("/tools/client", observation)).toMatchObject({ published: authenticated, served: authenticated });
		if (authenticated) {
			expect(observation.complete, observation.incompleteReasons.join(",")).toBe(true);
			expect(observation.paths.some((input) => input.path.includes("pi-step-test"))).toBe(false);
		}
	},
);

test("distinguishes adding a sibling from removing and restoring a pathname binding", async () => {
	const { tail, begin, finish, image, frame, exit } = executionTrace();
	finish(begin(257, 0x1021, [-100, 0, 0], ["input"]), 3);
	finish(begin(257, 0x1021, [-100, 0, 65], ["output"]), 4);
	expect((await tail.read()).unsafe).toBe(false);
	expect(writesWithin(tail.writes, new Set(["/work/input"]), 0, Infinity)).toBe(false);
	expect(writesWithin(tail.writes, new Set(["/work/output"]), 0, Infinity)).toBe(true);
	finish(begin(82, 0x211, [], ["/work", "/held"]), -13);
	expect((await tail.read()).unsafe).toBe(false);
	finish(begin(82, 0x211, [], ["/work", "/held"]), 0);
	finish(begin(82, 0x211, [], ["/held", "/work"]), 0);
	expect((await tail.read()).writes).toHaveLength(3);
	expect(writesWithin(tail.writes, new Set(["/work"]), 0, Infinity)).toBe(true);

	image("/tools/parent");
	image("/tools/child", 102);
	await using child = traceTail(tail, "/work", { execution: { pid: 102, start: 1 } });
	finish(begin(257, 0x1021, [-100, 0, 65], ["foreign"]), 5);
	const data = Buffer.alloc(70_000, "x");
	const writing = begin(1, 0x1001, [1, 0, data.length], [], 21, 102);
	expect((await child.read()).unsafe).toBe(true);
	for (let offset = 0; offset < data.length; offset += 4096)
		frame(21, writing, data.subarray(offset, offset + 4096), 102);
	finish(writing, data.length, 102);
	finish(begin(257, 0x1021, [-100, 0, 65], ["owned"], 0, 102), 5, 102);
	exit(102);
	const observation = await observeExecution(child, "/tools/child", "/work", {
		execution: { pid: 102, start: 0 },
		captureOutput: true,
		outputEndpoints: ["socket:[21]", "socket:[23]"],
		guardFilesystemSemanticsWithin: ["/work"],
	});
	expect(observation.complete, observation.incompleteReasons.join(",")).toBe(true);
	expect(observation.output).toEqual([{ fd: 1, data }]);
	expect(observation.written).toEqual(["owned"]);
	expect((await child.read()).unsafe).toBe(false);
	expect(writesWithin(child.writes, new Set(["/work/foreign"]), 0, Infinity)).toBe(false);
	await verifyActorDenial(observation, "unsealed_writes");
}, 60000);

test.each([
	{ reason: "unmodeled_metadata:getdents64:101" },
	{ reason: "unparsed_metadata:stat:101" },
	{ reason: "metadata_changed:/work/input", metadata: { mask: 512, offset: 40 } },
	{ reason: "metadata_changed:/work/accessed", metadata: { mask: 32, offset: 64 } },
])(
	"retains incomplete traces and metadata conflicts for transaction qualification ($reason)",
	async ({ reason, metadata }) => {
		const { tail, frame, image, begin, finish, exit } = executionTrace();
		image("/tools/worker");
		for (const result of [-512, -2]) finish(begin(262, 0x1021, [-100, 0, 0, 0], ["/tools/missing"]), result);
		if (metadata) {
			for (const value of [1, 2]) {
				const key = begin(332, 0x1021, [-100, 0, 0, metadata.mask], ["/work/alias"]);
				const request = Buffer.alloc(80);
				request.writeUInt32LE(101, 8);
				request.writeInt32LE(332, 16);
				frame(0, key, request);
				frame(1, key, Buffer.from(reason.slice("metadata_changed:".length)));
				frame(4, key, Buffer.alloc(24));
				const returned = Buffer.alloc(288);
				returned.writeBigUInt64LE(332n);
				returned.writeUInt32LE(256, 24);
				returned.writeUInt32LE(metadata.mask, 32);
				returned.writeBigUInt64LE(BigInt(value), 32 + metadata.offset);
				frame(6, key, returned);
			}
		} else if (reason.includes("getdents64")) {
			finish(begin(217, 0x1001, [3], []), 0);
		} else {
			finish(begin(4, 0x11, [], ["/work/input"]), 0);
		}
		exit();
		const observed = await observeExecution(tail, "/tools/worker", "/work");
		expect(observed.paths).toContainEqual({ path: "/tools/missing", role: "input", lookupFailure: "ENOENT" });
		if (metadata) {
			expect(observed.metadataChanges).toEqual([reason.slice("metadata_changed:".length)]);
			expect(observed.complete).toBe(true);
		} else {
			expect(observed.incompleteReasons).toContain(reason);
			expect(observed.complete).toBe(false);
			expect(observed.taints).toContain("trace_incomplete");
		}
		await verifyActorDenial(observed, metadata ? "metadata_changed" : reason);
	},
	60000,
);

test("keeps lookup errno, cwd and the forked child's exit proof in one journal", async () => {
	const { frame, tail, begin, finish, image, exit } = executionTrace();
	image("/tools/walk");
	finish(begin(80, 0x11, [], ["/work/inside"]), 0);
	finish(begin(257, 0x1021, [-100], ["subdirectory"]), 3, 101, 41, 0x4000);
	const fork = Buffer.alloc(16);
	fork.writeUInt32LE(102);
	fork.writeUInt32LE(102, 4);
	frame(13, 41, fork);
	finish(begin(262, 0x1021, [3, 0, 0, 0], ["regular/missing"], { inode: 41, mode: 0x4000 }, 102), -20, 102);
	finish(begin(262, 0x1021, [-100, 0, 0, 0], ["absent"], 0, 102), -2, 102);
	exit();
	const pending = await observeExecution(tail, "/tools/walk", "/work");
	expect(pending.incompleteReasons).toContain("process_exit_unproven:102");
	exit(102);
	const complete = await observeExecution(tail, "/tools/walk", "/work");
	expect(complete.complete).toBe(true);
	expect(complete.paths).toEqual(
		expect.arrayContaining([
			{ path: "/work/inside/subdirectory/regular/missing", role: "input", lookupFailure: "ENOTDIR" },
			{ path: "/work/inside/absent", role: "input", lookupFailure: "ENOENT" },
		]),
	);
	const root = await directories.create();
	const resolve = (name: string) => path.join(root, name.slice(1));
	const regular = "/work/inside/subdirectory/regular";
	await mkdir(path.dirname(resolve(regular)), { recursive: true });
	await writeFile(resolve(regular), "blocks traversal");
	const negative = complete.paths.filter(input => input.role !== "metadata" && input.lookupFailure);
	const absent = negative.find(input => input.path.endsWith("/absent"))!;
	const absentProof = await captureAbsenceDependency(resolve(absent.path), absent.path, false);
	if (!absentProof) throw new Error("expected a missing file");
	const blocked = negative.find(input => input.path.endsWith("/regular/missing"))!;
	const blocker = path.posix.dirname(blocked.path);
	const { dependency: blockerProof } = await captureFileDependency(resolve(blocker), blocker, "input");
	const validateReceipts = () => validateDynamicDependencyCertificate({
		complete: true, dependencies: [absentProof, blockerProof], taints: [],
	}, { resolvePath: resolve });
	expect((await validateReceipts()).status).toBe("valid");
	await writeFile(resolve(absent.path), "now present");
	expect(await validateReceipts()).toMatchObject({ status: "stale", changed: [absent.path] });
	await unlink(resolve(absent.path));
	await unlink(resolve(blocker));
	await mkdir(resolve(blocker));
	await writeFile(resolve(blocked.path), "now reachable");
	expect((await validateReceipts()).status).not.toBe("valid");
	await verifyActorDenial(pending, "process_exit_unproven:102");
}, 60000);

test("marks a successful unmodeled file ioctl as unsupported even when it returns a value", async () => {
	const { tail, begin, finish, image, exit } = executionTrace();
	image("/tools/device");
	finish(begin(16, 0x1001, [3, 0x1234], [], { inode: 51, mode: 0x8000 }), 1);
	exit();
	const observation = await observeExecution(tail, "/tools/device", "/work");
	expect(observation.taints).toContain("unsupported_syscall");
	expect(observation.unsupportedSyscalls).toEqual(["ioctl"]);
	expect(await consumeObservedProcess("/tools/device", observation)).toEqual({ published: false, served: false });
	expect((await tail.read()).unsafe).toBe(true);
});

test("uses the kernel order and returned length for writes through output aliases", async () => {
	const { frame, tail, begin, finish, image, exit } = executionTrace();
	image("/tools/emit");
	for (const [socket, fd, bytes] of [
		[21, 7, "one"],
		[23, 2, "two"],
		[21, 1, "three"],
	] as const) {
		const key = begin(20, 0x1001, [fd], [], socket);
		frame(21, key, Buffer.from(bytes));
		finish(key, bytes.length);
	}
	exit();
	const result = await observeExecution(tail, "/tools/emit", "/work", {
		captureOutput: true,
		outputEndpoints: ["socket:[21]", "socket:[23]"],
	});
	expect(result.complete).toBe(true);
	const delivered = await consumeObservedProcess("/tools/emit", result);
	expect(delivered).toMatchObject({ published: true, served: true });
	expect(delivered.output?.map(({ fd, data }) => [fd, data.toString()])).toEqual([
		[1, "one"],
		[2, "two"],
		[1, "three"],
	]);
});

test.for(["quota", "orphan", "truncated"])("consumes a fragmented exit then rejects all observations after %s", async (fault) => {
	const { image, exit, frame, frames, source, tail } = executionTrace();
	image("/child");
	exit();
	const packet = frames.pop()!;
	frames.push(packet.subarray(0, 9), packet.subarray(9, 49), packet.subarray(49));
	await withSpeculativeConfig(resolveSpeculativeConfig({ processReuse: { maxTraceRecords: fault === "quota" ? 2 : 4 } }), async () => {
		const observe = () => observeExecution(tail, "/child", "/work");
		const whole = await observe();
		expect(whole).toMatchObject({ complete: true, tracedProcesses: 1 });
		expect(await consumeObservedProcess("/child", whole)).toMatchObject({ published: true, served: true });
		if (fault === "quota") exit();
		else {
			frame(20, 9, Buffer.alloc(0));
			if (fault === "truncated") frames.push(frames.pop()!.subarray(0, 47));
		}
		const diagnostic = fault === "quota" ? "execution_record_limit"
			: fault === "orphan" ? "no matching entry" : "truncated execution record";
		const consume = async () => consumeObservedProcess("/child", await observe());
		await expect(consume()).rejects.toThrow(diagnostic);
		expect(source.journal).toHaveLength(0);
		expect(() => source.inputs).toThrow(diagnostic);
		await expect(consume()).rejects.toThrow(diagnostic);
	});
});

test("keeps file admission and change detection after a digest is cached", async () => {
	const input = path.join(await directories.create(), "input");
	await writeFile(input, "original");
	const bytes = await captureStableFile(input, 1024, true, { digest: false });
	expect(bytes.content?.toString()).toBe("original");
	expect(cachedCapture(bytes.stat, input)).toBeUndefined();
	await expect.poll(() => settledFilesystemStat(bytes.stat, Date.now(), input), { timeout: 10000 }).toBe(true);
	const captured = await captureStableFile(input, 1024);
	expect(await captureFileDigest(input)).toMatchObject({
		hash: captured.hash,
		shared: true,
	});
	if (process.platform === "linux") {
		const alias = `${input}-alias`;
		await symlink(input, alias);
		await expect(captureFileDigest(alias)).rejects.toThrow("not_regular_file");
		expect(await hashExecutableFile(alias)).toBe(`sha256:${captured.hash}`);
	}
	await writeFile(input, "modified");
	expect((await captureFileDigest(input)).hash).toBe(sha256Digest("modified").slice("sha256:".length));
	await expect(captureFileDigest(input, 7)).rejects.toThrow("file_too_large");
	await expect(captureFileDigest(input, 1024, AbortSignal.abort(new Error("cancelled")))).rejects.toThrow(
		"cancelled",
	);
});

async function publishOutput(
	store: ProvenanceCertificateStore, registry: ProcessHandoffRegistry, text: string,
) {
	const data = await store.artifacts.put(text);
	const certificate = sealProcessCertificate({
		...PROCESS_CERTIFICATE,
		prototype: { ...PROCESS_CERTIFICATE.prototype, argvDigest: sha256Digest(text) },
		result: { ...PROCESS_CERTIFICATE.result, journal: [{ kind: "output", sequence: 0, fd: 1, data }] },
	});
	const scope = { sessionID: "s1", turnID: "t1" };
	const key = certificate.weakKey;
	const work = await registry.acquire({
		key, scope, lookup: async () => undefined,
		producer: { executablePath: certificate.prototype.executablePath, ownership: new ProcessHandoffOwnership() },
	});
	if (work.kind !== "work") throw new Error("expected a new producer");
	expect(await registry.publish(key, work.work, certificate)).toBe(true);
	const planner = new ProcessReusePlanner({ store });
	return async (onValidate?: () => Promise<void>) => {
		const hit = await registry.acquire({
			key, scope, join: false,
			lookup: async (candidates, _excluded, artifacts) => {
				if (!candidates?.length) return;
				await onValidate?.();
				const plan = await planner.plan({
					weakKey: key, executablePath: certificate.prototype.executablePath,
					contract,
					live: { certificate: candidates, acceptedTaints: [], artifacts },
				});
				if (plan.kind === "completed_replay") return plan;
			},
		});
		if (hit.kind !== "hit" || !hit.producer) throw new Error("expected a validated live handoff");
		const event = hit.plan.certificate.result.journal[0];
		if (event?.kind !== "output") throw new Error("expected a buffered output");
		return { owner: hit.producer.ownership, output: hit.plan.artifacts.read(event.data), settle: hit.settle };
	};
}

test("shared child claims hold a replayed whole output until exactly one sink commit succeeds", async () => {
	await using store = disposable(new ProvenanceCertificateStore(await directories.create()));
	await using registry = disposable(new ProcessHandoffRegistry(store, 1024 * 1024));
	const sink = path.join(await directories.create(), "stdout");
	await writeFile(sink, "");
	const consume = await publishOutput(store, registry, "42");
	const { owner, output, settle } = await consume();
	const first = owner.claimChild()!;
	const second = owner.claimChild()!;
	first(false);
	first(true);
	await expect(owner.commit(async () => 0)).rejects.toThrow("already claimed");
	second(false);
	await expect(
		owner.commit(async () => {
			throw effectCommitFailure(new Error("stale"), "recoverable");
		}),
	).rejects.toThrow();
	expect(await readFile(sink, "utf8")).toBe("");
	const result = Promise.withResolvers<void>();
	const apply = async () => {
		await result.promise;
		await appendFile(sink, output);
		return Number(output.toString());
	};
	const runs = [owner.commit(apply), owner.commit(apply)];
	expect(owner.claimChild()).toBeUndefined();
	expect(owner.pendingWhole).toBeDefined();
	result.resolve();
	expect(await Promise.all(runs)).toEqual([42, 42]);
	expect(await readFile(sink, "utf8")).toBe("42");
	expect(owner.pendingWhole).toBeUndefined();
	expect(owner.wholeClaimed).toBe(true);
	settle?.(true);
	const partial = await (await publishOutput(store, registry, "partial"))();
	partial.owner.claimChild()!(true);
	await expect(partial.owner.commit(apply)).rejects.toThrow("partially consumed");
	expect(await readFile(sink, "utf8")).toBe("42");
	partial.settle?.(false);
});

test("a consumer with the inherited scheduling context finds its producer's persisted stdout", async () => {
	await using store = disposable(new ProvenanceCertificateStore(await directories.create()));
	const planner = new ProcessReusePlanner({ store });
	const base = { cpus: "0", memoryNodes: "0" };
	for (const policy of [0x40000003, 0x40000000, 0x40000001, 0x40000002]) {
		const parent = { ...base, policy, priority: policy & 3 ? 10 : 0, nice: -5 };
		const prototype = { ...PROCESS_CERTIFICATE.prototype, argvDigest: sha256Digest(String(policy)),
			processContextDigest: digestObject(forkedProcessScheduling(parent)) };
		const data = await store.artifacts.put(String(policy));
		await planner.publishCompleted(sealProcessCertificate({ ...PROCESS_CERTIFICATE, prototype,
			result: { ...PROCESS_CERTIFICATE.result, journal: [{ sequence: 0, kind: "output", fd: 1, data }] } }));
		const effective = { ...base, policy: policy === 0x40000003 ? 3 : 0, priority: 0, nice: 0 };
		const consume = (state: typeof parent) => planner.plan({
			weakKey: processWeakKey({ ...prototype, processContextDigest: digestObject(state) }),
			executablePath: prototype.executablePath, contract,
		});
		expect(await consume(parent)).toMatchObject({ kind: "miss" });
		const plan = await consume(effective);
		if (plan.kind !== "completed_replay") throw new Error("inherited scheduling context did not match");
		await using artifacts = disposable(plan.artifacts);
		expect(artifacts.read(data).toString()).toBe(String(policy));
	}
});

test("observed scheduler requests determine which process results can be published", async () => {
	for (const [nr, targetPid, result, lock, scheduling, childPid, expected] of [
		[143, 0, 0, 0, { policy: 0, priority: 0 }, 101, ["clock", "random"]],
		[145, 0, 3, -1, { policy: 3, priority: 0 }, 101, ["clock", "random"]],
		[145, 0, 3, -1, { policy: 0, priority: 0 }, 101, ["clock", "random", "unsupported_syscall"]],
		[143, 0, 0, -1, { policy: 0, priority: 0 }, 101, ["clock", "random", "unsupported_syscall"]],
		[145, 0, 0, -1, undefined, 101, ["clock", "random", "unsupported_syscall"]],
		[145, 999, -3, -1, { policy: 0, priority: 0 }, 101, ["clock", "ipc", "pid_observation", "random"]],
		[145, 0, 3, -1, { policy: 0x40000003, priority: 0 }, 102, ["clock", "random"]],
		[145, 0, 0, -1, { policy: 0x40000003, priority: 0 }, 102, ["clock", "random", "unsupported_syscall"]],
	] as const) {
		const { frame, tail, begin, finish, image, exit } = executionTrace();
		image("/usr/bin/python3", 101);
		if (childPid !== 101) {
			const forkBody = Buffer.alloc(16);
			forkBody.writeUInt32LE(childPid, 0);
			forkBody.writeUInt32LE(childPid, 4);
			frame(13, 900, forkBody, 101);
		}
		finish(begin(nr, 0, [targetPid, 0, 0, 0, 0, 0], [], 0, childPid), result, childPid, 0, 0, lock);
		if (childPid !== 101) exit(childPid);
		exit(101);
		const observed = await observeExecution(tail, "/usr/bin/python3", "/work", { scheduling });
		expect(observed.taints).toEqual([...expected]);
		const replayable = expected.every((taint) => taint === "clock" || taint === "random");
		expect(await consumeObservedProcess("/usr/bin/python3", observed)).toMatchObject({
			published: replayable, served: replayable,
		});
	}
});

test("a consumer can deliver verified output when a competing handoff fills the cache during validation", async () => {
	await using store = disposable(new ProvenanceCertificateStore(await directories.create()));
	await using registry = disposable(new ProcessHandoffRegistry(store, 1024 * 1024));
	registry.configure(1);
	const consumeA = await publishOutput(store, registry, "first");
	const lookup = gated();
	const acquiringA = consumeA(lookup.wait);
	await lookup.entered;
	await publishOutput(store, registry, "second");
	lookup.release();
	const hitA = await acquiringA;
	expect(hitA.output.toString()).toBe("first");
	hitA.settle?.(true);
});
