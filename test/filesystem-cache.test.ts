import { statfsSync } from "node:fs";
import { lstat, mkdir, readFile, utimes, writeFile } from "node:fs/promises";
import { connect } from "node:net";
import path from "node:path";
import { createInterface } from "node:readline/promises";
import { afterEach, expect, test, vi } from "vitest";
import { disposable, onExit } from "./async.ts";
import { temporaryDirectories } from "./filesystem.ts";
import { PROCESS_CERTIFICATE } from "./process-fixture.ts";

vi.mock("node:fs", async (original) => ({
	...(await original<typeof import("node:fs")>()),
	statfsSync: vi.fn(),
}));

const directories = temporaryDirectories("pi-device-evidence-");
afterEach(async () => {
	vi.restoreAllMocks();
	await directories.dispose();
});

const devices = [
	["ext4", 0xef53n, 100], ["XFS", 0x58465342n, 100], ["Btrfs", 0x9123683en, 100],
	["F2FS", 0xf2f52010n, 100], ["NFS", 0x6969n, 2000], ["two devices", 0xef53n, 100],
] as const;

test.for(devices)("persistent replay respects the %s device quiet window", async ([name, type, quietMs], { skip }) => {
	const mixed = name === "two devices";
	skip(mixed && process.platform !== "linux");
	vi.resetModules();
	const { ProcessReusePlanner, ProvenanceCertificateStore, sealProcessCertificate, sha256Digest } = await import("../src/process-reuse.ts");
	const files = [path.join(await directories.create(), "input")];
	if (mixed) files.push(path.join(await directories.create("/dev/shm"), "remote"));
	await Promise.all(files.map(file => writeFile(file, "left")));
	const stats = await Promise.all(files.map(file => lstat(file, { bigint: true })));
	expect(new Set(stats.map(stat => stat.dev)).size).toBe(files.length);
	const query = vi.mocked(statfsSync).mockClear().mockImplementation(file => ({
		type: file === files[0] ? type : 0x6969n,
	}) as ReturnType<typeof statfsSync>);
	const latest = Math.max(...stats.flatMap(stat => [stat.mtimeNs, stat.ctimeNs]).map(stamp => Number((stamp + 999999n) / 1000000n)));
	const clock = vi.spyOn(Date, "now");
	await using store = disposable(new ProvenanceCertificateStore(await directories.create()));
	const planner = new ProcessReusePlanner({ store });
	const certificate = sealProcessCertificate({
		...PROCESS_CERTIFICATE, dependencyCertificate: { complete: true, taints: [], dependencies: files.map(file => ({
			kind: "file", role: "input", path: `/workspace/${path.basename(file)}`, contentDigest: sha256Digest("left"),
		})) },
	});
	const lookup = () => planner.plan({
		validation: { resolvePath: name => files.find(file => path.basename(file) === path.posix.basename(name)) },
		weakKey: certificate.weakKey,
		executablePath: certificate.prototype.executablePath,
		contract: { sink: "buffered", orderedJournal: true, transactionalEffects: true },
	});
	expect(await planner.publishCompleted(certificate)).toBe(true);
	const samples = mixed ? [[500, 8], [500, 4], [500, 4]] as const
		: [[quietMs - 1, 4], [quietMs - 1, 4], [quietMs, 4], [quietMs, 0], [quietMs, 0]] as const;
	for (const [elapsed, bytesRead] of samples) {
		clock.mockReturnValue(latest + elapsed);
		const plan = await lookup();
		if (plan.kind !== "completed_replay") throw new Error("lost unchanged file");
		await using _artifacts = disposable(plan.artifacts);
		expect(plan).toMatchObject({ source: "l2", lookup: { bytesRead } });
	}
	expect(query.mock.calls.map(([file]) => file).sort()).toEqual([...files].sort());
	await writeFile(files[0]!, "edit");
	expect(await lookup()).toMatchObject({ kind: "miss", reasons: ["dependency_changed"] });
});

test.for(["mtime", "ctime"] as const)("subcompute enumerates a directory until its latest %s settles", async (latest) => {
	vi.resetModules();
	vi.mocked(statfsSync).mockReturnValue({ type: 0xef53n } as ReturnType<typeof statfsSync>);
	const evidence = await import("../src/filesystem-evidence.ts");
	const { SubcomputeService } = await import("../src/subcompute.ts");
	const { ProvenanceCertificateStore } = await import("../src/reuse-store.ts");
	const root = await directories.create();
	const directory = path.join(root, "includes");
	await mkdir(directory);
	await writeFile(path.join(directory, "one"), "1");
	await utimes(directory, 0, latest === "mtime" ? Date.now() / 1000 + 100 : 0);
	const stat = await lstat(directory, { bigint: true });
	expect(stat.mtimeNs > stat.ctimeNs).toBe(latest === "mtime");
	const stamp = latest === "mtime" ? stat.mtimeNs : stat.ctimeNs;
	const boundary = Number((stamp + 999999n) / 1000000n) + 100;
	await using store = disposable(new ProvenanceCertificateStore(await directories.create()));
	await using service = disposable(new SubcomputeService(root, store, () => 1 << 20));
	const environment = await service.environment();
	const socket = connect(environment.PI_SUBCOMPUTE_SOCKET!);
	const reader = createInterface({ input: socket });
	await using _socket = onExit(async () => { reader.close(); socket.destroy(); });
	const lines = reader[Symbol.asyncIterator]();
	const receive = async () => JSON.parse((await lines.next()).value!);
	const send = (request: unknown) => socket.write(JSON.stringify(request) + "\n");
	const clock = vi.spyOn(Date, "now").mockReturnValue(boundary - 1);
	const scans = vi.spyOn(evidence, "captureFilesystemDirectory");
	const observations = () => scans.mock.calls.filter(([file]) => file === directory).length;
	let key = 0;
	const list = async () => {
		const prior = observations();
		send({ op: "compute", context: environment.PI_SUBCOMPUTE_CONTEXT, namespace: "headers", key: ++key,
			inputResources: [{ path: "includes", scope: "names" }] });
		const reply = await receive();
		expect(reply).toMatchObject({ state: "miss", inputResources: [{ path: directory, names: ["one"] }] });
		send({ op: "publish", token: reply.token, durationMs: 1, value: { encoding: "json", value: reply.inputResources[0].names } });
		const receipt = await receive();
		expect(receipt, JSON.stringify(receipt)).toMatchObject({ state: "published" });
		return observations() - prior;
	};
	expect(await list()).toBeGreaterThan(0);
	expect(await list()).toBeGreaterThan(0);
	clock.mockReturnValue(boundary);
	expect(await list()).toBeGreaterThan(0);
	expect(await list()).toBe(0);
});

test("WorkspaceSandboxService reuses settled baseline files and re-reads unsettled or modified files", async () => {
	vi.resetModules();
	vi.mocked(statfsSync).mockReturnValue({ type: 0xef53n } as ReturnType<typeof statfsSync>);
	const evidence = await import("../src/filesystem-evidence.ts");
	const { WorkspaceSandboxService } = await import("../src/workspace-sandbox.ts");
	const root = await directories.create();
	const file = path.join(root, "alpha.txt");
	await writeFile(file, "v1-data");
	const stat = await lstat(file, { bigint: true });
	const latest = Math.max(Number((stat.mtimeNs + 999999n) / 1000000n), Number((stat.ctimeNs + 999999n) / 1000000n));
	const boundary = latest + 100;
	const clock = vi.spyOn(Date, "now").mockReturnValue(boundary - 1);
	const reads = vi.spyOn(evidence, "captureStableFile");
	const countFileReads = () => reads.mock.calls.filter(([target]) => path.resolve(target) === path.resolve(file)).length;

	await using service = disposable(new WorkspaceSandboxService());
	// Before the quiet window, capture must not populate or trust the settled baseline cache.
	await service.withWorkspace(root, async (ws) => {
		expect(await readFile(path.join(ws.sandboxRoot, "alpha.txt"), "utf8")).toBe("v1-data");
	});
	expect(countFileReads()).toBe(1);
	await service.withWorkspace(root, async (ws) => {
		expect(await readFile(path.join(ws.sandboxRoot, "alpha.txt"), "utf8")).toBe("v1-data");
	});
	expect(countFileReads()).toBe(2);

	// Once settled, one capture populates the cache and subsequent workspaces skip disk reads.
	clock.mockReturnValue(boundary);
	await service.withWorkspace(root, async (ws) => {
		expect(await readFile(path.join(ws.sandboxRoot, "alpha.txt"), "utf8")).toBe("v1-data");
	});
	expect(countFileReads()).toBe(3);
	await service.withWorkspace(root, async (ws) => {
		expect(await readFile(path.join(ws.sandboxRoot, "alpha.txt"), "utf8")).toBe("v1-data");
	});
	expect(countFileReads()).toBe(3);

	// Modifying the file invalidates the cached identity immediately.
	await writeFile(file, "v2-data");
	await service.withWorkspace(root, async (ws) => {
		expect(await readFile(path.join(ws.sandboxRoot, "alpha.txt"), "utf8")).toBe("v2-data");
	});
	expect(countFileReads()).toBe(4);
});
