import { disposable } from "./async.ts";
import { execFileSync, spawn } from "node:child_process";
import fs from "node:fs";
import { once } from "node:events";
import { json } from "node:stream/consumers";
import { lutimes, mkdir, mkdtemp, open, readFile, readdir, realpath, rm, stat, symlink, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { ResourceInputSession } from "../src/resource-version.ts";
import { settledFilesystemStat } from "../src/filesystem-evidence.ts";
import { WorkspaceStructureCapture } from "../src/workspace-sandbox.ts";
import { readContent } from "../src/content-chunks.ts";
import { fileURLToPath } from "node:url";
import { executionDomainCollector, resolveLinuxExecHelper } from "../src/linux-held-exec.ts";
import * as observer from "../src/execution-observer.ts";
import { executionRecords, observeExecution, traceTail } from "../src/execution-observer.ts";
import { createReadTool } from "@earendil-works/pi-coding-agent";
import { createResourceSnapshotExecutionWorld } from "../src/agent-execution-world.ts";
import { PI_ACTION_SEMANTICS } from "../src/action-semantics.ts";
import { afterEach, expect, test, vi } from "vitest";
import * as processContext from "../src/process-context.mjs";

afterEach(() => vi.restoreAllMocks());
import { resolveSpeculativeConfig, withSpeculativeConfig } from "../src/index.ts";
import { LinuxProcessReuseBackend } from "../src/linux-process-backend.ts";
import { createLinuxProcessExecutionWorld } from "../src/linux-process-world.ts";
import { resolvePiToolInvocation } from "../src/pi-tool-invocation.ts";
import { systemHost } from "./agent-system-fixture.ts";
import { bindBashFixture, createLinuxProcessBenchmark, textOutput } from "./linux-process-fixture.ts";

const linux = test.skipIf(process.platform !== "linux");
const BASE_TAINTS = ["clock", "random", "pid_observation", "descriptor_observation"] as const;
const openBench = async (
	prefix: string,
	opts: Omit<NonNullable<Parameters<typeof systemHost>[2]>, "executionWorlds" | "resolveInvocation"> & {
		extraTools?: Parameters<typeof systemHost>[1];
		extraWorlds?: NonNullable<Parameters<typeof systemHost>[2]>["executionWorlds"];
		resolveInvocation?: NonNullable<Parameters<typeof systemHost>[2]>["resolveInvocation"];
	} = {},
	settings?: Parameters<typeof systemHost>[3],
) => {
	const fixture = await createLinuxProcessBenchmark(prefix, "in_memory", {}, os.homedir());
	const host = systemHost(fixture.workspace, [fixture.tool, ...(opts.extraTools ?? [])], {
		...opts,
		executionWorlds: [fixture.world, ...(opts.extraWorlds ?? [])],
		resolveInvocation: opts.resolveInvocation ?? ((_t, input) => fixture.invocation(input as Record<string, unknown>)),
	}, settings);
	return {
		fixture, host,
		run: (command: string) => host.execute("bash", { command }).then(textOutput),
		async [Symbol.asyncDispose]() { await host.dispose(); await fixture.dispose(); },
	};
};

linux.each([
	["quota", "execution_record_limit"], ["orphan", "no matching entry"], ["truncated", "truncated execution record"],
])("%s trace failure returns native Actor output without publishing partial evidence", async (fault, diagnostic) => {
	const decode = observer.executionRecords;
	if (fault !== "quota") vi.spyOn(observer, "executionRecords").mockImplementation((read, upper) => decode(function* () {
		const bytes = Buffer.concat([...read()]);
		if (!bytes.length) return;
		yield bytes;
		if (fault === "truncated") yield bytes.subarray(0, 47);
		else {
			const orphan = Buffer.from(bytes.subarray(0, 48));
			orphan.writeBigUInt64LE(0xffffffffffffffffn, 24);
			orphan.writeBigUInt64LE(20n, 32);
			orphan.fill(0, 40);
			yield orphan;
		}
	}, upper));
	await using b = await openBench("pi-actor-trace-budget-", {
		config: fault === "quota" ? { processReuse: { maxTraceRecords: 2 } } : {},
	}, { enabled: false, prepareObservedOperations: false });
	await b.fixture.write("input", "original");
	await b.fixture.prepare();
	await b.host.start();
	for (let i = 0; i < 2; i++) expect(await b.run("cat input; printf :done")).toBe("original:done");
	expect(await b.run("printf x >> marker; cat input")).toBe("original");
	expect(await readFile(path.join(b.fixture.workspace, "marker"), "utf8")).toBe("x");
	await b.fixture.backend.flushActorPublications();
	expect(b.fixture.backend.actorMetrics()).toMatchObject({
		hits: 0, wholeCommandHits: 0, published: 0, wholeCommandPublished: 0,
		lastError: expect.stringContaining(diagnostic!),
	});
});

linux("an incomplete private output tree cannot certify its child", async () => {
	const settled = Promise.withResolvers<void>();
	await using b = await openBench("pi-private-quota-", {
		onEvent(event) {
			if (event.type === "candidate" && (event.state.status === "failed" || event.state.status === "succeeded"))
				settled.resolve();
		},
	}, { prepareObservedOperations: false });
	const external = path.join(b.fixture.root, "external");
	const capture = WorkspaceStructureCapture.prototype.captureVersions;
	vi.spyOn(WorkspaceStructureCapture.prototype, "captureVersions").mockImplementation(async function (this: WorkspaceStructureCapture, ...args) {
		const result = await capture.apply(this, args);
		return result.snapshot.root.endsWith("/private/writes/upper") ? { ...result, snapshot: { ...result.snapshot, complete: false } } : result;
	});
	await mkdir(external);
	await b.fixture.compile("create-dir", { code: "#include <sys/stat.h>\nint main(int n, char **v) { return n != 2 || mkdir(v[1], 0700); }" });
	await b.fixture.prepare();
	await b.host.start();
	const command = `./create-dir '${external}/done'; :`;
	await b.host.preview("bash", { command });
	await settled.promise;
	expect(b.host.events).toContainEqual(expect.objectContaining({
		type: "candidate", state: expect.objectContaining({
			status: "failed", cause: expect.objectContaining({ detail: expect.stringContaining("external_effects:snapshot_limit") }),
		}),
	}));
	expect(await readdir(external)).toEqual([]);
	expect(b.fixture.backend.metrics().published).toBe(0);
	await b.host.execute("bash", { command });
	expect(await readdir(external)).toEqual(["done"]);
	expect(b.fixture.backend.actorMetrics().hits).toBe(0);
}, 60000);

linux("captured external input images do not trigger snapshot_limit when a speculative command also writes externally", async () => {
	const settled = Promise.withResolvers<string>();
	await using b = await openBench("pi-private-input-links-", {
		config: { processReuse: { replayAcceptedTaints: [...BASE_TAINTS] } },
		onEvent(event) {
			if (event.type === "candidate" && (event.state.status === "failed" || event.state.status === "succeeded"))
				settled.resolve(event.state.status);
		},
	}, { prepareObservedOperations: false });
	const external = path.join(b.fixture.root, "external");
	const [inputFile, outputFile] = [path.join(external, "config.txt"), path.join(external, "result.txt")];
	await mkdir(external);
	await writeFile(inputFile, "hello-external\n");
	await b.fixture.compile("copy-ext", {
		code: `#include <fcntl.h>\n#include <unistd.h>\nint main(int c, char **v) {\n  if (c != 3) return 2;\n  int i = open(v[1], O_RDONLY), o = open(v[2], O_WRONLY|O_CREAT|O_TRUNC, 0600);\n  if (i < 0 || o < 0) return 3;\n  char b[64]; ssize_t n = read(i, b, sizeof(b));\n  if (n <= 0 || write(o, b, n) != n || write(1, b, n) != n) return 4;\n  return close(i) || close(o);\n}`,
	});
	await b.fixture.prepare();
	await b.host.start();
	const command = `./copy-ext '${inputFile}' '${outputFile}'`;
	await b.host.preview("bash", { command });
	expect(await settled.promise).toBe("succeeded");
	expect(await b.run(command)).toBe("hello-external\n");
	expect(await readFile(outputFile, "utf8")).toBe("hello-external\n");
	expect(b.host.fallbacks).toEqual([]);
}, 60000);

linux.for((["none", "provenance"] as const).flatMap((actorObservationMode) => (["bytes", "metadata", "alias"] as const).map((mode) => ({ actorObservationMode, mode }))))(
	"public process replay projects stdout only when the program observes bytes ($actorObservationMode, $mode)",
	{ timeout: 60000 },
	async ({ mode, actorObservationMode }) => {
		await using b = await openBench("pi-stream-contract-", {
			config: { processReuse: { actorObservationMode, environmentMode: "allowlist", environmentKeys: ["PATH", "HOME", "LANG", "PWD", "SHELL"], replayAcceptedTaints: [...BASE_TAINTS] } },
		}, { prepareObservedOperations: false });
		await b.fixture.write("input.txt", "first\nsecond\n");
		await b.fixture.compile("emit", {
			code: `#include <fcntl.h>\n#include <unistd.h>\n#include <sys/stat.h>\n#include <string.h>\nint main(int c, char **v) {\n  if (c != 3) return 2;\n  struct stat s;\n  if (!strcmp(v[2], "metadata") && fstat(1, &s)) return 3;\n  if (!strcmp(v[2], "alias")) { int a = dup(1); if (a < 0 || fstat(a, &s)) return 4; close(a); }\n  int i = open(v[1], O_RDONLY); if (i < 0) return 5;\n  char b[256]; ssize_t n = read(i, b, sizeof(b)); close(i);\n  return (n < 0 || write(1, b, n) != n) ? 6 : 0;\n}`,
		});
		await b.fixture.prepare();
		await b.host.start();
		const command = `./emit input.txt ${mode}`;
		await b.host.preview("bash", { command });
		await b.host.ready();
		expect(await b.run(command)).toBe("first\nsecond\n");
		const before = b.fixture.backend.actorMetrics().hits;
		expect(await b.run(`${command} | head -n 1`)).toBe("first\n");
		expect(b.fixture.backend.actorMetrics().hits - before, b.fixture.backend.actorMetrics().lastError).toBe(mode === "bytes" ? 1 : 0);
		if (mode === "bytes") expect(b.host.actors.at(-1)?.computation?.reusedComputeMs).toBeGreaterThan(0);
		if (mode === "bytes" && actorObservationMode === "provenance") {
			await b.fixture.compile("silent-copy", {
				code: `#include <fcntl.h>\n#include <unistd.h>\nint main(int c, char **v) {\n  if (c != 3) return 2;\n  int i = open(v[1], O_RDONLY), o = open(v[2], O_WRONLY|O_CREAT|O_TRUNC, 0600);\n  if (i < 0 || o < 0) return 3;\n  char b[64]; ssize_t n = read(i, b, sizeof(b));\n  return (n <= 0 || write(o, b, n) != n || close(i) || close(o)) ? 4 : 0;\n}`,
			});
			await b.host.preview("bash", { command: "./silent-copy input.txt copied.txt 2>&1 | cat; printf P" });
			await b.host.ready(2);
			const beforeSilentWrite = b.fixture.backend.actorMetrics().hits;
			expect(await b.run("./silent-copy input.txt copied.txt 2>/dev/null; printf Q")).toBe("Q");
			expect(b.fixture.backend.actorMetrics().hits - beforeSilentWrite, b.fixture.backend.actorMetrics().lastError).toBe(1);
			expect(await readFile(path.join(b.fixture.workspace, "copied.txt"), "utf8")).toBe("first\nsecond\n");
		}
	},
);

test.skipIf(process.platform !== "linux")(
	"attributes unsupported calls across fork and detects inherited fd writes",
	async () => {
		const binary = await resolveLinuxExecHelper(process.env.PI_SPEC_HELD_EXEC);
		const collector = await executionDomainCollector(binary);
		const root = await mkdtemp(path.join(os.homedir(), "pi-domain-observer-"));
		const probe = path.join(root, "probe");
		try {
			execFileSync("cc", [
				"-O2",
				fileURLToPath(new URL("./execution-observer-fixture.c", import.meta.url)),
				"-o",
				probe,
			]);
			await using inherited = await open(path.join(root, "inherited"), "w+");
			await inherited.truncate(4096);
			for (const mode of ["private", "shared", "shared-pkey", "shared-futex", "remove", "unknown", "unknown", "fd"]) {
				await using domain = disposable(collector.open());
				const read = domain.trace();
				const [launch, ...args] = domain.launch([probe, mode]);
				execFileSync(launch, args, { stdio: ["ignore", "pipe", "pipe", inherited.fd] });
				const definitions: number[] = [];
				const numbers = [254, 301, 241, 244, 129, 297, 444, 70000];
				const records = executionRecords(() => {
					const bytes = Buffer.concat([...read()]);
					for (let offset = 0; offset < bytes.length; ) {
						const size = bytes.readUInt32LE(offset + 40);
						if (bytes.readBigUInt64LE(offset + 32) === 26n)
							definitions.push(Number(bytes.readBigUInt64LE(offset + 48)));
						offset += (48 + size + 7) & ~7;
					}
					return [bytes];
				});
				await using tail = traceTail(records, root);
				const observation = await observeExecution(tail, probe, root);
				expect(new Set(definitions).size).toBe(definitions.length);
				if (mode === "fd") {
					expect(observation.complete).toBe(false);
					expect(observation.taints).toContain("untracked_fd");
					expect(observation.incompleteReasons).toContain("unresolved_fd_write");
					continue;
				}
				expect(observation.complete, observation.incompleteReasons.join(",")).toBe(true);
				if (mode === "private") {
					expect(observation.taints).not.toContain("unsupported_syscall");
				} else if (mode !== "unknown") {
					expect(observation.taints).toContain("unsupported_syscall");
					const diagnostic = mode === "shared-futex" ? "futex" : mode === "remove" ? "madvise" : "mprotect";
					expect(observation.unsupportedSyscalls).toEqual([diagnostic]);
				} else {
					expect(definitions).toEqual(expect.arrayContaining(numbers));
					expect(observation.taints).toContain("unsupported_syscall");
					expect(observation.unsupportedSyscalls).toContain("syscall_70000");
					for (const pid of observation.pids!) {
						const uses = records.journal.filter((r) => r.pid === pid && r.unsupported?.name === "syscall_70000");
						expect(uses).toHaveLength(1);
					}
				}
			}
		} finally {
			await rm(root, { recursive: true, force: true });
		}
	},
);

test.skipIf(process.platform !== "linux")(
	"records ordered writes through a redirected stdout alias and bounds repeated regular reads",
	async () => {
		const binary = await resolveLinuxExecHelper(process.env.PI_SPEC_HELD_EXEC);
		const domain = (await executionDomainCollector(binary)).open();
		const root = await mkdtemp(path.join(os.tmpdir(), "pi-binary-observation-"));
		const input = path.join(root, "input");
		try {
			await writeFile(input, "data");
			await using directory = await open(root);
			const inode = (await stat(input, { bigint: true })).ino;
			const records = executionRecords(domain.trace());
			await using tail = traceTail(records, root);
			const program = [
				"import os",
				"assert 'input' in os.listdir(4)",
				"fd = os.open('input', os.O_RDONLY)",
				"for _ in range(1500):",
				"    os.read(fd, 1)",
				"    os.pread(fd, 1, 0)",
				"os.close(fd)",
				"out = os.dup(1)",
				"os.dup2(os.open('/dev/null', os.O_WRONLY), 1)",
				"os.write(out, b'one')",
				"child = os.fork()",
				"if not child:",
				"    os.write(2, b'two')",
				"    os._exit(0)",
				"os.waitpid(child, 0)",
				"os.write(out, b'three')",
			].join("\n");
			const [launch, ...args] = domain.launch(["/usr/bin/python3", "-I", "-S", "-c", program]);
			const child = spawn(binary, ["--output-channel=3", launch, ...args], {
				cwd: root,
				stdio: ["ignore", "pipe", "pipe", "pipe", directory.fd],
			});
			const completed = once(child, "close");
			child.stdout!.resume();
			child.stderr!.resume();
			const channel = child.stdio[3] as import("node:stream").Duplex;
			let header = Buffer.alloc(0);
			try {
				for await (const chunk of channel) {
					header = Buffer.concat([header, chunk]);
					if (header.length === 16) channel.end("R");
					if (header.length > 16) throw new Error("invalid output channel header");
				}
				expect((await completed)[0]).toBe(0);
			} finally {
				if (child.exitCode === null && child.signalCode === null) child.kill();
			}
			const outputEndpoints = [0, 8].map((offset) => "socket:[" + header.readBigUInt64LE(offset) + "]");
			const result = await observeExecution(tail, "/usr/bin/python3", root, {
				captureOutput: true,
				outputEndpoints: [outputEndpoints[0]!, outputEndpoints[1]!],
			});
			expect(result.complete, result.incompleteReasons.join(",")).toBe(true);
			expect(result.tracedProcesses).toBe(2);
			expect(result.paths).toContainEqual({ path: root, role: "input", listed: true });
			expect(result.output?.map(({ fd, data }) => [fd, data.toString()])).toEqual([
				[1, "one"],
				[2, "two"],
				[1, "three"],
			]);
			expect(
				records.journal.filter(
					(event) => ["descriptor_read", "pread64"].includes(event.name) && event.anchors[0]?.inode === inode,
				),
			).toHaveLength(1);
		} finally {
			domain.close();
			await rm(root, { recursive: true, force: true });
		}
	},
);

test.skipIf(process.platform !== "linux")("native Actor children feed later Bash calls across command keys", { timeout: 60000 }, async () => {
	await using fixture = disposable(await createLinuxProcessBenchmark("pi-native-child-", "in_memory", {}, os.homedir()));
	await using host = disposable(systemHost(fixture.workspace, [fixture.tool], {
		executionWorlds: [fixture.world],
		resolveInvocation: (_tool, input) => fixture.invocation(input as Record<string, unknown>),
		config: { processReuse: { environmentMode: "allowlist", environmentKeys: ["PATH", "LANG", "HOME"],
			replayAcceptedTaints: ["clock", "random", "pid_observation", "descriptor_observation"] } },
	}, { enabled: false, prepareObservedOperations: false }));
	await fixture.write("source.txt", "one\n");
	await fixture.read("source.txt");
	await fixture.prepare();
	await host.start();
	const run = (command: string) => host.execute("bash", { command }).then(textOutput);
	expect(await run("cat source.txt; printf A")).toBe("one\nA");
	await fixture.backend.flushActorPublications();
	const first = fixture.backend.actorMetrics();
	expect(first.published, first.lastError).toBeGreaterThan(0);
	expect(await run("cat source.txt; printf B")).toBe("one\nB");
	const second = fixture.backend.actorMetrics();
	expect(second.hits, second.lastError).toBeGreaterThan(first.hits);
	expect(second.wholeCommandHits).toBe(first.wholeCommandHits);
	expect(host.actors.at(-1)?.computation?.reusedComputeMs).toBeGreaterThan(0);
	await fixture.write("source.txt", "two\n");
	expect(await run("cat source.txt; printf C")).toBe("two\nC");
	expect(fixture.backend.actorMetrics().hits).toBe(second.hits);
});

linux("Actor provenance reuses execve chains, /dev/null redirects, subtrees, and 2>&1 streams without cross-stream aliasing", { timeout: 60000 }, async () => {
	const fixture = await createLinuxProcessBenchmark("pi-actor-expanded-", "in_memory", {}, os.homedir());
	const external = path.join(fixture.root, "external.txt");
	await using _f = disposable(fixture);
	await using host = disposable(systemHost(fixture.workspace, [fixture.tool], {
		executionWorlds: [fixture.world],
		resolveInvocation: (_t, input) => fixture.invocation(input as Record<string, unknown>),
		config: { processReuse: { environmentMode: "allowlist", environmentKeys: ["PATH", "LANG", "HOME"], stableDevices: ["/dev/null", "/dev/tty", "/dev/zero", "/dev/full", external], replayAcceptedTaints: [...BASE_TAINTS] } },
	}, { enabled: false, prepareObservedOperations: false }));
	await fixture.write("source.txt", "hello\n");
	await fixture.write("check.sh", "cat source.txt | wc -c\n");
	execFileSync("cc", ["-x", "c", "-", "-o", path.join(fixture.workspace, "emit")], { input: '#include <unistd.h>\nint main(void) { return write(1, "hello\\n", 6) != 6; }\n' });
	await symlink("/bin/sh", path.join(fixture.workspace, "script-shell"));
	await lutimes(path.join(fixture.workspace, "script-shell"), new Date(Date.now() + 60_000), new Date(0));
	await readFile(path.join(fixture.workspace, "emit"));
	await fixture.read("source.txt");
	await fixture.read("check.sh");
	await fixture.prepare();
	await host.start();
	const run = (command: string) => host.execute("bash", { command }).then(textOutput);
	const plans = vi.spyOn(fixture.backend.planner, "plan");
	const expectChild = async (command: string, executable: string) => {
		plans.mockClear();
		const before = fixture.backend.actorMetrics().hits;
		const output = await run(command);
		const served = (await Promise.all(plans.mock.results.map((c) => c.value))).flatMap((p) => p.kind === "completed_replay" ? [p.certificate.prototype.executablePath] : []);
		expect(served).toEqual([await realpath(executable)]);
		expect(fixture.backend.actorMetrics().hits).toBe(before + 1);
		return output;
	};
	expect(await run("cat source.txt 2>/dev/null")).toBe("hello\n");
	await fixture.backend.flushActorPublications();
	const afterWholeNull = fixture.backend.actorMetrics();
	expect(afterWholeNull.wholeCommandPublished, afterWholeNull.lastError).toBeGreaterThan(0);
	expect(await run("cat source.txt 2>/dev/null")).toBe("hello\n");
	expect(fixture.backend.actorMetrics().wholeCommandHits).toBeGreaterThan(afterWholeNull.wholeCommandHits);
	expect(await run('out=$(/usr/bin/env ./emit 2>/dev/null); printf "%s:A" "$out"')).toBe("hello:A");
	expect(await expectChild("/usr/bin/env ./emit 2>/dev/null; printf B", "/usr/bin/env")).toBe("hello\nB");
	const beforeSubtree = fixture.backend.actorMetrics();
	expect((await run("./script-shell check.sh; printf A")).replace(/\s+/g, "")).toBe("6A");
	await fixture.backend.flushActorPublications();
	expect(fixture.backend.actorMetrics().published).toBeGreaterThan(beforeSubtree.published);
	expect((await expectChild("./script-shell check.sh; printf B", "/bin/sh")).replace(/\s+/g, "")).toBe("6B");
	await fixture.write("source.txt", "updated-text\n");
	const afterMutate = fixture.backend.actorMetrics();
	expect((await run("./script-shell check.sh; printf C")).replace(/\s+/g, "")).toBe("13C");
	expect(fixture.backend.actorMetrics().hits).toBe(afterMutate.hits);
	const beforeMerged = fixture.backend.actorMetrics();
	expect(await run("sh -c 'printf out; printf err >&2' 2>&1; printf A")).toBe("outerrA");
	await fixture.backend.flushActorPublications();
	const afterMergedPublish = fixture.backend.actorMetrics();
	expect(afterMergedPublish.published, afterMergedPublish.lastError).toBeGreaterThan(beforeMerged.published);
	expect(await run("sh -c 'printf out; printf err >&2' 2>&1; printf B")).toBe("outerrB");
	expect(fixture.backend.actorMetrics().hits, fixture.backend.actorMetrics().lastError).toBeGreaterThan(afterMergedPublish.hits);
	expect(await run("sh -c 'printf out; printf err >&2' 2>/dev/null; printf C")).toBe("outC");
	expect(await run('out=$(sh -c \'printf out; printf err >&2\'); printf "<%s>" "$out"')).toBe("err<out>");
	// Distinct observed silent stderr reuses across 2>/dev/null and 2>&1, while non-empty stderr never aliases.
	expect(await run("./emit; printf S1")).toBe("hello\nS1");
	expect(await expectChild("./emit 2>/dev/null; printf S2", path.join(fixture.workspace, "emit"))).toBe("hello\nS2");
	expect(await expectChild("./emit 2>&1; printf S3", path.join(fixture.workspace, "emit"))).toBe("hello\nS3");
	await fixture.read("source.txt");
	expect(await run("python3 -B -c 'print(open(\"source.txt\").read(), end=\"\")'; printf A")).toBe("updated-text\nA");
	await fixture.backend.flushActorPublications();
	const afterPythonPublish = fixture.backend.actorMetrics();
	expect(await run("python3 -B -c 'print(open(\"source.txt\").read(), end=\"\")'; printf B")).toBe("updated-text\nB");
	expect(fixture.backend.actorMetrics().hits, fixture.backend.actorMetrics().lastError).toBeGreaterThan(afterPythonPublish.hits);
	const redirect = "printf written > ../external.txt";
	await writeFile(external, "first");
	await run(redirect);
	await writeFile(external, "reset");
	await run(redirect);
	expect(await readFile(external, "utf8")).toBe("written");
});

linux("ordinary Python Bash calls consume compilation across producers with default taints", { timeout: 60000 }, async () => {
	await using b = await openBench("pi-python-input-", { config: { processReuse: { replayAcceptedTaints: [] } } });
	const counts = () => b.host.events.reduce((sum, event) => {
		const steps = event.subcomputations?.["python.source_to_code"];
		return { hits: sum.hits + (steps?.hits ?? 0), misses: sum.misses + (steps?.misses ?? 0) };
	}, { hits: 0, misses: 0 });
	const command = (suffix: string) => ({ command: `python3 -B -c 'import feature, sys; print(feature.result, sys.argv[1])' ${suffix}` });
	await b.fixture.write("feature.py", "result = 123\n");
	await b.fixture.prepare();
	await b.host.start();
	await b.host.preview("bash", command("preview"));
	await b.host.ready();
	expect(counts().misses).toBeGreaterThan(0);
	const before = counts();
	expect(textOutput(await b.host.execute("bash", command("first")))).toBe("123 first\n");
	expect(counts().hits).toBeGreaterThan(before.hits);
	expect(b.host.actors.at(-1)?.computation?.hiddenComputeMs).toBeGreaterThan(0);
	const first = counts();
	expect(textOutput(await b.host.execute("bash", command("second")))).toBe("123 second\n");
	expect(counts().hits).toBeGreaterThan(first.hits);
	await b.fixture.write("feature.py", "result = 456\n");
	const previous = counts();
	expect(textOutput(await b.host.execute("bash", command("changed")))).toBe("456 changed\n");
	expect(counts().misses).toBeGreaterThan(previous.misses);
	const changed = counts();
	await b.host.preview("bash", command("later-preview"));
	await b.host.ready(2);
	expect(counts().hits).toBeGreaterThan(changed.hits);
	expect(b.fixture.backend.actorMetrics().wholeCommandHits).toBe(0);
});

linux("a Bash write preserves independent file inputs for other tools", { timeout: 60000 }, async () => {
	await using fixture = disposable(await createLinuxProcessBenchmark("pi-actor-input-", "in_memory", {}, os.homedir()));
	const reader = createResourceSnapshotExecutionWorld(PI_ACTION_SEMANTICS, { maxBytes: () => 1024 * 1024, persistentInputs: { store: fixture.backend.store, internalCache: true } });
	await using host = disposable(systemHost(fixture.workspace, [fixture.tool, createReadTool(fixture.workspace)], {
		executionWorlds: [fixture.world, reader],
		resolveInvocation: (tool, input) => tool === "bash" ? fixture.invocation(input as Record<string, unknown>) : resolvePiToolInvocation(tool, input, { cwd: fixture.workspace, environment: {} }),
		config: { processReuse: { replayAcceptedTaints: [] } },
	}));
	await using session = disposable(new ResourceInputSession({ store: fixture.backend.store, internalCache: true }, 1024 * 1024));
	await fixture.write("header.h", "original\n");
	await fixture.write("from-tool.h", "previewed\n");
	await fixture.prepare();
	await host.start();
	expect(textOutput(await host.execute("bash", { command: "cat header.h; printf created > generated" }))).toBe("original\n");
	await fixture.backend.flushActorPublications();
	expect(fixture.backend.actorMetrics().wholeCommandPublished).toBe(0);
	const target = path.join(fixture.workspace, "header.h");
	const inputs: string[] = [];
	for await (const token of session.reader(path.parse(target).root, new AbortController().signal)(target)) {
		const file = token.view?.snapshotInput(target);
		if (file && "content" in file) inputs.push((await readContent(file.content)).toString());
	}
	expect(inputs).toEqual(["original\n"]);
	const first = fixture.backend.actorMetrics();
	expect(first.fileInputsPublished).toBeGreaterThan(0);
	await expect.poll(async () => settledFilesystemStat(await stat(target, { bigint: true }), Date.now(), target), { timeout: 10000 }).toBe(true);
	expect(textOutput(await host.execute("bash", { command: "printf next-; cat header.h" }))).toBe("next-original\n");
	await fixture.backend.flushActorPublications();
	expect(fixture.backend.actorMetrics().fileInputHits).toBeGreaterThan(first.fileInputHits);
	expect(fixture.backend.actorMetrics().hits).toBe(0);
	await host.preview("read", { path: "from-tool.h" });
	await host.ready();
	const before = fixture.backend.actorMetrics().fileInputHits;
	expect(textOutput(await host.execute("bash", { command: "cat from-tool.h" }))).toBe("previewed\n");
	await fixture.backend.flushActorPublications();
	expect(fixture.backend.actorMetrics().fileInputHits).toBeGreaterThan(before);
	const previous = fixture.backend.metrics().fileInputHits;
	await host.preview("bash", { command: "cat from-tool.h; printf speculative" });
	await host.ready(2);
	expect(fixture.backend.metrics().fileInputHits).toBeGreaterThan(previous);
});

linux.for([false, true])("public Actor persists and replays provenance (exact environment with subcompute=%s)", { timeout: 60000 }, async (exposeToControlledProcesses) => {
	const root = await mkdtemp(path.join(os.homedir(), "pi-provenance-public-"));
	const [cwd, storeRoot] = [path.join(root, "workspace"), path.join(root, "cache")];
	await mkdir(cwd);
	await writeFile(path.join(cwd, "input.txt"), "first\n");
	if (exposeToControlledProcesses)
		execFileSync("cc", [fileURLToPath(new URL("./subcompute-process.c", import.meta.url)), "-o", path.join(cwd, "subcompute-process")]);
	let environment = { PATH: "/usr/bin:/bin", HOME: os.homedir(), LANG: "C", DECLARED: "one", UNOBSERVED: "initial" };
	const open = (configField?: "debug" | "release") => {
		const backend = new LinuxProcessReuseBackend({ storeRoot });
		const { coordinator, tool } = bindBashFixture(backend, cwd, () => environment);
		const world = createLinuxProcessExecutionWorld({ backend, coordinator, storeRoot, tools: ["bash"] });
		const host = systemHost(cwd, [tool], {
			executionWorlds: [world],
			trustedSteps: configField ? [{
				namespace: "config.parse", implementation: configField,
				build: async ({ input }) => Buffer.from(JSON.parse((await input()).toString())[configField] + "\n"),
			}] : [],
			resolveInvocation: (_tool, input) => resolvePiToolInvocation("bash", input, { cwd, shellPath: "/bin/bash", environment }),
			config: {
				storage: { root: storeRoot },
				processReuse: {
					actorObservationMode: "provenance",
					environmentMode: exposeToControlledProcesses ? "exact" : "allowlist",
					environmentKeys: ["PATH", "HOME", "LANG", "DECLARED"], replayAcceptedTaints: [...BASE_TAINTS],
				},
				runtime: { resourceCacheMaxEntries: configField ? 8 : 0 },
				subcomputation: { exposeToControlledProcesses },
			},
		}, { enabled: false, prepareObservedOperations: false, resourceCacheMaxEntries: configField ? 8 : 0 });
		return Object.assign(host, { backend });
	};
	let host = open();
	try {
		const ready = await host.backend.check(true, cwd);
		expect(ready.state, ready.detail).toBe("ready");
		await host.start();
		const command = exposeToControlledProcesses ? "./subcompute-process" : "cat input.txt";
		expect(textOutput(await host.execute("bash", { command }))).toBe("first\n");
		expect(textOutput(await host.execute("bash", { command }))).toBe("first\n");
		await host.backend.flushActorPublications();
		expect(host.backend.actorMetrics().wholeCommandPublished, host.backend.actorMetrics().lastError).toBeGreaterThan(0);
		const database = new DatabaseSync(path.join(storeRoot, "metadata.sqlite"), { readOnly: true });
		try {
			expect(Number(database.prepare("SELECT COUNT(*) AS count FROM certificates").get()!.count)).toBeGreaterThan(0);
		} finally {
			database.close();
		}
		await host.dispose();
		if (!exposeToControlledProcesses) environment = { ...environment, UNOBSERVED: "changed" };
		host = open();
		await host.start();
		for (let i = 0; i < 2; i++) expect(textOutput(await host.execute("bash", { command }))).toBe("first\n");
		expect(host.backend.actorMetrics().wholeCommandHits, host.backend.actorMetrics().lastError).toBe(2);
		expect(host.actors.at(-1)?.computation?.reusedComputeMs).toBeGreaterThan(0);
		await writeFile(path.join(cwd, "input.txt"), "changed\n");
		expect(textOutput(await host.execute("bash", { command }))).toBe("changed\n");
		expect(host.backend.actorMetrics().wholeCommandHits).toBe(2);
		environment = { ...environment, DECLARED: "two" };
		expect(textOutput(await host.execute("bash", { command }))).toBe("changed\n");
		expect(host.backend.actorMetrics().wholeCommandHits).toBe(2);
		if (exposeToControlledProcesses) {
			const run = (suffix: string) => host.execute("bash", { command: "./subcompute-process --trusted; printf " + suffix }).then(textOutput);
			for (const [index, field] of (["debug", "debug", "release"] as const).entries()) {
				await host.dispose();
				host = open(field);
				await host.start();
				const expected = field === "debug" ? "first" : "second";
				expect(await run("A")).toBe(expected + "\nA");
				expect(await run("B")).toBe(expected + "\nB");
				if (index === 1) expect(host.backend.actorMetrics().wholeCommandHits).toBeGreaterThan(0);
				if (field === "release") expect(host.backend.actorMetrics().wholeCommandHits).toBe(0);
			}
		}
	} finally {
		await host.dispose();
		await rm(root, { recursive: true, force: true });
	}
});

linux.for([false, true])("public speculative execution survives memory eviction and replays SQLite L2 (subcompute=%s)", { timeout: 60000 }, async (exposeToControlledProcesses) => {
	const root = await mkdtemp(path.join(os.homedir(), "pi-speculative-l2-"));
	const [cwd, storeRoot] = [path.join(root, "workspace"), path.join(root, "cache")];
	await mkdir(cwd);
	await writeFile(path.join(cwd, "input.txt"), "published by speculation\n");
	if (exposeToControlledProcesses)
		execFileSync("cc", [fileURLToPath(new URL("./subcompute-process.c", import.meta.url)), "-o", path.join(cwd, "subcompute-process")]);
	const environment = { PATH: "/usr/bin:/bin", HOME: os.homedir(), LANG: "C", PWD: cwd };
	const config = resolveSpeculativeConfig({
		storage: { root: storeRoot }, runtime: { completedProcesses: 1, resourceCacheMaxEntries: 1 },
		subcomputation: { exposeToControlledProcesses }, processReuse: { replayAcceptedTaints: [...BASE_TAINTS] },
	});
	const backend = withSpeculativeConfig(config, () => new LinuxProcessReuseBackend({ storeRoot }));
	const invocation = (command: string) => resolvePiToolInvocation("bash", { command }, { cwd, environment, shellPath: "/bin/bash" })!;
	const { coordinator, tool } = bindBashFixture(backend, cwd, () => environment, (req) => invocation(req.command).process);
	const world = createLinuxProcessExecutionWorld({ backend, coordinator, storeRoot, tools: ["bash"] });
	const host = systemHost(cwd, [tool], {
		config, executionWorlds: [world], resolveInvocation: (_tool, input) => invocation((input as { command: string }).command),
	}, { resourceCacheMaxEntries: 1, prepareObservedOperations: false });
	try {
		await host.start();
		const command = exposeToControlledProcesses ? "./subcompute-process" : "cat input.txt";
		expect(textOutput(await host.execute("bash", { command }))).toBe("published by speculation\n");
		const nativeCalls = host.fallbacks.length;
		await host.preview("bash", { command }); await host.ready();
		expect(textOutput(await host.execute("bash", { command }))).toBe("published by speculation\n");
		expect(host.fallbacks.length, JSON.stringify(host.events)).toBe(nativeCalls);
		await host.preview("bash", { command: "printf second" }); await host.ready(2);
		expect(textOutput(await host.execute("bash", { command: "printf second" }))).toBe("second");
		await world.storage!.maintain("gc");
		const database = new DatabaseSync(path.join(storeRoot, "metadata.sqlite"), { readOnly: true });
		try {
			const rows = database.prepare("SELECT value FROM certificates").all();
			expect(rows.length).toBeGreaterThan(0);
			expect(rows.some((row) => JSON.parse(String(row.value)).producer.execution.authority === "speculative")).toBe(true);
		} finally { database.close(); }
		const before = backend.actorMetrics().wholeCommandHits;
		expect(textOutput(await host.execute("bash", { command }))).toBe("published by speculation\n");
		expect(backend.actorMetrics().wholeCommandHits, backend.actorMetrics().lastError).toBe(before + 1);
		expect(host.actors.at(-1)?.computation?.reusedComputeMs).toBeGreaterThan(0);
	} finally { await host.dispose(); await rm(root, { recursive: true, force: true }); }
});

linux("samples mutable self memory nodes, isolates concurrent child scheduling probes, and matches kernel SCHED_BATCH reset-on-fork inheritance", async () => {
	const realReadFileSync = fs.readFileSync.bind(fs);
	let simulatedMems = "0";
	vi.spyOn(fs, "readFileSync").mockImplementation(((target: unknown, ...rest: unknown[]) =>
		target === "/proc/self/status" || target === `/proc/${process.pid}/status`
			? String(realReadFileSync(target as string, "utf8")).replace(/^Mems_allowed_list:\s*.*$/m, `Mems_allowed_list:\t${simulatedMems}`)
			: (realReadFileSync as (...args: unknown[]) => unknown)(target, ...rest)
	) as typeof fs.readFileSync);
	expect((await processContext.captureProcessScheduling(process.pid)).memoryNodes).toBe("0");
	simulatedMems = "1";
	expect((await processContext.captureProcessScheduling(process.pid)).memoryNodes).toBe("1");
	vi.restoreAllMocks();
	const baseNice = (await processContext.captureProcessScheduling(process.pid)).nice;
	const forkProbe = "import json, os, sys\nos.nice(int(sys.argv[1]))\nos.sched_setscheduler(0, os.SCHED_BATCH | os.SCHED_RESET_ON_FORK, os.sched_param(0))\npid = os.fork()\nif pid == 0:\n print(json.dumps({'policy': os.sched_getscheduler(0), 'nice': os.getpriority(os.PRIO_PROCESS, 0)}), flush=True)\n os._exit(0)\nos.close(1)\nos.waitpid(pid, 0)\nsys.stdin.buffer.read()";
	const parents = [2, 9].map((delta) => {
		const child = spawn("python3", ["-c", forkProbe, String(delta)], { stdio: ["pipe", "pipe", "inherit"] });
		return { child, closed: once(child, "close") };
	});
	try {
		const forks = await Promise.all(parents.map(({ child }) => json(child.stdout)));
		const sampleParent = ({ child }: (typeof parents)[number]) => processContext.captureProcessScheduling(child.pid!);
		const serial = [];
		for (const parent of parents) serial.push(await sampleParent(parent));
		const concurrent = await Promise.all(parents.map(sampleParent));
		expect(serial.map((s) => s.nice)).toEqual([baseNice + 2, baseNice + 9]);
		expect(concurrent.map((s) => s.nice)).toEqual([baseNice + 2, baseNice + 9]);
		for (const [index, parent] of serial.entries()) {
			expect(parent.policy).toBe(3 | 0x40000000);
			expect(forks[index]).toEqual({ policy: 3, nice: parent.nice });
			const { policy, nice } = processContext.forkedProcessScheduling(parent);
			expect({ policy, nice }).toEqual(forks[index]);
		}
	} finally {
		for (const { child } of parents) child.stdin.end();
		await Promise.all(parents.map(({ closed }) => closed));
	}
});

linux("replays adjacent stdout writes with a one-event budget", async () => {
	await using b = await openBench("pi-coalesce-events-", {
		config: { processReuse: { maxOutputEvents: 1, replayAcceptedTaints: [...BASE_TAINTS] } },
	}, { enabled: false, prepareObservedOperations: false });
	await b.fixture.compile("emit-pair", { arguments: ["-static"], code: '#include <unistd.h>\nint main(void) { return write(1, "A", 1) != 1 || usleep(20000) || write(1, "B", 1) != 1; }' });
	await b.fixture.read("emit-pair");
	await b.fixture.prepare();
	await b.host.start();
	expect(await b.run("./emit-pair")).toBe("AB");
	await b.fixture.backend.flushActorPublications();
	const first = b.fixture.backend.actorMetrics();
	expect(first.wholeCommandPublished, first.lastError).toBeGreaterThan(0);
	expect(await b.run("./emit-pair")).toBe("AB");
	expect(b.fixture.backend.actorMetrics().wholeCommandHits).toBe(first.wholeCommandHits + 1);
});

linux("replays output status flag changes onto the caller shared OFD across pipe tails", async () => {
	await using b = await openBench("pi-output-flags-", {
		config: { processReuse: { replayAcceptedTaints: [...BASE_TAINTS] } },
	}, { enabled: false, prepareObservedOperations: false });
	await b.fixture.compile("set-nb", {
		arguments: ["-static"],
		code: '#include <fcntl.h>\n#include <unistd.h>\nint main(void) { int f = fcntl(1, F_GETFL); if (f < 0 || fcntl(1, F_SETFL, f | O_NONBLOCK) < 0) return 1; return write(1, "line1\\nline2\\n", 12) != 12; }',
	});
	await b.fixture.read("set-nb");
	await b.fixture.prepare();
	await b.host.start();
	const probe = `sh -c './set-nb; python3 -c "import fcntl, os; print(\\\"NB=\\\" + str(bool(fcntl.fcntl(1, fcntl.F_GETFL) & os.O_NONBLOCK)))"'`;
	expect(await b.run(`${probe} | head -3`)).toBe("line1\nline2\nNB=True\n");
	await b.fixture.backend.flushActorPublications();
	const first = b.fixture.backend.actorMetrics();
	expect(first.published, first.lastError).toBeGreaterThan(0);
	expect(await b.run(`${probe} | tail -2`)).toBe("line2\nNB=True\n");
	expect(b.fixture.backend.actorMetrics().hits, b.fixture.backend.actorMetrics().lastError).toBeGreaterThan(first.hits);
});

linux("replays Actor subtrees whose only writes are exclusively created and removed ephemeral paths", async () => {
	await using b = await openBench("pi-ephemeral-writes-", {
		config: { processReuse: { replayAcceptedTaints: [...BASE_TAINTS] } },
	}, { enabled: false, prepareObservedOperations: false });
	await b.fixture.write("preexisting.tmp", "keep\n");
	await b.fixture.prepare();
	// Prime workspace directory atime before test so Python's initial os.listdir/stat does not trigger relatime drift.
	fs.readdirSync(b.fixture.workspace);
	await b.host.start();
	const ephemeralScript =
		"python3 -B -c '" +
		'import os, tempfile; ' +
		'd = tempfile.mkdtemp(prefix="pi_eph_"); ' +
		'p = os.path.join(d, "a.txt"); ' +
		'fd = os.open(p, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600); ' +
		'os.write(fd, b"ok"); os.close(fd); ' +
		'os.unlink(p); os.rmdir(d); ' +
		'print("L1\\nL2")' +
		"'";
	expect(await b.run(`${ephemeralScript} | head -1`)).toBe("L1\n");
	await b.fixture.backend.flushActorPublications();
	const afterFirst = b.fixture.backend.actorMetrics();
	expect(afterFirst.published, afterFirst.lastError).toBeGreaterThan(0);
	expect(await b.run(`${ephemeralScript} | tail -1`)).toBe("L2\n");
	expect(b.fixture.backend.actorMetrics().hits, b.fixture.backend.actorMetrics().lastError).toBeGreaterThan(afterFirst.hits);
	// Soundness: a surviving write or a non-exclusive write to an existing file must not publish.
	await b.fixture.backend.flushActorPublications();
	const beforeUnsafe = b.fixture.backend.actorMetrics();
	expect(await b.run(`python3 -B -c 'open("survive.tmp", "w").write("x"); print("S")' | head -1`)).toBe("S\n");
	expect(await b.run(`python3 -B -c 'import os; open("preexisting.tmp", "w").write("y"); os.unlink("preexisting.tmp"); print("D")' | head -1`)).toBe("D\n");
	await b.fixture.backend.flushActorPublications();
	expect(b.fixture.backend.actorMetrics().published).toBe(beforeUnsafe.published);
});
