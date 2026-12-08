import { onExit } from "./async.ts";
// Constructed Actor sequences through the real host and Linux process world, PatternAware only (no model): which reuse path
// serves the predicted command, and how long the Actor waits. The scenario table takes minutes of CPU; run it with PI_SPEC_REUSE_CHAIN=1.
// Constructed Actor sequences through the real host and Linux process world, PatternAware only (no model): which reuse path
// serves the predicted command, and how long the Actor waits. The scenario table takes minutes of CPU; run it with PI_SPEC_REUSE_CHAIN=1.
import { execSync } from "node:child_process";
import { writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { createWriteTool } from "@earendil-works/pi-coding-agent";
import { expect, test } from "vitest";
import { patternAwareSettings } from "../src/pattern-aware.ts";
import { resolveSpeculativeConfig } from "../src/config-schema.ts";
import { toolSpeedup } from "../src/task-timing.ts";
import {
	createLinuxProcessBenchmark,
	holdOwnedProcessPublication,
	patternProcessHost,
	textOutput,
} from "./linux-process-fixture.ts";

/** The Actor runs `first`, then (its next step) `next`, three times; the measured episode thinks `think` ms before `actual`. A `detour`
 * step first does something else, `during` changes the workspace while the Actor thinks; `reuse` is the expected outcome. */
type Scenario = {
	readonly first: string;
	readonly next: string;
	readonly actual?: string;
	readonly think?: number;
	readonly detour?: string;
	readonly during?: string;
	readonly reuse: boolean;
};
const SCENARIOS: Record<string, Scenario> = {
	C: { first: "git status --short", next: "./slow a.txt", reuse: true },
	"C, unrelated edit": {
		first: "git status --short",
		next: "./slow a.txt",
		during: "echo x >> c.txt",
		reuse: true,
	},
	"C, input edit": {
		first: "git status --short",
		next: "./slow a.txt",
		during: "echo changed >> a.txt",
		reuse: false,
	},
	python: { first: "ls", next: "python3 stats.py", reuse: true },
	node: { first: "ls", next: "node stats.js", reuse: true },
	"make (posix_spawn)": {
		first: "git status --short",
		next: "make -s",
		reuse: true,
	},
	"sh script": { first: "ls", next: "sh check.sh", reuse: true },
	"cd prefix": {
		first: "ls",
		next: "cd . && ./slow b.txt",
		actual: "cd WORKSPACE && ./slow b.txt",
		reuse: true,
	},
	"cd prefix, changed environment": {
		first: "ls",
		next: "./slow b.txt",
		actual: "cd WORKSPACE && ./slow b.txt",
		reuse: false,
	},
	"another parent": {
		first: "ls",
		next: "./slow b.txt; :",
		actual: "./slow b.txt && echo done",
		reuse: true,
	},
	"another parent, changed environment": {
		first: "ls",
		next: "./slow b.txt",
		actual: "./slow b.txt && echo done",
		reuse: false,
	},
	"a later turn": {
		first: "ls",
		next: "./slow b.txt",
		detour: "cat c.txt",
		reuse: true,
	},
	"a later turn, input edit": {
		first: "ls",
		next: "./slow b.txt",
		detour: "cat c.txt",
		during: "echo changed >> b.txt",
		reuse: false,
	},
	"running, joined": {
		first: "git status --short",
		next: "./slow a.txt",
		think: 400,
		reuse: true,
	},
	"running, a later turn": {
		first: "ls",
		next: "./slow b.txt",
		detour: "cat c.txt",
		think: 100,
		reuse: true,
	},
};

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/** A committed workspace holding `files` and `./slow` (`loops` rounds of CPU over a file's bytes: a stand-in for a test run or a
 * build step), a host over it with PatternAware alone, and one Actor step, a command or a write: prediction starts with it and
 * runs while the Actor model generates for `think` ms. */
async function chainWorld(files: readonly (readonly [string, string])[], loops: string) {
	// Under the user's home, as a real workspace is: /tmp is each sandbox's own, so what a runtime observes of the workspace's parents
	// there (Node's package.json probes) could never be validated.
	const fixture = await createLinuxProcessBenchmark(
		"pi-chain-",
		"overlayfs",
		{},
		path.join(os.homedir(), ".cache", "pi-speculative-action", "chain"),
	);
	const { workspace } = fixture;
	try {
		for (const [file, text] of [
			...files,
			[".gitignore", "slow\n"],
			[
				"slow.c",
				"#include <stdio.h>\n#include <fcntl.h>\n#include <unistd.h>\nint main(int argc, char **argv) { int f = open(argv[1], O_RDONLY); if (f < 0) return 1;" +
					` unsigned long h = 5381; unsigned char c;\n while (read(f, &c, 1) == 1) h = h * 33 + c; close(f);\n for (volatile unsigned long i = 0; i < ${loops}ul; i++) h ^= i;` +
					' if (argc > 2) getpid(); printf("%s %lx\\n", argv[1], h); return 0; }\n',
			],
		] as const)
			await writeFile(path.join(workspace, file), text);
		await fixture.compile("slow");
		await fixture.commit("chain");
		await fixture.prepare();
		const route = await fixture.prepareActorReplay();
		const writer = createWriteTool(workspace);
		const tools = [fixture.tool, writer];
		// Allow the learned children to run concurrently. The Actor has independent admission.
		const { host, events, start } = patternProcessHost(
			fixture,
			"chain",
			{
				candidateLimit: 4,
				maxConcurrentActions: 4,
				prepareObservedOperations: true,
				patternAware: patternAwareSettings({
					enabled: true,
					multiStepEnabled: false,
				}),
			},
			{

				executionWorlds: [fixture.world, fixture.workspaceSandbox.createExecutionWorld()],
				config: resolveSpeculativeConfig({
					processReuse: {
						actorObservationMode: "provenance",
						replayAcceptedTaints: ["clock", "random", "pid_observation", "descriptor_observation"],
					},
				}),
			},
			tools,
		);
		const step = async (
			turnID: string,
			call: string | { readonly path: string; readonly content: string },
			think: number | (() => Promise<unknown>),
			during?: string,
		) => {
			await start(turnID, undefined, "chain");
			await (typeof think === "number" ? sleep(think) : think());
			if (during) execSync(during, { cwd: workspace, shell: "/bin/bash" });
			const before = fixture.backend.actorMetrics();
			const started = performance.now();
			const result =
				typeof call !== "string"
					? await host.execute({ turnID, id: turnID, tool: "write", args: call, tools }, undefined, () =>
							writer.execute(turnID, call),
						)
					: await host.execute(
							{
								turnID,
								id: turnID,
								tool: fixture.tool.name,
								args: { command: call },
								tools,
							},
							undefined,
							() =>
								fixture.coordinator.runWith(route.executor, () =>
									fixture.tool.execute(turnID, { command: call }),
								),
						);
			const ms = performance.now() - started;
			const after = fixture.backend.actorMetrics();
			await host.finishTurn(turnID);
			const timing = events.filter((event) => event.type === "actor_action").at(-1)?.computation;
			expect(timing).toMatchObject({
				toolComputeMs: expect.any(Number),
				hiddenComputeMs: expect.any(Number),
				adoptionWaitMs: expect.any(Number),
			});
			expect(timing!.toolComputeMs!).toBeGreaterThanOrEqual(timing!.hiddenComputeMs);
			expect(timing!.adoptionWaitMs!).toBeGreaterThanOrEqual(0);
			expect(timing!.adoptionWaitMs!).toBeLessThanOrEqual(ms);
			return {
				ms,
				text: textOutput(result as never),
				hits: after.hits - before.hits,
				reused: timing!.reused === true,
				computeMs: timing!.toolComputeMs!,
				hiddenMs: timing!.hiddenComputeMs,
				adoptionMs: timing!.adoptionWaitMs!,
				speedup: toolSpeedup(timing!),
			};
		};
		return { fixture, workspace, host, step, tools, events };
	} catch (error) {
		await fixture.dispose();
		throw error;
	}
}

test.skipIf(process.platform !== "linux")("reuse chain", { timeout: 3_600_000 }, async () => {
	const rows: string[] = [];
	for (const [name, scenario] of Object.entries(SCENARIOS)) {
		if (!process.env.PI_SPEC_REUSE_CHAIN && name !== "running, a later turn") continue;
		const { fixture, workspace, host, step, events } = await chainWorld(
			[
				["a.txt", "alpha\nbeta\n"],
				["b.txt", "gamma\n"],
				["c.txt", "c\n"],
				["Makefile", "all:\n\t@./slow a.txt\n\t@wc -l < b.txt\n"],
				["check.sh", "set -e\ngrep -c a a.txt\n./slow b.txt\n"],
				[
					"stats.py",
					"text = open('a.txt').read()\ns = 0\nfor i in range(20_000_000): s += i % 7\nprint(len(text.split()), s)\n",
				],
				[
					"stats.js",
					"const t = require('fs').readFileSync('a.txt', 'utf8'); let s = 0; for (let i = 0; i < 1e9; i++) s += i % 7; console.log(t.length, s);\n",
				],
			],
			"3500000000",
		);
		await using _cleanup = onExit(async () => {
			await host.dispose();
			await fixture.dispose();
		});
		for (let index = 0; index < 3; index++) {
			await step(`learn-${index}-a`, scenario.first, 0);
			await step(`learn-${index}-b`, scenario.next, 1500);
		}
		await step("measured-a", scenario.first, 0);
		if (scenario.detour) await step("detour", scenario.detour, scenario.think ?? 4000);
		const command = (scenario.actual ?? scenario.next).replace("WORKSPACE", workspace);
		const measured = await step(
			"measured",
			command,
			scenario.detour ? 100 : (scenario.think ?? 4000),
			scenario.during,
		);
		const started = performance.now();
		const native = execSync(command, {
			cwd: workspace,
			encoding: "utf8",
			shell: "/bin/bash",
		});
		const nativeMs = performance.now() - started;
		rows.push(
			JSON.stringify({
				name,
				toolComputeMs: measured.computeMs,
				hiddenComputeMs: measured.hiddenMs,
				unhiddenComputeMs: measured.computeMs - measured.hiddenMs,
				hiddenFraction: measured.computeMs > 0 ? measured.hiddenMs / measured.computeMs : null,
				toolSpeedup: measured.speedup,
				fullyHidden: measured.computeMs === measured.hiddenMs && measured.hiddenMs > 0,
				diagnostics: {
					nativeMs,
					actorWaitMs: measured.ms,
					adoptionWaitMs: measured.adoptionMs,
				},
			}),
		);
		expect(measured.text.trim(), name).toBe(native.trim());
		// An adopted branch may start computing after Actor issue and legitimately hide no earlier work.
		if (scenario.reuse)
			expect(
				measured.reused,
				JSON.stringify({
					name,
					measured,
					metrics: fixture.backend.metrics(),
					events: events.slice(-20),
				}),
			).toBe(true);
		else expect([measured.hits, measured.hiddenMs], name).toEqual([0, 0]);
	}
	console.log(rows.join("\n"));
});

test
	.skipIf(process.platform !== "linux")
	.for([
		"build",
		"build_changed_after_preparation",
		"current_workspace",
		"changed_after_preparation",
		"after_horizon",
		"changed_after_horizon",
		"bash_mutation",
		"bash_changed_after_preparation",
	] as const)("prepares learned work after an Actor edit (%s)", { timeout: 120_000 }, async (mode) => {
	const horizon = mode.endsWith("horizon");
	const stale = mode.includes("changed_");
	const bashMutation = mode.startsWith("bash_");
	const build = mode.startsWith("build");
	const worker = `./slow a.txt${horizon ? " identity" : ""}`;
	const { fixture, workspace, host, step, events } = await chainWorld(
		[
			["a.txt", "alpha\n"],
			["Makefile", "all:\n\t@./slow a.txt\n"],
		],
		"600000000",
	);
	let publication: Awaited<ReturnType<typeof holdOwnedProcessPublication>> | undefined;
	await using _cleanup = onExit(async () => {
		await publication?.close();
		await host.dispose();
		await fixture.dispose();
	});
	const command = build ? "make -s all" : `${worker} | tail -1${horizon ? `; ${worker} | tail -2` : ""}`;
	await step("build", build ? "make -s" : `cat > a.txt <<'EOF'\nalpha\nEOF\n${worker} | tail -2`, 0);
	if (bashMutation) {
		await step("unchanged", "printf unchanged", 0);
		expect(events.some((event) => event.type === "candidate" && event.candidate.kind === "operation")).toBe(
			false,
		);
	}
	if (horizon) publication = await holdOwnedProcessPublication(fixture);
	await step(
		"edit",
		bashMutation ? "printf 'alpha\\nbeta\\n' > a.txt" : { path: "a.txt", content: "alpha\nbeta\n" },
		0,
	);
	if (publication) {
		await step("detour", "printf detour", () => publication!.ready());
		const operation = events
			.filter((event) => event.type === "candidate")
			.find((event) => event.candidate.kind === "operation")!.candidate.id;
		const states = () =>
			events
				.filter((event) => event.type === "candidate")
				.filter((event) => event.candidate.id === operation)
				.map((event) => event.state.status);
		expect(
			states(),
			JSON.stringify(
				events.filter((event) => event.type === "candidate"),
			),
		).toEqual(["running"]);
		await publication.close();
		publication = undefined;
		await expect.poll(states, { timeout: 15_000 }).toEqual(["running", "succeeded"]);
	}
	// The explicit PID taint policy permits both completed child results to be replayed.
	const measured = await step(
		"check",
		command,
		bashMutation
			? () =>
					expect
						.poll(
							() =>
								events.some(
									(event) =>
										event.type === "candidate" &&
										event.candidate.kind === "operation" &&
										event.state.status === "succeeded",
								),
							{ timeout: 15_000 },
						)
						.toBe(true)
			: horizon
				? 0
				: 3000,
		stale ? "printf 'newest\\n' > a.txt" : undefined,
	);
	expect(
		[measured.text.trim(), measured.hits, measured.hiddenMs > 0],
		JSON.stringify({
			events: events.filter((event) => event.type === "candidate"),
			metrics: fixture.backend.metrics(),
		}),
	).toEqual([
		execSync(command, { cwd: workspace, encoding: "utf8" }).trim(),
		stale ? 0 : horizon ? 2 : 1,
		!stale,
	]);
});

test.skipIf(process.platform !== "linux")(
	"aborting a confined speculative process kills detached/new-pgid descendants without hanging pipes",
	{ timeout: 30_000 },
	async () => {
		const fixture = await createLinuxProcessBenchmark(
			"pi-abort-tree-",
			"overlayfs",
			{},
			path.join(os.homedir(), ".cache", "pi-speculative-action", "abort-tree"),
		);
		let grandchildPid: number | undefined;
		const controller = new AbortController();
		await using _cleanup = onExit(async () => {
			controller.abort();
			if (grandchildPid) {
				try {
					process.kill(grandchildPid, "SIGKILL");
				} catch {
					/* Already exited. */
				}
			}
			await fixture.dispose();
		});
		await fixture.write("seed.txt", "seed\n");
		await fixture.commit("init");
		await fixture.prepare();
		const marker = `pi_spec_abort_tree_${process.pid}_${Date.now()}`;
		const command = `python3 -c 'import subprocess, sys, time; subprocess.Popen([sys.executable, "-c", "import os, time; os.setsid(); time.sleep(30)", sys.argv[1]]); time.sleep(30)' ${marker}`;
		const forked = fixture.fork(command, { signal: controller.signal });
		void forked.catch(() => undefined);
		await expect
			.poll(
				() => {
					try {
						const out = execSync(`pgrep -f "os\\.setsid\\(\\); time\\.sleep\\(30\\).*${marker}"`, {
							encoding: "utf8",
						}).trim();
						const pid = Number(out.split(/\s+/)[0]);
						if (Number.isSafeInteger(pid) && pid > 1) {
							grandchildPid = pid;
							return true;
						}
					} catch {
						/* Not spawned yet. */
					}
					return false;
				},
				{ timeout: 10_000, interval: 50 },
			)
			.toBe(true);
		const abortStarted = performance.now();
		controller.abort();
		await expect(forked).rejects.toThrow(/aborted/i);
		expect(performance.now() - abortStarted).toBeLessThan(3000);
		await expect
			.poll(
				() => {
					try {
						process.kill(grandchildPid!, 0);
						return "alive";
					} catch {
						return "dead";
					}
				},
				{ timeout: 2000, interval: 25 },
			)
			.toBe("dead");
	},
);
