import path from "node:path";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { appendFile, writeFile } from "node:fs/promises";
import { afterEach, expect, test } from "vitest";
import { openRunJournal } from "../bench/run-journal.ts";
import type { ToolComputationTiming } from "../src/task-timing.ts";
import { temporaryDirectories } from "./filesystem.ts";

const dirs = temporaryDirectories("pi-journal-");
afterEach(dirs.dispose);

async function recoverRun(file: string) {
	const { stdout } = await promisify(execFile)(process.execPath, [
		"bench/run-journal.ts", file,
	], { maxBuffer: 4 * 1024 * 1024 });
	return JSON.parse(stdout);
}

test("recovers an interrupted tool wait without inventing compute or hidden time", async () => {
	const file = path.join(await dirs.create(), "run.jsonl");
	const journal = openRunJournal(file, "instance", "commit");
	const args = { path: "tests", pattern: "missing" };
	journal.write({ topic: "tool_start", id: "first", tool: "grep", args });
	journal.write({ topic: "timeout" });
	journal.close();
	await appendFile(file, '{"topic":"tool_end"');
	expect(await recoverRun(file)).toMatchObject({
		implementationCommit: "commit", ended: false, timedOut: true, starts: 1, timedCalls: 0,
		toolComputeMs: null, hiddenComputeMs: null, hiddenFraction: null,
		calls: [{ id: "first", args, completed: false, waitMs: expect.any(Number), hiddenComputeMs: null }],
	});
});

async function writeJournal(records: readonly object[]) {
	const file = path.join(await dirs.create(), "run.jsonl");
	const header = { at: 0, topic: "run_start", instance: "sample", implementationCommit: "sample" };
	await writeFile(file, [header, ...records].map((record) => JSON.stringify(record) + "\n").join(""));
	return file;
}

const start = (id: string, at: number, args = { path: id }) => ({ topic: "tool_start", tool: "read", id, at, args });
const end = (id: string, at: number) => ({ topic: "tool_end", tool: "read", id, at });
const settled = (id: string, at: number, computation: ToolComputationTiming, source?: string) => ({
	topic: "host", at,
	event: {
		type: "actor_action",
		settlement: {
			actorAction: { id },
			provider: source ? { kind: "speculative", candidateID: id + "-producer" } : { kind: "actor" },
		},
		candidate: source ? { source } : undefined,
		computation,
	},
});

test("recovers interleaved calls in issue order and sums only paired timing evidence", async () => {
	const file = await writeJournal([
		start("first", 1), start("second", 2), end("second", 5),
		settled("second", 6, { toolComputeMs: 10, hiddenComputeMs: 9 }, "drafter"),
		end("first", 10), settled("first", 11, { toolComputeMs: 90, hiddenComputeMs: 1 }),
		start("partial", 12), start("pending", 14),
		settled("partial", 18, { toolComputeMs: 40, hiddenComputeMs: 5, hiddenComputeIncomplete: true }),
		end("partial", 19), { topic: "timeout", at: 24 },
	]);
	await appendFile(file, '{"topic":"run_end","at":99}');
	expect(await recoverRun(file)).toMatchObject({
		ended: false, timedOut: true, starts: 4, timedCalls: 2, hits: 1,
		toolComputeMs: 100, hiddenComputeMs: 10, hiddenFraction: 0.1,
		calls: [
			{ id: "first", completed: true, waitMs: 9, provider: { kind: "actor" } },
			{ id: "second", completed: true, waitMs: 3, source: "drafter", provider: { candidateID: "second-producer" } },
			{ id: "partial", completed: true, waitMs: 7, toolComputeMs: 40, hiddenComputeMs: null },
			{ id: "pending", completed: false, waitMs: 10, toolComputeMs: null, hiddenComputeMs: null },
		],
	});
});

test("preserves measured zero and rejects corruption in a completed record", async () => {
	const args = { path: "abc世界".repeat(24000) };
	const file = await writeJournal([
		start("empty", 2, args), end("empty", 3), settled("empty", 4, { toolComputeMs: 0, hiddenComputeMs: 0 }),
	]);
	expect(await recoverRun(file)).toMatchObject({
		timedCalls: 1, toolComputeMs: 0, hiddenComputeMs: 0, hiddenFraction: null, calls: [{ args }],
	});
	await appendFile(file, '{"topic":}\n{"topic":"run_end","at":5}\n');
	await expect(recoverRun(file)).rejects.toThrow();
});

test("excludes invalid counters from recovered totals and preserves the other measurement", async () => {
	const corrupt = settled("string", 2, { toolComputeMs: 12, hiddenComputeMs: 5 });
	const file = await writeJournal([
		start("string", 1),
		{ ...corrupt, event: { ...corrupt.event, computation: { toolComputeMs: "12", hiddenComputeMs: 5 } } },
		start("negative", 3), settled("negative", 4, { toolComputeMs: 20, hiddenComputeMs: -1 }),
	]);
	expect(await recoverRun(file)).toMatchObject({
		timedCalls: 0, toolComputeMs: null, hiddenComputeMs: null, hiddenFraction: null,
		calls: [{ toolComputeMs: null, hiddenComputeMs: 5 }, { toolComputeMs: 20, hiddenComputeMs: null }],
	});
});
