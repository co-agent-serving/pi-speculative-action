import { execFile } from "node:child_process";
import { copyFile, mkdir, readFile, symlink, writeFile } from "node:fs/promises";
import path from "node:path";
import { promisify } from "node:util";
import { afterEach, expect, test } from "vitest";
import type { SuiteBenchmarkSummary } from "../bench/suite-report.ts";
import { temporaryDirectories } from "./filesystem.ts";

const dirs = temporaryDirectories("pi-suite-report-");
afterEach(dirs.dispose);

test("the suite CLI pools only measured computation and publishes incomplete evidence in its report", async () => {
	const root = await dirs.create();
	const bench = path.join(root, "bench");
	await mkdir(bench);
	await writeFile(path.join(root, "package.json"), '{"type":"module"}');
	for (const directory of ["src", "node_modules"])
		await symlink(path.resolve(directory), path.join(root, directory), process.platform === "win32" ? "junction" : "dir");
	for (const file of ["suite.ts", "suite-report.ts", "pattern-options.ts"])
		await copyFile(path.resolve("bench", file), path.join(bench, file));

	// Replay the independent benchmark worker's result files through the unmodified suite runner.
	await writeFile(path.join(bench, "run.ts"), `
		import { copyFile } from "node:fs/promises";
		const option = name => process.argv[process.argv.indexOf(name) + 1];
		await copyFile(new URL(option("--instance") + ".json", import.meta.url), option("--output"));
	`);
	const samples = {
		"fully-hidden": { toolComputeMs: 10, hiddenComputeMs: 10 },
		"zero-hits": { toolComputeMs: 90, hiddenComputeMs: 0, actorActions: 9, speculativeHits: 0 },
		incomplete: { toolComputeMs: 40, hiddenComputeMs: 25, hiddenComputeIncomplete: true },
		"missing-total": { hiddenComputeMs: 3 },
	} satisfies Record<string, Partial<SuiteBenchmarkSummary>>;
	await writeFile(path.join(bench, "suite.json"), JSON.stringify({ evidence: Object.keys(samples) }));
	for (const [instance, sample] of Object.entries(samples))
		await writeFile(path.join(bench, instance + ".json"), JSON.stringify({
			metadata: { implementationCommit: "fixture" },
			summary: {
				actualEndToEndMs: 500, toolWaitMs: 200, actorActions: 1, speculativeHits: 1,
				actorCost: 0, drafterCost: 0, patchCandidate: true, patchClean: true,
				timedOut: false, turnLimitReached: false, changedFiles: ["a"], coveredGoldFiles: ["a"],
				...sample,
			},
		}));
	const output = path.join(root, "results");
	const { stdout } = await promisify(execFile)(process.execPath, [
		path.join(bench, "suite.ts"), "--suite", "evidence", "--output-root", output,
	], { cwd: root });
	const reportFile = path.join(output, "suite-result.json");
	const report = JSON.parse(await readFile(reportFile, "utf8"));
	expect(JSON.parse(stdout)).toEqual({ output: reportFile, ...report });
	expect(report.pooled).toMatchObject({
		runs: 2, hitRate: 1 / 10, toolComputeMs: 100, hiddenComputeMs: 10, toolSpeedup: 100 / 90,
	});
	expect(report.unmeasuredRuns).toBe(2);
	expect(report.invalidRuns).toMatchObject([
		{ instance: "incomplete", reasons: ["unavailable_timing"] },
		{ instance: "missing-total", reasons: ["unavailable_timing"] },
	]);
	expect(report.diagnostics).toMatchObject({ toolWaitMs: 800, hiddenComputeMs: 38, hiddenComputeIncomplete: true });
});
