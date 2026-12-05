import { expect, test } from "vitest";
import { summarizeSuite, type SuiteBenchmarkRun, type SuiteBenchmarkSummary } from "../bench/suite-report.ts";

test("suite estimates pool only measured computation and keep incomplete evidence in diagnostics", () => {
	const run = (instance: string, sample: Partial<SuiteBenchmarkSummary>): SuiteBenchmarkRun => ({
		instance, repeat: 0, output: instance,
		summary: {
			actualEndToEndMs: 500, toolWaitMs: 200, actorActions: 1, speculativeHits: 1,
			actorCost: 0, drafterCost: 0, patchCandidate: true, patchClean: true,
			timedOut: false, turnLimitReached: false, changedFiles: ["a"], coveredGoldFiles: ["a"],
			...sample,
		},
	});
	const report = summarizeSuite([
		run("fully-hidden", { toolComputeMs: 10, hiddenComputeMs: 10 }),
		run("zero-hits", { toolComputeMs: 90, hiddenComputeMs: 0, actorActions: 9, speculativeHits: 0 }),
		run("incomplete", { toolComputeMs: 40, hiddenComputeMs: 25, hiddenComputeIncomplete: true }),
		run("missing-total", { hiddenComputeMs: 3 }),
	]);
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
