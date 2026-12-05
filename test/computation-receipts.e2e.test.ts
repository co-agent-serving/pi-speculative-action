import { disposable } from "./async.ts";
import { execFile } from "node:child_process";
import { writeFile } from "node:fs/promises";
import path from "node:path";
import { promisify } from "node:util";
import { serialize } from "node:v8";
import { afterEach, describe, expect, it } from "vitest";
import {
	TaskTimeline,
	TimelineInterval,
	toolSpeedup,
} from "@earendil-works/pi-speculative-action/core";
import { ProcessReusePlanner, ProvenanceCertificateStore, type Sha256Digest } from "@earendil-works/pi-speculative-action/process-reuse";
import { temporaryDirectories } from "./filesystem.ts";

const dirs = temporaryDirectories("pi-computation-receipts-");
afterEach(dirs.dispose);

async function replay(graphs: readonly unknown[]) {
	const root = await dirs.create();
	await writeFile(path.join(root, "observations"), serialize(graphs));
	const { stdout } = await promisify(execFile)(process.execPath, [
		"test/publish-computation-receipts.ts", root,
	]);
	const keys: Sha256Digest[] = JSON.parse(stdout);
	expect(keys).toHaveLength(graphs.length);
	await using store = disposable(new ProvenanceCertificateStore(path.join(root, "store")));
	const planner = new ProcessReusePlanner({ store });
	return await Promise.all(keys.map(async (weakKey, index) => {
		const plan = await planner.plan({
			weakKey, executablePath: "/bin/tool",
			contract: { sink: "buffered", transactionalEffects: true, orderedJournal: true },
		});
		if (plan.kind === "miss") throw new Error(plan.reasons.join(", "));
		try {
			expect(plan.source).toBe("l2");
			const [output] = plan.certificate.result.journal;
			if (output?.kind !== "output") throw new Error("missing process output");
			expect(plan.artifacts.read(output.data).toString()).toBe("stdout " + index);
			return plan.certificate.result.computation;
		} finally {
			await plan.artifacts.dispose();
		}
	}));
}

it("accounts for consumed computation at Actor issue across a certificate round trip", async () => {
	const whole = new TimelineInterval(0, 100);
	const withPreparedInput = (start: number, end: number, input: TimelineInterval) =>
		new TimelineInterval(start, end, [{ computation: input, reused: true }]);
	const disjoint = new TimelineInterval(0, 10, [], [new TimelineInterval(0, 1), new TimelineInterval(9, 10)]);
	const cases: readonly [
		name: string, computation: TimelineInterval, issuedAt: number, reused: boolean,
		computeMs: number, hiddenMs: number, speedup: number,
	][] = [
		["native", whole, 0, false, 100, 0, 1],
		["complete", whole, 200, true, 100, 100, Infinity],
		["in flight", whole, 40, true, 100, 40, 100 / 60],
		["started after issue", new TimelineInterval(10, 110), 5, true, 100, 0, 1],
		["resumed tail", withPreparedInput(100, 104, new TimelineInterval(0, 6)), 4, false, 10, 4, 10 / 6],
		["disjoint segments", disjoint, 5, true, 2, 1, 2],
		["prepared input", withPreparedInput(100, 110, new TimelineInterval(10, 50)), 100, false, 50, 40, 5],
	];
	const receipts = await replay(cases.map(([, computation]) => TimelineInterval.serialize(computation)));
	for (const [index, [name, , issuedAt, reused, toolComputeMs, hiddenComputeMs, speedup]] of cases.entries()) {
		const timeline = new TaskTimeline(100);
		timeline.startToolWait(200)(450);
		const hit = reused || hiddenComputeMs > 0;
		expect(timeline.recordTool(TimelineInterval.restore(receipts[index])!, issuedAt, reused), name).toEqual({
			toolComputeMs, hiddenComputeMs, subcomputationHits: Number(hit), reusedComputeMs: hiddenComputeMs,
			...(hit ? { reused: true } : {}),
		});
		const totals = timeline.measure(450);
		expect(totals, name).toMatchObject({ toolComputeMs, hiddenComputeMs, toolWaitMs: 250 });
		expect(toolSpeedup(totals), name).toBe(speedup);
	}
});

describe("persisted computation evidence", () => {
	const reused = (computations: readonly TimelineInterval[]) =>
		new TaskTimeline(0).recordCall(
			computations.map((computation) => ({ computation, reused: true })),
			100_000,
		);

	it("roundtrips original input graphs, explicit exclusions and physical producer attribution", async () => {
		const child = new TimelineInterval(110, 150);
		const borrowed = new TimelineInterval(0, 40);
		const parent = new TimelineInterval(100, 170, [
			{ computation: child, owned: true, shared: [child] },
			{ computation: borrowed, reused: true },
			{ computation: new TimelineInterval(100, 110), overhead: true },
		]);
		TimelineInterval.producedBy(parent, {
			source: "pattern",
			mode: "whole",
			id: "parent",
		});
		TimelineInterval.producedBy(borrowed, {
			source: "drafter",
			mode: "input",
			id: "borrowed",
		});
		const inputs = [
			[child, true, "parent"],
			[borrowed, true, "borrowed"],
			[child, false, undefined],
		] as const;
		const consumers = inputs.map(([input, used]) => new TimelineInterval(300, 310, [{ computation: input, reused: used }]));
		const [parentReceipt, ...receipts] = await replay([parent, ...consumers].map((value) => TimelineInterval.serialize(value)));
		for (const [index, [, , producer]] of inputs.entries()) {
			for (const computation of [consumers[index]!, TimelineInterval.restore(receipts[index])!]) {
				expect([...TimelineInterval.reusedProducers([{ computation }])]).toEqual(producer ? [producer] : []);
				expect(TimelineInterval.reusedProducers([{ computation, overhead: true }]).size).toBe(0);
				expect(
					TimelineInterval.reusedProducers([{ computation: TimelineInterval.attempted(computation) }]).size,
				).toBe(0);
			}
		}
		const expected = {
			toolComputeMs: 100,
			hiddenComputeMs: 100,
			hiddenByMode: [
				{ source: "pattern", mode: "whole", hiddenComputeMs: 60 },
				{ source: "drafter", mode: "input", hiddenComputeMs: 40 },
			],
		};
		expect(reused([parent])).toMatchObject(expected);
		const left = TimelineInterval.restore(parentReceipt)!;
		const right = TimelineInterval.restore(parentReceipt)!;
		expect(left).not.toBe(right);
		expect(reused([left, right])).toMatchObject(expected);
		for (const roots of [
			[parent, left],
			[left, parent],
		])
			expect(reused(roots)).toMatchObject(expected);
		const graph = TimelineInterval.serialize(parent)!;
		expect(Object.isFrozen(graph)).toBe(true);
		expect(Object.isFrozen(graph.nodes.find((node) => node.id === graph.root)!.inputs)).toBe(true);
	});

	it("clips restored computation at Actor issue across clock origins", async () => {
		const offsets = [undefined, 0, 1000, -1000];
		const graph = TimelineInterval.serialize(new TimelineInterval(100, 200))!;
		const receipts = await replay(offsets.map((offset) => ({
			...graph,
			nodes: graph.nodes.map((node) => ({
				...node,
				clock: "earlier-process",
				timeOrigin: offset === undefined ? undefined : performance.timeOrigin + offset,
			})),
		})));
		for (const [index, offset] of offsets.entries()) {
			const foreign = TimelineInterval.restore(receipts[index])!;
			const timing = new TaskTimeline(0).recordCall([{ computation: foreign, reused: true }], 150, 250);
			expect(timing, `clock offset ${offset}`).toEqual({
				toolComputeMs: 100,
				hiddenComputeMs: offset === undefined || offset < 0 ? 100 : offset > 0 ? 0 : 50,
				subcomputationHits: 1,
				reusedComputeMs: offset === undefined || offset < 0 ? 100 : offset > 0 ? 0 : 50,
				reused: true,
				...(offset === undefined ? {} : { adoptionWaitMs: offset === 0 ? 50 : 100 }),
			});
			expect(TimelineInterval.serialize(foreign)?.nodes[0]?.timeOrigin).toBe(
				offset === undefined ? undefined : performance.timeOrigin + offset,
			);
		}
	});

	it("rejects malformed or cyclic graphs without issuing a successful receipt", async () => {
		const graph = TimelineInterval.serialize(new TimelineInterval(10, 50))!;
		const root = graph.nodes[0]!;
		const invalid = [
			null,
			{},
			{ ...graph, extra: true },
			{ ...graph, root: "absent" },
			...[
				[{ ...root, spans: [{ startedAt: 0, completedAt: 20 }] }],
				[{ ...root, spans: [{ startedAt: 10, completedAt: 51 }] }],
				[{ ...root, clock: undefined }],
				[{ ...root, groups: new Array(1) }],
				[root, root],
				[{ ...root, completedAt: -1 }],
				[{ ...root, startedAt: NaN }],
				[{ ...root, timeOrigin: NaN }],
				[
					{ ...root, inputs: [{ id: "child" }] },
					{ ...root, id: "child", timeOrigin: root.timeOrigin! + 1 },
				],
				[{ ...root, inputs: [{ id: root.id }] }],
				[{ ...root, inputs: [{ id: "absent" }] }],
				[{ ...root, inputs: [{ id: root.id, reused: "yes" }] }],
				...["", 1, "invalid\0id"].map((id) => [{ ...root, producer: { source: "drafter", id } }]),
			].map((nodes) => ({ ...graph, nodes })),
		];
		const replayed = await replay([...invalid, graph]);
		const collected = await TimelineInterval.collect(() => {
			expect(replayed.slice(0, -1)).toEqual(invalid.map(() => undefined));
			for (const value of invalid) expect(TimelineInterval.restore(value)).toBeUndefined();
			expect(TimelineInterval.restore(replayed.at(-1))).toBeDefined();
		});
		expect(collected.dependencies).toEqual([]);
	});
});
