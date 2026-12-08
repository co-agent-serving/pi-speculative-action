import { createServer, type ServerResponse } from "node:http";
import { text } from "node:stream/consumers";
import type { AddressInfo } from "node:net";
import { disposable } from "./async.ts";
import { writeFile } from "node:fs/promises";
import path from "node:path";
import { createReadTool } from "@earendil-works/pi-coding-agent";
import { temporaryDirectories } from "./filesystem.ts";
import { systemHost } from "./agent-system-fixture.ts";
import { afterEach, expect, test, vi } from "vitest";
import { SelfSpeculationCoordinator, createActorForkPlanSource, normalizeSelfSpeculationSettings } from "../src/self-speculation.ts";
import { SpeculativeConfiguration } from "../src/config-schema.ts";
import { PI_ACTION_SEMANTICS } from "../src/action-semantics.ts";
import { testModel } from "./model.ts";

afterEach(() => vi.unstubAllEnvs());

const defaults = normalizeSelfSpeculationSettings({ enabled: true, forkTransport: "sidecar", forkMaxAttempts: 1 });
const delta = { type: "text_delta" as const, contentIndex: 0, delta: "Inspect the file.", partial: undefined as never };

type SidecarRequest<T> = { path: string; auth?: string; body: T };
async function sidecar<T = Record<string, unknown>>(
	handle: (request: SidecarRequest<T>, response: ServerResponse) => void,
) {
	const server = createServer(async (request, response) => {
		response.setHeader("content-type", "application/json");
		handle({ path: request.url!, auth: request.headers.authorization, body: JSON.parse(await text(request) || "{}") as T }, response);
	});
	await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
	return {
		endpoint: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
		closeConnections: () => server.closeAllConnections(),
		async [Symbol.asyncDispose]() {
			server.closeAllConnections();
			await server[Symbol.asyncDispose]();
		},
	};
}

function forkReply(file: string, minimumProbability = 0.99) {
	const candidate = {
		sources: ["self-speculation"],
		tool_calls: [{ name: "read", arguments: { path: file } }],
		fork: { logprobs: { token_count: 2, mean: -0.03, tool_name: { minimum_probability: minimumProbability } } },
	};
	return JSON.stringify({ details: { bundle: { candidates: [candidate] } } });
}
const capabilities = JSON.stringify({ capabilities: { fork: true, logprobs: true, provider: true } });

test("verified token batches change the probabilities sent to a sidecar and expire across turns", async () => {
	type Candidate = { id: string; score: { decoder_acceptance_probability: number } };
	let received = Promise.withResolvers<Candidate>();
	let verified: { drafted_tokens: number; accepted_tokens: number; candidate_id: string } | undefined;
	await using http = await sidecar<{ candidates: Candidate[] }>(({ path, body }, response) => {
		if (path === defaults.candidatePath) received.resolve(body.candidates[0]!);
		response.end(JSON.stringify(path === defaults.capabilitiesPath ? { capabilities: { candidates: true } } :
			path === defaults.clearPath ? { verification: { steps: verified ? [verified] : [] } } : {}));
	});
	await using coordinator = disposable(new SpeculativeConfiguration({ prediction: {
		calibrationWindow: 3, decoderEvidenceCapacity: 2, decoderEvidenceMinimum: 1,
	} }).run(() => new SelfSpeculationCoordinator({ settings: () => ({ ...defaults, endpoint: http.endpoint }) })));
	let sequence = 0;
	const sample = async (source: string, trials?: number, successes = 0) => {
		const turnID = String(++sequence);
		const input = { path: "file.txt" };
		received = Promise.withResolvers<Candidate>();
		coordinator.startTurn(turnID, testModel(), { messages: [] }, sequence);
		coordinator.addCandidate({
			sessionID: "session", turnID, tool: "read", source, actionID: turnID, proposalID: turnID,
			targetDecision: sequence, lastDecision: sequence, input,
			predictedAction: PI_ACTION_SEMANTICS.buildKey("read", input, process.cwd())!,
		});
		coordinator.decorateActorPayload({});
		const candidate = await received.promise;
		verified = trials === undefined ? undefined : {
			drafted_tokens: trials, accepted_tokens: successes, candidate_id: candidate.id,
		};
		const before = coordinator.snapshot().verificationRequests;
		coordinator.endTurn();
		await expect.poll(() => coordinator.snapshot().verificationRequests).toBe(before + 1);
		return candidate.score.decoder_acceptance_probability;
	};
	expect(await sample("cold", 20, 20)).toBe(0.5);
	expect(await sample("active", 2, 2)).toBe(0.5);
	await sample("active", 2, 2);
	expect(await sample("active", 2)).toBeCloseTo(5 / 6);
	await sample("active", 2);
	await sample("active", 2);
	expect(coordinator.snapshot()).toMatchObject({ decoderEvidenceContexts: 1, decoderVerificationSteps: 3 });
	expect(await sample("cold")).toBe(0.5);
	expect(await sample("active")).toBeCloseTo(1 / 8);
	for (let i = 0; i < 20; i++) await sample("source-" + i, 1, 1);
	expect(coordinator.snapshot()).toMatchObject({ decoderEvidenceContexts: 3, decoderVerificationSteps: 3 });
	expect(await sample("active")).toBe(0.5);
});

test.each(["valid", "low confidence", "HTTP failure"])(
	"runs a sidecar fork over HTTP and drains the request (%s)",
	async (mode) => {
		const requests: SidecarRequest<Record<string, unknown>>[] = [];
		await using http = await sidecar((request, response) => {
			requests.push(request);
			if (request.path !== defaults.forkPath) response.end(capabilities);
			else if (mode === "HTTP failure") response.writeHead(503).end("{}");
			else response.end(forkReply("notes.txt", mode === "low confidence" ? 0.1 : 0.95));
		});
		vi.stubEnv("PI_TEST_SIDECAR_TOKEN", "test-only-token");
		const settings = { ...defaults, endpoint: http.endpoint, apiKeyEnv: "PI_TEST_SIDECAR_TOKEN" };
		await using coordinator = disposable(new SelfSpeculationCoordinator({
			settings: () => settings,
			requestID: () => "actor-request",
		}));
		coordinator.startTurn(
			"turn",
			testModel("actor", { baseUrl: "https://hosted.example.invalid/v1" }),
			{ messages: [] },
			1,
		);
		const batches = coordinator.actorForkPlanSource.waitForBatches("turn", new AbortController().signal);
		const payload = {
			model: "actor",
			messages: [{ role: "user", content: "inspect notes" }],
		};
		expect(coordinator.decorateActorPayload(payload)).toEqual(payload);
		coordinator.observeActorOutput(delta);
		const calls = (await batches).flatMap((batch) =>
			batch.calls.map(({ tool, input }) => ({ tool, input })),
		);
		expect(calls).toEqual(mode === "valid" ? [{ tool: "read", input: { path: "notes.txt" } }] : []);
		await coordinator.dispose();
		const fork = requests.find((request) => request.path === settings.forkPath);
		expect(fork?.body).toMatchObject({
			request_id: "actor-request",
			context: { provider_payload: payload },
		});
		expect(requests.map(({ body }) => Object.hasOwn(body, "version"))).not.toContain(true);
		expect(requests.every((request) => request.auth === "Bearer test-only-token")).toBe(true);
		expect(requests.at(-1)).toMatchObject({
			path: settings.clearPath,
			body: { request_id: "actor-request" },
		});
	},
);

test.each(["resolve", "reject"])(
	"a late HTTP %s leaves the replacement request as the only fork the Actor consumes",
	async (outcome) => {
		const roots = temporaryDirectories("pi-sidecar-replacement-");
		const cwd = await roots.create();
		const first = Promise.withResolvers<ServerResponse>();
		const second = Promise.withResolvers<ServerResponse>();
		const drained = Promise.withResolvers<void>();
		const aborted = Promise.withResolvers<void>();
		await using http = await sidecar(({ path, body }, response) => {
			if (path === defaults.forkPath) {
				(body.request_id === "first" ? first : second).resolve(response);
			} else {
				if (path === defaults.clearPath && body.request_id === "first") drained.resolve();
				response.end(capabilities);
			}
		});
		const settings = { ...defaults, endpoint: http.endpoint };
		const coordinator = new SelfSpeculationCoordinator({
			settings: () => settings,
			fetch(url, init) {
				if (String(url).endsWith(settings.forkPath) && JSON.parse(String(init?.body)).request_id === "first") {
					// The accepted remote request can complete despite local cancellation.
					init!.signal!.addEventListener("abort", () => aborted.resolve(), { once: true });
					return fetch(url, { ...init, signal: undefined });
				}
				return fetch(url, init);
			},
		});
		const host = systemHost(cwd, [createReadTool(cwd)], {
			actorForkPlanSource: coordinator.actorForkPlanSource,
		}, { selfSpeculation: settings });
		host.host.runtime.subscribe({
			prediction_settled: (feedback) => coordinator.observePredictionSettlement(feedback),
		});
		const start = async (requestID: string, revision: number) => {
			coordinator.startTurn("same", testModel("actor"), { messages: [] }, revision);
			await host.start("same");
			coordinator.decorateActorPayload({ request_id: requestID });
			coordinator.observeActorOutput(delta);
		};

		try {
			await writeFile(path.join(cwd, "old.txt"), "obsolete contents");
			await writeFile(path.join(cwd, "current.txt"), "replacement contents");
			await start("first", 1);
			const obsolete = await first.promise;
			const oldBatch = coordinator.actorForkPlanSource.waitForBatches("same", new AbortController().signal);
			await start("second", 2);
			const replacement = await second.promise;
			await aborted.promise;
			await expect(oldBatch).resolves.toEqual([]);
			if (outcome === "reject") obsolete.writeHead(503);
			obsolete.end(forkReply("old.txt"));
			// Clear is issued after the original request and its settlement handler finish.
			await drained.promise;
			replacement.end(forkReply("current.txt"));
			const batch = await coordinator.actorForkPlanSource.waitForBatches("same", new AbortController().signal);
			expect(batch.flatMap(group => group.calls.map(call => call.input))).toEqual([{ path: "current.txt" }]);
			await host.ready(["current.txt"], "self-speculation");
			settings.enabled = false;
			coordinator.reset();
			expect(await host.execute("read", { path: "current.txt" })).toMatchObject({
				content: [{ type: "text", text: "replacement contents" }],
			});
			expect(host.fallbacks).toEqual([]);
			expect(coordinator.snapshot().actionEvidenceObservations).toBe(1);
			expect(host.completed(undefined, "self-speculation").map(event => JSON.parse(event.candidate.predictedAction).input))
				.toEqual([{ path: "current.txt", offset: 1 }]);
		} finally {
			http.closeConnections();
			coordinator.endTurn();
			await Promise.all([host.dispose(), coordinator.dispose()]);
			await roots.dispose();
		}
	},
);

test("retries after HTTP 422 and low whole-call confidence, reuses cached context, and refines on thinking_end", async () => {
	const forkBodies: Record<string, unknown>[] = [];
	let calls = 0;
	await using http = await sidecar((request, response) => {
		if (request.path === defaults.capabilitiesPath) {
			response.end(JSON.stringify({ capabilities: { fork: true, logprobs: true, provider: true }, cached_context: true }));
			return;
		}
		if (request.path !== defaults.forkPath) {
			response.end("{}");
			return;
		}
		forkBodies.push(request.body);
		calls++;
		if (calls === 1) {
			response.writeHead(422).end(JSON.stringify({ detail: "no complete tool call" }));
			return;
		}
		if (calls === 2) {
			// High tool_name prob (0.94) but poor whole-call mean (-0.16 -> exp 0.852) must be rejected.
			response.end(JSON.stringify({
				details: { bundle: { candidates: [{
					sources: ["self-speculation"],
					tool_calls: [{ name: "read", arguments: { path: "wrong.txt" } }],
					fork: { logprobs: { token_count: 10, mean: -0.16, tool_name: { minimum_probability: 0.94 } } },
				}] } },
			}));
			return;
		}
		response.end(forkReply(calls === 3 ? "first.txt" : "refined.txt", 0.96));
	});
	const roots = temporaryDirectories("pi-sidecar-refine-");
	const cwd = await roots.create();
	const settings = normalizeSelfSpeculationSettings({
		enabled: true,
		endpoint: http.endpoint,
		forkTransport: "sidecar",
		forkMaxAttempts: 5,
		forkRetryStreamUpdates: 2,
		forkBoundaryStreamUpdates: 1,
	});
	const coordinator = new SelfSpeculationCoordinator({ settings: () => settings, requestID: () => "req-refine" });
	const host = systemHost(cwd, [createReadTool(cwd)], {
		actorForkPlanSource: coordinator.actorForkPlanSource,
	}, { selfSpeculation: settings });
	try {
		await writeFile(path.join(cwd, "first.txt"), "first");
		await writeFile(path.join(cwd, "refined.txt"), "refined");
		coordinator.startTurn("t1", testModel("actor"), { messages: [] }, 1);
		await expect.poll(() => calls === 0).toBe(true);
		await host.start("t1");
		const payload = { model: "actor", messages: [{ role: "user", content: "read refined" }] };
		coordinator.decorateActorPayload(payload);
		const thinkDelta = { type: "thinking_delta" as const, contentIndex: 0, delta: "a", partial: undefined as never };
		// Attempt 1 (chunk 1) -> 422 (non-fatal); next backoff = 2 * 2^0 = 2 (retryAt 3)
		coordinator.observeActorOutput(thinkDelta);
		await expect.poll(() => forkBodies.length).toBe(1);
		// Attempt 2 (chunk 3) -> rejected by whole-call geometric confidence; next backoff = 2 * 2^1 = 4 (retryAt 7)
		for (let i = 0; i < 2; i++) coordinator.observeActorOutput(thinkDelta);
		await expect.poll(() => forkBodies.length).toBe(2);
		// Attempt 3 (chunk 7) -> emits first.txt without settling
		for (let i = 0; i < 4; i++) coordinator.observeActorOutput(thinkDelta);
		await expect.poll(() => forkBodies.length).toBe(3);
		await host.ready(["first.txt"], "self-speculation");
		// Attempt 4 triggered immediately at thinking_end and survives immediate toolcall_start -> emits refined.txt
		coordinator.observeActorOutput(thinkDelta);
		coordinator.observeActorOutput({ type: "thinking_end", contentIndex: 0, content: "aaaaaaaa", partial: undefined as never });
		coordinator.observeActorOutput({ type: "toolcall_start", contentIndex: 1, partial: undefined as never });
		await expect.poll(() => forkBodies.length).toBe(4);
		await host.ready(["refined.txt"], "self-speculation");
		expect(forkBodies[0]!.context).toEqual({ provider_payload: payload });
		expect(forkBodies[1]!.context).toEqual({});
		expect(await host.execute("read", { path: "refined.txt" })).toMatchObject({
			content: [{ type: "text", text: "refined" }],
		});
		expect(host.fallbacks).toEqual([]);
	} finally {
		http.closeConnections();
		coordinator.endTurn();
		await Promise.all([host.dispose(), coordinator.dispose()]);
		await roots.dispose();
	}
});

test("supersedes a stale in-flight early thinking probe when thinking_end arrives", async () => {
	const first = Promise.withResolvers<ServerResponse>();
	const second = Promise.withResolvers<ServerResponse>();
	const aborted = Promise.withResolvers<void>();
	let calls = 0;
	await using http = await sidecar((request, response) => {
		if (request.path === defaults.capabilitiesPath) {
			response.end(JSON.stringify({ capabilities: { fork: true, logprobs: true, provider: true }, cached_context: true }));
			return;
		}
		if (request.path !== defaults.forkPath) {
			response.end("{}");
			return;
		}
		calls++;
		(calls === 1 ? first : second).resolve(response);
	});
	const roots = temporaryDirectories("pi-sidecar-supersede-");
	const cwd = await roots.create();
	const settings = normalizeSelfSpeculationSettings({
		enabled: true,
		endpoint: http.endpoint,
		forkTransport: "sidecar",
		forkMaxAttempts: 5,
		forkRetryStreamUpdates: 3,
		forkBoundaryStreamUpdates: 1,
	});
	const coordinator = new SelfSpeculationCoordinator({
		settings: () => settings,
		requestID: () => "req-supersede",
		fetch(url, init) {
			if (String(url).endsWith(settings.forkPath) && calls === 0) {
				init?.signal?.addEventListener("abort", () => aborted.resolve(), { once: true });
			}
			return fetch(url, init);
		},
	});
	const host = systemHost(cwd, [createReadTool(cwd)], {
		actorForkPlanSource: coordinator.actorForkPlanSource,
	}, { selfSpeculation: settings });
	try {
		await writeFile(path.join(cwd, "stale.txt"), "stale");
		await writeFile(path.join(cwd, "final.txt"), "final");
		coordinator.startTurn("t1", testModel("actor"), { messages: [] }, 1);
		await host.start("t1");
		coordinator.decorateActorPayload({ model: "actor", messages: [] });
		const thinkDelta = { type: "thinking_delta" as const, contentIndex: 0, delta: "x", partial: undefined as never };
		// Attempt 1 starts at chunk 1 and stalls.
		coordinator.observeActorOutput(thinkDelta);
		const stalled = await first.promise;
		// 3 more thinking chunks arrive (>= retryStreamUpdates=3), then thinking_end + toolcall_start.
		for (let i = 0; i < 3; i++) coordinator.observeActorOutput(thinkDelta);
		coordinator.observeActorOutput({ type: "thinking_end", contentIndex: 0, content: "xxxx", partial: undefined as never });
		coordinator.observeActorOutput({ type: "toolcall_start", contentIndex: 1, partial: undefined as never });
		await aborted.promise;
		const fresh = await second.promise;
		stalled.end(forkReply("stale.txt", 0.96));
		fresh.end(forkReply("final.txt", 0.96));
		await host.ready(["final.txt"], "self-speculation");
		expect(await host.execute("read", { path: "final.txt" })).toMatchObject({
			content: [{ type: "text", text: "final" }],
		});
		expect(host.fallbacks).toEqual([]);
	} finally {
		http.closeConnections();
		coordinator.endTurn();
		await Promise.all([host.dispose(), coordinator.dispose()]);
		await roots.dispose();
	}
});

test("mid-thinking agreement does not suppress later paragraph-boundary or thinking_end probes and weights whole-call confidence", async () => {
	const forkSnapshots: Array<{ attempt: number; reasoning: string }> = [];
	let calls = 0;
	await using http = await sidecar((request, response) => {
		if (request.path === defaults.capabilitiesPath) {
			response.end(JSON.stringify({ capabilities: { fork: true, logprobs: true, provider: true }, cached_context: true }));
			return;
		}
		if (request.path !== defaults.forkPath) {
			response.end("{}");
			return;
		}
		calls++;
		const snap = request.body.snapshot as { attempt: number; reasoning: string };
		forkSnapshots.push({ attempt: snap.attempt, reasoning: snap.reasoning });
		if (calls <= 2) {
			// Two identical early guesses during thinking must NOT permanently settle before thinking finishes.
			response.end(forkReply("early.txt", 0.96));
			return;
		}
		// Multi-tool split (tool_name=0.80) with strong whole-call mean (-0.03 -> 0.970): 0.80^0.25 * 0.970^0.75 = 0.925 >= 0.90.
		if (calls === 4) {
			// Transient HTTP 503 must not permanently settle probing before thinking_end.
			response.writeHead(503, { "content-type": "application/json" });
			response.end(JSON.stringify({ error: "busy" }));
			return;
		}
		response.end(forkReply(calls === 3 ? "intent.txt" : "end.txt", 0.80));
	});
	const roots = temporaryDirectories("pi-sidecar-intent-");
	const cwd = await roots.create();
	const settings = normalizeSelfSpeculationSettings({
		enabled: true,
		endpoint: http.endpoint,
		forkTransport: "sidecar",
		forkMaxAttempts: 12,
		forkRetryStreamUpdates: 10,
		forkBoundaryStreamUpdates: 1,
	});
	const coordinator = new SelfSpeculationCoordinator({ settings: () => settings, requestID: () => "req-intent" });
	const host = systemHost(cwd, [createReadTool(cwd)], {
		actorForkPlanSource: coordinator.actorForkPlanSource,
	}, { selfSpeculation: settings });
	try {
		await writeFile(path.join(cwd, "early.txt"), "early");
		await writeFile(path.join(cwd, "intent.txt"), "intent");
		await writeFile(path.join(cwd, "end.txt"), "end");
		coordinator.startTurn("t1", testModel("actor"), { messages: [] }, 1);
		await host.start("t1");
		coordinator.decorateActorPayload({ model: "actor", messages: [] });
		const think = (text: string) =>
			coordinator.observeActorOutput({ type: "thinking_delta", contentIndex: 0, delta: text, partial: undefined as never });
		// Attempt 1 (chunk 1) -> early.txt
		think("hmm ");
		await expect.poll(() => forkSnapshots.length).toBe(1);
		await host.ready(["early.txt"], "self-speculation");
		// Attempt 2 (chunk 11, retryAt=1+10=11) -> same early.txt (must NOT settle during active thinking!)
		for (let i = 0; i < 10; i++) think("word ");
		await expect.poll(() => forkSnapshots.length).toBe(2);
		// Next scheduled periodic probe would be at chunk 11 + 10*2 = 31.
		// Emit 10 chunks ending with a language-agnostic paragraph break at chunk 21 -> triggers Attempt 3 early!
		for (let i = 0; i < 9; i++) think("still thinking ");
		think("step complete.\n\n");
		await expect.poll(() => forkSnapshots.length).toBe(3);
		await host.ready(["intent.txt"], "self-speculation");
		// Attempt 4 at chunk 21 + 40 = 61 hits transient HTTP 503 and must NOT kill thinking_end Attempt 5.
		for (let i = 0; i < 40; i++) think("more ");
		await expect.poll(() => forkSnapshots.length).toBe(4);
		await expect.poll(() => coordinator.snapshot().failures).toBe(1);
		// thinking_end still fires Attempt 5 even after stabilization, intent trigger, and transient 503.
		think(" done");
		coordinator.observeActorOutput({ type: "thinking_end", contentIndex: 0, content: "", partial: undefined as never });
		coordinator.observeActorOutput({ type: "toolcall_start", contentIndex: 1, partial: undefined as never });
		await expect.poll(() => forkSnapshots.length).toBe(5);
		await host.ready(["end.txt"], "self-speculation");
		expect(await host.execute("read", { path: "end.txt" })).toMatchObject({
			content: [{ type: "text", text: "end" }],
		});
		expect(host.fallbacks).toEqual([]);
	} finally {
		http.closeConnections();
		coordinator.endTurn();
		await Promise.all([host.dispose(), coordinator.dispose()]);
		await roots.dispose();
	}
});

test("reuses prewarmed context on attempt 1 with max_calls=1, falls back on 422, and avoids aborting in-flight intent probes", async () => {
	const forkBodies: Record<string, unknown>[] = [];
	const secondStarted = Promise.withResolvers<ServerResponse>();
	let calls = 0;
	let aborted = 0;
	await using http = await sidecar((request, response) => {
		if (request.path === defaults.capabilitiesPath) {
			response.end(
				JSON.stringify({
					capabilities: { fork: true, logprobs: true, provider: true },
					cached_context: true,
					prewarmed_context: true,
				}),
			);
			return;
		}
		if (request.path !== defaults.forkPath) {
			response.end("{}");
			return;
		}
		forkBodies.push(request.body);
		calls++;
		if (calls === 1) {
			// Simulate missing prewarm on attempt 1 -> client must fall back to full provider_payload on attempt 2.
			response.writeHead(422).end(JSON.stringify({ detail: "context not prewarmed" }));
			return;
		}
		if (calls === 2) {
			secondStarted.resolve(response);
			return;
		}
		response.end(forkReply("intent-after-complete.txt", 0.96));
	});
	const roots = temporaryDirectories("pi-sidecar-prewarm-");
	const cwd = await roots.create();
	const settings = normalizeSelfSpeculationSettings({
		enabled: true,
		endpoint: http.endpoint,
		forkTransport: "sidecar",
		forkMaxAttempts: 5,
		forkRetryStreamUpdates: 2,
		forkBoundaryStreamUpdates: 1,
	});
	const coordinator = new SelfSpeculationCoordinator({
		settings: () => settings,
		requestID: () => "req-prewarm",
		fetch(url, init) {
			if (String(url).endsWith(settings.forkPath)) {
				init?.signal?.addEventListener("abort", () => {
					aborted++;
				}, { once: true });
			}
			return fetch(url, init);
		},
	});
	const host = systemHost(
		cwd,
		[createReadTool(cwd)],
		{ actorForkPlanSource: coordinator.actorForkPlanSource },
		{ selfSpeculation: settings },
	);
	try {
		await writeFile(path.join(cwd, "in-flight.txt"), "in-flight");
		await writeFile(path.join(cwd, "intent-after-complete.txt"), "after");
		const sameOriginModel = { ...testModel("actor"), baseUrl: `${http.endpoint}/v1` };
		coordinator.startTurn("t1", sameOriginModel, { messages: [] }, 1);
		// Wait for capabilities negotiation to populate prewarmedContext=true.
		await new Promise((resolve) => setTimeout(resolve, 40));
		await host.start("t1");
		const payload = { model: "actor", messages: [{ role: "user", content: "read file" }] };
		coordinator.decorateActorPayload(payload);
		const think = (text: string) =>
			coordinator.observeActorOutput({
				type: "thinking_delta",
				contentIndex: 0,
				delta: text,
				partial: undefined as never,
			});
		// Attempt 1 omits context thanks to prewarmed_context=true and requests default max_calls.
		think("hmm ");
		await expect.poll(() => forkBodies.length).toBe(1);
		expect(forkBodies[0]!.context).toEqual({});
		expect((forkBodies[0]!.options as Record<string, unknown>).max_calls).toBe(defaults.forkMaxCalls);
		expect((forkBodies[0]!.options as Record<string, unknown>).async_feedback).toBe(true);
		// Attempt 2 falls back to full provider_payload after attempt 1 returned 422.
		think("a");
		think("b");
		const inFlight = await secondStarted.promise;
		expect(forkBodies[1]!.context).toEqual({ provider_payload: payload });
		// Emit a paragraph break while Attempt 2 is still in-flight: must NOT abort Attempt 2.
		for (let i = 0; i < 8; i++) think("more ");
		think("next paragraph.\n\n");
		expect(aborted).toBe(0);
		// Completing Attempt 2 emits its result and immediately fires Attempt 3 with cached empty context.
		inFlight.end(forkReply("in-flight.txt", 0.96));
		await expect.poll(() => forkBodies.length).toBe(3);
		expect(forkBodies[2]!.context).toEqual({});
		await host.ready(["in-flight.txt", "intent-after-complete.txt"], "self-speculation");
		expect(aborted).toBe(0);
	} finally {
		http.closeConnections();
		coordinator.endTurn();
		await Promise.all([host.dispose(), coordinator.dispose()]);
		await roots.dispose();
	}
});

test("fires 0-chunk pre-stream fork after decorateActorPayload and skips self-speculation-only /candidates echo", async () => {
	const forkBodies: Record<string, unknown>[] = [];
	const candidateBodies: Record<string, unknown>[] = [];
	await using http = await sidecar((request, response) => {
		if (request.path === defaults.capabilitiesPath) {
			response.end(JSON.stringify({
				capabilities: { fork: true, candidates: true, logprobs: true, provider: true },
				cached_context: true,
				prewarmed_context: true,
			}));
			return;
		}
		if (request.path === defaults.candidatePath) {
			candidateBodies.push(request.body);
			response.end("{}");
			return;
		}
		if (request.path === defaults.forkPath) {
			forkBodies.push(request.body);
			response.end(forkReply("prestream.txt", 0.96));
			return;
		}
		response.end("{}");
	});
	const roots = temporaryDirectories("pi-sidecar-prestream-");
	const cwd = await roots.create();
	const settings = normalizeSelfSpeculationSettings({
		enabled: true,
		endpoint: http.endpoint,
		forkTransport: "sidecar",
		forkMaxAttempts: 4,
		forkInitialStreamUpdates: 0,
		forkRetryStreamUpdates: 2,
	});
	const coordinator = new SelfSpeculationCoordinator({
		settings: () => settings,
		requestID: () => "req-prestream",
	});
	const host = systemHost(
		cwd,
		[createReadTool(cwd)],
		{ actorForkPlanSource: coordinator.actorForkPlanSource },
		{ selfSpeculation: settings },
	);
	try {
		await writeFile(path.join(cwd, "prestream.txt"), "prestream contents");
		const sameOriginModel = { ...testModel("actor"), baseUrl: `${http.endpoint}/v1` };
		coordinator.startTurn("t1", sameOriginModel, { messages: [] }, 1);
		await new Promise((resolve) => setTimeout(resolve, 40));
		await host.start("t1");
		const payload = { model: "actor", messages: [{ role: "user", content: "read prestream" }] };
		coordinator.decorateActorPayload(payload);
		// Without any observeActorOutput delta, 0-chunk pre-stream fork must launch automatically.
		await expect.poll(() => forkBodies.length).toBe(1);
		expect(forkBodies[0]!.context).toEqual({});
		expect((forkBodies[0]!.snapshot as Record<string, unknown>).output_chunk_count).toBe(0);
		expect((forkBodies[0]!.options as Record<string, unknown>).prewarm_wait_ms).toBeGreaterThan(0);
		await host.ready(["prestream.txt"], "self-speculation");
		// Adding a self-speculation-only candidate must NOT echo back to /candidates.
		const input = { path: "prestream.txt" };
		coordinator.addCandidate({
			sessionID: "session", turnID: "t1", tool: "read", source: "self-speculation",
			actionID: "0:fork", proposalID: "p1", targetDecision: 1, lastDecision: 1, input,
			predictedAction: PI_ACTION_SEMANTICS.buildKey("read", input, cwd)!,
		});
		await new Promise((resolve) => setTimeout(resolve, 30));
		expect(candidateBodies.length).toBe(0);
		// Adding an external candidate (e.g. pattern_aware) MUST still submit to /candidates.
		coordinator.addCandidate({
			sessionID: "session", turnID: "t1", tool: "read", source: "pattern_aware",
			actionID: "pa-1", proposalID: "p2", targetDecision: 1, lastDecision: 1, input,
			predictedAction: PI_ACTION_SEMANTICS.buildKey("read", input, cwd)!,
		});
		await expect.poll(() => candidateBodies.length).toBe(1);
	} finally {
		http.closeConnections();
		coordinator.endTurn();
		await Promise.all([host.dispose(), coordinator.dispose()]);
		await roots.dispose();
	}
});

test("uses lower forkObservationMinConfidence for read-only observation tools while keeping 0.90 for unbounded tools", async () => {
	let calls = 0;
	await using http = await sidecar((request, response) => {
		if (request.path === defaults.capabilitiesPath) {
			response.end(JSON.stringify({ capabilities: { fork: true, logprobs: true, provider: true }, cached_context: true }));
			return;
		}
		if (request.path !== defaults.forkPath) {
			response.end("{}");
			return;
		}
		calls++;
		if (calls === 1) {
			// Unbounded tool (bash) with confidence ~0.848 (< 0.90) must be rejected.
			response.end(JSON.stringify({
				details: { bundle: { candidates: [{
					sources: ["self-speculation"],
					tool_calls: [{ name: "bash", arguments: { command: "echo nope" } }],
					fork: { logprobs: { token_count: 10, mean: -0.18, tool_name: { minimum_probability: 0.90 } } },
				}] } },
			}));
			return;
		}
		// Pure observation tool (read) with confidence ~0.818 (>= 0.75, < 0.90) must be accepted!
		response.end(JSON.stringify({
			details: { bundle: { candidates: [{
				sources: ["self-speculation"],
				tool_calls: [{ name: "read", arguments: { path: "obs-only.txt" } }],
				fork: { logprobs: { token_count: 10, mean: -0.22, tool_name: { minimum_probability: 0.87 } } },
			}] } },
		}));
	});
	const roots = temporaryDirectories("pi-sidecar-obs-conf-");
	const cwd = await roots.create();
	const settings = normalizeSelfSpeculationSettings({
		enabled: true,
		endpoint: http.endpoint,
		forkTransport: "sidecar",
		forkActionMinConfidence: 0.9,
		forkObservationMinConfidence: 0.75,
		forkInitialStreamUpdates: 1,
		forkRetryStreamUpdates: 2,
		forkMaxAttempts: 4,
	});
	const coordinator = new SelfSpeculationCoordinator({
		settings: () => settings,
		requestID: () => "req-obs-conf",
		toolEffect: (tool) => PI_ACTION_SEMANTICS.effect(tool),
	});
	const host = systemHost(
		cwd,
		[createReadTool(cwd)],
		{ actorForkPlanSource: coordinator.actorForkPlanSource },
		{ selfSpeculation: settings },
	);
	try {
		await writeFile(path.join(cwd, "obs-only.txt"), "observation ok");
		coordinator.startTurn("t1", testModel("actor"), { messages: [] }, 1);
		await host.start("t1");
		coordinator.decorateActorPayload({ model: "actor", messages: [{ role: "user", content: "read obs" }] });
		const thinkDelta = { type: "thinking_delta" as const, contentIndex: 0, delta: "a", partial: undefined as never };
		// Attempt 1 -> bash rejected at ~0.848
		coordinator.observeActorOutput(thinkDelta);
		await expect.poll(() => calls).toBe(1);
		expect(coordinator.snapshot().forkCandidates).toBe(0);
		// Attempt 2 -> read accepted at ~0.818 (>= 0.75)
		coordinator.observeActorOutput(thinkDelta);
		coordinator.observeActorOutput(thinkDelta);
		await expect.poll(() => calls).toBe(2);
		await host.ready(["obs-only.txt"], "self-speculation");
	} finally {
		http.closeConnections();
		coordinator.endTurn();
		await Promise.all([host.dispose(), coordinator.dispose()]);
		await roots.dispose();
	}
});

test("triggers late-attempt probes on language-agnostic paragraph boundaries before periodic backoff", () => {
	const plan = createActorForkPlanSource({
		maxAttempts: 8,
		initialStreamUpdates: 0,
		retryStreamUpdates: 10,
		boundaryStreamUpdates: 1,
	});
	plan.startTurn("t-struct");
	plan.bindActorRequest("t-struct");
	// Claim attempt 1 at chunk 0 (pre-stream)
	expect(plan.claimPendingProbe("t-struct")?.attempt).toBe(1);
	plan.finishProbe("t-struct");
	const think = (delta: string) =>
		plan.observeActorDelta("t-struct", {
			type: "thinking_delta",
			contentIndex: 0,
			delta,
			partial: undefined as never,
		});
	// Drive attempts 2, 3, 4, 5 via periodic ticks so attempts reaches 5 (late regime).
	let attempts = 1;
	for (let step = 0; step < 300 && attempts < 5; step++) {
		const snap = think("x");
		if (snap) {
			attempts = snap.attempt;
			plan.finishProbe("t-struct");
		}
	}
	expect(attempts).toBe(5);
	// At attempts=5, periodic backoff is 8*10 = 80 chunks, whereas structural paragraph spacing is 3*10 = 30 chunks.
	for (let i = 0; i < 29; i++) expect(think("y")).toBeUndefined();
	const lateBreak = think("\n\n");
	expect(lateBreak?.attempt).toBe(6);
	plan.closeTurn("t-struct");
});

test("stops cleanly on HTTP 409 superseded without counting failure and preserves prewarmed context on 422 no-tool-call", async () => {
	const forkBodies: Record<string, unknown>[] = [];
	let calls = 0;
	await using http = await sidecar((request, response) => {
		if (request.path === defaults.capabilitiesPath) {
			response.end(
				JSON.stringify({
					capabilities: { fork: true, logprobs: true, provider: true },
					cached_context: true,
					prewarmed_context: true,
				}),
			);
			return;
		}
		if (request.path !== defaults.forkPath) {
			response.end("{}");
			return;
		}
		forkBodies.push(request.body);
		calls++;
		if (calls === 1) {
			response.writeHead(422, { "content-type": "application/json" });
			response.end(JSON.stringify({ detail: "self-speculation fork produced no complete tool call" }));
			return;
		}
		response.writeHead(409, { "content-type": "application/json" });
		response.end(JSON.stringify({ detail: "self-speculation fork superseded by actor tool call" }));
	});
	const settings = normalizeSelfSpeculationSettings({
		enabled: true,
		endpoint: http.endpoint,
		forkTransport: "sidecar",
		forkMaxAttempts: 5,
		forkRetryStreamUpdates: 2,
		forkBoundaryStreamUpdates: 1,
	});
	const coordinator = new SelfSpeculationCoordinator({
		settings: () => settings,
		requestID: () => "req-409",
	});
	try {
		const sameOriginModel = { ...testModel("actor"), baseUrl: `${http.endpoint}/v1` };
		coordinator.startTurn("t409", sameOriginModel, { messages: [] }, 1);
		await new Promise((resolve) => setTimeout(resolve, 40));
		coordinator.decorateActorPayload({ model: "actor", messages: [{ role: "user", content: "big context" }] });
		const think = (text: string) =>
			coordinator.observeActorOutput({
				type: "thinking_delta",
				contentIndex: 0,
				delta: text,
				partial: undefined as never,
			});
		// Attempt 1 -> 422 "no complete tool call": must keep prewarmed context cached ({}) on attempt 2!
		think("a");
		await expect.poll(() => forkBodies.length).toBe(1);
		expect(forkBodies[0]!.context).toEqual({});
		// Attempt 2 -> 409 superseded: must stop probing cleanly with failures still 1 (only the 422, not 409).
		think("b");
		think("c");
		await expect.poll(() => forkBodies.length).toBe(2);
		expect(forkBodies[1]!.context).toEqual({});
		await new Promise((resolve) => setTimeout(resolve, 30));
		const failuresAfter409 = coordinator.snapshot().failures;
		expect(failuresAfter409).toBe(1);
		// Subsequent deltas / thinking_end must not issue further forks after HTTP 409 settled probing.
		for (let i = 0; i < 10; i++) think("more ");
		coordinator.observeActorOutput({ type: "thinking_end", contentIndex: 0, content: "", partial: undefined as never });
		await new Promise((resolve) => setTimeout(resolve, 30));
		expect(forkBodies.length).toBe(2);
	} finally {
		http.closeConnections();
		coordinator.endTurn();
		await coordinator.dispose();
	}
});

test("preserves confident call prefix when multi-call fork reports per_call logprobs", async () => {
	await using http = await sidecar((request, response) => {
		if (request.path === defaults.capabilitiesPath) {
			response.end(JSON.stringify({ capabilities: { fork: true, logprobs: true, provider: true }, cached_context: true }));
			return;
		}
		if (request.path !== defaults.forkPath) {
			response.end("{}");
			return;
		}
		response.end(
			JSON.stringify({
				registered: true,
				draft_token_count: 16,
				details: {
					bundle: {
						candidate_count: 1,
						candidates: [
							{
								candidate_ids: ["self:multi-prefix"],
								sources: ["self-speculation"],
								tool_calls: [
									{ name: "read", arguments: { path: "confident.txt" }, index: 0 },
									{ name: "read", arguments: { path: "uncertain.txt" }, index: 1 },
								],
								fork: {
									total_ms: 8,
									logprobs: {
										token_count: 12,
										mean: -0.45,
										tool_name: { minimum_probability: 0.40 },
										per_call: [
											{ token_count: 6, mean: -0.02, tool_name: { minimum_probability: 0.96 } },
											{ token_count: 6, mean: -0.88, tool_name: { minimum_probability: 0.40 } },
										],
									},
								},
							},
						],
					},
				},
			}),
		);
	});
	const roots = temporaryDirectories("pi-sidecar-prefix-");
	const cwd = await roots.create();
	const settings = normalizeSelfSpeculationSettings({
		enabled: true,
		endpoint: http.endpoint,
		forkTransport: "sidecar",
		forkMaxAttempts: 2,
		forkActionMinConfidence: 0.85,
	});
	const coordinator = new SelfSpeculationCoordinator({ settings: () => settings, requestID: () => "req-prefix" });
	const host = systemHost(cwd, [createReadTool(cwd)], {
		actorForkPlanSource: coordinator.actorForkPlanSource,
	}, { selfSpeculation: settings });
	try {
		await writeFile(path.join(cwd, "confident.txt"), "confident-ok");
		await writeFile(path.join(cwd, "uncertain.txt"), "uncertain-no");
		coordinator.startTurn("t-prefix", testModel("actor"), { messages: [] }, 1);
		await host.start("t-prefix");
		coordinator.decorateActorPayload({ model: "actor", messages: [] });
		coordinator.observeActorOutput({ type: "thinking_delta", contentIndex: 0, delta: "plan", partial: undefined as never });
		await host.ready(["confident.txt"], "self-speculation");
		expect(await host.execute("read", { path: "confident.txt" })).toMatchObject({
			content: [{ type: "text", text: "confident-ok" }],
		});
		expect(host.fallbacks).toEqual([]);
	} finally {
		http.closeConnections();
		coordinator.endTurn();
		await Promise.all([host.dispose(), coordinator.dispose()]);
		await roots.dispose();
	}
});
