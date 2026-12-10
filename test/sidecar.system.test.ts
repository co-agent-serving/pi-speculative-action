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
import { SelfSpeculationCoordinator, normalizeSelfSpeculationSettings } from "../src/self-speculation.ts";
import { testModel } from "./model.ts";

afterEach(() => vi.unstubAllEnvs());

const defaults = normalizeSelfSpeculationSettings({ enabled: true, forkTransport: "sidecar" });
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

function forkReply(file: string) {
	const candidate = {
		sources: ["self-speculation"],
		tool_calls: [{ name: "read", arguments: { path: file } }],
	};
	return JSON.stringify({ details: { bundle: { candidates: [candidate] } } });
}
const capabilities = JSON.stringify({ capabilities: { fork: true, provider: true } });

test.each(["valid", "HTTP failure"])(
	"runs a sidecar fork over HTTP and drains the request (%s)",
	async (mode) => {
		const requests: SidecarRequest<Record<string, unknown>>[] = [];
		await using http = await sidecar((request, response) => {
			requests.push(request);
			if (request.path !== defaults.forkPath) response.end(capabilities);
			else if (mode === "HTTP failure") response.writeHead(503).end("{}");
			else response.end(forkReply("notes.txt"));
		});
		vi.stubEnv("PI_TEST_SIDECAR_TOKEN", "test-only-token");
		const settings = {
			...defaults,
			endpoint: http.endpoint,
			apiKeyEnv: "PI_TEST_SIDECAR_TOKEN",
		};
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
		if (mode === "HTTP failure") {
			await expect.poll(() => coordinator.snapshot().failures).toBe(1);
			coordinator.finishActorOutput();
		}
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

test("retries 422 on next delta, reuses cached context, and stops cleanly on 409", async () => {
	const forkBodies: Record<string, unknown>[] = [];
	let calls = 0;
	await using http = await sidecar((request, response) => {
		if (request.path === defaults.capabilitiesPath) {
			response.end(JSON.stringify({ capabilities: { fork: true, provider: true }, cached_context: true }));
			return;
		}
		if (request.path !== defaults.forkPath) { response.end("{}"); return; }
		forkBodies.push(request.body);
		calls++;
		if (calls === 1) { response.writeHead(422).end(JSON.stringify({ detail: "no complete tool call" })); return; }
		if (calls === 2) {
			response.end(JSON.stringify({
				registered: true, draft_token_count: 16,
				details: { bundle: { candidate_count: 1, candidates: [{
					candidate_ids: ["self:multi"], sources: ["self-speculation"],
					tool_calls: [{ name: "read", arguments: { path: "confident.txt" }, index: 0 }],
					fork: { total_ms: 8 },
				}] } },
			}));
			return;
		}
		response.writeHead(409).end(JSON.stringify({ detail: "superseded" }));
	});
	const roots = temporaryDirectories("pi-sidecar-contract-");
	const cwd = await roots.create();
	const settings = normalizeSelfSpeculationSettings({
		enabled: true, endpoint: http.endpoint, forkTransport: "sidecar",
	});
	const coordinator = new SelfSpeculationCoordinator({ settings: () => settings, requestID: () => "req-c" });
	const host = systemHost(cwd, [createReadTool(cwd)], { actorForkPlanSource: coordinator.actorForkPlanSource }, { selfSpeculation: settings });
	try {
		await writeFile(path.join(cwd, "confident.txt"), "confident-ok");
		coordinator.startTurn("t-c", testModel("actor"), { messages: [] }, 1);
		await host.start("t-c");
		coordinator.decorateActorPayload({ model: "actor", messages: [] });
		const emit = (deltaText: string) =>
			coordinator.observeActorOutput({ type: "thinking_delta", contentIndex: 0, delta: deltaText, partial: undefined as never } as never);
		emit("plan");
		await expect.poll(() => calls).toBe(1);
		await expect.poll(() => coordinator.snapshot().failures).toBe(1);
		emit(" step1");
		await host.ready(["confident.txt"], "self-speculation");
		expect(forkBodies[1]?.context).toEqual({});
		emit(" step2");
		await expect.poll(() => calls).toBe(3);
		expect(await host.execute("read", { path: "confident.txt" })).toMatchObject({ content: [{ type: "text", text: "confident-ok" }] });
		expect(coordinator.snapshot().failures).toBe(1); // 422 counted, 409 did not count as failure
	} finally {
		http.closeConnections();
		coordinator.endTurn();
		await Promise.all([host.dispose(), coordinator.dispose()]);
		await roots.dispose();
	}
});

test("streams NDJSON fork calls before completion and defers Probe #1 until Drafter hands off", async () => {
	const forkBodies: Record<string, unknown>[] = [];
	const openStream = Promise.withResolvers<ServerResponse>();
	await using http = await sidecar((request, response) => {
		if (request.path === defaults.capabilitiesPath) {
			response.end(JSON.stringify({ capabilities: { fork: true, provider: true, fork_stream: true } }));
			return;
		}
		if (request.path !== defaults.forkPath) { response.end("{}"); return; }
		forkBodies.push(request.body);
		response.writeHead(200, { "content-type": "application/x-ndjson" });
		response.write(JSON.stringify({
			event: "tool_call", index: 0,
			call: { name: "read", arguments: { path: "first.txt" } },
		}) + "\n");
		openStream.resolve(response);
	});
	const roots = temporaryDirectories("pi-sidecar-stream-");
	const cwd = await roots.create();
	const settings = normalizeSelfSpeculationSettings({ enabled: true, endpoint: http.endpoint, forkTransport: "sidecar" });
	const coordinator = new SelfSpeculationCoordinator({
		settings: () => settings,
		requestID: () => "req-stream",
		hasDrafter: () => true,
	});
	const host = systemHost(cwd, [createReadTool(cwd)], { actorForkPlanSource: coordinator.actorForkPlanSource }, { selfSpeculation: settings });
	try {
		await writeFile(path.join(cwd, "first.txt"), "streamed-1");
		await writeFile(path.join(cwd, "second.txt"), "streamed-2");
		coordinator.startTurn("t-s", testModel("actor"), { messages: [] }, 1);
		await host.start("t-s");
		await expect.poll(() => forkBodies.length).toBe(0);
		coordinator.decorateActorPayload({ model: "actor", messages: [] });
		// Wait briefly for capabilities negotiation so fork_stream=true is observed.
		await new Promise((r) => setTimeout(r, 30));
		const think = (deltaText: string) =>
			coordinator.observeActorOutput({ type: "thinking_delta", contentIndex: 0, delta: deltaText, partial: undefined as never } as never);
		think("Inspect ");
		think("first.txt and second.txt");
		// Probe #1 must remain held while Drafter has not delivered or settled.
		await new Promise((r) => setTimeout(r, 20));
		expect(forkBodies.length).toBe(0);
		coordinator.observeSourceRequest("t-s", "drafter");
		const streamRes = await openStream.promise;
		expect(forkBodies[0]).toMatchObject({
			snapshot: { reasoning: "Inspect first.txt and second.txt" },
			options: { stream: true },
		});
		// First tool_call executes while the fork NDJSON stream is still open.
		await host.ready(["first.txt"], "self-speculation");
		streamRes.write(JSON.stringify({
			event: "tool_call", index: 1,
			call: { name: "read", arguments: { path: "second.txt" } },
		}) + "\n");
		streamRes.end(JSON.stringify({
			event: "done",
			receipt: {
				registered: true, draft_token_count: 12,
				details: { bundle: { candidate_count: 1, candidates: [{
					candidate_ids: ["self:stream"], sources: ["self-speculation"],
					tool_calls: [
						{ name: "read", arguments: { path: "first.txt" }, index: 0 },
						{ name: "read", arguments: { path: "second.txt" }, index: 1 },
					],
					fork: { total_ms: 9 },
				}] } },
			},
		}) + "\n");
		await host.ready(["second.txt"], "self-speculation");
		expect(host.completed(undefined, "self-speculation").length).toBe(2);
		expect(await host.execute("read", { path: "first.txt" })).toMatchObject({ content: [{ type: "text", text: "streamed-1" }] });
		expect(await host.execute("read", { path: "second.txt" })).toMatchObject({ content: [{ type: "text", text: "streamed-2" }] });
	} finally {
		http.closeConnections();
		coordinator.endTurn();
		await Promise.all([host.dispose(), coordinator.dispose()]);
		await roots.dispose();
	}
});
