import { execFile } from "node:child_process";
import { writeFile } from "node:fs/promises";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { Type } from "typebox";
import type { AgentTool } from "@earendil-works/pi-agent-core";
import { afterEach, expect, test } from "vitest";
import { defineSpeculativeTool, subcomputeEnvironment } from "../src/index.ts";
import { summarizeSpeculativeTrace } from "../src/task-timing.ts";
import { systemHost } from "./agent-system-fixture.ts";
import { temporaryDirectories } from "./filesystem.ts";

const directories = temporaryDirectories("pi-subcompute-test-");
afterEach(directories.dispose);
const exec = promisify(execFile);
const javascript = fileURLToPath(new URL("./subcompute-client.mjs", import.meta.url));
const python = fileURLToPath(new URL("./subcompute-client.py", import.meta.url));

test("the Actor reuses equivalent tool registrations and isolates changed tool contracts", async () => {
	const cwd = await directories.create();
	await writeFile(path.join(cwd, "input"), "payload");
	const register = (name: string, rule: object, numeric = false) =>
		defineSpeculativeTool({
			name, label: name, description: name, identity: rule,
			parameters: Type.Object({ value: Type.Optional(numeric ? Type.Number() : Type.String()) }),
			effect: "observation", steps: {},
			execute: async ({ fs }) => ({ content: [], details: (await fs.readFile("input")).toString() }),
		}) as unknown as AgentTool;
	const tools = [register("count", { a: 1, b: 2 })];
	const host = systemHost(cwd, tools, { resolveInvocation: () => undefined });
	const keys: { semanticsEpoch: string; executionFingerprint: string }[] = [];
	host.host.runtime.subscribe({ actor_materialized: ({ action }) => { keys.push(action); } });
	const execute = async (tool: AgentTool) => {
		tools[0] = tool;
		expect((await host.execute(tool.name, {})).details).toBe("payload");
		const { provider } = host.actors.at(-1)!.settlement;
		return provider.kind === "actor" ? provider.origin === "preview" : provider.match.kind === "exact";
	};
	try {
		await host.start();
		await host.preview("count", {});
		await host.ready();
		expect(await execute(tools[0]!)).toBe(true);
		expect(await execute(register("count", { b: 2, a: 1 }))).toBe(true);
		for (const tool of [
			register("count", { a: 2, b: 2 }),
			register("count", { a: 1, b: 2 }, true),
			register("other", { a: 1, b: 2 }),
		]) {
			expect(await execute(tool)).toBe(false);
		}
		expect(keys[0]!.semanticsEpoch).toBe("pi.speculative-tool:count");
		expect(keys[1]!.executionFingerprint).toBe(keys[0]!.executionFingerprint);
		expect(new Set(keys.map((key) => key.executionFingerprint)).size).toBe(4);
	} finally {
		await host.dispose();
	}
});

test("public tool calls share binary steps across processes, languages and host restarts", async () => {
	const cwd = await directories.create();
	const storeRoot = await directories.create();
	await writeFile(path.join(cwd, "input.bin"), Buffer.from([0, 255, 12, 72]));
	let tsBuilds = 0;
	const inProcess = () => defineSpeculativeTool({
		name: "typescript_transform",
		label: "TypeScript transform",
		description: "Share the declared transform",
		parameters: Type.Object({ mode: Type.String() }),
		effect: "actor",
		steps: {},
		execute: async ({ computeStep }, args) => {
			const value = await computeStep(
				{
					namespace: "cross-language.reverse",
					key: "shared",
					inputResources: [{ path: "input.bin", scope: "content" }],
					envKeys: ["TRANSFORM_MODE"],
					environment: { TRANSFORM_MODE: args.mode },
				},
				async (view) => {
					tsBuilds++;
					return Buffer.from(await view.readFile(path.join(cwd, "input.bin"))).reverse();
				},
			);
			return {
				content: [],
				details: { encoding: "base64", value: value.toString("base64") },
			};
		},
	});
	const tool = {
		name: "external_transform",
		label: "External transform",
		description: "Run an explicit external step",
		parameters: Type.Object({ language: Type.String(), mode: Type.String() }),
		execute: async (_id: string, args: unknown) => {
			const input = args as { language: string; mode: string };
			const environment = await subcomputeEnvironment();
			const program =
				input.language === "python"
					? process.platform === "win32"
						? "python"
						: "python3"
					: process.execPath;
			const script = input.language === "python" ? python : javascript;
			const result = await exec(program, [script], {
				cwd,
				env: { ...process.env, ...environment, TRANSFORM_MODE: input.mode },
				timeout: 15000,
			});
			return {
				content: [{ type: "text" as const, text: result.stdout }],
				details: JSON.parse(result.stdout),
			};
		},
	};
	const toolName = inProcess().name;
	const open = () =>
		systemHost(
			cwd,
			[tool, inProcess() as unknown as AgentTool],
			{
				executionWorlds: [],
				resolveInvocation: () => undefined,
				config: { storage: { root: storeRoot } },
			},
			{ enabled: false },
		);
	let host = open();
	const run = async (language: "python" | "javascript", mode = "reverse") =>
		(await host.execute(tool.name, { language, mode })).details;
	try {
		await host.start();
		const value = { encoding: "base64", value: Buffer.from([72, 12, 255, 0]).toString("base64") };
		expect(await run("javascript")).toEqual({ hit: false, value });
		expect(await run("python")).toEqual({ hit: true, value });
		expect((await host.execute(toolName, { mode: "reverse" })).details).toEqual(value);
		expect(tsBuilds).toBe(0);
		expect(host.actors.at(-1)?.computation?.subcomputationHits).toBeGreaterThan(0);
		expect(host.actors.at(-1)?.computation?.reusedComputeMs).toBeGreaterThan(0);
		await host.finish(true);
		const metrics = summarizeSpeculativeTrace(host.events).subcomputations?.["cross-language.reverse"];
		expect(metrics).toMatchObject({ hits: 2, misses: 1, hitRate: 2 / 3 });
		expect(metrics!.reusedMs).toBeGreaterThan(0);
		await host.dispose();
		host = open();
		await host.start();
		expect(await run("javascript")).toEqual({ hit: true, value });
		await host.execute(toolName, { mode: "reverse" });
		expect(tsBuilds).toBe(0);
		expect(host.actors.at(-1)?.computation?.reusedComputeMs).toBeGreaterThan(0);
		await writeFile(path.join(cwd, "input.bin"), Buffer.from([1, 2, 3]));
		expect(await run("python")).toEqual({ hit: false, value: { encoding: "base64", value: "AwIB" } });
		expect(await run("javascript", "other")).toMatchObject({ hit: false });
		expect(await run("python", "other")).toMatchObject({ hit: true });
		await host.execute(toolName, { mode: "typescript-produced" });
		expect(tsBuilds).toBe(1);
		expect(await run("python", "typescript-produced")).toMatchObject({ hit: true });
		const database = new DatabaseSync(path.join(storeRoot, "metadata.sqlite"), {
			readOnly: true,
		});
		try {
			expect(
				Number(database.prepare("SELECT COUNT(*) AS count FROM input_versions").get()!.count),
			).toBeGreaterThan(0);
		} finally {
			database.close();
		}
	} finally {
		await host.dispose();
	}
}, 60000);
