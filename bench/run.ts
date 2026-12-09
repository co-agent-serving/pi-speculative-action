import { safeName } from "./suite-report.ts";
import { openRunJournal } from "./run-journal.ts";
import { parsePatternPresets } from "./pattern-options.ts";
import { benchmarkTraceReport, slowCallReport } from "./trace-report.ts";
import { execHostFile } from "../src/primitives.ts";
import { mkdtemp, mkdir, readFile, stat, writeFile } from "node:fs/promises";
import { readFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import process from "node:process";
import { parseArgs } from "node:util";
import { type Api, type AssistantMessage, type CredentialStore, type Model } from "@earendil-works/pi-ai";
import {
	createAgentSession,
	DefaultResourceLoader,
	ModelRuntime,
	SessionManager,
	SettingsManager,
} from "@earendil-works/pi-coding-agent";
import { createSpeculativeActionHost } from "../src/agent-integration.ts";
import { DEFAULTS } from "../src/config-schema.ts";
import {
	createSpeculativeActionExtension,
	type SpeculativeActionExtensionDependencies,
} from "../src/extension.ts";
import type { DrafterTaskBudget } from "../src/drafter-plan-source.ts";
import type { SpeculativeActionEvent } from "../src/settlement.ts";
import { summarizeSpeculativeTrace } from "../src/task-timing.ts";
import { incrementCounts } from "../src/primitives.ts";
import { TaskTimeline, toolSpeedup } from "../src/task-timing.ts";

const DATASET_ROWS =
	"https://datasets-server.huggingface.co/rows?dataset=TokenRhythm%2FClaw-SWE-Bench&config=lite&split=test&offset=0&length=100";

interface DatasetRow {
	readonly instance_id: string;
	readonly repo: string;
	readonly base_commit: string;
	readonly patch: string;
	readonly test_patch: string;
	readonly problem_statement: string;
	readonly language: string;
	readonly source_dataset: string;
	readonly FAIL_TO_PASS: readonly string[];
	readonly PASS_TO_PASS: readonly string[];
}

type PreparedTask = Readonly<Awaited<ReturnType<typeof prepareTask>>>;

type BenchmarkOptions = Readonly<typeof options>;

const SECRET_VARIABLE = /(?:API_KEY|TOKEN|SECRET|PASSWORD|CREDENTIAL)/i;

interface CommandResult {
	readonly stdout: string;
	readonly stderr: string;
}

const numericSettings = {
	drafterMaxDepth: "non-negative integer",
	candidateLimit: "positive integer",
	drafterDeterministicCandidates: "non-negative integer",
	drafterTemperatureMin: "non-negative number",
	drafterTemperatureMax: "non-negative number",
	maxConcurrentActions: "positive integer",
} as const;
type NumericSetting = keyof typeof numericSettings;
const numericNames = Object.keys(numericSettings) as NumericSetting[];
const optionName = (name: string) => name.replace(/[A-Z]/g, (letter) => `-${letter.toLowerCase()}`);

const { values } = parseArgs({
	options: {
		...Object.fromEntries(
			numericNames.map((name) => [
				optionName(name),
				{ type: "string" as const, default: String(DEFAULTS[name]) },
			]),
		),
		instance: { type: "string" },
		label: { type: "string", default: "baseline" },
		actor: { type: "string", default: "deepseek/deepseek-v4-pro" },
		drafter: { type: "string", default: "deepseek/deepseek-v4-flash" },
		// Every model request goes through this endpoint instead (a pi-llm-tape recorder or replayer).
		"model-base-url": { type: "string" },
		"models-file": { type: "string" },
		"api-key-stdin": { type: "boolean", default: false },
		"thinking-level": { type: "string", default: "high" },
		"max-turns": { type: "string", default: "128" },
		"timeout-ms": { type: "string", default: "900000" },
		"repo-cache": { type: "string" },
		"run-root": { type: "string" },
		// A fixed run directory name: a replayed tape needs the recorded working directory, which the system prompt names.
		"run-name": { type: "string" },
		output: { type: "string" },
		"pattern-state": { type: "string" },
		"pattern-presets": { type: "string" },
		"drafter-disabled": { type: "boolean", default: false },
		"speculation-disabled": { type: "boolean", default: false },
		"pattern-aware": { type: "boolean", default: false },
		"self-speculation": { type: "boolean", default: false },
		"self-speculation-endpoint": { type: "string" },
		"self-speculation-transport": { type: "string" },
		"self-speculation-profile": { type: "string" },
		"self-speculation-timeout-ms": { type: "string" },
		"self-speculation-min-confidence": { type: "string" },
		"self-speculation-max-draft-tokens": { type: "string" },
		"self-speculation-max-attempts": { type: "string" },
		"self-speculation-retry-updates": { type: "string" },
		"self-speculation-boundary-updates": { type: "string" },
		"replay-accepted-taints": { type: "string" },
		"sandbox-driver": { type: "string" },
		"drafter-pattern-hints": { type: "boolean", default: false },
		"prepare-observed-operations": { type: "boolean", default: false },
		"prepare-only": { type: "boolean", default: false },
		"prepared-run": { type: "string" },
		"keep-session": { type: "boolean", default: false },
	},
	strict: true,
});

const instance = required(values.instance, "--instance");
const provider = (values.actor ?? "").split("/")[0]!;
const key = values["api-key-stdin"] ? readFileSync(0, "utf8").trim() : process.env.DEEPSEEK_API_KEY;
const keyProvider = values["api-key-stdin"] ? provider : "deepseek";
const credentials: CredentialStore = {
	read: async (id) => (id === keyProvider && key ? { type: "api_key", key } : undefined),
	list: async () => key ? [{ providerId: keyProvider, type: "api_key" }] : [],
	modify: (id) => credentials.read(id),
	delete: async () => {},
};
const modelRuntime = await ModelRuntime.create({ credentials, allowModelNetwork: false,
	modelsPath: values["models-file"] ? path.resolve(values["models-file"]) : null });
const thinking = values["thinking-level"];
if (thinking !== "off" && thinking !== "minimal" && thinking !== "low" && thinking !== "medium" && thinking !== "high" && thinking !== "xhigh")
	throw new Error("Invalid --thinking-level");
const repoCache = path.resolve(
	values["repo-cache"] ?? path.join(os.tmpdir(), "pi-speculative-ablation-cache"),
);
const runRoot = path.resolve(values["run-root"] ?? path.join(os.tmpdir(), "pi-speculative-ablation-runs"));
const options = {
	...(Object.fromEntries(
		numericNames.map((name) => [name, numberOption(optionName(name), numericSettings[name])]),
	) as Record<NumericSetting, number>),
	instance,
	label: values.label ?? "baseline",
	actor: model(values.actor ?? "deepseek/deepseek-v4-pro"),
	drafter: model(values.drafter ?? "deepseek/deepseek-v4-flash"),
	maxTurns: numberOption("max-turns"),
	timeoutMs: numberOption("timeout-ms"),
	thinkingLevel: thinking,
	repoCache,
	runRoot,
	...(values.output ? { output: path.resolve(values.output) } : {}),
	...(values["pattern-state"] ? { patternState: path.resolve(values["pattern-state"]) } : {}),
	drafterEnabled: !(values["drafter-disabled"] ?? false),
	speculationEnabled: !values["speculation-disabled"],
	prepareObservedOperations: values["prepare-observed-operations"] ?? false,
	patternAware: values["pattern-aware"] ?? false,
	patternPresets: parsePatternPresets(values["pattern-presets"]),
	selfSpeculation: values["self-speculation"] ?? false,
	selfSpeculationTransport:
		values["self-speculation-transport"] ?? (values["self-speculation-endpoint"] ? "sidecar" : "drafter"),
	...(values["self-speculation-endpoint"] ? { selfSpeculationEndpoint: values["self-speculation-endpoint"] } : {}),
	...(values["self-speculation-profile"] ? { selfSpeculationProfile: values["self-speculation-profile"] } : {}),
	...(values["self-speculation-timeout-ms"]
		? { selfSpeculationTimeoutMs: numberOption("self-speculation-timeout-ms") }
		: {}),
	...(values["self-speculation-min-confidence"]
		? { selfSpeculationMinConfidence: numberOption("self-speculation-min-confidence", "non-negative number") }
		: {}),
	...(values["self-speculation-max-draft-tokens"]
		? { selfSpeculationMaxDraftTokens: numberOption("self-speculation-max-draft-tokens") }
		: {}),
	...(values["self-speculation-max-attempts"]
		? { selfSpeculationMaxAttempts: numberOption("self-speculation-max-attempts") }
		: {}),
	...(values["self-speculation-retry-updates"]
		? { selfSpeculationRetryUpdates: numberOption("self-speculation-retry-updates") }
		: {}),
	...(values["self-speculation-boundary-updates"]
		? { selfSpeculationBoundaryUpdates: numberOption("self-speculation-boundary-updates") }
		: {}),
	...(values["replay-accepted-taints"]
		? {
				replayAcceptedTaints: values["replay-accepted-taints"]
					.split(",")
					.map((item) => item.trim())
					.filter(Boolean),
			}
		: {}),
	...(values["sandbox-driver"] ? { sandboxDriver: values["sandbox-driver"] } : {}),
	drafterPatternHints: values["drafter-pattern-hints"] ?? false,
	prepareOnly: values["prepare-only"] ?? false,
	keepSession: values["keep-session"] ?? false,
} as const;
if (options.drafterTemperatureMin > options.drafterTemperatureMax) {
	throw new Error("--drafter-temperature-min must not exceed --drafter-temperature-max");
}

const prepared = await prepareTask(options);
if (options.prepareOnly) {
	process.stdout.write(
		`${JSON.stringify({ instance: prepared.row.instance_id, repo: prepared.row.repo, workspace: prepared.workspace }, null, 2)}\n`,
	);
} else {
	if (
		!key &&
		(options.actor.provider === "deepseek" || options.drafter.provider === "deepseek")
	) {
		throw new Error("DEEPSEEK_API_KEY is required for DeepSeek benchmark models");
	}
	if (values["prepared-run"])
		await writeFile(path.join(prepared.runDirectory, "benchmark-started"), options.instance, { flag: "wx" });
	const output = options.output ?? path.join(prepared.runDirectory, "result.json");
	await mkdir(path.dirname(output), { recursive: true });
	const implementationCommit = (await command("git", ["rev-parse", "HEAD"], process.cwd())).stdout.trim();
	const journal = openRunJournal(output + ".events.jsonl", options.instance, implementationCommit);
	const result = await runTask(prepared, options, implementationCommit, journal.write).finally(() => journal.close());
	await writeFile(output, `${JSON.stringify(result, null, 2)}\n`, "utf8");
	journal.write({ topic: "run_end" });
	process.stdout.write(`${JSON.stringify({ output, ...result.summary }, null, 2)}\n`);
	if (Object.keys(result.summary.benchmarkErrors).length) {
		throw new Error(`Benchmark failed: ${JSON.stringify(result.summary.benchmarkErrors)}`);
	}
}

async function prepareTask(input: BenchmarkOptions) {
	await Promise.all([mkdir(input.repoCache, { recursive: true }), mkdir(input.runRoot, { recursive: true })]);
	const row = await datasetRow(input.instance, path.join(input.repoCache, "claw-swe-bench-lite.json"));
	if (values["prepared-run"]) {
		const runDirectory = path.resolve(values["prepared-run"]);
		const workspace = path.join(runDirectory, "workspace");
		const head = (await command("git", ["rev-parse", "HEAD"], workspace)).stdout.trim();
		if (
			head !== row.base_commit ||
			(await command("git", ["status", "--porcelain"], workspace)).stdout.trim()
		)
			throw new Error(
				"Prepared workspace must be clean at the dataset base commit; install dependencies before starting",
			);
		return { row, runDirectory, workspace };
	}
	const cache = path.join(input.repoCache, `${safeName(row.repo)}.git`);
	if (!(await exists(cache))) {
		await command("git", ["init", "--bare", cache]);
		await command("git", ["-C", cache, "remote", "add", "origin", `https://github.com/${row.repo}.git`]);
		await command("git", ["-C", cache, "config", "core.longpaths", "true"]);
	}
	// A cached base commit needs no network; the checkout below still pins the exact commit.
	const benchmarkRef = `refs/bench/${safeName(row.instance_id)}`;
	await command("git", ["-C", cache, "rev-parse", "--verify", "--quiet", `${benchmarkRef}^{commit}`]).catch(
		() =>
			command("git", [
				"-C",
				cache,
				"fetch",
				"--force",
				"--depth=1",
				"origin",
				`+${row.base_commit}:${benchmarkRef}`,
			]),
	);
	const runDirectory = values["run-name"]
		? path.join(input.runRoot, safeName(values["run-name"]))
		: await mkdtemp(path.join(input.runRoot, `${safeName(row.instance_id)}-`));
	if (values["run-name"]) await mkdir(runDirectory); // Fails on an existing directory rather than reuse its contents.
	const workspace = path.join(runDirectory, "workspace");
	await command("git", ["clone", "--no-checkout", cache, workspace]);
	await command("git", ["-C", workspace, "config", "core.longpaths", "true"]);
	await command("git", ["-C", workspace, "fetch", "--depth=1", "origin", benchmarkRef]);
	await command("git", ["-C", workspace, "checkout", "--detach", row.base_commit]);
	return { row, runDirectory, workspace };
}

async function runTask(task: PreparedTask, input: BenchmarkOptions, implementationCommit: string,
	journal: ReturnType<typeof openRunJournal>["write"]) {
	const taskStartedAt = performance.now();
	const events: SpeculativeActionEvent<string>[] = [];
	const drafterPredictionTrace: Array<
		Pick<AssistantMessage, "stopReason" | "model" | "responseModel" | "usage"> & {
			readonly requestSessionID?: string;
			readonly request?: Parameters<
				NonNullable<SpeculativeActionExtensionDependencies["onDrafterResponse"]>
			>[2];
			readonly calls: readonly { readonly tool: string; readonly input: unknown }[];
		}
	> = [];
	// The installed extension owns every route (Linux process reuse, sandbox, snapshots); a shared state directory
	// persists its pattern and command history across runs, as a user's agent directory does.
	const agentDir = input.patternState ?? path.join(task.runDirectory, "agent");
	await mkdir(agentDir, { recursive: true });
	await writeFile(
		path.join(agentDir, "speculative-action.json"),
		JSON.stringify({
			...Object.fromEntries(numericNames.map((name) => [name, input[name]])),
			enabled: input.speculationEnabled,
			drafterEnabled: input.drafterEnabled,
			drafterPatternHints: input.drafterPatternHints,
			prepareObservedOperations: input.prepareObservedOperations,
			predictionTimeoutMs: input.timeoutMs,
			patternAware: {
				enabled: input.patternAware,
				...(input.patternPresets !== undefined ? { presets: input.patternPresets } : {}),
			},
			...(input.selfSpeculation
				? {
						selfSpeculation: {
							enabled: true,
							forkTransport: input.selfSpeculationTransport,
							...(input.selfSpeculationEndpoint ? { endpoint: input.selfSpeculationEndpoint } : {}),
							...(input.selfSpeculationProfile ? { actorProfile: input.selfSpeculationProfile } : {}),
							...(input.selfSpeculationTimeoutMs !== undefined ? { timeoutMs: input.selfSpeculationTimeoutMs } : {}),
							...(input.selfSpeculationMinConfidence !== undefined
								? { forkActionMinConfidence: input.selfSpeculationMinConfidence }
								: {}),
							...(input.selfSpeculationMaxDraftTokens !== undefined
								? { maxDraftTokens: input.selfSpeculationMaxDraftTokens }
								: {}),
							...(input.selfSpeculationMaxAttempts !== undefined
								? { forkMaxAttempts: input.selfSpeculationMaxAttempts }
								: {}),
							...(input.selfSpeculationRetryUpdates !== undefined
								? { forkRetryStreamUpdates: input.selfSpeculationRetryUpdates }
								: {}),
							...(input.selfSpeculationBoundaryUpdates !== undefined
								? { forkBoundaryStreamUpdates: input.selfSpeculationBoundaryUpdates }
								: {}),
						},
					}
				: {}),
			...(input.replayAcceptedTaints?.length || input.sandboxDriver
				? {
						config: {
							...(input.replayAcceptedTaints?.length
								? { processReuse: { replayAcceptedTaints: input.replayAcceptedTaints } }
								: {}),
							...(input.sandboxDriver ? { filesystem: { sandboxDriver: input.sandboxDriver } } : {}),
						},
					}
				: {}),
			draftModel: `${input.drafter.provider}/${input.drafter.id}`,
		}),
	);
	process.env.PI_CODING_AGENT_DIR = agentDir;
	// The Actor's shell inherits this environment: credentials move into Pi's in-memory store first.
	for (const name of Object.keys(process.env)) if (SECRET_VARIABLE.test(name)) delete process.env[name];
	let drafterBudget: DrafterTaskBudget | undefined;
	let finalMetrics: Parameters<NonNullable<SpeculativeActionExtensionDependencies["onMetrics"]>> | undefined;
	const extension = createSpeculativeActionExtension({
		onMetrics: (metrics, routes) => {
			finalMetrics = [metrics, routes];
		},
		onDrafterResponse: (message, requestSessionID, request) =>
			drafterPredictionTrace.push({
				...(requestSessionID ? { requestSessionID } : {}),
				...(request ? { request } : {}),
				model: `${message.provider}/${message.model}`,
				responseModel: message.responseModel,
				stopReason: message.stopReason,
				usage: message.usage,
				calls: message.content.flatMap((item) =>
					item.type === "toolCall" ? [{ tool: item.name, input: item.arguments }] : [],
				),
			}),
		createHost: (id, options) => {
			drafterBudget = options.drafterBudget;
			const host = createSpeculativeActionHost(id, {
				...options,
				onEvent: (event) => {
					events.push(event);
					journal({ topic: "host", event });
					options.onEvent?.(event);
				},
			});
			return {
				...host,
				previewActorCall(input, signal) {
					journal({ topic: "preview_submit", id: input.id, tool: input.tool });
					return host.previewActorCall(input, signal);
				},
			};
		},
	});
	const settingsManager = SettingsManager.inMemory({}, { projectTrusted: true });
	const sessionManager = SessionManager.inMemory(task.workspace);
	const resourceLoader = new DefaultResourceLoader({
		cwd: task.workspace,
		agentDir,
		settingsManager,
		noExtensions: true,
		extensionFactories: [extension],
	});
	await resourceLoader.reload();
	if (
		input.speculationEnabled &&
		(input.drafterEnabled || (input.selfSpeculation && input.selfSpeculationTransport === "drafter")) &&
		!modelRuntime
			.getAvailableSnapshot()
			.some((model) => model.provider === input.drafter.provider && model.id === input.drafter.id)
	)
		throw new Error(`Configured Drafter is unavailable: ${input.drafter.provider}/${input.drafter.id}`);
	const { session } = await createAgentSession({
		cwd: task.workspace,
		agentDir,
		model: input.actor,
		modelRuntime,
		thinkingLevel: input.thinkingLevel,
		resourceLoader,
		settingsManager,
		tools: ["read", "grep", "find", "ls", "bash", "edit", "write"],
		sessionManager,
	});
	await session.bindExtensions({ mode: "print" });
	let turns = 0;
	let actorActionsByTool: Record<string, number> = {};
	const toolTimeline = new TaskTimeline(taskStartedAt);
	const toolWaits = new Map<
		string,
		{ startedAt: number; completedAt?: number; finish: (completedAt: number) => void }
	>();
	session.subscribe((event) => {
		if (event.type === "tool_execution_start") {
			journal({ topic: "tool_start", id: event.toolCallId, tool: event.toolName, args: event.args });
			actorActionsByTool = incrementCounts(actorActionsByTool, [event.toolName]);
			const startedAt = performance.now();
			toolWaits.set(event.toolCallId, { startedAt, finish: toolTimeline.startToolWait(startedAt) });
		}
		if (event.type === "tool_execution_end") {
			journal({ topic: "tool_end", id: event.toolCallId, tool: event.toolName });
			const wait = toolWaits.get(event.toolCallId);
			if (wait && wait.completedAt === undefined) {
				wait.finish((wait.completedAt = performance.now()));
			}
		}
		if (event.type === "turn_end" && ++turns >= input.maxTurns) void session.abort();
	});

	const toolchain = await compilerSearchPaths(task.row.language);
	const agentStartedAt = performance.now();
	let agentCompletedAt = agentStartedAt;
	const benchmarkErrors: Record<string, string> = {};
	let timedOut = false;
	const timeout = setTimeout(() => {
		timedOut = true;
		journal({ topic: "timeout" });
		void session.abort();
	}, input.timeoutMs);
	for (const [phase, operation] of [
		[
			"prompt",
			() =>
				session.prompt(
					`${task.row.problem_statement}\n\nImplement and test the fix in this checkout. Use this repository as the source of project code. Scope source searches to the checkout and dependency searches to the toolchain's declared paths. Other checkouts, installed copies of this project, and online solutions are outside the task.\nWorkspace: ${task.workspace}` +
					(toolchain.length ? "\nSystem include directories reported by the active compiler:\n" + toolchain.join("\n") : ""),
				),
		],
		["shutdown", () => session.extensionRunner.emit({ type: "session_shutdown", reason: "quit" })],
		["dispose", () => session.dispose()],
	] as const) {
		try {
			await operation();
		} catch (error) {
			benchmarkErrors[phase] = String(error);
		}
		if (phase === "prompt") {
			agentCompletedAt = performance.now();
			clearTimeout(timeout);
		}
	}
	const taskCompletedAt = performance.now();
	// Preserve the Actor's complete transcript for inspection and external replay.
	if (input.keepSession && input.output)
		await writeFile(
			input.output.replace(/(\.json)?$/, ".session.jsonl"),
			[sessionManager.getHeader(), ...sessionManager.getEntries()]
				.map((entry) => JSON.stringify(entry))
				.join("\n"),
		);
	const actorActions = Object.values(actorActionsByTool).reduce((sum, count) => sum + count, 0);
	const summary = summarizeSpeculativeTrace(events);
	const { sourceRequestTrace, predictionTrace, candidateTrace, actorActionTrace, ...dimensions } =
		benchmarkTraceReport(events);
	const toolWaitMs = toolTimeline.measure(taskCompletedAt).toolWaitMs;
	const waitTrace = [...toolWaits].map(([id, { startedAt, completedAt }]) => ({
		id,
		startedAt: performance.timeOrigin + startedAt,
		completedAt: completedAt === undefined ? undefined : performance.timeOrigin + completedAt,
	}));
	const { calls: slowCalls, ...slowCallCoverage } = slowCallReport(events, waitTrace);
	// Calculation and reuse diagnostics remain available with call predictions disabled.
	const computation = summary.tasks
		? summary
		: {
				toolComputeMs: undefined,
				hiddenComputeMs: undefined,
				hiddenComputeIncomplete: undefined,
				adoptionWaitMs: undefined,
			};
	const changedFiles = lines((await command("git", ["-C", task.workspace, "diff", "--name-only"])).stdout);
	const goldFiles = patchFiles(task.row.patch);
	const testPatchFiles = patchFiles(task.row.test_patch);
	const patchClean = await command("git", ["-C", task.workspace, "diff", "--check"]).then(
		() => true,
		() => false,
	);
	const coveredGoldFiles = goldFiles.filter((file) => changedFiles.includes(file));
	const turnLimitReached = turns >= input.maxTurns;
	const { actor, drafter, repoCache, runRoot, output, prepareOnly, ...configuration } = input;
	return {
		metadata: {
			...configuration,
			implementationCommit,
			instance: task.row.instance_id,
			repo: task.row.repo,
			baseCommit: task.row.base_commit,
			language: task.row.language,
			sourceDataset: task.row.source_dataset,
			actor: `${actor.provider}/${actor.id}`,
			drafter: `${drafter.provider}/${drafter.id}`,
			timingScope: "setup, Agent prompt, terminal settlement, extension shutdown",
			monotonicTimeOrigin: performance.timeOrigin,
			timingModel: "actor_issue_boundary_compute_v3",
			patternState: input.patternState ?? "isolated-per-run",
			executionBoundary: "installed extension routes",
			executionRoutes: finalMetrics
				? { ...finalMetrics[1], primaryIDs: [...finalMetrics[1].primaryIDs] }
				: null,
			workspace: task.workspace,
			toolchainIncludePaths: toolchain,
		},
		summary: {
			...summary,
			...dimensions,
			actorProcessReuse: finalMetrics?.[0].actorProcessReuse ?? null,
			selfSpeculation: finalMetrics?.[0].selfSpeculation ?? null,
			actualEndToEndMs: taskCompletedAt - taskStartedAt,
			setupMs: agentStartedAt - taskStartedAt,
			agentPromptMs: agentCompletedAt - agentStartedAt,
			teardownMs: taskCompletedAt - agentCompletedAt,
			toolWaitMs,
			slowCallCoverage,
			toolComputeMs: computation.toolComputeMs,
			adoptionWaitMs: computation.adoptionWaitMs,
			hiddenComputeMs: computation.hiddenComputeMs,
			hiddenComputeIncomplete: computation.hiddenComputeIncomplete,
			toolSpeedup:
				computation.hiddenComputeMs === undefined
					? null
					: toolSpeedup({ ...computation, hiddenComputeMs: computation.hiddenComputeMs }),
			fullyHidden:
				!computation.hiddenComputeIncomplete &&
				Number.isFinite(computation.toolComputeMs) &&
				computation.toolComputeMs === computation.hiddenComputeMs &&
				(computation.hiddenComputeMs ?? 0) > 0,
			actorActions,
			actorActionsByTool,
			actorFallbacks: summary.actorFallbacks,
			hitRate: actorActions ? summary.speculativeHits / actorActions : 0,
			...summarizeUsage(
				"actor",
				session.messages.filter((message) => message.role === "assistant"),
			),
			...summarizeUsage("drafter", drafterPredictionTrace),
			drafterUsageScope: "all_responses_including_actor_probes",
			drafterBudget: drafterBudget?.snapshot(),
			turns,
			turnLimitReached,
			timedOut,
			agentError: session.state.errorMessage,
			benchmarkErrors,
			changedFiles,
			goldFiles,
			testPatchFiles,
			failToPassTests: task.row.FAIL_TO_PASS,
			passToPassTests: task.row.PASS_TO_PASS,
			coveredGoldFiles,
			goldFileRecall: goldFiles.length ? coveredGoldFiles.length / goldFiles.length : 0,
			patchClean,
			patchCandidate:
				!timedOut &&
				!turnLimitReached &&
				!session.state.errorMessage &&
				!Object.keys(benchmarkErrors).length &&
				patchClean &&
				changedFiles.length > 0 &&
				coveredGoldFiles.length > 0,
		},
		traces: {
			drafterPredictions: drafterPredictionTrace,
			sourceRequests: sourceRequestTrace,
			predictions: predictionTrace,
			candidates: candidateTrace,
			// The Actor's wall time per call, beside its native service time, shows speculation's cost on its path.
			actorActions: actorActionTrace.map((action) => {
				const wait = toolWaits.get(action.settlement.actorAction.id);
				return {
					...action,
					wallMs: wait?.completedAt === undefined ? undefined : wait.completedAt - wait.startedAt,
				};
			}),
			// Event timestamps use epoch milliseconds; align the existing monotonic wait boundaries for joins.
			toolWaits: waitTrace,
			slowCalls,
		},
	};
}

function summarizeUsage(
	prefix: "actor" | "drafter",
	messages: readonly { readonly usage: AssistantMessage["usage"] }[],
) {
	const totals = messages.reduce(
		(total, { usage }) => ({
			cost: total.cost + usage.cost.total,
			tokens: total.tokens + usage.totalTokens,
			inputTokens: total.inputTokens + usage.input,
			outputTokens: total.outputTokens + usage.output,
			cacheReadTokens: total.cacheReadTokens + usage.cacheRead,
			cacheWriteTokens: total.cacheWriteTokens + usage.cacheWrite,
		}),
		{ cost: 0, tokens: 0, inputTokens: 0, outputTokens: 0, cacheReadTokens: 0, cacheWriteTokens: 0 },
	);
	return Object.fromEntries(
		Object.entries(totals).map(([key, value]) => [`${prefix}${key[0]!.toUpperCase()}${key.slice(1)}`, value]),
	);
}

function benchmarkShellEnvironment(): Record<string, string> {
	return Object.fromEntries(
		Object.entries(process.env).filter(
			(entry): entry is [string, string] => entry[1] !== undefined && !SECRET_VARIABLE.test(entry[0]),
		),
	);
}

/** The dataset rows are fetched once per repository cache: every run of a suite reads the same rows. */
async function datasetRow(instanceID: string, cache: string): Promise<DatasetRow> {
	let value: unknown = await readFile(cache, "utf8").then(JSON.parse, () => undefined);
	if (!value) {
		const response = await fetch(DATASET_ROWS);
		if (!response.ok) throw new Error(`Dataset request failed with HTTP ${response.status}`);
		await writeFile(cache, JSON.stringify((value = await response.json())));
	}
	if (!value || typeof value !== "object" || !("rows" in value) || !Array.isArray(value.rows)) {
		throw new Error("Dataset response has no rows");
	}
	for (const item of value.rows) {
		if (!item || typeof item !== "object" || !("row" in item)) continue;
		const row = validDatasetRow(item.row);
		if (row?.instance_id === instanceID) return row;
	}
	throw new Error(`Claw-SWE-Bench Lite instance not found: ${instanceID}`);
}

function validDatasetRow(value: unknown): DatasetRow | undefined {
	if (!value || typeof value !== "object") return undefined;
	const row = value as Partial<Record<keyof DatasetRow, unknown>>;
	for (const key of [
		"instance_id",
		"repo",
		"base_commit",
		"patch",
		"test_patch",
		"problem_statement",
		"language",
		"source_dataset",
	] as const) {
		if (typeof row[key] !== "string") return undefined;
	}
	for (const key of ["FAIL_TO_PASS", "PASS_TO_PASS"] as const) {
		if (!Array.isArray(row[key]) || !row[key].every((item) => typeof item === "string")) return undefined;
	}
	return row as DatasetRow;
}

function model(value: string): Model<Api> {
	const separator = value.indexOf("/");
	if (separator <= 0 || separator === value.length - 1)
		throw new Error(`Invalid model ${value}; expected provider/id`);
	const providerName = value.slice(0, separator);
	const modelID = value.slice(separator + 1);
	const resolved = modelRuntime.getModel(providerName, modelID);
	if (!resolved) throw new Error(`Unknown model ${value}`);
	return values["model-base-url"] ? { ...resolved, baseUrl: values["model-base-url"] } : resolved;
}

async function compilerSearchPaths(language: string): Promise<string[]> {
	const languages = language.split("/").filter((name) => name === "C++" || name === "C");
	const paths = await Promise.all(languages.map(async (name) => {
		const compiler = name === "C++" ? process.env.CXX ?? "c++" : process.env.CC ?? "cc";
		const { stderr } = await execHostFile(compiler, ["-E", "-v", "-x", name.toLowerCase(), os.devNull], {
			cwd: os.tmpdir(), encoding: "utf8", env: { ...process.env, LC_ALL: "C" }, timeout: 5000,
		}).catch(() => ({ stderr: "" }));
		return (stderr.split("#include <...> search starts here:")[1]?.split("End of search list.")[0] ?? "")
			.split(/\r?\n/).map((s) => s.trim()).filter((s) => path.isAbsolute(s));
	}));
	return [...new Set(paths.flat())];
}

function patchFiles(patch: string): string[] {
	return [
		...new Set(
			patch
				.split(/\r?\n/)
				.flatMap((line) =>
					line.startsWith("diff --git a/") ? [line.slice("diff --git a/".length).split(" b/")[0]!] : [],
				),
		),
	];
}

function lines(value: string): string[] {
	return value
		.split(/\r?\n/)
		.map((line) => line.trim())
		.filter(Boolean);
}

function numberOption(
	option: string,
	kind: "positive integer" | "non-negative integer" | "non-negative number" = "positive integer",
): number {
	const parsed = Number(Reflect.get(values, option));
	if (
		!Number.isFinite(parsed) ||
		(kind !== "non-negative number" && !Number.isInteger(parsed)) ||
		(kind === "positive integer" ? parsed <= 0 : parsed < 0)
	)
		throw new Error(`--${option} must be a ${kind}`);
	return parsed;
}

function required(value: string | undefined, option: string): string {
	if (!value?.trim()) throw new Error(`${option} is required`);
	return value.trim();
}

async function exists(value: string): Promise<boolean> {
	try {
		await stat(value);
		return true;
	} catch {
		return false;
	}
}

function command(file: string, args: readonly string[], cwd?: string): Promise<CommandResult> {
	return execHostFile(file, args, {
		cwd,
		env: benchmarkShellEnvironment(),
		maxBuffer: 32 * 1024 * 1024,
	}).catch((error) => {
		if (error.stderr === undefined) throw error;
		throw new Error(`${file} ${args.join(" ")} failed: ${error.stderr || error.message}`);
	});
}
