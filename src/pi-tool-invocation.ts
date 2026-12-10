import {
	createBashToolDefinition,
	createEditToolDefinition,
	createFindToolDefinition,
	createGrepToolDefinition,
	createLsToolDefinition,
	createReadToolDefinition,
	createWriteToolDefinition,
	formatSize,
	getAgentDir,
	getShellConfig,
	truncateHead,
	truncateLine,
	VERSION,
	type ExtensionContext,
	type ToolsOptions,
} from "@earendil-works/pi-coding-agent";
import assert from "node:assert/strict";
import { AsyncLocalStorage } from "node:async_hooks";
import { spawn } from "node:child_process";
import { readdirSync, writeFileSync } from "node:fs";
import fs from "node:fs/promises";
import { createRequire } from "node:module";
import os from "node:os";
import path from "node:path";
import process from "node:process";
import { createInterface } from "node:readline";
import type { Worker } from "node:worker_threads";

import { PI_ACTION_SEMANTICS, resolvePiToolPath } from "./action-semantics.ts";
import { bindResourceOperation } from "./agent-execution-world.ts";
import { speculativeConfig } from "./config-schema.ts";
import {
	RESOURCE_OBSERVATION_EFFECTS,
	toolErrorSettlement,
	type ToolInvocation,
	type ToolSettlement,
} from "./execution-world.ts";
import { captureStableFile } from "./filesystem-evidence.ts";
import {
	asRecord,
	estimateStructuredBytes,
	execHostFile,
	isRecord,
	isSafeCount,
	relativeFilesystemPath,
	resourceBudgetError,
	resolveHostExecutable,
	slash,
	speculativeTempDir,
} from "./primitives.ts";
import {
	createSerializablePreparationBinding,
	type ToolFilesystemOperations,
} from "./resource-version.ts";
import { PendingTasks, SharedAbortScope } from "./runtime-lifecycle.ts";
import { TimelineInterval } from "./task-timing.ts";
const requirePi = createRequire(import.meta.resolve("@earendil-works/pi-coding-agent"));
const { Minimatch } = requirePi("minimatch") as {
	Minimatch: new (
		pattern: string,
		options: object,
	) => {
		match(name: string, partial?: boolean): boolean;
		globParts: string[][];
	};
};
const ignore: (options: object) => import("ignore").Ignore = requirePi("ignore");
function qualifiedPi(): boolean {
	const { strictHostVersionCheck, hostVersions } = speculativeConfig().runtime;
	return !strictHostVersionCheck || hostVersions.includes(VERSION);
}
export const PI_CLOSED_SEARCH_TOOLS: readonly string[] = ["find", "grep"];
// Pi's read resolver/sniffer are private APIs. Other versions retain observation, not assumed authority.
export const PI_OPERATION_TOOLS: Readonly<Record<"resources" | "workspace" | "process", readonly string[]>> =
	{
		resources: ["read", "ls"],
		workspace: ["write", "edit"],
		process: ["bash"],
	};
const toolFactories = {
	read: createReadToolDefinition,
	bash: createBashToolDefinition,
	edit: createEditToolDefinition,
	write: createWriteToolDefinition,
	grep: createGrepToolDefinition,
	find: createFindToolDefinition,
	ls: createLsToolDefinition,
};
type PiToolName = keyof typeof toolFactories;
export type PiToolDefinition = ReturnType<(typeof toolFactories)[PiToolName]>;
/** Stock definitions and their public operation seams; shared by Actor and isolated runners. */
export function createPiToolDefinitions(
	cwd: string,
	options: ToolsOptions = {},
): Map<string, PiToolDefinition> {
	return new Map(
		(Object.keys(toolFactories) as PiToolName[]).map((tool) => [
			tool,
			toolFactories[tool](cwd, options[tool] as never),
		]),
	);
}
export interface PiToolInvocationOptions {
	readonly cwd: string;
	readonly environment: Readonly<Record<string, string>>;
	readonly shellPath?: string;
	readonly shellCommandPrefix?: string;
	readonly autoResizeImages?: boolean;
	readonly modelSupportsImages?: boolean;
}
let cachedMimeModule: Promise<{ detectSupportedImageMimeType(buf: Buffer): string | null }> | undefined;
const loadMimeModule = () =>
	(cachedMimeModule ??= import(new URL("./utils/mime.js", import.meta.resolve("@earendil-works/pi-coding-agent")).href));
/** Exact stock-Pi process identity shared by K(a) construction and isolated replay. */
export function resolvePiToolInvocation(
	tool: string,
	input: unknown,
	options: PiToolInvocationOptions,
): ToolInvocation | undefined {
	if (!qualifiedPi()) return;
	if ([...PI_OPERATION_TOOLS.resources, ...PI_OPERATION_TOOLS.workspace].includes(tool)) {
		const { cwd, autoResizeImages = true, modelSupportsImages = true } = options;
		const executor = "pi.filesystem.local";
		const requested = tool === "read" ? asRecord(input)?.path : undefined;
		const filesystem: NonNullable<ToolInvocation["filesystem"]> = async (view, request) => {
			const denied = (): never => {
				throw new Error("Filesystem operation is not authorized by this execution world");
			};
			const operations = {
				...view,
				access: (target: string) => view.access(target, tool === "edit"),
				exists: view.exists ?? denied,
				stat: view.stat ? (target: string) => view.stat!(target, "type", false) : denied,
				readdir: view.readdir ?? denied,
				writeFile: view.writeFile ?? denied,
				mkdir: view.mkdir ?? denied,
				detectImageMimeType: async (target: string) =>
					(await loadMimeModule()).detectSupportedImageMimeType(
						await view.readFile(target, speculativeConfig().search.imageSniffBytes),
					),
			};
			const definition = toolFactories[tool as PiToolName](cwd, { autoResizeImages, operations } as never);
			// The qualified stock read executor consults only model.input, never other context fields.
			const context = {
				model: { input: modelSupportsImages ? ["image"] : [] },
			} as ExtensionContext;
			const args =
				tool === "read" && typeof requested === "string"
					? { ...(request.args as object), path: resolvePiToolPath(requested, cwd) }
					: request.args;
			// Stock cancellation can reject before its internal operation and image worker finish.
			const result = await settleFilesystemOperation<ToolSettlement["result"]>(
				() => definition.execute(request.callID, args as never, undefined, undefined, context),
				request.signal,
			);
			return { result, isError: false };
		};
		return {
			executor,
			identity: { executor, cwd, autoResizeImages, modelSupportsImages },
			...bindResourceOperation(
				filesystem,
				path.parse(cwd).root,
				undefined,
				tool === "read" ? "single_query" : PI_ACTION_SEMANTICS.definition(tool)?.effect === "observation",
			),
		};
	}
	const record = asRecord(input);
	if (!PI_OPERATION_TOOLS.process.includes(tool) || typeof record?.command !== "string") return;
	const shell = getShellConfig(options.shellPath);
	const executor = "pi.bash.local";
	const shared = {
		cwd: options.cwd,
		environment: options.environment,
		shell: shell.shell,
		shellArgs: [...shell.args],
		commandTransport: shell.commandTransport ?? "argv",
	};
	return {
		executor,
		identity: {
			executor,
			...shared,
			...(options.shellCommandPrefix ? { commandPrefix: options.shellCommandPrefix } : {}),
		},
		process: {
			...shared,
			command: options.shellCommandPrefix
				? `${options.shellCommandPrefix}\n${record.command}`
				: record.command,
			...(typeof record.timeout === "number" ? { timeout: record.timeout } : {}),
		},
	};
}

/** Pi's bash throws once a completed command exits non-zero, appending this status last (aborts and timeouts append others). */
export function piToolErrorSettlement(tool: string, error: unknown): ToolSettlement {
	const code =
		tool === "bash" && error instanceof Error
			? /(?:^|\n\n)Command exited with code (\d+)$/.exec(error.message)?.[1]
			: undefined;
	return code === undefined
		? toolErrorSettlement(error)
		: { ...toolErrorSettlement(error), exitCode: Number(code) };
}
const filesystemCalls = new AsyncLocalStorage<Promise<void>[]>();
let filesystemExecutions = 0;
const ownFilesystemWorker = (worker: Worker) => {
	filesystemCalls.getStore()?.push(new Promise<void>((resolve) => worker.once("exit", () => resolve())));
};
/** Only the qualified stock filesystem contract runs here; unrelated Actor workers keep their owner. */
async function settleFilesystemOperation<Result>(
	operation: () => Promise<Result>,
	signal?: AbortSignal,
): Promise<Result> {
	signal?.throwIfAborted();
	const workers: Promise<void>[] = [];
	if (filesystemExecutions++ === 0) process.on("worker", ownFilesystemWorker);
	let result: Result;
	try {
		result = await filesystemCalls.run(workers, operation);
	} finally {
		// Node queues its worker-created event on nextTick, even if the tool already resolved.
		await new Promise<void>((resolve) => process.nextTick(resolve));
		while (workers.length) await Promise.all(workers.splice(0));
		if (--filesystemExecutions === 0) process.off("worker", ownFilesystemWorker);
	}
	signal?.throwIfAborted();
	return result;
}
export async function createClosedSearchProfile(cwd: string) {
	const profile = {
		id: "pi.captured-search",
		platform: process.platform,
		limits: speculativeConfig().search,
	};
	const root = path.parse(cwd).root;
	if (!qualifiedPi()) throw new Error(`Unqualified Pi version: ${VERSION}`);
	const unavailable: string[] = [];
	const engine = await prepareGrepEngine().catch((error) => {
		unavailable.push(String(error));
		return undefined;
	});
	const invocations = new Map<string, ToolInvocation>();
	for (const tool of PI_CLOSED_SEARCH_TOOLS) {
		if (tool === "grep" && !engine) continue;
		const semantics = PI_ACTION_SEMANTICS.definition(tool)!;
		invocations.set(tool, {
			executor: profile.id,
			identity: {
				profile,
				cwd,
				home: os.homedir(),
				...(tool === "grep" ? { engine: engine!.identity } : {}),
			},
			semantics: {
				...semantics,
				epoch: profile.id,
				effect: "observation",
				requirements: RESOURCE_OBSERVATION_EFFECTS,
				resourceScope: "captured_inputs",
				canonicalize: (input) => {
					const action = semantics.canonicalize(input, cwd);
					return action && { ...action, input: asRecord(input)! };
				},
			},
			...(tool === "grep"
				? {
						filesystem: (view: ToolFilesystemOperations, request: Parameters<NonNullable<ToolInvocation["filesystem"]>>[1]) =>
							runCapturedGrep(view, cwd, request.args as GrepInput, request.signal, engine!),
						filesystemRoot: root,
						checkCaptureBudget: (request: { readonly args: unknown; readonly signal: AbortSignal }) =>
							engine!.checkCaptureBudget(cwd, request.args as GrepInput, request.signal),
						canReconstruct: (
							inputs: { readonly hasPrepared: (binding: object, predicate?: (key: string) => boolean) => boolean },
							args: unknown,
						) => {
							const query = args as GrepInput;
							const suffix = `,${JSON.stringify([query.pattern, !!query.ignoreCase, !!query.literal]).slice(1)}`;
							return inputs.hasPrepared(engine!.matchesBinding, (key) => key.endsWith(suffix));
						},
						authoritative: (request: Parameters<NonNullable<ToolInvocation["filesystem"]>>[1]) =>
							engine!.search(cwd, request.args as GrepInput, request.signal),
					}
				: bindResourceOperation(
						(view, request) => runCapturedFind(view, cwd, request.args, request.signal),
						root,
						undefined,
						"single_query",
					)),
		});
	}
	return { profile, unavailable, invocations, dispose: async () => engine?.release() };
}

async function readSearchInput(
	view: ToolFilesystemOperations,
	file: string,
	charge: (file: string, size: number) => void,
): Promise<Buffer> {
	const { size } = await view.stat!(file, "type");
	if (!isSafeCount(size)) throw new Error("search input size unavailable");
	charge(file, size);
	const content = await view.readFile(file, size + 1);
	assert.equal(content.length, size, "search input size changed");
	return content;
}

function parseGrepGlob(raw: string | undefined, braceExpandMax: number) {
	if (!raw) return undefined;
	const negative = raw.startsWith("!");
	let pattern = raw
		.replace(/^(!?)\//u, "$1")
		.replace(/(?<!\\)\{([^{}]*)\}/gu, (_, alternatives: string) => {
			const parts = alternatives.split(/(?<!\\),/u).filter(Boolean);
			return parts.length > 1 ? `{${parts.join(",")}}` : (parts[0] ?? "");
		});
	const directoryPattern = pattern.endsWith("/");
	if (directoryPattern) pattern = pattern.slice(0, -1);
	const matcher = new Minimatch(negative ? pattern.slice(1) : pattern, {
		dot: true,
		matchBase: true,
		nocomment: true,
		nonegate: true,
		platform: "linux" as const,
		braceExpandMax,
	});
	const prunable = !negative && !directoryPattern && matcher.globParts.length > 0 && matcher.globParts.every((parts) => parts.length > 1);
	return { negative, directoryPattern, matcher, prunable };
}

/** Select names exclusively through the captured view; ignored directories are never enumerated. */
async function walkSearchInputs(
	view: ToolFilesystemOperations,
	cwd: string,
	target: string,
	pattern: string | undefined,
	signal: AbortSignal,
	engine?: Awaited<ReturnType<typeof prepareGrepEngine>>,
	expression?: string,
	ruleInputs?: [string, number][],
): Promise<{ kind: "selected"; files: string[] } | { kind: "entry_limit" }> {
	const limits = speculativeConfig().search;
	const grep = !!engine;
	const original = target;
	if (grep) {
		const root = await Promise.resolve(view.stat!(target, "type", false)).catch(() => {
			throw new Error(`Path not found: ${target}`);
		});
		if (root.isDirectory()) target = root.realPath!;
		if (process.platform !== "win32") cwd = (await view.stat!(cwd, "type", false)).realPath!;
	}
	const parsedGrep = grep ? parseGrepGlob(pattern, limits.braceExpandMax) : undefined;
	const negative = parsedGrep?.negative ?? false;
	const directoryPattern = parsedGrep?.directoryPattern ?? false;
	const matcher = grep
		? parsedGrep?.matcher
		: pattern
			? new Minimatch(pattern, {
					dot: true,
					matchBase: true,
					nocomment: true,
					nonegate: true,
					platform: "linux" as const,
					braceExpandMax: limits.braceExpandMax,
				})
			: undefined;
	const prunableGrepGlob = Boolean(parsedGrep?.prunable);
	type Rule = { directory: string; rank: number; matcher: import("ignore").Ignore };
	const layers = new Map<string, Rule[]>();
	const selected: string[] = [];
	let entries = 1;
	const entryLimit = grep ? Math.min(limits.maxEntries, limits.maxDirectoryEntries) : limits.maxEntries;
	if (entries > entryLimit) return { kind: "entry_limit" };
	let bytes = 0;
	let nameBytes = 0;
	const repositories = new Set<string>();
	const text = async (file: string) => {
		if (!(await view.exists!(file))) return undefined;
		const content = await readSearchInput(view, file, (name, size) => {
			if ((bytes += size) > limits.maxInputBytes) throw resourceBudgetError("search input byte budget");
			if (ruleInputs) {
				const relative = relativeFilesystemPath(target, name);
				ruleInputs.push([relative === undefined ? name : path.join(original, relative), size]);
			}
		});
		return content.toString("utf8");
	};
	const rules = async (
		directory: string,
		dirEntries?: ReadonlySet<string>,
		lowerEntries?: ReadonlySet<string>,
	): Promise<Rule[]> => {
		const cached = layers.get(directory);
		if (cached) return cached;
		const parent = path.dirname(directory);
		let inherited = directory === parent || (!grep && directory === cwd) ? [] : await rules(parent);
		let exclude = path.join(directory, ".git/info/exclude");
		let hasGit = false;
		const mayContain = (name: string) => !lowerEntries || lowerEntries.has(name);
		if (grep) {
			const git = path.join(directory, ".git");
			hasGit = Boolean(dirEntries?.has(".git") || (mayContain(".git") && (await view.exists!(git))));
			const hasJj =
				engine!.jj &&
				Boolean(
					dirEntries?.has(".jj") || (mayContain(".jj") && (await view.exists!(path.join(directory, ".jj")))),
				);
			if (hasGit || hasJj) {
				repositories.add(directory);
				inherited = inherited.filter((rule) => rule.rank > 1);
				if (hasGit && !(await view.stat!(git, "type", false)).isDirectory()) {
					const pointer = (await text(git))?.split(/\r?\n/u)[0];
					if (pointer?.startsWith("gitdir: ")) {
						const gitdir = path.resolve(cwd, pointer.slice(8));
						const common = (await text(path.join(gitdir, "commondir")))?.split(/\r?\n/u)[0];
						if (common) exclude = path.resolve(common.startsWith(".") ? gitdir : cwd, common, "info/exclude");
					}
				}
			} else if (repositories.has(parent)) repositories.add(directory);
		}
		const names = grep ? [exclude, ".gitignore", ".ignore", ".rgignore"] : [".gitignore"];
		const candidates = names
			.map((name, rank) => ({ rank, name }))
			.filter(({ rank, name }) => {
				if (grep && rank === 0 && !hasGit) return false;
				if (grep && rank < 2 && !repositories.has(directory)) return false;
				if ((!grep || rank > 0) && !dirEntries?.has(name) && !mayContain(name)) return false;
				return true;
			});
		const loaded = await Promise.all(
			candidates.map(async ({ rank, name }) => ({ rank, content: await text(path.resolve(directory, name)) })),
		);
		const local: Rule[] = [];
		for (const { rank, content } of loaded) {
			if (content !== undefined) {
				const matcher = ignore({ ignorecase: false }).add(content);
				if (grep && relativeFilesystemPath(directory, target) !== undefined)
					for (let name = target; name !== directory; name = path.dirname(name))
						matcher.add("!" + slash(path.relative(directory, name)).replace(/[\\*?\[\]!# ]/gu, "\\$&") + "/");
				local.push({ directory, rank, matcher });
			}
		}
		const result = [...inherited, ...local].sort((a, b) => a.rank - b.rank);
		layers.set(directory, result);
		return result;
	};
	const walk = async (
		file: string,
		prefetched?: Awaited<ReturnType<NonNullable<typeof view.stat>>>,
	): Promise<boolean> => {
		signal.throwIfAborted();
		const stat = prefetched ?? (await view.stat!(file, "entry", false));
		const root = file === target;
		if (!root && (stat.type === "symlink" || stat.type === "special")) {
			if (process.platform === "win32" && stat.type === "symlink")
				await Promise.resolve(view.stat!(file, "type", false)).catch(async (error) => {
					if (engine) await engine.execute(engine.root, ["--", expression!, "missing"], signal, file);
					throw error;
				});
			return true;
		}
		const directory = (stat.type === "symlink" ? await view.stat!(file, "type", false) : stat).isDirectory();
		const relative = slash(path.relative(target, file));
		const name = grep
			? slash(path.relative(cwd, path.join(original, relative)))
			: relative + (directory ? "/" : "");
		const spellings = grep ? [name] : [name, `./${name}`, slash(file) + (directory ? "/" : "")];
		const matches = (!directoryPattern || directory) && spellings.some((name) => matcher?.match(name));
		let ignored = false;
		if (!root) {
			if ((directory && path.basename(file) === ".git") || (!grep && path.basename(file) === "node_modules"))
				return true;
			for (const rule of await rules(path.dirname(file))) {
				const result = rule.matcher.test(slash(path.relative(rule.directory, file)) + (directory ? "/" : ""));
				if (result.ignored || result.unignored) ignored = result.ignored;
			}
			if (grep && matcher && matches) ignored = !!negative;
			if (ignored) return true;
		}
		if (directory) {
			if (!grep && relative && matches) selected.push(file + path.sep);
			if (
				relative &&
				matcher &&
				(!grep
					? matcher.globParts.every((parts) => parts.length > 1) &&
						!spellings.some((spelling) => matcher.match(spelling.replace(/\/$/u, ""), true))
					: prunableGrepGlob && name !== "" && !name.startsWith("..") && !matcher.match(name, true))
			)
				return true;
			const names = await view.readdir!(file);
			await rules(
				file,
				process.platform === "linux" ? new Set(names) : undefined,
				new Set(names.map((entry) => entry.toLowerCase())),
			);
			// Every listed child requires an entry observation, including ones later excluded by a rule.
			if ((entries += names.length) > entryLimit) return false;
			const children = names.map((name) => {
				assert.ok(path.basename(name) === name && name !== "." && name !== "..", "invalid directory entry");
				return path.join(file, name);
			});
			const stats =
				children.length > 1
					? await Promise.all(
							children.map((child) => Promise.resolve(view.stat!(child, "entry", false)).catch(() => undefined)),
						)
					: undefined;
			for (let index = 0; index < children.length; index++) {
				if (!await walk(children[index]!, stats?.[index])) return false;
			}
		} else if (grep ? root || !matcher || negative || matches : matches) {
			if (grep)
				assert.ok(
					(nameBytes += Buffer.byteLength(file) + 1) <= limits.maxResultBytes,
					"selected name budget",
				);
			selected.push(file);
		}
		return true;
	};
	if (!await walk(target)) return { kind: "entry_limit" };
	const files = (grep ? selected.map((file) => path.join(original, path.relative(target, file))) : selected).sort(
		(a, b) => Buffer.compare(Buffer.from(a), Buffer.from(b)),
	);
	return { kind: "selected", files };
}

const findSelectionBinding = createSerializablePreparationBinding(
	{ platform: process.platform, namespace: "pi.find-file-selection" },
	(value) =>
		isRecord(value) &&
		(value.kind === "entry_limit" ||
			(value.kind === "selected" && Array.isArray(value.files) && value.files.every(isSearchPath))),
);

async function runCapturedFind(
	view: ToolFilesystemOperations,
	cwd: string,
	args: unknown,
	signal: AbortSignal,
): Promise<ToolSettlement> {
	const limits = speculativeConfig().search;
	const { execute } = createFindToolDefinition(cwd, {
		operations: {
			exists: view.exists!,
			glob: async (pattern, target, { limit }) => {
				const select = (inputs: ToolFilesystemOperations, active: AbortSignal) =>
					walkSearchInputs(inputs, cwd, target, pattern, active);
				const result = view.prepare
					? await view.prepare(
							findSelectionBinding,
							JSON.stringify([
								cwd,
								target,
								pattern,
								limits.maxEntries,
								limits.maxInputBytes,
								limits.braceExpandMax,
							]),
							async (inputs, active) => {
								const value = await select(inputs, active);
								return { value, bytes: estimateStructuredBytes(value), dispose: () => {} };
							},
							async (value) => value,
							target,
							signal,
						)
					: await select(view, signal);
				if (result.kind === "entry_limit") throw resourceBudgetError("search entry budget");
				return result.files.slice(0, limit);
			},
		},
	});
	const result = await execute("captured-find", args as never, signal, undefined, {} as ExtensionContext);
	return { result, isError: false };
}

async function prepareGrepEngine() {
	const limits = speculativeConfig().search;
	const { getToolPath } = await import(
		new URL("./utils/tools-manager.js", import.meta.resolve("@earendil-works/pi-coding-agent")).href
	);
	const selected: string | null = getToolPath("rg");
	const name = process.platform === "win32" ? "rg.exe" : "rg";
	const binary = await captureStableFile(
		await resolveHostExecutable(
			limits.executable || (selected && path.isAbsolute(selected) ? selected : undefined),
			"rg",
			[path.join(getAgentDir(), "bin", name)],
			process.platform === "win32" ? [name] : [],
		),
		speculativeConfig().processReuse.privateFileBytes,
		true,
	);
	const root = await fs.mkdtemp(path.join(speculativeTempDir(), "pi-captured-search-"));
	const executable = path.join(root, name);
	const probeRoot = path.join(root, "qualification");
	const pendingCleanup = new PendingTasks();
	const cleanup = (dir: string) => void pendingCleanup.track(fs.rm(dir, { recursive: true, force: true }).catch(() => {}));
	const release = async () => {
		await pendingCleanup.drain();
		await fs.rm(root, { recursive: true, force: true });
	};
	const environment = {
		HOME: os.homedir(),
		LC_ALL: "C",
		...(process.env.SystemRoot ? { SystemRoot: process.env.SystemRoot } : {}),
	};
	const flags = [
		"--no-config",
		"--sort=path",
		"--no-ignore",
		"--json",
		"--line-number",
		"--color=never",
		"--hidden",
	];
	const execute = async (cwd: string, args: string[], signal: AbortSignal, missing?: string) => {
		const result = await execHostFile(executable, [...flags, ...args], {
			cwd,
			env: environment,
			signal,
			windowsHide: true,
			encoding: "utf8",
			maxBuffer: cwd === probeRoot ? limits.maxResultBytes : limits.maxInputBytes,
		}).catch((error) => {
			if (error.code === 1) return { stdout: "", stderr: "" };
			if (error.stderr) {
				const message = String(error.stderr).trim();
				throw new Error(
					missing
						? message.replace(
								/^rg: missing:(?: IO error for operation on missing:)?/u,
								() => `rg: ${missing}:`,
							)
						: message,
				);
			}
			throw error;
		});
		signal.throwIfAborted();
		const matches = new Map<string, GrepMatch[]>();
		for (const line of result.stdout.split("\n")) {
			if (!line || !line.includes('"type":"match"')) continue;
			const { type, data } = JSON.parse(line);
			if (type !== "match") continue;
			const key = path.basename(data.path.text);
			if (!matches.has(key)) matches.set(key, []);
			matches.get(key)!.push({ line_number: data.line_number, lines: data.lines });
		}
		return matches;
	};
	try {
		await fs.writeFile(executable, binary.content!, { flag: "wx", mode: 0o500 });
		await fs.mkdir(path.join(probeRoot, ".jj"), { recursive: true });
		for (const file of ["probe", "ignored"])
			await fs.writeFile(path.join(probeRoot, file), "capability-probe\n");
		await fs.writeFile(path.join(probeRoot, ".gitignore"), "ignored\n");
		const args = ["--ignore", "--no-ignore-parent", "--no-ignore-global", "--", "capability-probe", "."];
		const probe = await execute(
			probeRoot,
			args,
			AbortSignal.timeout(speculativeConfig().subcomputation.socketTimeoutMs),
		);
		assert.equal(probe.get("probe")?.[0]?.line_number, 1);
		const jj = !probe.has("ignored");
		await fs.rm(probeRoot, { recursive: true });
		const identity = {
			sha256: binary.hash,
			platform: process.platform,
			arch: process.arch,
			environment,
			flags,
		};
		const matchesBinding = createSerializablePreparationBinding(
			{ engine: identity, namespace: "pi.captured-grep" },
			acceptsGrepMatches,
		);
		const selectionBinding = createSerializablePreparationBinding(
			{ engine: identity, jj, namespace: "pi.search-file-selection" },
			(value) => isRecord(value) && (value.kind === "entry_limit" || (value.kind === "selected" &&
				Array.isArray(value.files) && value.files.every(isSearchPath) &&
				Array.isArray(value.ruleInputs) && value.ruleInputs.every((item) =>
					Array.isArray(item) && item.length === 2 && isSearchPath(item[0]) && isSafeCount(item[1])))),
		);
		const paths = (glob: string | undefined, directory: boolean) => [
			"--ignore", "--no-ignore-global",
			...(glob ? ["--glob", glob] : []),
			...(directory ? ["--glob", "!.git/"] : []),
		];
		const withinRawEntryBudget = (dirRoot: string, limit: number): boolean => {
			const stack = [dirRoot];
			let entries = 1;
			try {
				while (stack.length) {
					const dir = stack.pop()!;
					for (const entry of readdirSync(dir, { withFileTypes: true })) {
						if (++entries > limit) return false;
						if (entry.name !== ".git" && entry.isDirectory()) stack.push(path.join(dir, entry.name));
					}
				}
				return true;
			} catch {
				return false;
			}
		};
		const checkCaptureBudget = async (cwd: string, query: GrepInput, signal: AbortSignal) => {
			signal.throwIfAborted();
			const target = resolvePiToolPath(query.path || ".", cwd);
			if (!await fs.stat(target).then((stat) => stat.isDirectory(), () => false)) return;
			const { maxDirectoryEntries, maxEntries } = speculativeConfig().search;
			const limit = Math.min(maxDirectoryEntries, maxEntries);
			if (!limit) throw resourceBudgetError("search entry budget");
			if (withinRawEntryBudget(target, limit)) return;
			// Count both files and their unique unseen parent directories to match walkSearchInputs' entryLimit.
			let entries = 1;
			const seenDirs = new Set<string>([target]);
			let remainder = "";
			const parsed = parseGrepGlob(query.glob, speculativeConfig().search.braceExpandMax);
			const budgetGlob =
				query.glob && (parsed?.negative || (parsed?.prunable && relativeFilesystemPath(cwd, target) !== undefined))
					? query.glob
					: undefined;
			const child = spawn(executable, ["--no-config", "--hidden", ...paths(budgetGlob, true), "--files", "--null", "--", target], {
				cwd, env: environment, signal, windowsHide: true, stdio: ["ignore", "pipe", "ignore"],
			});
			const recordFile = (filePath: string) => {
				if (!filePath || entries > limit) return;
				entries++;
				for (let dir = path.dirname(filePath); dir && dir !== path.dirname(dir) && !seenDirs.has(dir); dir = path.dirname(dir)) {
					seenDirs.add(dir);
					if (++entries > limit) break;
				}
				if (entries > limit) child.kill();
			};
			await new Promise<void>((resolve, reject) => {
				child.once("error", reject);
				child.once("close", () => resolve());
				child.stdout.on("data", (chunk: Buffer) => {
					if (entries > limit) return;
					const text = remainder + chunk.toString("utf8");
					const parts = text.split("\0");
					remainder = parts.pop() ?? "";
					for (const part of parts) {
						recordFile(part);
						if (entries > limit) break;
					}
				});
			});
			if (remainder) recordFile(remainder);
			signal.throwIfAborted();
			if (entries > limit) throw resourceBudgetError("search entry budget");
		};
		const search = async (cwd: string, query: GrepInput, signal: AbortSignal) => {
			const target = resolvePiToolPath(query.path || ".", cwd);
			const directory = await fs.stat(target).then((s) => s.isDirectory(), () => {
				throw new Error(`Path not found: ${target}`);
			});
			const limit = Math.max(1, query.limit ?? limits.grepLimit);
			const args = [...flags, ...paths(query.glob, directory)];
			if (query.literal) args.push("--fixed-strings");
			if (query.ignoreCase) args.push("--ignore-case");
			const child = spawn(executable, [...args, "--", query.pattern, target], {
				cwd, env: environment, signal, windowsHide: true, stdio: ["ignore", "pipe", "pipe"],
			});
			let diagnostic = "", count = 0;
			child.stderr.setEncoding("utf8").on("data", (text: string) => {
				if (diagnostic.length < limits.displayBytes) diagnostic += text;
			});
			const closed = new Promise<number | null>((resolve, reject) => {
				child.once("error", reject);
				child.once("close", resolve);
			});
			const rows = new Map<string, GrepMatch[]>();
			const collect = async () => {
				for await (const line of createInterface({ input: child.stdout, crlfDelay: Infinity })) {
					if (!line.includes('"type":"match"')) continue;
					const { type, data } = JSON.parse(line);
					if (type !== "match") continue;
					const file: string = data.path.text ?? Buffer.from(data.path.bytes, "base64").toString();
					let hits = rows.get(file);
					if (!hits) rows.set(file, (hits = []));
					hits.push(data);
					if (++count >= limit) { child.kill(); break; }
				}
			};
			try {
				const [, code] = await Promise.all([collect(), closed]);
				signal.throwIfAborted();
				if (count < limit && code !== 0 && code !== 1) throw new Error(diagnostic.trim() || `rg exited ${code}`);
				return formatGrep(query, target, directory, [...rows.keys()], [...rows.values()], (file) => fs.readFile(file));
			} finally {
				child.kill();
				await closed.catch(() => {});
			}
		};
		return { root, identity, matchesBinding, selectionBinding, execute, search, checkCaptureBudget, cleanup, release, jj };
	} catch (error) {
		await release();
		throw error;
	}
}

type GrepInput = Parameters<ReturnType<typeof createGrepToolDefinition>["execute"]>[1];
type GrepMatch = { line_number: number; lines: { text?: string; bytes?: string } };
const isSearchPath = (value: unknown): value is string =>
	typeof value === "string" && !value.includes("\0") && path.isAbsolute(value);
function acceptsGrepMatches(value: unknown): boolean {
	return (
		Array.isArray(value) &&
		value.every(
			(match) =>
				isRecord(match) &&
				isSafeCount(match.line_number, 1) &&
				isRecord(match.lines) &&
				(typeof match.lines.text === "string" || typeof match.lines.bytes === "string"),
		)
	);
}

async function runCapturedGrep(
	view: ToolFilesystemOperations,
	cwd: string,
	query: GrepInput,
	signal: AbortSignal,
	engine: Awaited<ReturnType<typeof prepareGrepEngine>>,
): Promise<ToolSettlement> {
	const limits = speculativeConfig().search;
	const target = resolvePiToolPath(query.path || ".", cwd);
	const cancelled = new AbortController();
	const active = AbortSignal.any([signal, cancelled.signal]);
	let remaining = limits.maxInputBytes;
	const admitted = new Map<string, number>();
	const charge = (file: string, size: number) => {
		if (admitted.has(file)) assert.equal(size, admitted.get(file), "search input size changed");
		else {
			if (size > remaining) throw resourceBudgetError("search input byte budget");
			remaining -= size;
			admitted.set(file, size);
		}
	};
	const select = async (inputs: ToolFilesystemOperations, signal: AbortSignal) => {
		const ruleInputs: [string, number][] = [];
		const result = await walkSearchInputs(inputs, cwd, target, query.glob, signal, engine, query.pattern, ruleInputs);
		return result.kind === "entry_limit" ? result : { ...result, ruleInputs };
	};
	const directory = await Promise.resolve(view.stat!(target, "type", false)).then(
		(stat) => stat.isDirectory(),
		() => { throw new Error(`Path not found: ${target}`); },
	);
	const selection = view.prepare && directory
		? await view.prepare(
			engine.selectionBinding,
			JSON.stringify([cwd, target, query.glob ?? null, limits.maxEntries, limits.maxDirectoryEntries,
				limits.maxInputBytes, limits.maxResultBytes, limits.braceExpandMax]),
			async (inputs, signal) => {
				const value = await select(inputs, signal);
				return { value, bytes: estimateStructuredBytes(value), dispose: () => {} };
			},
			async (value) => value, target, active,
		)
		: await select(view, active);
	if (selection.kind === "entry_limit") throw resourceBudgetError("search entry budget");
	const { files } = selection;
	for (const [name, size] of selection.ruleInputs) charge(name, size);
	let pending: {
		source: string;
		inputs: ToolFilesystemOperations;
		signal: AbortSignal;
		run: <T>(fn: () => T) => T;
	}[] = [];
	let batch: Promise<GrepMatch[][]> | undefined;
	let pendingLookups = 0;
	let flushWaiters: (() => void)[] = [];
	const finishLookup = () => {
		if (--pendingLookups <= 0) {
			pendingLookups = 0;
			for (const wake of flushWaiters.splice(0)) wake();
		}
	};
	const enqueue = (source: string, inputs: ToolFilesystemOperations, signal: AbortSignal, onQueued?: () => void) => {
		const run = AsyncLocalStorage.snapshot();
		const index = pending.push({ source, inputs, signal, run }) - 1;
		batch ??= (pendingLookups > 1
			? new Promise<void>((resolve) => flushWaiters.push(resolve))
			: new Promise<void>(setImmediate)
		).then(() =>
			TimelineInterval.collect(async () => {
				const inputs = pending;
				pending = [];
				batch = undefined;
				const root = await fs.mkdtemp(path.join(engine.root, "matches-"));
				const scope = new SharedAbortScope();
				const release = inputs.map((item) => scope.acquire(item.signal));
				try {
					const stats = await Promise.allSettled(
						inputs.map((item) =>
							item.source
								? item.run(() => Promise.resolve(item.inputs.stat!(item.source, "type")))
								: Promise.resolve({ size: 0 }),
						),
					);
					const sizes = inputs.map((item, index) => {
						scope.signal.throwIfAborted();
						const settled = stats[index]!;
						if (settled.status === "rejected") throw settled.reason;
						if (!item.source) return 0;
						const { size } = settled.value;
						if (!isSafeCount(size)) throw new Error("search input size unavailable");
						charge(item.source, size);
						return size;
					});
					const contents = await Promise.allSettled(
						inputs.map(async (item, index) => {
							scope.signal.throwIfAborted();
							const content = item.source
								? await item.run(() => item.inputs.readFile(item.source, sizes[index]! + 1))
								: Buffer.alloc(0);
							if (item.source) assert.equal(content.length, sizes[index]!, "search input size changed");
							const stagedPath = path.join(root, String(index));
							if (process.platform === "linux" && content.length <= 65536) writeFileSync(stagedPath, content);
							else await fs.writeFile(stagedPath, content);
						}),
					);
					for (const settled of contents) if (settled.status === "rejected") throw settled.reason;
					const args = ["--", query.pattern, root];
					if (query.ignoreCase) args.unshift("--ignore-case");
					if (query.literal) args.unshift("--fixed-strings");
					const byFile = await engine.execute(root, args, scope.signal);
					return inputs.map((_, index) => byFile.get(String(index)) ?? []);
				} finally {
					for (const withdraw of release) withdraw();
					engine.cleanup(root);
				}
			}).then((evaluation) => evaluation.output),
		);
		onQueued?.();
		return batch.then((results) => {
			signal.throwIfAborted();
			return results[index]!;
		});
	};
	const matchesFor = (source: string) => {
		let lookupDone = false;
		const markLookupDone = () => {
			if (!lookupDone) {
				lookupDone = true;
				finishLookup();
			}
		};
		const build = async (inputs: ToolFilesystemOperations, signal: AbortSignal) => {
			const value = await enqueue(source, inputs, signal, markLookupDone);
			return { value, bytes: estimateStructuredBytes(value), dispose: () => {} };
		};
		const key = JSON.stringify([source, query.pattern, !!query.ignoreCase, !!query.literal]);
		const consume = async (rows: GrepMatch[]) => {
			if (source && !admitted.has(source)) {
				const { size } = await view.stat!(source, "type");
				if (!isSafeCount(size)) throw new Error("search input size unavailable");
				charge(source, size);
			}
			return rows;
		};
		const job = source && view.prepare
			? view.prepare(engine.matchesBinding, key, build, consume, source, active)
			: build(view, active).then((result) => consume(result.value));
		return job.finally(markLookupDone);
	};
	const limit = Math.max(1, query.limit ?? limits.grepLimit);
	const matches: GrepMatch[][] = [];
	let found = 0;
	const names = files.length ? files : [""]; // Still run rg to validate the expression on an empty search.
	const batchFloor = Math.min(16, limit);
	while (matches.length < names.length && found < limit) {
		active.throwIfAborted();
		const size = Math.min(128, Math.max(batchFloor, limit - found));
		const slice = names.slice(matches.length, matches.length + size);
		pendingLookups += slice.length;
		const jobs = slice.map(matchesFor);
		try {
			for (const rows of await Promise.all(jobs)) {
				matches.push(rows);
				found += rows.length;
			}
		} catch (error) {
			cancelled.abort(error);
			await Promise.allSettled(jobs);
			throw error;
		}
	}
	return formatGrep(query, target, directory, files, matches, (file) => readSearchInput(view, file, charge));
}
async function formatGrep(query: GrepInput, target: string, directory: boolean, files: string[],
	matches: GrepMatch[][], read: (file: string) => Buffer | Promise<Buffer>): Promise<ToolSettlement> {
	const limits = speculativeConfig().search;
	const limit = Math.max(1, query.limit ?? limits.grepLimit);
	const context = Math.max(0, query.context ?? 0);
	const output: string[] = [];
	let linesTruncated = false;
	let count = 0;
	for (const [index, rows] of matches.entries()) {
		if (count >= limit) break;
		if (!rows.length) continue;
		const file = files[index]!;
		const relative = path.relative(target, file);
		const label = directory && relative && !relative.startsWith("..") ? slash(relative) : path.basename(file);
		let lines: string[] | undefined;
		for (const match of rows.slice(0, limit - count)) {
			count++;
			const row = match.line_number;
			const inline = context
				? undefined
				: match.lines.text?.replace(/\r\n/g, "\n").replace(/\r/g, "").replace(/\n$/, "");
			if (inline === undefined)
				lines ??= (await read(file)).toString("utf8").replace(/\r\n?/g, "\n").split("\n");
			for (let i = Math.max(1, row - context); i <= Math.min(lines?.length ?? row, row + context); i++) {
				const line = truncateLine(
					inline ?? lines![i - 1] ?? "",
					inline === undefined ? limits.lineCharacters : undefined,
				);
				linesTruncated ||= line.wasTruncated;
				const delimiter = i === row ? ":" : "-";
				output.push(`${label}${delimiter}${i}${delimiter} ${line.text}`);
			}
		}
	}
	const truncation = truncateHead(output.join("\n"), {
		maxLines: Number.MAX_SAFE_INTEGER,
		maxBytes: limits.displayBytes,
	});
	const details: Record<string, unknown> = {};
	const notices: string[] = [];
	if (count >= limit) {
		details.matchLimitReached = limit;
		notices.push(`${limit} matches limit reached. Use limit=${limit * 2} for more, or refine pattern`);
	}
	if (truncation.truncated) {
		details.truncation = truncation;
		notices.push(`${formatSize(limits.displayBytes)} limit reached`);
	}
	if (linesTruncated) {
		details.linesTruncated = true;
		notices.push(`Some lines truncated to ${limits.lineCharacters} chars. Use read tool to see full lines`);
	}
	const text = count
		? truncation.content + (notices.length ? `\n\n[${notices.join(". ")}]` : "")
		: "No matches found";
	return {
		result: {
			content: [{ type: "text", text }],
			details: Object.keys(details).length ? details : undefined,
		},
		isError: false,
	};
}
