import { execFile } from "node:child_process";
import { mkdir, readdir, readFile, writeFile } from "node:fs/promises";
import path from "node:path";
import { promisify } from "node:util";
import { afterEach, expect, test } from "vitest";
import { temporaryDirectories } from "./filesystem.ts";

const dirs = temporaryDirectories("pi-pattern-seed-");
afterEach(dirs.dispose);

test.each(["fresh", "existing-empty", "nonempty"])("pattern seed directory ownership (%s)", async (mode) => {
	const root = await dirs.create();
	const state = path.join(root, "state");
	const tape = path.join(root, "run.session.jsonl");
	await writeFile(tape, JSON.stringify({ cwd: root, id: "session" }));
	await writeFile(path.join(root, "run.json"), JSON.stringify({
		metadata: { repo: "held" }, traces: { actorActions: [] },
	}));
	const seed = () => promisify(execFile)(process.execPath, [
		"bench/pattern-trace-replay.mjs", "--seed-for", "held", "--state-dir", state, tape,
	]);
	if (mode !== "fresh") await mkdir(state);
	if (mode === "nonempty") {
		const existing = path.join(state, "history.json");
		await writeFile(existing, "prior history");
		await expect(seed()).rejects.toThrow("Pattern seed state directory must be empty");
		expect(await readFile(existing, "utf8")).toBe("prior history");
		expect(await readdir(state)).toEqual(["history.json"]);
	} else {
		const submissions = mode === "existing-empty" ? [seed(), seed()] : [seed()];
		const attempts = await Promise.allSettled(submissions);
		const winners = attempts.flatMap((attempt) =>
			attempt.status === "fulfilled" ? [JSON.parse(attempt.value.stdout)] : [],
		);
		expect(winners).toEqual([{ heldOut: "held", trainingSessions: 0 }]);
	}
});
