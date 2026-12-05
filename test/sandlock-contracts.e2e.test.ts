import { execFile } from "node:child_process";
import { chmod, copyFile, lstat, mkdir, readFile, readdir, realpath, rename, stat, symlink, unlink, utimes, writeFile } from "node:fs/promises";
import { constants } from "node:os";
import path from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { afterEach, expect, test } from "vitest";
import { resolveSpeculativeConfig, withSpeculativeConfig } from "../src/config-schema.ts";
import { executionRecords } from "../src/execution-observer.ts";
import { FILESYSTEM_METADATA_FIELDS } from "../src/filesystem-evidence.ts";
import { executionDomainCollector, resolveLinuxExecHelper } from "../src/linux-held-exec.ts";
import { resolveHostExecutable } from "../src/primitives.ts";
import { temporaryDirectories } from "./filesystem.ts";

const exec = promisify(execFile);
const roots = temporaryDirectories("pi-sandlock-");
afterEach(roots.dispose);
const linux = test.extend<{ root: string; probe: string }>({
	root: async ({}, use) => use(await roots.create()),
	probe: [async ({}, use) => {
		const build = temporaryDirectories("pi-sandlock-build-");
		try {
			const binary = path.join(await build.create(), "probe");
			const source = fileURLToPath(new URL("./sandlock-process-fixture.c", import.meta.url));
			await exec("cc", ["-static", "-std=c11", "-O2", "-Wall", "-Werror", source, "-o", binary]);
			await use(binary);
		} finally {
			await build.dispose();
		}
	}, { scope: "file" }],
}).skipIf(process.platform !== "linux");
const sandlock = process.env.PI_SPEC_SANDLOCK ?? "pi-speculative-sandlock";
const python = ["/usr/bin/python3", "-IBu", "-c"];
const flags = (root: string) => ["run", "--chroot", "/", "--cwd", root, "--fs-read", "/"];
const branch = (root: string, workdir = "/") => ["--workdir", workdir, "--fs-storage", path.join(root, "branch"), "--fs-branch", "writes", "--on-exit", "keep"];
function run(root: string, args: string[], options: string[] = []) {
	return exec(sandlock, [...flags(root), ...options, "--", ...args], {
		cwd: root, timeout: 15000, env: { ...process.env, SHELL: "/bin/sh" },
	});
}

async function resume(task: ReturnType<typeof run>, ready: string, update: () => Promise<void>) {
	const lines = createInterface({ input: task.child.stdout! });
	try {
		expect((await lines[Symbol.asyncIterator]().next()).value).toBe(ready);
		await update();
		task.child.stdin!.end("\n");
		return (await task).stdout.trimEnd().split("\n").slice(1);
	} finally {
		lines.close();
		task.child.stdin!.end();
		await task.catch(() => {});
	}
}

async function observed(root: string, args: string[], inspect: (child: ReturnType<typeof run>, records: ReturnType<typeof executionRecords>) => Promise<void>) {
	const binary = await realpath(await resolveHostExecutable(process.env.PI_SPEC_SANDLOCK, "pi-speculative-sandlock"));
	const domain = (await executionDomainCollector(await resolveLinuxExecHelper(process.env.PI_SPEC_HELD_EXEC))).open();
	try {
		const records = executionRecords(domain.trace(binary), path.join(root, "branch/writes/upper"));
		const [command, ...rest] = domain.launch([binary, ...flags(root), ...branch(root), "--", ...args]);
		await inspect(exec(command, rest), records);
	} finally {
		domain.close();
	}
}

linux("kernel and brokered exec agree on the interpreter, its single argument and invalid headers", async ({ root, probe }) => {
	const broker = path.join(root, "broker");
	await copyFile(await resolveLinuxExecHelper(process.env.PI_SPEC_HELD_EXEC), broker);
	const headers = [`#!${probe}\nbody\n`, `#! \t${probe}  words --x \t\n`, `#!${probe}`, "#!  \n", "echo\n", "#!/" + "a".repeat(300)];
	const scripts = await Promise.all(headers.map(async (data, i) => {
		const name = path.join(root, String(i));
		await writeFile(name, data, { mode: 0o700 });
		return name;
	}));
	const command = [...python, `
import json, subprocess, sys
results = []
for script in sys.argv[1:]:
    try: results.append(subprocess.check_output([script, 'tail'], text=True).splitlines())
    except OSError as error: results.append(error.errno)
print(json.dumps(results))
`, ...scripts];
	const invalid = constants.errno.ENOEXEC;
	const expected = [[scripts[0], "tail"], ["words --x", scripts[1], "tail"], [scripts[2], "tail"], invalid, invalid, invalid];
	expect(JSON.parse((await exec(command[0]!, command.slice(1))).stdout)).toEqual(expected);
	expect(JSON.parse((await run(root, command, ["--exec-mount", "/:" + broker])).stdout)).toEqual(expected);
	const routes = await Promise.all((await readdir(root)).filter(name => name.startsWith("broker.route."))
		.map(async name => (await readFile(path.join(root, name), "utf8")).split("\0").slice(0, 3)));
	for (const [i, script] of scripts.entries()) expect(routes).toContainEqual(["B", i < 3 ? probe : script, script]);
});

linux("reads retain the snapshot while replaced names retire the corresponding input proofs", async ({ root }) => {
	const file = path.join(root, "original"), alias = path.join(root, "alias");
	await writeFile(file, "original");
	await symlink(file, alias);
	await observed(root, [...python, `
import os
from pathlib import Path
print(Path('alias').read_text())
input()
print(Path('original').read_text())
print(repr(Path('alias').read_text()))
Path('temp').write_text('private')
os.replace('temp','original')
print(Path('original').read_text())
with open('/usr/bin/true','rb') as f: print(f.read(4).hex(), os.access(f.name, os.W_OK))
`], async (child, records) => {
		const output = await resume(child, "original", async () => {
			records.read();
			expect(records.inputs.get(file)?.sealed).toBe(true);
			expect(records.inputs.get(alias)).toEqual({ image: records.inputs.get(file)!.image, sealed: true, links: [[alias, file]] });
			await writeFile(file, "new host bytes");
			await unlink(alias);
			await symlink("/dev/null", alias);
		});
		expect(output).toEqual(["original", "''", "private", "7f454c46 False"]);
		records.read();
		for (const name of [file, alias]) expect(records.inputs.get(name)?.sealed).toBe(false);
		expect(records.inputs.get("/usr/bin/true")?.sealed).toBeFalsy();
	});
	expect(await readFile(file, "utf8")).toBe("new host bytes");
	expect(await readFile(path.join(root, "branch/writes/upper", file), "utf8")).toBe("private");
});

linux("an index at capacity still serves every byte and publishes only the retained names", { timeout: 90000 }, async ({ root, probe }) => {
	const limit = 8192, file = path.join(root, "input");
	await writeFile(file, "x");
	await exec(python[0]!, [...python.slice(1), "import os,sys\nfor i in range(int(sys.argv[1])): os.symlink('input',str(i))", String(limit)], { cwd: root });
	await observed(root, [probe, "aliases", String(limit)], async (child, records) => {
		await child;
		withSpeculativeConfig(resolveSpeculativeConfig({ processReuse: { maxObservedInputs: 2 * limit, maxTraceRecords: 500000 } }), () => records.read());
		expect(records.inputs.size).toBe(limit);
		expect(records.inputs.get(file)?.sealed).toBe(false);
		const image = records.inputs.get(path.join(root, "0"))?.image;
		for (let i = 0; i < limit - 1; ++i) {
			const alias = path.join(root, String(i));
			expect(records.inputs.get(alias)).toEqual({ image, sealed: true, links: [[alias, "input"]] });
		}
		expect(records.inputs.has(path.join(root, String(limit - 1)))).toBe(false);
	});
});

linux("open, lstat and existing-target lookups preserve component order and the kernel errno", async ({ root }) => {
	await mkdir(path.join(root, "nested/child"), { recursive: true });
	await writeFile(path.join(root, "file"), "outer");
	await writeFile(path.join(root, "nested/file"), "inner");
	await symlink("nested/child", path.join(root, "alias"));
	await symlink("file", path.join(root, "file-alias"));
	await symlink("loop", path.join(root, "loop"));
	const command = [...python, [
		"import errno, os, sys", "os.chdir(sys.argv[1])",
		"cases = [('file/child', errno.ENOTDIR), ('file/../file', errno.ENOTDIR), ('file-alias/child', errno.ENOTDIR),",
		"         ('missing/../file', errno.ENOENT), ('loop/child', errno.ELOOP)]",
		"for name, code in cases:",
		" for lookup in [os.stat, os.lstat, os.listxattr, lambda p: os.open(p, os.O_RDONLY)]:",
		"  try: lookup(name)", "  except OSError as e: assert e.errno == code, (name, e)",
		"  else: raise AssertionError(name)",
		"p='alias/../file'", "assert os.stat(p).st_ino == os.lstat(p).st_ino == os.stat('nested/file').st_ino",
		"with open(p) as f: print(f.read())",
	].join("\n"), root];
	expect((await exec(command[0]!, command.slice(1))).stdout).toBe("inner\n");
	expect((await run(root, command)).stdout).toBe("inner\n");
});

linux("stat exposes source inode identity and source mount access-time rules on snapshot files", async ({ root }) => {
	const donor = path.join(root, "source");
	await writeFile(donor, "one");
	const source = await lstat(donor, { bigint: true });
	const rows = [], files = [], expected = [];
	const second = 1_000_000_000n;
	for (const [policy, age, mutate, equalCtime, copyAtime] of [
		[0, 20, false, false, true], [1, 20, false, false, false], [2, 20, false, false, false],
		[2, 86400, false, false, true], [2, 20, true, false, true], [2, 20, false, true, true],
	] as const) {
		const file = path.join(root, `copy-${rows.length}`);
		await writeFile(file, "one");
		await utimes(file, 20, 10);
		const before = await lstat(file, { bigint: true });
		await readFile(file);
		if (mutate) await chmod(file, 0o600);
		const observed = await lstat(file, { bigint: true });
		expect(observed.atimeNs).toBeGreaterThan(before.atimeNs);
		if (mutate) expect(observed.ctimeNs).not.toBe(before.ctimeNs);
		const access = observed.atimeNs - BigInt(age) * second;
		const sourceTimes = { ...source, atimeNs: access, mtimeNs: access - second, ctimeNs: equalCtime ? access : access - second };
		rows.push([FILESYSTEM_METADATA_FIELDS.map((field) => String(before[field])), FILESYSTEM_METADATA_FIELDS.map((field) => String(sourceTimes[field])), policy]);
		files.push(file);
		expected.push([String(source.ino), String(copyAtime ? observed.atimeNs : access)]);
	}
	const image = path.join(root, "metadata.json");
	await writeFile(image, JSON.stringify(rows));
	const args = [...python,
		"import json, os, sys; print(json.dumps([[str(s.st_ino),str(s.st_atime_ns)] for s in map(os.stat,sys.argv[1:])]))", ...files];
	expect(JSON.parse((await run(root, args, ["--metadata-image", image])).stdout)).toEqual(expected);
	await writeFile(image, JSON.stringify([[rows[0]![0], rows[0]![1], 3]]));
	await expect(run(root, args, ["--metadata-image", image])).rejects.toThrow(/invalid access-time policy/);
});

linux("mount source aliases and literal deleted suffixes keep the requested guest destinations", async ({ root }) => {
	await mkdir(path.join(root, "data"));
	await writeFile(path.join(root, "data/item"), "mounted");
	await mkdir(path.join(root, "literal (deleted)"));
	await writeFile(path.join(root, "literal (deleted)/item"), "literal");
	await symlink("data", path.join(root, "alias"));
	await mkdir(path.join(root, "replacement"));
	await writeFile(path.join(root, "replacement/link"), "retargeted");
	await symlink("replacement", path.join(root, "next-alias"));
	await symlink("item", path.join(root, "data/link"));
	await symlink("missing", path.join(root, "dangling"));
	await symlink("loop", path.join(root, "loop"));
	const mounts = [
		["data", "item"], ["alias", "link"], ["literal (deleted)", "item"], [".", "data/item"],
		["/dev", "null"], ["missing", "item"], ["dangling", "item"], ["loop", "item"],
	] as const;
	const destinations = mounts.map((_source, i) => path.join(root, "guest-" + i));
	const flags = mounts.flatMap(([source], i) => ["--fs-mount",
		destinations[i] + ":" + (source === "." ? source : path.resolve(root, source)) + ":ro"]);
	const task = run(root, [...python, `
import errno, json, sys
print("mounted")
input()
items = []
for filename in sys.argv[1:]:
    try:
        with open(filename, "rb") as file: items.append(file.read().decode())
    except OSError as error:
        items.append(errno.errorcode[error.errno])
print(json.dumps(items))
`, ...mounts.map(([, child], i) => path.join(destinations[i]!, child))], flags);
	const [result] = await resume(task, "mounted", () => rename(path.join(root, "next-alias"), path.join(root, "alias")));
	expect(JSON.parse(result!)).toEqual(["mounted", "mounted", "literal", "mounted", "", "ENOENT", "ENOENT", "ELOOP"]);
});

linux("flock preserves its shell and argv, and abort restores a recreated directory", async ({ root }) => {
	const folder = path.join(root, "d");
	await mkdir(folder);
	await writeFile(path.join(folder, "old"), "original");
	await writeFile(path.join(root, "lock"), "");
	const script = [
		"set -eu", "rm d/old", "rmdir d", "mkdir d", "printf private > d/new", "ls -A d",
		'printf "%s\\n" "$SHELL"',
		'exec /usr/bin/python3 -S -c \'import json,sys;print(json.dumps(sys.argv[1:]))\' "" "two words" "--literal"',
	].join("\n");
	const { stdout } = await run(root, ["/usr/bin/flock", "-F", "lock", "-c", script],
		["--workdir", root, "--fs-write", path.join(root, "lock"), "--on-exit", "abort"]);
	const [entry, shell, args] = stdout.trimEnd().split("\n");
	expect([entry, shell, JSON.parse(args!)]).toEqual(["new", "/bin/sh", ["", "two words", "--literal"]]);
	expect(await readdir(folder)).toEqual(["old"]);
	expect(await readFile(path.join(folder, "old"), "utf8")).toBe("original");
});

linux("branch directories merge both layers, preserve fd flags and retain their identity after reattachment", async ({ root }) => {
	const lower = path.join(root, "lower");
	await mkdir(lower);
	await writeFile(path.join(lower, "regular"), "original");
	await chmod(lower, 0o1777);
	const original = await stat(lower);
	const inspect = [...python, `
import fcntl, json, os, stat, sys
def view():
    fd = os.open('.', os.O_PATH | os.O_DIRECTORY)
    try:
        assert not (fcntl.fcntl(fd, fcntl.F_GETFL) & os.O_PATH)
        st = os.fstat(fd)
        return [st.st_dev, st.st_ino, stat.S_IMODE(st.st_mode), sorted(os.listdir(fd))]
    finally: os.close(fd)
if sys.argv[1] == 'create':
    before = view()
    with open('private', 'w') as f: f.write('new')
    with os.fdopen(os.open('regular', os.O_RDWR | os.O_APPEND), 'r+b') as f:
        flags = fcntl.fcntl(f, fcntl.F_GETFL)
        assert flags & os.O_ACCMODE == os.O_RDWR and flags & os.O_APPEND
        f.write(b'-append')
        f.seek(0)
        assert f.read() == b'original-append'
    merged = view()
    os.chmod('.', 0o700)
    print(json.dumps([before, merged, view()]))
else: print(json.dumps(view()))
`];
	const inspectBranch = async (phase: string) => JSON.parse((await run(lower, [...inspect, phase], branch(root, lower))).stdout);
	const [before, merged, changed] = await inspectBranch("create");
	expect(before).toEqual([original.dev, original.ino, 0o1777, ["regular"]]);
	expect(merged).toEqual([original.dev, original.ino, 0o1777, ["private", "regular"]]);
	expect(changed).toEqual([original.dev, expect.any(Number), 0o700, merged[3]]);
	expect(changed[1]).not.toBe(original.ino);
	expect(await inspectBranch("reattach")).toEqual(changed);
	expect((await stat(lower)).mode & 0o7777).toBe(0o1777);
	expect(await readdir(lower)).toEqual(["regular"]);
	expect(await readFile(path.join(lower, "regular"), "utf8")).toBe("original");
});

linux("a child opens its fork-time private cwd after its parent has moved", async ({ root, probe }) => {
	const lower = path.join(root, "empty");
	await mkdir(lower);
	const setup = 'mkdir forked moved && printf F > forked/identity && printf M > moved/identity && exec "$1" fork';
	await run(lower, ["/bin/sh", "-ec", setup, "sh", probe], branch(root, lower));
	expect(await readdir(lower)).toEqual([]);
});

linux("the concurrent-process limit rejects a third process and admits new children after exit", async ({ root }) => {
	const { stdout } = await run(root, [...python, `
import errno, os, time
for cycle in range(3):
    r, w = os.pipe()
    deadline = time.monotonic() + 3
    while True:
        try: pid = os.fork(); break
        except OSError as error:
            if error.errno != errno.EAGAIN or time.monotonic() >= deadline: raise
            os.sched_yield()
    if pid == 0:
        os.close(w); os.read(r, 1); os._exit(0)
    os.close(r)
    try:
        try: extra = os.fork()
        except OSError as error: assert error.errno == errno.EAGAIN, error
        else:
            if extra == 0: os._exit(0)
            os.waitpid(extra, 0)
            raise AssertionError("concurrent process limit exceeded")
    finally:
        os.close(w)
        assert os.waitpid(pid, 0)[1] == 0
print("three children reaped")
`], ["--max-processes", "2"]);
	expect(stdout.trimEnd()).toBe("three children reaped");
});

async function learn(root: string, command: string[], anchors: string[]) {
	const policy = path.join(root, "policy.toml");
	const { stdout } = await exec(sandlock, ["learn", "--output", policy, "--", ...command], { cwd: root, timeout: 10000 });
	const result = await exec(python[0]!, [...python.slice(1),
		"import json,sys,tomllib; print(json.dumps(tomllib.load(open(sys.argv[1], 'rb'))['filesystem']))", policy]);
	const profile: { read?: string[]; write?: string[] } = JSON.parse(result.stdout);
	const paths = (kind: keyof typeof profile) => (profile[kind] ?? []).filter(file => file.startsWith(root + path.sep) && !anchors.includes(file)).sort();
	return { stdout, paths };
}

linux("learning records the actual read and write paths for cwd- and fd-relative filesystem calls", { timeout: 60000 }, async ({ root, probe }) => {
	const unreported = ["read", "newfstatat", "fchmodat", "readlinkat"];
	const legacy = ["open", "mkdir", "mknod", "rmdir", "unlink", "symlink", "link", "rename"];
	const operations = [
		...unreported,
		"openat", "openat2", "execve", "execveat", "mkdirat", "mknodat", "unlinkat", "truncate",
		"symlinkat", "linkat", "renameat2", "renameat",
		...(process.arch === "x64" ? legacy : []),
	];
	for (const op of operations) {
		const work = path.join(root, op);
		const source = path.join(work, "source");
		const destination = path.join(work, "destination");
		const from = path.join(source, "data");
		const to = path.join(destination, "data");
		const entry = path.join(from, "entry");
		const srcfd = path.join(source, "anchor");
		const dstfd = path.join(destination, "anchor");
		const current = legacy.includes(op) || op === "execve" || op === "truncate" ? srcfd : path.join(work, "cwd");
		for (const dir of [from, to, srcfd, dstfd, current, path.join(source, "link-payload")]) await mkdir(dir, { recursive: true });
		if (op.startsWith("exec")) await writeFile(entry, "#!/bin/true\n", { mode: 0o700 });
		else if (op === "readlinkat") await symlink("link-payload/target", entry);
		else if (op === "rmdir") await mkdir(entry);
		else if (!op.startsWith("mkdir") && !op.startsWith("mknod")) await writeFile(entry, "original");
		const { paths } = await learn(work, [probe, op, srcfd, dstfd, current], [srcfd, dstfd, current]);
		const link = op === "link" || op === "linkat";
		const read = op.startsWith("open") || op.startsWith("exec") || link;
		const writes = op.startsWith("rename") ? [from, to] : (op.startsWith("symlink") || link) ? [to]
			: read || unreported.includes(op) ? [] : [op === "truncate" ? entry : from];
		expect.soft(paths("read"), op + " reads").toEqual(read ? [entry] : []);
		expect.soft(paths("write"), op + " writes").toEqual(writes.sort());
	}
});

linux("learn reports cwd-relative and fd-relative paths from their distinct directories", async ({ root }) => {
	for (const place of ["old", "new"]) {
		for (const name of ["anchor", "data", "from", "to"]) await mkdir(path.join(root, place, name), { recursive: true });
		for (const file of ["data/by-cwd", "data/by-fd", "from/input"]) await writeFile(path.join(root, place, file), place);
	}
	const anchor = path.join(root, "old/anchor");
	const { stdout, paths } = await learn(root, [...python, `
import os, sys
fd = os.open(sys.argv[1], os.O_DIRECTORY)
os.fchdir(fd)
os.chdir('../../new/anchor')
for name, base in [('by-cwd',None),('by-fd',fd)]:
    with os.fdopen(os.open('../data/' + name, os.O_RDONLY, dir_fd=base)) as f: print(f.read())
os.rename('../from/input','../to/output')
`, anchor], [anchor]);
	expect(stdout).toBe("new\nold\n");
	expect(paths("read")).toEqual(["new/data/by-cwd", "old/data/by-fd"].map(name => path.join(root, name)));
	expect(paths("write")).toEqual(["new/from", "new/to"].map(name => path.join(root, name)));
});
