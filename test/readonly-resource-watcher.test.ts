import { expect, test } from "vitest";
import fs, {
	lstat,
	lutimes,
	mkdir,
	mkdtemp,
	readFile,
	rename,
	rm,
	symlink,
	utimes,
	writeFile,
} from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { fileURLToPath } from "node:url";
import * as filesystemEvidence from "../src/filesystem-evidence.ts";
import { nativeProcessLibrary } from "../src/process-startup.mjs";
import { ResourceVersionManager, type ResourceVersionToken } from "../src/resource-version.ts";

const linux = test.skipIf(process.platform !== "linux" || !process.env.PI_SPEC_HELD_EXEC);
test.skipIf(process.platform !== "win32")("a Windows short-name workspace reports edits in the caller's namespace", async () => {
	const directory = await mkdtemp(path.join(os.tmpdir(), "pi-watched-workspace-"));
	try {
		const { stdout } = await promisify(execFile)("cmd.exe", ["/d", "/u", "/c", "for %I in (.) do @echo %~fsI"], {
			cwd: directory, encoding: "utf16le",
		});
		const root = stdout.trim();
		const manager = new ResourceVersionManager(root);
		try {
			const token = await manager.observeChanges();
			try {
				await writeFile(path.join(directory, "new.txt"), "new");
				await expect.poll(() => manager.changesSince(token).paths).toContain(path.join(root, "new.txt"));
			} finally {
				await token.release();
			}
		} finally {
			manager.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});
const metadata = async (paths: readonly string[]) =>
	Promise.all(
		paths.map(async (target) => {
			const stat = await lstat(target, { bigint: true });
			return {
				target,
				fields: Object.fromEntries(
					filesystemEvidence.FILESYSTEM_METADATA_FIELDS.map((field) => [field, String(stat[field])]),
				),
			};
		}),
	);

linux(
	"captures, consumes and revalidates resource inputs without changing source metadata",
	{ timeout: 30_000 },
	async () => {
		nativeProcessLibrary(process.env.PI_SPEC_HELD_EXEC!);
		const root = await mkdtemp(path.join(os.tmpdir(), "pi-readonly-inputs-"));
		const directory = path.join(root, "directory");
		const file = path.join(directory, "input");
		const relative = path.join(root, "relative");
		const absolute = path.join(root, "absolute");
		const broken = path.join(root, "broken");
		const cycle = path.join(root, "cycle");
		const nonUtf8 = path.join(root, "non-utf8");
		const manager = new ResourceVersionManager(root, { watch: false });
		let token: ResourceVersionToken | undefined;
		try {
			await mkdir(directory);
			await writeFile(file, "source\n");
			await symlink("directory/input", relative);
			await symlink(file, absolute);
			await symlink("absent", broken);
			await symlink("cycle", cycle);
			await symlink(Buffer.from([0xff]), nonUtf8);
			for (const target of [root, directory, file]) await utimes(target, 915148800, 946684800);
			for (const target of [relative, absolute, broken, cycle, nonUtf8])
				await lutimes(target, 915148800, 946684800);
			const paths = [root, directory, file, relative, absolute, broken, cycle, nonUtf8];
			const before = await metadata(paths);
			token = await manager.capture(undefined, 64 * 1024);
			const inputs = token.view!;
			expect((await inputs.readFile(relative)).toString()).toBe("source\n");
			expect((await inputs.readFile(absolute)).toString()).toBe("source\n");
			expect(await inputs.readdir(directory)).toEqual(["input"]);
			expect(await inputs.exists(broken)).toBe(false);
			inputs.seal();
			expect((await manager.validate(token)).expired).toBe(false);
			expect(await metadata(paths)).toEqual(before);
			const views = await Promise.all(
				[0, 1].map(() => filesystemEvidence.withFilesystemReadView(undefined, async (view) => view)),
			);
			expect(views[0]).toBe(views[1]);
			await expect(views[0]!.stat(file)).rejects.toThrow("closed");
			await using filesystem = await filesystemEvidence.openFilesystemReadView();
			await expect(filesystem.readlink(file)).rejects.toMatchObject({
				code: "EINVAL",
			});
			await expect(filesystem.pin(cycle, true)).rejects.toMatchObject({
				code: "ELOOP",
			});
			await expect(filesystem.pin(path.join(file, "child"), true)).rejects.toMatchObject({ code: "ENOTDIR" });
			await expect(filesystem.readlink(nonUtf8)).rejects.toThrow("unrepresentable_symlink_target");
			expect(await metadata(paths)).toEqual(before);
			await rename(file, path.join(directory, "old"));
			await writeFile(file, "replacement\n");
			expect((await inputs.readFile(relative)).toString()).toBe("source\n");
			expect((await manager.validate(token)).expired).toBe(true);
			await token.release();
			await expect(inputs.readFile(relative)).rejects.toThrow();
		} finally {
			await token?.release();
			manager.close();
			await rm(root, { recursive: true, force: true });
		}
	},
);

linux(
	"captures mounted files read-only and rejects changed mount topology",
	{ timeout: 30_000 },
	async () => {
		const command = promisify(execFile);
		const namespace = await fs.readlink("/proc/self/ns/mnt");
		if (!process.env.PI_TEST_MOUNT_NAMESPACE_PARENT) {
			const output = await mkdtemp(path.join(os.tmpdir(), "pi-mount-qualification-"));
			const report = path.join(output, "tests.json");
			try {
				const cli = path.join(
					path.dirname(fileURLToPath(import.meta.resolve("vitest/package.json"))),
					"vitest.mjs",
				);
				await command(
					"unshare",
					[
						"--user",
						"--map-root-user",
						"--mount",
						"--propagation",
						"private",
						process.execPath,
						cli,
						"run",
						fileURLToPath(import.meta.url),
						"--testNamePattern",
						"^captures mounted files read-only and rejects changed mount topology$",
						"--maxWorkers=1",
						"--no-file-parallelism",
						"--reporter=json",
						"--outputFile",
						report,
					],
					{
						env: { ...process.env, PI_TEST_MOUNT_NAMESPACE_PARENT: namespace },
						timeout: 25_000,
						maxBuffer: 1024 * 1024,
					},
				);
				expect(JSON.parse(await readFile(report, "utf8"))).toMatchObject({
					numPassedTests: 1,
					numFailedTests: 0,
				});
			} finally {
				await rm(output, { recursive: true, force: true });
			}
			return;
		}
		expect(namespace).not.toBe(process.env.PI_TEST_MOUNT_NAMESPACE_PARENT);
		nativeProcessLibrary(process.env.PI_SPEC_HELD_EXEC!);
		for (const type of ["tmpfs", "bind"]) {
			const fixture = await mkdtemp(path.join(os.tmpdir(), "pi-readonly-mounts-"));
			const source = path.join(fixture, "source");
			const input = path.join(source, "input");
			const route = path.join(source, "route");
			const lowerRoot = path.join(fixture, "lower");
			const privateRoot = path.join(fixture, "private");
			const mountRoot = path.join(privateRoot, "workspace");
			let mounted = false;
			const mount = async () => {
				await command(
					"mount",
					type === "bind"
						? ["--bind", lowerRoot, mountRoot]
						: ["-t", "tmpfs", "-o", "mode=700,nosuid,nodev", "tmpfs", mountRoot],
				);
				mounted = true;
				if (type === "tmpfs") await writeFile(path.join(mountRoot, "input"), "mounted\n");
			};
			const unmount = async () => {
				await command("umount", [mountRoot]);
				mounted = false;
			};
			// Change a real mount at the initial snapshot boundary; never synthesize mountinfo content.
			const openDuring = async (change: () => Promise<void>) => {
				const original = fs.readFile;
				let armed = true;
				fs.readFile = (async (...args: Parameters<typeof readFile>) => {
					const image = await original(...args);
					if (armed && args[0] === "/proc/self/mountinfo") {
						armed = false;
						await change();
					}
					return image;
				}) as typeof readFile;
				try {
					return await filesystemEvidence.openFilesystemReadView();
				} finally {
					fs.readFile = original;
				}
			};
			const capture = async (view: filesystemEvidence.FilesystemReadView) => {
				expect(
					(
						await filesystemEvidence.captureStableFile(input, 1024, true, {
							view,
						})
					).content?.toString(),
				).toBe("source\n");
				await view.verify();
			};
			try {
				await mkdir(source);
				await mkdir(lowerRoot);
				await mkdir(mountRoot, { recursive: true });
				await writeFile(input, "source\n");
				await writeFile(path.join(lowerRoot, "input"), "mounted\n");
				await writeFile(path.join(mountRoot, "input"), "underlying\n");
				await symlink(mountRoot, route);
				for (const target of [source, input]) await utimes(target, 915148800, 946684800);
				await lutimes(route, 915148800, 946684800);
				const paths = [source, input, route];
				const before = await metadata(paths);
				{
					await using view = await openDuring(mount);
					await capture(view);
					await expect(view.verify([fixture])).rejects.toThrow("mount topology changed");
					await view.verify();
					expect(
						(
							await filesystemEvidence.captureStableFile(path.join(route, "input"), 1024, true, { view })
						).content?.toString(),
					).toBe("mounted\n");
					const handle = await view.pin(path.join(mountRoot, "input"), true);
					await handle.close();
					await expect(view.verify()).rejects.toThrow("mount topology changed");
				}
				{
					await using view = await openDuring(unmount);
					await capture(view);
					await expect(view.pin("/proc/self/fd/1", true)).rejects.toMatchObject({ code: "ELOOP" });
					await view.verify();
					const handle = await view.pin(path.join(mountRoot, "input"), true);
					await handle.close();
					await expect(view.verify()).rejects.toThrow("mount topology changed");
				}
				{
					await using view = await filesystemEvidence.openFilesystemReadView();
					const handle = await view.pin(path.join(route, "input"), true);
					await handle.close();
					await view.verify();
					await mount();
					await expect(view.verify()).rejects.toThrow("mount topology changed");
				}
				await unmount();
				{
					await using view = await filesystemEvidence.openFilesystemReadView();
					await expect(view.pin(path.join(mountRoot, "missing"), true)).rejects.toMatchObject({
						code: "ENOENT",
					});
					await view.verify();
					await mount();
					await expect(view.verify()).rejects.toThrow("mount topology changed");
				}
				expect(await metadata(paths)).toEqual(before);
			} finally {
				if (mounted) await unmount();
				await rm(fixture, { recursive: true, force: true });
			}
		}
	},
);

linux("matches native BigIntStats fields and reads both compact and multi-chunk directories in UTF-8 byte order", async () => {
	const root = await mkdtemp(path.join(os.tmpdir(), "pi-fast-fs-"));
	try {
		const file = path.join(root, "sample.txt");
		const link = path.join(root, "sample.link");
		const bigDir = path.join(root, "many");
		await writeFile(file, "payload\n");
		await fs.symlink("sample.txt", link);
		await fs.mkdir(bigDir);
		const expectedNames: string[] = [];
		for (let i = 0; i < 1800; i++) {
			const name = `entry_${String(i).padStart(4, "0")}_${"x".repeat(28)}.txt`;
			expectedNames.push(name);
			await writeFile(path.join(bigDir, name), "");
		}
		expectedNames.push("\u{1F600}", "\uE000");
		await writeFile(path.join(bigDir, "\u{1F600}"), "");
		await writeFile(path.join(bigDir, "\uE000"), "");
		expectedNames.sort((a, b) => Buffer.compare(Buffer.from(a), Buffer.from(b)));

		await using view = await filesystemEvidence.openFilesystemReadView();
		for (const [target, follow] of [
			[file, false],
			[link, false],
			[link, true],
			[bigDir, false],
			["/dev/null", false],
		] as const) {
			const actual = await view.stat(target, follow);
			const reference = await (follow ? fs.stat : fs.lstat)(target, { bigint: true });
			for (const field of filesystemEvidence.FILESYSTEM_METADATA_FIELDS) {
				expect(actual[field], `${target}:${field}`).toBe(reference[field]);
			}
			expect(actual.mtimeMs).toBe(reference.mtimeMs);
			expect(actual.isFile()).toBe(reference.isFile());
			expect(actual.isDirectory()).toBe(reference.isDirectory());
			expect(actual.isSymbolicLink()).toBe(reference.isSymbolicLink());
			expect(actual.isCharacterDevice()).toBe(reference.isCharacterDevice());
		}
		expect(await view.realpath(link)).toBe(await fs.realpath(link));

		const compact = await filesystemEvidence.readFilesystemDirectory(root, view);
		expect(compact.map((entry) => [entry.name, filesystemEvidence.filesystemEntryType(entry)])).toEqual([
			["many", "directory"],
			["sample.link", "symlink"],
			["sample.txt", "file"],
		]);
		const large = await filesystemEvidence.readFilesystemDirectory(bigDir, view);
		expect(large.map((entry) => entry.name)).toEqual(expectedNames);

		const runExecFile = promisify(execFile);
		const nowMs = Date.now() + 60_000;
		for (const [name, nsText, expectedSettled] of [
			["future-y2400.txt", "13569465600123456789", false],
			["boundary-999950.txt", "1893456000999999950", false],
			["pre1970-subms.txt", "-500000", true],
		] as const) {
			const target = path.join(root, name);
			await writeFile(target, "ts\n");
			await runExecFile("python3", ["-c", "import os, sys; n = int(sys.argv[2]); os.utime(sys.argv[1], ns=(n, n))", target, nsText]);
			const [actual, reference] = await Promise.all([view.stat(target, false), fs.lstat(target, { bigint: true })]);
			expect([actual.mtimeNs, actual.mtimeMs, actual.mtime.getTime()]).toEqual([reference.mtimeNs, reference.mtimeMs, reference.mtime.getTime()]);
			expect(filesystemEvidence.settledFilesystemStat(actual, nowMs, target)).toBe(expectedSettled);
			expect(filesystemEvidence.settledFilesystemStat(actual, nowMs, target)).toBe(
				filesystemEvidence.settledFilesystemStat(reference, nowMs, target),
			);
		}
		await view.verify();
	} finally {
		await rm(root, { recursive: true, force: true });
	}
});
