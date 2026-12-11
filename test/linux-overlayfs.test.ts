import { readText } from "./filesystem.ts";
import { execHostText } from "../src/primitives.ts";
import { onExit } from "./async.ts";
import { chmod, link, mkdir, mkdtemp, open, readdir, rename, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { describe, expect, it } from "vitest";
import { LinuxOverlayfsCapabilityRegistry, mountLinuxOverlayfs } from "../src/linux-overlayfs.ts";

const shellQuote = (value: string) => `'${value.replaceAll("'", `'\\''`)}'`;

describe("Linux OverlayFS workspace substrate", () => {
	it.for(["normal", "recovered"])(
		"proves copy-on-write isolation and namespace visibility through %s unmount",
		async (mode, { skip }) => {
			const capabilityRegistry = new LinuxOverlayfsCapabilityRegistry();
			await using _registry = onExit(async () => capabilityRegistry.dispose());
			const capability = await capabilityRegistry.capability();
			if (!capability.available) return skip(capability.detail);
			const root = await mkdtemp(path.join(os.tmpdir(), "pi-overlayfs-test-"));
			const lowerRoot = path.join(root, "lower");
			const privateRoot = path.join(root, "private");
			await Promise.all([mkdir(lowerRoot), mkdir(privateRoot)]);
			await writeFile(path.join(lowerRoot, "value.txt"), "lower\n", "utf8");
			await mkdir(path.join(lowerRoot, "aliases"));
			const aliases = ["alias.txt", "aliases/second.txt", "aliases/third.txt"];
			for (const alias of aliases) await link(path.join(lowerRoot, "value.txt"), path.join(lowerRoot, alias));
			const wrapper = path.join(root, "fusermount-transient-failure");
			const options = mode === "recovered" ? { fusermountBinary: wrapper } : {};
			if (mode === "recovered") {
				const probeUnmounted = path.join(root, "probe-unmounted");
				const failureInjected = path.join(root, "failure-injected");
				await writeFile(
					wrapper,
					`#!/bin/sh\nif [ ! -e ${shellQuote(probeUnmounted)} ]; then\n  : > ${shellQuote(probeUnmounted)}\n  exec ${shellQuote(capability.fusermountBinary)} "$@"\nfi\nif [ ! -e ${shellQuote(failureInjected)} ]; then\n  : > ${shellQuote(failureInjected)}\n  exit 42\nfi\nexec ${shellQuote(capability.fusermountBinary)} "$@"\n`,
					"utf8",
				);
				await chmod(wrapper, 0o755);
				const probed = await capabilityRegistry.capability(options);
				expect(probed.available).toBe(true);
			}
			const mounted = await mountLinuxOverlayfs({
				lowerRoot,
				privateRoot,
				options,
				capabilityRegistry,
			});
			await using _mounted = onExit(async () => {
				await mounted.close();
				await rm(root, { recursive: true, force: true });
			});
			const held = await open(path.join(mounted.root, "value.txt"));
			try {
				const identity = await held.stat();
				expect(identity.nlink).toBe(4);
				await chmod(path.join(mounted.root, aliases[2]!), 0o600);
				await rename(path.join(mounted.root, "value.txt"), path.join(mounted.root, aliases[0]!));
				await writeFile(path.join(mounted.root, "value.txt"), "copy-up\n", "utf8");
				expect(await readText(lowerRoot, "value.txt")).toBe("lower\n");
				expect(
					await execHostText("unshare", [
						"--user",
						"--map-root-user",
						"--mount",
						"--pid",
						"--fork",
						"--mount-proc",
						"--",
						"cat",
						path.join(mounted.root, "value.txt"),
					]),
				).toBe("copy-up\n");
				for (let index = 0; index < aliases.length; index++) {
					expect(await readText(mounted.root, aliases[index]!)).toBe("copy-up\n");
					await rm(path.join(mounted.root, aliases[index]!));
					expect(await held.stat()).toMatchObject({
						dev: identity.dev,
						ino: identity.ino,
						mode: 0o100600,
						nlink: 3 - index,
					});
				}
				await rm(path.join(mounted.root, "value.txt"));
				expect(await held.stat()).toMatchObject({
					dev: identity.dev,
					ino: identity.ino,
					nlink: 0,
				});
				expect(await held.readFile("utf8")).toBe("copy-up\n");
			} finally {
				await held.close();
			}
			await mounted.close();
			if (mode === "recovered") {
				const demoted = await capabilityRegistry.capability(options);
				expect(demoted.available).toBe(false);
				expect(demoted.detail).toMatch(/unmount/i);
				expect(await readText(lowerRoot, "value.txt")).toBe("lower\n");
			}
		},
	);
});

it("closing the driver during mount admission leaves the private directory empty and lower files intact", async () => {
	const root = await mkdtemp(path.join(os.tmpdir(), "pi-overlay-admission-"));
	await using _cleanup = onExit(() => rm(root, { recursive: true, force: true }));
	const lowerRoot = path.join(root, "lower");
	const privateRoot = path.join(root, "private");
	await Promise.all([mkdir(lowerRoot), mkdir(privateRoot)]);
	await writeFile(path.join(lowerRoot, "original"), "private input");
	const registry = new LinuxOverlayfsCapabilityRegistry();
	const mount = () => mountLinuxOverlayfs({
		lowerRoot, privateRoot, capabilityRegistry: registry,
		options: { overlayfsBinary: path.join(root, "absent-overlayfs") },
	}).then((mounted) => mounted.close());
	const pending = mount();
	registry.dispose();
	await expect(pending).rejects.toThrow("registry is disposed");
	await expect(mount()).rejects.toThrow("registry is disposed");
	expect(await readdir(privateRoot)).toEqual([]);
	expect(await readText(lowerRoot, "original")).toBe("private input");
});

it("keeps live overlay metadata projection exact across staged overlays, shield reads, and host atime advances", async ({ skip }) => {
	const { lstatSync, readFileSync, utimesSync } = await import("node:fs");
	const { WorkspaceSandboxService } = await import("../src/workspace-sandbox.ts");
	const { filesystemObservationDigest } = await import("../src/filesystem-evidence.ts");
	const capabilityRegistry = new LinuxOverlayfsCapabilityRegistry();
	await using _registry = onExit(async () => capabilityRegistry.dispose());
	const capability = await capabilityRegistry.capability();
	if (!capability.available) return skip(capability.detail);
	const wsDir = await mkdtemp(path.join(os.tmpdir(), "pi-overlay-atime-"));
	await using _cleanup = onExit(() => rm(wsDir, { recursive: true, force: true }));
	const f1 = path.join(wsDir, "a_untouched.c");
	const f2 = path.join(wsDir, "z_target.c");
	await Promise.all([writeFile(f1, "int a;\n"), writeFile(f2, "int z;\n")]);
	const past = (Date.now() - 60_000) / 1000;
	utimesSync(f1, past, past);
	utimesSync(f2, past, past);
	const svc = new WorkspaceSandboxService();
	await using _svc = onExit(() => svc.dispose());
	// Run 1 reads z_target.c inside the shared shield overlay (bumping shield atime) and triggers background overlay staging.
	await svc.capture({
		cwd: wsDir, driver: "overlayfs", liveLower: true,
		execute: async (ws) => {
			readFileSync(path.join(ws.sandboxRoot, "z_target.c"));
			return { output: { result: {}, isError: false } as never, changes: [] };
		},
	});
	// Wait briefly so background staged overlays finish, then read host file to advance host atime past shield atime.
	await new Promise((r) => setTimeout(r, 1100));
	readFileSync(f2);
	const hostDigest = filesystemObservationDigest(lstatSync(f2, { bigint: true }));
	for (let run = 0; run < 4; run++) {
		await svc.capture({
			cwd: wsDir, driver: "overlayfs", liveLower: true,
			execute: async (ws) => {
				const ovlStat = lstatSync(path.join(ws.sandboxRoot, "z_target.c"), { bigint: true });
				expect(filesystemObservationDigest(ws.projectMetadata!(ovlStat))).toBe(hostDigest);
				return { output: { result: {}, isError: false } as never, changes: [] };
			},
		});
	}
});
