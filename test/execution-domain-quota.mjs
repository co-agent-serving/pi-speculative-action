import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { resolveSpeculativeConfig, withSpeculativeConfig } from "../src/config-schema.ts";
import { executionRecords, observeExecution, traceTail } from "../src/execution-observer.ts";
import { executionDomainCollector, resolveLinuxExecHelper } from "../src/linux-held-exec.ts";
import { installExecutionDomain } from "../src/setup-linux-process-backend.mjs";

const [action, directory] = process.argv.slice(2);
const writer = path.join(directory, "writer");
const capacityFile = path.join(directory, "capacity");
const helper = await resolveLinuxExecHelper(process.env.PI_SPEC_HELD_EXEC);

// Static startup keeps the event count independent of the loader, libc and filesystem cache.
if (action === "calibrate") {
	execFileSync("cc", ["-nostdlib", "-static", "-x", "assembler", "-", "-o", writer], { input: `
.global _start
.text
_start:
    mov (%rsp), %r8
again:
    mov $1, %eax
    mov $1, %edi
    lea marker(%rip), %rsi
    mov $1, %edx
    syscall
    dec %r8
    jne again
    mov $60, %eax
    xor %edi, %edi
    syscall
.section .rodata
marker: .ascii "x"
` });
}
const config = resolveSpeculativeConfig(action === "calibrate" ? {} : {
	nativeBuild: { domainTraceBytes: Number(readFileSync(capacityFile, "utf8")) },
});
await withSpeculativeConfig(config, async () => {
	const collector = await executionDomainCollector(helper);
	collector.check();
	const owned = [];
	function run(extra = false) {
		const domain = collector.open();
		owned.push(domain);
		const read = domain.trace();
		const [launch, ...args] = domain.launch(extra ? [writer, "extra"] : [writer]);
		assert.equal(execFileSync(launch, args, { encoding: "utf8" }), extra ? "xx" : "x");
		return () => Buffer.concat([...read()]);
	}
	try {
		if (action === "calibrate") {
			const size = run()().length;
			assert.ok(size > 0 && run(true)().length > size);
			writeFileSync(capacityFile, String(size));
			await installExecutionDomain(path.join(directory, "collector"),
				resolveSpeculativeConfig({ nativeBuild: { domainTraceBytes: size } }));
			return;
		}
		assert.equal(action, "verify");
		const first = run(), second = run(), overflow = run(true);
		// EAGAIN comes from the kernel collector's incomplete fence before the client checks the byte budget.
		assert.throws(overflow, /execution_domain_unavailable:EAGAIN/);
		for (const read of [first, second]) {
			const bytes = read();
			assert.equal(bytes.length, config.nativeBuild.domainTraceBytes);
			const tail = traceTail(executionRecords(() => [bytes]), directory);
			try {
				const trace = await observeExecution(tail, writer, directory);
				assert.equal(trace.complete, true, trace.incompleteReasons.join(", "));
				assert.ok(trace.pids?.length);
			} finally {
				await tail[Symbol.asyncDispose]();
			}
			assert.equal(read().length, 0);
		}
		console.log(`Two domains retained exactly ${config.nativeBuild.domainTraceBytes} bytes each; overflow rejected.`);
	} finally {
		for (const domain of owned) domain.close();
	}
});
