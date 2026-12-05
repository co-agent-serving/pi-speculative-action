import { readFile } from "node:fs/promises";
import path from "node:path";
import { deserialize } from "node:v8";
import {
	digestObject, ProcessReusePlanner, ProvenanceCertificateStore, sealProcessCertificate,
	type ProcessResultRecord,
} from "@earendil-works/pi-speculative-action/process-reuse";
import { PROCESS_CERTIFICATE } from "./process-fixture.ts";

const root = process.argv[2]!;
const graphs = deserialize(await readFile(path.join(root, "observations"))) as ProcessResultRecord["computation"][];
const store = new ProvenanceCertificateStore(path.join(root, "store"));
try {
	const planner = new ProcessReusePlanner({ store });
	const keys = [];
	for (const [index, computation] of graphs.entries()) {
		const data = await store.artifacts.put("stdout " + index);
		const certificate = sealProcessCertificate({
			...PROCESS_CERTIFICATE,
			prototype: { ...PROCESS_CERTIFICATE.prototype, argvDigest: digestObject(["tool", String(index)]) },
			result: { ...PROCESS_CERTIFICATE.result, computation, journal: [{ sequence: 0, kind: "output", fd: 1, data }] },
		});
		if (!(await planner.publishCompleted(certificate))) throw new Error("computed output was not published");
		keys.push(certificate.weakKey);
	}
	console.log(JSON.stringify(keys));
} finally {
	await store.dispose();
}
