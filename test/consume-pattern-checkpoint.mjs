import { readFile, writeFile } from "node:fs/promises";
import { PpmCountTrie } from "@earendil-works/pi-speculative-action/pattern-aware";

const file = process.argv[2];
const [capacity, first, last, reloadEvery] = process.argv.slice(3).map(Number);
const checkpoint = JSON.parse(await readFile(file, "utf8"));
let trie = new PpmCountTrie(4);
trie.restore(checkpoint.transitions);
const predictions = [];
for (let sequence = first; sequence <= last; sequence++) {
	const history = [];
	for (let previous = Math.max(1, sequence - 4); previous < sequence; previous++)
		history.push(`context:${previous % 7}`);
	trie.observe(history, sequence % 3 ? "inspect" : "render", sequence, 32);
	trie.trim(capacity);
	predictions.push({ rows: trie.size, probabilities: Object.fromEntries(trie.distribution(history, sequence, 32)) });
	if (reloadEvery && sequence % reloadEvery === 0 && sequence < last) {
		await writeFile(file, JSON.stringify({ ...checkpoint, transitions: trie.snapshot() }));
		trie = new PpmCountTrie(4);
		trie.restore(JSON.parse(await readFile(file, "utf8")).transitions);
	}
}
await writeFile(file, JSON.stringify({ ...checkpoint, transitions: trie.snapshot() }));
process.stdout.write(JSON.stringify(predictions));
