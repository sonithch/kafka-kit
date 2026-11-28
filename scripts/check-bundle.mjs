// Checks the built dist/ (run after `npm run build`, see `npm run check:package`):
// - the main and presets bundles never reference the optional peer dependencies,
//   so `import "kafka-kit-js"` works without them installed;
// - the otel and metrics bundles never load kafkajs, so they stay small and
//   never pull in a second kafkajs copy.
// Each entry is checked with every file it loads through relative imports
// (tsup puts shared ESM code in chunk-*.js files). Source maps are skipped.
import { existsSync, readFileSync } from "node:fs";
import { dirname, join, relative } from "node:path";
import { fileURLToPath } from "node:url";

const dist = join(dirname(fileURLToPath(import.meta.url)), "..", "dist");
const OPTIONAL_PEERS = ["aws-msk", "@aws-sdk", "@opentelemetry", "prom-client"];
/** `from "x"`, `import "x"`, `import("x")` and `require("x")`. */
const IMPORT = String.raw`(?:\bfrom\s*|\bimport\s*\(?\s*|\brequire\s*\(\s*)`;
const KAFKAJS = new RegExp(IMPORT + `["']kafkajs["']`);
const RELATIVE = new RegExp(IMPORT + `["'](\\.{1,2}/[^"']+)["']`, "g");

const rules = [
  {
    entries: ["index", "presets/index"],
    forbid: OPTIONAL_PEERS.map((p) => ({ label: p, test: (s) => s.includes(p) })),
  },
  { entries: ["otel", "metrics"], forbid: [{ label: "kafkajs", test: (s) => KAFKAJS.test(s) }] },
];

/** The entry file and every file it loads through relative imports. */
function graph(entryFile) {
  const seen = new Set();
  const queue = [entryFile];
  while (queue.length > 0) {
    const file = queue.pop();
    if (seen.has(file)) continue;
    seen.add(file);
    for (const [, spec] of readFileSync(file, "utf8").matchAll(RELATIVE)) {
      queue.push(join(dirname(file), spec));
    }
  }
  return [...seen];
}

const failures = [];
let checked = 0;
for (const { entries, forbid } of rules) {
  for (const entry of entries) {
    for (const ext of [".js", ".cjs"]) {
      const entryFile = join(dist, entry + ext);
      if (!existsSync(entryFile)) {
        failures.push(`${relative(dist, entryFile)} is missing; run npm run build first`);
        continue;
      }
      checked++;
      for (const file of graph(entryFile)) {
        const source = readFileSync(file, "utf8");
        for (const { label, test } of forbid) {
          if (test(source)) failures.push(`${entry}${ext}: ${relative(dist, file)} references ${label}`);
        }
      }
    }
  }
}

if (failures.length > 0) {
  console.error(`check-bundle: ${failures.length} problem(s):\n  ${failures.join("\n  ")}`);
  process.exit(1);
}
console.log(`check-bundle: ok (${checked} entry files checked)`);
