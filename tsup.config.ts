import { defineConfig } from "tsup";

/** Output name (under dist/) -> source. package.json "exports" must list one subpath per entry. */
export const entry = {
  index: "src/index.ts",
  "presets/index": "src/presets/index.ts",
  "presets/msk": "src/presets/msk/index.ts",
  otel: "src/plugins/otel.ts",
  metrics: "src/plugins/prometheus.ts",
  testing: "src/testing/index.ts",
};

export default defineConfig({
  entry,
  format: ["cjs", "esm"],
  dts: true,
  clean: true,
  treeshake: true,
  // Readable stack traces for a server library.
  sourcemap: true,
  minify: false,
  // dependencies and peerDependencies are external by default in tsup.
});
