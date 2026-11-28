import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { existsSync, readdirSync, readFileSync } from "node:fs";
import { join, relative } from "node:path";
import { fileURLToPath } from "node:url";
import { entry } from "../../../tsup.config.js";

const root = fileURLToPath(new URL("../../../", import.meta.url));

interface ConditionTarget {
  types: string;
  default: string;
}
interface SubpathExport {
  import: ConditionTarget;
  require: ConditionTarget;
}
interface PackageJson {
  main: string;
  module: string;
  types: string;
  exports: Record<string, SubpathExport | string>;
  typesVersions: Record<string, Record<string, string[]>>;
  peerDependencies: Record<string, string>;
  peerDependenciesMeta: Partial<Record<string, { optional?: boolean }>>;
}

const pkg = JSON.parse(readFileSync(join(root, "package.json"), "utf8")) as PackageJson;
const subpaths = Object.entries(pkg.exports).filter(
  (pair): pair is [string, SubpathExport] => typeof pair[1] !== "string"
);

/** "./dist/presets/msk.d.cts" -> "presets/msk" */
const entryName = (target: string, ext: string): string => {
  assert.ok(target.startsWith("./dist/") && target.endsWith(ext), `${target} should be ./dist/*${ext}`);
  return target.slice("./dist/".length, -ext.length);
};

function sourceFiles(dir: string): string[] {
  return readdirSync(dir, { withFileTypes: true }).flatMap((d) =>
    d.isDirectory() ? sourceFiles(join(dir, d.name)) : [join(dir, d.name)]
  );
}

describe("package.json exports", () => {
  it("maps every subpath to one tsup entry, with import/require and types for both", () => {
    const fromExports = subpaths.map(([subpath, target]) => {
      const name = entryName(target.import.default, ".js");
      assert.equal(entryName(target.import.types, ".d.ts"), name, subpath);
      assert.equal(entryName(target.require.default, ".cjs"), name, subpath);
      assert.equal(entryName(target.require.types, ".d.cts"), name, subpath);
      return name;
    });
    assert.deepEqual(fromExports.sort(), Object.keys(entry).sort());
  });

  it("points every tsup entry at an existing source file", () => {
    for (const source of Object.values(entry)) assert.ok(existsSync(join(root, source)), source);
  });

  it("exposes the documented subpaths and ./package.json", () => {
    assert.deepEqual(Object.keys(pkg.exports).sort(), [
      ".",
      "./metrics",
      "./otel",
      "./package.json",
      "./presets",
      "./presets/msk",
      "./testing",
    ]);
    assert.equal(pkg.exports["./package.json"], "./package.json");
  });

  it("keeps the legacy main/module/types fields on the main entry", () => {
    const main = pkg.exports["."] as SubpathExport;
    assert.equal(pkg.main, main.require.default);
    assert.equal(pkg.module, main.import.default);
    assert.equal(pkg.types, main.import.types);
  });

  it("has a typesVersions path for every subpath, for moduleResolution node10", () => {
    const expected = Object.fromEntries(
      subpaths
        .filter(([subpath]) => subpath !== ".")
        .map(([subpath, target]) => [subpath.slice(2), [target.import.types.slice(2)]])
    );
    assert.deepEqual(pkg.typesVersions["*"], expected);
  });

  it("declares every peer dependency as optional", () => {
    assert.deepEqual(Object.keys(pkg.peerDependencies).sort(), [
      "@opentelemetry/api",
      "aws-msk-iam-sasl-signer-js",
      "prom-client",
    ]);
    for (const name of Object.keys(pkg.peerDependencies)) {
      assert.equal(pkg.peerDependenciesMeta[name]?.optional, true, name);
    }
  });

  it("references the MSK signer only under src/presets/msk/", () => {
    const offenders = sourceFiles(join(root, "src"))
      .map((file) => relative(root, file))
      .filter((file) => !file.startsWith(join("src", "presets", "msk")))
      .filter((file) => readFileSync(join(root, file), "utf8").includes("aws-msk-iam-sasl-signer-js"));
    assert.deepEqual(offenders, []);
  });
});
