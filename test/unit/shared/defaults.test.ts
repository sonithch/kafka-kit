import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { join, relative } from "node:path";
import { fileURLToPath } from "node:url";
import * as defaults from "../../../src/shared/defaults.js";

const SRC = fileURLToPath(new URL("../../../src", import.meta.url));

function sourceFiles(dir: string): string[] {
  return readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) return sourceFiles(path);
    return entry.name.endsWith(".ts") ? [path] : [];
  });
}

describe("shared defaults", () => {
  it("holds the shared numeric constants", () => {
    assert.equal(defaults.MAX_TCP_PORT, 65_535);
    assert.equal(defaults.HTTP_STATUS_OK, 200);
    assert.equal(defaults.HTTP_STATUS_SERVICE_UNAVAILABLE, 503);
    assert.equal(defaults.MS_PER_SECOND, 1000);
  });

  it("is the only source file that declares a numeric constant", () => {
    const numericConst = /^(?:export )?const [A-Za-z_$][\w$]* = -?[\d_.]+;/m;
    const offenders = sourceFiles(SRC)
      .filter((file) => !file.endsWith(join("shared", "defaults.ts")))
      .filter((file) => numericConst.test(readFileSync(file, "utf8")))
      .map((file) => relative(SRC, file));
    assert.deepEqual(offenders, []);
  });
});
