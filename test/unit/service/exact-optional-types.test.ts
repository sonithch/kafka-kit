import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

const run = promisify(execFile);
const tsc = createRequire(import.meta.url).resolve("typescript/bin/tsc");
const fixture = fileURLToPath(new URL("../../fixtures/exact-optional-types.ts", import.meta.url));
// Ambient module typings that tsconfig.json would otherwise pull in.
const typings = fileURLToPath(new URL("../../../src/typings/kafkajs-snappy.d.ts", import.meta.url));

describe("public option types", () => {
  it("accept an explicit undefined for every optional prop under exactOptionalPropertyTypes", async () => {
    const args = [
      tsc,
      "--noEmit",
      "--strict",
      "--exactOptionalPropertyTypes",
      "--skipLibCheck",
      "--target",
      "ES2022",
      "--module",
      "NodeNext",
      "--moduleResolution",
      "NodeNext",
      typings,
      fixture,
    ];
    const result = await run(process.execPath, args).then(
      () => "",
      (err: unknown) => String((err as { stdout?: unknown }).stdout ?? err)
    );
    assert.equal(result, "");
  });
});
