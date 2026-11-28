import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { serializeValue } from "../../../src/producer/serialize.js";

describe("serializeValue", () => {
  it("turns null and undefined into a real tombstone", () => {
    assert.equal(serializeValue(null), null);
    assert.equal(serializeValue(undefined), null);
  });

  it("passes Buffers through untouched", () => {
    const raw = Buffer.from([0xff, 0x00]);
    assert.equal(serializeValue(raw), raw);
  });

  it("JSON-encodes everything else, strings included", () => {
    assert.equal(serializeValue({ a: 1 }), '{"a":1}');
    assert.equal(serializeValue("hi"), '"hi"');
    assert.equal(serializeValue(42), "42");
    assert.equal(serializeValue(false), "false");
  });
});
