import { describe, it } from "node:test";
import assert from "node:assert/strict";
import type { KafkaMessage } from "kafkajs";
import { toConsumedMessage, toStringHeaders } from "../../../src/consumer/message.js";

describe("toStringHeaders", () => {
  it("decodes Buffer and string values, joins arrays, and skips undefined", () => {
    assert.deepEqual(
      toStringHeaders({
        a: Buffer.from("one"),
        b: "two",
        c: [Buffer.from("x"), "y"],
        d: undefined,
      }),
      { a: "one", b: "two", c: "x,y" }
    );
  });

  it("returns an empty object for missing headers", () => {
    assert.deepEqual(toStringHeaders(undefined), {});
  });
});

describe("toConsumedMessage", () => {
  it("decodes the key and headers and keeps offset and timestamp", () => {
    const message = {
      key: Buffer.from("user-1"),
      value: Buffer.from("{}"),
      headers: { h: Buffer.from("v") },
      offset: "12",
      timestamp: "1700000000000",
    } as unknown as KafkaMessage;
    assert.deepEqual(toConsumedMessage(message), {
      key: "user-1",
      headers: { h: "v" },
      offset: "12",
      timestamp: "1700000000000",
      raw: message,
    });
  });

  it("keeps the exact kafkajs message as raw, for the value and Buffer headers", () => {
    const message = {
      key: null,
      value: Buffer.from("{}"),
      headers: { h: Buffer.from([0xff]) },
      offset: "1",
      timestamp: "0",
    } as unknown as KafkaMessage;
    assert.equal(toConsumedMessage(message).raw, message);
  });

  it("maps a missing key to null", () => {
    const message = { key: null, value: null, offset: "0", timestamp: "0" } as unknown as KafkaMessage;
    assert.equal(toConsumedMessage(message).key, null);
  });
});
