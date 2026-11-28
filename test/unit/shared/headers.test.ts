import { describe, it } from "node:test";
import assert from "node:assert/strict";
import {
  EVENT_ID_HEADER,
  ORIGIN_OFFSET_HEADER,
  ORIGIN_PARTITION_HEADER,
  ORIGIN_TOPIC_HEADER,
} from "../../../src/shared/headers.js";

describe("header names", () => {
  it("keep the wire names that published records and DLQ tooling rely on", () => {
    assert.equal(EVENT_ID_HEADER, "x-event-id");
    assert.equal(ORIGIN_TOPIC_HEADER, "x-origin-topic");
    assert.equal(ORIGIN_PARTITION_HEADER, "x-origin-partition");
    assert.equal(ORIGIN_OFFSET_HEADER, "x-origin-offset");
  });
});
