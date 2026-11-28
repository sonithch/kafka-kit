import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { isTopicAlreadyExistsError, isTransientTopicError } from "../../../src/admin/topic-errors.js";

describe("isTransientTopicError", () => {
  it("matches a not-ready error directly or wrapped in a cause chain", () => {
    assert.equal(isTransientTopicError({ type: "LEADER_NOT_AVAILABLE" }), true);
    assert.equal(
      isTransientTopicError({ name: "Outer", cause: { cause: { type: "UNKNOWN_TOPIC_OR_PARTITION" } } }),
      true
    );
  });

  it("rejects other errors and non-objects", () => {
    assert.equal(isTransientTopicError({ type: "INVALID_PARTITIONS" }), false);
    assert.equal(isTransientTopicError(new Error("x")), false);
    assert.equal(isTransientTopicError(null), false);
    assert.equal(isTransientTopicError("LEADER_NOT_AVAILABLE"), false);
  });
});

describe("isTopicAlreadyExistsError", () => {
  it("matches the single and all-topics aggregate forms", () => {
    assert.equal(isTopicAlreadyExistsError({ type: "TOPIC_ALREADY_EXISTS" }), true);
    assert.equal(isTopicAlreadyExistsError({ errors: [{ type: "TOPIC_ALREADY_EXISTS" }] }), true);
  });

  it("rejects mixed or empty aggregates, other errors and non-objects", () => {
    assert.equal(isTopicAlreadyExistsError({ errors: [{ type: "TOPIC_ALREADY_EXISTS" }, { type: "X" }] }), false);
    assert.equal(isTopicAlreadyExistsError({ errors: [] }), false);
    assert.equal(isTopicAlreadyExistsError({ errors: [null] }), false);
    assert.equal(isTopicAlreadyExistsError({ type: "OTHER" }), false);
    assert.equal(isTopicAlreadyExistsError(null), false);
    assert.equal(isTopicAlreadyExistsError("TOPIC_ALREADY_EXISTS"), false);
  });
});
