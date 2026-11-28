import { afterEach, describe, it } from "node:test";
import assert from "node:assert/strict";
import { getTopicConfig } from "../../../src/admin/topic-config.js";
import { DEFAULT_TOPIC_PARTITIONS, DEFAULT_TOPIC_REPLICATION_FACTOR } from "../../../src/shared/defaults.js";

describe("getTopicConfig", () => {
  afterEach(() => {
    delete process.env.KAFKA_PARTITIONS;
    delete process.env.KAFKA_REPLICATION_FACTOR;
  });

  it("uses the defaults when env vars are unset or empty", () => {
    process.env.KAFKA_PARTITIONS = "";
    process.env.KAFKA_REPLICATION_FACTOR = "  ";
    assert.deepEqual(getTopicConfig("t"), {
      partitions: DEFAULT_TOPIC_PARTITIONS,
      replicationFactor: DEFAULT_TOPIC_REPLICATION_FACTOR,
    });
  });

  it("prefers overrides over env vars", () => {
    process.env.KAFKA_PARTITIONS = "4";
    process.env.KAFKA_REPLICATION_FACTOR = "3";
    assert.deepEqual(getTopicConfig("t"), { partitions: 4, replicationFactor: 3 });
    assert.deepEqual(getTopicConfig("t", { partitions: 2, replicationFactor: 1 }), {
      partitions: 2,
      replicationFactor: 1,
    });
  });

  it("accepts -1 (broker default) as a replication factor", () => {
    process.env.KAFKA_REPLICATION_FACTOR = "-1";
    assert.equal(getTopicConfig("t").replicationFactor, -1);
  });

  it("rejects invalid partition counts from env or overrides", () => {
    for (const bad of ["foo", "0", "-3", "1.5"]) {
      process.env.KAFKA_PARTITIONS = bad;
      assert.throws(() => getTopicConfig("t"), /invalid partitions .* topic 't'/, bad);
    }
    delete process.env.KAFKA_PARTITIONS;
    assert.throws(() => getTopicConfig("t", { partitions: 0 }), /invalid partitions 0/);
  });

  it("rejects invalid replication factors", () => {
    for (const bad of ["foo", "0", "-2", "2.5"]) {
      process.env.KAFKA_REPLICATION_FACTOR = bad;
      assert.throws(() => getTopicConfig("t"), /invalid replicationFactor/, bad);
    }
  });

  it("puts preset defaults below overrides and env vars, above the built-in defaults", () => {
    const presetDefaults = { partitions: 6, replicationFactor: 3 };
    assert.deepEqual(getTopicConfig("t", undefined, presetDefaults), presetDefaults);
    assert.deepEqual(getTopicConfig("t", {}, { partitions: 6 }), {
      partitions: 6,
      replicationFactor: DEFAULT_TOPIC_REPLICATION_FACTOR,
    });
    process.env.KAFKA_PARTITIONS = "4";
    assert.deepEqual(getTopicConfig("t", undefined, presetDefaults), { partitions: 4, replicationFactor: 3 });
    assert.deepEqual(getTopicConfig("t", { replicationFactor: 1 }, presetDefaults), {
      partitions: 4,
      replicationFactor: 1,
    });
  });

  it("validates preset defaults like any other value", () => {
    assert.throws(() => getTopicConfig("t", undefined, { partitions: 0 }), /invalid partitions 0 for topic 't'/);
  });
});
