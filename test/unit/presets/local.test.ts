import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { local } from "../../../src/presets/local.js";
import { LOCAL_PRESET_BROKERS } from "../../../src/shared/defaults.js";

describe("local()", () => {
  it("targets localhost:9092 with 3 partitions and the broker's replication factor", () => {
    assert.deepEqual(local(), {
      name: "local",
      brokers: ["localhost:9092"],
      topicDefaults: { partitions: 3, replicationFactor: -1 },
    });
  });

  it("accepts brokers as an array or a comma-separated string, and a partition count", () => {
    assert.deepEqual(local({ brokers: "a:9092, b:9092", partitions: 1 }), {
      name: "local",
      brokers: ["a:9092", "b:9092"],
      topicDefaults: { partitions: 1, replicationFactor: -1 },
    });
    assert.deepEqual(local({ brokers: ["c:9092"] }).brokers, ["c:9092"]);
  });

  it("returns a copy of the default broker list", () => {
    const preset = local();
    preset.brokers?.push("x:1");
    assert.deepEqual(LOCAL_PRESET_BROKERS, ["localhost:9092"]);
  });

  it("rejects a partition count that is not a positive integer, naming the field", () => {
    for (const partitions of [0, -1, 1.5, Number.NaN]) {
      assert.throws(() => local({ partitions }), /local\(\).*'partitions'/);
    }
  });

  it("rejects an empty broker list, naming the field", () => {
    assert.throws(() => local({ brokers: [] }), /local\(\).*'brokers'/);
    assert.throws(() => local({ brokers: " , " }), /local\(\).*'brokers'/);
  });
});
