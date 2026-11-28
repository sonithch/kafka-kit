import { afterEach, describe, it } from "node:test";
import assert from "node:assert/strict";
import type { Admin } from "kafkajs";
import { AdminClient } from "../../../src/admin/admin-client.js";
import { MissingTopicsError } from "../../../src/admin/errors.js";
import { makeFakeRawAdmin } from "../../helpers/fake-kafka.js";
import { recordingLogger } from "../../helpers/logger.js";
import { makeService } from "../../helpers/service.js";

describe("ensureTopics on KRaft brokers", () => {
  it("waits out not-leader errors while a new topic's leader comes up", async () => {
    const { fake, service } = makeService();
    fake.admin.unknownTopicResponses = 2;

    await service.ensureTopics(["orders"]);
    assert.equal(fake.admin.unknownTopicResponses, 0);
    assert.deepEqual(
      fake.admin.createdTopics.map((t) => t.topic),
      ["orders"]
    );
  });

  it("rethrows other metadata errors", async () => {
    const { fake, service } = makeService();
    fake.admin.fetchTopicOffsets = async () => {
      throw Object.assign(new Error("not authorized"), { type: "TOPIC_AUTHORIZATION_FAILED" });
    };

    await assert.rejects(() => service.ensureTopics(["orders"]), /not authorized/);
  });
});

function adminWith(overrides: { existing?: string[]; canCreateTopics?: boolean; partitions?: number }) {
  const raw = makeFakeRawAdmin({ existingTopics: overrides.existing ?? [] });
  let createCalls = 0;
  const create = raw.createTopics;
  raw.createTopics = async (args) => {
    createCalls++;
    return create(args);
  };
  const admin = new AdminClient(raw as unknown as Admin, {
    logger: recordingLogger(),
    healthCheckTtlMs: 1000,
    canCreateTopics: overrides.canCreateTopics,
    presetName: "azureEventHubs",
    topicDefaults: overrides.partitions === undefined ? undefined : { partitions: overrides.partitions },
  });
  return { raw, admin, createCalls: () => createCalls };
}

describe("ensureTopics when the setup cannot create topics", () => {
  it("throws MissingTopicsError listing every missing topic and never calls createTopics", async () => {
    const { admin, createCalls } = adminWith({ existing: ["orders.retry.1"], canCreateTopics: false });
    const err = await admin
      .ensureTopics(["orders.retry.1", "orders.retry.2", { topic: "orders.dlq", partitions: 3 }, "orders.retry.2"])
      .catch((e: unknown) => e);
    assert.ok(err instanceof MissingTopicsError);
    assert.deepEqual(err.topics, ["orders.retry.2", "orders.dlq"]);
    assert.equal(err.preset, "azureEventHubs");
    assert.match(err.message, /topics orders\.retry\.2, orders\.dlq do not exist and preset 'azureEventHubs'/);
    assert.equal(createCalls(), 0);
  });

  it("resolves when every topic exists", async () => {
    const { admin, createCalls } = adminWith({ existing: ["a", "b"], canCreateTopics: false });
    await admin.ensureTopics(["a", { topic: "b" }]);
    assert.equal(createCalls(), 0);
  });
});

describe("ensureTopics with preset topic defaults", () => {
  afterEach(() => {
    delete process.env.KAFKA_PARTITIONS;
  });

  it("uses the preset partitions when the TopicConfig and env leave them unset", async () => {
    const { admin, raw } = adminWith({ partitions: 6 });
    await admin.ensureTopics(["a", { topic: "b", partitions: 2 }]);
    assert.deepEqual(
      raw.createdTopics.map((t): unknown[] => [t.topic, Reflect.get(t, "numPartitions")]),
      [
        ["a", 6],
        ["b", 2],
      ]
    );
  });

  it("lets KAFKA_PARTITIONS override the preset", async () => {
    process.env.KAFKA_PARTITIONS = "4";
    const { admin, raw } = adminWith({ partitions: 6 });
    await admin.ensureTopics(["a"]);
    assert.equal(Reflect.get(raw.createdTopics[0], "numPartitions"), 4);
  });

  it("creates topics by default", async () => {
    const { admin, raw } = adminWith({});
    await admin.ensureTopics(["a"]);
    assert.deepEqual(
      raw.createdTopics.map((t) => t.topic),
      ["a"]
    );
  });
});
