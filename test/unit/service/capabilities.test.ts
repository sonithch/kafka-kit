import { afterEach, beforeEach, describe, it } from "node:test";
import assert from "node:assert/strict";
import { CompressionTypes } from "kafkajs";
import { KafkaService, MissingTopicsError } from "../../../src/index.js";
import type { KafkaKitPlugin, Preset } from "../../../src/index.js";
import { makeFakeKafka } from "../../helpers/fake-kafka.js";
import { recordingLogger } from "../../helpers/logger.js";

const noCreate: Preset = {
  name: "azureEventHubs",
  capabilities: { canCreateTopics: false, codecs: [CompressionTypes.None, CompressionTypes.GZIP] },
  topicDefaults: { partitions: 6 },
  consumer: { sessionTimeout: 45_000, heartbeatInterval: 3000, metadataMaxAge: undefined },
  warnings: ["broker port 9092 is not the Event Hubs port 9093"],
};

describe("KafkaService with preset capabilities", () => {
  const handler = async () => {};

  it("consume() rejects with every missing topic before any consumer connects", async () => {
    const fake = makeFakeKafka();
    const service = new KafkaService({
      clientId: "svc",
      kafka: fake.kafka,
      logger: recordingLogger(),
      preset: noCreate,
    });
    const err = await service
      .consume({ groupId: "g", topic: "orders", retry: { topicDelaysMs: [10] }, handler })
      .catch((e: unknown) => e);
    assert.ok(err instanceof MissingTopicsError);
    assert.deepEqual(err.topics, ["orders.retry.1", "orders.dlq"]);
    assert.equal(fake.admin.createdTopics.length, 0);
    assert.ok(fake.consumers.every((c) => c.connectCalls === 0));
  });

  it("consume() starts when the topics exist", async () => {
    const fake = makeFakeKafka({ existingTopics: ["orders", "orders.retry.1", "orders.dlq"] });
    const service = new KafkaService({
      clientId: "svc",
      kafka: fake.kafka,
      logger: recordingLogger(),
      preset: noCreate,
    });
    await service.consume({ groupId: "g", topic: "orders", retry: { topicDelaysMs: [10] }, handler });
    assert.deepEqual(
      fake.consumers.map((c) => c.connectCalls),
      [1, 1]
    );
    assert.equal(fake.admin.createdTopics.length, 0);
  });

  it("ensureTopics() verifies instead of creating", async () => {
    const fake = makeFakeKafka();
    const service = new KafkaService({
      clientId: "svc",
      kafka: fake.kafka,
      logger: recordingLogger(),
      preset: noCreate,
    });
    await assert.rejects(() => service.ensureTopics(["a", "b"]), MissingTopicsError);
    assert.equal(fake.admin.createdTopics.length, 0);
  });

  it("logs each preset warning once, at construction", async () => {
    const fake = makeFakeKafka({ existingTopics: ["orders.dlq", "x.dlq"] });
    const logger = recordingLogger();
    const service = new KafkaService({
      clientId: "svc",
      kafka: fake.kafka,
      logger,
      preset: { ...noCreate, warnings: ["first", "second"] },
    });
    await service.consume({ groupId: "g", topic: "orders", handler });
    await service.consume({ groupId: "g2", topic: "x", handler });
    const presetWarnings = logger.entries.filter((e) => e.level === "warn" && e.context?.preset === "azureEventHubs");
    assert.deepEqual(
      presetWarnings.map((e) => e.context?.warning),
      ["first", "second"]
    );
  });

  it("creates topics with the preset topic defaults", async () => {
    const fake = makeFakeKafka();
    const service = new KafkaService({
      clientId: "svc",
      kafka: fake.kafka,
      logger: recordingLogger(),
      preset: { name: "cc", topicDefaults: { partitions: 6, replicationFactor: 3 } },
    });
    await service.ensureTopics(["a"]);
    assert.deepEqual(fake.admin.createdTopics, [{ topic: "a", numPartitions: 6, replicationFactor: 3 }]);
  });

  it("passes the preset consumer tuning to every stage; an explicit sessionTimeout wins", async () => {
    const fake = makeFakeKafka({ existingTopics: ["orders.retry.1", "orders.dlq"] });
    const service = new KafkaService({
      clientId: "svc",
      kafka: fake.kafka,
      logger: recordingLogger(),
      preset: noCreate,
    });
    await service.consume({ groupId: "g", topic: "orders", retry: { topicDelaysMs: [10] }, handler });
    for (const opts of fake.consumerOptions) {
      assert.equal(opts.sessionTimeout, 45_000);
      assert.equal(opts.heartbeatInterval, 3000);
      assert.equal(opts.allowAutoTopicCreation, false);
      assert.ok(!("metadataMaxAge" in opts));
    }
    assert.deepEqual(
      fake.consumerOptions.map((o) => o.groupId),
      ["g", "g.retry.1"]
    );
    await service.consume({ groupId: "g2", topic: "orders", sessionTimeout: 10_000, handler });
    assert.equal(fake.consumerOptions[2].sessionTimeout, 10_000);
  });

  it("hands the plugins to each consumer", async () => {
    const fake = makeFakeKafka({ existingTopics: ["orders.dlq"] });
    const plugin: KafkaKitPlugin = { name: "p" };
    const service = new KafkaService({
      clientId: "svc",
      kafka: fake.kafka,
      logger: recordingLogger(),
      plugins: [plugin],
    });
    const consumer = await service.consume({ groupId: "g", topic: "orders", handler });
    assert.deepEqual(Reflect.get(consumer, "plugins"), [plugin]);
  });

  it("throws at construction for a codec the preset does not allow", () => {
    const fake = makeFakeKafka();
    assert.throws(
      () =>
        new KafkaService({
          clientId: "svc",
          kafka: fake.kafka,
          preset: noCreate,
          defaultCompression: CompressionTypes.Snappy,
        }),
      /preset 'azureEventHubs' does not support Snappy compression/
    );
  });
});

describe("KafkaService building its own client from a preset", () => {
  let savedBrokers: string | undefined;
  beforeEach(() => {
    savedBrokers = process.env.KAFKA_BROKERS;
    delete process.env.KAFKA_BROKERS;
  });
  afterEach(() => {
    if (savedBrokers === undefined) delete process.env.KAFKA_BROKERS;
    else process.env.KAFKA_BROKERS = savedBrokers;
  });

  it("uses the preset brokers, suffix and client tuning, and never logs the password", () => {
    const logger = recordingLogger();
    const service = new KafkaService({
      clientId: "svc",
      logger,
      preset: {
        name: "warpstream",
        brokers: ["ws:9092"],
        sasl: { mechanism: "plain", username: "u", password: "hunter2" },
        clientIdSuffix: ",ws_az=a",
        client: { connectionTimeout: 10_000 },
      },
    });
    assert.deepEqual(Reflect.get(service, "brokers"), ["ws:9092"]);
    const configured = logger.entries.find((e) => e.message === "Kafka client configured");
    assert.equal(configured?.context?.clientId, "svc,ws_az=a");
    assert.ok(!JSON.stringify(logger.entries).includes("hunter2"));
  });

  it("rejects a bad clientIdSuffix naming the preset", () => {
    assert.throws(
      () =>
        new KafkaService({
          clientId: "svc",
          preset: { name: "warpstream", brokers: ["ws:9092"], clientIdSuffix: "x" },
        }),
      /preset 'warpstream' has an invalid clientIdSuffix/
    );
  });
});
