import { describe, it } from "node:test";
import assert from "node:assert/strict";
import * as kafkaKit from "../../../src/index.js";
import * as presets from "../../../src/presets/index.js";
import * as msk from "../../../src/presets/msk/index.js";
import * as otel from "../../../src/plugins/otel.js";
import * as metrics from "../../../src/plugins/prometheus.js";
import * as testing from "../../../src/testing/index.js";
import { DeserializationError, KafkaService, NonRetryableError, isPoisonPill } from "../../../src/index.js";
import { getTopicConfig } from "../../../src/admin/topic-config.js";

// Never contacted: these tests only exercise validation that runs before connecting.
const BROKERS = ["localhost:9092"];

describe("kafka-kit package", () => {
  it("exposes only KafkaService and its helpers at runtime, not kafkajs building blocks", () => {
    assert.deepEqual(Object.keys(kafkaKit).sort(), [
      "CompressionTypes",
      "DeserializationError",
      "KafkaConnectionError",
      "KafkaService",
      "MissingTopicsError",
      "NonRetryableError",
      "isPoisonPill",
      "memoryDedupStore",
      "registerCompressionCodec",
      "retryTopicName",
    ]);
  });

  it("exports the DedupClaim type and ConsumedMessage.raw (type-only, checked by tsc)", () => {
    const claims: kafkaKit.DedupClaim[] = ["acquired", "completed", "in-flight"];
    const rawOf = (m: kafkaKit.ConsumedMessage) => m.raw.value;
    assert.equal(claims.length, 3);
    assert.equal(typeof rawOf, "function");
  });

  it("exposes the expected runtime keys from each subpath entry", () => {
    assert.deepEqual(Object.keys(presets).sort(), [
      "aiven",
      "azureEventHubs",
      "confluentCloud",
      "fromEnv",
      "local",
      "redpandaCloud",
      "strimzi",
      "warpstream",
    ]);
    assert.deepEqual(Object.keys(msk).sort(), ["mskEnvPresets", "mskIam", "mskScram"]);
    assert.deepEqual(Object.keys(otel), ["otel"]);
    assert.deepEqual(Object.keys(metrics), ["prometheus"]);
    assert.deepEqual(Object.keys(testing), ["createMemoryBroker"]);
  });

  it("should configure partitions with sensible defaults and support overrides", () => {
    const defaultConfig = getTopicConfig("orders.created");
    assert.equal(defaultConfig.partitions, 16);
    assert.equal(defaultConfig.replicationFactor, -1);

    const customConfig = getTopicConfig("payments.charge", { partitions: 32, replicationFactor: 3 });
    assert.equal(customConfig.partitions, 32);
    assert.equal(customConfig.replicationFactor, 3);
  });

  it("should identify poison pills accurately", () => {
    assert.equal(isPoisonPill(new DeserializationError("t", 0, "0", new SyntaxError("Unexpected token"))), true);
    assert.equal(isPoisonPill(new SyntaxError("Unexpected token")), false);
    assert.equal(isPoisonPill(new NonRetryableError("Invalid payload schema")), true);
    assert.equal(isPoisonPill({ isNonRetryable: true }), true);
    assert.equal(isPoisonPill(new Error("Connection timeout to Redis")), false);
  });

  it("should fail fast when no brokers are configured", () => {
    const saved = process.env.KAFKA_BROKERS;
    delete process.env.KAFKA_BROKERS;
    try {
      assert.throws(() => new KafkaService({ clientId: "no-brokers" }), /no Kafka brokers configured/);
    } finally {
      if (saved !== undefined) process.env.KAFKA_BROKERS = saved;
    }
  });

  it("should throw error if clientId is omitted or empty", () => {
    // @ts-expect-error verifying runtime check
    assert.throws(() => new KafkaService(), /requires a non-empty 'clientId'/);
    assert.throws(() => new KafkaService({ clientId: "" }), /requires a non-empty 'clientId'/);
    assert.throws(() => new KafkaService({ clientId: "   " }), /requires a non-empty 'clientId'/);
  });

  it("should validate producer publish arguments strictly", async () => {
    const kafka = new KafkaService({ clientId: "producer-validation", brokers: BROKERS });

    // @ts-expect-error verifying runtime check
    await assert.rejects(() => kafka.publish({}), /must include a non-empty 'topic'/);
    // @ts-expect-error verifying runtime check
    await assert.rejects(() => kafka.publish({ topic: "" }), /must include a non-empty 'topic'/);
    await assert.rejects(() => kafka.publish({ topic: "test", messages: [] }), /must include a non-empty 'messages'/);
  });

  it("should validate consumer arguments strictly", async () => {
    const kafka = new KafkaService({ clientId: "consumer-validation", brokers: BROKERS });
    const handler = async () => {};
    // @ts-expect-error verifying runtime check
    await assert.rejects(() => kafka.consume({ topic: "test", handler }), /requires a non-empty 'groupId'/);
    // @ts-expect-error verifying runtime check
    await assert.rejects(() => kafka.consume({ groupId: "test", handler }), /requires a non-empty 'topic'/);
    await assert.rejects(
      // @ts-expect-error verifying runtime check
      () => kafka.consume({ groupId: "grp", topic: "top", handler: null }),
      /requires a valid handler function/
    );
  });

  it("should validate ensureTopics argument strictly", async () => {
    const kafka = new KafkaService({ clientId: "admin-validation", brokers: BROKERS });
    // @ts-expect-error verifying runtime check
    await assert.rejects(() => kafka.ensureTopics("not-an-array"), /requires an array/);
  });

  it("should instantiate unified KafkaService when clientId is provided", () => {
    const kafka = new KafkaService({ clientId: "test-service", brokers: BROKERS });
    assert.ok(kafka instanceof KafkaService);
    assert.equal(typeof kafka.publish, "function");
    assert.equal(typeof kafka.consume, "function");
    assert.equal(typeof kafka.ensureTopics, "function");
    assert.equal(typeof kafka.getClusterHealth, "function");
    assert.equal(typeof kafka.disconnect, "function");
    assert.equal(typeof kafka.probes, "function");
  });

  it("should support custom logger injection", () => {
    const logs: string[] = [];
    const customLogger = {
      info: (msg: string) => logs.push(msg),
      warn: (msg: string) => logs.push(msg),
      error: (msg: string) => logs.push(msg),
    };

    const kafka = new KafkaService({
      clientId: "logging-service",
      brokers: BROKERS,
      logger: customLogger,
    });

    assert.ok(kafka);
    assert.ok(logs.some((l) => l.includes("Kafka client configured")));
  });
});
