import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { Producer } from "../../../src/producer/producer.js";
import { CompressionTypes } from "../../../src/producer/compression.js";
import { makeFakeKafka } from "../../helpers/fake-kafka.js";
import { recordingLogger } from "../../helpers/logger.js";
import { KafkaConnectionError } from "../../../src/index.js";

describe("Producer construction", () => {
  it("is idempotent and never auto-creates topics", () => {
    const fake = makeFakeKafka();
    new Producer(fake.kafka);
    assert.equal(fake.producerOptions[0]?.idempotent, true);
    assert.equal(fake.producerOptions[0]?.allowAutoTopicCreation, false);
  });
});

describe("Producer.publish removed 0.1 options", () => {
  it("rejects a per-call compression from a JavaScript caller instead of ignoring it", async () => {
    const fake = makeFakeKafka();
    const producer = new Producer(fake.kafka);
    const options = { topic: "orders", messages: [{ value: "a" }], compression: CompressionTypes.GZIP };
    await assert.rejects(
      producer.publish(options),
      /'compression' was removed in 0\.2\.0.*topic 'orders'.*'defaultCompression'/
    );
    assert.equal(fake.producer.sendCalls.length, 0);
  });

  it("accepts an explicit compression: undefined", async () => {
    const fake = makeFakeKafka();
    const producer = new Producer(fake.kafka);
    const options = { topic: "orders", messages: [{ value: "a" }], compression: undefined };
    await producer.publish(options);
    assert.equal(fake.producer.sendCalls.length, 1);
  });
});

describe("Producer.publish compression", () => {
  it("defaults to no compression when none is set", async () => {
    const fake = makeFakeKafka();
    const producer = new Producer(fake.kafka);
    await producer.publish({ topic: "t", messages: [{ value: "a" }] });

    const sent = fake.producer.sendCalls[0] as { compression: CompressionTypes };
    assert.equal(sent.compression, CompressionTypes.None);
  });

  it("still lets callers opt in to Snappy", async () => {
    const fake = makeFakeKafka();
    const producer = new Producer(fake.kafka, { defaultCompression: CompressionTypes.Snappy });
    await producer.publish({ topic: "t", messages: [{ value: "a" }] });

    const sent = fake.producer.sendCalls[0] as { compression: CompressionTypes };
    assert.equal(sent.compression, CompressionTypes.Snappy);
  });

  it("respects ProducerOptions.defaultCompression", async () => {
    const fake = makeFakeKafka();
    const producer = new Producer(fake.kafka, { defaultCompression: CompressionTypes.GZIP });
    await producer.publish({ topic: "t", messages: [{ value: "a" }] });

    const sent = fake.producer.sendCalls[0] as { compression: CompressionTypes };
    assert.equal(sent.compression, CompressionTypes.GZIP);
  });
});

describe("Producer.publish validation", () => {
  it("rejects a missing/empty topic without ever connecting", async () => {
    const fake = makeFakeKafka();
    const producer = new Producer(fake.kafka);

    // @ts-expect-error verifying runtime check
    await assert.rejects(() => producer.publish({}), /must include a non-empty 'topic'/);
    await assert.rejects(
      // @ts-expect-error verifying runtime check
      () => producer.publish({ topic: "" }),
      /must include a non-empty 'topic'/
    );
    assert.equal(fake.producer.connectCalls, 0);
  });

  it("rejects an empty messages array", async () => {
    const fake = makeFakeKafka();
    const producer = new Producer(fake.kafka);

    await assert.rejects(() => producer.publish({ topic: "t", messages: [] }), /must include a non-empty 'messages'/);
  });
});

describe("Producer.publish serialization", () => {
  it("JSON-encodes strings and objects so consumers can always parse them", async () => {
    const fake = makeFakeKafka();
    const producer = new Producer(fake.kafka);
    await producer.publish({
      topic: "t",
      messages: [{ value: "raw-string" }, { value: { a: 1 } }],
    });

    const sent = fake.producer.sendCalls[0] as { messages: { value: unknown }[] };
    assert.equal(sent.messages[0]?.value, '"raw-string"');
    assert.equal(sent.messages[1]?.value, JSON.stringify({ a: 1 }));
  });

  it("serializes null/undefined as a true Kafka tombstone (value: null), not the string 'null'", async () => {
    const fake = makeFakeKafka();
    const producer = new Producer(fake.kafka);
    await producer.publish({
      topic: "t",
      messages: [
        { key: "k1", value: null },
        { key: "k2", value: undefined },
      ],
    });

    const sent = fake.producer.sendCalls[0] as { messages: { value: unknown }[] };
    assert.equal(sent.messages[0]?.value, null);
    assert.equal(sent.messages[1]?.value, null);
  });

  it("passes Buffer values through untouched instead of JSON-mangling them", async () => {
    const fake = makeFakeKafka();
    const producer = new Producer(fake.kafka);
    const binary = Buffer.from([0x00, 0x01, 0xff]);
    await producer.publish({ topic: "t", messages: [{ value: binary }] });

    const sent = fake.producer.sendCalls[0] as { messages: { value: unknown }[] };
    assert.ok(Buffer.isBuffer(sent.messages[0]?.value));
    assert.deepEqual(sent.messages[0]?.value, binary);
  });
});

describe("Producer connection lifecycle", () => {
  it("connects lazily and only once across concurrent publishes", async () => {
    const fake = makeFakeKafka();
    const producer = new Producer(fake.kafka);

    await Promise.all([
      producer.publish({ topic: "t", messages: [{ value: "a" }] }),
      producer.publish({ topic: "t", messages: [{ value: "b" }] }),
    ]);

    assert.equal(fake.producer.connectCalls, 1);
    assert.equal(fake.producer.sendCalls.length, 2);
  });

  it("retries connecting after a failed attempt", async () => {
    const fake = makeFakeKafka();
    const producer = new Producer(fake.kafka);

    fake.producer.failConnect = true;
    await assert.rejects(() => producer.publish({ topic: "t", messages: [{ value: "a" }] }));

    fake.producer.failConnect = false;
    await producer.publish({ topic: "t", messages: [{ value: "a" }] });
    assert.equal(fake.producer.connectCalls, 2);
  });

  it("logs and rethrows when send() fails", async () => {
    const logs: string[] = [];
    const fake = makeFakeKafka();
    fake.producer.failSend = true;
    const producer = new Producer(fake.kafka, {
      logger: { info: () => {}, warn: () => {}, error: (msg) => logs.push(msg) },
    });

    await assert.rejects(() => producer.publish({ topic: "t", messages: [{ value: "a" }] }));
    assert.ok(logs.includes("Failed to publish message batch to Kafka"));
  });

  it("disconnect() is a no-op when never connected", async () => {
    const fake = makeFakeKafka();
    const producer = new Producer(fake.kafka);
    await producer.disconnect();
    assert.equal(fake.producer.disconnectCalls, 0);
  });

  it("disconnect() tears down an active connection and swallows disconnect errors", async () => {
    const fake = makeFakeKafka();
    const producer = new Producer(fake.kafka);
    await producer.publish({ topic: "t", messages: [{ value: "a" }] });

    fake.producer.disconnect = async () => {
      throw new Error("disconnect boom");
    };
    await assert.doesNotReject(() => producer.disconnect());
  });

  it("only logs 'disconnected' when the disconnect succeeded", async () => {
    const infos: string[] = [];
    const fake = makeFakeKafka();
    const producer = new Producer(fake.kafka, {
      logger: { info: (m) => infos.push(m), warn: () => {}, error: () => {} },
    });
    await producer.publish({ topic: "t", messages: [{ value: "a" }] });
    fake.producer.disconnect = async () => {
      throw new Error("disconnect boom");
    };

    await producer.disconnect();
    assert.ok(!infos.includes("Kafka Producer disconnected"));
  });
});

describe("Producer.publish connect failure", () => {
  it("logs a failed connect like a failed send, without the payload", async () => {
    const fake = makeFakeKafka();
    fake.producer.failConnect = true;
    const logger = recordingLogger();
    const producer = new Producer(fake.kafka, { logger });

    await assert.rejects(() => producer.publish({ topic: "t", messages: [{ value: { secret: "card-4242" } }] }));

    const errors = logger.entries.filter((e) => e.level === "error");
    assert.equal(errors.length, 1);
    assert.equal(errors[0].message, "Failed to publish message batch to Kafka");
    assert.equal(errors[0].context?.topic, "t");
    assert.equal(errors[0].context.batchSize, 1);
    assert.match(String(errors[0].context.error), /producer connect failed/);
    assert.doesNotMatch(JSON.stringify(logger.entries), /card-4242/);
  });

  it("names the brokers in the connect error", async () => {
    const fake = makeFakeKafka();
    fake.producer.failConnect = true;
    const producer = new Producer(fake.kafka, { logger: recordingLogger(), brokers: ["b1:9092", "b2:9092"] });

    const err = await producer.publish({ topic: "t", messages: [{ value: 1 }] }).catch((e: unknown) => e);
    assert.ok(err instanceof KafkaConnectionError);
    assert.match(err.message, /producer could not connect to brokers b1:9092, b2:9092/);
    assert.match(err.message, /producer connect failed/);
    assert.deepEqual(err.brokers, ["b1:9092", "b2:9092"]);
    assert.ok(err.cause instanceof Error);
  });

  it("retries the connect on the next publish after a failure", async () => {
    const fake = makeFakeKafka();
    fake.producer.failConnect = true;
    const producer = new Producer(fake.kafka, { logger: recordingLogger() });
    await assert.rejects(() => producer.publish({ topic: "t", messages: [{ value: 1 }] }));
    fake.producer.failConnect = false;
    await producer.publish({ topic: "t", messages: [{ value: 1 }] });
    assert.equal(fake.producer.connectCalls, 2);
  });
});
