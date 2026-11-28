import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { Consumer } from "../../../src/consumer/consumer.js";
import { NonRetryableError } from "../../../src/consumer/errors.js";
import { Producer } from "../../../src/producer/producer.js";
import { makeFakeKafka } from "../../helpers/fake-kafka.js";
import { recordingLogger, within } from "../../helpers/logger.js";
import { msg } from "../../helpers/service.js";

describe("Consumer.stop() during a retry-topic delay", () => {
  it("aborts the wait so stop() returns promptly and the message is not committed", async () => {
    const fake = makeFakeKafka();
    const consumer = new Consumer(
      fake.kafka,
      { groupId: "g", topic: "orders", dlqTopic: false, retry: { topicDelaysMs: [60_000] } },
      { logger: recordingLogger() }
    );
    let calls = 0;
    await consumer.start(async () => {
      calls++;
    });

    // Due in 60 s: without an abort, eachMessage would hold stop() for that long.
    const delivery = fake.consumers[1].deliver({ message: msg({ timestamp: String(Date.now()) }) });
    await within(consumer.stop(), 500);

    // A rejected eachMessage is what keeps kafkajs from committing the offset.
    await assert.rejects(within(delivery, 500), /stopped/);
    assert.equal(calls, 0);
    assert.equal(fake.producer.sendCalls.length, 0);
  });

  it("waits again after a restart", async () => {
    const fake = makeFakeKafka();
    const consumer = new Consumer(
      fake.kafka,
      { groupId: "g", topic: "orders", dlqTopic: false, retry: { topicDelaysMs: [20] } },
      { logger: recordingLogger() }
    );
    await consumer.start(async () => {});
    await consumer.stop();

    let calls = 0;
    await consumer.start(async () => {
      calls++;
    });
    await within(fake.consumers[1].deliver({ message: msg({ timestamp: String(Date.now()) }) }), 500);
    assert.equal(calls, 1);
  });
});

describe("Consumer.stop() during an in-place retry or DLQ-forward backoff", () => {
  it("aborts the in-place retry backoff, never calls the handler again, and leaves the message uncommitted", async () => {
    const fake = makeFakeKafka();
    const consumer = new Consumer(
      fake.kafka,
      { groupId: "g", topic: "orders", retry: { attempts: 5, backoffMs: 2000, jitter: false } },
      { logger: recordingLogger() }
    );
    let calls = 0;
    await consumer.start(async () => {
      calls++;
      throw new Error("db timeout");
    });

    const delivery = fake.consumers[0].deliver({ message: msg() });
    // Let the first attempt fail and the 2000 ms backoff start.
    await new Promise((r) => setImmediate(r));
    assert.equal(calls, 1);

    await within(consumer.stop(), 500);
    await assert.rejects(within(delivery, 500), /stopped/);
    // Give a buggy retry loop the chance to call the handler again.
    await new Promise((r) => setTimeout(r, 20));
    assert.equal(calls, 1);
    // Not forwarded: the rejection is what leaves the offset uncommitted.
    assert.equal(fake.producer.sendCalls.length, 0);
  });

  it("aborts the DLQ-forward backoff, sends no more attempts, and leaves the message uncommitted", async () => {
    const fake = makeFakeKafka();
    const producer = new Producer(fake.kafka, { logger: recordingLogger() });
    fake.producer.failSend = true;
    const consumer = new Consumer(
      fake.kafka,
      { groupId: "g", topic: "orders", dlqRetry: { maxAttempts: 5, baseDelayMs: 2000, jitter: false } },
      { logger: recordingLogger(), producer }
    );
    await consumer.start(async () => {
      throw new NonRetryableError("bad schema");
    });

    const delivery = fake.consumers[0].deliver({ message: msg() });
    for (let i = 0; i < 10 && fake.producer.sendCalls.length === 0; i++) await new Promise((r) => setImmediate(r));
    assert.equal(fake.producer.sendCalls.length, 1);

    await within(consumer.stop(), 500);
    await assert.rejects(within(delivery, 500), /stopped/);
    await new Promise((r) => setTimeout(r, 20));
    assert.equal(fake.producer.sendCalls.length, 1);
  });
});
