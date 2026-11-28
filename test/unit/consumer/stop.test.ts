import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { Consumer } from "../../../src/consumer/consumer.js";
import { makeFakeKafka } from "../../helpers/fake-kafka.js";
import { recordingLogger, within } from "../../helpers/logger.js";
import { msg } from "../../helpers/service.js";

describe("Consumer.stop() during a retry-topic delay", () => {
  it("aborts the wait so stop() returns promptly and the message is not committed", async () => {
    const fake = makeFakeKafka();
    const consumer = new Consumer(
      fake.kafka,
      { groupId: "g", topic: "orders", dlqTopic: false, retry: { topicDelaysMs: [60_000] } },
      undefined,
      recordingLogger()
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
      undefined,
      recordingLogger()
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
