import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { NonRetryableError } from "../../../src/index.js";
import { Consumer } from "../../../src/consumer/consumer.js";
import { makeFakeKafka } from "../../helpers/fake-kafka.js";
import { makeService, msg } from "../../helpers/service.js";

const poison = async () => {
  throw new NonRetryableError("bad");
};

describe("default DLQ", () => {
  it("uses `${topic}.dlq` when dlqTopic is omitted, and creates it", async () => {
    const { fake, service, sent } = makeService();
    await service.consume({ groupId: "g", topic: "orders", handler: poison });

    assert.deepEqual(
      fake.admin.createdTopics.map((t) => t.topic),
      ["orders.dlq"]
    );
    await fake.consumers[0].deliver({ message: msg() });
    assert.equal(sent()[0].topic, "orders.dlq");
  });

  it("uses the default DLQ once retries are exhausted", async () => {
    const { fake, service, sent } = makeService();
    await service.consume({
      groupId: "g",
      topic: "orders",
      retry: { attempts: 1, backoffMs: 0 },
      handler: async () => {
        throw new Error("db timeout");
      },
    });
    await fake.consumers[0].deliver({ message: msg() });
    assert.equal(sent()[0].topic, "orders.dlq");
  });

  it("dlqTopic: false opts out: no DLQ topic, and a poison pill blocks the partition", async () => {
    const { fake, service, sent } = makeService();
    await service.consume({ groupId: "g", topic: "orders", dlqTopic: false, handler: poison });

    assert.equal(fake.admin.createdTopics.length, 0);
    await assert.rejects(() => fake.consumers[0].deliver({ message: msg() }), /bad/);
    assert.equal(sent().length, 0);
  });

  it("an explicit dlqTopic still wins", async () => {
    const { fake, service, sent } = makeService();
    await service.consume({ groupId: "g", topic: "orders", dlqTopic: "dead-letters", handler: poison });
    await fake.consumers[0].deliver({ message: msg() });
    assert.equal(sent()[0].topic, "dead-letters");
  });

  it("rejects a blank dlqTopic instead of silently disabling the DLQ", () => {
    const fake = makeFakeKafka();
    assert.throws(
      () => new Consumer(fake.kafka, { groupId: "g", topic: "orders", dlqTopic: " " }),
      /dlqTopic must be a non-empty topic name or false/
    );
  });
});
