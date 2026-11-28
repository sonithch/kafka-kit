import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { NonRetryableError, retryTopicName } from "../../../src/index.js";
import { fakeRebalanceError } from "../../helpers/fake-kafka.js";
import { makeService, msg, type SentBatch } from "../../helpers/service.js";

describe("Consumer bounded retries", () => {
  it("retries a transient failure in place and succeeds", async () => {
    const { fake, service, sent } = makeService();
    let calls = 0;
    await service.consume({
      groupId: "g",
      topic: "orders",
      dlqTopic: "orders.dlq",
      retry: { attempts: 3, backoffMs: 0 },
      handler: async () => {
        if (++calls < 3) throw new Error("db timeout");
      },
    });

    await fake.consumers[0].deliver({ message: msg() });
    assert.equal(calls, 3);
    assert.equal(sent().length, 0);
  });

  it("forwards to the DLQ once in-place attempts are exhausted", async () => {
    const { fake, service, sent } = makeService();
    let calls = 0;
    await service.consume({
      groupId: "g",
      topic: "orders",
      dlqTopic: "orders.dlq",
      retry: { attempts: 2, backoffMs: 0 },
      handler: async () => {
        calls++;
        throw new Error("db timeout");
      },
    });

    await fake.consumers[0].deliver({ message: msg() });
    assert.equal(calls, 2);
    assert.equal(sent()[0].topic, "orders.dlq");
    assert.equal(sent()[0].messages[0].headers?.["x-retry-count"], "0");
  });

  it("does not retry a poison pill in place", async () => {
    const { fake, service, sent } = makeService();
    let calls = 0;
    await service.consume({
      groupId: "g",
      topic: "orders",
      dlqTopic: "orders.dlq",
      retry: { attempts: 5, backoffMs: 0 },
      handler: async () => {
        calls++;
        throw new NonRetryableError("bad");
      },
    });

    await fake.consumers[0].deliver({ message: msg() });
    assert.equal(calls, 1);
    assert.equal(sent()[0].topic, "orders.dlq");
  });

  it("still rethrows after retries when dlqTopic is false", async () => {
    const { fake, service } = makeService();
    await service.consume({
      groupId: "g",
      topic: "orders",
      dlqTopic: false,
      retry: { attempts: 2, backoffMs: 0 },
      handler: async () => {
        throw new Error("db timeout");
      },
    });

    await assert.rejects(() => fake.consumers[0].deliver({ message: msg() }), /db timeout/);
  });
});

describe("Consumer retry topics", () => {
  it("creates one consumer group per retry stage, each on its own topic", async () => {
    const { fake, service } = makeService();
    await service.consume({
      groupId: "g",
      topic: "orders",
      retry: { topicDelaysMs: [10, 20] },
      handler: async () => {},
    });

    assert.deepEqual(
      fake.consumerOptions.map((o) => o.groupId),
      ["g", "g.retry.1", "g.retry.2"]
    );
    assert.deepEqual(
      fake.consumers.map((c) => (c.subscribeCalls[0] as { topics: string[] }).topics),
      [["orders"], ["orders.retry.1"], ["orders.retry.2"]]
    );
  });

  it("moves a failing message through each retry topic, then to the DLQ", async () => {
    const { fake, service, sent } = makeService();
    await service.consume({
      groupId: "g",
      topic: "orders",
      dlqTopic: "orders.dlq",
      retry: { attempts: 1, topicDelaysMs: [0, 0] },
      handler: async () => {
        throw new Error("db timeout");
      },
    });

    await fake.consumers[0].deliver({ message: msg(), partition: 2 });
    const first = sent()[0];
    assert.equal(first.topic, retryTopicName("orders", 1));
    assert.equal(first.messages[0].headers?.["x-retry-count"], "1");
    assert.equal(first.messages[0].headers["x-origin-partition"], "2");

    // Redeliver what was published, as the next stage would receive it.
    const asMessage = (b: SentBatch) =>
      msg({ value: Buffer.from(String(b.messages[0].value)), headers: b.messages[0].headers, offset: "0" });

    await fake.consumers[1].deliver({ message: asMessage(first) });
    const second = sent()[1];
    assert.equal(second.topic, "orders.retry.2");
    assert.equal(second.messages[0].headers?.["x-retry-count"], "2");

    await fake.consumers[2].deliver({ message: asMessage(second) });
    const last = sent()[2];
    assert.equal(last.topic, "orders.dlq");
    assert.equal(last.messages[0].headers?.["x-retry-count"], "2");
    // The first origin survives the hops.
    assert.equal(last.messages[0].headers["x-origin-topic"], "orders");
    assert.equal(last.messages[0].headers["x-origin-partition"], "2");
    assert.equal(last.messages[0].headers["x-origin-offset"], "7");
  });

  it("waits until a retry message is due before handling it", async () => {
    const { fake, service } = makeService();
    let handledAt = 0;
    await service.consume({
      groupId: "g",
      topic: "orders",
      retry: { topicDelaysMs: [60] },
      handler: async () => {
        handledAt = Date.now();
      },
    });

    const publishedAt = Date.now();
    await fake.consumers[1].deliver({ message: msg({ timestamp: String(publishedAt) }) });
    assert.ok(handledAt - publishedAt >= 55, `handled after ${handledAt - publishedAt}ms`);
    assert.ok(fake.consumers[1].heartbeatCalls >= 1);
  });

  it("creates its retry topics and DLQ before starting", async () => {
    const { fake, service } = makeService();
    fake.admin.existingTopics = ["orders"];
    await service.consume({
      groupId: "g",
      topic: "orders",
      dlqTopic: "orders.dlq",
      retry: { topicDelaysMs: [10, 20] },
      handler: async () => {},
    });

    assert.deepEqual(
      fake.admin.createdTopics.map((t) => t.topic),
      ["orders.retry.1", "orders.retry.2", "orders.dlq"]
    );
  });

  it("rethrows a poison pill instead of cycling it through retry topics when there's no DLQ", async () => {
    const { fake, service, sent } = makeService();
    await service.consume({
      groupId: "g",
      topic: "orders",
      dlqTopic: false,
      retry: { attempts: 1, topicDelaysMs: [10] },
      handler: async () => {
        throw new NonRetryableError("bad");
      },
    });

    await assert.rejects(() => fake.consumers[0].deliver({ message: msg() }), /bad/);
    assert.equal(sent().length, 0);
  });
});

describe("Consumer rebalances", () => {
  it("rethrows a heartbeat rebalance error during in-place backoff instead of routing the message", async () => {
    const { fake, service, sent } = makeService();
    let calls = 0;
    await service.consume({
      groupId: "g",
      topic: "orders",
      dlqTopic: "orders.dlq",
      retry: { attempts: 3, backoffMs: 0, topicDelaysMs: [10] },
      handler: async () => {
        calls++;
        throw new Error("db timeout");
      },
    });
    fake.consumers[0].failHeartbeatWith = fakeRebalanceError();

    await assert.rejects(() => fake.consumers[0].deliver({ message: msg() }), { type: "REBALANCE_IN_PROGRESS" });
    assert.equal(calls, 1);
    assert.equal(sent().length, 0);
  });

  it("does not retry in place or route a rebalance error thrown by the handler", async () => {
    const { fake, service, sent } = makeService();
    let calls = 0;
    await service.consume({
      groupId: "g",
      topic: "orders",
      dlqTopic: "orders.dlq",
      retry: { attempts: 3, backoffMs: 0, topicDelaysMs: [10] },
      handler: async () => {
        calls++;
        throw fakeRebalanceError(); // e.g. from context.heartbeat()
      },
    });

    await assert.rejects(() => fake.consumers[0].deliver({ message: msg() }), { type: "REBALANCE_IN_PROGRESS" });
    assert.equal(calls, 1);
    assert.equal(sent().length, 0);
  });

  it("heartbeats between DLQ publish attempts", async () => {
    const { fake, service } = makeService();
    await service.consume({
      groupId: "g",
      topic: "orders",
      dlqTopic: "orders.dlq",
      dlqRetry: { maxAttempts: 3, baseDelayMs: 0 },
      handler: async () => {
        throw new NonRetryableError("bad");
      },
    });
    fake.producer.failSend = true;

    await assert.rejects(() => fake.consumers[0].deliver({ message: msg() }), /refusing to commit/);
    assert.equal(fake.producer.sendCalls.length, 3);
    assert.equal(fake.consumers[0].heartbeatCalls, 2);
  });

  it("stops retrying the DLQ publish when the group rebalances", async () => {
    const { fake, service } = makeService();
    await service.consume({
      groupId: "g",
      topic: "orders",
      dlqTopic: "orders.dlq",
      dlqRetry: { maxAttempts: 3, baseDelayMs: 0 },
      handler: async () => {
        throw new NonRetryableError("bad");
      },
    });
    fake.producer.failSend = true;
    fake.consumers[0].failHeartbeatWith = fakeRebalanceError();

    await assert.rejects(() => fake.consumers[0].deliver({ message: msg() }), { type: "REBALANCE_IN_PROGRESS" });
    assert.equal(fake.producer.sendCalls.length, 1);
  });
});

describe("Forwarded message fidelity", () => {
  it("keeps a binary key's exact bytes when forwarding to the DLQ", async () => {
    const { fake, service, sent } = makeService();
    await service.consume({
      groupId: "g",
      topic: "orders",
      dlqTopic: "orders.dlq",
      handler: async () => {
        throw new NonRetryableError("bad");
      },
    });

    const key = Buffer.from([0xff, 0x00, 0xfe]); // not valid UTF-8
    await fake.consumers[0].deliver({ message: msg({ key }) });
    assert.deepEqual(sent()[0].messages[0].key, key);
  });

  it("reports the retry topic, not the main topic, in a retry stage's context", async () => {
    const { fake, service } = makeService();
    const topics: string[] = [];
    await service.consume({
      groupId: "g",
      topic: "orders",
      retry: { topicDelaysMs: [0] },
      handler: async (_payload, _message, context) => {
        topics.push(context.topic);
      },
    });

    await fake.consumers[0].deliver({ message: msg() });
    await fake.consumers[1].deliver({ message: msg() });
    assert.deepEqual(topics, ["orders", "orders.retry.1"]);
  });
});
