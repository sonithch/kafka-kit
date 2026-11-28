import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { KafkaService, NonRetryableError } from "../../../src/index.js";
import type { ConsumeOptions, DeliveryEvent, DeliveryResult, KafkaKitPlugin } from "../../../src/index.js";
import { fakeRebalanceError, makeFakeKafka } from "../../helpers/fake-kafka.js";
import { recordingLogger, within } from "../../helpers/logger.js";
import { msg } from "../../helpers/service.js";

/** A plugin that records every delivery hook call, in order. */
function recorder() {
  const log: string[] = [];
  const events: DeliveryEvent[] = [];
  const results: DeliveryResult[] = [];
  const plugin: KafkaKitPlugin = {
    name: "recorder",
    wrapDelivery: async (event, next) => {
      events.push(event);
      log.push(`wrap:start:${event.stage}`);
      try {
        await next();
      } finally {
        log.push(`wrap:end:${event.stage}`);
      }
    },
    onDeliveryResult: (result) => {
      results.push(result);
      log.push(`result:${result.outcome}`);
    },
  };
  return { plugin, log, events, results };
}

async function consumeWith(plugin: KafkaKitPlugin, options: Omit<ConsumeOptions, "groupId" | "topic">) {
  const fake = makeFakeKafka();
  const service = new KafkaService({
    clientId: "svc",
    kafka: fake.kafka,
    logger: recordingLogger(),
    plugins: [plugin],
  });
  const consumer = await service.consume({ groupId: "g", topic: "orders", ...options });
  return { fake, service, consumer };
}

describe("Consumer delivery hooks", () => {
  it("wraps a successful delivery and reports it as processed", async () => {
    const rec = recorder();
    const { fake } = await consumeWith(rec.plugin, { handler: async () => {} });

    await fake.consumers[0].deliver({
      message: msg({ offset: "7", headers: { "x-event-id": Buffer.from("e1") } }),
      partition: 2,
    });

    assert.deepEqual(rec.events, [
      { groupId: "g", topic: "orders", partition: 2, offset: "7", stage: 0, headers: { "x-event-id": "e1" } },
    ]);
    assert.equal(rec.results.length, 1);
    const [result] = rec.results;
    assert.equal(result.outcome, "processed");
    assert.equal(result.attempts, 1);
    assert.equal(result.error, undefined);
    assert.ok(result.durationMs >= 0);
    assert.equal(result.offset, "7");
  });

  it("reports the result before wrapDelivery's next() settles", async () => {
    const rec = recorder();
    const { fake } = await consumeWith(rec.plugin, { handler: async () => {} });
    await fake.consumers[0].deliver({ message: msg() });
    assert.deepEqual(rec.log, ["wrap:start:0", "result:processed", "wrap:end:0"]);
  });

  it("counts in-place attempts", async () => {
    const rec = recorder();
    let calls = 0;
    const { fake } = await consumeWith(rec.plugin, {
      retry: { attempts: 3, backoffMs: 0 },
      handler: async () => {
        if (++calls < 3) throw new Error("db timeout");
      },
    });
    await fake.consumers[0].deliver({ message: msg() });
    assert.equal(rec.results[0].outcome, "processed");
    assert.equal(rec.results[0].attempts, 3);
  });

  it("reports retried, then dlq on the last stage, with the main group id and the last error", async () => {
    const rec = recorder();
    const failure = new Error("db timeout");
    const { fake } = await consumeWith(rec.plugin, {
      retry: { attempts: 2, backoffMs: 0, topicDelaysMs: [0] },
      handler: async () => {
        throw failure;
      },
    });

    await fake.consumers[0].deliver({ message: msg() });
    await fake.consumers[1].deliver({ message: msg({ offset: "3" }) });

    assert.deepEqual(
      rec.results.map((r) => [r.outcome, r.stage, r.topic, r.groupId, r.attempts, r.error]),
      [
        ["retried", 0, "orders", "g", 2, failure],
        ["dlq", 1, "orders.retry.1", "g", 2, failure],
      ]
    );
  });

  it("reports a poison pill that never reached the handler as dlq with 0 attempts", async () => {
    const rec = recorder();
    let calls = 0;
    const { fake } = await consumeWith(rec.plugin, {
      handler: async () => {
        calls++;
      },
    });
    await fake.consumers[0].deliver({ message: msg({ value: Buffer.from("{not json") }) });
    assert.equal(calls, 0);
    assert.equal(rec.results[0].outcome, "dlq");
    assert.equal(rec.results[0].attempts, 0);
    assert.equal((rec.results[0].error as Error).name, "DeserializationError");
  });

  it("reports a NonRetryableError as dlq after one attempt", async () => {
    const rec = recorder();
    const { fake } = await consumeWith(rec.plugin, {
      retry: { attempts: 3, backoffMs: 0 },
      handler: async () => {
        throw new NonRetryableError("bad schema");
      },
    });
    await fake.consumers[0].deliver({ message: msg() });
    assert.deepEqual(
      rec.results.map((r) => [r.outcome, r.attempts]),
      [["dlq", 1]]
    );
  });

  it("reports redelivered and rethrows when the failure has no route", async () => {
    const rec = recorder();
    const failure = new Error("db timeout");
    const { fake } = await consumeWith(rec.plugin, {
      dlqTopic: false,
      handler: async () => {
        throw failure;
      },
    });
    await assert.rejects(fake.consumers[0].deliver({ message: msg() }), /db timeout/);
    assert.deepEqual(rec.log, ["wrap:start:0", "result:redelivered", "wrap:end:0"]);
    assert.equal(rec.results[0].error, failure);
  });

  it("reports redelivered for a rebalance error", async () => {
    const rec = recorder();
    const { fake } = await consumeWith(rec.plugin, {
      handler: async () => {
        throw fakeRebalanceError();
      },
    });
    await assert.rejects(fake.consumers[0].deliver({ message: msg() }), /rebalancing/);
    assert.equal(rec.results[0].outcome, "redelivered");
  });

  it("reports redelivered with the handler error when the DLQ forward fails", async () => {
    const rec = recorder();
    const failure = new NonRetryableError("bad schema");
    const { fake } = await consumeWith(rec.plugin, {
      dlqRetry: { maxAttempts: 1, baseDelayMs: 0 },
      handler: async () => {
        throw failure;
      },
    });
    fake.producer.failSend = true;
    await assert.rejects(fake.consumers[0].deliver({ message: msg() }));
    assert.equal(rec.results[0].outcome, "redelivered");
    assert.equal(rec.results[0].error, failure);
  });

  it("keeps the retry-topic wait outside wrapDelivery, and stop() still aborts it", async () => {
    const rec = recorder();
    let calls = 0;
    const { fake, consumer } = await consumeWith(rec.plugin, {
      dlqTopic: false,
      retry: { topicDelaysMs: [60_000] },
      handler: async () => {
        calls++;
      },
    });

    const delivery = fake.consumers[1].deliver({ message: msg({ timestamp: String(Date.now()) }) });
    await new Promise((r) => setImmediate(r));
    assert.deepEqual(rec.events, []);

    await within(consumer.stop(), 500);
    await assert.rejects(within(delivery, 500), /stopped/);
    assert.equal(calls, 0);
    assert.deepEqual(rec.results, []);
  });

  it("runs the delivery without plugins", async () => {
    const fake = makeFakeKafka();
    const service = new KafkaService({ clientId: "svc", kafka: fake.kafka, logger: recordingLogger() });
    let calls = 0;
    await service.consume({
      groupId: "g",
      topic: "orders",
      handler: async () => {
        calls++;
      },
    });
    await fake.consumers[0].deliver({ message: msg() });
    assert.equal(calls, 1);
  });
});
