import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { KafkaService, NonRetryableError, memoryDedupStore } from "../../../src/index.js";
import type { ConsumeOptions, DedupStore, DeliveryResult, KafkaKitPlugin } from "../../../src/index.js";
import { DEFAULT_DEDUP_TTL_MS, DEFAULT_SESSION_TIMEOUT_MS } from "../../../src/shared/defaults.js";
import { makeFakeKafka } from "../../helpers/fake-kafka.js";
import { recordingLogger } from "../../helpers/logger.js";
import { msg } from "../../helpers/service.js";

const withId = (id: string, offset = "7") => msg({ offset, headers: { "x-event-id": Buffer.from(id) } });

/** A memory store that records every call. */
function spyStore(overrides: Partial<DedupStore> = {}) {
  const inner = memoryDedupStore();
  const calls: string[] = [];
  const store: DedupStore = {
    claim: (key, leaseMs) => {
      calls.push(`claim ${key} ${leaseMs}`);
      return (overrides.claim ?? inner.claim)(key, leaseMs);
    },
    complete: (key, ttlMs) => {
      calls.push(`complete ${key} ${ttlMs}`);
      return (overrides.complete ?? inner.complete)(key, ttlMs);
    },
    release: (key) => {
      calls.push(`release ${key}`);
      return (overrides.release ?? inner.release)(key);
    },
  };
  return { store, calls };
}

async function consumeWith(options: Omit<ConsumeOptions, "groupId" | "topic">) {
  const fake = makeFakeKafka();
  const debug: { message: string; context: Record<string, unknown> | undefined }[] = [];
  const logger = Object.assign(recordingLogger(), {
    debug: (message: string, context?: Record<string, unknown>) => debug.push({ message, context }),
  });
  const results: DeliveryResult[] = [];
  const plugin: KafkaKitPlugin = { name: "rec", onDeliveryResult: (r) => results.push(r) };
  const service = new KafkaService({ clientId: "svc", kafka: fake.kafka, logger, plugins: [plugin] });
  await service.consume({ groupId: "g", topic: "orders", ...options });
  return { fake, logger, debug, results };
}

describe("Consumer dedup", () => {
  it("skips and commits a duplicate event id without calling the handler", async () => {
    const { store, calls } = spyStore();
    let handled = 0;
    const { fake, debug, results } = await consumeWith({
      dedup: { store },
      handler: async () => {
        handled++;
      },
    });

    await fake.consumers[0].deliver({ message: withId("e1", "1") });
    // Resolving is what commits the duplicate's offset.
    await fake.consumers[0].deliver({ message: withId("e1", "2") });

    assert.equal(handled, 1);
    assert.deepEqual(
      results.map((r) => [r.outcome, r.attempts]),
      [
        ["processed", 1],
        ["duplicate", 0],
      ]
    );
    assert.deepEqual(calls, [
      `claim g:e1 ${DEFAULT_SESSION_TIMEOUT_MS}`,
      `complete g:e1 ${DEFAULT_DEDUP_TTL_MS}`,
      `claim g:e1 ${DEFAULT_SESSION_TIMEOUT_MS}`,
    ]);
    assert.equal(debug.length, 1);
    assert.match(debug[0].message, /duplicate/i);
    assert.deepEqual(debug[0].context, { topic: "orders", partition: 0, offset: "2", groupId: "g" });
  });

  it("uses the session timeout as the lease and the configured ttl", async () => {
    const { store, calls } = spyStore();
    const { fake } = await consumeWith({
      sessionTimeout: 45_000,
      dedup: { store, ttlMs: 1_000 },
      handler: async () => {},
    });
    await fake.consumers[0].deliver({ message: withId("e1") });
    assert.deepEqual(calls, ["claim g:e1 45000", "complete g:e1 1000"]);
  });

  it("does not dedup a message without an event id", async () => {
    const { store, calls } = spyStore();
    let handled = 0;
    const { fake } = await consumeWith({
      dedup: { store },
      handler: async () => {
        handled++;
      },
    });
    await fake.consumers[0].deliver({ message: msg() });
    await fake.consumers[0].deliver({ message: msg() });
    assert.equal(handled, 2);
    assert.deepEqual(calls, []);
  });

  it("uses a custom key function", async () => {
    const { store, calls } = spyStore();
    const { fake } = await consumeWith({ dedup: { store, key: (m) => m.key ?? undefined }, handler: async () => {} });
    await fake.consumers[0].deliver({ message: msg({ key: Buffer.from("order-1") }) });
    assert.deepEqual(calls, [
      `claim g:order-1 ${DEFAULT_SESSION_TIMEOUT_MS}`,
      `complete g:order-1 ${DEFAULT_DEDUP_TTL_MS}`,
    ]);
  });

  it("releases the claim on failure, so the retry stage runs under the main group key", async () => {
    const { store, calls } = spyStore();
    let handled = 0;
    const { fake, results } = await consumeWith({
      retry: { attempts: 1, topicDelaysMs: [0] },
      dedup: { store },
      handler: async () => {
        if (++handled === 1) throw new Error("db timeout");
      },
    });

    await fake.consumers[0].deliver({ message: withId("e1") });
    await fake.consumers[1].deliver({ message: withId("e1") });
    await fake.consumers[0].deliver({ message: withId("e1", "8") });

    assert.equal(handled, 2);
    assert.deepEqual(
      results.map((r) => [r.stage, r.outcome]),
      [
        [0, "retried"],
        [1, "processed"],
        [0, "duplicate"],
      ]
    );
    assert.deepEqual(calls.slice(0, 3), [
      `claim g:e1 ${DEFAULT_SESSION_TIMEOUT_MS}`,
      "release g:e1",
      `claim g:e1 ${DEFAULT_SESSION_TIMEOUT_MS}`,
    ]);
  });

  it("releases the claim before kafkajs redelivers, so the redelivery runs", async () => {
    const { store } = spyStore();
    let handled = 0;
    const { fake } = await consumeWith({
      dlqTopic: false,
      dedup: { store },
      handler: async () => {
        if (++handled === 1) throw new Error("db timeout");
      },
    });
    await assert.rejects(fake.consumers[0].deliver({ message: withId("e1") }), /db timeout/);
    await fake.consumers[0].deliver({ message: withId("e1") });
    assert.equal(handled, 2);
  });

  it("rethrows a claim failure so kafkajs redelivers the message", async () => {
    const { store } = spyStore({ claim: () => Promise.reject(new Error("redis down")) });
    let handled = 0;
    const { fake, results } = await consumeWith({
      dedup: { store },
      handler: async () => {
        handled++;
      },
    });
    await assert.rejects(fake.consumers[0].deliver({ message: withId("e1") }), /redis down/);
    assert.equal(handled, 0);
    assert.equal(results[0].outcome, "redelivered");
  });

  it("logs a complete failure and still commits the message", async () => {
    const { store } = spyStore({ complete: () => Promise.reject(new Error("redis down")) });
    const { fake, logger, results } = await consumeWith({ dedup: { store }, handler: async () => {} });
    await fake.consumers[0].deliver({ message: withId("e1") });
    assert.equal(results[0].outcome, "processed");
    const entry = logger.entries.find((e) => e.level === "error");
    assert.match(String(entry?.message), /dedup/i);
    assert.equal(entry?.context?.error, "Error: redis down");
  });

  it("logs a release failure and still routes the message", async () => {
    const { store } = spyStore({ release: () => Promise.reject(new Error("redis down")) });
    const { fake, logger, results } = await consumeWith({
      dedup: { store },
      handler: async () => {
        throw new NonRetryableError("bad schema");
      },
    });
    await fake.consumers[0].deliver({ message: withId("e1") });
    assert.equal(results[0].outcome, "dlq");
    assert.ok(logger.entries.some((e) => e.level === "error" && /dedup/i.test(e.message)));
  });

  it("works without a debug logger", async () => {
    const fake = makeFakeKafka();
    const service = new KafkaService({ clientId: "svc", kafka: fake.kafka, logger: recordingLogger() });
    let handled = 0;
    await service.consume({
      groupId: "g",
      topic: "orders",
      dedup: { store: memoryDedupStore() },
      handler: async () => {
        handled++;
      },
    });
    await fake.consumers[0].deliver({ message: withId("e1") });
    await fake.consumers[0].deliver({ message: withId("e1") });
    assert.equal(handled, 1);
  });
});
