import { describe, it, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { createMemoryBroker } from "../../../src/testing/index.js";
import { KafkaService, memoryDedupStore } from "../../../src/index.js";
import type { ConsumerEvent, DeliveryResult, KafkaKitPlugin } from "../../../src/index.js";
import { recordingLogger, within } from "../../helpers/logger.js";

/** An otel-free plugin that records every delivery result and consumer event. */
function recorder() {
  const results: DeliveryResult[] = [];
  const events: ConsumerEvent[] = [];
  const plugin: KafkaKitPlugin = {
    name: "recorder",
    onDeliveryResult: (r) => results.push(r),
    onConsumerEvent: (e) => events.push(e),
  };
  return { plugin, results, events };
}

function setup(topics: string[] = ["orders"]) {
  const broker = createMemoryBroker({ topics });
  const rec = recorder();
  const kafka = new KafkaService({
    clientId: "e2e",
    kafka: broker.client,
    logger: recordingLogger(),
    plugins: [rec.plugin],
  });
  return { broker, kafka, ...rec };
}

// Node 20+ takes { apis }, Node 18 takes an array.
function mockTimeouts(t: TestContext) {
  try {
    t.mock.timers.enable({ apis: ["setTimeout"] });
  } catch {
    (t.mock.timers.enable as unknown as (apis: string[]) => void)(["setTimeout"]);
  }
}

const flush = () => new Promise((r) => setImmediate(r));

describe("memory broker end to end: plugins, dedup and probes", () => {
  it("publish → handler fails → retry.1 → dlq emits retried, then dlq", async () => {
    const { broker, kafka, results, events } = setup();
    await kafka.consume({
      groupId: "g",
      topic: "orders",
      retry: { attempts: 1, topicDelaysMs: [1] },
      handler: async () => {
        throw new Error("db timeout");
      },
    });
    await kafka.publish({ topic: "orders", messages: [{ value: { id: 1 } }] });
    await within(broker.drain(), 2_000);

    assert.deepEqual(
      results.map((r) => [r.groupId, r.topic, r.stage, r.outcome, r.attempts, String(r.error)]),
      [
        ["g", "orders", 0, "retried", 1, "Error: db timeout"],
        ["g", "orders.retry.1", 1, "dlq", 1, "Error: db timeout"],
      ]
    );
    assert.equal(broker.messages("orders.dlq").length, 1);
    assert.deepEqual(broker.errors, []);

    await kafka.disconnect();
    assert.deepEqual(
      events.map((e) => `${e.stage}:${e.type}`),
      ["0:joined", "1:joined", "0:stopped", "1:stopped"]
    );
  });

  it("skips and commits a re-published duplicate", async () => {
    const { broker, kafka, results } = setup();
    const handled: unknown[] = [];
    await kafka.consume({
      groupId: "g",
      topic: "orders",
      dedup: { store: memoryDedupStore() },
      handler: async (payload) => {
        handled.push(payload);
      },
    });
    const message = { value: { id: 1 }, headers: { "x-event-id": "evt-1" } };
    await kafka.publish({ topic: "orders", messages: [message] });
    await kafka.publish({ topic: "orders", messages: [message] });
    await within(broker.drain(), 2_000);

    assert.deepEqual(handled, [{ id: 1 }]);
    assert.deepEqual(
      results.map((r) => r.outcome),
      ["processed", "duplicate"]
    );
    const [offsets] = await broker.client.admin().fetchOffsets({ groupId: "g", topics: ["orders"] });
    assert.equal(offsets.partitions[0].offset, "2");
    await kafka.disconnect();
  });

  it("reports readiness and liveness through a crash and a restart", async (t) => {
    const { broker, kafka, events } = setup();
    const handled: unknown[] = [];
    await kafka.consume({
      groupId: "g",
      topic: "orders",
      dlqTopic: false,
      handler: async (payload) => {
        handled.push(payload);
      },
    });
    const probes = kafka.probes({ maxConsecutiveRestarts: 1 });
    assert.equal((await probes.readiness()).ok, true);

    mockTimeouts(t);
    await broker.crash("g");
    assert.deepEqual((await probes.readiness()).consumers, [
      { groupId: "g", topic: "orders", stage: 0, state: "restarting" },
    ]);
    assert.equal((await probes.readiness()).ok, false);
    assert.equal(probes.liveness().ok, false);

    t.mock.timers.tick(60_000);
    await flush();
    t.mock.timers.reset();
    assert.equal((await probes.readiness()).ok, true);
    assert.equal(probes.liveness().ok, true);
    assert.deepEqual(
      events.map((e) => `${e.type}:${e.restarts}`),
      ["joined:0", "crashed:0", "restarting:1", "joined:0"]
    );

    await kafka.publish({ topic: "orders", messages: [{ value: { id: 2 } }] });
    await within(broker.drain(), 2_000);
    assert.deepEqual(handled, [{ id: 2 }]);
    await kafka.disconnect();
  });

  it("crash() rejects for a group with no running consumer", async () => {
    const { broker } = setup();
    await assert.rejects(broker.crash("nobody"), /group 'nobody' has no running consumer/);
  });

  it("crash() leaves an in-flight message uncommitted and passes the error", async () => {
    const broker = createMemoryBroker({ topics: ["orders"] });
    const raw = broker.client.consumer({ groupId: "g" });
    const crashes: unknown[] = [];
    raw.on(raw.events.CRASH, (e) => crashes.push(e.payload));
    let release: () => void = () => undefined;
    await raw.connect();
    await raw.subscribe({ topics: ["orders"] });
    await raw.run({
      eachMessage: () =>
        new Promise<void>((resolve) => {
          release = resolve;
        }),
    });
    const producer = broker.client.producer();
    await producer.connect();
    await producer.send({ topic: "orders", messages: [{ value: "{}" }] });
    await flush();

    const boom = new Error("boom");
    const crashed = broker.crash("g", boom);
    release();
    await crashed;
    assert.deepEqual(crashes, [{ error: boom, groupId: "g", restart: false }]);
    const [offsets] = await broker.client.admin().fetchOffsets({ groupId: "g", topics: ["orders"] });
    assert.equal(offsets.partitions[0].offset, "0");
  });
});
