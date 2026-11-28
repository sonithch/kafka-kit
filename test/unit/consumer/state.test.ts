import { describe, it, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { Consumer } from "../../../src/consumer/consumer.js";
import { CrashRecovery } from "../../../src/consumer/crash-recovery.js";
import type { ConsumerEvent, KafkaKitPlugin } from "../../../src/index.js";
import { makeFakeKafka, makeFakeRawConsumer } from "../../helpers/fake-kafka.js";
import { recordingLogger } from "../../helpers/logger.js";

// Node 20+ takes { apis }, Node 18 takes an array.
function mockTimeouts(t: TestContext) {
  try {
    t.mock.timers.enable({ apis: ["setTimeout"] });
  } catch {
    (t.mock.timers.enable as unknown as (apis: string[]) => void)(["setTimeout"]);
  }
}

// setTimeout is mocked in some tests; flush pending promises another way.
const flush = () => new Promise((r) => setImmediate(r));

async function started(retryStages = 0) {
  const fake = makeFakeKafka();
  const events: ConsumerEvent[] = [];
  const plugin: KafkaKitPlugin = { name: "rec", onConsumerEvent: (e) => events.push(e) };
  const consumer = new Consumer(
    fake.kafka,
    { groupId: "g", topic: "orders", retry: { topicDelaysMs: Array.from({ length: retryStages }, () => 10) } },
    { logger: recordingLogger(), plugins: [plugin] }
  );
  await consumer.start(async () => {});
  return { fake, consumer, events };
}

const brief = (events: ConsumerEvent[]) => events.map((e) => `${e.stage}:${e.type}:${e.restarts}`);

describe("Consumer state and lifecycle events", () => {
  it("starts every stage as starting, and marks a stage joined on GROUP_JOIN", async () => {
    const { fake, consumer, events } = await started(1);
    assert.deepEqual(consumer.status(), [
      { groupId: "g", topic: "orders", stage: 0, state: "starting", restarts: 0 },
      { groupId: "g", topic: "orders.retry.1", stage: 1, state: "starting", restarts: 0 },
    ]);

    const raw = fake.consumers[1];
    raw.emit(raw.events.GROUP_JOIN, {});
    assert.deepEqual(
      consumer.status().map((s) => s.state),
      ["starting", "joined"]
    );
    assert.deepEqual(events, [{ groupId: "g", topic: "orders.retry.1", stage: 1, type: "joined", restarts: 0 }]);
  });

  it("emits crashed and restarting with the restart count, then joined resets it", async (t) => {
    mockTimeouts(t);
    const { fake, consumer, events } = await started();
    const raw = fake.consumers[0];
    raw.emit(raw.events.GROUP_JOIN, {});
    raw.emit(raw.events.CRASH, { restart: false, error: new Error("coordinator not found") });

    assert.deepEqual(brief(events), ["0:joined:0", "0:crashed:0", "0:restarting:1"]);
    assert.equal(consumer.status()[0].state, "restarting");
    assert.equal(consumer.status()[0].restarts, 1);

    t.mock.timers.tick(60_000);
    await flush();
    raw.emit(raw.events.GROUP_JOIN, {});
    assert.deepEqual(consumer.status()[0], { groupId: "g", topic: "orders", stage: 0, state: "joined", restarts: 0 });
    assert.deepEqual(brief(events).slice(3), ["0:joined:0"]);
    await consumer.stop();
  });

  it("marks a kafkajs-restarted crash as restarting without counting a restart", async () => {
    const { fake, consumer, events } = await started();
    const raw = fake.consumers[0];
    raw.emit(raw.events.GROUP_JOIN, {});
    raw.emit(raw.events.CRASH, { restart: true, error: new Error("retriable") });
    assert.deepEqual(brief(events), ["0:joined:0", "0:crashed:0"]);
    assert.equal(consumer.status()[0].state, "restarting");
    assert.equal(consumer.status()[0].restarts, 0);
  });

  it("emits restarting again when a restart itself fails", async (t) => {
    mockTimeouts(t);
    const { fake, consumer, events } = await started();
    const raw = fake.consumers[0];
    raw.failConnect = true;
    raw.emit(raw.events.CRASH, { restart: false, error: new Error("boom") });
    t.mock.timers.tick(60_000);
    await flush();
    assert.deepEqual(brief(events), ["0:crashed:0", "0:restarting:1", "0:restarting:2"]);
    assert.equal(consumer.status()[0].restarts, 2);
    await consumer.stop();
  });

  it("emits stopped for every stage on stop() and ignores later events", async () => {
    const { fake, consumer, events } = await started(1);
    await consumer.stop();
    assert.deepEqual(brief(events), ["0:stopped:0", "1:stopped:0"]);
    assert.deepEqual(
      consumer.status().map((s) => s.state),
      ["stopped", "stopped"]
    );

    const raw = fake.consumers[0];
    raw.emit(raw.events.GROUP_JOIN, {});
    raw.emit(raw.events.CRASH, { restart: false, error: new Error("late") });
    assert.equal(events.length, 2);
    assert.equal(consumer.status()[0].state, "stopped");
  });

  it("is starting again after a stop and a new start()", async () => {
    const { fake, consumer } = await started();
    await consumer.stop();
    await consumer.start(async () => {});
    assert.equal(consumer.status()[0].state, "starting");
    const raw = fake.consumers[0];
    raw.emit(raw.events.GROUP_JOIN, {});
    assert.equal(consumer.status()[0].state, "joined");
  });
});

describe("CrashRecovery.restarts", () => {
  it("counts restarts and resets on GROUP_JOIN", (t) => {
    mockTimeouts(t);
    const raw = makeFakeRawConsumer();
    const recovery = new CrashRecovery(
      raw as unknown as ConstructorParameters<typeof CrashRecovery>[0],
      "orders",
      () => Promise.resolve(),
      recordingLogger()
    );
    assert.equal(recovery.restarts, 0);
    raw.emit(raw.events.CRASH, { restart: false, error: new Error("boom") });
    raw.emit(raw.events.CRASH, { restart: false, error: new Error("boom") });
    assert.equal(recovery.restarts, 2);
    raw.emit(raw.events.GROUP_JOIN, {});
    assert.equal(recovery.restarts, 0);
    recovery.stop();
  });
});
