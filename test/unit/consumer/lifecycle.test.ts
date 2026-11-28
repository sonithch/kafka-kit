import { describe, it, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { Consumer } from "../../../src/consumer/consumer.js";
import { makeFakeKafka } from "../../helpers/fake-kafka.js";

// Node 20+ takes { apis }, Node 18 takes an array.
function mockTimeouts(t: TestContext) {
  try {
    t.mock.timers.enable({ apis: ["setTimeout"] });
  } catch {
    (t.mock.timers.enable as unknown as (apis: string[]) => void)(["setTimeout"]);
  }
}

describe("Consumer startup failure", () => {
  it("disconnects the consumer when subscribe fails after connect", async () => {
    const fake = makeFakeKafka();
    const consumer = new Consumer(fake.kafka, { groupId: "g", topic: "orders" });
    fake.consumers[0].failSubscribe = true;

    await assert.rejects(() => consumer.start(async () => {}), /subscribe failed/);
    assert.equal(fake.consumers[0].disconnectCalls, 1);
  });

  it("disconnects every retry-stage consumer when startup fails", async () => {
    const fake = makeFakeKafka();
    const consumer = new Consumer(fake.kafka, {
      groupId: "g",
      topic: "orders",
      retry: { topicDelaysMs: [10, 20] },
    });
    fake.consumers[2].failSubscribe = true;

    await assert.rejects(() => consumer.start(async () => {}));
    assert.deepEqual(
      fake.consumers.map((c) => c.disconnectCalls),
      [1, 1, 1]
    );
  });

  it("stops crash recovery for stages that started before the failure", async (t) => {
    mockTimeouts(t);
    const fake = makeFakeKafka();
    const consumer = new Consumer(
      fake.kafka,
      { groupId: "g", topic: "orders", retry: { topicDelaysMs: [10] } },
      { logger: { info: () => {}, warn: () => {}, error: () => {} } }
    );
    fake.consumers[1].failSubscribe = true;
    await assert.rejects(() => consumer.start(async () => {}));

    const raw = fake.consumers[0];
    raw.emit(raw.events.CRASH, { restart: false, error: new Error("late crash") });
    t.mock.timers.tick(60_000);
    await new Promise((r) => setImmediate(r));
    t.mock.timers.reset();
    assert.equal(raw.runCalls, 1);
  });
});

describe("Consumer crash recovery", () => {
  // setTimeout is mocked in these tests; flush pending promises another way.
  const flush = () => new Promise((r) => setImmediate(r));

  async function started() {
    const fake = makeFakeKafka();
    const consumer = new Consumer(
      fake.kafka,
      { groupId: "g", topic: "orders" },
      {
        logger: { info: () => {}, warn: () => {}, error: () => {} },
      }
    );
    await consumer.start(async () => {});
    return { fake, consumer, raw: fake.consumers[0] };
  }

  it("restarts a consumer that kafkajs won't restart", async (t) => {
    mockTimeouts(t);
    const { raw, consumer } = await started();

    raw.emit(raw.events.CRASH, { restart: false, error: new Error("coordinator not found") });
    t.mock.timers.tick(1_000);
    await flush();
    t.mock.timers.reset();

    assert.equal(raw.runCalls, 2);
    await consumer.stop();
  });

  it("leaves restarts to kafkajs when it will restart itself", async (t) => {
    mockTimeouts(t);
    const { raw, consumer } = await started();

    raw.emit(raw.events.CRASH, { restart: true, error: new Error("retriable") });
    t.mock.timers.tick(60_000);
    t.mock.timers.reset();

    assert.equal(raw.runCalls, 1);
    await consumer.stop();
  });

  it("keeps retrying when the restart itself fails, and stops after stop()", async (t) => {
    mockTimeouts(t);
    const { raw, consumer } = await started();
    raw.failConnect = true;

    raw.emit(raw.events.CRASH, { restart: false, error: new Error("down") });
    t.mock.timers.tick(1_000); // 1st restart (jittered 500–1000ms)
    await flush();
    t.mock.timers.tick(2_000); // 2nd restart (1000–2000ms)
    await flush();
    assert.equal(raw.connectCalls, 3);

    await consumer.stop();
    t.mock.timers.tick(60_000);
    await flush();
    t.mock.timers.reset();
    assert.equal(raw.connectCalls, 3);
  });

  it("resets the restart backoff once the consumer rejoins its group", async (t) => {
    mockTimeouts(t);
    const { raw, consumer } = await started();
    raw.failConnect = true;

    raw.emit(raw.events.CRASH, { restart: false, error: new Error("down") });
    t.mock.timers.tick(1_000); // 1st restart fails
    await flush();
    t.mock.timers.tick(2_000); // 2nd restart fails; the next wait would be 2–4s
    await flush();
    assert.equal(raw.connectCalls, 3);

    raw.failConnect = false;
    raw.emit(raw.events.GROUP_JOIN, {});
    t.mock.timers.tick(4_000); // drain the pending 3rd restart, which succeeds
    await flush();
    assert.equal(raw.connectCalls, 4);

    // Back to the first backoff step (0.5–1s), not the 4th (4–8s).
    raw.emit(raw.events.CRASH, { restart: false, error: new Error("again") });
    t.mock.timers.tick(1_000);
    await flush();
    t.mock.timers.reset();
    assert.equal(raw.connectCalls, 5);
    await consumer.stop();
  });
});

describe("Consumer crash-recovery listeners", () => {
  it("removes its GROUP_JOIN and CRASH listeners on stop, so N stop/start cycles keep one of each", async () => {
    const fake = makeFakeKafka();
    const consumer = new Consumer(
      fake.kafka,
      { groupId: "g", topic: "orders" },
      { logger: { info: () => {}, warn: () => {}, error: () => {} } }
    );
    const raw = fake.consumers[0];
    for (let i = 0; i < 5; i++) {
      await consumer.start(async () => {});
      assert.equal(raw.listenerCount(raw.events.CRASH), 1);
      assert.equal(raw.listenerCount(raw.events.GROUP_JOIN), 1);
      await consumer.stop();
      assert.equal(raw.listenerCount(raw.events.CRASH), 0);
      assert.equal(raw.listenerCount(raw.events.GROUP_JOIN), 0);
    }
  });
});
