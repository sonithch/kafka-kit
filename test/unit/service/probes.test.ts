import { describe, it, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { createServer, type RequestListener } from "node:http";
import type { AddressInfo } from "node:net";
import { KafkaService } from "../../../src/index.js";
import { PROBE_MAX_CONSECUTIVE_RESTARTS } from "../../../src/shared/defaults.js";
import { makeFakeKafka } from "../../helpers/fake-kafka.js";
import { recordingLogger } from "../../helpers/logger.js";

function service() {
  const fake = makeFakeKafka();
  const kafka = new KafkaService({ clientId: "svc", kafka: fake.kafka, logger: recordingLogger() });
  return { fake, kafka };
}

const join = (raw: ReturnType<typeof makeFakeKafka>["consumers"][number]) => {
  raw.emit(raw.events.GROUP_JOIN, {});
};
const crash = (raw: ReturnType<typeof makeFakeKafka>["consumers"][number]) => {
  raw.emit(raw.events.CRASH, { restart: false, error: new Error("coordinator not found") });
};

// Node 20+ takes { apis }, Node 18 takes an array.
function mockTimeouts(t: TestContext) {
  try {
    t.mock.timers.enable({ apis: ["setTimeout"] });
  } catch {
    (t.mock.timers.enable as unknown as (apis: string[]) => void)(["setTimeout"]);
  }
}

async function serve(listener: RequestListener) {
  const server = createServer(listener);
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  const get = async () => {
    const res = await fetch(`http://127.0.0.1:${port}/`);
    return { status: res.status, type: res.headers.get("content-type"), body: await res.text() };
  };
  const close = () =>
    new Promise<void>((resolve, reject) => {
      server.close((err) => {
        if (err) reject(err);
        else resolve();
      });
    });
  return { get, close };
}

describe("KafkaService.probes() readiness", () => {
  it("is ready with no consumers when the cluster is healthy", async () => {
    const { kafka } = service();
    assert.deepEqual(await kafka.probes().readiness(), { ok: true, consumers: [] });
  });

  it("is not ready when the cluster is unhealthy", async () => {
    const { fake, kafka } = service();
    fake.admin.failDescribeCluster = true;
    assert.equal((await kafka.probes().readiness()).ok, false);
  });

  it("is not ready until every stage has joined its group", async () => {
    const { fake, kafka } = service();
    await kafka.consume({ groupId: "g", topic: "orders", retry: { topicDelaysMs: [10] }, handler: async () => {} });
    const probes = kafka.probes();

    assert.deepEqual(await probes.readiness(), {
      ok: false,
      consumers: [
        { groupId: "g", topic: "orders", stage: 0, state: "starting" },
        { groupId: "g", topic: "orders.retry.1", stage: 1, state: "starting" },
      ],
    });
    join(fake.consumers[0]);
    assert.equal((await probes.readiness()).ok, false);
    join(fake.consumers[1]);
    assert.equal((await probes.readiness()).ok, true);
    // A rebalance ends in another join; it never makes the stage unready.
    join(fake.consumers[1]);
    assert.equal((await probes.readiness()).ok, true);
  });

  it("is not ready while a crashed stage restarts", async (t) => {
    mockTimeouts(t);
    const { fake, kafka } = service();
    await kafka.consume({ groupId: "g", topic: "orders", handler: async () => {} });
    join(fake.consumers[0]);
    crash(fake.consumers[0]);
    const result = await kafka.probes().readiness();
    assert.equal(result.ok, false);
    assert.equal(result.consumers[0].state, "restarting");
    await kafka.disconnect();
  });

  it("forgets consumers after disconnect()", async () => {
    const { kafka } = service();
    await kafka.consume({ groupId: "g", topic: "orders", handler: async () => {} });
    await kafka.disconnect();
    assert.deepEqual((await kafka.probes().readiness()).consumers, []);
  });
});

describe("KafkaService.probes() liveness", () => {
  it("stays live through a broker outage and a few crashes", async (t) => {
    mockTimeouts(t);
    const { fake, kafka } = service();
    await kafka.consume({ groupId: "g", topic: "orders", handler: async () => {} });
    fake.admin.failDescribeCluster = true;
    for (let i = 0; i < PROBE_MAX_CONSECUTIVE_RESTARTS - 1; i++) crash(fake.consumers[0]);
    assert.equal(kafka.probes().liveness().ok, true);
    await kafka.disconnect();
  });

  it("fails after maxConsecutiveRestarts restarts without a rejoin, and recovers on join", async (t) => {
    mockTimeouts(t);
    const { fake, kafka } = service();
    await kafka.consume({ groupId: "g", topic: "orders", handler: async () => {} });
    const probes = kafka.probes({ maxConsecutiveRestarts: 2 });

    crash(fake.consumers[0]);
    assert.equal(probes.liveness().ok, true);
    crash(fake.consumers[0]);
    assert.deepEqual(probes.liveness(), {
      ok: false,
      consumers: [{ groupId: "g", topic: "orders", stage: 0, state: "restarting" }],
    });
    join(fake.consumers[0]);
    assert.equal(probes.liveness().ok, true);
    await kafka.disconnect();
  });

  it("defaults maxConsecutiveRestarts to PROBE_MAX_CONSECUTIVE_RESTARTS", async (t) => {
    mockTimeouts(t);
    const { fake, kafka } = service();
    await kafka.consume({ groupId: "g", topic: "orders", handler: async () => {} });
    for (let i = 0; i < PROBE_MAX_CONSECUTIVE_RESTARTS; i++) crash(fake.consumers[0]);
    assert.equal(kafka.probes().liveness().ok, false);
    await kafka.disconnect();
  });

  it("rejects an invalid maxConsecutiveRestarts", () => {
    const { kafka } = service();
    for (const bad of [0, -1, 1.5, Number.NaN]) {
      assert.throws(() => kafka.probes({ maxConsecutiveRestarts: bad }), /maxConsecutiveRestarts/);
    }
  });
});

describe("KafkaService.probes() handler", () => {
  it("sends 503 with JSON and no broker addresses when not ready", async () => {
    const fake = makeFakeKafka();
    const kafka = new KafkaService({
      clientId: "svc",
      kafka: fake.kafka,
      brokers: ["secret-host.internal:9092"],
      logger: recordingLogger(),
    });
    await kafka.consume({ groupId: "g", topic: "orders", handler: async () => {} });
    const server = await serve(kafka.probes().handler("readiness"));
    try {
      const res = await server.get();
      assert.equal(res.status, 503);
      assert.match(String(res.type), /application\/json/);
      assert.deepEqual(JSON.parse(res.body), {
        ok: false,
        consumers: [{ groupId: "g", topic: "orders", stage: 0, state: "starting" }],
      });
      assert.ok(!res.body.includes("secret-host"));
    } finally {
      await server.close();
    }
  });

  it("sends 200 when ready and for liveness", async () => {
    const { kafka } = service();
    const probes = kafka.probes();
    for (const kind of ["readiness", "liveness"] as const) {
      const server = await serve(probes.handler(kind));
      try {
        const res = await server.get();
        assert.equal(res.status, 200);
        assert.deepEqual(JSON.parse(res.body), { ok: true, consumers: [] });
      } finally {
        await server.close();
      }
    }
  });

  it("sends 503 if readiness throws", async () => {
    const { kafka } = service();
    (kafka as unknown as { getClusterHealth: () => Promise<never> }).getClusterHealth = () =>
      Promise.reject(new Error("unexpected"));
    const server = await serve(kafka.probes().handler("readiness"));
    try {
      const res = await server.get();
      assert.equal(res.status, 503);
      assert.deepEqual(JSON.parse(res.body), { ok: false, consumers: [] });
    } finally {
      await server.close();
    }
  });
});
