import { describe, it } from "node:test";
import assert from "node:assert/strict";
import type { Admin } from "kafkajs";
import { AdminClient } from "../../../src/admin/admin-client.js";
import { DEFAULT_HEALTH_CHECK_TIMEOUT_MS } from "../../../src/shared/defaults.js";
import { makeFakeKafka, makeFakeRawAdmin } from "../../helpers/fake-kafka.js";
import { KafkaService } from "../../../src/index.js";
import { recordingLogger, within } from "../../helpers/logger.js";

const never = () => new Promise<never>(() => {});

describe("AdminClient.getClusterHealth timeout", () => {
  it("reports unhealthy instead of hanging when the broker never answers", async () => {
    let calls = 0;
    const raw = makeFakeRawAdmin({
      describeCluster: () => {
        calls++;
        return never();
      },
    });
    const logger = recordingLogger();
    const admin = new AdminClient(raw as unknown as Admin, {
      logger,
      healthCheckTtlMs: 60_000,
      healthCheckTimeoutMs: 20,
    });

    assert.deepEqual(await within(admin.getClusterHealth(), 500), { isHealthy: false, brokers: 0 });
    assert.ok(
      logger.entries.some((e) => e.level === "warn" && String(e.context?.error).includes("timed out after 20ms"))
    );

    // A timed-out result is not cached: the next probe asks the broker again.
    await within(admin.getClusterHealth(), 500);
    assert.equal(calls, 2);
  });

  it("also times out a connect that never completes", async () => {
    const raw = makeFakeRawAdmin({ connect: never });
    const admin = new AdminClient(raw as unknown as Admin, {
      logger: recordingLogger(),
      healthCheckTtlMs: 60_000,
      healthCheckTimeoutMs: 20,
    });
    assert.deepEqual(await within(admin.getClusterHealth(), 500), { isHealthy: false, brokers: 0 });
  });

  it("defaults the timeout to DEFAULT_HEALTH_CHECK_TIMEOUT_MS", async () => {
    assert.equal(DEFAULT_HEALTH_CHECK_TIMEOUT_MS, 800);
    const raw = makeFakeRawAdmin({ describeCluster: never });
    const admin = new AdminClient(raw as unknown as Admin, { logger: recordingLogger(), healthCheckTtlMs: 60_000 });
    const started = Date.now();
    assert.equal((await within(admin.getClusterHealth(), 2000)).isHealthy, false);
    assert.ok(Date.now() - started >= DEFAULT_HEALTH_CHECK_TIMEOUT_MS - 50);
  });
});

describe("KafkaService healthCheckTimeoutMs", () => {
  it("passes the option through to the health check", async () => {
    const fake = makeFakeKafka({ describeCluster: never });
    const service = new KafkaService({
      clientId: "svc",
      kafka: fake.kafka,
      healthCheckTimeoutMs: 20,
      logger: recordingLogger(),
    });
    assert.deepEqual(await within(service.getClusterHealth(), 500), { isHealthy: false, brokers: 0 });
  });
});
