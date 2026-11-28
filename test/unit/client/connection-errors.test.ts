import { describe, it } from "node:test";
import assert from "node:assert/strict";
import type { Admin } from "kafkajs";
import { KafkaConnectionError, KafkaService } from "../../../src/index.js";
import { AdminClient } from "../../../src/admin/admin-client.js";
import { Consumer } from "../../../src/consumer/consumer.js";
import { makeFakeKafka, makeFakeRawAdmin } from "../../helpers/fake-kafka.js";
import { recordingLogger } from "../../helpers/logger.js";

const BROKERS = ["kafka-1:9092", "kafka-2:9092"];

describe("KafkaConnectionError", () => {
  it("names the client and every broker, and keeps the cause", () => {
    const cause = new Error("ECONNREFUSED");
    const err = new KafkaConnectionError("admin", BROKERS, cause);
    assert.equal(err.name, "KafkaConnectionError");
    assert.equal(
      err.message,
      "kafka-kit: admin could not connect to brokers kafka-1:9092, kafka-2:9092: Error: ECONNREFUSED"
    );
    assert.equal(err.cause, cause);
    assert.equal(err.client, "admin");
  });

  it("says so when the brokers are unknown (a caller-supplied kafkajs client)", () => {
    const err = new KafkaConnectionError("producer", undefined, new Error("x"));
    assert.match(err.message, /producer could not connect to the brokers of the provided kafkajs client/);
    assert.equal(err.brokers, undefined);
  });
});

describe("initial connect failures name the brokers", () => {
  it("admin: ensureTopics() rejects with the broker list", async () => {
    const admin = new AdminClient(makeFakeRawAdmin({ failConnect: true }) as unknown as Admin, {
      logger: recordingLogger(),
      healthCheckTtlMs: 1000,
      healthCheckTimeoutMs: 100,
      brokers: BROKERS,
    });
    await assert.rejects(
      () => admin.ensureTopics(["t"]),
      /admin could not connect to brokers kafka-1:9092, kafka-2:9092/
    );
  });

  it("admin: the health-check warning names the brokers", async () => {
    const logger = recordingLogger();
    const admin = new AdminClient(makeFakeRawAdmin({ failConnect: true }) as unknown as Admin, {
      logger,
      healthCheckTtlMs: 1000,
      healthCheckTimeoutMs: 100,
      brokers: BROKERS,
    });
    assert.equal((await admin.getClusterHealth()).isHealthy, false);
    assert.match(String(logger.entries.find((e) => e.level === "warn")?.context?.error), /kafka-1:9092, kafka-2:9092/);
  });

  it("consumer: start() rejects with the group and broker list", async () => {
    const fake = makeFakeKafka();
    const consumer = new Consumer(
      fake.kafka,
      { groupId: "g", topic: "orders" },
      { logger: recordingLogger(), brokers: BROKERS }
    );
    fake.consumers[0].failConnect = true;
    const err = await consumer.start(async () => {}).catch((e: unknown) => e);
    assert.ok(err instanceof KafkaConnectionError);
    assert.match(err.message, /consumer group 'g' could not connect to brokers kafka-1:9092, kafka-2:9092/);
  });

  it("consumer: a subscribe failure is not reported as a connection error", async () => {
    const fake = makeFakeKafka();
    const consumer = new Consumer(
      fake.kafka,
      { groupId: "g", topic: "orders" },
      { logger: recordingLogger(), brokers: BROKERS }
    );
    fake.consumers[0].failSubscribe = true;
    const err = await consumer.start(async () => {}).catch((e: unknown) => e);
    assert.ok(!(err instanceof KafkaConnectionError));
  });

  it("KafkaService with its own kafkajs client reports that the brokers are unknown", async () => {
    const fake = makeFakeKafka();
    fake.producer.failConnect = true;
    const service = new KafkaService({ clientId: "svc", kafka: fake.kafka, logger: recordingLogger() });
    await assert.rejects(
      () => service.publish({ topic: "t", messages: [{ value: 1 }] }),
      /producer could not connect to the brokers of the provided kafkajs client/
    );
  });

  it("KafkaService hands its resolved broker list (not the credentials) to every client", () => {
    const service = new KafkaService({
      clientId: "svc",
      brokers: BROKERS,
      sasl: { mechanism: "plain", username: "svc-user", password: "hunter2" },
      logger: recordingLogger(),
    });
    // White-box: connecting a real kafkajs client here would need a broker.
    for (const part of ["producer", "admin"]) {
      const client: unknown = Reflect.get(service, part);
      assert.deepEqual(Reflect.get(client as object, "brokers"), BROKERS, part);
    }
    assert.deepEqual(Reflect.get(service, "brokers"), BROKERS);
  });
});
