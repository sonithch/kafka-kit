import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { KafkaService } from "../../../src/index.js";
import { Producer } from "../../../src/producer/producer.js";
import type { Preset } from "../../../src/connection/types.js";
import { makeFakeKafka } from "../../helpers/fake-kafka.js";
import { recordingLogger } from "../../helpers/logger.js";

const duplicateWarnings = (logger: ReturnType<typeof recordingLogger>) =>
  logger.entries.filter((e) => e.level === "warn" && e.message.includes("duplicates possible"));

describe("producer idempotence", () => {
  it("is idempotent with 5 in-flight requests by default, without a warning", () => {
    const fake = makeFakeKafka();
    const logger = recordingLogger();
    new KafkaService({ clientId: "svc", kafka: fake.kafka, logger });
    assert.equal(fake.producerOptions[0].idempotent, true);
    assert.equal(fake.producerOptions[0].maxInFlightRequests, 5);
    assert.ok(!("metadataMaxAge" in fake.producerOptions[0]));
    assert.equal(duplicateWarnings(logger).length, 0);
  });

  it("idempotent: false uses 1 in-flight request and warns once", () => {
    const fake = makeFakeKafka();
    const logger = recordingLogger();
    new KafkaService({ clientId: "svc", kafka: fake.kafka, logger, idempotent: false });
    assert.equal(fake.producerOptions[0].idempotent, false);
    assert.equal(fake.producerOptions[0].maxInFlightRequests, 1);
    const warnings = duplicateWarnings(logger);
    assert.equal(warnings.length, 1);
    assert.match(warnings[0].message, /use dedup/);
  });

  it("applies the preset producer tuning", () => {
    const fake = makeFakeKafka();
    const preset: Preset = { name: "ws", producer: { metadataMaxAge: 60_000, idempotent: false } };
    new KafkaService({ clientId: "svc", kafka: fake.kafka, logger: recordingLogger(), preset });
    assert.equal(fake.producerOptions[0].metadataMaxAge, 60_000);
    assert.equal(fake.producerOptions[0].idempotent, false);
    assert.equal(fake.producerOptions[0].allowAutoTopicCreation, false);
  });

  it("Producer used alone defaults to idempotent", () => {
    const fake = makeFakeKafka();
    new Producer(fake.kafka, { tuning: { idempotent: undefined } });
    assert.equal(fake.producerOptions[0].idempotent, true);
    assert.equal(fake.producerOptions[0].maxInFlightRequests, 5);
    new Producer(fake.kafka, { logger: recordingLogger(), tuning: { idempotent: false, maxInFlightRequests: 2 } });
    assert.equal(fake.producerOptions[1].maxInFlightRequests, 2);
  });
});
