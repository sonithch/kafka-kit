import { describe, it } from "node:test";
import assert from "node:assert/strict";
import type { KafkaMessage } from "kafkajs";
import type { Producer } from "../../../src/producer/producer.js";
import type { PublishOptions } from "../../../src/producer/types.js";
import { forwardFailedMessage, type ForwardParams } from "../../../src/consumer/forward.js";
import { recordingLogger } from "../../helpers/logger.js";

const silent = { info: () => {}, warn: () => {}, error: () => {} };

function fakeProducer(failures = 0) {
  const published: PublishOptions[] = [];
  let calls = 0;
  const producer = {
    publish: async (options: PublishOptions) => {
      calls++;
      if (calls <= failures) throw new Error("broker down");
      published.push(options);
    },
  } as unknown as Producer;
  return { producer, published, calls: () => calls };
}

function params(overrides: Partial<ForwardParams>): ForwardParams {
  return {
    producer: fakeProducer().producer,
    destination: "orders.dlq",
    sourceTopic: "orders",
    partition: 1,
    message: {
      key: null,
      value: Buffer.from("{}"),
      offset: "5",
      timestamp: "0",
      headers: {},
    } as unknown as KafkaMessage,
    error: new Error("bad"),
    logger: silent,
    ...overrides,
  };
}

describe("forwardFailedMessage", () => {
  it("adds origin and failure headers on top of the original ones", async () => {
    const { producer, published } = fakeProducer();
    const message = {
      key: Buffer.from("k"),
      value: Buffer.from("raw"),
      offset: "5",
      timestamp: "0",
      headers: { "x-request-id": Buffer.from("r1") },
    } as unknown as KafkaMessage;

    await forwardFailedMessage(params({ producer, message, headers: { "x-retry-count": "1" } }));

    const sent = published[0].messages[0];
    assert.equal(published[0].topic, "orders.dlq");
    assert.deepEqual(sent.value, Buffer.from("raw"));
    assert.deepEqual(sent.key, Buffer.from("k"));
    assert.ok(sent.headers);
    assert.equal(sent.headers["x-request-id"], "r1");
    assert.equal(sent.headers["x-origin-topic"], "orders");
    assert.equal(sent.headers["x-origin-partition"], "1");
    assert.equal(sent.headers["x-origin-offset"], "5");
    assert.equal(sent.headers["x-exception-message"], "Error: bad");
    assert.equal(sent.headers["x-retry-count"], "1");
    assert.ok(Number(sent.headers["x-failed-at"]) > 0);
  });

  it("keeps the first origin when forwarding from a retry topic", async () => {
    const { producer, published } = fakeProducer();
    const message = {
      key: null,
      value: Buffer.from("{}"),
      offset: "0",
      timestamp: "0",
      headers: { "x-origin-topic": "orders", "x-origin-partition": "3", "x-origin-offset": "99" },
    } as unknown as KafkaMessage;

    await forwardFailedMessage(params({ producer, message, sourceTopic: "orders.retry.1", partition: 0 }));

    const headers = published[0].messages[0].headers!;
    assert.equal(headers["x-origin-topic"], "orders");
    assert.equal(headers["x-origin-partition"], "3");
    assert.equal(headers["x-origin-offset"], "99");
  });

  it("retries a failed publish without jitter or a heartbeat, then succeeds", async () => {
    const { producer, published, calls } = fakeProducer(2);
    await forwardFailedMessage(params({ producer, retry: { maxAttempts: 3, baseDelayMs: 0, jitter: false } }));
    assert.equal(calls(), 3);
    assert.equal(published.length, 1);
  });

  it("throws instead of dropping the message once attempts run out", async () => {
    const { producer, calls } = fakeProducer(Infinity);
    await assert.rejects(
      () => forwardFailedMessage(params({ producer, retry: { maxAttempts: 2, baseDelayMs: 0 } })),
      /after 2 attempts; refusing to commit offset 5/
    );
    assert.equal(calls(), 2);
  });

  it("never logs the message payload, even when attempts run out", async () => {
    const { producer } = fakeProducer(Infinity);
    const logger = recordingLogger();
    const message = {
      key: null,
      value: Buffer.from('{"card":"4242-secret"}'),
      offset: "5",
      timestamp: "0",
      headers: {},
    } as unknown as KafkaMessage;
    await assert.rejects(() =>
      forwardFailedMessage(params({ producer, logger, message, retry: { maxAttempts: 1, baseDelayMs: 0 } }))
    );
    assert.doesNotMatch(JSON.stringify(logger.entries), /4242-secret/);
    const last = logger.entries.at(-1);
    assert.equal(last?.context?.valueBytes, 22);
  });

  it("logs the given reason, or the poison-pill one by default", async () => {
    const reasons: string[] = [];
    const logger = { ...silent, warn: (m: string) => reasons.push(m) };
    await forwardFailedMessage(params({ logger }));
    await forwardFailedMessage(params({ logger, reason: "custom reason" }));
    assert.deepEqual(reasons, ["Poison pill detected, forwarding to DLQ", "custom reason"]);
  });
});
