import { describe, it } from "node:test";
import assert from "node:assert/strict";
import type { KafkaMessage } from "kafkajs";
import { Producer } from "../../../src/producer/producer.js";
import { forwardFailedMessage } from "../../../src/consumer/forward.js";
import { EVENT_ID_HEADER } from "../../../src/shared/headers.js";
import { KafkaService } from "../../../src/index.js";
import { makeFakeKafka } from "../../helpers/fake-kafka.js";

const UUID_V4 = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
const silent = { info: () => {}, warn: () => {}, error: () => {} };

interface SentBatch {
  topic: string;
  messages: { value: unknown; headers?: Record<string, string> }[];
}

function sentBatches(fake: ReturnType<typeof makeFakeKafka>): SentBatch[] {
  return fake.producer.sendCalls as SentBatch[];
}

function consumed(headers: Record<string, string>): KafkaMessage {
  return {
    key: null,
    value: Buffer.from("{}"),
    offset: "5",
    timestamp: "0",
    headers: Object.fromEntries(Object.entries(headers).map(([k, v]) => [k, Buffer.from(v)])),
  } as unknown as KafkaMessage;
}

describe("x-event-id on publish", () => {
  it("stamps a distinct UUID v4 on each message that lacks one, by default", async () => {
    const fake = makeFakeKafka();
    const producer = new Producer(fake.kafka);
    await producer.publish({ topic: "t", messages: [{ value: 1 }, { value: 2, headers: { a: "b" } }] });

    const [first, second] = sentBatches(fake)[0]?.messages ?? [];
    const firstId = first.headers?.[EVENT_ID_HEADER];
    const secondId = second.headers?.[EVENT_ID_HEADER];
    assert.match(firstId ?? "", UUID_V4);
    assert.match(secondId ?? "", UUID_V4);
    assert.notEqual(firstId, secondId);
    assert.deepEqual(second.headers, { a: "b", [EVENT_ID_HEADER]: secondId });
  });

  it("keeps an id the caller already set", async () => {
    const fake = makeFakeKafka();
    const producer = new Producer(fake.kafka);
    await producer.publish({ topic: "t", messages: [{ value: 1, headers: { [EVENT_ID_HEADER]: "mine" } }] });

    assert.deepEqual(sentBatches(fake)[0]?.messages[0]?.headers, { [EVENT_ID_HEADER]: "mine" });
  });

  it("never stamps with eventIds: false, and sends no headers when none were given", async () => {
    const fake = makeFakeKafka();
    const producer = new Producer(fake.kafka, { eventIds: false });
    await producer.publish({ topic: "t", messages: [{ value: 1 }, { value: 2, headers: { a: "b" } }] });

    const [first, second] = sentBatches(fake)[0]?.messages ?? [];
    assert.equal(first.headers, undefined);
    assert.deepEqual(second.headers, { a: "b" });
  });

  it("does not mutate the caller's header object", async () => {
    const fake = makeFakeKafka();
    const producer = new Producer(fake.kafka);
    const headers = { a: "b" };
    await producer.publish({ topic: "t", messages: [{ value: 1, headers }] });

    assert.deepEqual(headers, { a: "b" });
  });

  it("is on by default through KafkaService and off with eventIds: false", async () => {
    const on = makeFakeKafka();
    await new KafkaService({ clientId: "svc", kafka: on.kafka, logger: silent }).publish({
      topic: "t",
      messages: [{ value: 1 }],
    });
    assert.match(sentBatches(on)[0]?.messages[0]?.headers?.[EVENT_ID_HEADER] ?? "", UUID_V4);

    const off = makeFakeKafka();
    await new KafkaService({ clientId: "svc", kafka: off.kafka, logger: silent, eventIds: false }).publish({
      topic: "t",
      messages: [{ value: 1 }],
    });
    assert.equal(sentBatches(off)[0]?.messages[0]?.headers, undefined);
  });
});

describe("x-event-id across forwards", () => {
  function forward(producer: Producer, message: KafkaMessage, kind: "retry" | "dlq") {
    return forwardFailedMessage({
      producer,
      kind,
      destination: kind === "dlq" ? "orders.dlq" : "orders.retry.1",
      sourceTopic: "orders",
      partition: 0,
      message,
      error: new Error("bad"),
      logger: silent,
    });
  }

  it("keeps one id through publish, a retry hop and the DLQ", async () => {
    const fake = makeFakeKafka();
    const producer = new Producer(fake.kafka);
    await producer.publish({ topic: "orders", messages: [{ value: 1 }] });
    const id = sentBatches(fake)[0]?.messages[0]?.headers?.[EVENT_ID_HEADER] ?? "";
    assert.match(id, UUID_V4);

    await forward(producer, consumed(sentBatches(fake)[0]?.messages[0]?.headers ?? {}), "retry");
    const retried = sentBatches(fake)[1]?.messages[0]?.headers ?? {};
    assert.equal(retried[EVENT_ID_HEADER], id);

    await forward(producer, consumed(retried), "dlq");
    assert.equal(sentBatches(fake)[2]?.messages[0]?.headers?.[EVENT_ID_HEADER], id);
  });

  it("gives a message from a foreign producer an id at its first hop", async () => {
    const fake = makeFakeKafka();
    const producer = new Producer(fake.kafka);
    await forward(producer, consumed({ "x-request-id": "r1" }), "retry");

    const headers = sentBatches(fake)[0]?.messages[0]?.headers ?? {};
    assert.match(headers[EVENT_ID_HEADER] ?? "", UUID_V4);
    assert.equal(headers["x-request-id"], "r1");
  });

  it("does not stamp forwards with eventIds: false", async () => {
    const fake = makeFakeKafka();
    const producer = new Producer(fake.kafka, { eventIds: false });
    await forward(producer, consumed({}), "dlq");

    assert.equal(EVENT_ID_HEADER in (sentBatches(fake)[0]?.messages[0]?.headers ?? {}), false);
  });
});
