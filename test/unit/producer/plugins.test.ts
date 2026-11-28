import { describe, it } from "node:test";
import assert from "node:assert/strict";
import type { KafkaMessage } from "kafkajs";
import { Producer } from "../../../src/producer/producer.js";
import { forwardFailedMessage } from "../../../src/consumer/forward.js";
import { EVENT_ID_HEADER } from "../../../src/shared/headers.js";
import { KafkaConnectionError } from "../../../src/index.js";
import type { KafkaKitPlugin, SendEvent, SendResult } from "../../../src/plugins/types.js";
import { makeFakeKafka } from "../../helpers/fake-kafka.js";
import { recordingLogger } from "../../helpers/logger.js";

interface SentBatch {
  topic: string;
  messages: { value: unknown; headers?: Record<string, string> }[];
}

/** A plugin that records each send event and its result. */
function recorder(onSend?: (event: SendEvent) => void) {
  const events: SendEvent[] = [];
  const results: SendResult[] = [];
  const plugin: KafkaKitPlugin = {
    name: "recorder",
    onSend: (event) => {
      events.push(structuredClone(event));
      onSend?.(event);
      return (result) => {
        results.push(result);
      };
    },
  };
  return { plugin, events, results };
}

describe("Producer onSend hooks", () => {
  it("passes kind, topic and one header map per message, with the event id, before sending", async () => {
    const fake = makeFakeKafka();
    const rec = recorder();
    const producer = new Producer(fake.kafka, { plugins: [rec.plugin] });
    await producer.publish({ topic: "t", messages: [{ value: 1, headers: { a: "b" } }, { value: 2 }] });

    assert.equal(rec.events.length, 1);
    const event = rec.events[0];
    assert.equal(event.kind, "publish");
    assert.equal(event.topic, "t");
    assert.equal(event.headers.length, 2);
    assert.equal(event.headers[0]?.a, "b");
    const sent = (fake.producer.sendCalls as SentBatch[])[0]?.messages ?? [];
    assert.equal(event.headers[0]?.[EVENT_ID_HEADER], sent[0]?.headers?.[EVENT_ID_HEADER]);
    assert.equal(event.headers[1]?.[EVENT_ID_HEADER], sent[1]?.headers?.[EVENT_ID_HEADER]);
  });

  it("sends the headers a plugin adds, including on messages that had none", async () => {
    const fake = makeFakeKafka();
    const rec = recorder((event) => {
      for (const headers of event.headers) headers.traceparent = "00-trace-span-01";
    });
    const producer = new Producer(fake.kafka, { plugins: [rec.plugin], eventIds: false });
    await producer.publish({ topic: "t", messages: [{ value: 1 }, { value: 2, headers: { a: "b" } }] });

    const sent = (fake.producer.sendCalls as SentBatch[])[0]?.messages ?? [];
    assert.deepEqual(sent[0]?.headers, { traceparent: "00-trace-span-01" });
    assert.deepEqual(sent[1]?.headers, { a: "b", traceparent: "00-trace-span-01" });
  });

  it("sends a header map a plugin replaced in the array", async () => {
    const fake = makeFakeKafka();
    const rec = recorder((event) => {
      event.headers[0] = { replaced: "yes" };
    });
    const producer = new Producer(fake.kafka, { plugins: [rec.plugin], eventIds: false });
    await producer.publish({ topic: "t", messages: [{ value: 1, headers: { a: "b" } }] });

    assert.deepEqual((fake.producer.sendCalls as SentBatch[])[0]?.messages[0]?.headers, { replaced: "yes" });
  });

  it("reports the duration and no error after a successful send", async () => {
    const fake = makeFakeKafka();
    const rec = recorder();
    const producer = new Producer(fake.kafka, { plugins: [rec.plugin] });
    await producer.publish({ topic: "t", messages: [{ value: 1 }] });

    assert.equal(rec.results.length, 1);
    assert.ok((rec.results[0]?.durationMs ?? -1) >= 0);
    assert.equal("error" in (rec.results[0] ?? {}), false);
  });

  it("reports the send error, then rethrows it, without logging the payload", async () => {
    const fake = makeFakeKafka();
    fake.producer.failSend = true;
    const logger = recordingLogger();
    const rec = recorder();
    const producer = new Producer(fake.kafka, { plugins: [rec.plugin], logger });

    await assert.rejects(
      () => producer.publish({ topic: "t", messages: [{ value: { card: "4111-secret" } }] }),
      /producer send failed/
    );
    assert.equal(rec.results.length, 1);
    assert.match(String(rec.results[0]?.error), /producer send failed/);
    assert.ok((rec.results[0]?.durationMs ?? -1) >= 0);
    assert.equal(JSON.stringify(logger.entries).includes("4111-secret"), false);
  });

  it("reports a connect failure as a KafkaConnectionError", async () => {
    const fake = makeFakeKafka();
    fake.producer.failConnect = true;
    const rec = recorder();
    const producer = new Producer(fake.kafka, { plugins: [rec.plugin], logger: recordingLogger() });

    await assert.rejects(() => producer.publish({ topic: "t", messages: [{ value: 1 }] }), KafkaConnectionError);
    assert.ok(rec.results[0]?.error instanceof KafkaConnectionError);
  });

  it("does not call plugins when a value cannot be serialized", async () => {
    const fake = makeFakeKafka();
    const rec = recorder();
    const producer = new Producer(fake.kafka, { plugins: [rec.plugin] });
    const circular: Record<string, unknown> = {};
    circular.self = circular;

    await assert.rejects(() => producer.publish({ topic: "t", messages: [{ value: circular }] }));
    assert.equal(rec.events.length, 0);
    assert.equal(fake.producer.sendCalls.length, 0);
  });

  it("never fails a send when a plugin throws in onSend or in its result callback", async () => {
    const fake = makeFakeKafka();
    const logger = recordingLogger();
    const throwsBefore: KafkaKitPlugin = {
      name: "throws-before",
      onSend: () => {
        throw new Error("boom before");
      },
    };
    const throwsAfter: KafkaKitPlugin = {
      name: "throws-after",
      onSend: () => () => {
        throw new Error("boom after");
      },
    };
    const rec = recorder();
    const producer = new Producer(fake.kafka, { plugins: [throwsBefore, throwsAfter, rec.plugin], logger });

    await producer.publish({ topic: "t", messages: [{ value: 1 }] });

    assert.equal(fake.producer.sendCalls.length, 1);
    assert.equal(rec.results.length, 1);
    const failed = logger.entries.filter((e) => e.level === "error").map((e) => e.context?.plugin);
    assert.deepEqual(failed, ["throws-before", "throws-after"]);
  });

  it("tells plugins whether a forward is a retry hop or a DLQ record", async () => {
    const fake = makeFakeKafka();
    const rec = recorder();
    const producer = new Producer(fake.kafka, { plugins: [rec.plugin] });
    const message = {
      key: null,
      value: Buffer.from("{}"),
      offset: "5",
      timestamp: "0",
      headers: {},
    } as unknown as KafkaMessage;
    const silent = { info: () => {}, warn: () => {}, error: () => {} };
    const base = { producer, sourceTopic: "orders", partition: 0, message, error: new Error("bad"), logger: silent };

    await forwardFailedMessage({ ...base, kind: "retry", destination: "orders.retry.1" });
    await forwardFailedMessage({ ...base, kind: "dlq", destination: "orders.dlq" });

    assert.deepEqual(
      rec.events.map((e) => [e.kind, e.topic]),
      [
        ["retry", "orders.retry.1"],
        ["dlq", "orders.dlq"],
      ]
    );
  });
});
