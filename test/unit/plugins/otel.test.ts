import { after, before, beforeEach, describe, it } from "node:test";
import assert from "node:assert/strict";
import { context, propagation, SpanKind, SpanStatusCode } from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { W3CTraceContextPropagator } from "@opentelemetry/core";
import { BasicTracerProvider, InMemorySpanExporter, SimpleSpanProcessor } from "@opentelemetry/sdk-trace-base";
import { otel } from "../../../src/plugins/otel.js";
import type { DeliveryEvent } from "../../../src/plugins/types.js";

const TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736";
const UPSTREAM_SPAN_ID = "00f067aa0ba902b7";
const traceparent = (traceId: string, spanId: string) => `00-${traceId}-${spanId}-01`;

const exporter = new InMemorySpanExporter();
const tracerProvider = new BasicTracerProvider({ spanProcessors: [new SimpleSpanProcessor(exporter)] });

const delivery = (headers: Record<string, string> = {}): DeliveryEvent => ({
  groupId: "billing",
  topic: "orders",
  partition: 2,
  offset: "41",
  stage: 0,
  headers,
});

const spans = (name: string) => exporter.getFinishedSpans().filter((s) => s.name === name);
const only = (name: string) => {
  const found = spans(name);
  assert.equal(found.length, 1, `one '${name}' span`);
  return found[0];
};
/** "00-<trace>-<span>-01" -> [trace, span] */
const parse = (header: string | undefined) => {
  const parts = header?.split("-") ?? [];
  return { traceId: parts[1], spanId: parts[2] };
};

describe("otel()", () => {
  before(() => {
    context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
    propagation.setGlobalPropagator(new W3CTraceContextPropagator());
  });
  after(() => {
    context.disable();
    propagation.disable();
  });
  beforeEach(() => {
    exporter.reset();
  });

  it("starts the consumer span as a child of the incoming traceparent", async () => {
    const plugin = otel({ tracerProvider });
    assert.equal(plugin.name, "otel");
    let ranInside = false;
    await plugin.wrapDelivery?.(delivery({ traceparent: traceparent(TRACE_ID, UPSTREAM_SPAN_ID) }), async () => {
      ranInside = true;
    });
    assert.ok(ranInside);

    const span = only("orders process");
    assert.equal(span.kind, SpanKind.CONSUMER);
    assert.equal(span.spanContext().traceId, TRACE_ID);
    assert.equal(span.parentSpanContext?.spanId, UPSTREAM_SPAN_ID);
    assert.equal(span.instrumentationScope.name, "kafka-kit-js");
    assert.deepEqual(span.attributes, {
      "messaging.system": "kafka",
      "messaging.operation.type": "process",
      "messaging.destination.name": "orders",
      "messaging.destination.partition.id": "2",
      "messaging.consumer.group.name": "billing",
      "messaging.kafka.offset": 41,
      "kafka_kit.stage": 0,
    });
  });

  it("injects a traceparent that is a child of the consumer span into a forward sent inside the delivery", async () => {
    const plugin = otel({ tracerProvider });
    const forwarded: Record<string, string>[] = [{ traceparent: traceparent(TRACE_ID, UPSTREAM_SPAN_ID) }, {}];
    await plugin.wrapDelivery?.(delivery({ traceparent: traceparent(TRACE_ID, UPSTREAM_SPAN_ID) }), async () => {
      // What forwardFailedMessage does inside wrapDelivery: send the copied headers to the DLQ.
      const done = plugin.onSend?.({ kind: "dlq", topic: "orders.dlq", headers: forwarded });
      done?.({ durationMs: 3 });
    });

    const consumer = only("orders process");
    const producer = only("orders.dlq publish");
    assert.equal(producer.kind, SpanKind.PRODUCER);
    assert.equal(producer.parentSpanContext?.spanId, consumer.spanContext().spanId);
    assert.equal(producer.attributes["kafka_kit.forward"], "dlq");
    assert.equal(producer.attributes["messaging.batch.message_count"], 2);
    for (const headers of forwarded) {
      assert.deepEqual(parse(headers.traceparent), { traceId: TRACE_ID, spanId: producer.spanContext().spanId });
    }
  });

  it("starts a root producer span for a publish outside any delivery and marks a failed send", () => {
    const plugin = otel({ tracerProvider, tracerName: "orders-service" });
    const headers: Record<string, string>[] = [{}];
    plugin.onSend?.({ kind: "publish", topic: "orders", headers })?.({
      durationMs: 1,
      error: new Error("broker down"),
    });

    const span = only("orders publish");
    assert.equal(span.parentSpanContext, undefined);
    assert.equal(span.instrumentationScope.name, "orders-service");
    assert.equal(span.attributes["kafka_kit.forward"], undefined);
    assert.equal(span.status.code, SpanStatusCode.ERROR);
    assert.equal(span.events[0]?.name, "exception");
    assert.equal(parse(headers[0]?.traceparent).traceId, span.spanContext().traceId);
  });

  it("marks the consumer span as failed and rethrows the delivery error", async () => {
    const plugin = otel({ tracerProvider });
    const failure = new Error("handler failed");
    await assert.rejects(
      plugin.wrapDelivery?.(delivery(), () => Promise.reject(failure)) ?? Promise.resolve(),
      (err) => err === failure
    );
    const span = only("orders process");
    assert.equal(span.status.code, SpanStatusCode.ERROR);
    assert.equal(span.status.message, "Error: handler failed");
    assert.equal(span.parentSpanContext, undefined, "no traceparent: a new trace");
  });

  it("records a non-Error rejection as a string", async () => {
    const plugin = otel({ tracerProvider });
    // eslint-disable-next-line @typescript-eslint/prefer-promise-reject-errors -- the case under test: a non-Error rejection
    const rejectWithString = () => Promise.reject("nope");
    await assert.rejects(plugin.wrapDelivery?.(delivery(), rejectWithString) ?? Promise.resolve());
    assert.equal(only("orders process").status.message, "nope");
  });

  it("sets the outcome attribute when the result arrives inside the delivery", async () => {
    const plugin = otel({ tracerProvider });
    const event = delivery();
    await plugin.wrapDelivery?.(event, async () => {
      plugin.onDeliveryResult?.({ ...event, outcome: "retried", attempts: 3, durationMs: 9 });
    });
    plugin.onDeliveryResult?.({ ...event, outcome: "processed", attempts: 1, durationMs: 1 }); // after the span ended: ignored
    assert.equal(only("orders process").attributes["kafka_kit.outcome"], "retried");
  });
});
