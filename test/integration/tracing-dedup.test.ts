// x-event-id, otel trace context and dedup across a real retry-topic hop.
import { describe, it, before, after } from "node:test";
import assert from "node:assert/strict";
import { context, propagation } from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { W3CTraceContextPropagator } from "@opentelemetry/core";
import { BasicTracerProvider, InMemorySpanExporter, SimpleSpanProcessor } from "@opentelemetry/sdk-trace-base";
import { KafkaService, memoryDedupStore, type DeliveryOutcome, type KafkaKitPlugin } from "../../src/index.js";
import { otel } from "../../src/plugins/otel.js";
import { BROKERS, collectors, header, namer, quiet, rawKafka, waitFor } from "./helpers.js";

const name = namer("trace");
const traceIds = (traceparent: string | undefined) => {
  const [, traceId, spanId] = traceparent?.split("-") ?? [];
  return { traceId, spanId };
};

describe("event ids, tracing and dedup against a real broker", { timeout: 120_000 }, () => {
  const exporter = new InMemorySpanExporter();
  const tracerProvider = new BasicTracerProvider({ spanProcessors: [new SimpleSpanProcessor(exporter)] });
  const outcomes: DeliveryOutcome[] = [];
  const recordOutcomes: KafkaKitPlugin = { name: "outcomes", onDeliveryResult: (r) => void outcomes.push(r.outcome) };
  let kafka: KafkaService;
  const raw = rawKafka(name("raw"));
  const readers = collectors(raw, name("g"));

  before(async () => {
    context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
    propagation.setGlobalPropagator(new W3CTraceContextPropagator());
    kafka = new KafkaService({
      clientId: name("svc"),
      brokers: BROKERS,
      logger: quiet,
      plugins: [otel({ tracerProvider }), recordOutcomes],
    });
    const health = await kafka.getClusterHealth();
    assert.ok(health.isHealthy, `broker not reachable at ${BROKERS.join(",")}`);
  });

  after(async () => {
    await readers.stopAll();
    await kafka.disconnect();
    context.disable();
    propagation.disable();
  });

  it("keeps x-event-id across a retry-topic hop and sends a traceparent that is a child of the consumer span", async () => {
    const topic = name("orders");
    const retry1 = `${topic}.retry.1`;
    await kafka.ensureTopics([{ topic, partitions: 1 }]);
    let calls = 0;
    let done = false;
    await kafka.consume({
      groupId: name("orders.g"),
      topic,
      fromBeginning: true,
      retry: { attempts: 1, topicDelaysMs: [500] },
      handler: async () => {
        if (++calls === 1) throw new Error("downstream 503");
        done = true;
      },
    });
    const [original, hop] = await Promise.all([readers.collect(topic), readers.collect(retry1)]);

    await kafka.publish({ topic, messages: [{ key: "o1", value: { id: "o1" } }] });
    await waitFor(() => done && original.length === 1 && hop.length === 1, 30_000, "retry-topic hop");

    const eventId = header(original[0], "x-event-id");
    assert.match(eventId ?? "", /^[0-9a-f-]{36}$/);
    assert.equal(header(hop[0], "x-event-id"), eventId);

    const sent = traceIds(header(original[0], "traceparent"));
    const forwarded = traceIds(header(hop[0], "traceparent"));
    assert.equal(forwarded.traceId, sent.traceId, "one trace across the hop");

    const spans = exporter.getFinishedSpans();
    const processSpan = spans.find((s) => s.name === `${topic} process`);
    const forwardSpan = spans.find((s) => s.name === `${retry1} publish`);
    assert.ok(processSpan && forwardSpan, `spans: ${spans.map((s) => s.name).join(", ")}`);
    assert.equal(processSpan.parentSpanContext?.spanId, sent.spanId, "consumer span is a child of the publish");
    assert.equal(forwardSpan.parentSpanContext?.spanId, processSpan.spanContext().spanId);
    assert.equal(forwarded.spanId, forwardSpan.spanContext().spanId, "the hop's traceparent is the forward span");
    const retrySpan = spans.find((s) => s.name === `${retry1} process`);
    assert.equal(retrySpan?.parentSpanContext?.spanId, forwarded.spanId);
  });

  it("skips a re-published duplicate with the same x-event-id", async () => {
    const topic = name("payments");
    await kafka.ensureTopics([{ topic, partitions: 1 }]);
    const handled: string[] = [];
    outcomes.length = 0;
    await kafka.consume<{ id: string }>({
      groupId: name("payments.g"),
      topic,
      fromBeginning: true,
      dedup: { store: memoryDedupStore() },
      handler: async (p) => void handled.push(p.id),
    });

    const headers = { "x-event-id": "evt-123" };
    await kafka.publish({ topic, messages: [{ key: "p1", value: { id: "first" }, headers }] });
    await kafka.publish({ topic, messages: [{ key: "p1", value: { id: "copy" }, headers }] });
    await kafka.publish({ topic, messages: [{ key: "p1", value: { id: "other" } }] });

    await waitFor(() => handled.includes("other"), 20_000, "messages after the duplicate");
    assert.deepEqual(handled, ["first", "other"]);
    assert.deepEqual(outcomes, ["processed", "duplicate", "processed"]);
  });
});
