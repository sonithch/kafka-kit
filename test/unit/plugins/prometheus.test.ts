import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { Counter, Registry } from "prom-client";
import { prometheus } from "../../../src/plugins/prometheus.js";
import type { DeliveryResult } from "../../../src/plugins/types.js";

const result = (overrides: Partial<DeliveryResult>): DeliveryResult => ({
  groupId: "billing",
  topic: "orders",
  partition: 0,
  offset: "1",
  stage: 0,
  headers: {},
  outcome: "processed",
  attempts: 1,
  durationMs: 250,
  ...overrides,
});

async function value(registry: Registry, name: string, labels: Record<string, string>): Promise<number | undefined> {
  const metric = registry.getSingleMetric(name);
  assert.ok(metric, `${name} is registered`);
  const { values } = await metric.get();
  const match = values.find((v) =>
    Object.entries(labels).every(([k, want]) => String((v.labels as Record<string, unknown>)[k]) === want)
  );
  return match?.value;
}

describe("prometheus()", () => {
  it("counts published messages and observes the publish duration on success", async () => {
    const registry = new Registry();
    const plugin = prometheus({ registry });
    assert.equal(plugin.name, "prometheus");
    plugin.onSend?.({ kind: "publish", topic: "orders", headers: [{}, {}] })?.({ durationMs: 500 });
    plugin.onSend?.({ kind: "dlq", topic: "orders.dlq", headers: [{}] })?.({ durationMs: 100 });
    plugin.onSend?.({ kind: "publish", topic: "orders", headers: [{}] })?.({ durationMs: 1, error: new Error("x") });

    assert.equal(await value(registry, "kafka_kit_messages_published_total", { topic: "orders", kind: "publish" }), 2);
    assert.equal(await value(registry, "kafka_kit_messages_published_total", { topic: "orders.dlq", kind: "dlq" }), 1);
    assert.equal(
      await value(registry, "kafka_kit_publish_duration_seconds", { topic: "orders", le: "+Inf" }),
      1,
      "a failed send is not observed"
    );
    const text = await registry.metrics();
    assert.match(text, /kafka_kit_publish_duration_seconds_sum\{topic="orders"\} 0\.5/);
  });

  it("counts deliveries by outcome, plus retries and DLQ forwards", async () => {
    const registry = new Registry();
    const plugin = prometheus({ registry });
    plugin.onDeliveryResult?.(result({}));
    plugin.onDeliveryResult?.(result({ outcome: "retried", stage: 1, topic: "orders.retry.1" }));
    plugin.onDeliveryResult?.(result({ outcome: "dlq" }));
    plugin.onDeliveryResult?.(result({ outcome: "dlq" }));

    const consumed = "kafka_kit_messages_consumed_total";
    assert.equal(await value(registry, consumed, { topic: "orders", group: "billing", outcome: "processed" }), 1);
    assert.equal(await value(registry, consumed, { topic: "orders", group: "billing", outcome: "dlq" }), 2);
    assert.equal(
      await value(registry, "kafka_kit_retries_total", { topic: "orders.retry.1", group: "billing", stage: "1" }),
      1
    );
    assert.equal(await value(registry, "kafka_kit_dlq_messages_total", { topic: "orders", group: "billing" }), 2);
    assert.match(
      await registry.metrics(),
      /kafka_kit_delivery_duration_seconds_sum\{topic="orders",group="billing",outcome="processed"\} 0\.25/
    );
  });

  it("counts consumer restarts per group", async () => {
    const registry = new Registry();
    const plugin = prometheus({ registry });
    const event = { groupId: "billing", topic: "orders", stage: 0, restarts: 1 };
    plugin.onConsumerEvent?.({ ...event, type: "crashed" });
    plugin.onConsumerEvent?.({ ...event, type: "restarting" });
    plugin.onConsumerEvent?.({ ...event, type: "joined" });
    assert.equal(await value(registry, "kafka_kit_consumer_restarts_total", { group: "billing" }), 1);
  });

  it("uses the prefix and reuses metrics already in the registry", async () => {
    const registry = new Registry();
    const first = prometheus({ registry, prefix: "app_" });
    const second = prometheus({ registry, prefix: "app_" });
    first.onDeliveryResult?.(result({}));
    second.onDeliveryResult?.(result({}));
    assert.equal(
      await value(registry, "app_messages_consumed_total", { topic: "orders", group: "billing", outcome: "processed" }),
      2
    );
  });

  it("accepts any registry with registerMetric and getSingleMetric (e.g. @prometheus-io/client)", () => {
    const stored = new Map<string, unknown>();
    const registry = {
      registerMetric: (m: { name: string }) => stored.set(m.name, m),
      getSingleMetric: (name: string) => stored.get(name),
    };
    prometheus({ registry });
    assert.equal(stored.size, 7);
    assert.ok(stored.get("kafka_kit_messages_published_total") instanceof Counter);
  });

  it("throws, naming the metric, when a metric of another type holds the name", () => {
    const registry = new Registry();
    new Counter({ name: "a_publish_duration_seconds", help: "not a histogram", registers: [registry] });
    assert.throws(() => prometheus({ registry, prefix: "a_" }), /a_publish_duration_seconds/);
  });
});
