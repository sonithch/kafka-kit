/**
 * Entry point for `kafka-kit-js/metrics`: Prometheus metrics for kafka-kit
 * sends, deliveries and consumer restarts. Needs the optional peer
 * dependency `prom-client`.
 */

import { Counter, Histogram, register } from "prom-client";
import { DEFAULT_METRICS_PREFIX } from "../shared/defaults.js";
import type { KafkaKitPlugin } from "./types.js";

/**
 * The registry methods the plugin calls. A prom-client `Registry` fits, and
 * so does a registry of its successor `@prometheus-io/client`.
 */
export interface MetricsRegistry {
  /** `never`: each library types the metric as its own class; the registry only stores it and reads `get()`. */
  registerMetric(metric: never): void;
  getSingleMetric(name: string): unknown;
}

/** Options of {@link prometheus}. */
export interface PrometheusOptions {
  /** Registry the metrics are registered in. Default: prom-client's global `register`. */
  registry?: MetricsRegistry | undefined;
  /** Prefix of every metric name. Default "kafka_kit_". */
  prefix?: string | undefined;
}

const MS_PER_SECOND = 1000;

/**
 * Prometheus metrics plugin for `KafkaServiceOptions.plugins`. Metrics (with
 * the default prefix):
 * - `kafka_kit_messages_published_total{topic,kind}`: messages sent; kind is publish, retry or dlq.
 * - `kafka_kit_publish_duration_seconds{topic}`: histogram of successful sends.
 * - `kafka_kit_messages_consumed_total{topic,group,outcome}`: settled deliveries.
 * - `kafka_kit_delivery_duration_seconds{topic,group,outcome}`: histogram of deliveries, without the retry-topic wait.
 * - `kafka_kit_retries_total{topic,group,stage}`: messages moved to a retry topic, by the stage they failed in.
 * - `kafka_kit_dlq_messages_total{topic,group}`: messages forwarded to the DLQ.
 * - `kafka_kit_consumer_restarts_total{group}`: consumer restarts after a crash.
 *
 * `topic` on consumer metrics is the topic the message was read from (a
 * retry topic past stage 0). Calling it twice with the same registry and
 * prefix reuses the metrics.
 *
 * @throws {Error} If a metric name is already registered as another metric type.
 */
export function prometheus(options?: PrometheusOptions): KafkaKitPlugin {
  const registry = options?.registry ?? register;
  const prefix = options?.prefix ?? DEFAULT_METRICS_PREFIX;
  const counter = <L extends string>(name: string, help: string, labelNames: readonly L[]): Counter<L> =>
    metric(
      registry,
      Counter,
      prefix + name,
      () => new Counter({ name: prefix + name, help, labelNames, registers: [] })
    );
  const histogram = <L extends string>(name: string, help: string, labelNames: readonly L[]): Histogram<L> =>
    metric(
      registry,
      Histogram,
      prefix + name,
      () => new Histogram({ name: prefix + name, help, labelNames, registers: [] })
    );

  const published = counter("messages_published_total", "Messages sent by kafka-kit.", ["topic", "kind"]);
  const publishDuration = histogram("publish_duration_seconds", "Duration of successful sends.", ["topic"]);
  const consumed = counter("messages_consumed_total", "Settled deliveries.", ["topic", "group", "outcome"]);
  const deliveryDuration = histogram("delivery_duration_seconds", "Duration of deliveries.", [
    "topic",
    "group",
    "outcome",
  ]);
  const retries = counter("retries_total", "Messages moved to a retry topic.", ["topic", "group", "stage"]);
  const dlq = counter("dlq_messages_total", "Messages forwarded to the DLQ.", ["topic", "group"]);
  const restarts = counter("consumer_restarts_total", "Consumer restarts after a crash.", ["group"]);

  return {
    name: "prometheus",
    onSend: ({ kind, topic, headers }) => {
      const count = headers.length;
      return (result) => {
        if (result.error !== undefined) return;
        published.inc({ topic, kind }, count);
        publishDuration.observe({ topic }, result.durationMs / MS_PER_SECOND);
      };
    },
    onDeliveryResult: ({ topic, groupId: group, stage, outcome, durationMs }) => {
      consumed.inc({ topic, group, outcome });
      deliveryDuration.observe({ topic, group, outcome }, durationMs / MS_PER_SECOND);
      if (outcome === "retried") retries.inc({ topic, group, stage });
      if (outcome === "dlq") dlq.inc({ topic, group });
    },
    onConsumerEvent: ({ type, groupId: group }) => {
      if (type === "restarting") restarts.inc({ group });
    },
  };
}

/** The metric named `name` in `registry`, created and registered when missing. */
function metric<M extends Counter | Histogram>(
  registry: MetricsRegistry,
  type: abstract new (...args: never[]) => M,
  name: string,
  create: () => M
): M {
  const existing = registry.getSingleMetric(name);
  if (existing === undefined) {
    const created = create();
    // prom-client metrics fit both libraries' registries at runtime; only their declared types differ.
    registry.registerMetric(created as never);
    return created;
  }
  if (existing instanceof type) return existing;
  throw new Error(`kafka-kit: prometheus() metric '${name}' is already registered as another metric type`);
}
