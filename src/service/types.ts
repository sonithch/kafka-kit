import type { IncomingMessage, ServerResponse } from "node:http";
import type { CompressionTypes, Kafka, KafkaConfig } from "kafkajs";
import type { Preset } from "../connection/types.js";
import type { ConsumerStageState } from "../consumer/consumer.js";
import type { KafkaKitPlugin } from "../plugins/types.js";
import type { Logger } from "../shared/logger.js";

/** Options for `new KafkaService()`. Every optional prop also accepts an explicit `undefined`. */
export interface KafkaServiceOptions {
  /** kafkajs client id; required and non-blank. */
  clientId: string;
  /** Broker `host:port` list. Default: the comma-separated `KAFKA_BROKERS` env var; one of the two is required. */
  brokers?: string[] | undefined;
  /** Structured logger. Default: JSON lines on stdout, filtered by `LOG_LEVEL` (default `info`). */
  logger?: Logger | undefined;
  /**
   * Bring your own kafkajs client (e.g. for broker discovery or other kafkajs
   * settings). Replaces brokers/ssl/sasl; kafka-kit's retry and logging
   * defaults then don't apply.
   */
  kafka?: Kafka | undefined;
  /** How long getClusterHealth() caches a healthy result, in ms. Default 10000. */
  healthCheckTtlMs?: number | undefined;
  /**
   * How long getClusterHealth() waits for the broker, in ms, before it
   * reports `{ isHealthy: false }`. Default 800. Keep it below your probe's timeout.
   */
  healthCheckTimeoutMs?: number | undefined;
  /**
   * Compression for every publish(). Default `CompressionTypes.None`. Snappy
   * is registered, so `CompressionTypes.Snappy` works out of the box; GZIP is
   * built in; add others with registerCompressionCodec().
   */
  defaultCompression?: CompressionTypes | undefined;
  /** TLS settings, e.g. `true` for managed clusters (Confluent Cloud, MSK, Aiven). */
  ssl?: KafkaConfig["ssl"] | undefined;
  /** SASL auth, e.g. `{ mechanism: "plain", username, password }`. */
  sasl?: KafkaConfig["sasl"] | undefined;
  /**
   * Ready-made connection setup, e.g. `confluentCloud({ ... })` from
   * kafka-kit-js/presets. Explicit brokers/ssl/sasl/defaultCompression
   * override it. With `kafka`, only its capabilities, topic defaults and
   * producer/consumer tuning apply. Default: none.
   */
  preset?: Preset | undefined;
  /**
   * Idempotent producer. Default: `preset.producer.idempotent`, else true.
   * false allows duplicates on retry (pair it with `ConsumerOptions.dedup`).
   */
  idempotent?: boolean | undefined;
  /** Lifecycle hooks, e.g. otel() and prometheus(). The first plugin is the outermost. Default: none. */
  plugins?: readonly KafkaKitPlugin[] | undefined;
  /** Stamp an `x-event-id` header (UUID v4) on published messages that lack one. Default true. */
  eventIds?: boolean | undefined;
}

/** Options for KafkaService.probes(). */
export interface ProbeOptions {
  /** Liveness fails when a consumer restarts this many times in a row without rejoining its group. Default 5. */
  maxConsecutiveRestarts?: number | undefined;
}

/** Result of a readiness or liveness check. Holds no broker addresses or secrets. */
export interface ProbeResult {
  ok: boolean;
  /** One entry per consumer stage; `stage` is 0 for the main topic, N for `${topic}.retry.N`. */
  consumers: {
    groupId: string;
    topic: string;
    stage: number;
    state: ConsumerStageState;
  }[];
}

/** Kubernetes-style health checks returned by KafkaService.probes(). */
export interface Probes {
  /** Ok when every consumer stage has joined its group since its last (re)start and the cluster is healthy. */
  readiness(): Promise<ProbeResult>;
  /** Fails only when a consumer keeps crashing without rejoining. A broker outage never fails it. */
  liveness(): ProbeResult;
  /** A `node:http` request handler that sends 200 or 503 with the ProbeResult as JSON. */
  handler(kind: "readiness" | "liveness"): (req: IncomingMessage, res: ServerResponse) => void;
}

/** Options for KafkaService.shutdownOnSignals(). */
export interface ShutdownOptions {
  /** Signals to handle. Default ["SIGTERM", "SIGINT"]. */
  signals?: NodeJS.Signals[] | undefined;
  /** Max time to wait for disconnect() before exiting anyway, in ms. Default 10000. */
  timeoutMs?: number | undefined;
  /** Call process.exit() after shutdown. Default true. */
  exit?: boolean | undefined;
}
