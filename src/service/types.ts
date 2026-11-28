import type { CompressionTypes, Kafka, KafkaConfig } from "kafkajs";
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
