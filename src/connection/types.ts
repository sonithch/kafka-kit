import type { CompressionTypes, KafkaConfig } from "kafkajs";

/** What the target cluster allows. The core enforces these. */
export interface Capabilities {
  /**
   * The admin API can create topics. When false, ensureTopics() and consume()
   * only check that topics exist and throw MissingTopicsError. Default true.
   */
  canCreateTopics: boolean;
  /** Codecs the cluster accepts. A `defaultCompression` outside this list throws at construction. Default: all five. */
  codecs: readonly CompressionTypes[];
  /** The cluster supports the idempotent producer. When false, `idempotent: true` throws at construction. Default true. */
  idempotence: boolean;
}

/** kafkajs client timeouts. Unset keys keep the kafkajs default. */
export interface ClientTuning {
  /** Time to open a broker connection, in ms. kafkajs default 1000. */
  connectionTimeout?: number | undefined;
  /** Time for SASL authentication, in ms. kafkajs default 10000. */
  authenticationTimeout?: number | undefined;
  /** Time for one broker request, in ms. kafkajs default 30000. */
  requestTimeout?: number | undefined;
  /** Time before the SASL session expires at which kafkajs re-authenticates, in ms. kafkajs default 10000. */
  reauthenticationThreshold?: number | undefined;
}

/** Settings for the shared producer. */
export interface ProducerTuning {
  /** Max age of cached topic metadata, in ms. kafkajs default 300000. */
  metadataMaxAge?: number | undefined;
  /** Idempotent producer. Default true. */
  idempotent?: boolean | undefined;
  /** Max unacknowledged requests per broker. Default 5 if idempotent, else 1 (keeps per-key order without idempotence). */
  maxInFlightRequests?: number | undefined;
}

/** Settings for each kafkajs consumer. Unset keys keep the kafka-kit or kafkajs default. */
export interface ConsumerTuning {
  /** Max age of cached topic metadata, in ms. kafkajs default 300000. */
  metadataMaxAge?: number | undefined;
  /** Group session timeout, in ms. `ConsumerOptions.sessionTimeout` wins. Default 30000. */
  sessionTimeout?: number | undefined;
  /** Time the group waits for members to rejoin during a rebalance, in ms. kafkajs default 60000. */
  rebalanceTimeout?: number | undefined;
  /** Interval between heartbeats, in ms. kafkajs default 3000. */
  heartbeatInterval?: number | undefined;
  /** Max bytes per fetch response. kafkajs default 10485760. */
  maxBytes?: number | undefined;
  /** Max bytes per partition per fetch. kafkajs default 1048576. */
  maxBytesPerPartition?: number | undefined;
  /** Max time the broker waits to fill a fetch, in ms. kafkajs default 5000. */
  maxWaitTimeInMs?: number | undefined;
}

/**
 * A ready-made connection setup for `KafkaServiceOptions.preset`. Built-in
 * presets (kafka-kit-js/presets) return one; you can also write your own.
 * Explicit KafkaServiceOptions fields override the preset.
 */
export interface Preset {
  /** Used in logs and errors, e.g. "azureEventHubs". */
  readonly name: string;
  /** Broker `host:port` list. */
  brokers?: string[] | undefined;
  /** TLS settings. */
  ssl?: KafkaConfig["ssl"] | undefined;
  /** SASL auth. */
  sasl?: KafkaConfig["sasl"] | undefined;
  /** Appended to clientId, e.g. ",ws_az=us-east-1a". Must start with ",". */
  clientIdSuffix?: string | undefined;
  /** kafkajs client timeouts. */
  client?: ClientTuning | undefined;
  /** Shared producer settings. */
  producer?: ProducerTuning | undefined;
  /** Consumer settings. */
  consumer?: ConsumerTuning | undefined;
  /** Compression for every publish(). Must be in `capabilities.codecs`. */
  defaultCompression?: CompressionTypes | undefined;
  /**
   * Partitions and replication factor (-1 = the broker default) for new
   * topics. Used when a TopicConfig and the KAFKA_* env vars leave a value unset.
   */
  topicDefaults?: { partitions?: number | undefined; replicationFactor?: number | undefined } | undefined;
  /** What the cluster allows. Unset keys use the defaults in {@link Capabilities}. */
  capabilities?: { [K in keyof Capabilities]?: Capabilities[K] | undefined } | undefined;
  /** Logged once at warn by KafkaService (port mismatch, cert expiring). Must never contain secrets. */
  warnings?: readonly string[] | undefined;
}
