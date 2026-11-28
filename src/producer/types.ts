import type { CompressionTypes } from "kafkajs";
import type { Logger } from "../shared/logger.js";

/** One message for publish(). */
export interface PublishMessage {
  /** Partitioning key. Strings are UTF-8 encoded; Buffers are sent as-is. Default: none (round-robin). */
  key?: string | Buffer | null | undefined;
  /** JSON-encoded (strings included); null/undefined = tombstone; Buffers are sent as-is. */
  value: unknown;
  /** Kafka record headers. Default: none. */
  headers?: Record<string, string> | undefined;
}

/** Arguments of publish(). */
export interface PublishOptions {
  /** Destination topic; must exist (auto-creation is off). */
  topic: string;
  /** Non-empty batch, sent in one request. */
  messages: PublishMessage[];
}

export interface ProducerOptions {
  /** Default: a JSON-lines logger named `kafka-kit-producer`. */
  logger?: Logger | undefined;
  /**
   * Compression for every publish(). Default `CompressionTypes.None`. Snappy
   * is registered and can be chosen with `CompressionTypes.Snappy`; GZIP is
   * built in; other codecs can be added via registerCompressionCodec.
   */
  defaultCompression?: CompressionTypes | undefined;
  /** The broker list, only used to name the brokers in connection errors. */
  brokers?: readonly string[] | undefined;
}
