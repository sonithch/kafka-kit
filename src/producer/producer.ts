import { type Kafka, type Producer as KafkaJSProducer, type Message, Partitioners } from "kafkajs";
import { CompressionTypes } from "./compression.js";
import { PRODUCER_MAX_IN_FLIGHT_REQUESTS } from "../shared/defaults.js";
import { createLogger, type Logger } from "../shared/logger.js";
import type { ProducerOptions, PublishMessage, PublishOptions } from "./types.js";
import { hasNonBlankOption } from "../shared/validate.js";
import { KafkaConnectionError } from "../client/errors.js";
import { serializeValue } from "./serialize.js";

const defaultLogger = createLogger("kafka-kit-producer");

/** Idempotent kafkajs producer (uncompressed by default) with lazy, memoized connect. */
export class Producer {
  private rawProducer: KafkaJSProducer;
  private connectPromise: Promise<void> | null = null;
  private readonly logger: Logger;
  private readonly defaultCompression: CompressionTypes;
  /** Only used to name the brokers in connection errors. */
  private readonly brokers: readonly string[] | undefined;

  constructor(kafka: Kafka, options?: ProducerOptions) {
    this.logger = options?.logger ?? defaultLogger;
    this.defaultCompression = options?.defaultCompression ?? CompressionTypes.None;
    this.brokers = options?.brokers;
    this.rawProducer = kafka.producer({
      idempotent: true,
      maxInFlightRequests: PRODUCER_MAX_IN_FLIGHT_REQUESTS,
      allowAutoTopicCreation: false,
      createPartitioner: Partitioners.DefaultPartitioner,
    });
  }

  /**
   * Connect once; concurrent callers share the same in-flight connect. A
   * failed connect is retried on the next call.
   *
   * @throws {KafkaConnectionError} If the connect fails; names the brokers.
   */
  async connect(): Promise<void> {
    this.connectPromise ??= this.rawProducer.connect().catch((err: unknown) => {
      this.connectPromise = null;
      throw new KafkaConnectionError("producer", this.brokers, err);
    });
    return this.connectPromise;
  }

  /**
   * Publish a batch of messages to a topic, connecting first if needed.
   *
   * @throws {Error} If `topic` is empty or `messages` is empty/not an array.
   * @throws {KafkaConnectionError} If connecting fails; logged first, like a send error.
   * @throws Rethrows the underlying kafkajs send error after logging it (e.g.
   *   KafkaJSNotImplemented if `defaultCompression` names an unregistered codec).
   *   Logs name the topic and batch size, never the payload.
   */
  async publish(options: PublishOptions): Promise<void> {
    if (!hasNonBlankOption(options, "topic")) {
      throw new Error("kafka-kit: publish() options must include a non-empty 'topic'");
    }
    if (!Array.isArray(options.messages) || options.messages.length === 0) {
      throw new Error("kafka-kit: publish() options must include a non-empty 'messages' array");
    }

    const kafkaMessages = options.messages.map(toKafkaMessage);

    try {
      await this.connect();
      await this.rawProducer.send({
        topic: options.topic,
        messages: kafkaMessages,
        compression: this.defaultCompression,
      });
    } catch (error) {
      this.logger.error("Failed to publish message batch to Kafka", {
        topic: options.topic,
        batchSize: options.messages.length,
        error: String(error),
      });
      throw error;
    }
  }

  /** Disconnect if connected; a no-op otherwise. Logs (never throws) if the underlying disconnect fails. */
  async disconnect(): Promise<void> {
    if (!this.connectPromise) return;
    try {
      await this.connectPromise;
      await this.rawProducer.disconnect();
      this.logger.info("Kafka Producer disconnected");
    } catch (err) {
      this.logger.warn("Error while disconnecting Kafka producer", { error: String(err) });
    } finally {
      this.connectPromise = null;
    }
  }
}

function toKafkaMessage(m: PublishMessage): Message {
  const message: Message = { value: serializeValue(m.value) };
  if (m.key !== undefined) message.key = m.key;
  if (m.headers !== undefined) message.headers = m.headers;
  return message;
}
