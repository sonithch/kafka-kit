import { randomUUID } from "node:crypto";
import { type Kafka, type Producer as KafkaJSProducer, type Message, Partitioners } from "kafkajs";
import { CompressionTypes } from "./compression.js";
import { PRODUCER_MAX_IN_FLIGHT_REQUESTS, PRODUCER_MAX_IN_FLIGHT_REQUESTS_NON_IDEMPOTENT } from "../shared/defaults.js";
import type { KafkaKitPlugin, SendKind } from "../plugins/types.js";
import { emitSend } from "../plugins/run.js";
import { EVENT_ID_HEADER } from "../shared/headers.js";
import { createLogger, type Logger } from "../shared/logger.js";
import type { ProducerOptions, PublishMessage, PublishOptions } from "./types.js";
import { hasNonBlankOption, rejectRemovedOption } from "../shared/validate.js";
import { KafkaConnectionError } from "../client/errors.js";
import { serializeValue } from "./serialize.js";

const defaultLogger = createLogger("kafka-kit-producer");

/** kafkajs producer, idempotent and uncompressed by default, with lazy, memoized connect. */
export class Producer {
  private rawProducer: KafkaJSProducer;
  private connectPromise: Promise<void> | null = null;
  private readonly logger: Logger;
  private readonly defaultCompression: CompressionTypes;
  /** Only used to name the brokers in connection errors. */
  private readonly brokers: readonly string[] | undefined;
  /** Lifecycle hooks; `onSend` runs before every send. */
  readonly plugins: readonly KafkaKitPlugin[];
  /** Whether send() stamps `x-event-id` on messages that lack one. */
  readonly eventIds: boolean;

  /** Logs one warning when the producer is not idempotent, since retries can then write duplicates. */
  constructor(kafka: Kafka, options?: ProducerOptions) {
    this.logger = options?.logger ?? defaultLogger;
    this.defaultCompression = options?.defaultCompression ?? CompressionTypes.None;
    this.brokers = options?.brokers;
    this.plugins = options?.plugins ?? [];
    this.eventIds = options?.eventIds ?? true;

    const tuning = options?.tuning;
    const idempotent = tuning?.idempotent ?? true;
    const maxInFlightRequests =
      tuning?.maxInFlightRequests ??
      (idempotent ? PRODUCER_MAX_IN_FLIGHT_REQUESTS : PRODUCER_MAX_IN_FLIGHT_REQUESTS_NON_IDEMPOTENT);
    if (!idempotent) {
      this.logger.warn("Kafka producer is not idempotent: duplicates possible on retry; use dedup on consumers", {
        maxInFlightRequests,
      });
    }
    this.rawProducer = kafka.producer({
      ...(tuning?.metadataMaxAge === undefined ? {} : { metadataMaxAge: tuning.metadataMaxAge }),
      idempotent,
      maxInFlightRequests,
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
   * Each message gets an `x-event-id` header (UUID v4) unless it has one or
   * `eventIds` is false.
   *
   * @throws {Error} If `topic` is empty or `messages` is empty/not an array.
   * @throws {Error} If a JavaScript caller passes the per-call `compression`
   *   removed in 0.2.0 (set `defaultCompression` on the KafkaService instead).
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
    rejectRemovedOption(
      options,
      "compression",
      `publish() to topic '${options.topic}'`,
      "set 'defaultCompression' on the KafkaService (one codec per client)"
    );
    return this.send(options, "publish");
  }

  /**
   * Internal send path shared by publish() and retry/DLQ forwards. Stamps
   * event ids, runs the plugins' `onSend` hooks (which may add headers), sends,
   * and reports the result to the hooks. `options` must already be valid.
   *
   * @internal
   * @throws The same errors as publish(), after logging them.
   */
  async send(options: PublishOptions, kind: SendKind): Promise<void> {
    const values = options.messages.map((m) => serializeValue(m.value));
    const headers = options.messages.map((m) => this.headersFor(m));
    const event = { kind, topic: options.topic, headers };
    const done = emitSend(this.plugins, event, this.logger);
    const kafkaMessages = options.messages.map((m, i) => toKafkaMessage(m, values[i] ?? null, event.headers[i]));

    const startedAt = performance.now();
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
      done({ durationMs: performance.now() - startedAt, error });
      throw error;
    }
    done({ durationMs: performance.now() - startedAt });
  }

  /** A fresh, mutable copy of the message's headers, with an event id when enabled. */
  private headersFor(m: PublishMessage): Record<string, string> {
    const headers = { ...m.headers };
    if (this.eventIds && !(EVENT_ID_HEADER in headers)) headers[EVENT_ID_HEADER] = randomUUID();
    return headers;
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

/**
 * `headers` is the map after the plugins ran. It is sent when the caller gave
 * headers or the map is not empty, so a plain message stays header-free.
 */
function toKafkaMessage(
  m: PublishMessage,
  value: string | Buffer | null,
  headers: Record<string, string> | undefined
): Message {
  const message: Message = { value };
  if (m.key !== undefined) message.key = m.key;
  if (headers !== undefined && (m.headers !== undefined || Object.keys(headers).length > 0)) {
    message.headers = headers;
  }
  return message;
}
