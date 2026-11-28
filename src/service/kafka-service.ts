import type { Kafka } from "kafkajs";
import { createLogger, type Logger } from "../shared/logger.js";
import { DEFAULT_HEALTH_CHECK_TIMEOUT_MS, DEFAULT_HEALTH_CHECK_TTL_MS } from "../shared/defaults.js";
import { hasNonBlankOption } from "../shared/validate.js";
import { getBrokerList } from "../client/brokers.js";
import { createKafkaClient } from "../client/create-client.js";
import { Producer } from "../producer/producer.js";
import type { PublishOptions } from "../producer/types.js";
import { Consumer } from "../consumer/consumer.js";
import type { ConsumeOptions } from "../consumer/types.js";
import { retryTopicName } from "../consumer/retry.js";
import { resolveDlqTopic } from "../consumer/dlq-topic.js";
import { AdminClient } from "../admin/admin-client.js";
import type { ClusterHealth, TopicConfig } from "../admin/types.js";
import { shutdownOnSignals } from "./shutdown.js";
import type { KafkaServiceOptions, ShutdownOptions } from "./types.js";

/** Unified Kafka client: one shared producer and admin per service; each consumer has its own connections. */
export class KafkaService {
  private readonly kafka: Kafka;
  private readonly producer: Producer;
  private readonly admin: AdminClient;
  private readonly consumers: Consumer[] = [];
  private readonly logger: Logger;
  /** Resolved broker list, used to name brokers in connection errors; undefined with a caller-supplied `kafka`. */
  private readonly brokers: readonly string[] | undefined;

  /** @throws {Error} If `clientId` is empty, or no valid brokers are configured. */
  constructor(options: KafkaServiceOptions) {
    if (!hasNonBlankOption(options, "clientId")) {
      throw new Error("KafkaService requires a non-empty 'clientId'");
    }

    this.logger = options.logger ?? createLogger("kafka-kit");
    this.brokers = options.kafka ? undefined : getBrokerList(options.brokers);
    this.kafka =
      options.kafka ??
      createKafkaClient(options.clientId, {
        brokers: [...(this.brokers ?? [])],
        logger: this.logger,
        ssl: options.ssl,
        sasl: options.sasl,
      });
    this.producer = new Producer(this.kafka, {
      logger: this.logger,
      defaultCompression: options.defaultCompression,
      brokers: this.brokers,
    });
    this.admin = new AdminClient(
      this.kafka.admin(),
      this.logger,
      options.healthCheckTtlMs ?? DEFAULT_HEALTH_CHECK_TTL_MS,
      options.healthCheckTimeoutMs ?? DEFAULT_HEALTH_CHECK_TIMEOUT_MS,
      this.brokers
    );
  }

  /** See {@link Producer.publish}. */
  async publish(options: PublishOptions): Promise<void> {
    return this.producer.publish(options);
  }

  /**
   * Start a new {@link Consumer} and register it for {@link disconnect}.
   * Creates its retry topics and DLQ first if missing (the main topic is
   * yours to create, since its partition count matters). The consumer is
   * only registered once `start()` succeeds; a failed start is logged and
   * rethrown without leaving an orphaned consumer behind.
   *
   * @throws {Error} If `handler` is not a function, or the options are invalid (see {@link Consumer}).
   * @throws Rethrows any error from topic creation or {@link Consumer.start}.
   */
  async consume<T>(options: ConsumeOptions<T>): Promise<Consumer> {
    // Checked before creating topics, so a bad call never touches the broker.
    if (typeof options.handler !== "function") {
      throw new Error("consume() requires a valid handler function");
    }
    const consumer = new Consumer(this.kafka, options, this.producer, this.logger, this.brokers);
    const dlqTopic = resolveDlqTopic(options);

    try {
      const ownTopics = [
        ...(options.retry?.topicDelaysMs ?? []).map((_, i) => retryTopicName(options.topic, i + 1)),
        ...(dlqTopic ? [dlqTopic] : []),
      ];
      if (ownTopics.length > 0) await this.admin.ensureTopics(ownTopics);
      await consumer.start(options.handler);
    } catch (err) {
      this.logger.error("Failed to start Kafka consumer", {
        topic: options.topic,
        groupId: options.groupId,
        error: String(err),
      });
      throw err;
    }

    this.consumers.push(consumer);
    return consumer;
  }

  /** See {@link AdminClient.ensureTopics}. */
  async ensureTopics(topics: (string | TopicConfig)[]): Promise<void> {
    return this.admin.ensureTopics(topics);
  }

  /** See {@link AdminClient.getClusterHealth}. Cached for `healthCheckTtlMs`; never throws. */
  async getClusterHealth(): Promise<ClusterHealth> {
    return this.admin.getClusterHealth();
  }

  /**
   * Stop every registered consumer, then disconnect the producer and admin.
   * Consumers go first so in-flight DLQ/retry forwards can still use the
   * producer. Uses allSettled so one failure doesn't stop the rest from being
   * torn down; failures are logged, not thrown.
   */
  async disconnect(): Promise<void> {
    this.logger.info("Disconnecting KafkaService resources");
    const consumerResults = await Promise.allSettled(this.consumers.map((c) => c.stop()));
    const results = await Promise.allSettled([this.producer.disconnect(), this.admin.disconnect()]);

    for (const result of [...consumerResults, ...results]) {
      if (result.status === "rejected") {
        this.logger.warn("Error while disconnecting a Kafka resource", { error: String(result.reason) });
      }
    }
    this.consumers.length = 0;
  }

  /**
   * Disconnect cleanly on SIGTERM/SIGINT, then exit. See {@link shutdownOnSignals}.
   */
  shutdownOnSignals(options: ShutdownOptions = {}): () => void {
    return shutdownOnSignals(() => this.disconnect(), this.logger, options);
  }
}
