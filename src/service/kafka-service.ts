import type { Kafka } from "kafkajs";
import { createLogger, type Logger } from "../shared/logger.js";
import { DEFAULT_HEALTH_CHECK_TIMEOUT_MS, DEFAULT_HEALTH_CHECK_TTL_MS } from "../shared/defaults.js";
import { hasNonBlankOption, rejectRemovedOption } from "../shared/validate.js";
import { createKafkaClient } from "../client/create-client.js";
import { resolveConfig, type ResolvedConfig } from "../connection/resolve.js";
import type { KafkaKitPlugin } from "../plugins/types.js";
import { Producer } from "../producer/producer.js";
import type { PublishOptions } from "../producer/types.js";
import { Consumer } from "../consumer/consumer.js";
import type { ConsumeOptions } from "../consumer/types.js";
import { retryTopicName } from "../consumer/retry.js";
import { resolveDlqTopic } from "../consumer/dlq-topic.js";
import { AdminClient } from "../admin/admin-client.js";
import type { ClusterHealth, TopicConfig } from "../admin/types.js";
import { shutdownOnSignals } from "./shutdown.js";
import { createProbes } from "./probes.js";
import type { KafkaServiceOptions, ProbeOptions, Probes, ShutdownOptions } from "./types.js";

/** Unified Kafka client: one shared producer and admin per service; each consumer has its own connections. */
export class KafkaService {
  private readonly kafka: Kafka;
  private readonly producer: Producer;
  private readonly admin: AdminClient;
  private readonly consumers: Consumer[] = [];
  /** Consumers whose consume() has not finished yet; disconnect() stops them too. */
  private readonly starting = new Set<Consumer>();
  private readonly logger: Logger;
  /** Resolved broker list, used to name brokers in connection errors; undefined with a caller-supplied `kafka`. */
  private readonly brokers: readonly string[] | undefined;
  /** Options merged with the preset; see {@link resolveConfig}. */
  private readonly config: ResolvedConfig;
  private readonly plugins: readonly KafkaKitPlugin[];

  /**
   * Resolves `options` with `options.preset` (see {@link KafkaServiceOptions.preset})
   * and logs each preset warning once, at warn.
   *
   * @throws {Error} If `clientId` is empty, or no valid brokers are configured.
   * @throws {Error} If a JavaScript caller passes `allowAutoTopicCreation` (removed in 0.2.0).
   * @throws {Error} Naming the preset: `defaultCompression` not in its codecs,
   *   `idempotent: true` on a cluster without idempotence, or an invalid `clientIdSuffix`.
   */
  constructor(options: KafkaServiceOptions) {
    if (!hasNonBlankOption(options, "clientId")) {
      throw new Error("KafkaService requires a non-empty 'clientId'");
    }
    rejectRemovedOption(
      options,
      "allowAutoTopicCreation",
      `KafkaService '${options.clientId}'`,
      "topics are never auto-created; create them with ensureTopics()"
    );

    this.logger = options.logger ?? createLogger("kafka-kit");
    this.config = resolveConfig(options);
    this.brokers = this.config.brokers;
    this.plugins = options.plugins ?? [];
    for (const warning of this.config.warnings) {
      this.logger.warn("Kafka preset warning", { preset: this.config.presetName, warning });
    }

    const clientConfig = this.config.clientConfig;
    this.kafka =
      options.kafka ??
      createKafkaClient(options.clientId, {
        brokers: [...(this.brokers ?? [])],
        logger: this.logger,
        ssl: clientConfig?.ssl,
        sasl: clientConfig?.sasl,
        tuning: clientConfig?.tuning,
        clientIdSuffix: clientConfig?.clientIdSuffix,
      });
    this.producer = new Producer(this.kafka, {
      logger: this.logger,
      defaultCompression: this.config.defaultCompression,
      brokers: this.brokers,
      tuning: this.config.producer,
      plugins: this.plugins,
      eventIds: options.eventIds,
    });
    this.admin = new AdminClient(this.kafka.admin(), {
      logger: this.logger,
      healthCheckTtlMs: options.healthCheckTtlMs ?? DEFAULT_HEALTH_CHECK_TTL_MS,
      healthCheckTimeoutMs: options.healthCheckTimeoutMs ?? DEFAULT_HEALTH_CHECK_TIMEOUT_MS,
      brokers: this.brokers,
      topicDefaults: this.config.topicDefaults,
      canCreateTopics: this.config.capabilities.canCreateTopics,
      presetName: this.config.presetName,
    });
  }

  /** See {@link Producer.publish}. */
  async publish(options: PublishOptions): Promise<void> {
    return this.producer.publish(options);
  }

  /**
   * Start a new {@link Consumer} and register it for {@link disconnect}.
   * Creates its retry topics and DLQ first if missing (the main topic is
   * yours to create, since its partition count matters). When the preset
   * cannot create topics, it only checks that they exist, before any
   * consumer connects. The consumer is
   * only registered once `start()` succeeds; a failed start is logged and
   * rethrown without leaving an orphaned consumer behind. If {@link disconnect}
   * runs before `start()` finishes, it stops the consumer, the late start
   * stops it again, and consume() rejects.
   *
   * @throws {Error} If `handler` is not a function, or the options are invalid (see {@link Consumer}).
   * @throws {MissingTopicsError} If the preset cannot create topics and a retry topic or the DLQ is missing.
   * @throws Rethrows any error from topic creation or {@link Consumer.start}.
   * @throws {Error} If {@link disconnect} ran before the consumer finished starting; names the group.
   */
  async consume<T>(options: ConsumeOptions<T>): Promise<Consumer> {
    // Checked before creating topics, so a bad call never touches the broker.
    if (typeof options.handler !== "function") {
      throw new Error("consume() requires a valid handler function");
    }
    const consumer = new Consumer(this.kafka, options, {
      producer: this.producer,
      logger: this.logger,
      brokers: this.brokers,
      tuning: this.config.consumer,
      plugins: this.plugins,
    });
    const dlqTopic = resolveDlqTopic(options);
    this.starting.add(consumer);
    // disconnect() removes the consumer from `starting` once it stopped it.
    const disconnected = () => !this.starting.has(consumer);

    try {
      const ownTopics = [
        ...(options.retry?.topicDelaysMs ?? []).map((_, i) => retryTopicName(options.topic, i + 1)),
        ...(dlqTopic ? [dlqTopic] : []),
      ];
      if (ownTopics.length > 0) await this.admin.ensureTopics(ownTopics);
      if (disconnected()) throw new DisconnectedWhileStartingError(options.groupId);
      await consumer.start(options.handler);
      if (disconnected()) {
        // stop() ran during start(); stop what start() connected after it.
        await consumer.stop();
        throw new DisconnectedWhileStartingError(options.groupId);
      }
    } catch (err) {
      this.starting.delete(consumer);
      this.logger.error("Failed to start Kafka consumer", {
        topic: options.topic,
        groupId: options.groupId,
        error: String(err),
      });
      throw err;
    }

    this.starting.delete(consumer);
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
   * Kubernetes-style health checks over the registered consumers (see
   * {@link consume}) and {@link getClusterHealth}:
   * - `readiness()`: ok when every consumer stage has joined its group since
   *   its last (re)start and the cluster is healthy. A rebalance does not fail it.
   * - `liveness()`: fails only when a stage restarted `maxConsecutiveRestarts`
   *   (default 5) times in a row without rejoining. A broker outage never fails it.
   * - `handler(kind)`: a `node:http` handler sending 200 or 503 with the
   *   result as JSON (group ids, topics and states only; no brokers or secrets).
   *
   * Each check reads the current state; call probes() once and reuse it.
   *
   * @throws {Error} If `maxConsecutiveRestarts` is not a positive integer.
   */
  probes(options?: ProbeOptions): Probes {
    return createProbes(
      {
        stages: () => this.consumers.flatMap((c) => c.status()),
        health: () => this.getClusterHealth(),
      },
      options
    );
  }

  /**
   * Stop every registered consumer and every consumer still starting (see
   * {@link consume}), then disconnect the producer and admin.
   * Consumers go first so in-flight DLQ/retry forwards can still use the
   * producer. Uses allSettled so one failure doesn't stop the rest from being
   * torn down; failures are logged, not thrown.
   */
  async disconnect(): Promise<void> {
    this.logger.info("Disconnecting KafkaService resources");
    const starting = [...this.starting];
    this.starting.clear();
    const consumerResults = await Promise.allSettled([...this.consumers, ...starting].map((c) => c.stop()));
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

/** consume() was still starting the consumer when disconnect() ran. */
class DisconnectedWhileStartingError extends Error {
  constructor(groupId: string) {
    super(`kafka-kit: KafkaService disconnected while the consumer for group '${groupId}' was starting`);
    this.name = "DisconnectedWhileStartingError";
  }
}
