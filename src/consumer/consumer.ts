import type { Kafka, Consumer as KafkaJSConsumer } from "kafkajs";
import type { Producer } from "../producer/producer.js";
import type { ConsumerTuning } from "../connection/types.js";
import { pickDefined } from "../connection/resolve.js";
import type { ConsumerEvent, KafkaKitPlugin } from "../plugins/types.js";
import { emitSafe } from "../plugins/run.js";
import { createLogger, type Logger } from "../shared/logger.js";
import { DEFAULT_SESSION_TIMEOUT_MS } from "../shared/defaults.js";
import { hasNonBlankOption, rejectRemovedOption } from "../shared/validate.js";
import { KafkaConnectionError } from "../client/errors.js";
import type { ConsumerHandler, ConsumerOptions } from "./types.js";
import { isPoisonPill as defaultIsPoisonPill } from "./errors.js";
import { maxInPlaceBackoffMs, retryTopicName } from "./retry.js";
import { resolveDlqTopic } from "./dlq-topic.js";
import { CrashRecovery, type RecoveryEvent } from "./crash-recovery.js";
import { handleMessage, type MessageHandlerDeps } from "./message-handler.js";

const defaultLogger = createLogger("kafka-kit-consumer");

/**
 * Where a consumer stage is in its lifecycle:
 * - `starting`: start() ran, the group is not joined yet
 * - `joined`: the group was joined since the last (re)start; stays so through a rebalance
 * - `restarting`: crashed, waiting to rejoin
 * - `stopped`: stop() ran, or start() never did
 */
export type ConsumerStageState = "starting" | "joined" | "restarting" | "stopped";

/** State of one consumer stage, see {@link Consumer.status}. */
export interface ConsumerStageStatus {
  /** Main consumer group id; stage N's kafkajs group is `${groupId}.retry.N`. */
  groupId: string;
  /** Topic the stage reads. */
  topic: string;
  /** 0 for the main topic, N for `${topic}.retry.N`. */
  stage: number;
  state: ConsumerStageState;
  /** Consecutive crash restarts since the group was last joined. */
  restarts: number;
}

/** One kafkajs consumer: the main topic (stage 0) or retry topic N. */
interface Stage {
  stage: number;
  topic: string;
  raw: KafkaJSConsumer;
  state: ConsumerStageState;
  recovery?: CrashRecovery;
}

/** What a {@link Consumer} uses besides its options. Every field is optional. */
export interface ConsumerDeps {
  /** Shared producer for DLQ and retry-topic forwards. Default: none (forwards then fail). */
  producer?: Producer | undefined;
  /** Default: a JSON-lines logger named `kafka-kit-consumer`. */
  logger?: Logger | undefined;
  /** Only used to name the brokers in connection errors. */
  brokers?: readonly string[] | undefined;
  /** kafkajs consumer settings from the preset; `ConsumerOptions.sessionTimeout` wins. Default: none. */
  tuning?: ConsumerTuning | undefined;
  /** Lifecycle hooks. Default: none. */
  plugins?: readonly KafkaKitPlugin[] | undefined;
}

/** JSON-message consumer with automatic DLQ routing for poison pills and optional bounded retries. */
export class Consumer {
  private readonly stages: Stage[];
  private readonly logger: Logger;
  private readonly deps: MessageHandlerDeps;
  /** Aborted by stop(), so a retry-topic wait can't hold shutdown. Replaced on each start(). */
  private abort = new AbortController();
  /** Only used to name the brokers in connection errors. */
  private readonly brokers: readonly string[] | undefined;
  /** Lifecycle hooks: delivery hooks and consumer events. */
  private readonly plugins: readonly KafkaKitPlugin[];

  /**
   * @throws {Error} If `groupId` or `topic` is empty, or `dlqTopic` is a blank string.
   * @throws {Error} If a JavaScript caller passes `allowAutoTopicCreation` (removed in 0.2.0).
   */
  constructor(
    kafka: Kafka,
    private readonly options: ConsumerOptions,
    deps: ConsumerDeps = {}
  ) {
    if (!hasNonBlankOption(options, "groupId")) {
      throw new Error("Consumer requires a non-empty 'groupId'");
    }
    if (!hasNonBlankOption(options, "topic")) {
      throw new Error("Consumer requires a non-empty 'topic'");
    }
    rejectRemovedOption(
      options,
      "allowAutoTopicCreation",
      `the consumer of group '${options.groupId}'`,
      "topics are never auto-created; create them with ensureTopics()"
    );

    const dlqTopic = resolveDlqTopic(options);
    this.logger = deps.logger ?? defaultLogger;
    this.brokers = deps.brokers;
    this.plugins = deps.plugins ?? [];

    const tuning = pickDefined(deps.tuning ?? {});
    const sessionTimeout = options.sessionTimeout ?? tuning.sessionTimeout ?? DEFAULT_SESSION_TIMEOUT_MS;
    const make = (stage: number) =>
      kafka.consumer({
        ...tuning,
        groupId: groupIdOf(options, stage),
        allowAutoTopicCreation: false,
        sessionTimeout,
      });

    // Each retry stage gets its own group, so waiting for a delayed message
    // only holds that stage, never the main topic.
    const delays = options.retry?.topicDelaysMs ?? [];
    this.stages = [
      { stage: 0, topic: options.topic, raw: make(0), state: "stopped" },
      ...delays.map((_, i) => ({
        stage: i + 1,
        topic: retryTopicName(options.topic, i + 1),
        raw: make(i + 1),
        state: "stopped" as const,
      })),
    ];

    this.deps = {
      options,
      producer: deps.producer,
      logger: this.logger,
      isPoisonPill: options.isPoisonPill ?? defaultIsPoisonPill,
      dlqTopic,
      retryDelaysMs: delays,
      plugins: this.plugins,
      // Longer than one delivery can hold the claim: a session without heartbeats plus every in-place backoff.
      dedupLeaseMs: sessionTimeout + maxInPlaceBackoffMs(options.retry),
    };
  }

  /** Lifecycle state of each stage, main topic first. Used by `KafkaService.probes()`. */
  status(): ConsumerStageStatus[] {
    return this.stages.map((s) => ({
      groupId: this.options.groupId,
      topic: s.topic,
      stage: s.stage,
      state: s.state,
      restarts: s.recovery?.restarts ?? 0,
    }));
  }

  /**
   * Connect and start consuming every stage (see {@link handleMessage}).
   * If startup fails, every consumer is stopped and disconnected before rethrowing.
   *
   * @throws {Error} If `handler` is not a function.
   * @throws {KafkaConnectionError} If a stage can't connect; names the group and brokers.
   */
  async start<T>(handler: ConsumerHandler<T>): Promise<void> {
    if (typeof handler !== "function") {
      throw new Error("Consumer.start() requires a valid handler function");
    }

    this.abort = new AbortController();
    const deps: MessageHandlerDeps = { ...this.deps, signal: this.abort.signal };
    try {
      for (const s of this.stages) {
        s.state = "starting";
        s.recovery = new CrashRecovery(
          s.raw,
          s.topic,
          () => this.run(s, deps, handler),
          this.logger,
          (type, restarts) => {
            this.onRecoveryEvent(s, type, restarts);
          }
        );
        await this.run(s, deps, handler);
      }
    } catch (err) {
      this.abortWaits();
      for (const s of this.stages) {
        s.recovery?.stop();
        s.state = "stopped";
      }
      await Promise.allSettled(this.stages.map((s) => s.raw.disconnect()));
      throw err;
    }

    this.logger.info("Kafka Consumer started listening", {
      topic: this.options.topic,
      groupId: this.options.groupId,
      retryStages: this.stages.length - 1,
    });
  }

  private onRecoveryEvent(s: Stage, type: RecoveryEvent, restarts: number): void {
    s.state = type === "joined" ? "joined" : "restarting";
    this.emit(s, type, restarts);
  }

  private emit(s: Stage, type: ConsumerEvent["type"], restarts: number): void {
    const event: ConsumerEvent = { groupId: this.options.groupId, topic: s.topic, stage: s.stage, type, restarts };
    emitSafe(this.plugins, "onConsumerEvent", event, this.logger);
  }

  private abortWaits(): void {
    this.abort.abort(new Error(`kafka-kit: consumer for group '${this.options.groupId}' stopped`));
  }

  private async run<T>(s: Stage, deps: MessageHandlerDeps, handler: ConsumerHandler<T>): Promise<void> {
    await s.raw.connect().catch((err: unknown) => {
      throw new KafkaConnectionError(`consumer group '${groupIdOf(this.options, s.stage)}'`, this.brokers, err);
    });
    await s.raw.subscribe({
      topics: [s.topic],
      // Retry topics must always be read in full.
      fromBeginning: s.stage > 0 || (this.options.fromBeginning ?? false),
    });
    await s.raw.run({ eachMessage: (payload) => handleMessage(deps, handler, s.stage, payload) });
  }

  /**
   * Abort any retry-topic wait, then disconnect the underlying kafkajs
   * consumers. An aborted message stays uncommitted and is redelivered after
   * a restart. Throws the first disconnect failure after trying them all.
   */
  async stop(): Promise<void> {
    this.abortWaits();
    for (const s of this.stages) {
      const restarts = s.recovery?.restarts ?? 0;
      s.recovery?.stop();
      if (s.state === "stopped") continue;
      s.state = "stopped";
      this.emit(s, "stopped", restarts);
    }
    const results = await Promise.allSettled(this.stages.map((s) => s.raw.disconnect()));
    const failed = results.find((r) => r.status === "rejected");
    if (failed) throw failed.reason;
    this.logger.info("Kafka Consumer stopped", { groupId: this.options.groupId });
  }
}

/** Consumer group of `stage`: the configured group for stage 0, `${groupId}.retry.N` for retry stage N. */
function groupIdOf(options: ConsumerOptions, stage: number): string {
  return stage === 0 ? options.groupId : retryTopicName(options.groupId, stage);
}
