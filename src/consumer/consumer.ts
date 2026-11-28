import type { Kafka, Consumer as KafkaJSConsumer } from "kafkajs";
import type { Producer } from "../producer/producer.js";
import { createLogger, type Logger } from "../shared/logger.js";
import { DEFAULT_SESSION_TIMEOUT_MS } from "../shared/defaults.js";
import { hasNonBlankOption } from "../shared/validate.js";
import { KafkaConnectionError } from "../client/errors.js";
import type { ConsumerHandler, ConsumerOptions } from "./types.js";
import { isPoisonPill as defaultIsPoisonPill } from "./errors.js";
import { retryTopicName } from "./retry.js";
import { resolveDlqTopic } from "./dlq-topic.js";
import { CrashRecovery } from "./crash-recovery.js";
import { handleMessage, type MessageHandlerDeps } from "./message-handler.js";

const defaultLogger = createLogger("kafka-kit-consumer");

/** One kafkajs consumer: the main topic (stage 0) or retry topic N. */
interface Stage {
  stage: number;
  topic: string;
  raw: KafkaJSConsumer;
  recovery?: CrashRecovery;
}

/** JSON-message consumer with automatic DLQ routing for poison pills and optional bounded retries. */
export class Consumer {
  private readonly stages: Stage[];
  private readonly logger: Logger;
  private readonly deps: MessageHandlerDeps;
  /** Aborted by stop(), so a retry-topic wait can't hold shutdown. Replaced on each start(). */
  private abort = new AbortController();

  /** @throws {Error} If `groupId` or `topic` is empty, or `dlqTopic` is a blank string. */
  constructor(
    kafka: Kafka,
    private readonly options: ConsumerOptions,
    producer?: Producer,
    logger?: Logger,
    /** Only used to name the brokers in connection errors. */
    private readonly brokers?: readonly string[]
  ) {
    if (!hasNonBlankOption(options, "groupId")) {
      throw new Error("Consumer requires a non-empty 'groupId'");
    }
    if (!hasNonBlankOption(options, "topic")) {
      throw new Error("Consumer requires a non-empty 'topic'");
    }

    const dlqTopic = resolveDlqTopic(options);
    this.logger = logger ?? defaultLogger;

    const make = (stage: number) =>
      kafka.consumer({
        groupId: groupIdOf(options, stage),
        allowAutoTopicCreation: false,
        sessionTimeout: options.sessionTimeout ?? DEFAULT_SESSION_TIMEOUT_MS,
      });

    // Each retry stage gets its own group, so waiting for a delayed message
    // only holds that stage, never the main topic.
    const delays = options.retry?.topicDelaysMs ?? [];
    this.stages = [
      { stage: 0, topic: options.topic, raw: make(0) },
      ...delays.map((_, i) => ({
        stage: i + 1,
        topic: retryTopicName(options.topic, i + 1),
        raw: make(i + 1),
      })),
    ];

    this.deps = {
      options,
      producer,
      logger: this.logger,
      isPoisonPill: options.isPoisonPill ?? defaultIsPoisonPill,
      dlqTopic,
      retryDelaysMs: delays,
    };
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
        s.recovery = new CrashRecovery(s.raw, s.topic, () => this.run(s, deps, handler), this.logger);
        await this.run(s, deps, handler);
      }
    } catch (err) {
      this.abortWaits();
      for (const s of this.stages) s.recovery?.stop();
      await Promise.allSettled(this.stages.map((s) => s.raw.disconnect()));
      throw err;
    }

    this.logger.info("Kafka Consumer started listening", {
      topic: this.options.topic,
      groupId: this.options.groupId,
      retryStages: this.stages.length - 1,
    });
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
    for (const s of this.stages) s.recovery?.stop();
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
