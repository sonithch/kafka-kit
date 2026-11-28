/** Metadata of a consumed message, with key and headers decoded to strings. */
export interface ConsumedMessage {
  key: string | null;
  headers: Record<string, string>;
  offset: string;
  /** Epoch ms, as a string (kafkajs's format). */
  timestamp: string;
}

/** Per-message context passed to a ConsumerHandler alongside the payload. */
export interface ConsumerContext {
  topic: string;
  partition: number;
  /** Call during a slow handler to avoid a session-timeout rebalance. */
  heartbeat: () => Promise<void>;
  /** Pause this topic's partitions; returns the matching resume function. */
  pause: () => () => void;
}

export type ConsumerHandler<T = unknown> = (
  payload: T,
  message: ConsumedMessage,
  context: ConsumerContext
) => Promise<void>;

/** Retry policy for forwarding a poison pill to the DLQ (see forward.ts). */
export interface DlqRetryPolicy {
  /** Default 3. */
  maxAttempts?: number | undefined;
  /** Default 200ms; attempt N waits baseDelayMs * N before the next try. */
  baseDelayMs?: number | undefined;
  /** Randomize each wait to between half and all of it. Default true. */
  jitter?: boolean | undefined;
}

/**
 * Bounded retry policy for transient (non-poison-pill) handler failures.
 * Without it, transient errors are rethrown and kafkajs retries them
 * indefinitely, blocking the partition.
 */
export interface ConsumerRetryPolicy {
  /** In-place handler attempts per delivery, including the first. Default 3. */
  attempts?: number | undefined;
  /** Delay before in-place attempt N+1 is backoffMs * 2^(N-1). Default 200ms. */
  backoffMs?: number | undefined;
  /**
   * Randomize each in-place wait to between half and all of it, so consumers
   * that failed together don't retry together. Default true. Retry-topic
   * delays are never jittered: each stage relies on FIFO due times.
   */
  jitter?: boolean | undefined;
  /**
   * Delays (ms) for retry topics. Stage N republishes to
   * `${topic}.retry.N` (see retryTopicName) and is redelivered after
   * delays[N-1]. KafkaService.consume() creates these topics if missing.
   */
  topicDelaysMs?: number[] | undefined;
}

/** Options for a consumer; every optional prop also accepts an explicit `undefined`. */
export interface ConsumerOptions {
  /** Consumer group id; required and non-blank. Retry stage N uses `${groupId}.retry.N`. */
  groupId: string;
  /** Topic to consume; must exist. */
  topic: string;
  /**
   * Topic that receives poison pills and messages whose retries are
   * exhausted. Default `${topic}.dlq`, which KafkaService.consume() creates
   * if missing. Set `false` for no DLQ: a poison pill then blocks its
   * partition until the code or the data is fixed.
   */
  dlqTopic?: string | false | undefined;
  /** Start from the earliest offset when the group has no committed offset. Default false. */
  fromBeginning?: boolean | undefined;
  /** Decides which errors are permanent. Default: {@link isPoisonPill} (DeserializationError and NonRetryableError). */
  isPoisonPill?: ((error: unknown) => boolean) | undefined;
  /**
   * kafkajs consumer group session timeout in ms. Defaults to 30000. Raise
   * this if handlers can run long (slow downstream calls, heavy batch work)
   * without calling ConsumerContext.heartbeat(), to avoid a rebalance.
   */
  sessionTimeout?: number | undefined;
  /** Retry policy for DLQ forwarding. See {@link DlqRetryPolicy}. */
  dlqRetry?: DlqRetryPolicy | undefined;
  /**
   * Bounded retries for transient failures. Once exhausted, the message goes
   * to the DLQ (unless `dlqTopic: false`) instead of blocking the partition.
   * Default: none, so a transient failure is rethrown and kafkajs redelivers
   * it. See {@link ConsumerRetryPolicy}.
   */
  retry?: ConsumerRetryPolicy | undefined;
}

/** Arguments of KafkaService.consume(). */
export interface ConsumeOptions<T = unknown> extends ConsumerOptions {
  /** Called once per message with the JSON-decoded value (`null` for a tombstone). */
  handler: ConsumerHandler<T>;
}
