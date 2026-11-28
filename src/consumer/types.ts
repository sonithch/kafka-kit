import type { KafkaMessage } from "kafkajs";

/** Metadata of a consumed message, with key and headers decoded to strings. */
export interface ConsumedMessage {
  /** UTF-8 decoded key; null when the message has none. */
  key: string | null;
  /** Header values decoded to UTF-8 strings; an array value is joined with ",". */
  headers: Record<string, string>;
  offset: string;
  /** Epoch ms, as a string (kafkajs's format). */
  timestamp: string;
  /**
   * The kafkajs message as received (the 0.1 handler's second argument), for
   * the raw `value` bytes, a binary key or Buffer header values.
   */
  readonly raw: KafkaMessage;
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

/**
 * Result of {@link DedupStore.claim}:
 * - `acquired`: the key was free and is now claimed by this delivery; the handler runs.
 * - `completed`: the key was already processed; the message is a duplicate and is committed.
 * - `in-flight`: another delivery holds the claim and may still fail; the
 *   message is not committed, so kafkajs redelivers it later.
 */
export type DedupClaim = "acquired" | "completed" | "in-flight";

/**
 * Storage for consumer dedup (see {@link DedupOptions}). Keys are
 * `${groupId}:${eventId}`. A Redis store maps to `SET NX PX` (plus a `GET`
 * when the `SET` fails, to tell a completed key from a claimed one), `SET PX` and `DEL`.
 */
export interface DedupStore {
  /**
   * Claim `key` for `leaseMs` ms if it is free. Resolves `completed` if the
   * key was completed, `in-flight` if another claim holds it, else `acquired`.
   * See {@link DedupClaim}.
   */
  claim(key: string, leaseMs: number): Promise<DedupClaim>;
  /** Mark `key` as done and keep it for `ttlMs` ms. */
  complete(key: string, ttlMs: number): Promise<void>;
  /** Drop a claim after a failure, so a retry or redelivery can run. */
  release(key: string): Promise<void>;
}

/**
 * Skip messages this group has already processed, by event id. The claim
 * is a lease of the session timeout plus the longest in-place retry backoff
 * of `retry` (un-jittered), so a crash mid-handler does not lose the
 * redelivered message. While another delivery holds the claim, the message
 * is not committed and kafkajs redelivers it.
 */
export interface DedupOptions {
  /** Where claims and completed keys are kept. */
  store: DedupStore;
  /** How long a completed key is kept, in ms. Default 86400000 (24 h). */
  ttlMs?: number | undefined;
  /** Dedup key for a message. Default: the `x-event-id` header. Return undefined to not dedup that message. */
  key?: ((message: ConsumedMessage) => string | undefined) | undefined;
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
  /**
   * Skip duplicates of messages this group already processed. A duplicate
   * is committed without calling the handler. Default: none (at-least-once).
   * See {@link DedupOptions}.
   */
  dedup?: DedupOptions | undefined;
}

/** Arguments of KafkaService.consume(). */
export interface ConsumeOptions<T = unknown> extends ConsumerOptions {
  /** Called once per message with the JSON-decoded value (`null` for a tombstone). */
  handler: ConsumerHandler<T>;
}
