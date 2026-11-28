/** Thrown by a consumer handler to mark a message as a permanent (non-retryable) failure. */
export class NonRetryableError extends Error {
  readonly isNonRetryable = true;

  constructor(
    message: string,
    public readonly code?: string,
    public readonly details?: unknown
  ) {
    super(message);
    this.name = "NonRetryableError";
  }
}

/**
 * Thrown by the consumer, before the handler runs, when a message value is
 * not valid JSON. It is a poison pill: retrying the same bytes can't help.
 * The original parse error is kept as `cause`; the message holds no payload bytes.
 */
export class DeserializationError extends Error {
  constructor(
    /** Topic the message was read from. */
    public readonly topic: string,
    public readonly partition: number,
    public readonly offset: string,
    cause: unknown
  ) {
    super(`kafka-kit: message on topic '${topic}' partition ${partition} offset ${offset} is not valid JSON`, {
      cause,
    });
    this.name = "DeserializationError";
  }
}

/**
 * Default poison-pill detection: DeserializationError (the message value is
 * not valid JSON) and NonRetryableError (or any error with
 * `isNonRetryable: true`) only. Deliberately narrow: a SyntaxError,
 * TypeError or RangeError thrown by handler code can be transient (e.g. a
 * truncated downstream response or a flaky DB client), so treating it as
 * permanent would misroute retryable errors to the DLQ. Override via
 * ConsumerOptions.isPoisonPill.
 */
export function isPoisonPill(error: unknown): boolean {
  if (error instanceof DeserializationError) return true;
  if (error instanceof NonRetryableError) return true;
  return typeof error === "object" && error !== null && (error as { isNonRetryable?: unknown }).isNonRetryable === true;
}

// kafkajs's isRebalancing() set, plus UNKNOWN_MEMBER_ID (evicted from the group).
const GROUP_MEMBERSHIP_ERRORS = new Set([
  "REBALANCE_IN_PROGRESS",
  "NOT_COORDINATOR_FOR_GROUP",
  "ILLEGAL_GENERATION",
  "UNKNOWN_MEMBER_ID",
]);

/**
 * True for errors meaning this consumer is losing its partitions (e.g. thrown
 * by heartbeat() during a rebalance). These say nothing about the message, so
 * they must reach kafkajs untouched instead of being routed to a retry topic or DLQ.
 */
export function isGroupMembershipError(error: unknown): boolean {
  return (
    typeof error === "object" &&
    error !== null &&
    GROUP_MEMBERSHIP_ERRORS.has(String((error as { type?: unknown }).type))
  );
}

/**
 * Thrown by the consumer, before the handler runs, when the message's dedup
 * key is claimed by a delivery still in progress (e.g. on the consumer that
 * owned the partition before a rebalance). It is retriable: the message is
 * left uncommitted, so kafkajs redelivers it, and it runs once that claim is
 * released or its lease expires. The message holds no payload bytes.
 */
export class DedupInFlightError extends Error {
  constructor(
    public readonly groupId: string,
    /** Topic the message was read from. */
    public readonly topic: string,
    public readonly partition: number,
    public readonly offset: string
  ) {
    super(
      `kafka-kit: dedup key of the message on topic '${topic}' partition ${partition} offset ${offset} ` +
        `is claimed by an in-flight delivery of group '${groupId}'; leaving it for redelivery`
    );
    this.name = "DedupInFlightError";
  }
}
