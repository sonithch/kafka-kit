/** What a send is: a publish() call, a retry-topic hop or a DLQ forward. */
export type SendKind = "publish" | "retry" | "dlq";

/** Passed to {@link KafkaKitPlugin.onSend} before every send. */
export interface SendEvent {
  kind: SendKind;
  /** Destination topic. */
  topic: string;
  /** One mutable header map per message, in message order. Add headers here. */
  headers: Record<string, string>[];
}

/** Passed to the callback that {@link KafkaKitPlugin.onSend} returns. */
export interface SendResult {
  /** Time the send took, in ms. */
  durationMs: number;
  /** Set when the send failed. */
  error?: unknown;
}

/** One consumed message, as seen by {@link KafkaKitPlugin.wrapDelivery}. */
export interface DeliveryEvent {
  /** Main consumer group id (not the retry-stage group id). */
  groupId: string;
  /** Topic the message was read from (a retry topic past stage 0). */
  topic: string;
  partition: number;
  offset: string;
  /** 0 for the main topic, N for `${topic}.retry.N`. */
  stage: number;
  headers: Readonly<Record<string, string>>;
}

/** How a delivery ended. */
export type DeliveryOutcome = "processed" | "retried" | "dlq" | "duplicate" | "redelivered";

/** Passed to {@link KafkaKitPlugin.onDeliveryResult} after each delivery settles. */
export interface DeliveryResult extends DeliveryEvent {
  outcome: DeliveryOutcome;
  /** Handler attempts in this delivery, including the first. */
  attempts: number;
  /** Time the delivery took, in ms, without the retry-topic wait. */
  durationMs: number;
  /** The last handler error, when the handler failed. */
  error?: unknown;
}

/** Consumer lifecycle change, passed to {@link KafkaKitPlugin.onConsumerEvent}. */
export interface ConsumerEvent {
  groupId: string;
  topic: string;
  /** 0 for the main topic, N for `${topic}.retry.N`. */
  stage: number;
  type: "joined" | "crashed" | "restarting" | "stopped";
  /** Restarts since the last group join. */
  restarts: number;
}

/**
 * Lifecycle hooks for `KafkaServiceOptions.plugins`, e.g. otel() and
 * prometheus(). Every hook is optional. An error thrown by a hook is logged
 * and never fails a send or a delivery.
 */
export interface KafkaKitPlugin {
  /** Used in logs, e.g. "otel". */
  readonly name: string;
  /** Called before every send (publish, retry hop, DLQ forward). Return a function to receive the result. */
  onSend?: ((event: SendEvent) => ((result: SendResult) => void) | undefined) | undefined;
  /**
   * Wraps one delivery: decode, dedup, handler with in-place retries, and
   * routing. Must call `next()` once and return or rethrow its result. The
   * first plugin in the list is the outermost wrapper.
   */
  wrapDelivery?: ((event: DeliveryEvent, next: () => Promise<void>) => Promise<void>) | undefined;
  /** Called after each delivery settles. */
  onDeliveryResult?: ((result: DeliveryResult) => void) | undefined;
  /** Called on consumer lifecycle changes (group join, crash, restart, stop). */
  onConsumerEvent?: ((event: ConsumerEvent) => void) | undefined;
}
