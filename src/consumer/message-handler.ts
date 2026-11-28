import type { EachMessagePayload, KafkaMessage } from "kafkajs";
import type { Producer } from "../producer/producer.js";
import type { Logger } from "../shared/logger.js";
import type { ConsumerHandler, ConsumerOptions } from "./types.js";
import { DeserializationError, isGroupMembershipError } from "./errors.js";
import { forwardFailedMessage } from "./forward.js";
import { toConsumedMessage } from "./message.js";
import { retryTopicName, runWithRetries, waitUntilDue } from "./retry.js";

export interface MessageHandlerDeps {
  options: ConsumerOptions;
  /** Needed to forward to the DLQ or retry topics; without it failures are rethrown. */
  producer?: Producer | undefined;
  logger: Logger;
  isPoisonPill: (error: unknown) => boolean;
  /** Resolved DLQ (see resolveDlqTopic); undefined = no DLQ. */
  dlqTopic?: string | undefined;
  /** Aborted when the consumer stops; ends any retry-topic wait early. */
  signal?: AbortSignal;
  /** Delay (ms) of each retry stage; stage N waits `retryDelaysMs[N-1]`. Empty = no retry topics. */
  retryDelaysMs: number[];
}

/**
 * Process one message from stage `stage` (0 = main topic, N = retry topic N):
 * wait until it's due, JSON-parse it (tombstones pass through as `null`), run
 * `handler` with in-place retries, and on failure route it via {@link routeFailure}.
 */
export async function handleMessage<T>(
  deps: MessageHandlerDeps,
  handler: ConsumerHandler<T>,
  stage: number,
  payload: EachMessagePayload
): Promise<void> {
  const { message, partition } = payload;
  const heartbeat = () => payload.heartbeat();
  const pause = () => payload.pause();
  const { options } = deps;
  // The topic this message was read from; partition and offset refer to it.
  const topic = stage === 0 ? options.topic : retryTopicName(options.topic, stage);

  if (stage > 0) {
    // Each retry topic has one fixed delay, so messages become due in
    // order: waiting on the head message is enough.
    const delayMs = deps.retryDelaysMs[stage - 1];
    await waitUntilDue(Number(message.timestamp) + delayMs, heartbeat, deps.signal);
  }

  try {
    const parsed = decode(message, topic, partition) as T;
    const context = { topic, partition, heartbeat, pause };
    const consumed = toConsumedMessage(message);
    await runWithRetries(() => handler(parsed, consumed, context), {
      policy: options.retry,
      isPoisonPill: deps.isPoisonPill,
      heartbeat,
      logger: deps.logger,
      topic,
    });
  } catch (err) {
    await routeFailure(deps, { stage, topic, partition, message, error: err, heartbeat });
  }
}

/**
 * JSON-decode a message value; a tombstone (null value) decodes to `null`.
 *
 * @throws {DeserializationError} If the value is not valid JSON.
 */
function decode(message: KafkaMessage, topic: string, partition: number): unknown {
  if (message.value === null) return null;
  try {
    return JSON.parse(message.value.toString());
  } catch (err) {
    throw new DeserializationError(topic, partition, message.offset, err);
  }
}

interface Failure {
  stage: number;
  topic: string;
  partition: number;
  message: KafkaMessage;
  error: unknown;
  heartbeat: () => Promise<void>;
}

/**
 * Decide where a failed message goes. Returning commits its offset;
 * throwing makes kafkajs redeliver it.
 * - group membership error (rebalance) → rethrow, never route
 * - poison pill + DLQ (default `${topic}.dlq`) → DLQ
 * - poison pill, `dlqTopic: false` → rethrow (retrying can't help)
 * - retry policy + more stages → next retry topic
 * - retry policy, last stage + DLQ → DLQ
 * - otherwise → rethrow
 */
async function routeFailure(deps: MessageHandlerDeps, failure: Failure): Promise<void> {
  const { options, producer, logger } = deps;
  const { stage, topic, partition, message, error, heartbeat } = failure;

  // Partitions are being revoked; the new owner will process the message.
  if (isGroupMembershipError(error)) throw error;

  const poisonPill = deps.isPoisonPill(error);
  const route = producer ? pickRoute(deps, stage, poisonPill) : undefined;
  if (producer && route) {
    await forwardFailedMessage({
      producer,
      sourceTopic: topic,
      partition,
      message,
      error,
      logger,
      heartbeat,
      retry: options.dlqRetry,
      ...route,
    });
    return;
  }

  logger.error(
    poisonPill
      ? "Poison pill with dlqTopic: false; blocking partition"
      : "Message processing failed; kafkajs will redeliver",
    {
      topic,
      partition,
      offset: message.offset,
      error: String(error),
    }
  );
  throw error;
}

interface Route {
  destination: string;
  reason?: string;
  headers?: Record<string, string>;
}

/** Where a failed message goes, or undefined to rethrow it (see {@link routeFailure}). */
function pickRoute(deps: MessageHandlerDeps, stage: number, poisonPill: boolean): Route | undefined {
  const { options, dlqTopic } = deps;
  if (poisonPill) {
    return dlqTopic ? { destination: dlqTopic } : undefined;
  }
  if (!options.retry) return undefined;
  if (stage < deps.retryDelaysMs.length) {
    return {
      destination: retryTopicName(options.topic, stage + 1),
      reason: "Handler retries exhausted, moving message to retry topic",
      headers: { "x-retry-count": String(stage + 1) },
    };
  }
  if (dlqTopic) {
    return {
      destination: dlqTopic,
      reason: "All retries exhausted, forwarding to DLQ",
      headers: { "x-retry-count": String(stage) },
    };
  }
  return undefined;
}
