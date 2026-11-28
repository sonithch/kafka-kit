import type { EachMessagePayload, KafkaMessage } from "kafkajs";
import type { Producer } from "../producer/producer.js";
import type { DeliveryEvent, DeliveryOutcome, KafkaKitPlugin } from "../plugins/types.js";
import { composeDelivery, emitSafe } from "../plugins/run.js";
import type { Logger } from "../shared/logger.js";
import { DEFAULT_DEDUP_TTL_MS } from "../shared/defaults.js";
import type { ForwardParams } from "./forward.js";
import type { ConsumedMessage, ConsumerHandler, ConsumerOptions } from "./types.js";
import { DedupInFlightError, DeserializationError, isGroupMembershipError } from "./errors.js";
import { forwardFailedMessage } from "./forward.js";
import { toConsumedMessage } from "./message.js";
import { messageDedupKey } from "./dedup.js";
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
  /** Delivery hooks (wrapDelivery, onDeliveryResult). Default: none. */
  plugins?: readonly KafkaKitPlugin[] | undefined;
  /**
   * Dedup claim lease in ms: the session timeout plus the longest in-place
   * retry backoff (see maxInPlaceBackoffMs). Only used with `options.dedup`.
   */
  dedupLeaseMs: number;
}

/**
 * Process one message from stage `stage` (0 = main topic, N = retry topic N):
 * wait until it's due, then run the delivery inside the plugins'
 * `wrapDelivery` (see {@link deliver}). The retry-topic wait is never inside
 * a plugin wrapper.
 *
 * @throws When the message must be redelivered (kafkajs then does not commit it).
 */
export async function handleMessage<T>(
  deps: MessageHandlerDeps,
  handler: ConsumerHandler<T>,
  stage: number,
  payload: EachMessagePayload
): Promise<void> {
  const { message, partition } = payload;
  const heartbeat = () => payload.heartbeat();
  const { options } = deps;
  // The topic this message was read from; partition and offset refer to it.
  const topic = stage === 0 ? options.topic : retryTopicName(options.topic, stage);

  if (stage > 0) {
    // Each retry topic has one fixed delay, so messages become due in
    // order: waiting on the head message is enough.
    const delayMs = deps.retryDelaysMs[stage - 1];
    await waitUntilDue(Number(message.timestamp) + delayMs, heartbeat, deps.signal);
  }

  const consumed = toConsumedMessage(message);
  const event: DeliveryEvent = {
    groupId: options.groupId,
    topic,
    partition,
    offset: message.offset,
    stage,
    headers: consumed.headers,
  };
  const plugins = deps.plugins ?? [];
  const delivery: Delivery<T> = { deps, handler, stage, topic, payload, consumed, attempts: 0 };

  await composeDelivery(
    plugins,
    event,
    async () => {
      const startedAt = performance.now();
      const report = (outcome: DeliveryOutcome, error: unknown) => {
        emitSafe(
          plugins,
          "onDeliveryResult",
          {
            ...event,
            outcome,
            attempts: delivery.attempts,
            durationMs: performance.now() - startedAt,
            ...(error === undefined ? {} : { error }),
          },
          deps.logger
        );
      };
      try {
        const { outcome, error } = await deliver(delivery);
        report(outcome, error);
      } catch (err) {
        report("redelivered", delivery.handlerError ?? err);
        throw err;
      }
    },
    deps.logger
  );
}

interface Delivery<T> {
  deps: MessageHandlerDeps;
  handler: ConsumerHandler<T>;
  stage: number;
  topic: string;
  payload: EachMessagePayload;
  consumed: ConsumedMessage;
  /** Handler calls so far. */
  attempts: number;
  /** Why the handler (or decoding) failed, once it has. */
  handlerError?: unknown;
}

/**
 * One delivery: claim the dedup key (a completed key is a duplicate and is
 * committed without calling the handler; a key held by an in-flight delivery
 * throws {@link DedupInFlightError}, so kafkajs redelivers it), JSON-parse the value (tombstones pass through as
 * `null`), run the handler with in-place retries, then complete the key, or
 * release it and route the failure via {@link routeFailure}.
 *
 * @returns How the delivery ended, when it can be committed.
 * @throws When the message must be redelivered.
 */
async function deliver<T>(d: Delivery<T>): Promise<{ outcome: DeliveryOutcome; error?: unknown }> {
  const { deps, handler, stage, topic, payload, consumed } = d;
  const { message, partition } = payload;
  const { options, logger } = deps;
  const heartbeat = () => payload.heartbeat();
  const pause = () => payload.pause();
  const dedup = options.dedup;
  const key = dedup ? messageDedupKey(dedup.key, options.groupId, consumed) : undefined;

  if (dedup && key !== undefined) {
    const claim = await dedup.store.claim(key, deps.dedupLeaseMs);
    const where = { topic, partition, offset: message.offset, groupId: options.groupId };
    if (claim === "completed") {
      logger.debug?.("Skipping duplicate message", where);
      return { outcome: "duplicate" };
    }
    if (claim === "in-flight") {
      // Another delivery (e.g. before a rebalance) may still fail: never commit here.
      logger.warn("Dedup key is claimed by an in-flight delivery; leaving the message for redelivery", where);
      throw new DedupInFlightError(options.groupId, topic, partition, message.offset);
    }
  }

  try {
    const parsed = decode(message, topic, partition) as T;
    const context = { topic, partition, heartbeat, pause };
    await runWithRetries(
      () => {
        d.attempts++;
        return handler(parsed, consumed, context);
      },
      { policy: options.retry, isPoisonPill: deps.isPoisonPill, heartbeat, logger, topic, signal: deps.signal }
    );
  } catch (err) {
    d.handlerError = err;
    if (dedup && key !== undefined) {
      await dedup.store.release(key).catch((storeError: unknown) => {
        logStoreError(logger, "release", topic, storeError);
      });
    }
    // Stopping: leave the message uncommitted (it is redelivered after a restart), never route it.
    if (deps.signal?.aborted) throw err;
    const kind = await routeFailure(deps, { stage, topic, partition, message, error: err, heartbeat });
    return { outcome: kind === "retry" ? "retried" : "dlq", error: err };
  }

  if (dedup && key !== undefined) {
    await dedup.store.complete(key, dedup.ttlMs ?? DEFAULT_DEDUP_TTL_MS).catch((storeError: unknown) => {
      logStoreError(logger, "complete", topic, storeError);
    });
  }
  return { outcome: "processed" };
}

function logStoreError(logger: Logger, call: "complete" | "release", topic: string, error: unknown): void {
  logger.error(`Dedup store ${call}() failed; continuing`, { topic, error: String(error) });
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
 * Decide where a failed message goes and forward it there. Returning (the
 * route taken) commits its offset; throwing makes kafkajs redeliver it.
 * - group membership error (rebalance) → rethrow, never route
 * - poison pill + DLQ (default `${topic}.dlq`) → DLQ
 * - poison pill, `dlqTopic: false` → rethrow (retrying can't help)
 * - retry policy + more stages → next retry topic
 * - retry policy, last stage + DLQ → DLQ
 * - otherwise → rethrow
 */
async function routeFailure(deps: MessageHandlerDeps, failure: Failure): Promise<ForwardParams["kind"]> {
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
      signal: deps.signal,
      ...route,
    });
    return route.kind;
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
  kind: ForwardParams["kind"];
  destination: string;
  reason?: string;
  headers?: Record<string, string>;
}

/** Where a failed message goes, or undefined to rethrow it (see {@link routeFailure}). */
function pickRoute(deps: MessageHandlerDeps, stage: number, poisonPill: boolean): Route | undefined {
  const { options, dlqTopic } = deps;
  if (poisonPill) {
    return dlqTopic ? { kind: "dlq", destination: dlqTopic } : undefined;
  }
  if (!options.retry) return undefined;
  if (stage < deps.retryDelaysMs.length) {
    return {
      kind: "retry",
      destination: retryTopicName(options.topic, stage + 1),
      reason: "Handler retries exhausted, moving message to retry topic",
      headers: { "x-retry-count": String(stage + 1) },
    };
  }
  if (dlqTopic) {
    return {
      kind: "dlq",
      destination: dlqTopic,
      reason: "All retries exhausted, forwarding to DLQ",
      headers: { "x-retry-count": String(stage) },
    };
  }
  return undefined;
}
