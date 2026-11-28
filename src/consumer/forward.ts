import { randomUUID } from "node:crypto";
import type { KafkaMessage } from "kafkajs";
import type { Producer } from "../producer/producer.js";
import type { SendKind } from "../plugins/types.js";
import type { Logger } from "../shared/logger.js";
import type { DlqRetryPolicy } from "./types.js";
import { sleep, withJitter } from "../shared/backoff.js";
import { DEFAULT_DLQ_PUBLISH_BASE_DELAY_MS, DEFAULT_DLQ_PUBLISH_MAX_ATTEMPTS } from "../shared/defaults.js";
import {
  EVENT_ID_HEADER,
  ORIGIN_OFFSET_HEADER,
  ORIGIN_PARTITION_HEADER,
  ORIGIN_TOPIC_HEADER,
} from "../shared/headers.js";
import { toStringHeaders } from "./message.js";

export interface ForwardParams {
  producer: Producer;
  /** Whether `destination` is a retry topic or the DLQ; plugins see it as the send kind. */
  kind: Exclude<SendKind, "publish">;
  /** The DLQ or the next retry topic. */
  destination: string;
  /** Topic the message was read from (a retry topic past stage 0). */
  sourceTopic: string;
  partition: number;
  message: KafkaMessage;
  error: unknown;
  logger: Logger;
  /** Called between publish attempts so backoff doesn't cost the group membership. */
  heartbeat?: (() => Promise<void>) | undefined;
  retry?: DlqRetryPolicy | undefined;
  /** Extra headers added after the origin metadata (e.g. x-retry-count). */
  headers?: Record<string, string> | undefined;
  /** Log message; defaults to the poison-pill one. */
  reason?: string | undefined;
  /** Aborted when the consumer stops: ends the backoff early and sends no more attempts. Default: none. */
  signal?: AbortSignal | undefined;
}

/**
 * Republish a failed message to the DLQ or a retry topic, retrying the
 * publish with backoff. Keeps the original bytes/headers as-is (so the
 * `x-event-id` stays the same across hops; a message without one gets one
 * here, the same on every attempt, unless the producer's `eventIds` is false)
 * and adds
 * failure metadata as extra headers (x-origin-*, x-exception-message,
 * x-failed-at) so the record stays directly replayable to the source topic.
 *
 * @throws {Error} If every attempt fails. Callers must not swallow that,
 *   since returning normally here is what commits the offset in kafkajs.
 * @throws heartbeat()'s error if the group rebalances between attempts.
 * @throws `signal.reason` as soon as `signal` aborts during a backoff, so the
 *   offset stays uncommitted and the message is redelivered after a restart.
 */
export async function forwardFailedMessage(params: ForwardParams): Promise<void> {
  const { producer, kind, destination, sourceTopic, partition, message, error, logger } = params;
  // Keep the first origin when a message moves through retry topics.
  const originHeaders = toStringHeaders(message.headers);
  const isFromRetryTopic = ORIGIN_TOPIC_HEADER in originHeaders;
  // Chosen once, so a timed-out attempt that did land has the same id as the retry of it.
  const newEventId = producer.eventIds ? randomUUID() : undefined;
  const eventId = EVENT_ID_HEADER in originHeaders ? originHeaders[EVENT_ID_HEADER] : newEventId;
  const maxAttempts = params.retry?.maxAttempts ?? DEFAULT_DLQ_PUBLISH_MAX_ATTEMPTS;
  const baseDelayMs = params.retry?.baseDelayMs ?? DEFAULT_DLQ_PUBLISH_BASE_DELAY_MS;
  const jitter = params.retry?.jitter ?? true;

  logger.warn(params.reason ?? "Poison pill detected, forwarding to DLQ", {
    topic: sourceTopic,
    partition,
    offset: message.offset,
    destination,
    error: String(error),
  });

  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    try {
      await producer.send(
        {
          topic: destination,
          messages: [
            {
              // Raw bytes: decoding a binary key would change its partition on replay.
              key: message.key,
              value: message.value,
              headers: {
                ...originHeaders,
                ...(eventId === undefined ? {} : { [EVENT_ID_HEADER]: eventId }),
                ...(isFromRetryTopic
                  ? {}
                  : {
                      [ORIGIN_TOPIC_HEADER]: sourceTopic,
                      [ORIGIN_PARTITION_HEADER]: String(partition),
                      [ORIGIN_OFFSET_HEADER]: message.offset,
                    }),
                "x-exception-message": String(error),
                "x-failed-at": String(Date.now()),
                ...params.headers,
              },
            },
          ],
        },
        kind
      );
      return;
    } catch (publishErr) {
      logger.error("Failed to forward message", {
        topic: sourceTopic,
        destination,
        offset: message.offset,
        attempt,
        error: String(publishErr),
      });
      if (attempt < maxAttempts) {
        const delayMs = baseDelayMs * attempt;
        await sleep(jitter ? withJitter(delayMs) : delayMs, params.signal);
        await params.heartbeat?.();
      }
    }
  }

  logger.error("Forwarding exhausted retries; refusing to drop the message", {
    topic: sourceTopic,
    destination,
    offset: message.offset,
    // Size only: payloads can hold personal data and must never reach logs.
    valueBytes: message.value?.length ?? 0,
  });
  throw new Error(
    `kafka-kit: failed to forward message to '${destination}' ` +
      `after ${maxAttempts} attempts; refusing to commit offset ${message.offset}`
  );
}
