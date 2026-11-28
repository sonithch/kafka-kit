import type { KafkaMessage } from "kafkajs";
import type { Producer } from "../producer/producer.js";
import type { Logger } from "../shared/logger.js";
import type { DlqRetryPolicy } from "./types.js";
import { sleep, withJitter } from "../shared/backoff.js";
import { DEFAULT_DLQ_PUBLISH_BASE_DELAY_MS, DEFAULT_DLQ_PUBLISH_MAX_ATTEMPTS } from "../shared/defaults.js";
import { toStringHeaders } from "./message.js";

export interface ForwardParams {
  producer: Producer;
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
}

/**
 * Republish a failed message to the DLQ or a retry topic, retrying the
 * publish with backoff. Keeps the original bytes/headers as-is and adds
 * failure metadata as extra headers (x-origin-*, x-exception-message,
 * x-failed-at) so the record stays directly replayable to the source topic.
 *
 * @throws {Error} If every attempt fails. Callers must not swallow that,
 *   since returning normally here is what commits the offset in kafkajs.
 * @throws heartbeat()'s error if the group rebalances between attempts.
 */
export async function forwardFailedMessage(params: ForwardParams): Promise<void> {
  const { producer, destination, sourceTopic, partition, message, error, logger } = params;
  // Keep the first origin when a message moves through retry topics.
  const originHeaders = toStringHeaders(message.headers);
  const isFromRetryTopic = "x-origin-topic" in originHeaders;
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
      await producer.publish({
        topic: destination,
        messages: [
          {
            // Raw bytes: decoding a binary key would change its partition on replay.
            key: message.key,
            value: message.value,
            headers: {
              ...originHeaders,
              ...(isFromRetryTopic
                ? {}
                : {
                    "x-origin-topic": sourceTopic,
                    "x-origin-partition": String(partition),
                    "x-origin-offset": message.offset,
                  }),
              "x-exception-message": String(error),
              "x-failed-at": String(Date.now()),
              ...params.headers,
            },
          },
        ],
      });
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
        await sleep(jitter ? withJitter(delayMs) : delayMs);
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
