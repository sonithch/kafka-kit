import type { ConsumerOptions } from "./types.js";
import { isNonBlankString } from "../shared/validate.js";

/** Default DLQ name for `topic`, e.g. `orders.created.dlq`. */
export function defaultDlqTopic(topic: string): string {
  return `${topic}.dlq`;
}

/**
 * The DLQ a consumer forwards to: `dlqTopic` if set, `${topic}.dlq` if
 * omitted, or undefined when `dlqTopic` is `false` (no DLQ).
 *
 * @throws {Error} If `dlqTopic` is a blank string or another non-topic value.
 */
export function resolveDlqTopic(options: Pick<ConsumerOptions, "topic" | "dlqTopic">): string | undefined {
  const { dlqTopic } = options;
  if (dlqTopic === false) return undefined;
  if (dlqTopic === undefined) return defaultDlqTopic(options.topic);
  if (isNonBlankString(dlqTopic)) return dlqTopic;
  throw new Error(`kafka-kit: dlqTopic must be a non-empty topic name or false (topic '${options.topic}')`);
}
