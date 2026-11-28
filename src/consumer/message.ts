import type { KafkaMessage } from "kafkajs";
import type { ConsumedMessage } from "./types.js";

/** Flatten kafkajs's `Buffer | string | (Buffer|string)[]` header values to plain strings. */
export function toStringHeaders(headers?: KafkaMessage["headers"]): Record<string, string> {
  const result: Record<string, string> = {};
  for (const [key, value] of Object.entries(headers ?? {})) {
    if (value === undefined) continue;
    result[key] = Array.isArray(value) ? value.map(String).join(",") : String(value);
  }
  return result;
}

export function toConsumedMessage(message: KafkaMessage): ConsumedMessage {
  return {
    key: message.key?.toString() ?? null,
    headers: toStringHeaders(message.headers),
    offset: message.offset,
    timestamp: message.timestamp,
  };
}
