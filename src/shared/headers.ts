/** Header names kafka-kit writes on records. Changing one breaks replay and DLQ tooling. */

/** Stable id of a published message (UUID v4). Retry and DLQ forwards keep it; dedup reads it. */
export const EVENT_ID_HEADER = "x-event-id";

/** Topic the message was first consumed from, set on its first retry or DLQ forward. */
export const ORIGIN_TOPIC_HEADER = "x-origin-topic";
/** Partition of the first consumed copy. */
export const ORIGIN_PARTITION_HEADER = "x-origin-partition";
/** Offset of the first consumed copy. */
export const ORIGIN_OFFSET_HEADER = "x-origin-offset";
