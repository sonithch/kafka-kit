import type { TopicConfig } from "./types.js";
import type { Preset } from "../connection/types.js";
import { DEFAULT_TOPIC_PARTITIONS, DEFAULT_TOPIC_REPLICATION_FACTOR } from "../shared/defaults.js";

/** Partitions and replication factor from a preset (`Preset.topicDefaults`). */
export type TopicDefaults = NonNullable<Preset["topicDefaults"]>;

/**
 * Resolve partition/replication-factor for a topic, in priority order:
 * explicit `overrides` > `KAFKA_PARTITIONS`/`KAFKA_REPLICATION_FACTOR` env vars >
 * `presetDefaults` (a preset's `topicDefaults`) > built-in defaults.
 * An unset or empty env var falls through to the next source.
 *
 * @throws {Error} If a value is set but invalid: partitions must be a positive
 *   integer, replication factor a positive integer or -1 (broker default).
 */
export function getTopicConfig(
  topic: string,
  overrides?: Partial<TopicConfig>,
  presetDefaults?: TopicDefaults
): { partitions: number; replicationFactor: number } {
  const partitions =
    overrides?.partitions ?? fromEnv("KAFKA_PARTITIONS") ?? presetDefaults?.partitions ?? DEFAULT_TOPIC_PARTITIONS;
  const replicationFactor =
    overrides?.replicationFactor ??
    fromEnv("KAFKA_REPLICATION_FACTOR") ??
    presetDefaults?.replicationFactor ??
    DEFAULT_TOPIC_REPLICATION_FACTOR;

  if (!isPositiveInt(partitions)) {
    throw new Error(
      `kafka-kit: invalid partitions ${String(partitions)} for topic '${topic}'; expected a positive integer`
    );
  }
  if (!isPositiveInt(replicationFactor) && replicationFactor !== -1) {
    throw new Error(
      `kafka-kit: invalid replicationFactor ${String(replicationFactor)} for topic '${topic}'; ` +
        "expected a positive integer or -1 (broker default)"
    );
  }
  return { partitions, replicationFactor };
}

/** NaN for a non-numeric value, so validation reports it instead of silently using the default. */
function fromEnv(name: string): number | undefined {
  const raw = process.env[name]?.trim();
  return raw ? Number(raw) : undefined;
}

function isPositiveInt(value: number): boolean {
  return Number.isInteger(value) && value > 0;
}
