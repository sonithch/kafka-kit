import { CompressionTypes, type KafkaConfig } from "kafkajs";
import type { KafkaServiceOptions } from "../service/types.js";
import type { Capabilities, ClientTuning, ConsumerTuning, Preset, ProducerTuning } from "./types.js";
import {
  PRESET_NAME_CUSTOM,
  PRODUCER_MAX_IN_FLIGHT_REQUESTS,
  PRODUCER_MAX_IN_FLIGHT_REQUESTS_NON_IDEMPOTENT,
} from "../shared/defaults.js";
import { DEFAULT_CAPABILITIES } from "../shared/codecs.js";
import { getBrokerList } from "../client/brokers.js";

/** Connection settings for createKafkaClient(). */
export interface ResolvedClientConfig {
  ssl: KafkaConfig["ssl"] | undefined;
  sasl: KafkaConfig["sasl"] | undefined;
  /** Validated: starts with ",". */
  clientIdSuffix: string | undefined;
  /** Only the keys that are set. */
  tuning: ClientTuning;
}

/** KafkaServiceOptions and the preset merged into the values each core module needs. */
export interface ResolvedConfig {
  /** `preset.name`, or "custom" when there is no preset. Used in logs and errors. */
  presetName: string;
  /** Undefined with a caller-supplied `kafka` client. */
  brokers: readonly string[] | undefined;
  /** Undefined with a caller-supplied `kafka` client: its connection is the caller's. */
  clientConfig: ResolvedClientConfig | undefined;
  producer: Required<Pick<ProducerTuning, "idempotent" | "maxInFlightRequests">> &
    Pick<ProducerTuning, "metadataMaxAge">;
  /** Only the keys that are set. */
  consumer: ConsumerTuning;
  defaultCompression: CompressionTypes;
  /** Only the keys that are set. */
  topicDefaults: { partitions?: number; replicationFactor?: number };
  capabilities: Capabilities;
  warnings: readonly string[];
}

/** kafkajs's CompressionTypes has no reverse mapping, so build one for error messages. */
const CODEC_NAMES = new Map<number, string>(
  Object.entries(CompressionTypes).map(([name, value]) => [value as number, name])
);

/**
 * Merge `options` with `options.preset`. Precedence: explicit option >
 * env var (`KAFKA_BROKERS` only here; `KAFKA_PARTITIONS` and
 * `KAFKA_REPLICATION_FACTOR` in getTopicConfig()) > preset > built-in default.
 * With a caller-supplied `kafka`, the preset's connection fields (brokers,
 * ssl, sasl, client tuning, clientIdSuffix) are ignored; its capabilities,
 * topic defaults and producer/consumer tuning still apply.
 *
 * @throws {Error} Naming the preset: no usable brokers, a codec the cluster does
 *   not allow, `idempotent: true` on a cluster without idempotence, or a bad clientIdSuffix.
 *   Messages never include ssl or sasl values.
 */
export function resolveConfig(options: KafkaServiceOptions): ResolvedConfig {
  const preset = options.preset;
  const presetName = preset?.name ?? PRESET_NAME_CUSTOM;
  const capabilities: Capabilities = { ...DEFAULT_CAPABILITIES, ...pickDefined(preset?.capabilities ?? {}) };
  const byo = options.kafka !== undefined;

  return {
    presetName,
    brokers: byo ? undefined : resolveBrokers(options.brokers, preset),
    clientConfig: byo ? undefined : resolveClient(options, preset, presetName),
    producer: resolveProducer(options, preset, capabilities, presetName),
    consumer: pickDefined(preset?.consumer ?? {}),
    defaultCompression: resolveCompression(options, preset, capabilities, presetName),
    topicDefaults: pickDefined(preset?.topicDefaults ?? {}),
    capabilities,
    warnings: [...(preset?.warnings ?? [])],
  };
}

/** A copy of `value` without the keys whose value is undefined. */
export function pickDefined<T extends object>(value: T): { [K in keyof T]?: Exclude<T[K], undefined> } {
  return Object.fromEntries(Object.entries(value).filter(([, v]) => v !== undefined)) as {
    [K in keyof T]?: Exclude<T[K], undefined>;
  };
}

function resolveBrokers(brokers: string[] | undefined, preset: Preset | undefined): string[] {
  if (!preset) return getBrokerList(brokers);
  try {
    return getBrokerList(brokers, preset.brokers);
  } catch (err) {
    const reason = err instanceof Error ? err.message.replace(/^kafka-kit: /, "") : String(err);
    throw new Error(`kafka-kit: preset '${preset.name}': ${reason}`, { cause: err });
  }
}

function resolveClient(
  options: KafkaServiceOptions,
  preset: Preset | undefined,
  presetName: string
): ResolvedClientConfig {
  const suffix = preset?.clientIdSuffix;
  if (suffix !== undefined && !suffix.startsWith(",")) {
    throw new Error(
      `kafka-kit: preset '${presetName}' has an invalid clientIdSuffix '${suffix}'; it must start with ","`
    );
  }
  return {
    ssl: options.ssl ?? preset?.ssl,
    sasl: options.sasl ?? preset?.sasl,
    clientIdSuffix: suffix,
    tuning: pickDefined(preset?.client ?? {}),
  };
}

function resolveProducer(
  options: KafkaServiceOptions,
  preset: Preset | undefined,
  capabilities: Capabilities,
  presetName: string
): ResolvedConfig["producer"] {
  const tuning = pickDefined(preset?.producer ?? {});
  const idempotent = options.idempotent ?? tuning.idempotent ?? capabilities.idempotence;
  if (idempotent && !capabilities.idempotence) {
    throw new Error(
      `kafka-kit: preset '${presetName}' does not support the idempotent producer; set idempotent: false`
    );
  }
  const maxInFlightRequests =
    tuning.maxInFlightRequests ??
    (idempotent ? PRODUCER_MAX_IN_FLIGHT_REQUESTS : PRODUCER_MAX_IN_FLIGHT_REQUESTS_NON_IDEMPOTENT);
  return { ...tuning, idempotent, maxInFlightRequests };
}

function resolveCompression(
  options: KafkaServiceOptions,
  preset: Preset | undefined,
  capabilities: Capabilities,
  presetName: string
): CompressionTypes {
  const codec = options.defaultCompression ?? preset?.defaultCompression ?? CompressionTypes.None;
  if (!capabilities.codecs.includes(codec)) {
    const allowed = capabilities.codecs.map(codecName).join(", ");
    throw new Error(
      `kafka-kit: preset '${presetName}' does not support ${codecName(codec)} compression; allowed: ${allowed}`
    );
  }
  return codec;
}

function codecName(codec: CompressionTypes): string {
  return CODEC_NAMES.get(codec) ?? String(codec);
}
