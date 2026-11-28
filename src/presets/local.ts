import type { Preset } from "../connection/types.js";
import { DEFAULT_TOPIC_REPLICATION_FACTOR, LOCAL_PRESET_BROKERS, LOCAL_PRESET_PARTITIONS } from "../shared/defaults.js";
import { type Bootstrap, optionalPositiveInt, toBrokers } from "./internal.js";

/** Options for {@link local}. */
export interface LocalPresetOptions {
  /** Broker `host:port` list (array or comma-separated). Default `["localhost:9092"]`. */
  brokers?: Bootstrap | undefined;
  /** Partitions for new topics. Default 3. */
  partitions?: number | undefined;
}

/**
 * A dev broker without TLS or SASL, e.g. the docker compose KRaft broker.
 * New topics get 3 partitions and the broker's default replication factor
 * (-1, so 1 on a single broker). Capabilities: all allowed.
 *
 * @throws {Error} If `brokers` is empty or `partitions` is not a positive integer.
 */
export function local(options: LocalPresetOptions = {}): Preset {
  const brokers =
    options.brokers === undefined ? [...LOCAL_PRESET_BROKERS] : toBrokers("local", "brokers", options.brokers);
  return {
    name: "local",
    brokers,
    topicDefaults: {
      partitions: optionalPositiveInt("local", "partitions", options.partitions) ?? LOCAL_PRESET_PARTITIONS,
      replicationFactor: DEFAULT_TOPIC_REPLICATION_FACTOR,
    },
  };
}
