import type { Preset } from "../connection/types.js";
import {
  CLOUD_CONNECTION_TIMEOUT_MS,
  CONFLUENT_CLOUD_PARTITIONS,
  CONFLUENT_CLOUD_REPLICATION_FACTOR,
} from "../shared/defaults.js";
import { type Bootstrap, requireOptions, requireString, toBrokers } from "./internal.js";

const NAME = "confluentCloud";

/** Options for {@link confluentCloud}. */
export interface ConfluentCloudPresetOptions {
  /** Bootstrap server(s), e.g. "pkc-xxxx.us-east-1.aws.confluent.cloud:9092". */
  bootstrap: Bootstrap;
  /** Cluster API key (the SASL username). */
  apiKey: string;
  /** Cluster API secret (the SASL password). */
  apiSecret: string;
}

/**
 * Confluent Cloud with a cluster API key: SASL/PLAIN over TLS and a 10000 ms
 * connection timeout. New topics get 6 partitions and replication factor 3.
 * Capabilities: all allowed.
 *
 * Open facts to verify: 6 partitions is a kafka-kit choice (the Confluent CLI
 * default); whether Confluent Cloud accepts replication factor -1 (3 is safe).
 * OAUTHBEARER is not supported yet.
 *
 * @throws {Error} Naming the missing field. The message never contains the key or secret.
 */
export function confluentCloud(options: ConfluentCloudPresetOptions): Preset {
  const o = requireOptions(NAME, options);
  const brokers = toBrokers(NAME, "bootstrap", o.bootstrap);
  const username = requireString(NAME, "apiKey", o.apiKey);
  const password = requireString(NAME, "apiSecret", o.apiSecret);
  return {
    name: NAME,
    brokers,
    ssl: true,
    sasl: { mechanism: "plain", username, password },
    client: { connectionTimeout: CLOUD_CONNECTION_TIMEOUT_MS },
    topicDefaults: { partitions: CONFLUENT_CLOUD_PARTITIONS, replicationFactor: CONFLUENT_CLOUD_REPLICATION_FACTOR },
  };
}
