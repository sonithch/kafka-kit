import type { Preset } from "../connection/types.js";
import { CLOUD_CONNECTION_TIMEOUT_MS, DEFAULT_TOPIC_REPLICATION_FACTOR } from "../shared/defaults.js";
import {
  type Bootstrap,
  type ScramMechanism,
  oneOf,
  passwordSasl,
  requireOptions,
  requireString,
  toBrokers,
} from "./internal.js";

const NAME = "redpandaCloud";
const MECHANISMS: readonly ScramMechanism[] = ["scram-sha-256", "scram-sha-512"];

/** Options for {@link redpandaCloud}. */
export interface RedpandaCloudPresetOptions {
  /** Bootstrap server(s), e.g. "seed-xxxx.cluster.redpanda.com:9092". */
  bootstrap: Bootstrap;
  /** SASL user name. */
  username: string;
  /** SASL password. */
  password: string;
  /** SCRAM variant. Default "scram-sha-256". */
  mechanism?: ScramMechanism | undefined;
}

/**
 * Redpanda Cloud (Dedicated, BYOC or Serverless) with a SASL/SCRAM user over
 * TLS (public CA, so no `ca` is needed) and a 10000 ms connection timeout.
 * New topics use the cluster's replication factor (-1). Capabilities: all allowed.
 *
 * Open facts to verify: Serverless partition limits. mTLS is not supported yet.
 *
 * @throws {Error} Naming the missing or bad field. The message never contains the password.
 */
export function redpandaCloud(options: RedpandaCloudPresetOptions): Preset {
  const o = requireOptions(NAME, options);
  const brokers = toBrokers(NAME, "bootstrap", o.bootstrap);
  const username = requireString(NAME, "username", o.username);
  const password = requireString(NAME, "password", o.password);
  const mechanism = oneOf(NAME, "mechanism", o.mechanism, MECHANISMS, "scram-sha-256");
  return {
    name: NAME,
    brokers,
    ssl: true,
    sasl: passwordSasl(mechanism, username, password),
    client: { connectionTimeout: CLOUD_CONNECTION_TIMEOUT_MS },
    topicDefaults: { replicationFactor: DEFAULT_TOPIC_REPLICATION_FACTOR },
  };
}
