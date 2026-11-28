import type { Preset } from "../../connection/types.js";
import { CLOUD_CONNECTION_TIMEOUT_MS, MSK_SCRAM_PORTS } from "../../shared/defaults.js";
import { type Bootstrap, requireOptions, requireString, toBrokers } from "../internal.js";
import { portWarning } from "./ports.js";

const NAME = "mskScram";

/** Options for {@link mskScram}. */
export interface MskScramPresetOptions {
  /** SASL/SCRAM bootstrap brokers (ports 9096 private, 9196 public). */
  brokers: Bootstrap;
  /** User name from the Secrets Manager secret (its name must start with "AmazonMSK_"). */
  username: string;
  /** Password from the Secrets Manager secret. */
  password: string;
}

/**
 * Amazon MSK with SASL/SCRAM-SHA-512 over TLS and a 10000 ms connection
 * timeout. Capabilities: all allowed. Adds a `warnings` entry when a broker
 * port is not 9096 or 9196.
 *
 * @throws {Error} Naming the missing field. The message never contains the password.
 */
export function mskScram(options: MskScramPresetOptions): Preset {
  const o = requireOptions(NAME, options);
  const brokers = toBrokers(NAME, "brokers", o.brokers);
  const username = requireString(NAME, "username", o.username);
  const password = requireString(NAME, "password", o.password);
  const warning = portWarning(NAME, brokers, MSK_SCRAM_PORTS, "SASL/SCRAM");
  return {
    name: NAME,
    brokers,
    ssl: true,
    sasl: { mechanism: "scram-sha-512", username, password },
    client: { connectionTimeout: CLOUD_CONNECTION_TIMEOUT_MS },
    ...(warning === undefined ? {} : { warnings: [warning] }),
  };
}
