import { X509Certificate } from "node:crypto";
import type { SASLOptions } from "kafkajs";
import type { Preset } from "../connection/types.js";
import { AIVEN_CERT_EXPIRY_WARNING_MS, CLOUD_CONNECTION_TIMEOUT_MS } from "../shared/defaults.js";
import {
  type Bootstrap,
  type ScramMechanism,
  fail,
  oneOf,
  passwordSasl,
  requireOptions,
  requireString,
  toBrokers,
} from "./internal.js";
import { readPem } from "./files.js";

const NAME = "aiven";
const MECHANISMS: readonly ScramMechanism[] = ["scram-sha-256", "scram-sha-512"];

/** SASL/SCRAM credentials for {@link aiven}. */
export interface AivenSaslOptions {
  /** Service user name, e.g. "avnadmin". */
  username: string;
  /** Service user password. */
  password: string;
  /** SCRAM variant. Default "scram-sha-256". */
  mechanism?: ScramMechanism | undefined;
}

/**
 * Options for {@link aiven}. Each PEM input takes the PEM text (`ca`) or a
 * file path (`caFile`), not both. Pass `cert` + `key` (mTLS) or `sasl`, not both.
 */
export interface AivenPresetOptions {
  /** Service URI host:port. Aiven uses a different port for SASL than for mTLS; copy the one for your auth method. */
  bootstrap: Bootstrap;
  /** Project CA certificate (ca.pem), as PEM text. */
  ca?: string | undefined;
  /** Path to the project CA certificate. */
  caFile?: string | undefined;
  /** Client (access) certificate for mTLS, as PEM text. */
  cert?: string | undefined;
  /** Path to the client certificate. */
  certFile?: string | undefined;
  /** Client (access) key for mTLS, as PEM text. */
  key?: string | undefined;
  /** Path to the client key. */
  keyFile?: string | undefined;
  /** SASL/SCRAM credentials, instead of mTLS. */
  sasl?: AivenSaslOptions | undefined;
}

/**
 * Aiven for Apache Kafka: TLS with the project CA, plus mTLS (client cert and
 * key) or SASL/SCRAM, and a 10000 ms connection timeout. Capabilities: all allowed.
 * PEM files are read once, when this function is called.
 *
 * Adds a `warnings` entry when the mTLS client certificate expires within 30
 * days (or has expired).
 *
 * Open facts to verify: SCRAM-SHA-256 as the default mechanism.
 *
 * @throws {Error} Naming the missing or conflicting field, or an unreadable file.
 *   The message never contains a key, certificate or password.
 */
export function aiven(options: AivenPresetOptions): Preset {
  const o = requireOptions(NAME, options);
  const brokers = toBrokers(NAME, "bootstrap", o.bootstrap);
  const ca = readPem(NAME, "ca", o.ca, o.caFile);
  if (ca === undefined) fail(NAME, "requires 'ca' or 'caFile' (the project CA certificate)");
  const cert = readPem(NAME, "cert", o.cert, o.certFile);
  const key = readPem(NAME, "key", o.key, o.keyFile);
  const client = { connectionTimeout: CLOUD_CONNECTION_TIMEOUT_MS };

  if (cert === undefined && key === undefined) {
    if (o.sasl === undefined) fail(NAME, "requires 'cert' and 'key' (mTLS) or 'sasl' (SCRAM)");
    return { name: NAME, brokers, ssl: { ca }, sasl: scram(o.sasl), client };
  }
  if (o.sasl !== undefined) fail(NAME, "takes 'cert'/'key' (mTLS) or 'sasl', not both");
  if (cert === undefined) fail(NAME, "requires 'cert' or 'certFile' with 'key'");
  if (key === undefined) fail(NAME, "requires 'key' or 'keyFile' with 'cert'");

  const warning = expiryWarning(cert);
  return {
    name: NAME,
    brokers,
    ssl: { ca, cert, key },
    client,
    ...(warning === undefined ? {} : { warnings: [warning] }),
  };
}

function scram(sasl: AivenSaslOptions): SASLOptions {
  return passwordSasl(
    oneOf(NAME, "sasl.mechanism", sasl.mechanism, MECHANISMS, "scram-sha-256"),
    requireString(NAME, "sasl.username", sasl.username),
    requireString(NAME, "sasl.password", sasl.password)
  );
}

/** A warning when the certificate expires within AIVEN_CERT_EXPIRY_WARNING_MS. */
function expiryWarning(pem: string): string | undefined {
  let validTo: string;
  try {
    validTo = new X509Certificate(pem).validTo;
  } catch {
    // No cause: the parser error is not needed and must not carry PEM content.
    return fail(NAME, "'cert' is not a valid PEM certificate");
  }
  const msLeft = Date.parse(validTo) - Date.now();
  if (msLeft >= AIVEN_CERT_EXPIRY_WARNING_MS) return undefined;
  const state = msLeft <= 0 ? "expired" : "expires";
  return `kafka-kit: aiven() client certificate ${state} on ${validTo}; download a new access certificate from the Aiven console`;
}
