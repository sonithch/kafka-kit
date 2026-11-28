import type { KafkaConfig } from "kafkajs";
import type { Preset } from "../connection/types.js";
import { MAX_TCP_PORT } from "../shared/defaults.js";
import { aiven } from "./aiven.js";
import { azureEventHubs } from "./azure-event-hubs.js";
import { confluentCloud } from "./confluent-cloud.js";
import { type EnvPresetFactory, type PresetEnv, envBoolean, envChoice, envValue, requireEnv } from "./env.js";
import { type ScramMechanism, passwordSasl, toBrokers } from "./internal.js";
import { readPem } from "./files.js";
import { local } from "./local.js";
import { redpandaCloud } from "./redpanda-cloud.js";
import { type StrimziAuth, strimzi } from "./strimzi.js";
import { warpstream } from "./warpstream.js";

const SCRAM: readonly ScramMechanism[] = ["scram-sha-256", "scram-sha-512"];
const SASL_MECHANISMS = ["plain", ...SCRAM] as const;
const MSK_HINT = "import { mskEnvPresets } from 'kafka-kit-js/presets/msk' and pass fromEnv({ extend: mskEnvPresets })";

/** Options for {@link fromEnv}. */
export interface FromEnvOptions {
  /** Where to read env vars. Default `process.env`. */
  env?: PresetEnv | undefined;
  /** Extra `KAFKA_PRESET` values, e.g. `mskEnvPresets`. An entry with a built-in name replaces the built-in. */
  extend?: Readonly<Record<string, EnvPresetFactory>> | undefined;
}

/** A PEM env var pair (`<base>` text with `\n` escapes allowed, or `<base>_FILE` path) as preset inputs. */
function envPem(env: PresetEnv, base: string): { value?: string; file?: string } {
  const value = envValue(env, base);
  const file = envValue(env, `${base}_FILE`);
  if (value !== undefined && file !== undefined) throw new Error(`kafka-kit: set ${base} or ${base}_FILE, not both`);
  if (value !== undefined) return { value: value.includes("\n") ? value : value.replaceAll("\\n", "\n") };
  return file === undefined ? {} : { file };
}

const hasPem = (pem: { value?: string; file?: string }) => pem.value !== undefined || pem.file !== undefined;

const BUILT_IN: Readonly<Record<string, EnvPresetFactory>> = {
  generic,
  local: (env) => local({ brokers: envValue(env, "KAFKA_BROKERS") }),
  "confluent-cloud": (env) =>
    confluentCloud({
      bootstrap: requireEnv(env, "KAFKA_BROKERS", "confluent-cloud"),
      apiKey: requireEnv(env, "KAFKA_USERNAME", "confluent-cloud"),
      apiSecret: requireEnv(env, "KAFKA_PASSWORD", "confluent-cloud"),
    }),
  "redpanda-cloud": (env) =>
    redpandaCloud({
      bootstrap: requireEnv(env, "KAFKA_BROKERS", "redpanda-cloud"),
      username: requireEnv(env, "KAFKA_USERNAME", "redpanda-cloud"),
      password: requireEnv(env, "KAFKA_PASSWORD", "redpanda-cloud"),
      mechanism: envChoice(env, "KAFKA_SASL_MECHANISM", SCRAM),
    }),
  aiven: aivenFromEnv,
  strimzi: strimziFromEnv,
  "azure-event-hubs": (env) =>
    azureEventHubs({ connectionString: requireEnv(env, "KAFKA_CONNECTION_STRING", "azure-event-hubs") }),
  warpstream: (env) => {
    const username = envValue(env, "KAFKA_USERNAME");
    return warpstream({
      bootstrap: requireEnv(env, "KAFKA_BROKERS", "warpstream"),
      availabilityZone: envValue(env, "KAFKA_AVAILABILITY_ZONE"),
      idempotent: envBoolean(env, "KAFKA_IDEMPOTENT"),
      sasl:
        username === undefined ? undefined : { username, password: requireEnv(env, "KAFKA_PASSWORD", "warpstream") },
      tls: envBoolean(env, "KAFKA_SSL"),
    });
  },
};

/**
 * Pick and build a preset from env vars, so one image runs in any environment.
 * `KAFKA_PRESET` selects it: local, confluent-cloud, redpanda-cloud, aiven,
 * strimzi, azure-event-hubs, warpstream, generic, or a key of `extend`
 * (msk-iam and msk-scram come from `mskEnvPresets` in kafka-kit-js/presets/msk).
 *
 * Shared env vars: KAFKA_BROKERS (comma-separated), KAFKA_USERNAME,
 * KAFKA_PASSWORD, KAFKA_SASL_MECHANISM, KAFKA_SSL (true/false),
 * KAFKA_CA / KAFKA_CA_FILE, KAFKA_CERT / KAFKA_CERT_FILE, KAFKA_KEY / KAFKA_KEY_FILE
 * (PEM text may use `\n` escapes). Provider env vars: KAFKA_CONNECTION_STRING
 * (azure-event-hubs); KAFKA_STRIMZI_CLUSTER, KAFKA_STRIMZI_NAMESPACE,
 * KAFKA_STRIMZI_PORT, KAFKA_PASSWORD_FILE (strimzi); KAFKA_AVAILABILITY_ZONE,
 * KAFKA_IDEMPOTENT (warpstream). Values are trimmed.
 *
 * Without `KAFKA_PRESET` (or with `generic`) it returns a `generic` preset:
 * KAFKA_BROKERS, TLS when KAFKA_SSL=true or a PEM var is set, and SASL when
 * KAFKA_USERNAME is set (KAFKA_SASL_MECHANISM is then required).
 *
 * @throws {Error} Naming the missing or bad env var, or listing the valid
 *   KAFKA_PRESET values. The message never contains a secret.
 */
export function fromEnv(options: FromEnvOptions = {}): Preset {
  const env = options.env ?? process.env;
  const factories = { ...BUILT_IN, ...options.extend };
  const name = envValue(env, "KAFKA_PRESET")?.toLowerCase() ?? "generic";
  const factory = Object.hasOwn(factories, name) ? factories[name] : undefined;
  if (factory !== undefined) return factory(env);
  if (name === "msk-iam" || name === "msk-scram") {
    throw new Error(`kafka-kit: KAFKA_PRESET=${name} needs the MSK presets: ${MSK_HINT}`);
  }
  const valid = Object.keys(factories).sort().join(", ");
  throw new Error(
    `kafka-kit: unknown KAFKA_PRESET '${name}'; valid values: ${valid} (for msk-iam or msk-scram, ${MSK_HINT})`
  );
}

function generic(env: PresetEnv): Preset {
  const brokers = envValue(env, "KAFKA_BROKERS");
  const pems = { ca: envPem(env, "KAFKA_CA"), cert: envPem(env, "KAFKA_CERT"), key: envPem(env, "KAFKA_KEY") };
  const sslFlag = envBoolean(env, "KAFKA_SSL");
  const anyPem = Object.values(pems).some(hasPem);
  if (sslFlag === false && anyPem)
    throw new Error("kafka-kit: KAFKA_SSL=false conflicts with KAFKA_CA/KAFKA_CERT/KAFKA_KEY");

  let ssl: KafkaConfig["ssl"];
  if (anyPem) {
    ssl = {};
    for (const [field, pem] of Object.entries(pems)) {
      const text = readPem("fromEnv", field, pem.value, pem.file);
      if (text !== undefined) ssl[field as keyof typeof pems] = text;
    }
  } else if (sslFlag === true) {
    ssl = true;
  }

  const username = envValue(env, "KAFKA_USERNAME");
  const password = envValue(env, "KAFKA_PASSWORD");
  let sasl: KafkaConfig["sasl"];
  if (username !== undefined || password !== undefined) {
    if (username === undefined) throw new Error("kafka-kit: env var KAFKA_PASSWORD needs KAFKA_USERNAME");
    const mechanism = envChoice(env, "KAFKA_SASL_MECHANISM", SASL_MECHANISMS);
    if (mechanism === undefined) {
      throw new Error(`kafka-kit: KAFKA_USERNAME needs KAFKA_SASL_MECHANISM (${SASL_MECHANISMS.join(", ")})`);
    }
    sasl = passwordSasl(mechanism, username, requireEnv(env, "KAFKA_PASSWORD", "generic"));
  }
  return {
    name: "generic",
    ...(brokers === undefined ? {} : { brokers: toBrokers("fromEnv", "KAFKA_BROKERS", brokers) }),
    ...(ssl === undefined ? {} : { ssl }),
    ...(sasl === undefined ? {} : { sasl }),
  };
}

function aivenFromEnv(env: PresetEnv): Preset {
  const ca = envPem(env, "KAFKA_CA");
  const cert = envPem(env, "KAFKA_CERT");
  const key = envPem(env, "KAFKA_KEY");
  const username = envValue(env, "KAFKA_USERNAME");
  if (!hasPem(ca)) throw new Error("kafka-kit: KAFKA_PRESET=aiven requires the env var KAFKA_CA or KAFKA_CA_FILE");
  const mtls = hasPem(cert) || hasPem(key);
  if (mtls && username !== undefined) {
    throw new Error(
      "kafka-kit: KAFKA_PRESET=aiven takes KAFKA_CERT/KAFKA_KEY (mTLS) or KAFKA_USERNAME (SASL), not both"
    );
  }
  if (mtls && !hasPem(cert))
    throw new Error("kafka-kit: KAFKA_PRESET=aiven requires KAFKA_CERT or KAFKA_CERT_FILE with KAFKA_KEY");
  if (mtls && !hasPem(key))
    throw new Error("kafka-kit: KAFKA_PRESET=aiven requires KAFKA_KEY or KAFKA_KEY_FILE with KAFKA_CERT");
  if (!mtls && username === undefined) {
    throw new Error(
      "kafka-kit: KAFKA_PRESET=aiven requires KAFKA_CERT and KAFKA_KEY (mTLS) or KAFKA_USERNAME and KAFKA_PASSWORD"
    );
  }
  return aiven({
    bootstrap: requireEnv(env, "KAFKA_BROKERS", "aiven"),
    ca: ca.value,
    caFile: ca.file,
    cert: cert.value,
    certFile: cert.file,
    key: key.value,
    keyFile: key.file,
    sasl:
      username === undefined
        ? undefined
        : {
            username,
            password: requireEnv(env, "KAFKA_PASSWORD", "aiven"),
            mechanism: envChoice(env, "KAFKA_SASL_MECHANISM", SCRAM),
          },
  });
}

function strimziFromEnv(env: PresetEnv): Preset {
  const brokers = envValue(env, "KAFKA_BROKERS");
  const cluster = envValue(env, "KAFKA_STRIMZI_CLUSTER");
  const namespace = envValue(env, "KAFKA_STRIMZI_NAMESPACE");
  if (brokers === undefined && (cluster === undefined || namespace === undefined)) {
    throw new Error(
      "kafka-kit: KAFKA_PRESET=strimzi requires the env var KAFKA_BROKERS, or KAFKA_STRIMZI_CLUSTER and KAFKA_STRIMZI_NAMESPACE"
    );
  }
  const portText = envValue(env, "KAFKA_STRIMZI_PORT");
  const port = portText === undefined ? undefined : Number(portText);
  if (port !== undefined && !(Number.isInteger(port) && port >= 1 && port <= MAX_TCP_PORT)) {
    throw new Error("kafka-kit: env var KAFKA_STRIMZI_PORT must be a port number");
  }
  const ca = envPem(env, "KAFKA_CA");
  return strimzi({
    ...(brokers === undefined ? { cluster, namespace, port } : { bootstrap: brokers }),
    tls: envBoolean(env, "KAFKA_SSL"),
    ca: ca.value,
    caFile: ca.file,
    auth: strimziAuth(env),
  });
}

function strimziAuth(env: PresetEnv): StrimziAuth {
  const cert = envPem(env, "KAFKA_CERT");
  const key = envPem(env, "KAFKA_KEY");
  if (hasPem(cert) || hasPem(key)) {
    return { type: "tls", cert: cert.value, certFile: cert.file, key: key.value, keyFile: key.file };
  }
  const username = envValue(env, "KAFKA_USERNAME");
  if (username === undefined) return { type: "none" };
  const password = envValue(env, "KAFKA_PASSWORD");
  const passwordFile = envValue(env, "KAFKA_PASSWORD_FILE");
  if (password !== undefined && passwordFile !== undefined) {
    throw new Error("kafka-kit: set KAFKA_PASSWORD or KAFKA_PASSWORD_FILE, not both");
  }
  if (password === undefined && passwordFile === undefined) {
    throw new Error(
      "kafka-kit: KAFKA_PRESET=strimzi requires KAFKA_PASSWORD or KAFKA_PASSWORD_FILE with KAFKA_USERNAME"
    );
  }
  return { type: "scram-sha-512", username, password, passwordFile };
}
