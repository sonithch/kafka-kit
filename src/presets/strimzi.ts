import type { KafkaConfig } from "kafkajs";
import type { Preset } from "../connection/types.js";
import { DEFAULT_TOPIC_REPLICATION_FACTOR, STRIMZI_DEFAULT_PORT } from "../shared/defaults.js";
import {
  type Bootstrap,
  fail,
  optionalBoolean,
  optionalPositiveInt,
  optionalString,
  requireOptions,
  requireString,
  toBrokers,
} from "./internal.js";
import { readPem, readSecretFile } from "./files.js";

const NAME = "strimzi";
const MAX_PORT = 65_535;

/** mTLS with a `type: tls` KafkaUser. Each PEM takes the text or a file path, not both. */
export interface StrimziTlsAuth {
  type: "tls";
  /** User certificate (user.crt) as PEM text. */
  cert?: string | undefined;
  /** Path to user.crt, e.g. a mounted KafkaUser Secret. */
  certFile?: string | undefined;
  /** User key (user.key) as PEM text. */
  key?: string | undefined;
  /** Path to user.key. */
  keyFile?: string | undefined;
}

/** SASL/SCRAM-SHA-512 with a `type: scram-sha-512` KafkaUser. Pass `password` or `passwordFile`. */
export interface StrimziScramAuth {
  type: "scram-sha-512";
  /** KafkaUser name. */
  username: string;
  /** The `password` key of the KafkaUser Secret. */
  password?: string | undefined;
  /** Path to the mounted `password` key. A trailing newline is dropped. */
  passwordFile?: string | undefined;
}

/** No client authentication. */
export interface StrimziNoAuth {
  type: "none";
}

/** How the client authenticates to a Strimzi listener. */
export type StrimziAuth = StrimziTlsAuth | StrimziScramAuth | StrimziNoAuth;

/** Options for {@link strimzi}. Pass `bootstrap`, or `cluster` + `namespace`. */
export interface StrimziPresetOptions {
  /** Bootstrap address(es). Use for listeners outside the cluster. */
  bootstrap?: Bootstrap | undefined;
  /** Kafka resource name; with `namespace` gives `<cluster>-kafka-bootstrap.<namespace>.svc:<port>`. */
  cluster?: string | undefined;
  /** Namespace of the Kafka resource. */
  namespace?: string | undefined;
  /** Listener port for the derived address. Default 9093 (the TLS listener). */
  port?: number | undefined;
  /** Use TLS. Default true. */
  tls?: boolean | undefined;
  /** Cluster CA certificate (ca.crt of `<cluster>-cluster-ca-cert`) as PEM text. */
  ca?: string | undefined;
  /** Path to the cluster CA certificate. */
  caFile?: string | undefined;
  /** Client authentication. */
  auth: StrimziAuth;
}

/**
 * A Strimzi-managed Kafka cluster on Kubernetes. New topics use the cluster's
 * replication factor (-1). Capabilities: all allowed. Files are read once,
 * when this function is called, so a rotated CA or user certificate needs a
 * pod restart (there is no hot reload).
 *
 * Open facts to verify: the KafkaUser Secret key holding the SCRAM password is
 * `password`; KafkaUser supports only scram-sha-512.
 *
 * @throws {Error} Naming the missing or conflicting field, or an unreadable file.
 *   The message never contains a password or key.
 */
export function strimzi(options: StrimziPresetOptions): Preset {
  const o = requireOptions(NAME, options);
  const brokers = strimziBrokers(o);
  const tls = optionalBoolean(NAME, "tls", o.tls) ?? true;
  const ca = readPem(NAME, "ca", o.ca, o.caFile);
  const auth = authOf(o.auth);
  if (!tls && (auth.cert !== undefined || ca !== undefined)) {
    fail(NAME, "'ca' and auth type 'tls' need 'tls: true'");
  }

  let ssl: KafkaConfig["ssl"];
  if (tls) {
    const tlsOptions = {
      ...(ca === undefined ? {} : { ca }),
      ...(auth.cert === undefined ? {} : { cert: auth.cert, key: auth.key }),
    };
    ssl = Object.keys(tlsOptions).length > 0 ? tlsOptions : true;
  }
  return {
    name: NAME,
    brokers,
    ...(ssl === undefined ? {} : { ssl }),
    ...(auth.sasl === undefined ? {} : { sasl: auth.sasl }),
    topicDefaults: { replicationFactor: DEFAULT_TOPIC_REPLICATION_FACTOR },
  };
}

function strimziBrokers(o: StrimziPresetOptions): string[] {
  const cluster = optionalString(NAME, "cluster", o.cluster);
  const namespace = optionalString(NAME, "namespace", o.namespace);
  if (o.bootstrap !== undefined) {
    if (cluster !== undefined || namespace !== undefined || o.port !== undefined) {
      fail(NAME, "takes 'bootstrap' or 'cluster'/'namespace'/'port', not both");
    }
    return toBrokers(NAME, "bootstrap", o.bootstrap);
  }
  if (cluster === undefined) fail(NAME, "requires 'bootstrap', or 'cluster' and 'namespace'");
  if (namespace === undefined) fail(NAME, "requires 'namespace' with 'cluster'");
  const port = optionalPositiveInt(NAME, "port", o.port) ?? STRIMZI_DEFAULT_PORT;
  if (port > MAX_PORT) fail(NAME, `'port' must be at most ${MAX_PORT}`);
  return [`${cluster}-kafka-bootstrap.${namespace}.svc:${port}`];
}

interface ResolvedAuth {
  cert?: string;
  key?: string;
  sasl?: { mechanism: "scram-sha-512"; username: string; password: string };
}

function authOf(auth: StrimziAuth | undefined): ResolvedAuth {
  if (typeof auth !== "object") fail(NAME, "requires 'auth' ({ type: 'tls' | 'scram-sha-512' | 'none' })");
  switch (auth.type) {
    case "none":
      return {};
    case "tls": {
      const cert = readPem(NAME, "auth.cert", auth.cert, auth.certFile);
      const key = readPem(NAME, "auth.key", auth.key, auth.keyFile);
      if (cert === undefined) fail(NAME, "requires 'auth.cert' or 'auth.certFile' for auth type 'tls'");
      if (key === undefined) fail(NAME, "requires 'auth.key' or 'auth.keyFile' for auth type 'tls'");
      return { cert, key };
    }
    case "scram-sha-512": {
      const username = requireString(NAME, "auth.username", auth.username);
      if (auth.password !== undefined && auth.passwordFile !== undefined) {
        fail(NAME, "takes 'auth.password' or 'auth.passwordFile', not both");
      }
      if (auth.password === undefined && auth.passwordFile === undefined) {
        fail(NAME, "requires 'auth.password' or 'auth.passwordFile' for auth type 'scram-sha-512'");
      }
      const password =
        auth.passwordFile === undefined
          ? requireString(NAME, "auth.password", auth.password)
          : readSecretFile(NAME, "auth.passwordFile", auth.passwordFile);
      return { sasl: { mechanism: "scram-sha-512", username, password } };
    }
    default:
      return fail(NAME, "'auth.type' must be one of tls, scram-sha-512, none");
  }
}
