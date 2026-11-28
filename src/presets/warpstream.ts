import type { Preset } from "../connection/types.js";
import {
  CLOUD_CONNECTION_TIMEOUT_MS,
  DEFAULT_TOPIC_REPLICATION_FACTOR,
  WARPSTREAM_HEARTBEAT_INTERVAL_MS,
  WARPSTREAM_MAX_BYTES,
  WARPSTREAM_MAX_WAIT_TIME_MS,
  WARPSTREAM_METADATA_MAX_AGE_MS,
  WARPSTREAM_REBALANCE_TIMEOUT_MS,
  WARPSTREAM_REQUEST_TIMEOUT_MS,
  WARPSTREAM_SESSION_TIMEOUT_MS,
} from "../shared/defaults.js";
import {
  type Bootstrap,
  fail,
  optionalBoolean,
  optionalString,
  requireOptions,
  requireString,
  toBrokers,
} from "./internal.js";

const NAME = "warpstream";
const ZONE = /^[A-Za-z0-9_-]+$/;

/** Options for {@link warpstream}. */
export interface WarpStreamPresetOptions {
  /** Agent bootstrap address(es), e.g. "warpstream-agent.warpstream.svc:9092". */
  bootstrap: Bootstrap;
  /** Client availability zone (e.g. "us-east-1a"). Added to the client id as ",ws_az=<zone>" for zone-aware routing. Default none. */
  availabilityZone?: string | undefined;
  /** Idempotent producer. Default true. WarpStream advises false for throughput; pair false with `dedup`. */
  idempotent?: boolean | undefined;
  /** SASL/PLAIN credentials (agent key), e.g. for WarpStream Serverless. Default none. */
  sasl?: { username: string; password: string } | undefined;
  /** Use TLS. Default: true when `sasl` is set, else false (in-VPC agents). */
  tls?: boolean | undefined;
}

/**
 * WarpStream agents, with the client tuning from the WarpStream performance
 * guide: connect 10000 ms, request 30000 ms, metadataMaxAge 60000 ms, session
 * and rebalance 60000 ms, heartbeat 3000 ms, fetch up to 50 MB and 10000 ms.
 * New topics use the cluster's replication factor (-1). Capabilities: all allowed.
 * LZ4 is recommended but needs `kafkajs-lz4`, so this preset does not set compression.
 *
 * Open facts to verify: whether kafkajs idempotence is slow on WarpStream (the
 * vendor advice is about librdkafka); whether the comma in the client id
 * survives kafkajs; SASL for WarpStream Serverless.
 *
 * @throws {Error} Naming the bad field. The message never contains the password.
 */
export function warpstream(options: WarpStreamPresetOptions): Preset {
  const o = requireOptions(NAME, options);
  const brokers = toBrokers(NAME, "bootstrap", o.bootstrap);
  const zone = optionalString(NAME, "availabilityZone", o.availabilityZone);
  if (zone !== undefined && !ZONE.test(zone))
    fail(NAME, "'availabilityZone' may only hold letters, digits, '-' and '_'");
  const idempotent = optionalBoolean(NAME, "idempotent", o.idempotent) ?? true;
  const sasl =
    o.sasl === undefined
      ? undefined
      : {
          mechanism: "plain" as const,
          username: requireString(NAME, "sasl.username", o.sasl.username),
          password: requireString(NAME, "sasl.password", o.sasl.password),
        };
  const tls = optionalBoolean(NAME, "tls", o.tls) ?? sasl !== undefined;

  return {
    name: NAME,
    brokers,
    ...(tls ? { ssl: true } : {}),
    ...(sasl === undefined ? {} : { sasl }),
    ...(zone === undefined ? {} : { clientIdSuffix: `,ws_az=${zone}` }),
    client: { connectionTimeout: CLOUD_CONNECTION_TIMEOUT_MS, requestTimeout: WARPSTREAM_REQUEST_TIMEOUT_MS },
    producer: { metadataMaxAge: WARPSTREAM_METADATA_MAX_AGE_MS, idempotent },
    consumer: {
      sessionTimeout: WARPSTREAM_SESSION_TIMEOUT_MS,
      rebalanceTimeout: WARPSTREAM_REBALANCE_TIMEOUT_MS,
      heartbeatInterval: WARPSTREAM_HEARTBEAT_INTERVAL_MS,
      metadataMaxAge: WARPSTREAM_METADATA_MAX_AGE_MS,
      maxBytes: WARPSTREAM_MAX_BYTES,
      maxBytesPerPartition: WARPSTREAM_MAX_BYTES,
      maxWaitTimeInMs: WARPSTREAM_MAX_WAIT_TIME_MS,
    },
    topicDefaults: { replicationFactor: DEFAULT_TOPIC_REPLICATION_FACTOR },
  };
}
