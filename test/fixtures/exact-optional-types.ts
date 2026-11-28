// Compiled by test/unit/service/exact-optional-types.test.ts with
// exactOptionalPropertyTypes: every public optional option must accept an
// explicit `undefined`, as produced by `cond ? undefined : value`.
import type {
  ClientTuning,
  ConsumeOptions,
  ConsumerOptions,
  ConsumerRetryPolicy,
  ConsumerTuning,
  DedupOptions,
  DedupStore,
  DlqRetryPolicy,
  KafkaKitPlugin,
  KafkaServiceOptions,
  Preset,
  ProbeOptions,
  ProducerTuning,
  PublishMessage,
  PublishOptions,
  ShutdownOptions,
  TopicConfig,
  MemoryDedupStoreOptions,
} from "../../src/index.js";
import type {
  AivenPresetOptions,
  AivenSaslOptions,
  AzureEventHubsPresetOptions,
  FromEnvOptions,
  LocalPresetOptions,
  RedpandaCloudPresetOptions,
  StrimziPresetOptions,
  StrimziScramAuth,
  StrimziTlsAuth,
  WarpStreamPresetOptions,
} from "../../src/presets/index.js";
import type { AwsCredentials, MskIamPresetOptions } from "../../src/presets/msk/index.js";
import type { OtelOptions } from "../../src/plugins/otel.js";
import type { PrometheusOptions } from "../../src/plugins/prometheus.js";
import type { MemoryBrokerOptions } from "../../src/testing/index.js";

declare const cond: boolean;
const maybe = <T>(value: T): T | undefined => (cond ? undefined : value);

export const service: KafkaServiceOptions = {
  clientId: "svc",
  brokers: maybe(["x:9092"]),
  logger: undefined,
  kafka: undefined,
  healthCheckTtlMs: maybe(1),
  healthCheckTimeoutMs: maybe(1),
  defaultCompression: undefined,
  ssl: undefined,
  sasl: undefined,
  preset: undefined,
  idempotent: maybe(true),
  plugins: undefined,
  eventIds: maybe(true),
};

export const clientTuning: ClientTuning = {
  connectionTimeout: maybe(1),
  authenticationTimeout: maybe(1),
  requestTimeout: maybe(1),
  reauthenticationThreshold: maybe(1),
};
export const producerTuning: ProducerTuning = {
  metadataMaxAge: maybe(1),
  idempotent: maybe(true),
  maxInFlightRequests: maybe(1),
};
export const consumerTuning: ConsumerTuning = {
  metadataMaxAge: maybe(1),
  sessionTimeout: maybe(1),
  rebalanceTimeout: maybe(1),
  heartbeatInterval: maybe(1),
  maxBytes: maybe(1),
  maxBytesPerPartition: maybe(1),
  maxWaitTimeInMs: maybe(1),
};
export const capabilities: Preset["capabilities"] = {
  canCreateTopics: maybe(true),
  codecs: undefined,
  idempotence: maybe(true),
};
export const preset: Preset = {
  name: "custom",
  brokers: maybe(["x:9092"]),
  ssl: undefined,
  sasl: undefined,
  clientIdSuffix: maybe(",ws_az=a"),
  client: maybe(clientTuning),
  producer: maybe(producerTuning),
  consumer: maybe(consumerTuning),
  defaultCompression: undefined,
  topicDefaults: maybe({ partitions: maybe(1), replicationFactor: maybe(1) }),
  capabilities: maybe(capabilities),
  warnings: maybe(["w"]),
};
export const withPreset: KafkaServiceOptions = { clientId: "svc", preset: maybe(preset) };

export const plugin: KafkaKitPlugin = {
  name: "p",
  onSend: undefined,
  wrapDelivery: undefined,
  onDeliveryResult: undefined,
  onConsumerEvent: undefined,
};
export const withPlugins: KafkaServiceOptions = { clientId: "svc", plugins: maybe([plugin]) };

export const probeOptions: ProbeOptions = { maxConsecutiveRestarts: maybe(1) };

export const shutdown: ShutdownOptions = { signals: maybe(["SIGTERM"]), timeoutMs: maybe(1), exit: maybe(true) };

export const message: PublishMessage = { key: maybe("k"), value: 1, headers: maybe({ a: "b" }) };
export const publish: PublishOptions = { topic: "t", messages: [message] };

export const dlqRetry: DlqRetryPolicy = { maxAttempts: maybe(1), baseDelayMs: maybe(1), jitter: maybe(true) };
export const retry: ConsumerRetryPolicy = {
  attempts: maybe(1),
  backoffMs: maybe(1),
  jitter: maybe(true),
  topicDelaysMs: maybe([1]),
};

export const consumer: ConsumerOptions = {
  groupId: "g",
  topic: "t",
  dlqTopic: maybe("t.dlq"),
  fromBeginning: maybe(true),
  isPoisonPill: undefined,
  sessionTimeout: maybe(1),
  dlqRetry: maybe(dlqRetry),
  retry: maybe(retry),
  dedup: undefined,
};

declare const store: DedupStore;
export const dedup: DedupOptions = { store, ttlMs: maybe(1), key: undefined };
export const withDedup: ConsumerOptions = { groupId: "g", topic: "t", dedup: maybe(dedup) };

export const consume: ConsumeOptions = { ...consumer, handler: async () => {} };

export const topic: TopicConfig = { topic: "t", partitions: maybe(1), replicationFactor: maybe(1) };

export const memoryDedup: MemoryDedupStoreOptions = { maxEntries: maybe(1) };

// Subpath entries: kafka-kit-js/presets, /presets/msk, /otel, /metrics, /testing.
export const localPreset: LocalPresetOptions = { brokers: maybe("x:9092"), partitions: maybe(1) };
export const redpandaPreset: RedpandaCloudPresetOptions = {
  bootstrap: "x:9092",
  username: "u",
  password: "p",
  mechanism: maybe("scram-sha-256"),
};
export const aivenSasl: AivenSaslOptions = { username: "u", password: "p", mechanism: maybe("scram-sha-512") };
export const aivenPreset: AivenPresetOptions = {
  bootstrap: "x:9092",
  ca: maybe("pem"),
  caFile: maybe("ca.pem"),
  cert: maybe("pem"),
  certFile: maybe("cert.pem"),
  key: maybe("pem"),
  keyFile: maybe("key.pem"),
  sasl: maybe(aivenSasl),
};
export const strimziTls: StrimziTlsAuth = {
  type: "tls",
  cert: maybe("pem"),
  certFile: maybe("user.crt"),
  key: maybe("pem"),
  keyFile: maybe("user.key"),
};
export const strimziScram: StrimziScramAuth = {
  type: "scram-sha-512",
  username: "u",
  password: maybe("p"),
  passwordFile: maybe("password"),
};
export const strimziPreset: StrimziPresetOptions = {
  bootstrap: maybe("x:9093"),
  cluster: maybe("c"),
  namespace: maybe("n"),
  port: maybe(9093),
  tls: maybe(true),
  ca: maybe("pem"),
  caFile: maybe("ca.crt"),
  auth: strimziTls,
};
export const eventHubsPreset: AzureEventHubsPresetOptions = {
  connectionString: "Endpoint=sb://x/",
  namespace: maybe("n"),
};
export const warpstreamPreset: WarpStreamPresetOptions = {
  bootstrap: "x:9092",
  availabilityZone: maybe("us-east-1a"),
  idempotent: maybe(false),
  sasl: maybe({ username: "u", password: "p" }),
  tls: maybe(true),
};
export const fromEnvOptions: FromEnvOptions = { env: maybe({}), extend: maybe({}) };
export const awsCredentials: AwsCredentials = {
  accessKeyId: "a",
  secretAccessKey: "s",
  sessionToken: maybe("t"),
  expiration: maybe(new Date(0)),
};
export const mskIamPreset: MskIamPresetOptions = {
  brokers: "x:9098",
  region: maybe("us-east-1"),
  roleArn: maybe("arn:aws:iam::1:role/r"),
  profile: maybe("p"),
  credentialsProvider: maybe(async () => awsCredentials),
  generateToken: maybe(async () => ({ token: "t", expiryTime: 1 })),
};
export const otelOptions: OtelOptions = { tracerProvider: undefined, tracerName: maybe("n") };
export const prometheusOptions: PrometheusOptions = { registry: undefined, prefix: maybe("p_") };
export const memoryBroker: MemoryBrokerOptions = {
  topics: maybe(["t", { topic: "u", partitions: maybe(1) }]),
  capabilities: maybe({ canCreateTopics: maybe(false) }),
  maxRedeliveries: maybe(1),
};
