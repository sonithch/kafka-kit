// Compiled by test/unit/service/exact-optional-types.test.ts with
// exactOptionalPropertyTypes: every public optional option must accept an
// explicit `undefined`, as produced by `cond ? undefined : value`.
import type {
  ConsumeOptions,
  ConsumerOptions,
  ConsumerRetryPolicy,
  DlqRetryPolicy,
  KafkaServiceOptions,
  PublishMessage,
  PublishOptions,
  ShutdownOptions,
  TopicConfig,
} from "../../src/index.js";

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
};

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
};

export const consume: ConsumeOptions = { ...consumer, handler: async () => {} };

export const topic: TopicConfig = { topic: "t", partitions: maybe(1), replicationFactor: maybe(1) };
