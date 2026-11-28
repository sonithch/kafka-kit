export { KafkaService } from "./service/kafka-service.js";
export type { KafkaServiceOptions, ProbeOptions, ProbeResult, Probes, ShutdownOptions } from "./service/types.js";

export type { Capabilities, ClientTuning, ConsumerTuning, Preset, ProducerTuning } from "./connection/types.js";

export type {
  ConsumerEvent,
  DeliveryEvent,
  DeliveryOutcome,
  DeliveryResult,
  KafkaKitPlugin,
  SendEvent,
  SendKind,
  SendResult,
} from "./plugins/types.js";

export { CompressionTypes, registerCompressionCodec } from "./producer/compression.js";
export type { PublishMessage, PublishOptions } from "./producer/types.js";

export type { Consumer, ConsumerStageState, ConsumerStageStatus } from "./consumer/consumer.js";
export { DeserializationError, NonRetryableError, isPoisonPill } from "./consumer/errors.js";
export { retryTopicName } from "./consumer/retry.js";
export { memoryDedupStore } from "./consumer/dedup.js";
export type { MemoryDedupStoreOptions } from "./consumer/dedup.js";
export type {
  ConsumeOptions,
  ConsumedMessage,
  ConsumerContext,
  ConsumerHandler,
  ConsumerOptions,
  ConsumerRetryPolicy,
  DedupClaim,
  DedupOptions,
  DedupStore,
  DlqRetryPolicy,
} from "./consumer/types.js";

export type { ClusterHealth, TopicConfig } from "./admin/types.js";
export { MissingTopicsError } from "./admin/errors.js";

export { KafkaConnectionError } from "./client/errors.js";

export type { Logger } from "./shared/logger.js";
