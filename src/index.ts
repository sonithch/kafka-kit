export { KafkaService } from "./service/kafka-service.js";
export type { KafkaServiceOptions, ShutdownOptions } from "./service/types.js";

export { CompressionTypes, registerCompressionCodec } from "./producer/compression.js";
export type { PublishMessage, PublishOptions } from "./producer/types.js";

export type { Consumer } from "./consumer/consumer.js";
export { DeserializationError, NonRetryableError, isPoisonPill } from "./consumer/errors.js";
export { retryTopicName } from "./consumer/retry.js";
export type {
  ConsumeOptions,
  ConsumedMessage,
  ConsumerContext,
  ConsumerHandler,
  ConsumerOptions,
  ConsumerRetryPolicy,
  DlqRetryPolicy,
} from "./consumer/types.js";

export type { ClusterHealth, TopicConfig } from "./admin/types.js";

export { KafkaConnectionError } from "./client/errors.js";

export type { Logger } from "./shared/logger.js";
