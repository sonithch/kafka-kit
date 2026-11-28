/**
 * Entry point for `kafka-kit-js/testing`: an in-memory Kafka for unit tests,
 * passed to `new KafkaService({ clientId, kafka: broker.client })`.
 */
export { createMemoryBroker } from "./memory-broker.js";
export type {
  MemoryBroker,
  MemoryBrokerOptions,
  MemoryDeliveryError,
  MemoryRecord,
  MemoryTopic,
} from "./memory-broker.js";
