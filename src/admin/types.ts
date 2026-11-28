/** A topic for ensureTopics(), with optional sizing. */
export interface TopicConfig {
  topic: string;
  /** Partition count. Default: `KAFKA_PARTITIONS` env var, else 16. */
  partitions?: number | undefined;
  /** Replication factor, or -1 for the broker default. Default: `KAFKA_REPLICATION_FACTOR` env var, else -1. */
  replicationFactor?: number | undefined;
}

/** Result of {@link KafkaService.getClusterHealth}. */
export interface ClusterHealth {
  isHealthy: boolean;
  brokers: number;
}
