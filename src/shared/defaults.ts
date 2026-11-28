/**
 * Every tunable default in one place. Lookup tables (log levels, kafkajs
 * error types) stay next to the code that reads them.
 */

// Topics
export const DEFAULT_TOPIC_PARTITIONS = 16;
/** -1 = the broker's default.replication.factor (Kafka 2.4+): 1 on a dev broker, the cluster's choice in prod. */
export const DEFAULT_TOPIC_REPLICATION_FACTOR = -1;
/** How long ensureTopics() waits for new partitions to get a serving leader. */
export const TOPIC_LEADER_TIMEOUT_MS = 10_000;
export const TOPIC_LEADER_POLL_MS = 100;

// kafkajs client
export const CLIENT_RETRY = { initialRetryTime: 100, maxRetryTime: 30_000, factor: 2 } as const;

// Producer
export const PRODUCER_MAX_IN_FLIGHT_REQUESTS = 5;

// Consumer
export const DEFAULT_SESSION_TIMEOUT_MS = 30_000;
export const DEFAULT_RETRY_ATTEMPTS = 3;
export const DEFAULT_RETRY_BACKOFF_MS = 200;
/** Max sleep between heartbeats while waiting for a retry-topic message to be due. */
export const RETRY_WAIT_HEARTBEAT_MS = 3000;
/** Backoff for restarting a consumer kafkajs won't restart: base * 2^n, capped. */
export const CRASH_RESTART_BASE_MS = 1000;
export const CRASH_RESTART_MAX_MS = 30_000;

// DLQ
export const DEFAULT_DLQ_PUBLISH_MAX_ATTEMPTS = 3;
export const DEFAULT_DLQ_PUBLISH_BASE_DELAY_MS = 200;

// Service lifecycle
export const DEFAULT_HEALTH_CHECK_TTL_MS = 10_000;
/** Max time getClusterHealth() waits for connect + describeCluster before it reports unhealthy. */
export const DEFAULT_HEALTH_CHECK_TIMEOUT_MS = 800;
export const DEFAULT_SHUTDOWN_TIMEOUT_MS = 10_000;
