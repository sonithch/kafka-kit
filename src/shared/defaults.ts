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
/** Without idempotence, more than one in-flight request can reorder messages of a key on retry. */
export const PRODUCER_MAX_IN_FLIGHT_REQUESTS_NON_IDEMPOTENT = 1;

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

// Presets: shared
/**
 * connectionTimeout for every cloud preset. The kafkajs default (1000 ms) is
 * too short for a TLS handshake over the internet. Source: kafkajs
 * docs, https://kafka.js.org/docs/configuration#connection-timeout
 */
export const CLOUD_CONNECTION_TIMEOUT_MS = 10_000;

// Presets: local()
export const LOCAL_PRESET_BROKERS: readonly string[] = Object.freeze(["localhost:9092"]);
/** Enough to exercise partitioning on a dev broker. Source: design choice (presets design, section 3). */
export const LOCAL_PRESET_PARTITIONS = 3;

// Presets: confluentCloud()
/** Source: the Confluent CLI default for `confluent kafka topic create` (owner to confirm). */
export const CONFLUENT_CLOUD_PARTITIONS = 6;
/** Confluent Cloud requires RF 3. Source: https://docs.confluent.io/cloud/current/client-apps/topics/manage.html */
export const CONFLUENT_CLOUD_REPLICATION_FACTOR = 3;

// Presets: aiven()
/** Warn when the client certificate expires within 30 days. Source: design choice (presets design, section 3). */
export const AIVEN_CERT_EXPIRY_WARNING_MS = 30 * 24 * 60 * 60 * 1000;

// Presets: strimzi()
/** TLS listener port of the Strimzi bootstrap service. Source: https://strimzi.io/docs/operators/latest/deploying */
export const STRIMZI_DEFAULT_PORT = 9093;

// Presets: azureEventHubs()
// Source for this group: https://learn.microsoft.com/en-us/azure/event-hubs/apache-kafka-configurations
/** Kafka endpoint port of an Event Hubs namespace. */
export const AZURE_EVENT_HUBS_PORT = 9093;
export const AZURE_EVENT_HUBS_REQUEST_TIMEOUT_MS = 60_000;
/** Below the 240 s idle close of the service, so metadata refreshes keep connections alive. */
export const AZURE_EVENT_HUBS_METADATA_MAX_AGE_MS = 180_000;
export const AZURE_EVENT_HUBS_SESSION_TIMEOUT_MS = 30_000;
export const AZURE_EVENT_HUBS_HEARTBEAT_INTERVAL_MS = 3000;

// Presets: warpstream()
// Source for this group: https://docs.warpstream.com/warpstream/kafka/configure-kafka-client/tuning-for-performance
export const WARPSTREAM_REQUEST_TIMEOUT_MS = 30_000;
export const WARPSTREAM_METADATA_MAX_AGE_MS = 60_000;
export const WARPSTREAM_SESSION_TIMEOUT_MS = 60_000;
export const WARPSTREAM_REBALANCE_TIMEOUT_MS = 60_000;
export const WARPSTREAM_HEARTBEAT_INTERVAL_MS = 3000;
/** Bytes, for both maxBytes and maxBytesPerPartition. */
export const WARPSTREAM_MAX_BYTES = 50_000_000;
export const WARPSTREAM_MAX_WAIT_TIME_MS = 10_000;

// Presets: MSK (kafka-kit-js/presets/msk)
/**
 * Refresh the IAM token after this share of its lifetime (the signer issues
 * 900 s tokens). Source: EXPIRY_IN_SECONDS in the AWS MSK IAM SASL signer for JS.
 */
export const MSK_TOKEN_REFRESH_RATIO = 0.8;
// Source for the ports: https://docs.aws.amazon.com/msk/latest/developerguide/port-info.html
/** IAM broker ports (private, public). Another port adds a preset warning. */
export const MSK_IAM_PORTS: readonly number[] = Object.freeze([9098, 9198]);
/** SASL/SCRAM broker ports (private, public). Another port adds a preset warning. */
export const MSK_SCRAM_PORTS: readonly number[] = Object.freeze([9096, 9196]);

// Plugins
export const DEFAULT_OTEL_TRACER_NAME = "kafka-kit-js";
export const DEFAULT_METRICS_PREFIX = "kafka_kit_";

// Probes
/** Liveness fails after this many consumer restarts in a row without a group join. */
export const PROBE_MAX_CONSECUTIVE_RESTARTS = 5;

// Dedup
/** How long a completed dedup key is kept: 24 h. */
export const DEFAULT_DEDUP_TTL_MS = 86_400_000;
export const DEFAULT_MEMORY_DEDUP_MAX_ENTRIES = 100_000;

// Test broker (kafka-kit-js/testing)
/** A rejected eachMessage is redelivered this many times, then recorded in `broker.errors`. */
export const DEFAULT_MEMORY_BROKER_MAX_REDELIVERIES = 10;

// Units and protocol limits
export const MS_PER_SECOND = 1000;
/** Highest TCP port number. */
export const MAX_TCP_PORT = 65_535;
/** HTTP status a probe handler sends when the check passes. */
export const HTTP_STATUS_OK = 200;
/** HTTP status a probe handler sends when the check fails. */
export const HTTP_STATUS_SERVICE_UNAVAILABLE = 503;

// Config resolution
/** `presetName` in logs and errors when KafkaServiceOptions has no preset. */
export const PRESET_NAME_CUSTOM = "custom";

// Test broker (kafka-kit-js/testing), continued
/** Partitions of a topic the test broker creates without a count (auto-created, or numPartitions -1). */
export const DEFAULT_MEMORY_BROKER_PARTITIONS = 1;
