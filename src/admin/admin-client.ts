import type { Admin } from "kafkajs";
import type { Logger } from "../shared/logger.js";
import type { ClusterHealth, TopicConfig } from "./types.js";
import { withTimeout } from "../shared/backoff.js";
import { DEFAULT_HEALTH_CHECK_TIMEOUT_MS } from "../shared/defaults.js";
import { KafkaConnectionError } from "../client/errors.js";
import { ensureTopics } from "./ensure-topics.js";

/** Lazily connected kafkajs admin with topic setup and a cached health check. */
export class AdminClient {
  private connectPromise: Promise<void> | null = null;
  private healthCache: { result: ClusterHealth; expiresAt: number } | null = null;

  constructor(
    private readonly admin: Admin,
    private readonly logger: Logger,
    private readonly healthCheckTtlMs: number,
    private readonly healthCheckTimeoutMs: number = DEFAULT_HEALTH_CHECK_TIMEOUT_MS,
    /** Only used to name the brokers in connection errors. */
    private readonly brokers?: readonly string[]
  ) {}

  /**
   * Connect once; concurrent callers share the attempt, and a failed one is retried on the next call.
   *
   * @throws {KafkaConnectionError} If the connect fails; names the brokers.
   */
  private connect(): Promise<void> {
    this.connectPromise ??= this.admin.connect().catch((err: unknown) => {
      this.connectPromise = null;
      throw new KafkaConnectionError("admin", this.brokers, err);
    });
    return this.connectPromise;
  }

  /**
   * See {@link ensureTopics}: creates missing topics and waits for their
   * leaders, tolerating a concurrent creator.
   *
   * @throws {Error} If `topics` is not an array, or on any creation failure other than TOPIC_ALREADY_EXISTS.
   */
  async ensureTopics(topics: (string | TopicConfig)[]): Promise<void> {
    if (!Array.isArray(topics)) {
      throw new Error("ensureTopics() requires an array of topic names or TopicConfig objects");
    }
    await this.connect();
    await ensureTopics(this.admin, this.logger, topics);
  }

  /**
   * Check cluster reachability, caching successes for `healthCheckTtlMs` so
   * frequent liveness/readiness probes don't flood the broker. Never throws:
   * any failure (including a failed connect, or no answer within
   * `healthCheckTimeoutMs`, default 800 ms) is logged and reported as
   * unhealthy. Failures are never cached.
   */
  async getClusterHealth(): Promise<ClusterHealth> {
    const now = Date.now();
    if (this.healthCache && this.healthCache.expiresAt > now) {
      return this.healthCache.result;
    }

    try {
      const cluster = await withTimeout(
        this.connect().then(() => this.admin.describeCluster()),
        this.healthCheckTimeoutMs,
        "cluster health check"
      );
      const result = { isHealthy: cluster.brokers.length > 0, brokers: cluster.brokers.length };
      // Only cache successes: caching a failure would delay detecting
      // recovery by up to a full TTL on a liveness/readiness probe.
      this.healthCache = { result, expiresAt: now + this.healthCheckTtlMs };
      return result;
    } catch (err) {
      this.logger.warn("Cluster health check failed", { error: String(err) });
      this.healthCache = null;
      return { isHealthy: false, brokers: 0 };
    }
  }

  /** Disconnect if a connection was started; a no-op otherwise. */
  async disconnect(): Promise<void> {
    const pending = this.connectPromise;
    this.connectPromise = null;
    this.healthCache = null;
    if (pending) {
      await pending;
      await this.admin.disconnect();
    }
  }
}
