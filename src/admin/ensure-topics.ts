import type { Admin } from "kafkajs";
import type { Logger } from "../shared/logger.js";
import type { TopicConfig } from "./types.js";
import { sleep } from "../shared/backoff.js";
import { PRESET_NAME_CUSTOM, TOPIC_LEADER_POLL_MS, TOPIC_LEADER_TIMEOUT_MS } from "../shared/defaults.js";
import { getTopicConfig, type TopicDefaults } from "./topic-config.js";
import { MissingTopicsError } from "./errors.js";
import { isTopicAlreadyExistsError, isTransientTopicError } from "./topic-errors.js";

/** How {@link ensureTopics} treats missing topics. */
export interface EnsureTopicsOptions {
  /** A preset's partitions and replication factor, below the env vars (see {@link getTopicConfig}). Default: none. */
  topicDefaults?: TopicDefaults | undefined;
  /** false = only check that the topics exist; never call createTopics. Default true. */
  canCreateTopics?: boolean | undefined;
  /** Named in MissingTopicsError. Default "custom". */
  presetName?: string | undefined;
}

/**
 * Create any topics in `topics` that don't already exist, with partition
 * counts resolved via {@link getTopicConfig}. Tolerates a concurrent
 * caller winning the create race (TOPIC_ALREADY_EXISTS), then waits for
 * the new partitions to have serving leaders. `admin` must be connected.
 * With `canCreateTopics: false`, it only lists topics and never creates any.
 *
 * @throws {MissingTopicsError} With `canCreateTopics: false`, if any topic is missing; lists all of them.
 * @throws {Error} On any topic-creation failure other than TOPIC_ALREADY_EXISTS, or if leaders aren't ready in time.
 */
export async function ensureTopics(
  admin: Admin,
  logger: Logger,
  topics: (string | TopicConfig)[],
  options: EnsureTopicsOptions = {}
): Promise<void> {
  const existingTopics = await admin.listTopics();
  const missing = topics
    .map((item) => (typeof item === "string" ? { topic: item } : item))
    .filter((t) => !existingTopics.includes(t.topic));

  if (options.canCreateTopics === false) {
    if (missing.length > 0) {
      throw new MissingTopicsError([...new Set(missing.map((t) => t.topic))], options.presetName ?? PRESET_NAME_CUSTOM);
    }
    return;
  }

  const topicsToCreate = missing.map((t) => {
    const { partitions, replicationFactor } = getTopicConfig(t.topic, t, options.topicDefaults);
    return { topic: t.topic, numPartitions: partitions, replicationFactor };
  });

  if (topicsToCreate.length > 0) {
    logger.info("Creating Kafka topics", {
      topics: topicsToCreate.map((t) => `${t.topic} (${t.numPartitions}p)`),
    });

    const rf1Topics = topicsToCreate.filter((t) => t.replicationFactor === 1);
    if (rf1Topics.length > 0) {
      logger.warn(
        "ensureTopics: creating topic(s) with replicationFactor 1 — no fault tolerance; fine for local dev, risky on a real cluster",
        { topics: rf1Topics.map((t) => t.topic) }
      );
    }

    try {
      // kafkajs's waitForLeaders bails on errors KRaft brokers return
      // briefly after a create; waitForTopicLeaders handles those.
      await admin.createTopics({
        topics: topicsToCreate,
        waitForLeaders: false,
      });
    } catch (err) {
      // Concurrent replicas can race here; the loser gets
      // TOPIC_ALREADY_EXISTS, which isn't a real failure.
      if (isTopicAlreadyExistsError(err)) {
        logger.warn("ensureTopics: topic already created by a concurrent caller", {
          topics: topicsToCreate.map((t) => t.topic),
        });
      } else {
        throw err;
      }
    }

    await waitForTopicLeaders(
      admin,
      topicsToCreate.map((t) => t.topic)
    );
  }
}

/**
 * Wait until every partition of `topics` has a leader that serves requests.
 * Uses ListOffsets rather than metadata: on KRaft, metadata can name a
 * leader before that broker accepts produce/fetch for the partition.
 *
 * @throws {Error} If not ready within `timeoutMs`, or on any non-transient error.
 */
async function waitForTopicLeaders(admin: Admin, topics: string[], timeoutMs = TOPIC_LEADER_TIMEOUT_MS): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  for (const topic of topics) {
    for (;;) {
      try {
        await admin.fetchTopicOffsets(topic);
        break;
      } catch (err) {
        if (!isTransientTopicError(err)) throw err;
        if (Date.now() > deadline) {
          throw new Error(`kafka-kit: timed out waiting for a leader for topic '${topic}'`, { cause: err });
        }
        await sleep(TOPIC_LEADER_POLL_MS);
      }
    }
  }
}
