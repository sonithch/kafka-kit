// Shared setup for the real-broker tests. Start a broker with
// `docker compose up -d --wait`, then run `npm run test:integration`.
import { Kafka, logLevel, type KafkaMessage } from "kafkajs";
import type { Logger } from "../../src/index.js";

export const BROKERS = (process.env.KAFKA_BROKERS ?? "localhost:9092").split(",");

/** IT_VERBOSE=1 shows kafka-kit and kafkajs logs. */
export const quiet: Logger | undefined = process.env.IT_VERBOSE
  ? undefined
  : { info: () => {}, warn: () => {}, error: () => {} };

/** Unique topic and group names per test file and run. */
export function namer(prefix: string): (suffix: string) => string {
  const run = `${prefix}${Date.now()}`;
  return (suffix) => `${run}.${suffix}`;
}

export function rawKafka(clientId: string): Kafka {
  return new Kafka({ clientId, brokers: BROKERS, logLevel: logLevel.NOTHING });
}

export async function waitFor(check: () => boolean, timeoutMs = 20_000, label = "condition"): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${label}`);
    await new Promise((r) => setTimeout(r, 50));
  }
}

export function header(m: KafkaMessage, key: string): string | undefined {
  return m.headers?.[key]?.toString();
}

/** Reads raw records of topics with a plain kafkajs consumer. Call stopAll() in after(). */
export function collectors(kafka: Kafka, groupPrefix: string) {
  const stops: (() => Promise<void>)[] = [];
  return {
    async collect(topic: string) {
      const messages: KafkaMessage[] = [];
      const consumer = kafka.consumer({ groupId: `${groupPrefix}.collector.${topic}` });
      await consumer.connect();
      await consumer.subscribe({ topics: [topic], fromBeginning: true });
      await consumer.run({ eachMessage: async ({ message }) => void messages.push(message) });
      stops.push(() => consumer.disconnect());
      return messages;
    },
    async stopAll() {
      await Promise.allSettled(stops.map((stop) => stop()));
    },
  };
}

/** Partition count of each topic, from the broker. */
export async function partitionCounts(kafka: Kafka, topics: string[]): Promise<Record<string, number>> {
  const admin = kafka.admin();
  await admin.connect();
  try {
    const meta = await admin.fetchTopicMetadata({ topics });
    return Object.fromEntries(meta.topics.map((t) => [t.name, t.partitions.length]));
  } finally {
    await admin.disconnect();
  }
}
