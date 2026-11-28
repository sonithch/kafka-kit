import type { KafkaMessage } from "kafkajs";
import { KafkaService } from "../../src/index.js";
import { makeFakeKafka } from "./fake-kafka.js";

export interface SentBatch {
  topic: string;
  messages: { key?: unknown; value: unknown; headers?: Record<string, string> }[];
}

/** KafkaService on a fake kafkajs client, plus the batches its producer sent. */
export function makeService() {
  const fake = makeFakeKafka();
  const service = new KafkaService({ clientId: "svc", kafka: fake.kafka });
  const sent = () => fake.producer.sendCalls as SentBatch[];
  return { fake, service, sent };
}

export function msg(overrides?: Partial<KafkaMessage>): Partial<KafkaMessage> {
  return { value: Buffer.from("{}"), offset: "7", timestamp: String(Date.now()), ...overrides };
}
