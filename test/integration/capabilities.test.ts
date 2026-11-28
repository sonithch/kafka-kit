// Capabilities against a real broker: a preset that cannot create topics, and idempotent: false.
import { describe, it, before, after } from "node:test";
import assert from "node:assert/strict";
import { KafkaService, MissingTopicsError, type Preset } from "../../src/index.js";
import { local } from "../../src/presets/index.js";
import { BROKERS, namer, quiet, rawKafka, waitFor } from "./helpers.js";

const name = namer("caps");
const noAdmin: Preset = { ...local({ brokers: BROKERS }), name: "no-admin", capabilities: { canCreateTopics: false } };

describe("capabilities against a real broker", { timeout: 120_000 }, () => {
  const services: KafkaService[] = [];
  const service = (options: Partial<ConstructorParameters<typeof KafkaService>[0]>) => {
    const s = new KafkaService({ clientId: name("svc"), logger: quiet, ...options });
    services.push(s);
    return s;
  };
  const admin = rawKafka(name("raw")).admin();

  before(async () => {
    await admin.connect();
  });

  after(async () => {
    await Promise.allSettled(services.map((s) => s.disconnect()));
    await admin.disconnect();
  });

  it("rejects with MissingTopicsError instead of creating topics, then works once the topics exist", async () => {
    const kafka = service({ preset: noAdmin });
    const topic = name("events");
    const retry1 = `${topic}.retry.1`;
    const dlq = `${topic}.dlq`;
    const groupId = name("events.g");
    const consumeOptions = {
      groupId,
      topic,
      fromBeginning: true,
      retry: { attempts: 1, topicDelaysMs: [500] },
    };

    const ensureError = await kafka.ensureTopics([topic]).then(
      () => undefined,
      (err: unknown) => err
    );
    assert.ok(ensureError instanceof MissingTopicsError, String(ensureError));
    assert.deepEqual(ensureError.topics, [topic]);
    assert.equal(ensureError.preset, "no-admin");

    // Stands in for the provider's own tools. Its ensureTopics() waits for partition leaders, which
    // kafkajs's admin.createTopics({ waitForLeaders }) does not do reliably under load.
    const provider = service({ preset: local({ brokers: BROKERS }) });

    // The main topic exists; the retry topic and the DLQ do not. consume() lists both, before any consumer joins.
    await provider.ensureTopics([{ topic, partitions: 1 }]);
    const seen: number[] = [];
    const consumeError = await kafka
      .consume<{ n: number }>({ ...consumeOptions, handler: async (p) => void seen.push(p.n) })
      .then(
        () => undefined,
        (err: unknown) => err
      );
    assert.ok(consumeError instanceof MissingTopicsError, String(consumeError));
    assert.deepEqual([...consumeError.topics].sort(), [dlq, retry1].sort());

    const existing = await admin.listTopics();
    assert.ok(!existing.includes(retry1) && !existing.includes(dlq), "kafka-kit must not create topics");
    const [group] = (await admin.describeGroups([groupId])).groups;
    assert.equal(group.members.length, 0, "no consumer joined the group");

    await provider.ensureTopics([
      { topic: retry1, partitions: 1 },
      { topic: dlq, partitions: 1 },
    ]);
    await kafka.ensureTopics([topic, retry1, dlq]);
    await kafka.consume<{ n: number }>({ ...consumeOptions, handler: async (p) => void seen.push(p.n) });
    await kafka.publish({ topic, messages: [{ value: { n: 1 } }] });
    await waitFor(() => seen.length === 1, 20_000, "message on the no-admin preset");
    assert.deepEqual(seen, [1]);
  });

  it("publishes and consumes with idempotent: false", async () => {
    const kafka = service({ brokers: BROKERS, idempotent: false });
    const topic = name("plain");
    await kafka.ensureTopics([{ topic, partitions: 1 }]);
    const seen: number[] = [];
    await kafka.consume<{ n: number }>({
      groupId: name("plain.g"),
      topic,
      fromBeginning: true,
      handler: async (p) => void seen.push(p.n),
    });
    await kafka.publish({ topic, messages: [1, 2, 3].map((n) => ({ key: "k", value: { n } })) });
    await waitFor(() => seen.length === 3, 20_000, "non-idempotent messages");
    assert.deepEqual(seen, [1, 2, 3]);
  });
});
