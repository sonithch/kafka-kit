// The local() preset end to end against a real broker.
import { describe, it, before, after } from "node:test";
import assert from "node:assert/strict";
import { KafkaService, NonRetryableError } from "../../src/index.js";
import { local } from "../../src/presets/index.js";
import { BROKERS, collectors, header, namer, partitionCounts, quiet, rawKafka, waitFor } from "./helpers.js";

const name = namer("preset");

describe("local() preset against a real broker", { timeout: 120_000 }, () => {
  // No `brokers` option: the preset supplies them (KAFKA_BROKERS would win, and holds the same value).
  const kafka = new KafkaService({ clientId: name("svc"), preset: local({ brokers: BROKERS }), logger: quiet });
  const raw = rawKafka(name("raw"));
  const readers = collectors(raw, name("g"));

  before(async () => {
    delete process.env.KAFKA_PARTITIONS; // it would override the preset's 3 partitions
    const health = await kafka.getClusterHealth();
    assert.ok(health.isHealthy, `broker not reachable at ${BROKERS.join(",")}`);
  });

  after(async () => {
    await readers.stopAll();
    await kafka.disconnect();
  });

  it("creates topics with the preset's 3 partitions, publishes, consumes and routes poison pills to the DLQ", async () => {
    const topic = name("orders");
    const dlq = `${topic}.dlq`;
    await kafka.ensureTopics([topic]);

    const handled: string[] = [];
    await kafka.consume<{ id: string }>({
      groupId: name("orders.g"),
      topic,
      fromBeginning: true,
      handler: async (order) => {
        if (order.id === "bad") throw new NonRetryableError("rejected");
        handled.push(order.id);
      },
    });
    // consume() created the default DLQ, also with the preset's partition count.
    assert.deepEqual(await partitionCounts(raw, [topic, dlq]), { [topic]: 3, [dlq]: 3 });

    const dlqMessages = await readers.collect(dlq);
    await kafka.publish({
      topic,
      messages: [
        { key: "1", value: { id: "ok-1" } },
        { key: "2", value: { id: "bad" } },
        { key: "3", value: { id: "ok-2" } },
      ],
    });

    await waitFor(() => handled.length === 2 && dlqMessages.length === 1, 20_000, "consume and DLQ");
    assert.deepEqual([...handled].sort(), ["ok-1", "ok-2"]);
    const [record] = dlqMessages;
    assert.equal(header(record, "x-origin-topic"), topic);
    assert.match(header(record, "x-event-id") ?? "", /^[0-9a-f-]{36}$/);
  });
});
