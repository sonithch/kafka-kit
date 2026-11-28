import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { Partitioners, type EachMessagePayload } from "kafkajs";
import { createMemoryBroker } from "../../../src/testing/index.js";
import { KafkaService, NonRetryableError } from "../../../src/index.js";
import { DEFAULT_MEMORY_BROKER_MAX_REDELIVERIES } from "../../../src/shared/defaults.js";
import { recordingLogger, within } from "../../helpers/logger.js";

type EachMessage = (payload: EachMessagePayload) => Promise<void>;

async function startConsumer(
  broker: ReturnType<typeof createMemoryBroker>,
  groupId: string,
  topic: string,
  eachMessage: EachMessage,
  fromBeginning = false
) {
  const consumer = broker.client.consumer({ groupId });
  await consumer.connect();
  await consumer.subscribe({ topics: [topic], fromBeginning });
  await consumer.run({ eachMessage });
  return consumer;
}

async function send(broker: ReturnType<typeof createMemoryBroker>, topic: string, values: string[], key?: string) {
  const producer = broker.client.producer();
  await producer.connect();
  const metadata = await producer.send({ topic, messages: values.map((value) => ({ key: key ?? null, value })) });
  await producer.disconnect();
  return metadata;
}

describe("createMemoryBroker: producer and topics", () => {
  it("partitions keyed messages exactly like the kafkajs DefaultPartitioner", async () => {
    const broker = createMemoryBroker({ topics: [{ topic: "orders", partitions: 8 }] });
    const keys = ["a", "b", "customer-42", "zz", "order-1001"];
    const producer = broker.client.producer();
    await producer.connect();
    await producer.send({ topic: "orders", messages: keys.map((key) => ({ key, value: "{}" })) });

    const partitioner = Partitioners.DefaultPartitioner();
    const partitionMetadata = Array.from({ length: 8 }, (_, partitionId) => ({
      partitionErrorCode: 0,
      partitionId,
      leader: 0,
      replicas: [0],
      isr: [0],
    }));
    const expected = keys.map((key) =>
      partitioner({ topic: "orders", partitionMetadata, message: { key, value: "{}" } })
    );
    assert.deepEqual(
      broker.messages("orders").map((m) => [m.key, m.partition]),
      keys.map((key, i) => [key, expected[i]])
    );
  });

  it("assigns offsets per partition and returns kafkajs-shaped record metadata", async () => {
    const broker = createMemoryBroker({ topics: ["orders"] });
    const metadata = await send(broker, "orders", ['{"n":1}', '{"n":2}']);
    assert.deepEqual(metadata, [
      { topicName: "orders", partition: 0, errorCode: 0, baseOffset: "0", logAppendTime: "-1", logStartOffset: "0" },
    ]);
    await send(broker, "orders", ['{"n":3}']);
    assert.deepEqual(
      broker.messages("orders").map((m) => [m.offset, m.value]),
      [
        ["0", '{"n":1}'],
        ["1", '{"n":2}'],
        ["2", '{"n":3}'],
      ]
    );
  });

  it("keeps an explicit partition, headers and timestamp, and decodes them in messages()", async () => {
    const broker = createMemoryBroker({ topics: [{ topic: "orders", partitions: 3 }] });
    const producer = broker.client.producer();
    await producer.connect();
    await producer.send({
      topic: "orders",
      messages: [
        {
          partition: 2,
          value: Buffer.from("x"),
          timestamp: "123",
          headers: { a: "1", b: Buffer.from("2"), c: ["3", "4"] },
        },
        { partition: 1, value: null },
      ],
    });
    const [first, second] = broker.messages("orders");
    assert.deepEqual(first, {
      topic: "orders",
      partition: 2,
      offset: "0",
      key: null,
      value: "x",
      headers: { a: "1", b: "2", c: "3,4" },
      timestamp: "123",
    });
    assert.equal(second.value, null);
    assert.equal(second.partition, 1);
    await assert.rejects(producer.send({ topic: "orders", messages: [{ partition: 3, value: "x" }] }), /partition 3/);
  });

  it("returns no messages for an unknown topic", () => {
    assert.deepEqual(createMemoryBroker().messages("nope"), []);
  });

  it("auto-creates a topic on send unless the producer disables it, like kafkajs", async () => {
    const broker = createMemoryBroker();
    await send(broker, "auto", ["{}"]);
    assert.equal(broker.messages("auto").length, 1);

    const strict = broker.client.producer({ allowAutoTopicCreation: false });
    await strict.connect();
    await assert.rejects(
      strict.send({ topic: "missing", messages: [{ value: "{}" }] }),
      /topic 'missing' does not exist/
    );
  });

  it("rejects a send before connect", async () => {
    const producer = createMemoryBroker().client.producer();
    await assert.rejects(producer.send({ topic: "t", messages: [{ value: "{}" }] }), /producer is not connected/);
  });

  it("sends to several topics with sendBatch", async () => {
    const broker = createMemoryBroker();
    const producer = broker.client.producer();
    await producer.connect();
    await producer.sendBatch({
      topicMessages: [
        { topic: "a", messages: [{ value: "1" }] },
        { topic: "b", messages: [{ value: "2" }] },
      ],
    });
    assert.equal(broker.messages("a").length + broker.messages("b").length, 2);
  });

  it("createTopic() is idempotent but rejects another partition count", () => {
    const broker = createMemoryBroker();
    broker.createTopic("t", 4);
    broker.createTopic("t", 4);
    assert.throws(() => {
      broker.createTopic("t", 2);
    }, /topic 't' already exists with 4 partitions/);
    assert.throws(() => {
      broker.createTopic("u", 0);
    }, /positive integer/);
  });
});

describe("createMemoryBroker: admin", () => {
  it("lists, creates and describes topics", async () => {
    const broker = createMemoryBroker({ topics: ["existing"] });
    const admin = broker.client.admin();
    await admin.connect();
    assert.equal(await admin.createTopics({ topics: [{ topic: "new", numPartitions: 5 }] }), true);
    assert.equal(await admin.createTopics({ topics: [{ topic: "existing" }] }), false);
    assert.deepEqual((await admin.listTopics()).sort(), ["existing", "new"]);
    assert.equal((await admin.fetchTopicOffsets("new")).length, 5);
    await send(broker, "existing", ["{}", "{}"]);
    assert.deepEqual(await admin.fetchTopicOffsets("existing"), [{ partition: 0, offset: "2", high: "2", low: "0" }]);
    await assert.rejects(admin.fetchTopicOffsets("nope"), /topic 'nope' does not exist/);
    const cluster = await admin.describeCluster();
    assert.equal(cluster.brokers.length, 1);
    await admin.disconnect();
  });

  it("rejects createTopics when capabilities.canCreateTopics is false, like Event Hubs", async () => {
    const broker = createMemoryBroker({ capabilities: { canCreateTopics: false } });
    const admin = broker.client.admin();
    await assert.rejects(admin.createTopics({ topics: [{ topic: "t" }] }), /cannot create topics/);
    broker.createTopic("t", 1);
    assert.deepEqual(await admin.listTopics(), ["t"]);
  });
});

describe("createMemoryBroker: consumers", () => {
  it("fires GROUP_JOIN after run() and delivers kafkajs-shaped messages", async () => {
    const broker = createMemoryBroker({ topics: ["orders"] });
    const joins: unknown[] = [];
    const seen: EachMessagePayload[] = [];
    const consumer = broker.client.consumer({ groupId: "g" });
    consumer.on(consumer.events.GROUP_JOIN, (e) => joins.push(e.payload.groupId));
    await consumer.connect();
    await consumer.subscribe({ topic: "orders" });
    assert.deepEqual(joins, []);
    await consumer.run({ eachMessage: async (p) => void seen.push(p) });
    assert.deepEqual(joins, ["g"]);

    await send(broker, "orders", ['{"n":1}'], "k");
    await broker.drain();
    assert.equal(seen.length, 1);
    const { topic, partition, message } = seen[0];
    assert.equal(topic, "orders");
    assert.equal(partition, 0);
    assert.equal(message.offset, "0");
    assert.equal(message.key?.toString(), "k");
    assert.equal(message.value?.toString(), '{"n":1}');
    await seen[0].heartbeat();
    await consumer.disconnect();
  });

  it("keeps committed offsets per group and starts a new group at the end unless fromBeginning", async () => {
    const broker = createMemoryBroker({ topics: ["orders"] });
    await send(broker, "orders", ["1"]);
    const a: string[] = [];
    const b: string[] = [];
    const late: string[] = [];
    const first = await startConsumer(
      broker,
      "a",
      "orders",
      async ({ message }) => void a.push(String(message.value)),
      true
    );
    await startConsumer(broker, "b", "orders", async ({ message }) => void b.push(String(message.value)));
    await send(broker, "orders", ["2"]);
    await broker.drain();
    assert.deepEqual(a, ["1", "2"]);
    assert.deepEqual(b, ["2"], "a new group without fromBeginning starts at the end");

    await first.disconnect();
    await send(broker, "orders", ["3"]);
    await startConsumer(broker, "a", "orders", async ({ message }) => void late.push(String(message.value)), true);
    await broker.drain();
    assert.deepEqual(late, ["3"], "a group resumes from its committed offset");
  });

  it("splits partitions between the members of one group", async () => {
    const broker = createMemoryBroker({ topics: [{ topic: "orders", partitions: 2 }] });
    const seen: [string, number][] = [];
    await startConsumer(broker, "g", "orders", async ({ partition }) => void seen.push(["m1", partition]));
    await startConsumer(broker, "g", "orders", async ({ partition }) => void seen.push(["m2", partition]));
    const producer = broker.client.producer();
    await producer.connect();
    await producer.send({
      topic: "orders",
      messages: [
        { partition: 0, value: "x" },
        { partition: 1, value: "y" },
      ],
    });
    await broker.drain();
    assert.deepEqual(seen.sort(), [
      ["m1", 0],
      ["m2", 1],
    ]);
  });

  it("calls eachMessage serially", async () => {
    const broker = createMemoryBroker({ topics: [{ topic: "orders", partitions: 4 }] });
    let running = 0;
    let maxRunning = 0;
    await startConsumer(broker, "g", "orders", async () => {
      running++;
      maxRunning = Math.max(maxRunning, running);
      await new Promise((resolve) => setImmediate(resolve));
      running--;
    });
    const producer = broker.client.producer();
    await producer.connect();
    await producer.send({
      topic: "orders",
      messages: [0, 1, 2, 3, 0, 1].map((partition) => ({ partition, value: "x" })),
    });
    await broker.drain();
    assert.equal(maxRunning, 1);
  });

  it(`redelivers a rejected message ${DEFAULT_MEMORY_BROKER_MAX_REDELIVERIES} times, then records it in errors and moves on`, async () => {
    const broker = createMemoryBroker({ topics: ["orders"] });
    const calls: string[] = [];
    await startConsumer(broker, "g", "orders", async ({ message }) => {
      calls.push(String(message.value));
      if (String(message.value) === "bad") throw new Error("handler failed");
    });
    await send(broker, "orders", ["bad", "good"]);
    await broker.drain();
    assert.equal(calls.filter((c) => c === "bad").length, 1 + DEFAULT_MEMORY_BROKER_MAX_REDELIVERIES);
    assert.deepEqual(calls.at(-1), "good");
    assert.equal(broker.errors.length, 1);
    const [failure] = broker.errors;
    assert.equal(failure.groupId, "g");
    assert.equal(failure.topic, "orders");
    assert.equal(failure.offset, "0");
    assert.match(String(failure.error), /handler failed/);
  });

  it("honors maxRedeliveries", async () => {
    const broker = createMemoryBroker({ topics: ["orders"], maxRedeliveries: 0 });
    let calls = 0;
    await startConsumer(broker, "g", "orders", async () => {
      calls++;
      throw new Error("boom");
    });
    await send(broker, "orders", ["x"]);
    await broker.drain();
    assert.equal(calls, 1);
    assert.equal(broker.errors.length, 1);
  });

  it("stops delivering a paused partition until it is resumed", async () => {
    const broker = createMemoryBroker({ topics: ["orders"] });
    const seen: string[] = [];
    let resume: (() => void) | undefined;
    await startConsumer(broker, "g", "orders", async (payload) => {
      seen.push(String(payload.message.value));
      if (seen.length === 1) resume = payload.pause();
    });
    await send(broker, "orders", ["1", "2"]);
    await broker.drain();
    assert.deepEqual(seen, ["1"], "drain() does not wait for a paused partition");
    resume?.();
    await broker.drain();
    assert.deepEqual(seen, ["1", "2"]);
  });

  it("drain() waits for messages that consumers publish to other consumers", async () => {
    const broker = createMemoryBroker({ topics: ["a", "b"] });
    const producer = broker.client.producer();
    await producer.connect();
    const seen: string[] = [];
    await startConsumer(broker, "ga", "a", async ({ message }) => {
      await producer.send({ topic: "b", messages: [{ value: message.value }] });
    });
    await startConsumer(broker, "gb", "b", async ({ message }) => void seen.push(String(message.value)));
    await producer.send({ topic: "a", messages: [{ value: "hop" }] });
    await broker.drain();
    assert.deepEqual(seen, ["hop"]);
  });

  it("disconnect() waits for the in-flight message and does not count its failure", async () => {
    const broker = createMemoryBroker({ topics: ["orders"] });
    let release: (() => void) | undefined;
    let started: (() => void) | undefined;
    const startedPromise = new Promise<void>((resolve) => (started = resolve));
    const consumer = await startConsumer(broker, "g", "orders", async () => {
      started?.();
      await new Promise<void>(
        (_, reject) =>
          (release = () => {
            reject(new Error("aborted by stop"));
          })
      );
    });
    await send(broker, "orders", ["x"]);
    await startedPromise;
    let disconnected = false;
    const stopping = consumer.disconnect().then(() => (disconnected = true));
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(disconnected, false);
    release?.();
    await within(stopping, 1000);
    await broker.drain();
    assert.deepEqual(broker.errors, []);

    // The uncommitted message is redelivered to the next member of the group.
    const seen: string[] = [];
    await startConsumer(broker, "g", "orders", async ({ message }) => void seen.push(String(message.value)));
    await broker.drain();
    assert.deepEqual(seen, ["x"]);
  });

  it("rejects subscribe to a missing topic when auto-creation is off, and supports RegExp topics", async () => {
    const broker = createMemoryBroker({ topics: ["orders.created", "orders.paid", "users"] });
    const strict = broker.client.consumer({ groupId: "g", allowAutoTopicCreation: false });
    await assert.rejects(strict.subscribe({ topics: ["missing"] }), /topic 'missing' does not exist/);

    const seen: string[] = [];
    const consumer = broker.client.consumer({ groupId: "re" });
    await consumer.subscribe({ topics: [/^orders\./], fromBeginning: true });
    await consumer.run({ eachMessage: async ({ topic }) => void seen.push(topic) });
    await send(broker, "orders.paid", ["{}"]);
    await send(broker, "users", ["{}"]);
    await broker.drain();
    assert.deepEqual(seen, ["orders.paid"]);
  });

  it("restarts cleanly when run() is called again on the same consumer", async () => {
    const broker = createMemoryBroker({ topics: ["orders"] });
    const seen: string[] = [];
    const consumer = await startConsumer(broker, "g", "orders", async () => void seen.push("old"));
    await consumer.run({ eachMessage: async () => void seen.push("new") });
    await send(broker, "orders", ["x"]);
    await broker.drain();
    assert.deepEqual(seen, ["new"]);
  });

  it("pauses and resumes topics through the consumer, and stop() leaves the group", async () => {
    const broker = createMemoryBroker({ topics: [{ topic: "orders", partitions: 2 }] });
    const seen: number[] = [];
    const consumer = await startConsumer(broker, "g", "orders", async ({ partition }) => void seen.push(partition));
    consumer.pause([{ topic: "orders" }]);
    const producer = broker.client.producer();
    await producer.connect();
    await producer.send({
      topic: "orders",
      messages: [
        { partition: 0, value: "a" },
        { partition: 1, value: "b" },
      ],
    });
    await broker.drain();
    assert.deepEqual(seen, []);
    consumer.resume([{ topic: "orders", partitions: [1] }]);
    await broker.drain();
    assert.deepEqual(seen, [1]);
    consumer.resume([{ topic: "orders" }]);
    await broker.drain();
    assert.deepEqual(seen, [1, 0]);

    await consumer.stop();
    await producer.send({ topic: "orders", messages: [{ partition: 0, value: "c" }] });
    await broker.drain();
    assert.deepEqual(seen, [1, 0], "a stopped consumer gets no messages");
  });

  it("rejects run() without eachMessage", async () => {
    const consumer = createMemoryBroker({ topics: ["orders"] }).client.consumer({ groupId: "g" });
    await assert.rejects(consumer.run({ eachBatch: async () => {} }), /supports eachMessage only/);
  });

  it("reports committed group offsets through admin.fetchOffsets()", async () => {
    const broker = createMemoryBroker({ topics: ["orders", "other"] });
    await startConsumer(broker, "g", "orders", async () => {}, true);
    await send(broker, "orders", ["1", "2"]);
    await broker.drain();
    const admin = broker.client.admin();
    assert.deepEqual(await admin.fetchOffsets({ groupId: "g", topics: ["orders"] }), [
      { topic: "orders", partitions: [{ partition: 0, offset: "2", metadata: null }] },
    ]);
    const all = await admin.fetchOffsets({ groupId: "unknown" });
    assert.deepEqual(
      all.map((t) => [t.topic, t.partitions[0]?.offset]),
      [
        ["orders", "-1"],
        ["other", "-1"],
      ]
    );
  });

  it("rejects a maxRedeliveries that is not a non-negative integer", () => {
    for (const maxRedeliveries of [-1, 1.5]) {
      assert.throws(() => createMemoryBroker({ maxRedeliveries }), /maxRedeliveries must be a non-negative integer/);
    }
  });

  it("removes an event listener with the function on() returns", async () => {
    const broker = createMemoryBroker({ topics: ["orders"] });
    const consumer = broker.client.consumer({ groupId: "g" });
    let joins = 0;
    const remove = consumer.on(consumer.events.GROUP_JOIN, () => {
      joins++;
    });
    remove();
    await consumer.subscribe({ topic: "orders" });
    await consumer.run({ eachMessage: async () => {} });
    assert.equal(joins, 0);
  });
});

describe("createMemoryBroker with KafkaService", () => {
  const options = (broker: ReturnType<typeof createMemoryBroker>) => ({
    clientId: "memory-test",
    kafka: broker.client,
    logger: recordingLogger(),
  });

  it("routes a NonRetryableError to <topic>.dlq end to end", async () => {
    const broker = createMemoryBroker();
    const kafka = new KafkaService(options(broker));
    await kafka.ensureTopics([{ topic: "orders", partitions: 2 }]);
    const handled: unknown[] = [];
    await kafka.consume({
      groupId: "billing",
      topic: "orders",
      handler: async (payload) => {
        handled.push(payload);
        throw new NonRetryableError("bad order");
      },
    });
    await kafka.publish({ topic: "orders", messages: [{ key: "o-1", value: { n: 1 }, headers: { "x-trace": "t1" } }] });
    await broker.drain();

    assert.deepEqual(handled, [{ n: 1 }]);
    const dlq = broker.messages("orders.dlq");
    assert.equal(dlq.length, 1);
    assert.equal(dlq[0]?.value, '{"n":1}');
    assert.equal(dlq[0]?.key, "o-1");
    assert.equal(dlq[0]?.headers["x-origin-topic"], "orders");
    assert.equal(dlq[0]?.headers["x-trace"], "t1");
    assert.deepEqual(broker.errors, []);
    await kafka.disconnect();
  });

  it("moves a failing message through a retry topic to the DLQ", async () => {
    const broker = createMemoryBroker({ topics: ["orders"] });
    const kafka = new KafkaService(options(broker));
    let calls = 0;
    await kafka.consume({
      groupId: "billing",
      topic: "orders",
      retry: { attempts: 1, topicDelaysMs: [5] },
      handler: async () => {
        calls++;
        throw new Error("downstream down");
      },
    });
    await kafka.publish({ topic: "orders", messages: [{ value: { n: 2 } }] });
    await within(broker.drain(), 5000);

    assert.equal(calls, 2);
    assert.equal(broker.messages("orders.retry.1").length, 1);
    const dlq = broker.messages("orders.dlq");
    assert.equal(dlq.length, 1);
    assert.equal(dlq[0]?.headers["x-origin-topic"], "orders");
    assert.equal(dlq[0]?.headers["x-retry-count"], "1");
    await kafka.disconnect();
  });
});
