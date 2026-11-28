import {
  Partitioners,
  type EachMessagePayload,
  type IHeaders,
  type Kafka,
  type KafkaMessage,
  type Message,
  type PartitionMetadata,
  type RecordMetadata,
} from "kafkajs";
import type { Preset } from "../connection/types.js";
import { DEFAULT_MEMORY_BROKER_MAX_REDELIVERIES, DEFAULT_MEMORY_BROKER_PARTITIONS } from "../shared/defaults.js";

/** A topic to create when the broker starts: a name (DEFAULT partitions: 1) or a name and a partition count. */
export type MemoryTopic = string | { topic: string; partitions?: number | undefined };

/** Options of {@link createMemoryBroker}. */
export interface MemoryBrokerOptions {
  /** Topics that exist from the start. Default none. */
  topics?: readonly MemoryTopic[] | undefined;
  /**
   * What the simulated cluster allows. Only `canCreateTopics` is used:
   * false makes admin `createTopics` reject, like Azure Event Hubs. Default true.
   */
  capabilities?: Preset["capabilities"];
  /** Times a rejected eachMessage is redelivered before it is recorded in `errors` and skipped. Default 10. */
  maxRedeliveries?: number | undefined;
}

/** A stored message, with key, value and headers decoded as UTF-8. */
export interface MemoryRecord {
  topic: string;
  partition: number;
  offset: string;
  key: string | null;
  value: string | null;
  /** Array header values are joined with ",". */
  headers: Record<string, string>;
  /** Epoch ms, as a string. */
  timestamp: string;
}

/** A message a consumer group gave up on after `maxRedeliveries`. */
export interface MemoryDeliveryError {
  groupId: string;
  topic: string;
  partition: number;
  offset: string;
  /** Deliveries, including the first. */
  attempts: number;
  /** The last error eachMessage rejected with. */
  error: unknown;
}

/** An in-memory Kafka for tests. See {@link createMemoryBroker}. */
export interface MemoryBroker {
  /** Pass as `new KafkaService({ clientId, kafka: broker.client })`. Implements the kafkajs calls kafka-kit makes. */
  readonly client: Kafka;
  /**
   * Resolve once every running consumer is idle: no message in flight and
   * none waiting on an unpaused partition. Includes messages that consumers
   * publish while it waits. A retry-topic delay is waited for in real time
   * (use `mock.timers` from `node:test` to skip it).
   */
  drain(): Promise<void>;
  /** Every message of `topic` in the order it was appended; [] for an unknown topic. */
  messages(topic: string): MemoryRecord[];
  /**
   * Create `name` with `partitions` (default 1) if missing.
   * @throws {Error} If `partitions` is not a positive integer, or the topic exists with another partition count.
   */
  createTopic(name: string, partitions?: number): void;
  /** Messages that consumer groups gave up on, in order. */
  readonly errors: readonly MemoryDeliveryError[];
  /**
   * Crash every running consumer of `groupId`, like a kafkajs crash it does
   * not restart itself: each one leaves the group, its in-flight message (if
   * any) settles uncommitted, then it emits `CRASH` with `restart: false`.
   * kafka-kit then restarts it after a backoff (from 1000 ms, jittered; use
   * `mock.timers` to skip it), and it rejoins on `run()`.
   *
   * @param error Passed as the CRASH payload's `error`. Default: an Error naming the group.
   * @throws {Error} If `groupId` has no running consumer.
   */
  crash(groupId: string, error?: unknown): Promise<void>;
}

interface StoredRecord {
  key: Buffer | null;
  value: Buffer | null;
  headers: IHeaders;
  timestamp: string;
}

interface TopicLog {
  partitions: StoredRecord[][];
  /** [partition, offset] of each record, in append order. */
  order: [number, number][];
}

type Listener = (event: { id: number; type: string; timestamp: number; payload: Record<string, unknown> }) => void;
type EachMessage = (payload: EachMessagePayload) => Promise<void>;

interface Member {
  groupId: string;
  memberId: string;
  /** Subscribed topics. */
  subscriptions: Map<string, { log: TopicLog; fromBeginning: boolean }>;
  /** Set by run(); a member only joins its group (and gets messages) after that. */
  eachMessage: EachMessage;
  running: boolean;
  /** Set by crash() until the next run(): an in-flight success is then not committed. */
  crashed: boolean;
  paused: Set<string>;
  inFlight: Promise<void> | undefined;
  emit: (type: string, payload: Record<string, unknown>) => void;
}

interface Group {
  id: string;
  /** Running members in join order; partition p of a topic goes to member p % n of its subscribers. */
  members: Member[];
  /** Next offset to deliver, per topic-partition. */
  committed: Map<string, number>;
  /** Failed deliveries so far, per topic-partition-offset. */
  failures: Map<string, number>;
  pumping: Promise<void> | undefined;
}

interface Delivery {
  member: Member;
  topic: string;
  log: TopicLog;
  partition: number;
  offset: number;
}

/** kafkajs consumer event names (kafkajs/src/consumer/instrumentationEvents.js). */
const CONSUMER_EVENTS = {
  HEARTBEAT: "consumer.heartbeat",
  COMMIT_OFFSETS: "consumer.commit_offsets",
  GROUP_JOIN: "consumer.group_join",
  FETCH: "consumer.fetch",
  FETCH_START: "consumer.fetch_start",
  START_BATCH_PROCESS: "consumer.start_batch_process",
  END_BATCH_PROCESS: "consumer.end_batch_process",
  CONNECT: "consumer.connect",
  DISCONNECT: "consumer.disconnect",
  STOP: "consumer.stop",
  CRASH: "consumer.crash",
  REBALANCING: "consumer.rebalancing",
  RECEIVED_UNSUBSCRIBED_TOPICS: "consumer.received_unsubscribed_topics",
  REQUEST: "consumer.network.request",
  REQUEST_TIMEOUT: "consumer.network.request_timeout",
  REQUEST_QUEUE_SIZE: "consumer.network.request_queue_size",
} as const;

const PRODUCER_EVENTS = {
  CONNECT: "producer.connect",
  DISCONNECT: "producer.disconnect",
  REQUEST: "producer.network.request",
  REQUEST_TIMEOUT: "producer.network.request_timeout",
  REQUEST_QUEUE_SIZE: "producer.network.request_queue_size",
} as const;

const BROKER_NODE = { nodeId: 0, host: "memory-broker", port: 9092 } as const;

const tp = (topic: string, partition: number) => `${topic}\u0000${partition}`;

/**
 * Create an in-memory Kafka for tests, so `KafkaService` runs without Docker:
 *
 * ```ts
 * const broker = createMemoryBroker({ topics: ["orders"] });
 * const kafka = new KafkaService({ clientId: "test", kafka: broker.client });
 * await kafka.consume({ groupId: "g", topic: "orders", handler });
 * await kafka.publish({ topic: "orders", messages: [{ value: { n: 1 } }] });
 * await broker.drain();
 * ```
 *
 * Behavior: messages are partitioned with the kafkajs DefaultPartitioner;
 * each group keeps its own committed offsets (a new group starts at the end
 * unless `fromBeginning`); eachMessage runs serially per group; a rejected
 * eachMessage is redelivered up to `maxRedeliveries` times, then recorded
 * in `errors` and skipped; `GROUP_JOIN` fires when `run()` is called;
 * `crash(groupId)` simulates a consumer crash. No timers are started. Not
 * simulated: rebalances, transactions, eachBatch, compression and auth.
 *
 * @throws {Error} If `maxRedeliveries` is not a non-negative integer, or a topic in `topics` is invalid.
 */
export function createMemoryBroker(options?: MemoryBrokerOptions): MemoryBroker {
  const maxRedeliveries = options?.maxRedeliveries ?? DEFAULT_MEMORY_BROKER_MAX_REDELIVERIES;
  if (!Number.isInteger(maxRedeliveries) || maxRedeliveries < 0) {
    throw new Error(`memory broker: maxRedeliveries must be a non-negative integer, got ${maxRedeliveries}`);
  }
  const canCreateTopics = options?.capabilities?.canCreateTopics ?? true;
  const topics = new Map<string, TopicLog>();
  const groups = new Map<string, Group>();
  const errors: MemoryDeliveryError[] = [];
  let eventId = 0;
  let memberSeq = 0;

  function createTopic(name: string, partitions: number = DEFAULT_MEMORY_BROKER_PARTITIONS): void {
    if (!Number.isInteger(partitions) || partitions < 1) {
      throw new Error(`memory broker: partitions of topic '${name}' must be a positive integer, got ${partitions}`);
    }
    const existing = topics.get(name);
    if (existing) {
      if (existing.partitions.length === partitions) return;
      throw new Error(`memory broker: topic '${name}' already exists with ${existing.partitions.length} partitions`);
    }
    topics.set(name, { partitions: Array.from({ length: partitions }, () => []), order: [] });
  }

  function topicLog(name: string, autoCreate: boolean): TopicLog {
    if (!topics.has(name) && autoCreate) createTopic(name);
    const log = topics.get(name);
    if (!log) throw new Error(`memory broker: topic '${name}' does not exist`);
    return log;
  }

  for (const t of options?.topics ?? []) {
    if (typeof t === "string") createTopic(t);
    else createTopic(t.topic, t.partitions);
  }

  // Delivery engine -------------------------------------------------------

  function ownerOf(group: Group, topic: string, partition: number): Member | undefined {
    const subscribers = group.members.filter((m) => m.subscriptions.has(topic));
    return subscribers[partition % subscribers.length];
  }

  function nextDelivery(group: Group): Delivery | undefined {
    for (const [topic, log] of topics) {
      for (let partition = 0; partition < log.partitions.length; partition++) {
        const member = ownerOf(group, topic, partition);
        if (!member || member.paused.has(tp(topic, partition))) continue;
        const offset = group.committed.get(tp(topic, partition)) ?? log.partitions[partition].length;
        if (offset < log.partitions[partition].length) return { member, topic, log, partition, offset };
      }
    }
    return undefined;
  }

  function schedule(group: Group): void {
    group.pumping ??= pump(group);
  }

  function scheduleTopic(topic: string): void {
    for (const group of groups.values()) {
      if (group.members.some((m) => m.subscriptions.has(topic))) schedule(group);
    }
  }

  async function pump(group: Group): Promise<void> {
    // Yield first, so `group.pumping` is set before the loop can clear it.
    await Promise.resolve();
    for (;;) {
      const next = nextDelivery(group);
      if (!next) {
        // Cleared in the same tick as the check, so a later append always reschedules.
        group.pumping = undefined;
        return;
      }
      await deliver(group, next);
    }
  }

  async function deliver(group: Group, { member, topic, log, partition, offset }: Delivery): Promise<void> {
    const record = log.partitions[partition][offset];
    const key = tp(topic, partition);
    const payload: EachMessagePayload = {
      topic,
      partition,
      message: toKafkaMessage(record, offset),
      heartbeat: () => Promise.resolve(),
      pause: () => {
        member.paused.add(key);
        return () => {
          member.paused.delete(key);
          schedule(group);
        };
      },
    };
    const run = member.eachMessage(payload).then(
      () => ({ ok: true as const }),
      (error: unknown) => ({ ok: false as const, error })
    );
    member.inFlight = run.then(() => undefined);
    const result = await run;
    member.inFlight = undefined;

    const failureKey = `${key}\u0000${offset}`;
    // Crashed mid-delivery: even a success is not committed, like a kafkajs consumer that died.
    if (member.crashed) return;
    if (result.ok) {
      group.committed.set(key, offset + 1);
      group.failures.delete(failureKey);
      return;
    }
    // Stopped mid-delivery (e.g. a wait aborted by stop()): leave it uncommitted for the next member.
    if (!member.running) return;
    const attempts = (group.failures.get(failureKey) ?? 0) + 1;
    if (attempts <= maxRedeliveries) {
      group.failures.set(failureKey, attempts);
      return;
    }
    group.failures.delete(failureKey);
    group.committed.set(key, offset + 1);
    errors.push({ groupId: group.id, topic, partition, offset: String(offset), attempts, error: result.error });
  }

  async function drain(): Promise<void> {
    for (;;) {
      const busy = [...groups.values()].flatMap((g) => (g.pumping ? [g.pumping] : []));
      if (busy.length === 0) return;
      await Promise.all(busy);
    }
  }

  // Events ----------------------------------------------------------------

  function emitter() {
    const listeners = new Map<string, Set<Listener>>();
    return {
      on: (type: string, listener: Listener) => {
        let set = listeners.get(type);
        if (!set) listeners.set(type, (set = new Set()));
        set.add(listener);
        return () => {
          set.delete(listener);
        };
      },
      emit: (type: string, payload: Record<string, unknown>) => {
        const event = { id: ++eventId, type, timestamp: Date.now(), payload };
        for (const listener of listeners.get(type) ?? []) listener(event);
      },
    };
  }

  // kafkajs client ----------------------------------------------------------

  function producer(config?: { allowAutoTopicCreation?: boolean; createPartitioner?: () => Partitioner }) {
    const autoCreate = config?.allowAutoTopicCreation ?? true;
    const partitioner = (config?.createPartitioner ?? Partitioners.DefaultPartitioner)();
    const events = emitter();
    let connected = false;

    const send = (record: { topic: string; messages: Message[] }): Promise<RecordMetadata[]> =>
      settle(() => {
        if (!connected) throw new Error("memory broker: producer is not connected");
        const log = topicLog(record.topic, autoCreate);
        const partitionMetadata = metadataOf(log);
        const targets = record.messages.map((message) => {
          const partition = message.partition ?? partitioner({ topic: record.topic, partitionMetadata, message });
          if (!Number.isInteger(partition) || partition < 0 || partition >= log.partitions.length) {
            throw new Error(
              `memory broker: partition ${partition} does not exist on topic '${record.topic}' (${log.partitions.length} partitions)`
            );
          }
          return partition;
        });
        const baseOffsets = new Map<number, number>();
        record.messages.forEach((message, i) => {
          const partition = targets[i];
          const entries = log.partitions[partition];
          if (!baseOffsets.has(partition)) baseOffsets.set(partition, entries.length);
          log.order.push([partition, entries.length]);
          entries.push(toStored(message));
        });
        scheduleTopic(record.topic);
        return [...baseOffsets.entries()]
          .sort(([a], [b]) => a - b)
          .map(([partition, baseOffset]) => ({
            topicName: record.topic,
            partition,
            errorCode: 0,
            baseOffset: String(baseOffset),
            logAppendTime: "-1",
            logStartOffset: "0",
          }));
      });

    return {
      events: PRODUCER_EVENTS,
      on: events.on,
      isIdempotent: () => false,
      connect: () => {
        connected = true;
        events.emit(PRODUCER_EVENTS.CONNECT, {});
        return Promise.resolve();
      },
      disconnect: () => {
        connected = false;
        events.emit(PRODUCER_EVENTS.DISCONNECT, {});
        return Promise.resolve();
      },
      send,
      sendBatch: async (batch: { topicMessages?: { topic: string; messages: Message[] }[] }) => {
        const results: RecordMetadata[] = [];
        for (const record of batch.topicMessages ?? []) results.push(...(await send(record)));
        return results;
      },
    };
  }

  function consumer(config: { groupId: string; allowAutoTopicCreation?: boolean }) {
    const autoCreate = config.allowAutoTopicCreation ?? true;
    const events = emitter();
    let group = groups.get(config.groupId);
    if (!group) {
      group = { id: config.groupId, members: [], committed: new Map(), failures: new Map(), pumping: undefined };
      groups.set(config.groupId, group);
    }
    const g = group;
    const member: Member = {
      groupId: config.groupId,
      memberId: `${config.groupId}-member-${++memberSeq}`,
      subscriptions: new Map(),
      eachMessage: () => Promise.resolve(),
      running: false,
      crashed: false,
      paused: new Set(),
      inFlight: undefined,
      emit: events.emit,
    };

    const leave = async (type: string): Promise<void> => {
      if (member.running) {
        member.running = false;
        g.members = g.members.filter((m) => m !== member);
        await member.inFlight;
        // Other members take over its partitions.
        schedule(g);
      }
      events.emit(type, {});
    };

    const togglePause = (list: { topic: string; partitions?: number[] }[], pause: boolean) => {
      for (const { topic, partitions } of list) {
        const all = topics.get(topic)?.partitions.map((_, i) => i) ?? [];
        for (const p of partitions ?? all) {
          if (pause) member.paused.add(tp(topic, p));
          else member.paused.delete(tp(topic, p));
        }
      }
      if (!pause) schedule(g);
    };

    return {
      events: CONSUMER_EVENTS,
      on: events.on,
      connect: () => {
        events.emit(CONSUMER_EVENTS.CONNECT, {});
        return Promise.resolve();
      },
      subscribe: (subscription: { topic?: string | RegExp; topics?: (string | RegExp)[]; fromBeginning?: boolean }) => {
        const wanted = subscription.topics ?? (subscription.topic === undefined ? [] : [subscription.topic]);
        return settle(() => {
          for (const t of wanted) {
            const names = typeof t === "string" ? [t] : [...topics.keys()].filter((name) => t.test(name));
            for (const name of names) {
              const log = topicLog(name, autoCreate);
              member.subscriptions.set(name, { log, fromBeginning: subscription.fromBeginning ?? false });
            }
          }
        });
      },
      run: (runConfig?: { eachMessage?: EachMessage }) => {
        if (!runConfig?.eachMessage) {
          return Promise.reject(new Error("memory broker: consumer.run() supports eachMessage only"));
        }
        member.eachMessage = runConfig.eachMessage;
        member.crashed = false;
        if (!member.running) {
          member.running = true;
          g.members.push(member);
        }
        for (const [topic, { log, fromBeginning }] of member.subscriptions) {
          log.partitions.forEach((entries, p) => {
            if (!g.committed.has(tp(topic, p))) g.committed.set(tp(topic, p), fromBeginning ? 0 : entries.length);
          });
        }
        events.emit(CONSUMER_EVENTS.GROUP_JOIN, {
          groupId: g.id,
          memberId: member.memberId,
          leaderId: g.members[0]?.memberId,
          isLeader: g.members[0] === member,
          memberAssignment: assignmentOf(g, member),
          groupProtocol: "RoundRobinAssigner",
          duration: 0,
        });
        schedule(g);
        return Promise.resolve();
      },
      stop: () => leave(CONSUMER_EVENTS.STOP),
      disconnect: () => leave(CONSUMER_EVENTS.DISCONNECT),
      pause: (list: { topic: string; partitions?: number[] }[]) => {
        togglePause(list, true);
      },
      resume: (list: { topic: string; partitions?: number[] }[]) => {
        togglePause(list, false);
      },
    };
  }

  function assignmentOf(group: Group, member: Member): Record<string, number[]> {
    const assignment: Record<string, number[]> = {};
    for (const [topic, { log }] of member.subscriptions) {
      assignment[topic] = log.partitions.map((_, p) => p).filter((p) => ownerOf(group, topic, p) === member);
    }
    return assignment;
  }

  function admin() {
    const offsetsOf = (topic: string) =>
      settle(() =>
        topicLog(topic, false).partitions.map((entries, partition) => ({
          partition,
          offset: String(entries.length),
          high: String(entries.length),
          low: "0",
        }))
      );
    return {
      connect: () => Promise.resolve(),
      disconnect: () => Promise.resolve(),
      listTopics: () => Promise.resolve([...topics.keys()]),
      createTopics: (request: { topics: { topic: string; numPartitions?: number }[] }) =>
        settle(() => {
          if (!canCreateTopics) {
            const names = request.topics.map((t) => t.topic).join(", ");
            throw new Error(
              `memory broker: this cluster cannot create topics (capabilities.canCreateTopics is false): ${names}`
            );
          }
          let created = false;
          for (const { topic, numPartitions } of request.topics) {
            if (topics.has(topic)) continue;
            const partitions =
              numPartitions === undefined || numPartitions === -1 ? DEFAULT_MEMORY_BROKER_PARTITIONS : numPartitions;
            createTopic(topic, partitions);
            created = true;
          }
          return created;
        }),
      describeCluster: () => Promise.resolve({ brokers: [BROKER_NODE], controller: 0, clusterId: "memory-broker" }),
      fetchTopicOffsets: offsetsOf,
      fetchOffsets: (request: { groupId: string; topics?: string[] }) => {
        const group = groups.get(request.groupId);
        const names = request.topics ?? [...topics.keys()];
        return Promise.resolve(
          names.map((topic) => ({
            topic,
            partitions: (topics.get(topic)?.partitions ?? []).map((_, partition) => ({
              partition,
              offset: String(group?.committed.get(tp(topic, partition)) ?? -1),
              metadata: null,
            })),
          }))
        );
      },
    };
  }

  async function crash(groupId: string, error?: unknown): Promise<void> {
    const group = groups.get(groupId);
    const members = group?.members ?? [];
    if (!group || members.length === 0) {
      throw new Error(`memory broker: consumer group '${groupId}' has no running consumer to crash`);
    }
    const reason = error ?? new Error(`memory broker: consumer group '${groupId}' crashed`);
    group.members = [];
    for (const member of members) {
      member.running = false;
      member.crashed = true;
    }
    await Promise.all(members.flatMap((m) => (m.inFlight ? [m.inFlight] : [])));
    for (const member of members) {
      member.emit(CONSUMER_EVENTS.CRASH, { error: reason, groupId, restart: false });
    }
  }

  // The object implements the subset of the kafkajs Kafka API that kafka-kit calls; the rest is absent by design.
  const client = { producer, consumer, admin } as unknown as Kafka;

  return {
    client,
    drain,
    createTopic,
    messages: (topic) => {
      const log = topics.get(topic);
      if (!log) return [];
      return log.order.map(([partition, offset]) =>
        toRecord(topic, partition, offset, log.partitions[partition][offset])
      );
    },
    errors,
    crash,
  };
}

/** Run `fn` now and wrap its result or its throw in a promise, like an async kafkajs call. */
function settle<T>(fn: () => T): Promise<T> {
  return new Promise<T>((resolve) => {
    resolve(fn());
  });
}

type Partitioner = (args: { topic: string; partitionMetadata: PartitionMetadata[]; message: Message }) => number;

function metadataOf(log: TopicLog): PartitionMetadata[] {
  return log.partitions.map((_, partitionId) => ({
    partitionErrorCode: 0,
    partitionId,
    leader: BROKER_NODE.nodeId,
    replicas: [BROKER_NODE.nodeId],
    isr: [BROKER_NODE.nodeId],
  }));
}

const toBuffer = (value: Buffer | string): Buffer => (typeof value === "string" ? Buffer.from(value) : value);

function toStored(message: Message): StoredRecord {
  const headers: IHeaders = {};
  for (const [name, value] of Object.entries(message.headers ?? {})) {
    if (value === undefined) continue;
    headers[name] = Array.isArray(value) ? value.map(toBuffer) : toBuffer(value);
  }
  return {
    key: message.key === undefined || message.key === null ? null : toBuffer(message.key),
    value: message.value === null ? null : toBuffer(message.value),
    headers,
    timestamp: message.timestamp ?? String(Date.now()),
  };
}

/** A fresh copy per delivery, so a handler that mutates the message cannot change the log. */
function toKafkaMessage(record: StoredRecord, offset: number): KafkaMessage {
  const headers: IHeaders = {};
  for (const [name, value] of Object.entries(record.headers)) {
    headers[name] = Array.isArray(value) ? value.map((v) => Buffer.from(v)) : Buffer.from(value as Buffer);
  }
  return {
    key: record.key && Buffer.from(record.key),
    value: record.value && Buffer.from(record.value),
    timestamp: record.timestamp,
    attributes: 0,
    offset: String(offset),
    headers,
  };
}

function toRecord(topic: string, partition: number, offset: number, record: StoredRecord): MemoryRecord {
  const headers: Record<string, string> = {};
  for (const [name, value] of Object.entries(record.headers)) {
    if (value === undefined) continue;
    headers[name] = Array.isArray(value) ? value.map(String).join(",") : String(value);
  }
  return {
    topic,
    partition,
    offset: String(offset),
    key: record.key?.toString() ?? null,
    value: record.value?.toString() ?? null,
    headers,
    timestamp: record.timestamp,
  };
}
