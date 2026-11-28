# kafka-kit

[![npm version](https://img.shields.io/npm/v/kafka-kit-js.svg)](https://www.npmjs.com/package/kafka-kit-js)
[![npm downloads](https://img.shields.io/npm/dm/kafka-kit-js.svg)](https://www.npmjs.com/package/kafka-kit-js)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](https://opensource.org/licenses/MIT)
[![CI](https://github.com/sonithch/kafka-kit/actions/workflows/ci.yml/badge.svg)](https://github.com/sonithch/kafka-kit/actions/workflows/ci.yml)

**Kafka consumers that don't die on a bad message.**

kafka-kit wraps kafkajs with bounded retries, delayed retry topics and a Dead Letter Queue (DLQ) that is on by default. One shared idempotent producer per service, JSON in and out.

```typescript
import { KafkaService } from "kafka-kit-js";

const kafka = new KafkaService({ clientId: "order-service", brokers: ["localhost:9092"] });
kafka.shutdownOnSignals(); // stop cleanly on SIGTERM/SIGINT

await kafka.ensureTopics(["orders.created"]);
await kafka.consume<{ orderId: string }>({
  groupId: "order-processing",
  topic: "orders.created",
  retry: { attempts: 3, topicDelaysMs: [5_000, 60_000] }, // bad messages go to orders.created.dlq
  handler: async (order) => console.log("processing", order.orderId),
});
```

```text
orders.created ──fail──▶ orders.created.retry.1 ──fail──▶ orders.created.retry.2 ──fail──▶ orders.created.dlq
 (3 tries in place)        (after 5 s)                     (after 60 s)                   (kept for replay)

Poison pills (bad JSON, NonRetryableError) skip the retry topics and go straight to the DLQ.
```

| Consume with retries + DLQ, same behavior | Lines of code |
|---|---|
| kafka-kit | ~31 |
| raw kafkajs | ~124 |

Measured in a dry run: in-place retries with backoff, two delayed retry topics, DLQ forwarding with origin headers, and graceful shutdown.

---

## Why kafka-kit?

Raw Kafka drivers like `kafkajs` often cause these problems in production:
1. **The poison-pill death loop:** An unparseable message crashes the consumer, triggers a rebalance, and crashes the group again, forever.
2. **Producer sprawl:** A producer per module or request wastes broker connections and idempotence IDs.
3. **Complex offset math:** Hand-rolled offset commits and manual batch slicing.

kafka-kit gives you **one client** with production guardrails on by default.

---

## Features

* **DLQ on by default:** Every consumer gets a DLQ named `${topic}.dlq`. Messages that fail JSON decoding (`DeserializationError`) and messages your handler marks with `NonRetryableError` go there with the original payload and headers, instead of retrying forever. All other errors retry. A `SyntaxError` thrown by your own handler code is a normal, retryable error. If the DLQ is unreachable, kafka-kit retries with backoff and then refuses to drop the message.
* **Bounded retries:** In-place retries with backoff, then delayed retry topics (`orders.retry.1`, `orders.retry.2`, …), then the DLQ. A flaky dependency cannot block a partition forever.
* **One shared producer:** A single long-lived, idempotent producer (and a lazily connected admin) per service, reused by every `publish()`, DLQ forward and retry hop. Consumers keep their own connections, as Kafka requires.
* **Idempotent producer:** Always idempotent with `acks: all`, so network retries never write duplicates.
* **Tombstone-safe:** A tombstone (`value: null`) is published as a true `null` (so compacted topics delete the key) and delivered to your handler as `null`.
* **JSON in, JSON out:** Every value (strings too) is JSON-encoded on publish and parsed on consume. Handlers get `key` and `headers` as plain strings, not Buffers.
* **Self-healing consumers:** kafkajs leaves a consumer dead after a non-retriable crash (for example "group coordinator not found" during a broker restart). kafka-kit restarts it with capped, jittered backoff.
* **No surprise topics:** Broker auto-creation is always off. Topics come from `ensureTopics()`, and `consume()` creates its own retry topics and DLQ.
* **KRaft-ready topic creation:** `ensureTopics()` waits until new partitions have a serving leader, so the first publish on Kafka 3.3+/4.x does not hit not-leader errors.
* **Fast, bounded shutdown:** `shutdownOnSignals()` stops consumers before the producer, so in-flight DLQ forwards finish. Stopping never waits for a retry-topic delay.
* **Health checks that never hang:** `getClusterHealth()` times out after 800 ms (`healthCheckTimeoutMs`) and returns `isHealthy: false` when the cluster does not answer.
* **Clear errors:** A failed first connect rejects with `KafkaConnectionError`, which names the brokers (the kafkajs error is in `.cause`). Topic errors name the topic.
* **Managed-cluster ready:** `ssl`/`sasl` options for Confluent Cloud, MSK, Aiven and others.
* **Slow-handler safe:** Handlers get `heartbeat()`/`pause()` so long work does not trigger a rebalance. `sessionTimeout` is configurable per consumer.
* **Strict-TS friendly:** Optional options accept an explicit `undefined`, so `exactOptionalPropertyTypes` projects compile cleanly.
* **No framework:** Works with Fastify, Express, Hono, Next.js, or a standalone worker.
* **Dual ESM and CommonJS:** Both `import` and `require()` work.
* **Pluggable logging:** Structured JSON logs by default, or plug in Pino, Winston or your own logger.

---

## Installation

```bash
npm install kafka-kit-js kafkajs
# or
yarn add kafka-kit-js kafkajs
# or
pnpm add kafka-kit-js kafkajs
```

*Requires Node.js >= 18.0.0*

---

## Usage

### 1. Initialize the client

```typescript
import { KafkaService } from "kafka-kit-js";

const kafka = new KafkaService({
  clientId: "order-service",
  brokers: ["localhost:9092"], // or set KAFKA_BROKERS; throws at startup if neither is set
});
kafka.shutdownOnSignals(); // disconnect cleanly on SIGTERM/SIGINT

// Broker auto-creation is off, so create your topics first (default 16 partitions).
await kafka.ensureTopics([{ topic: "orders.created", partitions: 16 }]);
```

---

### 2. Publish messages

```typescript
await kafka.publish({
  topic: "orders.created",
  messages: [
    {
      key: "order-456", // partition key, for ordering
      value: { orderId: "order-456", amount: 99.99, items: ["item-1", "item-2"] },
      headers: { "x-request-id": "req-xyz-123" },
    },
  ],
});
```

Values are JSON-encoded (strings too, so consumers can always parse them). `null` publishes a tombstone, and a `Buffer` is sent as raw bytes. Messages are not compressed by default; see [Advanced options](#9-advanced-options).

---

### 3. Consume with DLQ poison-pill routing

A message is a poison pill when it fails JSON decoding (`DeserializationError`) or when your handler throws `NonRetryableError`. kafka-kit forwards the original bytes and headers to the DLQ and commits the offset, so the group does not stall. Any other error is transient and is retried (see section 4).

```typescript
import { KafkaService, NonRetryableError } from "kafka-kit-js";

const kafka = new KafkaService({ clientId: "order-service", brokers: ["localhost:9092"] });

type Order = { orderId: string; amount: number };

await kafka.consume<Order>({
  groupId: "order-processing-group",
  topic: "orders.created",
  // dlqTopic defaults to "orders.created.dlq" (created if missing)
  fromBeginning: true, // a new group reads existing messages; default false skips them
  handler: async (order, message, { heartbeat }) => {
    // message: { key, headers, offset, timestamp }, all strings
    if (!order.orderId) {
      throw new NonRetryableError("Missing orderId in payload"); // goes to the DLQ
    }
    await processOrder(order); // call heartbeat() here if this can run long
  },
});

// consume() returns once the consumer runs. Keep the process alive and
// disconnect only on shutdown:
kafka.shutdownOnSignals();
```

`fromBeginning` applies only to a group with no committed offsets. A new group with the default `false` starts at the latest offset and skips earlier messages.

**DLQ options:**
- Omit `dlqTopic` to use `${topic}.dlq`.
- Set `dlqTopic: "orders.dlq"` to use another name.
- Set `dlqTopic: false` to turn the DLQ off. Then a poison pill is rethrown on every delivery and **blocks its partition** until you fix or skip it.

**DLQ headers.** Each DLQ record keeps the original key, value and headers, and adds:

| Header | Value |
|---|---|
| `x-origin-topic` | Topic the message was first read from |
| `x-origin-partition` | Its partition |
| `x-origin-offset` | Its offset |
| `x-exception-message` | The error, as a string |
| `x-failed-at` | Epoch ms when it was forwarded |
| `x-retry-count` | Retry-topic stages it went through (only when `retry.topicDelaysMs` is set) |

The `x-origin-*` headers always point to the main topic, also after retry-topic hops. This lets you replay a DLQ record to its source topic directly.

To change what counts as a poison pill, pass `isPoisonPill`:

```typescript
import { isPoisonPill } from "kafka-kit-js";

class ValidationError extends Error {}

await kafka.consume({
  groupId: "order-processing-group",
  topic: "orders.created",
  isPoisonPill: (err) => isPoisonPill(err) || err instanceof ValidationError,
  handler: async () => {
    /* ... */
  },
});
```

---

### 4. Bounded retries and retry topics

Without `retry`, a transient error is rethrown and kafkajs retries it indefinitely. Set `retry` to bound that:

```typescript
await kafka.consume({
  groupId: "order-processing-group",
  topic: "orders.created",
  retry: {
    attempts: 3, // in-place tries per delivery (default 3)
    backoffMs: 200, // ~200 ms, ~400 ms, ... between tries (default 200)
    jitter: true, // randomize each wait to 50–100% of it (default true)
    topicDelaysMs: [5_000, 60_000], // optional: retry topics, then the DLQ
  },
  handler: async () => {
    /* ... */
  },
});
```

When in-place attempts run out, the message moves to `orders.created.retry.1` and is handled again after 5 s, then to `orders.created.retry.2` after 60 s, then to the DLQ. Each hop sets `x-retry-count` and keeps the original `x-origin-*` headers. Each stage runs as its own consumer group (`order-processing-group.retry.N`), so a delayed message never holds up the main topic.

`consume()` creates the retry topics and the DLQ if they are missing, with 16 partitions each by default (or `KAFKA_PARTITIONS`). `retryTopicName()` gives their names. Create the main topic yourself, since its partition count matters.

Jitter keeps consumers that failed together from retrying in lockstep. DLQ publish retries are jittered the same way (`dlqRetry.jitter`). Retry-topic delays are exact, because each stage relies on messages becoming due in order.

Stopping a consumer does not wait for a retry-topic delay. The waiting message is not committed, so it is redelivered after restart. (Before 0.2.0, a delay longer than the shutdown timeout blocked shutdown.)

With `dlqTopic: false`, exhausted retries are rethrown, and poison pills skip the retry topics (retrying cannot fix them).

---

### 5. Graceful shutdown

```typescript
// On SIGTERM/SIGINT: stop consumers, then the producer and admin, then exit.
// A second signal or the timeout exits immediately.
kafka.shutdownOnSignals({ timeoutMs: 10_000 });
```

Pass `exit: false` to disconnect without calling `process.exit()`. The returned function removes the handlers. Use your own shutdown when Kafka is one part of a larger app (HTTP server, database pools, log flushing):

```typescript
process.once("SIGTERM", async () => {
  await server.close();
  await kafka.disconnect(); // stops consumers, then the producer and admin
  await db.end();
});
```

---

### 6. Topic management and health checks

```typescript
// Idempotently ensure topics exist before starting workers. Defaults:
// 16 partitions, the broker's default replication factor. Warns on an
// explicit replicationFactor: 1, and tolerates a concurrent replica
// winning the create race.
await kafka.ensureTopics([
  "audit.events", // defaults
  { topic: "orders.created", partitions: 32 },
  { topic: "orders.created.dlq", partitions: 4 }, // optional: consume() creates it with defaults
]);

// Kubernetes readiness/liveness probe. Never throws and never hangs: a
// cluster that does not answer within healthCheckTimeoutMs (default 800 ms)
// gives { isHealthy: false, brokers: 0 }.
// A healthy result is cached for healthCheckTtlMs (default 10 s); a failed
// check is never cached.
const health = await kafka.getClusterHealth();
console.log(health); // { isHealthy: true, brokers: 3 }
```

---

### 7. Custom logger (Pino, Winston)

```typescript
import pino from "pino";
import { KafkaService } from "kafka-kit-js";

const pinoLogger = pino();

const kafka = new KafkaService({
  clientId: "payment-worker",
  brokers: ["localhost:9092"],
  logger: {
    info: (msg, ctx) => pinoLogger.info(ctx, msg),
    warn: (msg, ctx) => pinoLogger.warn(ctx, msg),
    error: (msg, ctx) => pinoLogger.error(ctx, msg),
    debug: (msg, ctx) => pinoLogger.debug(ctx, msg),
  },
});
```

kafkajs's own logs (connections, group joins, partition assignments) go to the same logger and follow `LOG_LEVEL` (see [Environment variables](#environment-variables)). DEBUG lines need the optional `debug` method.

---

### 8. Security (SSL / SASL)

```typescript
const kafka = new KafkaService({
  clientId: "order-service",
  brokers: ["pkc-xxxx.confluent.cloud:9092"],
  ssl: true,
  sasl: { mechanism: "plain", username: process.env.KAFKA_KEY!, password: process.env.KAFKA_SECRET! },
});
```

Need other kafkajs settings (broker discovery, custom timeouts)? Build the client yourself and pass it as `kafka: new Kafka({...})`. kafka-kit's retry and logging defaults then do not apply.

---

### 9. Advanced options

```typescript
import { KafkaService, CompressionTypes, registerCompressionCodec } from "kafka-kit-js";

const kafka = new KafkaService({
  clientId: "order-service",
  brokers: ["localhost:9092"],
  defaultCompression: CompressionTypes.Snappy, // default: no compression
  healthCheckTtlMs: 15_000,
});

// Snappy and GZIP are built in. Add another codec (e.g. LZ4 via `kafkajs-lz4`) globally:
// registerCompressionCodec(CompressionTypes.LZ4, new LZ4Codec().codec);

await kafka.consume({
  groupId: "order-processing-group",
  topic: "orders.created",
  dlqTopic: "orders.dlq",
  sessionTimeout: 45_000, // raise if handlers can run long without calling heartbeat()
  dlqRetry: { maxAttempts: 5, baseDelayMs: 300 }, // DLQ publish retry policy
  handler: async () => {
    /* ... */
  },
});
```

---

## Environment variables

| Variable | Default | Effect |
|---|---|---|
| `KAFKA_BROKERS` | none | Comma-separated `host:port` list. Used when `brokers` is not passed. Startup throws if neither is set. |
| `KAFKA_PARTITIONS` | `16` | Partitions for topics that `ensureTopics()` and `consume()` create without an explicit count. |
| `KAFKA_REPLICATION_FACTOR` | `-1` (broker default) | Replication factor for created topics without an explicit value. |
| `LOG_LEVEL` | `info` (kafkajs logs: `warn`) | `debug`, `info`, `warn`, `error` or `silent`. Applies to the built-in logger and to kafkajs's own logs. |

Explicit options always win over environment variables. An invalid value (for example `KAFKA_PARTITIONS=abc`) throws an error that names the topic.

---

## Opinionated by design

kafka-kit is deliberately not a thin kafkajs wrapper. These are fixed, not options:

| Fixed choice | Why |
|---|---|
| Idempotent producer, `acks: all`, 5 in-flight requests | No duplicates or reordering from retries |
| Broker auto topic creation off | Partition counts come from `ensureTopics()`, and typos fail loudly |
| Java-compatible (murmur2) partitioner | The same key lands on the same partition across languages |
| One compression setting per client (none by default) | No per-call knobs to get out of sync |
| JSON values, string keys and headers | Handlers never deal with Buffers |

Need something outside these (fire-and-forget `acks: 0`, broker discovery, custom timeouts)? Use kafkajs directly for that part, or pass your own client via `kafka: new Kafka({...})`.

---

## Upgrading from 0.1.x

See [CHANGELOG.md](CHANGELOG.md). In short:
- The DLQ is on by default (`${topic}.dlq`). Set `dlqTopic: false` to keep the 0.1 behavior.
- Compression is off by default. Set `defaultCompression: CompressionTypes.Snappy` to keep the 0.1 behavior.
- A `SyntaxError` thrown by your handler is now retried, not sent to the DLQ. Throw `NonRetryableError` for permanent failures.
- A failed first connect rejects with `KafkaConnectionError`, not the raw kafkajs error. The kafkajs error is in `.cause`.

---

## Contributing

Code standards are in [CLAUDE.md](CLAUDE.md). Every change must keep `npm run check` green:

```bash
npm run check                # typecheck + ESLint (typescript-eslint strictTypeChecked) + Prettier check + unit tests
npm run format               # apply Prettier
npm test                     # unit tests only (no broker needed)
```

Integration tests run against a real single-node KRaft broker:

```bash
docker compose up -d --wait  # or: docker-compose up -d --wait
npm run test:integration
docker compose down -v       # or: docker-compose down -v
```

If port 9092 is taken, use `KAFKA_PORT=19092 docker compose up -d --wait` with `KAFKA_BROKERS=localhost:19092`. Set `IT_VERBOSE=1` to see kafka-kit and kafkajs logs.

Security scans run in CI (`.github/workflows/security.yml`): Semgrep, OWASP Dependency-Check (needs the `NVD_API_KEY` secret) and SonarQube Cloud (needs `SONAR_TOKEN`). Findings show under the repo's Security → Code scanning. To run Semgrep locally:

```bash
uvx semgrep scan --metrics=off --config p/default --config p/typescript --config p/nodejs --config p/secrets --config p/github-actions
```

Use conventional commits (`feat:`, `fix:`, `test:`, `chore:`, `docs:`).

---

## License

MIT © [Sonith](https://github.com/sonithch)
