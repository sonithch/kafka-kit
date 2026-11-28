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

## Ready-made setups

Pass a preset instead of hand-writing `ssl`, `sasl` and timeouts. Presets come from `kafka-kit-js/presets` (Amazon MSK from `kafka-kit-js/presets/msk`):

```typescript
import { KafkaService } from "kafka-kit-js";
import { confluentCloud } from "kafka-kit-js/presets";

const kafka = new KafkaService({
  clientId: "order-service",
  preset: confluentCloud({
    bootstrap: "pkc-xxxx.us-east-1.aws.confluent.cloud:9092",
    apiKey: process.env.CC_API_KEY!,
    apiSecret: process.env.CC_API_SECRET!,
  }),
});
```

One call per provider:

```typescript
import { aiven, azureEventHubs, local, redpandaCloud, strimzi, warpstream } from "kafka-kit-js/presets";
import { mskIam, mskScram } from "kafka-kit-js/presets/msk";

local(); // localhost:9092, no TLS/SASL, new topics get 3 partitions
redpandaCloud({ bootstrap: "seed-xxxx.cluster.redpanda.com:9092", username: "app", password: "..." }); // SCRAM-SHA-256
aiven({ bootstrap: "kafka-xxxx.aivencloud.com:12345", caFile: "ca.pem", certFile: "service.cert", keyFile: "service.key" });
aiven({ bootstrap: "kafka-xxxx.aivencloud.com:12346", caFile: "ca.pem", sasl: { username: "avnadmin", password: "..." } });
strimzi({ cluster: "my-cluster", namespace: "kafka", caFile: "/etc/kafka/ca.crt", auth: { type: "scram-sha-512", username: "app", passwordFile: "/etc/kafka/password" } });
azureEventHubs({ connectionString: process.env.EVENTHUBS_CONNECTION_STRING! }); // cannot create topics, GZIP or none only
warpstream({ bootstrap: "warpstream-agent:9092", availabilityZone: "us-east-1a" });
mskIam({ brokers: "b-1.msk.xxxx.amazonaws.com:9098", region: "us-east-1" }); // needs aws-msk-iam-sasl-signer-js
mskScram({ brokers: "b-1.msk.xxxx.amazonaws.com:9096", username: "app", password: "..." });
```

- **Precedence:** an explicit option (`brokers`, `ssl`, `sasl`, `defaultCompression`, `idempotent`) > env var (`KAFKA_BROKERS`, `KAFKA_PARTITIONS`, `KAFKA_REPLICATION_FACTOR`) > preset > built-in default. So a set `KAFKA_BROKERS` replaces the preset's brokers.
- **Capabilities:** a preset says what the cluster allows. With `canCreateTopics: false` (Azure Event Hubs), `ensureTopics()` and `consume()` only check that the topics exist, and reject with `MissingTopicsError` (its `topics` lists every missing one). A `defaultCompression` outside the preset's codecs throws at construction, naming the preset.
- **Errors never contain secrets.** A missing input names the field or env var only. A preset can log warnings once at startup (for example, an Aiven client certificate that expires within 30 days, or an MSK broker on an unexpected port).
- PEM inputs take the text (`ca`) or a path (`caFile`). Files are read once, when the preset function runs; a rotated certificate needs a restart.
- Write your own preset: any object that matches the exported `Preset` type works, for example `{ ...local(), name: "no-admin", capabilities: { canCreateTopics: false } }`.

**Amazon MSK IAM** needs the optional peer dependency `npm install aws-msk-iam-sasl-signer-js`. It is loaded only when the first broker authenticates. The token is cached and refreshed after 80 % of its lifetime. Pick at most one of `roleArn`, `profile` or `credentialsProvider`; with none, the AWS default credentials chain is used. Pass `generateToken` to use your own token source without the signer. For `mskScram`, the Secrets Manager secret name must start with `AmazonMSK_`.

**Upstash Kafka** has shut down, so there is no preset. Move to another provider and use its preset.

### One image, any environment: `fromEnv()`

```typescript
import { KafkaService } from "kafka-kit-js";
import { fromEnv } from "kafka-kit-js/presets";
import { mskEnvPresets } from "kafka-kit-js/presets/msk";

const kafka = new KafkaService({ clientId: "order-service", preset: fromEnv({ extend: mskEnvPresets }) });
```

`KAFKA_PRESET` picks the preset. Values are trimmed; PEM text may use `\n` escapes; each `X` / `X_FILE` pair takes the text or a file path, not both.

| `KAFKA_PRESET` | Env vars |
|---|---|
| unset or `generic` | `KAFKA_BROKERS`; TLS when `KAFKA_SSL=true` or a `KAFKA_CA`/`KAFKA_CERT`/`KAFKA_KEY` (`_FILE`) var is set; SASL when `KAFKA_USERNAME` is set (then `KAFKA_PASSWORD` and `KAFKA_SASL_MECHANISM` = `plain`, `scram-sha-256` or `scram-sha-512` are required) |
| `local` | `KAFKA_BROKERS` (optional) |
| `confluent-cloud` | `KAFKA_BROKERS`, `KAFKA_USERNAME` (API key), `KAFKA_PASSWORD` (API secret) |
| `redpanda-cloud` | `KAFKA_BROKERS`, `KAFKA_USERNAME`, `KAFKA_PASSWORD`, optional `KAFKA_SASL_MECHANISM` |
| `aiven` | `KAFKA_BROKERS`, `KAFKA_CA`; then `KAFKA_CERT` + `KAFKA_KEY` (mTLS) or `KAFKA_USERNAME` + `KAFKA_PASSWORD` (+ optional `KAFKA_SASL_MECHANISM`) |
| `strimzi` | `KAFKA_BROKERS`, or `KAFKA_STRIMZI_CLUSTER` + `KAFKA_STRIMZI_NAMESPACE` (+ optional `KAFKA_STRIMZI_PORT`); optional `KAFKA_SSL`, `KAFKA_CA`; `KAFKA_CERT` + `KAFKA_KEY`, or `KAFKA_USERNAME` + `KAFKA_PASSWORD` / `KAFKA_PASSWORD_FILE`, or nothing (no auth) |
| `azure-event-hubs` | `KAFKA_CONNECTION_STRING` |
| `warpstream` | `KAFKA_BROKERS`, optional `KAFKA_AVAILABILITY_ZONE`, `KAFKA_IDEMPOTENT`, `KAFKA_USERNAME` + `KAFKA_PASSWORD`, `KAFKA_SSL` |
| `msk-iam` (needs `extend: mskEnvPresets`) | `KAFKA_BROKERS`, `AWS_REGION`, optional `KAFKA_MSK_ROLE_ARN` or `AWS_PROFILE` |
| `msk-scram` (needs `extend: mskEnvPresets`) | `KAFKA_BROKERS`, `KAFKA_USERNAME`, `KAFKA_PASSWORD` |

An unknown `KAFKA_PRESET` throws and lists the valid values.

### Verified vs unverified providers

`local()` (and the generic TLS/SASL path) runs against a real KRaft broker in this repo's integration tests. The cloud presets are built from each provider's documentation and are covered by unit tests only; they have not yet run against real accounts. These facts are still open:

- **Azure Event Hubs:** whether the Kafka endpoint accepts `CreateTopics` (kept `canCreateTopics: false` until tested), whether GZIP is available on every tier, whether kafkajs recovers cleanly from the 240 s idle-connection close, and whether `listTopics` works for the topic check. kafka-kit does not enforce the 1 MB request limit.
- **Confluent Cloud:** whether replication factor `-1` is accepted (the preset uses 3). The 6-partition default is a kafka-kit choice. OAUTHBEARER is not supported yet.
- **Redpanda Cloud:** Serverless partition limits. mTLS is not supported yet.
- **Aiven:** whether SCRAM-SHA-256 is the right default mechanism.
- **Strimzi:** that the KafkaUser Secret key for the SCRAM password is `password`, and that KafkaUser supports only SCRAM-SHA-512.
- **WarpStream:** whether kafkajs idempotence is slow on WarpStream (the vendor advice is about librdkafka), whether the comma in the client id (`,ws_az=`) survives kafkajs, and SASL on WarpStream Serverless.
- **Amazon MSK:** kafkajs re-authentication against the MSK session lifetime on long-running clients, and whether MSK Serverless can create topics through IAM.

If you run a preset against a real cluster, please report the result in an issue.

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
* **Ready-made setups:** Presets for Confluent Cloud, Amazon MSK, Aiven, Redpanda Cloud, Strimzi, Azure Event Hubs, WarpStream and a local broker, plus `fromEnv()` to pick one from env vars.
* **One shared producer:** A single long-lived, idempotent producer (and a lazily connected admin) per service, reused by every `publish()`, DLQ forward and retry hop. Consumers keep their own connections, as Kafka requires.
* **Idempotent producer:** Idempotent with `acks: all` by default, so network retries never write duplicates. Set `idempotent: false` for clusters that need it, and pair it with consumer `dedup`.
* **Event ids and dedup:** Every published message gets an `x-event-id` header that stays the same through retry topics and the DLQ. Consumers can skip duplicates by that id.
* **Observability:** OpenTelemetry tracing (`kafka-kit-js/otel`) and Prometheus metrics (`kafka-kit-js/metrics`) as plugins. Traces stay connected across retry topics and the DLQ.
* **Health probes:** `kafka.probes()` gives Kubernetes readiness and liveness checks and a `node:http` handler.
* **Testing without Docker:** `kafka-kit-js/testing` has an in-memory broker for unit tests.
* **Tombstone-safe:** A tombstone (`value: null`) is published as a true `null` (so compacted topics delete the key) and delivered to your handler as `null`.
* **JSON in, JSON out:** Every value (strings too) is JSON-encoded on publish and parsed on consume. Handlers get `key` and `headers` as plain strings, not Buffers.
* **Self-healing consumers:** kafkajs leaves a consumer dead after a non-retriable crash (for example "group coordinator not found" during a broker restart). kafka-kit restarts it with capped, jittered backoff.
* **No surprise topics:** Broker auto-creation is always off. Topics come from `ensureTopics()`, and `consume()` creates its own retry topics and DLQ.
* **KRaft-ready topic creation:** `ensureTopics()` waits until new partitions have a serving leader, so the first publish on Kafka 3.3+/4.x does not hit not-leader errors.
* **Fast, bounded shutdown:** `shutdownOnSignals()` stops consumers before the producer, so in-flight DLQ forwards finish. Stopping never waits for a retry-topic delay.
* **Health checks that never hang:** `getClusterHealth()` times out after 800 ms (`healthCheckTimeoutMs`) and returns `isHealthy: false` when the cluster does not answer.
* **Clear errors:** A failed first connect rejects with `KafkaConnectionError`, which names the brokers (the kafkajs error is in `.cause`). Topic errors name the topic.
* **Managed-cluster ready:** Use a preset, or raw `ssl`/`sasl` options for any other cluster.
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

Optional peer dependencies, needed only for the subpath that uses them:

| Import | Install |
|---|---|
| `kafka-kit-js`, `kafka-kit-js/presets`, `kafka-kit-js/testing` | nothing extra |
| `kafka-kit-js/presets/msk` (`mskIam`) | `aws-msk-iam-sasl-signer-js` (not needed for `mskScram`, or with `generateToken`) |
| `kafka-kit-js/otel` | `@opentelemetry/api` (plus an OpenTelemetry SDK to export spans) |
| `kafka-kit-js/metrics` | `prom-client` |

The metrics plugin accepts a registry from `prom-client` or from its successor `@prometheus-io/client`, but it always needs `prom-client` installed. kafka-kit stays on `prom-client` because `@prometheus-io/client` needs Node.js 22 or later.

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

Each message gets an `x-event-id` header (a UUID v4) unless it already has one. Retry hops and DLQ forwards keep it, so one id follows a message through the whole chain. Consumer `dedup` uses it. Set `eventIds: false` on the `KafkaService` to turn it off.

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
    // message: { key, headers, offset, timestamp } as strings, plus message.raw:
    // the kafkajs message as received (raw value bytes, Buffer header values)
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
| `x-event-id` | The id from the original message (added at the first hop if the message had none) |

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

**Skip duplicates with `dedup`.** Kafka delivers at least once, so a handler can see a message twice (a producer retry with `idempotent: false`, a re-published message, or a crash before the commit). With `dedup`, kafka-kit claims each `x-event-id` before the handler runs and commits a duplicate without calling the handler:

```typescript
import { memoryDedupStore } from "kafka-kit-js";

await kafka.consume({
  groupId: "billing",
  topic: "payments",
  dedup: {
    store: memoryDedupStore(), // one process only; use a shared store for several replicas
    ttlMs: 86_400_000, // how long a processed id is kept (default 24 h)
    // key: (message) => message.headers["x-payment-id"], // default: the x-event-id header
  },
  handler: async () => {
    /* ... */
  },
});
```

`claim()` tells three cases apart:
- `"acquired"`: the key was free. The handler runs, and the key is completed on success or released on failure.
- `"completed"`: the event was processed before. The message is a duplicate: it is committed without calling the handler.
- `"in-flight"`: another delivery holds the claim, for example the consumer that owned the partition before a rebalance. That delivery can still fail, so the message is **not** committed. kafka-kit logs a warning (without the payload) and throws, so kafkajs redelivers the message later. It runs once the other delivery releases its claim or the lease expires.

The claim is a lease of the session timeout plus the longest in-place retry backoff of `retry` (for example 30000 + 200 + 400 ms with the defaults and `retry: {}`), so a crash mid-handler does not lose the redelivered message. A failed handler releases its claim, so retries still run. Keys are `${groupId}:${eventId}`. For several replicas, implement `DedupStore` on a shared store. A Redis recipe (`redis` is any client with a `set`/`get`/`del` API, for example ioredis):

```typescript
import type { DedupStore } from "kafka-kit-js";

declare const redis: {
  set(key: string, value: string, mode: "PX", ms: number, flag?: "NX"): Promise<"OK" | null>;
  get(key: string): Promise<string | null>;
  del(key: string): Promise<number>;
};

const CLAIMED = "claimed";
const COMPLETED = "done";
const redisDedupStore: DedupStore = {
  // SET key claimed NX PX lease: only one consumer wins the claim. On a lost
  // race, GET tells a completed key from one an in-flight delivery holds. A key
  // that expired between the two calls reads as null: report "in-flight", so the
  // message is redelivered and claimed then.
  claim: async (key, leaseMs) => {
    if ((await redis.set(key, CLAIMED, "PX", leaseMs, "NX")) === "OK") return "acquired";
    return (await redis.get(key)) === COMPLETED ? "completed" : "in-flight";
  },
  // SET key done PX ttl: keep the processed id.
  complete: async (key, ttlMs) => void (await redis.set(key, COMPLETED, "PX", ttlMs)),
  // DEL key: let a retry run. (A strict version checks that the value is still "claimed", e.g. in a Lua script.)
  release: async (key) => void (await redis.del(key)),
};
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

For readiness and liveness that also look at the consumers, use [`kafka.probes()`](#health-probes).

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

Prefer a [preset](#ready-made-setups): it sets TLS, SASL and the timeouts that the provider needs, and checks its inputs. Raw `ssl`/`sasl` still work for any other cluster, and they override a preset's values:

```typescript
import { KafkaService } from "kafka-kit-js";

const kafka = new KafkaService({
  clientId: "order-service",
  brokers: ["kafka.internal:9093"],
  ssl: { ca: [process.env.KAFKA_CA_PEM!] },
  sasl: { mechanism: "scram-sha-512", username: process.env.KAFKA_USER!, password: process.env.KAFKA_PASSWORD! },
});
```

Need other kafkajs settings (broker discovery, custom timeouts)? Build the client yourself and pass it as `kafka: new Kafka({...})`. kafka-kit's retry and logging defaults then do not apply. A preset passed together with `kafka` still applies its capabilities, topic defaults and producer/consumer tuning, but not its connection settings.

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

// Snappy and GZIP are built in. A preset can limit the codecs (Azure Event Hubs: none or GZIP).
// Add another codec (e.g. LZ4 via `kafkajs-lz4`) globally:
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

## Observability

Plugins hook into every send and delivery. Pass them as `plugins`; the first one is the outermost wrapper. A plugin that throws is logged and never fails a send or a delivery.

```typescript
import { KafkaService } from "kafka-kit-js";
import { otel } from "kafka-kit-js/otel";
import { prometheus } from "kafka-kit-js/metrics";

const kafka = new KafkaService({
  clientId: "order-service",
  brokers: ["localhost:9092"],
  plugins: [otel(), prometheus()],
});
```

**Tracing** (`otel({ tracerProvider?, tracerName? })`, default the global provider and `"kafka-kit-js"`): each delivery runs in a CONSUMER span `"<topic> process"`, a child of the `traceparent` header. Each send gets a PRODUCER span `"<topic> publish"` and writes its `traceparent` into the message headers. Retry and DLQ forwards are sent inside the delivery span, so one trace covers `orders → orders.retry.1 → orders.dlq`. Register a context manager and a propagator first (the OpenTelemetry Node SDK does both).

**Metrics** (`prometheus({ registry?, prefix? })`, default prom-client's global `register` and `"kafka_kit_"`):

| Metric | Labels |
|---|---|
| `kafka_kit_messages_published_total` | `topic`, `kind` (`publish`, `retry`, `dlq`) |
| `kafka_kit_publish_duration_seconds` (histogram) | `topic` |
| `kafka_kit_messages_consumed_total` | `topic`, `group`, `outcome` (`processed`, `retried`, `dlq`, `duplicate`, `redelivered`) |
| `kafka_kit_delivery_duration_seconds` (histogram, without the retry-topic wait) | `topic`, `group`, `outcome` |
| `kafka_kit_retries_total` | `topic`, `group`, `stage` |
| `kafka_kit_dlq_messages_total` | `topic`, `group` |
| `kafka_kit_consumer_restarts_total` | `group` |

On consumer metrics, `topic` is the topic the message was read from (a retry topic after stage 0). You can write your own plugin against the exported `KafkaKitPlugin` type.

---

## Health probes

```typescript
import { createServer } from "node:http";

const probes = kafka.probes({ maxConsecutiveRestarts: 5 }); // default 5
createServer((req, res) => {
  if (req.url === "/ready") return probes.handler("readiness")(req, res);
  if (req.url === "/live") return probes.handler("liveness")(req, res);
  res.writeHead(404).end();
}).listen(8080);
```

- `readiness()`: ok when every consumer stage (main topic and each retry topic) has joined its group since its last (re)start, and `getClusterHealth()` is healthy. A normal rebalance does not fail it.
- `liveness()`: fails only when a stage restarted `maxConsecutiveRestarts` times in a row without rejoining. A broker outage never fails liveness, so Kubernetes does not restart pods because the broker is down.
- `handler(kind)` sends 200 or 503 with JSON `{ ok, consumers: [{ groupId, topic, stage, state }] }`. It holds no broker addresses or secrets.

`consume()` returns the consumer; `consumer.status()` gives the same per-stage state (`starting`, `joined`, `restarting`, `stopped`) and its restart count.

---

## Testing without Docker

`kafka-kit-js/testing` has an in-memory broker that implements the kafkajs calls kafka-kit makes:

```typescript
import { KafkaService } from "kafka-kit-js";
import { createMemoryBroker } from "kafka-kit-js/testing";

const broker = createMemoryBroker({ topics: ["orders"] });
const kafka = new KafkaService({ clientId: "test", kafka: broker.client });

const seen: unknown[] = [];
await kafka.consume({ groupId: "g", topic: "orders", handler: async (order) => void seen.push(order) });
await kafka.publish({ topic: "orders", messages: [{ key: "o1", value: { id: "o1" } }] });
await broker.drain(); // wait until every consumer is idle

console.log(seen, broker.messages("orders")); // decoded records, with headers such as x-event-id
```

- Messages are partitioned like kafkajs, and each group keeps its own committed offsets.
- `broker.errors` lists messages a group gave up on after `maxRedeliveries` (default 10).
- `broker.crash(groupId)` simulates a consumer crash, so you can test restarts and probes.
- `createMemoryBroker({ capabilities: { canCreateTopics: false } })` behaves like Azure Event Hubs.
- Retry-topic delays and restart backoff run in real time. Use `mock.timers` from `node:test` to skip them.
- Not simulated: rebalances, transactions, `eachBatch`, compression and auth. Use the integration tests for those.

---

## Environment variables

| Variable | Default | Effect |
|---|---|---|
| `KAFKA_BROKERS` | none | Comma-separated `host:port` list. Used when `brokers` is not passed, and wins over a preset's brokers. Startup throws if none is set. |
| `KAFKA_PARTITIONS` | `16` (or the preset's value) | Partitions for topics that `ensureTopics()` and `consume()` create without an explicit count. |
| `KAFKA_REPLICATION_FACTOR` | `-1` (broker default, or the preset's value) | Replication factor for created topics without an explicit value. |
| `LOG_LEVEL` | `info` (kafkajs logs: `warn`) | `debug`, `info`, `warn`, `error` or `silent`. Applies to the built-in logger and to kafkajs's own logs. |

Explicit options always win over environment variables, and environment variables win over a preset. `fromEnv()` reads more variables; see [its table](#one-image-any-environment-fromenv). An invalid value (for example `KAFKA_PARTITIONS=abc`) throws an error that names the topic.

---

## Opinionated by design

kafka-kit is deliberately not a thin kafkajs wrapper. These choices are fixed or have one narrow escape hatch:

| Choice | Why |
|---|---|
| Idempotent producer, `acks: all`, 5 in-flight requests. `idempotent: false` (1 in-flight request) for clusters that need it | No duplicates or reordering from retries |
| Broker auto topic creation off | Partition counts come from `ensureTopics()`, and typos fail loudly |
| Java-compatible (murmur2) partitioner | The same key lands on the same partition across languages |
| One compression setting per client (none by default), limited by the preset's codecs | No per-call knobs to get out of sync |
| JSON values, string keys and headers | Handlers never deal with Buffers |

**Partitioner interop:** kafka-kit uses the kafkajs `DefaultPartitioner` (murmur2, like the Java client). librdkafka-based clients (for example node-rdkafka, confluent-kafka-go, confluent-kafka-python) default to `consistent_random` (CRC32), so the same key can land on another partition. If those clients write the same keyed topics, set `partitioner=murmur2_random` on them. The in-memory test broker uses the same partitioner as kafka-kit.

Need something outside these (fire-and-forget `acks: 0`, broker discovery, custom timeouts)? Use kafkajs directly for that part, or pass your own client via `kafka: new Kafka({...})`.

---

## Upgrading from 0.1.x

See [CHANGELOG.md](CHANGELOG.md). In short:
- The DLQ is on by default (`${topic}.dlq`). Set `dlqTopic: false` to keep the 0.1 behavior.
- Compression is off by default. Set `defaultCompression: CompressionTypes.Snappy` to keep the 0.1 behavior.
- A `SyntaxError` thrown by your handler is now retried, not sent to the DLQ. Throw `NonRetryableError` for permanent failures.
- A failed first connect rejects with `KafkaConnectionError`, not the raw kafkajs error. The kafkajs error is in `.cause`.
- Every published message, retry hop and DLQ record has an `x-event-id` header. Set `eventIds: false` if a consumer checks for exact headers.
- The handler's second argument is a `ConsumedMessage` (string `key`, string `headers`, `offset`, `timestamp`), not the kafkajs `KafkaMessage`. The kafkajs message is in `message.raw`: change `rawMessage.value` to `message.raw.value` (and Buffer headers to `message.raw.headers`).
- `publish({ compression })` is removed: one codec per client. Set `defaultCompression` on the `KafkaService`, or use a second `KafkaService` for another codec. Passing `compression` now throws.
- `allowAutoTopicCreation` is removed: topics are never auto-created. Create them with `ensureTopics()` (`consume()` creates the retry topics and the DLQ). Passing it to `new KafkaService()` or `consume()` now throws.
- The default replication factor of created topics is `-1` (the broker's `default.replication.factor`), not `1`. Set `KAFKA_REPLICATION_FACTOR=1` or `replicationFactor: 1` to keep the 0.1 behavior.
- These runtime exports are removed. Use the replacement:

  | 0.1 export | Replacement |
  |---|---|
  | `Producer`, `ProducerOptions` | `kafka.publish()` on a `KafkaService` |
  | `Consumer` (class value) | `kafka.consume()`, which returns the consumer. `Consumer` stays exported as a type. |
  | `createKafkaClient()` | `new KafkaService({ brokers, ssl, sasl, preset })`, or pass your own kafkajs client as `kafka` |
  | `getBrokerList()` | `brokers`, or the `KAFKA_BROKERS` env var (read by `KafkaService` and `fromEnv()`) |
  | `getTopicConfig()` | `ensureTopics([{ topic, partitions, replicationFactor }])`, or the `KAFKA_PARTITIONS` / `KAFKA_REPLICATION_FACTOR` env vars |
  | `DEFAULT_TOPIC_PARTITIONS`, `DEFAULT_TOPIC_REPLICATION_FACTOR` | Documented defaults: 16 partitions, replication factor `-1` |

---

## Contributing

Code standards are in [CLAUDE.md](CLAUDE.md). Every change must keep `npm run check` green:

```bash
npm run check                # typecheck + ESLint (typescript-eslint strictTypeChecked) + Prettier check + unit tests
npm run format               # apply Prettier
npm test                     # unit tests only (no broker needed)
npm run check:package        # build, attw type check, and bundle check (no optional peers in the main bundle; Node >= 20)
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
