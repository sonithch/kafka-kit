# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0] - Unreleased

### Breaking

- The DLQ is on by default. When `dlqTopic` is omitted, poison pills and exhausted retries go to `${topic}.dlq`, which `consume()` creates if missing. Set `dlqTopic: false` to opt out; a poison pill then blocks its partition.
- The default compression is now none (was Snappy). Set `defaultCompression` to `CompressionTypes.Snappy`, `GZIP` or `LZ4` (LZ4 needs `registerCompressionCodec`) to opt in.
- Default poison-pill detection is narrower: only a message that fails JSON decoding (`DeserializationError`) or a `NonRetryableError` is a poison pill. A `SyntaxError` thrown by handler code is now retried like any transient error.
- A failed first connect of the producer, admin or a consumer now rejects with `KafkaConnectionError` (exported), which names the brokers. The original kafkajs error is in `.cause`.
- `dlqTopic: ""` (blank) now throws. Use `false` to turn the DLQ off.
- `publish()` rejects a whitespace-only `topic`, and `consume()` rejects a missing handler before it creates any topic.
- Every published message, retry hop and DLQ record now has an `x-event-id` header (UUID v4). A message that already has one keeps it, so one id follows a message through the retry chain. Consumers that check exact headers will see it. Set `eventIds: false` to opt out.
- The handler's second argument is now a `ConsumedMessage` (`key` and `headers` decoded to strings, `offset`, `timestamp`), not the kafkajs `KafkaMessage`. The kafkajs message is in the new `message.raw` field. Migration: `rawMessage.value` becomes `message.raw.value`.
- `PublishOptions.compression` (per call) is removed: one codec per client. Set `defaultCompression` on the `KafkaService`, or use a second `KafkaService` for another codec. Passing `compression` now throws instead of being ignored.
- `KafkaServiceOptions.allowAutoTopicCreation` is removed: kafka-kit never auto-creates topics. Create them with `ensureTopics()`; `consume()` creates the retry topics and the DLQ. Passing it to `new KafkaService()` or `consume()` now throws.
- The default replication factor of created topics is now `-1`, the broker's `default.replication.factor` (was `1`). Set `KAFKA_REPLICATION_FACTOR=1` or `replicationFactor: 1` to keep the old value.
- Runtime exports removed from the main entry, with their replacements:
  - `Producer` and the `ProducerOptions` type: use `KafkaService.publish()`.
  - `Consumer` as a class value: use `KafkaService.consume()`, which returns it. `Consumer` is still exported as a type.
  - `createKafkaClient()`: use `new KafkaService({ brokers, ssl, sasl, preset })`, or pass your own kafkajs client as `kafka`.
  - `getBrokerList()`: use `brokers` or the `KAFKA_BROKERS` env var.
  - `getTopicConfig()`, `DEFAULT_TOPIC_PARTITIONS`, `DEFAULT_TOPIC_REPLICATION_FACTOR`: use `ensureTopics([{ topic, partitions, replicationFactor }])` or the `KAFKA_PARTITIONS` / `KAFKA_REPLICATION_FACTOR` env vars. The defaults are 16 partitions and replication factor `-1`.

### Added

- `DeserializationError`, exported from the package. kafka-kit throws it when a message value is not valid JSON.
- `healthCheckTimeoutMs` option (default 800 ms) for `getClusterHealth()`.
- Optional options accept an explicit `undefined`, for projects with `exactOptionalPropertyTypes`.
- Contributor tooling: ESLint (`typescript-eslint` `strictTypeChecked` and `stylisticTypeChecked`), Prettier, and `npm run check` (typecheck, lint, format check, unit tests).
- Bounded retries (`retry`) with in-place backoff and delayed retry topics (`topicDelaysMs`).
- Self-healing consumers: a consumer that kafkajs does not restart is restarted with capped, jittered backoff.
- `ssl` and `sasl` options, and `shutdownOnSignals()` for graceful shutdown.
- Real-broker integration tests (`npm run test:integration`, with `docker compose`).
- Security scans in CI (Semgrep, OWASP Dependency-Check, SonarQube Cloud).
- Setup presets for the new `preset` option. `kafka-kit-js/presets` exports `local`, `confluentCloud`, `redpandaCloud`, `aiven`, `strimzi`, `azureEventHubs`, `warpstream` and `fromEnv` (picks a preset from `KAFKA_PRESET` and related env vars). `kafka-kit-js/presets/msk` exports `mskIam`, `mskScram` and `mskEnvPresets`. Precedence: explicit option > env var > preset > default. Preset errors never contain secrets.
- Capabilities on presets (`canCreateTopics`, `codecs`, `idempotence`). With `canCreateTopics: false`, `ensureTopics()` and `consume()` only check that topics exist and throw `MissingTopicsError` (exported), which lists every missing topic. A `defaultCompression` outside the preset's codecs, or `idempotent: true` on a cluster without idempotence, throws at construction and names the preset.
- `idempotent` option (default true). `false` uses 1 in-flight request to keep per-key order, and logs one warning.
- `plugins` option with the `KafkaKitPlugin` hook interface (`onSend`, `wrapDelivery`, `onDeliveryResult`, `onConsumerEvent`). A throwing plugin is logged and never fails a send or a delivery.
- `kafka-kit-js/otel`: `otel()` tracing plugin. Consumer and producer spans, with one trace across retry topics and the DLQ.
- `kafka-kit-js/metrics`: `prometheus()` metrics plugin (published, consumed, durations, retries, DLQ, consumer restarts). It accepts a `prom-client` or `@prometheus-io/client` registry and needs `prom-client` installed.
- `kafka.probes()` with `readiness()`, `liveness()` and a `node:http` `handler()`; `Consumer.status()` and the `ConsumerStageState` / `ConsumerStageStatus` types.
- Consumer `dedup` option with a `DedupStore` interface, the `DedupClaim` type and `memoryDedupStore()`. Duplicates by `x-event-id` (or a custom key) are committed without calling the handler. A key that another delivery still holds (`claim()` returns `"in-flight"`, for example after a rebalance) is not committed: kafkajs redelivers the message. The claim lease is the session timeout plus the longest in-place retry backoff.
- `kafka-kit-js/testing`: `createMemoryBroker()`, an in-memory Kafka for unit tests, with `drain()`, `messages()`, `errors` and `crash(groupId)`.
- Optional peer dependencies: `aws-msk-iam-sasl-signer-js` (for `mskIam`), `@opentelemetry/api` (for `otel`) and `prom-client` (for `prometheus`). The main entry needs none of them.

### Fixed

- `getClusterHealth()` no longer hangs when the cluster does not answer. It times out after `healthCheckTimeoutMs` and returns `isHealthy: false`.
- `publish()` now logs a failed connect like a failed send. Log lines never contain message payloads (the DLQ give-up log used to include the payload).
- Stopping a consumer no longer waits for a retry-topic delay. Before, a delay longer than the shutdown timeout blocked shutdown. The waiting message is redelivered after restart.
- Connection errors now name the brokers involved.
- `Consumer.stop()` (and `disconnect()`) no longer waits for an in-place retry backoff or a DLQ-forward backoff. The handler is not called again after stop begins, and the message stays uncommitted, so it is redelivered after restart.
- A plugin `wrapDelivery` that calls `next()` without awaiting it no longer causes an unhandled rejection when the delivery fails.
- `disconnect()` now stops a consumer whose `consume()` is still starting. A start that finishes after `disconnect()` stops itself, and `consume()` rejects.
- A stopped consumer removes its kafkajs `GROUP_JOIN` and `CRASH` listeners, so stop/start cycles no longer add listeners.
- A preset called with `null` (for example `aiven(null)`) throws the named "requires an options object" error, not a `TypeError`.

### Changed

- Source reorganized into one folder per concern (`service`, `producer`, `consumer`, `admin`, `client`, `shared`). The public API is `src/index.ts` plus the subpath entries listed below.
- README rewritten: documents `fromBeginning`, DLQ headers, environment variables (`KAFKA_PARTITIONS`, `KAFKA_REPLICATION_FACTOR`, `LOG_LEVEL`) and a correct shutdown pattern.
- New subpath exports: `kafka-kit-js/presets`, `kafka-kit-js/presets/msk`, `kafka-kit-js/otel`, `kafka-kit-js/metrics` and `kafka-kit-js/testing` (ESM and CommonJS, with `typesVersions` for `moduleResolution: node10`).
- The build is no longer minified and ships source maps, for readable stack traces.
- CI checks the package (`npm run check:package`: attw and a bundle check that keeps optional peers out of the main and presets bundles).

## [0.1.0] - 2026-09-24

### Added

- Initial release: `KafkaService` with one shared idempotent producer, JSON publish and consume, poison-pill DLQ routing, tombstone support, `ensureTopics()` and `getClusterHealth()`.

[0.2.0]: https://github.com/sonithch/kafka-kit/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/sonithch/kafka-kit/releases/tag/v0.1.0
