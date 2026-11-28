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
- Consumer `dedup` option with a `DedupStore` interface and `memoryDedupStore()`. Duplicates by `x-event-id` (or a custom key) are committed without calling the handler.
- `kafka-kit-js/testing`: `createMemoryBroker()`, an in-memory Kafka for unit tests, with `drain()`, `messages()`, `errors` and `crash(groupId)`.
- Optional peer dependencies: `aws-msk-iam-sasl-signer-js` (for `mskIam`), `@opentelemetry/api` (for `otel`) and `prom-client` (for `prometheus`). The main entry needs none of them.

### Fixed

- `getClusterHealth()` no longer hangs when the cluster does not answer. It times out after `healthCheckTimeoutMs` and returns `isHealthy: false`.
- `publish()` now logs a failed connect like a failed send. Log lines never contain message payloads (the DLQ give-up log used to include the payload).
- Stopping a consumer no longer waits for a retry-topic delay. Before, a delay longer than the shutdown timeout blocked shutdown. The waiting message is redelivered after restart.
- Connection errors now name the brokers involved.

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
