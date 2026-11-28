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

### Fixed

- `getClusterHealth()` no longer hangs when the cluster does not answer. It times out after `healthCheckTimeoutMs` and returns `isHealthy: false`.
- `publish()` now logs a failed connect like a failed send. Log lines never contain message payloads (the DLQ give-up log used to include the payload).
- Stopping a consumer no longer waits for a retry-topic delay. Before, a delay longer than the shutdown timeout blocked shutdown. The waiting message is redelivered after restart.
- Connection errors now name the brokers involved.

### Changed

- Source reorganized into one folder per concern (`service`, `producer`, `consumer`, `admin`, `client`, `shared`). The public API is still only what `src/index.ts` exports.
- README rewritten: documents `fromBeginning`, DLQ headers, environment variables (`KAFKA_PARTITIONS`, `KAFKA_REPLICATION_FACTOR`, `LOG_LEVEL`) and a correct shutdown pattern.

## [0.1.0] - 2026-09-24

### Added

- Initial release: `KafkaService` with one shared idempotent producer, JSON publish and consume, poison-pill DLQ routing, tombstone support, `ensureTopics()` and `getClusterHealth()`.

[0.2.0]: https://github.com/sonithch/kafka-kit/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/sonithch/kafka-kit/releases/tag/v0.1.0
