/**
 * `host:port` with exactly one colon: kafkajs splits on ':', so IPv6
 * literals and scheme prefixes (SASL_SSL://, kafka+ssl://) can't work.
 */
const BROKER_ADDRESS = /^[^\s:/[\]]+:\d{1,5}$/;

/**
 * Resolve the broker list to connect to. There is deliberately no localhost
 * fallback: a missing config should fail at startup, not as connection
 * retries on the first publish.
 *
 * Order: `configuredBrokers` > `KAFKA_BROKERS` > `fallbackBrokers` (a preset's list).
 *
 * @throws {Error} If none is set, or an entry isn't `host:port`.
 */
export function getBrokerList(configuredBrokers?: readonly string[], fallbackBrokers?: readonly string[]): string[] {
  const brokers =
    [configuredBrokers, process.env.KAFKA_BROKERS?.split(","), fallbackBrokers]
      .map((list) => clean(list ?? []))
      .find((list) => list.length > 0) ?? [];

  if (brokers.length === 0) {
    throw new Error(
      'kafka-kit: no Kafka brokers configured. Pass `brokers` (e.g. ["localhost:9092"]) or set KAFKA_BROKERS.'
    );
  }
  const invalid = brokers.find((b) => !BROKER_ADDRESS.test(b));
  if (invalid) {
    throw new Error(`kafka-kit: invalid broker address ${invalid}; expected host:port${addressHint(invalid)}`);
  }
  return brokers;
}

/** Trim entries and drop blanks. */
function clean(entries: readonly string[]): string[] {
  return entries.map((b) => b.trim()).filter(Boolean);
}

/** Explain the two common mistakes kafkajs can't parse. */
function addressHint(address: string): string {
  if (address.includes("://")) return " (drop the scheme prefix; use the ssl/sasl options for security)";
  if (address.startsWith("[")) return " (kafkajs doesn't support IPv6 literals; use a hostname)";
  return "";
}
