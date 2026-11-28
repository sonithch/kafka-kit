/**
 * Thrown when the first connect of the producer, admin client or a consumer
 * fails. The message names the client and the broker list (never SASL or SSL
 * settings); the original kafkajs error is kept as `cause`.
 */
export class KafkaConnectionError extends Error {
  constructor(
    /** Which client failed, e.g. `producer`, `admin` or `consumer group 'orders-svc'`. */
    public readonly client: string,
    /** The brokers tried, or undefined when a caller-supplied kafkajs client was used. */
    public readonly brokers: readonly string[] | undefined,
    cause: unknown
  ) {
    const target = brokers ? `brokers ${brokers.join(", ")}` : "the brokers of the provided kafkajs client";
    super(`kafka-kit: ${client} could not connect to ${target}: ${String(cause)}`, { cause });
    this.name = "KafkaConnectionError";
  }
}
