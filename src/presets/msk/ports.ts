/**
 * A warning when some brokers do not use one of the expected MSK listener
 * ports. Undefined when all match. Broker addresses are not secret.
 */
export function portWarning(
  preset: string,
  brokers: readonly string[],
  ports: readonly number[],
  listener: string
): string | undefined {
  const mismatched = brokers.filter((b) => !ports.includes(Number(b.slice(b.lastIndexOf(":") + 1))));
  if (mismatched.length === 0) return undefined;
  return (
    `kafka-kit: ${preset}() brokers ${mismatched.join(", ")} do not use an MSK ${listener} port ` +
    `(${ports.join(" private, ")} public); check that you copied the ${listener} bootstrap string`
  );
}
