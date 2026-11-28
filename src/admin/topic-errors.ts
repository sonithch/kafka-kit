const TRANSIENT_TOPIC_ERRORS = new Set([
  "UNKNOWN_TOPIC_OR_PARTITION",
  "LEADER_NOT_AVAILABLE",
  "NOT_LEADER_FOR_PARTITION",
]);

/** True if `err` (or a kafkajs `cause` it wraps) is a "topic not ready yet" error. */
export function isTransientTopicError(err: unknown): boolean {
  for (let e = err; typeof e === "object" && e !== null; e = (e as { cause?: unknown }).cause) {
    if (TRANSIENT_TOPIC_ERRORS.has(String((e as { type?: unknown }).type))) return true;
  }
  return false;
}

/** True if `err` means the topic already exists, including kafkajs's multi-topic aggregate error. */
export function isTopicAlreadyExistsError(err: unknown): boolean {
  if (typeof err !== "object" || err === null) return false;

  if ("type" in err && (err as { type?: unknown }).type === "TOPIC_ALREADY_EXISTS") {
    return true;
  }

  // kafkajs surfaces multi-topic failures as an aggregate error with an
  // `errors` array rather than a top-level `type`.
  if ("errors" in err && Array.isArray((err as { errors?: unknown[] }).errors)) {
    const errors = (err as { errors: unknown[] }).errors;
    return errors.length > 0 && errors.every((e) => errorType(e) === "TOPIC_ALREADY_EXISTS");
  }

  return false;
}

/** The kafkajs `type` of an error-like value, or undefined. */
function errorType(err: unknown): unknown {
  return typeof err === "object" && err !== null ? (err as { type?: unknown }).type : undefined;
}
