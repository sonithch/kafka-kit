/**
 * null/undefined -> true tombstone (compaction needs value: null, not "null").
 * Buffers pass through untouched (raw bytes, e.g. a forwarded message).
 * Everything else, strings included, is JSON-encoded so consumers can always
 * JSON.parse it.
 */
export function serializeValue(value: unknown): string | Buffer | null {
  if (value === null || value === undefined) return null;
  if (Buffer.isBuffer(value)) return value;
  return JSON.stringify(value);
}
