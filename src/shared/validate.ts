/**
 * True if `value` is a string with non-whitespace content. Takes `unknown` so
 * it also guards JavaScript callers that bypass the TypeScript types.
 */
export function isNonBlankString(value: unknown): value is string {
  return typeof value === "string" && value.trim() !== "";
}

/** True if `options` is an object whose `key` property is a non-blank string. */
export function hasNonBlankOption(options: unknown, key: string): boolean {
  return typeof options === "object" && options !== null && isNonBlankString(Reflect.get(options, key));
}

/**
 * Throw if a JavaScript caller still passes an option removed in 0.2.0, so it
 * is not silently ignored. An explicit `undefined` is allowed.
 *
 * @param where What the option was passed to, e.g. "publish() to topic 'orders'".
 * @param instead How to get the old behavior now.
 * @throws {Error} Naming the option, `where` and `instead`.
 */
export function rejectRemovedOption(options: object, key: string, where: string, instead: string): void {
  if (Reflect.get(options, key) !== undefined) {
    throw new Error(`kafka-kit: '${key}' was removed in 0.2.0 (passed to ${where}); ${instead}`);
  }
}
