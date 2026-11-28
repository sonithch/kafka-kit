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
