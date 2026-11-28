/**
 * Input checks shared by the presets. Every error names the preset and the
 * field, and never the value: values may be secrets.
 */

import type { SASLOptions } from "kafkajs";
import { isNonBlankString } from "../shared/validate.js";

/** Broker list as `host:port` strings, or one comma-separated string. */
export type Bootstrap = string | readonly string[];

/** SCRAM variants a SASL/SCRAM preset can use. */
export type ScramMechanism = "scram-sha-256" | "scram-sha-512";

/** Throw an Error that names the preset function. */
export function fail(preset: string, detail: string, cause?: unknown): never {
  throw new Error(`kafka-kit: ${preset}() ${detail}`, cause === undefined ? undefined : { cause });
}

/** Return `options`, or throw if a JavaScript caller passed none (or `null`). */
export function requireOptions<T extends object>(preset: string, options: T | null | undefined): T {
  if (typeof options !== "object" || options === null) fail(preset, "requires an options object");
  return options;
}

/** A required non-blank string. */
export function requireString(preset: string, field: string, value: unknown): string {
  if (!isNonBlankString(value)) fail(preset, `requires '${field}' (a non-empty string)`);
  return value;
}

/** An optional string: undefined stays undefined; anything else must be non-blank. */
export function optionalString(preset: string, field: string, value: unknown): string | undefined {
  if (value === undefined) return undefined;
  return requireString(preset, field, value);
}

/** An optional boolean. */
export function optionalBoolean(preset: string, field: string, value: unknown): boolean | undefined {
  if (value === undefined || typeof value === "boolean") return value;
  fail(preset, `'${field}' must be true or false`);
}

/** One of `allowed`, or `fallback` when unset. */
export function oneOf<T extends string>(
  preset: string,
  field: string,
  value: unknown,
  allowed: readonly T[],
  fallback: T
): T {
  if (value === undefined) return fallback;
  const match = allowed.find((a) => a === value);
  if (match === undefined) fail(preset, `'${field}' must be one of ${allowed.join(", ")}`);
  return match;
}

/** A positive integer, or undefined when unset. */
export function optionalPositiveInt(preset: string, field: string, value: unknown): number | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== "number" || !Number.isInteger(value) || value < 1) {
    fail(preset, `'${field}' must be a positive integer`);
  }
  return value;
}

/** Split, trim and drop blanks; throw when nothing is left. A fresh array every call. */
export function toBrokers(preset: string, field: string, value: unknown): string[] {
  const entries: unknown[] = typeof value === "string" ? value.split(",") : Array.isArray(value) ? value : [];
  const brokers = entries.filter(isNonBlankString).map((b) => b.trim());
  if (brokers.length === 0 || entries.some((e) => typeof e !== "string")) {
    fail(preset, `requires '${field}' (host:port, as an array or a comma-separated string)`);
  }
  return brokers;
}

/** SASL options for a user name and password mechanism. */
export function passwordSasl(mechanism: "plain" | ScramMechanism, username: string, password: string): SASLOptions {
  switch (mechanism) {
    case "plain":
      return { mechanism, username, password };
    case "scram-sha-256":
      return { mechanism, username, password };
    case "scram-sha-512":
      return { mechanism, username, password };
  }
}
