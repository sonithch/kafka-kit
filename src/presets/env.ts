/**
 * Env var readers shared by fromEnv() and mskEnvPresets. Errors name the env
 * var and the KAFKA_PRESET value, never the env var's value.
 */

import type { Preset } from "../connection/types.js";

/** Env vars a preset reads, e.g. `process.env`. */
export type PresetEnv = Readonly<Record<string, string | undefined>>;

/** Builds a preset from env vars. The key in `fromEnv({ extend })` is the `KAFKA_PRESET` value. */
export type EnvPresetFactory = (env: PresetEnv) => Preset;

/** The trimmed value, or undefined when unset or blank. */
export function envValue(env: PresetEnv, name: string): string | undefined {
  const value = env[name]?.trim();
  return value === "" ? undefined : value;
}

/** A required env var. */
export function requireEnv(env: PresetEnv, name: string, presetName: string): string {
  const value = envValue(env, name);
  if (value === undefined) throw new Error(`kafka-kit: KAFKA_PRESET=${presetName} requires the env var ${name}`);
  return value;
}

/** "true" or "false" (any case), or undefined when unset. */
export function envBoolean(env: PresetEnv, name: string): boolean | undefined {
  const value = envValue(env, name)?.toLowerCase();
  if (value === undefined) return undefined;
  if (value === "true") return true;
  if (value === "false") return false;
  throw new Error(`kafka-kit: env var ${name} must be true or false`);
}

/** One of `allowed` (any case), or undefined when unset. */
export function envChoice<T extends string>(env: PresetEnv, name: string, allowed: readonly T[]): T | undefined {
  const value = envValue(env, name)?.toLowerCase();
  if (value === undefined) return undefined;
  const match = allowed.find((a) => a === value);
  if (match === undefined) throw new Error(`kafka-kit: env var ${name} must be one of ${allowed.join(", ")}`);
  return match;
}
