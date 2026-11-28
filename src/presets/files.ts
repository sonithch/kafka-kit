/**
 * PEM and secret file inputs for the presets. Kept apart from internal.ts so
 * entries that read no files (kafka-kit-js/presets/msk) do not import node:fs.
 */

import { readFileSync } from "node:fs";
import { fail, requireString } from "./internal.js";

/**
 * Read a PEM input given as `value` or as a path in `file` (read now, with
 * readFileSync). Undefined when neither is set.
 */
export function readPem(
  preset: string,
  field: string,
  value: unknown,
  file: unknown,
  fileField = `${field}File`
): string | undefined {
  if (value !== undefined && file !== undefined) fail(preset, `takes '${field}' or '${fileField}', not both`);
  if (value !== undefined) return requireString(preset, field, value);
  if (file === undefined) return undefined;
  return readTextFile(preset, fileField, file);
}

/** Read a file holding a secret (e.g. a mounted Kubernetes Secret), without its trailing newline. */
export function readSecretFile(preset: string, field: string, file: unknown): string {
  const text = readTextFile(preset, field, file).replace(/\r?\n$/, "");
  if (text.trim() === "") fail(preset, `'${field}' points to an empty file`);
  return text;
}

function readTextFile(preset: string, field: string, file: unknown): string {
  const path = requireString(preset, field, file);
  try {
    return readFileSync(path, "utf8");
  } catch (err) {
    // The path is not a secret; the file content never reaches the message.
    return fail(preset, `cannot read '${field}' (${path})`, err);
  }
}
