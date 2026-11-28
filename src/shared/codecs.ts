/**
 * Defaults that need the kafkajs CompressionTypes enum at runtime. Kept out of
 * defaults.ts so bundles that only need plain numbers (otel, metrics, testing)
 * never load kafkajs in their CJS builds.
 */

import { CompressionTypes } from "kafkajs";
import type { Capabilities } from "../connection/types.js";

// Capabilities: what a cluster allows when the preset does not say otherwise.
export const DEFAULT_CAPABILITIES: Readonly<Capabilities> = Object.freeze({
  canCreateTopics: true,
  codecs: Object.freeze([
    CompressionTypes.None,
    CompressionTypes.GZIP,
    CompressionTypes.Snappy,
    CompressionTypes.LZ4,
    CompressionTypes.ZSTD,
  ]),
  idempotence: true,
});

/** Event Hubs accepts no compression or GZIP only. */
export const AZURE_EVENT_HUBS_CODECS: readonly CompressionTypes[] = Object.freeze([
  CompressionTypes.None,
  CompressionTypes.GZIP,
]);
