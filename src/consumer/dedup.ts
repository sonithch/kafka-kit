import { DEFAULT_MEMORY_DEDUP_MAX_ENTRIES } from "../shared/defaults.js";
import { EVENT_ID_HEADER } from "../shared/headers.js";
import type { ConsumedMessage, DedupOptions, DedupStore } from "./types.js";

/** Options of {@link memoryDedupStore}. */
export interface MemoryDedupStoreOptions {
  /**
   * Most keys kept (claims and completed keys together). Past it, the oldest
   * key is dropped, so a very old duplicate can run again. Default 100000.
   */
  maxEntries?: number | undefined;
}

interface Entry {
  state: "claimed" | "completed";
  /** Epoch ms after which the entry no longer counts. */
  expiresAt: number;
}

/**
 * In-process {@link DedupStore}: a Map in insertion order. Expired entries
 * are dropped when read; it starts no timers. It only dedups within one
 * process, so use a shared store (e.g. Redis) when several replicas consume
 * the same group.
 *
 * @throws {Error} If `maxEntries` is not a positive integer.
 */
export function memoryDedupStore(options?: MemoryDedupStoreOptions): DedupStore {
  return createMemoryDedupStore({ maxEntries: options?.maxEntries });
}

/** {@link memoryDedupStore} with an injectable clock. Internal: tests use it. */
export function createMemoryDedupStore(options: {
  maxEntries?: number | undefined;
  now?: (() => number) | undefined;
}): DedupStore {
  const maxEntries = options.maxEntries ?? DEFAULT_MEMORY_DEDUP_MAX_ENTRIES;
  if (!Number.isInteger(maxEntries) || maxEntries < 1) {
    throw new Error(`kafka-kit: memoryDedupStore() maxEntries must be a positive integer, got ${maxEntries}`);
  }
  const now = options.now ?? Date.now;
  const entries = new Map<string, Entry>();

  const live = (key: string): Entry | undefined => {
    const entry = entries.get(key);
    if (entry && entry.expiresAt <= now()) {
      entries.delete(key);
      return undefined;
    }
    return entry;
  };

  const put = (key: string, entry: Entry): void => {
    // Delete first so the key moves to the end of the insertion order.
    entries.delete(key);
    entries.set(key, entry);
    for (const oldest of entries.keys()) {
      if (entries.size <= maxEntries) break;
      entries.delete(oldest);
    }
  };

  return {
    claim: (key, leaseMs) => {
      const entry = live(key);
      if (entry) return Promise.resolve(entry.state === "completed" ? "completed" : "in-flight");
      put(key, { state: "claimed", expiresAt: now() + leaseMs });
      return Promise.resolve("acquired");
    },
    complete: (key, ttlMs) => {
      put(key, { state: "completed", expiresAt: now() + ttlMs });
      return Promise.resolve();
    },
    release: (key) => {
      // A completed key stays: releasing it would let a duplicate run.
      if (live(key)?.state === "claimed") entries.delete(key);
      return Promise.resolve();
    },
  };
}

/** Store key of an event for a group: `${groupId}:${eventId}`. Use the main group id, so it holds across retry stages. */
export function dedupKey(groupId: string, eventId: string): string {
  return `${groupId}:${eventId}`;
}

/**
 * Store key of a consumed message, or undefined to not dedup it. The event
 * id comes from `key(message)` when given, else the `x-event-id` header; an
 * empty id counts as missing.
 */
export function messageDedupKey(
  key: DedupOptions["key"],
  groupId: string,
  message: ConsumedMessage
): string | undefined {
  const eventId = key ? key(message) : message.headers[EVENT_ID_HEADER];
  return eventId ? dedupKey(groupId, eventId) : undefined;
}
