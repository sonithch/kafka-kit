import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { createMemoryDedupStore, dedupKey, memoryDedupStore, messageDedupKey } from "../../../src/consumer/dedup.js";
import type { ConsumedMessage } from "../../../src/consumer/types.js";

function clock(start = 1_000) {
  let now = start;
  return {
    now: () => now,
    advance: (ms: number) => {
      now += ms;
    },
  };
}

const message = (headers: Record<string, string>): ConsumedMessage => ({
  key: null,
  headers,
  offset: "0",
  timestamp: "0",
  raw: { key: null, value: null, headers: {}, offset: "0", timestamp: "0", attributes: 0 },
});

describe("memoryDedupStore", () => {
  it("reports a second claim of the same key as in-flight while the lease holds", async () => {
    const store = memoryDedupStore();
    assert.equal(await store.claim("g:1", 30_000), "acquired");
    assert.equal(await store.claim("g:1", 30_000), "in-flight");
    assert.equal(await store.claim("g:2", 30_000), "acquired");
  });

  it("lets a re-claim succeed once the lease expires (crash mid-handler)", async () => {
    const c = clock();
    const store = createMemoryDedupStore({ now: c.now });
    assert.equal(await store.claim("g:1", 100), "acquired");
    c.advance(99);
    assert.equal(await store.claim("g:1", 100), "in-flight");
    c.advance(1);
    assert.equal(await store.claim("g:1", 100), "acquired");
  });

  it("reports a completed key as completed until its ttl passes", async () => {
    const c = clock();
    const store = createMemoryDedupStore({ now: c.now });
    await store.claim("g:1", 100);
    await store.complete("g:1", 1_000);
    c.advance(500);
    assert.equal(await store.claim("g:1", 100), "completed", "the lease ended, but the key is completed");
    c.advance(500);
    assert.equal(await store.claim("g:1", 100), "acquired");
  });

  it("frees a claim on release, so a retry can run", async () => {
    const store = memoryDedupStore();
    await store.claim("g:1", 30_000);
    await store.release("g:1");
    assert.equal(await store.claim("g:1", 30_000), "acquired");
  });

  it("keeps a completed key on release", async () => {
    const store = memoryDedupStore();
    await store.claim("g:1", 30_000);
    await store.complete("g:1", 30_000);
    await store.release("g:1");
    assert.equal(await store.claim("g:1", 30_000), "completed");
    await store.release("unknown");
  });

  it("evicts the oldest entry beyond maxEntries", async () => {
    const store = memoryDedupStore({ maxEntries: 2 });
    await store.claim("a", 30_000);
    await store.claim("b", 30_000);
    await store.complete("a", 30_000); // refreshes "a": "b" is now the oldest
    await store.claim("c", 30_000);
    assert.equal(await store.claim("a", 30_000), "completed");
    assert.equal(await store.claim("c", 30_000), "in-flight");
    assert.equal(await store.claim("b", 30_000), "acquired", "b was evicted");
  });

  it("rejects a maxEntries that is not a positive integer", () => {
    for (const maxEntries of [0, -1, 1.5, Number.NaN]) {
      assert.throws(() => memoryDedupStore({ maxEntries }), /maxEntries must be a positive integer/);
    }
  });
});

describe("dedup keys", () => {
  it("prefixes the event id with the main group id", () => {
    assert.equal(dedupKey("billing", "e-1"), "billing:e-1");
  });

  it("reads the x-event-id header by default", () => {
    assert.equal(messageDedupKey(undefined, "billing", message({ "x-event-id": "e-1" })), "billing:e-1");
  });

  it("returns undefined (no dedup) without an event id", () => {
    assert.equal(messageDedupKey(undefined, "billing", message({})), undefined);
    assert.equal(messageDedupKey(undefined, "billing", message({ "x-event-id": "" })), undefined);
  });

  it("uses a custom key function, which may opt a message out", () => {
    const key = (m: ConsumedMessage) => m.headers["order-id"];
    assert.equal(messageDedupKey(key, "billing", message({ "order-id": "o-9" })), "billing:o-9");
    assert.equal(messageDedupKey(key, "billing", message({ "x-event-id": "e-1" })), undefined);
  });
});
