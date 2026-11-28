import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { sleep, withJitter, withTimeout } from "../../../src/shared/backoff.js";

describe("withJitter", () => {
  it("returns between half and all of the delay", () => {
    assert.equal(
      withJitter(400, () => 0),
      200
    );
    assert.equal(
      withJitter(400, () => 0.5),
      300
    );
    assert.equal(
      withJitter(400, () => 0.999),
      399.8
    );
  });

  it("stays within bounds with real randomness", () => {
    for (let i = 0; i < 1000; i++) {
      const d = withJitter(1000);
      assert.ok(d >= 500 && d <= 1000, `got ${d}`);
    }
  });
});

describe("sleep", () => {
  it("resolves after roughly the given delay", async () => {
    const start = Date.now();
    await sleep(25);
    assert.ok(Date.now() - start >= 20);
  });

  it("rejects with the abort reason as soon as the signal aborts", async () => {
    const controller = new AbortController();
    const start = Date.now();
    const pending = sleep(60_000, controller.signal);
    controller.abort(new Error("owner stopped"));
    await assert.rejects(pending, /owner stopped/);
    assert.ok(Date.now() - start < 1000);
  });

  it("rejects at once when the signal is already aborted", async () => {
    const controller = new AbortController();
    controller.abort(new Error("already stopped"));
    await assert.rejects(sleep(60_000, controller.signal), /already stopped/);
  });

  it("uses a generic Error when the abort reason is not an Error", async () => {
    const controller = new AbortController();
    controller.abort("not an error");
    await assert.rejects(sleep(60_000, controller.signal), /operation aborted/);
  });

  it("resolves normally when a signal is given but never aborts", async () => {
    await sleep(1, new AbortController().signal);
  });
});

describe("withTimeout", () => {
  it("passes through a value that arrives in time", async () => {
    assert.equal(await withTimeout(Promise.resolve(7), 1000, "op"), 7);
  });

  it("rejects naming the operation and the limit when time runs out", async () => {
    await assert.rejects(
      withTimeout(new Promise(() => {}), 10, "health check"),
      /kafka-kit: health check timed out after 10ms/
    );
  });
});
