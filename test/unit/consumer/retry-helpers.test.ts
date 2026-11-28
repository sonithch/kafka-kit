import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { isPoisonPill, NonRetryableError } from "../../../src/consumer/errors.js";
import { retryTopicName, runWithRetries, waitUntilDue } from "../../../src/consumer/retry.js";

const silent = { info: () => {}, warn: () => {}, error: () => {} };

function deps(policy?: Parameters<typeof runWithRetries>[1]["policy"]) {
  let heartbeats = 0;
  return {
    params: {
      policy,
      isPoisonPill,
      heartbeat: async () => {
        heartbeats++;
      },
      logger: silent,
      topic: "t",
    },
    heartbeats: () => heartbeats,
  };
}

describe("retryTopicName", () => {
  it("appends the 1-based stage", () => {
    assert.equal(retryTopicName("orders", 1), "orders.retry.1");
    assert.equal(retryTopicName("orders", 3), "orders.retry.3");
  });
});

describe("runWithRetries", () => {
  it("makes a single attempt without a policy", async () => {
    let calls = 0;
    const { params } = deps();
    await assert.rejects(
      () =>
        runWithRetries(async () => {
          calls++;
          throw new Error("x");
        }, params),
      /x/
    );
    assert.equal(calls, 1);
  });

  it("defaults to 3 attempts with a policy, heartbeating between them", async () => {
    let calls = 0;
    const { params, heartbeats } = deps({ backoffMs: 0 });
    await assert.rejects(
      () =>
        runWithRetries(async () => {
          calls++;
          throw new Error("x");
        }, params),
      /x/
    );
    assert.equal(calls, 3);
    assert.equal(heartbeats(), 2);
  });

  it("returns as soon as an attempt succeeds", async () => {
    let calls = 0;
    const { params } = deps({ attempts: 5, backoffMs: 0, jitter: false });
    await runWithRetries(async () => {
      if (++calls < 2) throw new Error("x");
    }, params);
    assert.equal(calls, 2);
  });

  it("does not retry a poison pill", async () => {
    let calls = 0;
    const { params } = deps({ attempts: 5, backoffMs: 0 });
    await assert.rejects(
      () =>
        runWithRetries(async () => {
          calls++;
          throw new NonRetryableError("bad");
        }, params),
      /bad/
    );
    assert.equal(calls, 1);
  });
});

describe("waitUntilDue", () => {
  it("returns immediately without a heartbeat when already due", async () => {
    let heartbeats = 0;
    await waitUntilDue(Date.now() - 1000, async () => {
      heartbeats++;
    });
    assert.equal(heartbeats, 0);
  });

  it("waits until the due time and heartbeats while waiting", async () => {
    let heartbeats = 0;
    const dueAt = Date.now() + 30;
    await waitUntilDue(dueAt, async () => {
      heartbeats++;
    });
    assert.ok(Date.now() >= dueAt);
    assert.ok(heartbeats >= 1);
  });
});
