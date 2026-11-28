import { describe, it, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { shutdownOnSignals } from "../../../src/service/shutdown.js";

const silent = { info: () => {}, warn: () => {}, error: () => {} };
const tick = (ms = 10) => new Promise((resolve) => setTimeout(resolve, ms));

/** Record process.exit calls instead of exiting. */
function mockExit(t: TestContext) {
  const codes: (number | undefined)[] = [];
  t.mock.method(process, "exit", ((code?: number) => void codes.push(code)) as typeof process.exit);
  return codes;
}

describe("shutdownOnSignals", () => {
  it("exits 0 after a clean disconnect", async (t) => {
    const codes = mockExit(t);
    const remove = shutdownOnSignals(async () => {}, silent, { signals: ["SIGUSR2"] });
    process.emit("SIGUSR2", "SIGUSR2");
    await tick();
    remove();
    assert.deepEqual(codes, [0]);
  });

  it("exits 1 when the disconnect fails", async (t) => {
    const codes = mockExit(t);
    const remove = shutdownOnSignals(
      async () => {
        throw new Error("boom");
      },
      silent,
      { signals: ["SIGUSR2"] }
    );
    process.emit("SIGUSR2", "SIGUSR2");
    await tick();
    remove();
    assert.deepEqual(codes, [1]);
  });

  it("gives up and exits 1 when the disconnect outlasts timeoutMs", async (t) => {
    const codes = mockExit(t);
    const warnings: string[] = [];
    const remove = shutdownOnSignals(
      () => new Promise(() => {}),
      { ...silent, warn: (m) => warnings.push(m) },
      {
        signals: ["SIGUSR2"],
        timeoutMs: 20,
      }
    );
    process.emit("SIGUSR2", "SIGUSR2");
    await tick(60);
    remove();
    assert.deepEqual(codes, [1]);
    assert.deepEqual(warnings, ["Kafka shutdown timed out"]);
  });

  it("exits 1 immediately on a second signal", async (t) => {
    const codes = mockExit(t);
    let disconnects = 0;
    const remove = shutdownOnSignals(
      () => {
        disconnects++;
        return new Promise(() => {});
      },
      silent,
      { signals: ["SIGUSR2"], timeoutMs: 30 }
    );
    process.emit("SIGUSR2", "SIGUSR2");
    process.emit("SIGUSR2", "SIGUSR2");
    await tick();
    assert.deepEqual(codes, [1]); // the second signal, before the timeout
    await tick(60); // let the first handler time out while exit is still mocked
    remove();
    assert.equal(disconnects, 1);
  });

  it("never exits with exit: false, even on a second signal", async (t) => {
    const codes = mockExit(t);
    const remove = shutdownOnSignals(() => new Promise(() => {}), silent, {
      signals: ["SIGUSR2"],
      exit: false,
      timeoutMs: 20,
    });
    process.emit("SIGUSR2", "SIGUSR2");
    process.emit("SIGUSR2", "SIGUSR2");
    await tick(60);
    remove();
    assert.deepEqual(codes, []);
  });
});
