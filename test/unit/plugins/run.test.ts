import { describe, it } from "node:test";
import assert from "node:assert/strict";
import type { DeliveryEvent, KafkaKitPlugin, SendEvent } from "../../../src/plugins/types.js";
import { composeDelivery, emitSafe, emitSend } from "../../../src/plugins/run.js";
import { recordingLogger } from "../../helpers/logger.js";

const sendEvent = (): SendEvent => ({ kind: "publish", topic: "orders", headers: [{}] });
const deliveryEvent: DeliveryEvent = {
  groupId: "billing",
  topic: "orders",
  partition: 0,
  offset: "7",
  stage: 0,
  headers: {},
};

describe("emitSend", () => {
  it("calls onSend in plugin order and the result callbacks in reverse order", () => {
    const calls: string[] = [];
    const plugin = (name: string): KafkaKitPlugin => ({
      name,
      onSend: (event) => {
        calls.push(`${name}:send:${event.topic}`);
        return (result) => {
          calls.push(`${name}:result:${result.durationMs}`);
        };
      },
    });
    const done = emitSend([plugin("a"), { name: "none" }, plugin("b")], sendEvent(), recordingLogger());
    done({ durationMs: 3 });
    assert.deepEqual(calls, ["a:send:orders", "b:send:orders", "b:result:3", "a:result:3"]);
  });

  it("lets plugins add headers to every message", () => {
    const event: SendEvent = { kind: "dlq", topic: "orders.dlq", headers: [{}, { a: "1" }] };
    const plugin: KafkaKitPlugin = {
      name: "stamp",
      onSend: (e) => {
        for (const h of e.headers) h["x-stamp"] = "yes";
        return undefined;
      },
    };
    emitSend([plugin], event, recordingLogger())({ durationMs: 0 });
    assert.deepEqual(event.headers, [{ "x-stamp": "yes" }, { a: "1", "x-stamp": "yes" }]);
  });

  it("logs a throwing onSend or result callback with the plugin name and keeps going", () => {
    const logger = recordingLogger();
    const results: string[] = [];
    const plugins: KafkaKitPlugin[] = [
      {
        name: "broken-send",
        onSend: () => {
          throw new Error("send boom");
        },
      },
      {
        name: "broken-result",
        onSend: () => () => {
          throw new Error("result boom");
        },
      },
      { name: "ok", onSend: () => () => results.push("ok") },
    ];
    assert.doesNotThrow(() => {
      emitSend(plugins, sendEvent(), logger)({ durationMs: 1, error: new Error("send failed") });
    });
    assert.deepEqual(results, ["ok"]);
    assert.deepEqual(
      logger.entries.map((e) => [e.context?.plugin, e.context?.hook]),
      [
        ["broken-send", "onSend"],
        ["broken-result", "onSend result"],
      ]
    );
    assert.match(String(logger.entries[0]?.context?.error), /send boom/);
  });
});

describe("emitSafe", () => {
  it("calls the hook on every plugin that has it, and logs a throwing one", () => {
    const logger = recordingLogger();
    const seen: string[] = [];
    const plugins: KafkaKitPlugin[] = [
      {
        name: "bad",
        onConsumerEvent: () => {
          throw new Error("boom");
        },
      },
      { name: "skip" },
      { name: "good", onConsumerEvent: (e) => seen.push(e.type) },
    ];
    emitSafe(plugins, "onConsumerEvent", { groupId: "g", topic: "t", stage: 0, type: "joined", restarts: 0 }, logger);
    assert.deepEqual(seen, ["joined"]);
    assert.equal(logger.entries.length, 1);
    assert.equal(logger.entries[0]?.context?.plugin, "bad");
    assert.equal(logger.entries[0]?.context?.hook, "onConsumerEvent");
  });

  it("passes delivery results to onDeliveryResult", () => {
    const outcomes: string[] = [];
    emitSafe(
      [{ name: "p", onDeliveryResult: (r) => outcomes.push(r.outcome) }],
      "onDeliveryResult",
      { ...deliveryEvent, outcome: "processed", attempts: 1, durationMs: 2 },
      recordingLogger()
    );
    assert.deepEqual(outcomes, ["processed"]);
  });
});

describe("composeDelivery", () => {
  const tracer = (name: string, calls: string[]): KafkaKitPlugin => ({
    name,
    wrapDelivery: async (event, next) => {
      calls.push(`${name}:before:${event.offset}`);
      try {
        await next();
      } finally {
        calls.push(`${name}:after`);
      }
    },
  });

  it("runs the core directly when no plugin wraps deliveries", async () => {
    let ran = 0;
    await composeDelivery(
      [{ name: "none" }],
      deliveryEvent,
      async () => {
        ran++;
      },
      recordingLogger()
    );
    assert.equal(ran, 1);
  });

  it("nests wrappers with the first plugin outermost", async () => {
    const calls: string[] = [];
    await composeDelivery(
      [tracer("a", calls), tracer("b", calls)],
      deliveryEvent,
      async () => {
        calls.push("core");
      },
      recordingLogger()
    );
    assert.deepEqual(calls, ["a:before:7", "b:before:7", "core", "b:after", "a:after"]);
  });

  it("rejects with the core error, without logging it as a plugin failure", async () => {
    const logger = recordingLogger();
    const coreError = new Error("handler failed");
    await assert.rejects(
      composeDelivery([tracer("a", [])], deliveryEvent, () => Promise.reject(coreError), logger),
      (err) => err === coreError
    );
    assert.deepEqual(logger.entries, []);
  });

  it("still rejects with the core error when a plugin swallows it", async () => {
    const coreError = new Error("handler failed");
    const swallow: KafkaKitPlugin = {
      name: "swallow",
      wrapDelivery: async (_event, next) => {
        await next().catch(() => undefined);
      },
    };
    await assert.rejects(
      composeDelivery([swallow], deliveryEvent, () => Promise.reject(coreError), recordingLogger()),
      (err) => err === coreError
    );
  });

  it("logs a plugin that throws before next() and still runs the core once", async () => {
    const logger = recordingLogger();
    let ran = 0;
    const broken: KafkaKitPlugin = {
      name: "broken",
      wrapDelivery: () => {
        throw new Error("wrap boom");
      },
    };
    await composeDelivery(
      [broken],
      deliveryEvent,
      async () => {
        ran++;
      },
      logger
    );
    assert.equal(ran, 1);
    assert.equal(logger.entries[0]?.context?.plugin, "broken");
    assert.equal(logger.entries[0]?.context?.hook, "wrapDelivery");
  });

  it("logs a plugin that throws its own error after next() and keeps the core result", async () => {
    const logger = recordingLogger();
    const late: KafkaKitPlugin = {
      name: "late",
      wrapDelivery: async (_event, next) => {
        await next();
        throw new Error("after boom");
      },
    };
    await composeDelivery([late], deliveryEvent, async () => {}, logger);
    assert.equal(logger.entries.length, 1);
    assert.match(String(logger.entries[0]?.context?.error), /after boom/);
  });

  it("runs the core once when a plugin calls next() twice, and when it never calls it", async () => {
    const logger = recordingLogger();
    let ran = 0;
    const twice: KafkaKitPlugin = {
      name: "twice",
      wrapDelivery: async (_event, next) => {
        await next();
        await next();
      },
    };
    const never: KafkaKitPlugin = { name: "never", wrapDelivery: async () => {} };
    await composeDelivery(
      [twice, never],
      deliveryEvent,
      async () => {
        ran++;
      },
      logger
    );
    assert.equal(ran, 1);
    assert.equal(logger.entries.length, 1);
    assert.equal(logger.entries[0]?.context?.plugin, "never");
    assert.match(logger.entries[0]?.message ?? "", /did not call next/);
  });
});

describe("composeDelivery with a plugin that does not await next()", () => {
  it("raises no unhandledRejection and still returns the core failure", async () => {
    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown) => unhandled.push(reason);
    process.on("unhandledRejection", onUnhandled);
    try {
      const plugin: KafkaKitPlugin = {
        name: "fire-and-forget",
        wrapDelivery: async (_event, next) => {
          void next();
          await new Promise((r) => setTimeout(r, 20));
        },
      };
      const core = () => Promise.reject(new Error("handler failed"));
      await assert.rejects(composeDelivery([plugin], deliveryEvent, core, recordingLogger()), /handler failed/);
      // unhandledRejection fires after the microtask queue drains.
      await new Promise((r) => setTimeout(r, 10));
    } finally {
      process.off("unhandledRejection", onUnhandled);
    }
    assert.deepEqual(unhandled, []);
  });
});
