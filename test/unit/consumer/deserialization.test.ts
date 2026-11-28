import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { DeserializationError, isPoisonPill } from "../../../src/index.js";
import { makeService, msg } from "../../helpers/service.js";

describe("DeserializationError", () => {
  it("names the topic, partition and offset and keeps the parse error as cause", () => {
    const cause = new SyntaxError("Unexpected token");
    const err = new DeserializationError("orders", 3, "42", cause);
    assert.equal(err.name, "DeserializationError");
    assert.equal(err.topic, "orders");
    assert.equal(err.partition, 3);
    assert.equal(err.offset, "42");
    assert.equal(err.cause, cause);
    assert.match(err.message, /orders/);
    assert.match(err.message, /partition 3/);
    assert.match(err.message, /offset 42/);
  });

  it("is a poison pill; a bare SyntaxError is not", () => {
    assert.equal(isPoisonPill(new DeserializationError("t", 0, "0", new SyntaxError("x"))), true);
    assert.equal(isPoisonPill(new SyntaxError("Unexpected token")), false);
  });
});

describe("Consumer decode vs handler errors", () => {
  it("sends a message that is not valid JSON to the DLQ as a DeserializationError", async () => {
    const { fake, service, sent } = makeService();
    let calls = 0;
    await service.consume({
      groupId: "g",
      topic: "orders",
      dlqTopic: "orders.dlq",
      handler: async () => {
        calls++;
      },
    });

    await fake.consumers[0].deliver({ message: msg({ value: Buffer.from("not json"), offset: "42" }), partition: 3 });
    assert.equal(calls, 0);
    assert.equal(sent()[0].topic, "orders.dlq");
    const reason = sent()[0].messages[0].headers?.["x-exception-message"] ?? "";
    assert.match(reason, /^DeserializationError: /);
    assert.match(reason, /orders/);
    assert.match(reason, /offset 42/);
  });

  it("retries a SyntaxError thrown by handler code instead of sending it to the DLQ", async () => {
    const { fake, service, sent } = makeService();
    let calls = 0;
    await service.consume({
      groupId: "g",
      topic: "orders",
      dlqTopic: "orders.dlq",
      retry: { attempts: 3, backoffMs: 0 },
      handler: async () => {
        // e.g. parsing a downstream response that came back truncated.
        if (++calls < 3) JSON.parse("{truncated");
      },
    });

    await fake.consumers[0].deliver({ message: msg() });
    assert.equal(calls, 3);
    assert.equal(sent().length, 0);
  });
});
