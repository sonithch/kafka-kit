import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { MissingTopicsError } from "../../../src/admin/errors.js";

describe("MissingTopicsError", () => {
  it("names every missing topic and the preset, and keeps both as fields", () => {
    const err = new MissingTopicsError(["orders.retry.1", "orders.dlq"], "azureEventHubs");
    assert.ok(err instanceof Error);
    assert.equal(err.name, "MissingTopicsError");
    assert.deepEqual(err.topics, ["orders.retry.1", "orders.dlq"]);
    assert.equal(err.preset, "azureEventHubs");
    assert.equal(
      err.message,
      "kafka-kit: topics orders.retry.1, orders.dlq do not exist and preset 'azureEventHubs' cannot create topics; " +
        "create them with your provider's tools (portal, CLI, IaC) first"
    );
  });
});
