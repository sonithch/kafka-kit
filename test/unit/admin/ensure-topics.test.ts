import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { makeService } from "../../helpers/service.js";

describe("ensureTopics on KRaft brokers", () => {
  it("waits out not-leader errors while a new topic's leader comes up", async () => {
    const { fake, service } = makeService();
    fake.admin.unknownTopicResponses = 2;

    await service.ensureTopics(["orders"]);
    assert.equal(fake.admin.unknownTopicResponses, 0);
    assert.deepEqual(
      fake.admin.createdTopics.map((t) => t.topic),
      ["orders"]
    );
  });

  it("rethrows other metadata errors", async () => {
    const { fake, service } = makeService();
    fake.admin.fetchTopicOffsets = async () => {
      throw Object.assign(new Error("not authorized"), { type: "TOPIC_AUTHORIZATION_FAILED" });
    };

    await assert.rejects(() => service.ensureTopics(["orders"]), /not authorized/);
  });
});
