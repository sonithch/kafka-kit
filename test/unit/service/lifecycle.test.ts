import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { makeService } from "../../helpers/service.js";
import { shutdownOnSignals } from "../../../src/service/shutdown.js";

describe("KafkaService.disconnect order", () => {
  it("stops consumers before disconnecting the producer", async () => {
    const { fake, service } = makeService();
    const order: string[] = [];
    await service.publish({ topic: "t", messages: [{ value: 1 }] });
    await service.consume({ groupId: "g", topic: "t", handler: async () => {} });

    fake.consumers[0].onDisconnect = () => order.push("consumer");
    const rawDisconnect = fake.producer.disconnect;
    fake.producer.disconnect = async () => {
      order.push("producer");
      await rawDisconnect();
    };

    await service.disconnect();
    assert.deepEqual(order, ["consumer", "producer"]);
  });
});

describe("KafkaService.shutdownOnSignals", () => {
  it("disconnects on the signal and removes its handlers", async () => {
    const { fake, service } = makeService();
    await service.consume({ groupId: "g", topic: "t", handler: async () => {} });
    const before = process.listenerCount("SIGUSR2");

    const remove = service.shutdownOnSignals({ signals: ["SIGUSR2"], exit: false });
    assert.equal(process.listenerCount("SIGUSR2"), before + 1);

    process.emit("SIGUSR2", "SIGUSR2");
    await new Promise((resolve) => setTimeout(resolve, 10));
    assert.equal(fake.consumers[0].disconnectCalls, 1);

    remove();
    assert.equal(process.listenerCount("SIGUSR2"), before);
  });

  it("logs a failed disconnect instead of leaving an unhandled rejection", async () => {
    const errors: string[] = [];
    const logger = { info: () => {}, warn: () => {}, error: (m: string) => errors.push(m) };
    const remove = shutdownOnSignals(
      async () => {
        throw new Error("boom");
      },
      logger,
      { signals: ["SIGUSR2"], exit: false }
    );

    process.emit("SIGUSR2", "SIGUSR2");
    await new Promise((resolve) => setTimeout(resolve, 10));
    remove();
    assert.deepEqual(errors, ["Kafka shutdown failed"]);
  });
});
