import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { KafkaService } from "../../../src/index.js";
import { makeFakeKafka } from "../../helpers/fake-kafka.js";
import { recordingLogger } from "../../helpers/logger.js";

/** A promise plus the function that resolves it. */
function gate() {
  let open: () => void = () => undefined;
  const opened = new Promise<void>((resolve) => {
    open = resolve;
  });
  return { opened, open };
}

describe("KafkaService.disconnect() while consume() is starting", () => {
  it("stops a consumer whose start() is in progress, and the late start stops itself", async () => {
    const fake = makeFakeKafka();
    const service = new KafkaService({ clientId: "svc", kafka: fake.kafka, logger: recordingLogger() });
    const connecting = gate();
    const started = gate();

    // With the default DLQ, consume() awaits topic creation first, so connect can be replaced here.
    const consuming = service.consume({ groupId: "g", topic: "orders", handler: async () => {} });
    const raw = fake.consumers[0];
    const connect = raw.connect;
    raw.connect = async () => {
      started.open();
      await connecting.opened;
      await connect();
    };
    await started.opened;

    await service.disconnect();
    assert.equal(raw.disconnectCalls, 1, "disconnect() stopped the starting consumer");

    connecting.open();
    await assert.rejects(consuming, /disconnected while the consumer for group 'g' was starting/);
    // The start that finished after disconnect() disconnected what it had connected.
    assert.equal(raw.disconnectCalls, 2);
    assert.deepEqual(service.probes().liveness().consumers, [], "the late consumer is not registered");
  });

  it("never connects a consumer when disconnect() runs while its topics are being created", async () => {
    const creating = gate();
    const fake = makeFakeKafka({
      createTopics: async () => {
        await creating.opened;
      },
    });
    const service = new KafkaService({ clientId: "svc", kafka: fake.kafka, logger: recordingLogger() });

    const consuming = service.consume({ groupId: "g", topic: "orders", handler: async () => {} });
    await new Promise((r) => setImmediate(r));
    await service.disconnect();
    creating.open();

    await assert.rejects(consuming, /disconnected while the consumer for group 'g' was starting/);
    assert.equal(fake.consumers[0].connectCalls, 0);
  });
});
