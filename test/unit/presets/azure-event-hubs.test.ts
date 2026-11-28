import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { CompressionTypes } from "kafkajs";
import { azureEventHubs } from "../../../src/presets/azure-event-hubs.js";
import { assertThrowsWithoutSecrets } from "../../helpers/secrets.js";

const KEY = "c2VjcmV0LWtleS1mb3ItdGVzdHM=";
const CONN = `Endpoint=sb://orders-ns.servicebus.windows.net/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=${KEY}`;

describe("azureEventHubs()", () => {
  it("parses the namespace and builds the Event Hubs Kafka setup", () => {
    assert.deepEqual(azureEventHubs({ connectionString: CONN }), {
      name: "azureEventHubs",
      brokers: ["orders-ns.servicebus.windows.net:9093"],
      ssl: true,
      sasl: { mechanism: "plain", username: "$ConnectionString", password: CONN },
      client: { connectionTimeout: 10_000, requestTimeout: 60_000 },
      producer: { metadataMaxAge: 180_000 },
      consumer: { metadataMaxAge: 180_000, sessionTimeout: 30_000, heartbeatInterval: 3000 },
      capabilities: {
        canCreateTopics: false,
        codecs: [CompressionTypes.None, CompressionTypes.GZIP],
        idempotence: true,
      },
    });
  });

  it("accepts any key order and case, an EntityPath, and a namespace override", () => {
    const conn = `SharedAccessKey=${KEY};endpoint=sb://Other.servicebus.chinacloudapi.cn;SharedAccessKeyName=n;EntityPath=orders`;
    assert.deepEqual(azureEventHubs({ connectionString: conn }).brokers, ["other.servicebus.chinacloudapi.cn:9093"]);
    assert.deepEqual(azureEventHubs({ connectionString: CONN, namespace: "eu-ns" }).brokers, [
      "eu-ns.servicebus.windows.net:9093",
    ]);
  });

  it("rejects bad connection strings without echoing the key", () => {
    const bad = [
      `SharedAccessKeyName=n;SharedAccessKey=${KEY}`,
      `Endpoint=https://orders-ns.servicebus.windows.net/;SharedAccessKeyName=n;SharedAccessKey=${KEY}`,
      `Endpoint=sb://;SharedAccessKeyName=n;SharedAccessKey=${KEY}`,
      `Endpoint=sb://orders-ns.servicebus.windows.net/;SharedAccessKey=${KEY}`,
      "Endpoint=sb://orders-ns.servicebus.windows.net/;SharedAccessKeyName=n",
      `not a connection string ${KEY}`,
    ];
    for (const connectionString of bad) {
      assertThrowsWithoutSecrets(() => azureEventHubs({ connectionString }), "connectionString", [
        KEY,
        connectionString,
      ]);
    }
    assertThrowsWithoutSecrets(() => azureEventHubs({ connectionString: "" }), "connectionString", []);
    assertThrowsWithoutSecrets(() => azureEventHubs({ connectionString: CONN, namespace: "a.b" }), "namespace", [KEY]);
  });
});
