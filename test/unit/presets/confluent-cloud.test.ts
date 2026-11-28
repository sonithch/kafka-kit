import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { confluentCloud } from "../../../src/presets/confluent-cloud.js";
import { assertThrowsWithoutSecrets } from "../../helpers/secrets.js";

const SECRET = "cc-secret-Zx9";
const KEY = "CCKEY123";
const BOOTSTRAP = "pkc-abc.us-east-1.aws.confluent.cloud:9092";

describe("confluentCloud()", () => {
  it("builds SASL/PLAIN over TLS with a 10 s connect timeout, 6 partitions and RF 3", () => {
    assert.deepEqual(confluentCloud({ bootstrap: BOOTSTRAP, apiKey: KEY, apiSecret: SECRET }), {
      name: "confluentCloud",
      brokers: [BOOTSTRAP],
      ssl: true,
      sasl: { mechanism: "plain", username: KEY, password: SECRET },
      client: { connectionTimeout: 10_000 },
      topicDefaults: { partitions: 6, replicationFactor: 3 },
    });
  });

  it("accepts bootstrap as an array", () => {
    const preset = confluentCloud({ bootstrap: [BOOTSTRAP, "b:9092"], apiKey: KEY, apiSecret: SECRET });
    assert.deepEqual(preset.brokers, [BOOTSTRAP, "b:9092"]);
  });

  it("names each missing field and never echoes a secret", () => {
    const full = { bootstrap: BOOTSTRAP, apiKey: KEY, apiSecret: SECRET };
    assertThrowsWithoutSecrets(() => confluentCloud({ ...full, bootstrap: "" }), "bootstrap", [SECRET, KEY]);
    assertThrowsWithoutSecrets(() => confluentCloud({ ...full, apiKey: " " }), "apiKey", [SECRET]);
    assertThrowsWithoutSecrets(() => confluentCloud({ ...full, apiSecret: "" }), "apiSecret", [KEY]);
  });

  it("rejects a missing options object", () => {
    // @ts-expect-error JavaScript callers can omit the options
    assert.throws(() => confluentCloud(), /confluentCloud\(\) requires an options object/);
  });
});
