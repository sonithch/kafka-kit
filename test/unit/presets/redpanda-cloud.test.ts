import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { redpandaCloud } from "../../../src/presets/redpanda-cloud.js";
import { assertThrowsWithoutSecrets } from "../../helpers/secrets.js";

const PASSWORD = "rp-pass-Q7";
const BOOTSTRAP = "seed-abc.cluster.redpanda.com:9092";

describe("redpandaCloud()", () => {
  it("builds SASL/SCRAM-SHA-256 over TLS with a 10 s connect timeout and the broker's RF", () => {
    assert.deepEqual(redpandaCloud({ bootstrap: BOOTSTRAP, username: "svc", password: PASSWORD }), {
      name: "redpandaCloud",
      brokers: [BOOTSTRAP],
      ssl: true,
      sasl: { mechanism: "scram-sha-256", username: "svc", password: PASSWORD },
      client: { connectionTimeout: 10_000 },
      topicDefaults: { replicationFactor: -1 },
    });
  });

  it("uses SCRAM-SHA-512 when asked", () => {
    const preset = redpandaCloud({
      bootstrap: BOOTSTRAP,
      username: "svc",
      password: PASSWORD,
      mechanism: "scram-sha-512",
    });
    assert.equal(preset.sasl?.mechanism, "scram-sha-512");
  });

  it("names each bad field and never echoes the password", () => {
    const full = { bootstrap: BOOTSTRAP, username: "svc", password: PASSWORD };
    assertThrowsWithoutSecrets(() => redpandaCloud({ ...full, bootstrap: [] }), "bootstrap", [PASSWORD]);
    assertThrowsWithoutSecrets(() => redpandaCloud({ ...full, username: "" }), "username", [PASSWORD]);
    assertThrowsWithoutSecrets(() => redpandaCloud({ ...full, password: "" }), "password", []);
    // @ts-expect-error an unsupported mechanism from a JavaScript caller
    assertThrowsWithoutSecrets(() => redpandaCloud({ ...full, mechanism: "plain" }), "mechanism", [PASSWORD]);
  });
});
