import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { warpstream } from "../../../src/presets/warpstream.js";
import { assertThrowsWithoutSecrets } from "../../helpers/secrets.js";

const PASSWORD = "ws-pass-M8";
const TUNED = {
  name: "warpstream",
  brokers: ["agents.warpstream.svc:9092"],
  client: { connectionTimeout: 10_000, requestTimeout: 30_000 },
  producer: { metadataMaxAge: 60_000, idempotent: true },
  consumer: {
    sessionTimeout: 60_000,
    rebalanceTimeout: 60_000,
    heartbeatInterval: 3000,
    metadataMaxAge: 60_000,
    maxBytes: 50_000_000,
    maxBytesPerPartition: 50_000_000,
    maxWaitTimeInMs: 10_000,
  },
  topicDefaults: { replicationFactor: -1 },
};

describe("warpstream()", () => {
  it("applies the WarpStream client tuning, plaintext and idempotent by default", () => {
    assert.deepEqual(warpstream({ bootstrap: "agents.warpstream.svc:9092" }), TUNED);
  });

  it("adds the zone suffix to the client id and can turn idempotence off", () => {
    const preset = warpstream({
      bootstrap: "agents.warpstream.svc:9092",
      availabilityZone: "us-east-1a",
      idempotent: false,
    });
    assert.equal(preset.clientIdSuffix, ",ws_az=us-east-1a");
    assert.equal(preset.producer?.idempotent, false);
  });

  it("uses SASL/PLAIN over TLS when credentials are given, unless tls is false", () => {
    const sasl = { username: "ccun_x", password: PASSWORD };
    const tls = warpstream({ bootstrap: "serverless.warpstream.com:9092", sasl });
    assert.equal(tls.ssl, true);
    assert.deepEqual(tls.sasl, { mechanism: "plain", ...sasl });
    assert.equal(warpstream({ bootstrap: "a:9092", sasl, tls: false }).ssl, undefined);
    assert.equal(warpstream({ bootstrap: "a:9092", tls: true }).ssl, true);
  });

  it("names the bad field and never echoes the password", () => {
    const secrets = [PASSWORD];
    assertThrowsWithoutSecrets(() => warpstream({ bootstrap: "" }), "bootstrap", secrets);
    assertThrowsWithoutSecrets(
      () => warpstream({ bootstrap: "a:1", availabilityZone: "a,b" }),
      "availabilityZone",
      secrets
    );
    assertThrowsWithoutSecrets(
      () => warpstream({ bootstrap: "a:1", availabilityZone: " " }),
      "availabilityZone",
      secrets
    );
    assertThrowsWithoutSecrets(
      () => warpstream({ bootstrap: "a:1", sasl: { username: "", password: PASSWORD } }),
      "sasl.username",
      secrets
    );
    assertThrowsWithoutSecrets(
      () => warpstream({ bootstrap: "a:1", sasl: { username: "u", password: "" } }),
      "sasl.password",
      secrets
    );
    // @ts-expect-error a string from a JavaScript caller
    assertThrowsWithoutSecrets(() => warpstream({ bootstrap: "a:1", idempotent: "no" }), "idempotent", secrets);
  });
});
