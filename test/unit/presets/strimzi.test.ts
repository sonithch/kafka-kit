import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { strimzi } from "../../../src/presets/strimzi.js";
import { assertThrowsWithoutSecrets } from "../../helpers/secrets.js";

const CA_FILE = fileURLToPath(new URL("../../fixtures/certs/long-lived.crt", import.meta.url));
const CA = readFileSync(CA_FILE, "utf8");
const PASSWORD = "strimzi-pass-P4";

function secretFile(content: string): string {
  const path = join(mkdtempSync(join(tmpdir(), "kafka-kit-strimzi-")), "password");
  writeFileSync(path, content);
  return path;
}

describe("strimzi()", () => {
  it("derives the in-cluster bootstrap address from cluster and namespace (TLS port 9093)", () => {
    assert.deepEqual(strimzi({ cluster: "my-cluster", namespace: "kafka", caFile: CA_FILE, auth: { type: "none" } }), {
      name: "strimzi",
      brokers: ["my-cluster-kafka-bootstrap.kafka.svc:9093"],
      ssl: { ca: CA },
      topicDefaults: { replicationFactor: -1 },
    });
    const custom = strimzi({ cluster: "c", namespace: "n", port: 9094, auth: { type: "none" } });
    assert.deepEqual(custom.brokers, ["c-kafka-bootstrap.n.svc:9094"]);
    assert.equal(custom.ssl, true);
  });

  it("uses mTLS for a tls KafkaUser", () => {
    const preset = strimzi({
      bootstrap: "b:9093",
      caFile: CA_FILE,
      auth: { type: "tls", certFile: CA_FILE, key: "k" },
    });
    assert.deepEqual(preset.ssl, { ca: CA, cert: CA, key: "k" });
    assert.equal(preset.sasl, undefined);
  });

  it("uses SCRAM-SHA-512, reading the password from the mounted Secret file", () => {
    const preset = strimzi({
      bootstrap: "b:9093",
      ca: CA,
      auth: { type: "scram-sha-512", username: "app", passwordFile: secretFile(`${PASSWORD}\n`) },
    });
    assert.deepEqual(preset.sasl, { mechanism: "scram-sha-512", username: "app", password: PASSWORD });
    assert.deepEqual(preset.ssl, { ca: CA });
  });

  it("connects without TLS when tls is false", () => {
    const preset = strimzi({
      bootstrap: "b:9092",
      tls: false,
      auth: { type: "scram-sha-512", username: "a", password: PASSWORD },
    });
    assert.equal(preset.ssl, undefined);
    assert.equal(preset.sasl?.mechanism, "scram-sha-512");
  });

  it("names the bad field and never echoes the password", () => {
    const scram = { type: "scram-sha-512", username: "app", password: PASSWORD } as const;
    const secrets = [PASSWORD];
    assertThrowsWithoutSecrets(() => strimzi({ auth: scram }), "bootstrap", secrets);
    assertThrowsWithoutSecrets(() => strimzi({ cluster: "c", auth: scram }), "namespace", secrets);
    assertThrowsWithoutSecrets(
      () => strimzi({ bootstrap: "b:1", cluster: "c", namespace: "n", auth: scram }),
      "cluster",
      secrets
    );
    assertThrowsWithoutSecrets(
      () => strimzi({ cluster: "c", namespace: "n", port: 70_000, auth: scram }),
      "port",
      secrets
    );
    assertThrowsWithoutSecrets(
      () => strimzi({ bootstrap: "b:1", auth: { ...scram, username: "" } }),
      "auth.username",
      secrets
    );
    assertThrowsWithoutSecrets(
      () => strimzi({ bootstrap: "b:1", auth: { ...scram, passwordFile: "/x" } }),
      "auth.passwordFile",
      secrets
    );
    assertThrowsWithoutSecrets(
      () => strimzi({ bootstrap: "b:1", auth: { type: "scram-sha-512", username: "a" } }),
      "auth.password",
      secrets
    );
    assertThrowsWithoutSecrets(
      () =>
        strimzi({ bootstrap: "b:1", auth: { type: "scram-sha-512", username: "a", passwordFile: secretFile("\n") } }),
      "auth.passwordFile",
      secrets
    );
    assertThrowsWithoutSecrets(
      () => strimzi({ bootstrap: "b:1", tls: false, auth: { type: "tls", cert: "c", key: "k" } }),
      "tls",
      secrets
    );
    assertThrowsWithoutSecrets(
      () => strimzi({ bootstrap: "b:1", auth: { type: "tls", cert: "c" } }),
      "auth.key",
      secrets
    );
    // @ts-expect-error an unknown auth type from a JavaScript caller
    assertThrowsWithoutSecrets(() => strimzi({ bootstrap: "b:1", auth: { type: "plain" } }), "auth.type", secrets);
    // @ts-expect-error auth is required
    assertThrowsWithoutSecrets(() => strimzi({ bootstrap: "b:1" }), "auth", secrets);
  });
});
