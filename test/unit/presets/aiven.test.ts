import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { aiven } from "../../../src/presets/aiven.js";
import { assertThrowsWithoutSecrets } from "../../helpers/secrets.js";

const certPath = (name: string) => fileURLToPath(new URL(`../../fixtures/certs/${name}`, import.meta.url));
const LONG_CERT_FILE = certPath("long-lived.crt");
const SOON_CERT_FILE = certPath("expiring-soon.crt");
const LONG_CERT = readFileSync(LONG_CERT_FILE, "utf8");
// Not a real key: aiven() passes the key through to TLS without parsing it.
const KEY = "-----BEGIN PRIVATE KEY-----\nnot-a-real-key-K3y\n-----END PRIVATE KEY-----\n";
const PASSWORD = "aiven-pass-W2";
const BOOTSTRAP = "kafka-abc.aivencloud.com:12345";

describe("aiven()", () => {
  it("rejects null with the named options error, not a TypeError", () => {
    // @ts-expect-error verifying the runtime check for JavaScript callers
    assert.throws(
      () => aiven(null),
      (err: unknown) => {
        assert.ok(!(err instanceof TypeError), "not a TypeError");
        assert.match(String(err), /aiven\(\) requires an options object/);
        return true;
      }
    );
  });

  it("builds mTLS from PEM strings with a 10 s connect timeout and no warnings for a long-lived cert", () => {
    assert.deepEqual(aiven({ bootstrap: BOOTSTRAP, ca: LONG_CERT, cert: LONG_CERT, key: KEY }), {
      name: "aiven",
      brokers: [BOOTSTRAP],
      ssl: { ca: LONG_CERT, cert: LONG_CERT, key: KEY },
      client: { connectionTimeout: 10_000 },
    });
  });

  it("reads PEM inputs from *File paths", () => {
    const preset = aiven({ bootstrap: BOOTSTRAP, caFile: LONG_CERT_FILE, certFile: LONG_CERT_FILE, key: KEY });
    assert.deepEqual(preset.ssl, { ca: LONG_CERT, cert: LONG_CERT, key: KEY });
  });

  it("builds SCRAM-SHA-256 over TLS with the CA only", () => {
    assert.deepEqual(
      aiven({ bootstrap: BOOTSTRAP, caFile: LONG_CERT_FILE, sasl: { username: "avnadmin", password: PASSWORD } }),
      {
        name: "aiven",
        brokers: [BOOTSTRAP],
        ssl: { ca: LONG_CERT },
        sasl: { mechanism: "scram-sha-256", username: "avnadmin", password: PASSWORD },
        client: { connectionTimeout: 10_000 },
      }
    );
    const sha512 = aiven({
      bootstrap: BOOTSTRAP,
      ca: LONG_CERT,
      sasl: { username: "u", password: PASSWORD, mechanism: "scram-sha-512" },
    });
    assert.equal(sha512.sasl?.mechanism, "scram-sha-512");
  });

  it("warns when the client certificate expires within 30 days, without the cert or key", () => {
    const preset = aiven({ bootstrap: BOOTSTRAP, ca: LONG_CERT, certFile: SOON_CERT_FILE, key: KEY });
    assert.equal(preset.warnings?.length, 1);
    const [warning = ""] = preset.warnings ?? [];
    assert.match(warning, /aiven\(\).*client certificate expire/);
    assert.ok(!warning.includes("BEGIN"));
  });

  it("says 'expired' for a certificate past its end date", () => {
    const realNow = Date.now;
    Date.now = () => realNow() + 200 * 365 * 24 * 60 * 60 * 1000;
    try {
      const preset = aiven({ bootstrap: BOOTSTRAP, ca: LONG_CERT, cert: LONG_CERT, key: KEY });
      assert.match(preset.warnings?.[0] ?? "", /client certificate expired on/);
    } finally {
      Date.now = realNow;
    }
  });

  it("names the missing or conflicting field and never echoes the password or key", () => {
    const mtls = { bootstrap: BOOTSTRAP, ca: LONG_CERT, cert: LONG_CERT, key: KEY };
    const secrets = [PASSWORD, "not-a-real-key-K3y"];
    assertThrowsWithoutSecrets(() => aiven({ ...mtls, bootstrap: "" }), "bootstrap", secrets);
    assertThrowsWithoutSecrets(() => aiven({ ...mtls, ca: undefined }), "ca", secrets);
    assertThrowsWithoutSecrets(() => aiven({ ...mtls, caFile: LONG_CERT_FILE }), "caFile", secrets);
    assertThrowsWithoutSecrets(() => aiven({ ...mtls, key: undefined }), "key", secrets);
    assertThrowsWithoutSecrets(() => aiven({ ...mtls, cert: undefined }), "cert", secrets);
    assertThrowsWithoutSecrets(() => aiven({ bootstrap: BOOTSTRAP, ca: LONG_CERT }), "sasl", secrets);
    assertThrowsWithoutSecrets(() => aiven({ ...mtls, sasl: { username: "u", password: PASSWORD } }), "sasl", secrets);
    assertThrowsWithoutSecrets(
      () => aiven({ bootstrap: BOOTSTRAP, ca: LONG_CERT, sasl: { username: "", password: PASSWORD } }),
      "sasl.username",
      secrets
    );
    assertThrowsWithoutSecrets(
      () => aiven({ bootstrap: BOOTSTRAP, ca: LONG_CERT, sasl: { username: "u", password: "" } }),
      "sasl.password",
      secrets
    );
    assertThrowsWithoutSecrets(() => aiven({ ...mtls, cert: "not a pem" }), "cert", secrets);
    assertThrowsWithoutSecrets(() => aiven({ ...mtls, ca: undefined, caFile: "/no/such/ca.pem" }), "caFile", secrets);
  });
});
