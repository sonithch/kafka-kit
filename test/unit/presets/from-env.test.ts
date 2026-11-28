import { afterEach, beforeEach, describe, it } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { fromEnv } from "../../../src/presets/from-env.js";
import { mskEnvPresets } from "../../../src/presets/msk/index.js";
import { assertThrowsWithoutSecrets } from "../../helpers/secrets.js";

const CERT_FILE = fileURLToPath(new URL("../../fixtures/certs/long-lived.crt", import.meta.url));
const CERT = readFileSync(CERT_FILE, "utf8");
const PASSWORD = "env-pass-R5";
const EH_KEY = "ZXZlbnRodWJzLWtleQ==";
const EH_CONN = `Endpoint=sb://ns1.servicebus.windows.net/;SharedAccessKeyName=n;SharedAccessKey=${EH_KEY}`;

describe("fromEnv()", () => {
  it("returns a generic preset when KAFKA_PRESET is unset", () => {
    assert.deepEqual(fromEnv({ env: {} }), { name: "generic" });
    assert.deepEqual(
      fromEnv({
        env: {
          KAFKA_BROKERS: "a:9092,b:9092",
          KAFKA_SSL: "true",
          KAFKA_USERNAME: "u",
          KAFKA_PASSWORD: PASSWORD,
          KAFKA_SASL_MECHANISM: "SCRAM-SHA-512",
        },
      }),
      {
        name: "generic",
        brokers: ["a:9092", "b:9092"],
        ssl: true,
        sasl: { mechanism: "scram-sha-512", username: "u", password: PASSWORD },
      }
    );
    assert.deepEqual(fromEnv({ env: { KAFKA_PRESET: " ", KAFKA_CA_FILE: CERT_FILE } }), {
      name: "generic",
      ssl: { ca: CERT },
    });
  });

  it("supports SASL/PLAIN and a full mTLS set in the generic preset", () => {
    const preset = fromEnv({
      env: {
        KAFKA_USERNAME: "u",
        KAFKA_PASSWORD: PASSWORD,
        KAFKA_SASL_MECHANISM: "plain",
        KAFKA_CA_FILE: CERT_FILE,
        KAFKA_CERT_FILE: CERT_FILE,
        KAFKA_KEY: "k",
      },
    });
    assert.deepEqual(preset.sasl, { mechanism: "plain", username: "u", password: PASSWORD });
    assert.deepEqual(preset.ssl, { ca: CERT, cert: CERT, key: "k" });
  });

  it("accepts PEM text with escaped newlines", () => {
    const escaped = CERT.replaceAll("\n", "\\n");
    assert.deepEqual(fromEnv({ env: { KAFKA_PRESET: "generic", KAFKA_CA: escaped } }).ssl, { ca: CERT });
  });

  it("maps local and confluent-cloud", () => {
    assert.deepEqual(fromEnv({ env: { KAFKA_PRESET: "local" } }).brokers, ["localhost:9092"]);
    assert.deepEqual(fromEnv({ env: { KAFKA_PRESET: "Local", KAFKA_BROKERS: "k:9092" } }).brokers, ["k:9092"]);
    const cc = fromEnv({
      env: {
        KAFKA_PRESET: "confluent-cloud",
        KAFKA_BROKERS: "pkc:9092",
        KAFKA_USERNAME: "key",
        KAFKA_PASSWORD: PASSWORD,
      },
    });
    assert.equal(cc.name, "confluentCloud");
    assert.deepEqual(cc.sasl, { mechanism: "plain", username: "key", password: PASSWORD });
  });

  it("maps redpanda-cloud with an optional mechanism", () => {
    const env = {
      KAFKA_PRESET: "redpanda-cloud",
      KAFKA_BROKERS: "rp:9092",
      KAFKA_USERNAME: "u",
      KAFKA_PASSWORD: PASSWORD,
    };
    assert.equal(fromEnv({ env }).sasl?.mechanism, "scram-sha-256");
    assert.equal(fromEnv({ env: { ...env, KAFKA_SASL_MECHANISM: "scram-sha-512" } }).sasl?.mechanism, "scram-sha-512");
  });

  it("maps aiven with mTLS or SASL", () => {
    const base = { KAFKA_PRESET: "aiven", KAFKA_BROKERS: "av:1", KAFKA_CA_FILE: CERT_FILE };
    const mtls = fromEnv({ env: { ...base, KAFKA_CERT_FILE: CERT_FILE, KAFKA_KEY: "k" } });
    assert.deepEqual(mtls.ssl, { ca: CERT, cert: CERT, key: "k" });
    const sasl = fromEnv({
      env: { ...base, KAFKA_USERNAME: "u", KAFKA_PASSWORD: PASSWORD, KAFKA_SASL_MECHANISM: "scram-sha-512" },
    });
    assert.deepEqual(sasl.sasl, { mechanism: "scram-sha-512", username: "u", password: PASSWORD });
  });

  it("maps strimzi from a cluster name or brokers, with each auth type", () => {
    const none = fromEnv({
      env: {
        KAFKA_PRESET: "strimzi",
        KAFKA_STRIMZI_CLUSTER: "c",
        KAFKA_STRIMZI_NAMESPACE: "n",
        KAFKA_STRIMZI_PORT: "9094",
      },
    });
    assert.deepEqual(none.brokers, ["c-kafka-bootstrap.n.svc:9094"]);
    assert.equal(none.sasl, undefined);
    const tls = fromEnv({
      env: { KAFKA_PRESET: "strimzi", KAFKA_BROKERS: "b:9093", KAFKA_CERT: CERT, KAFKA_KEY_FILE: CERT_FILE },
    });
    assert.deepEqual(tls.ssl, { cert: CERT.trim(), key: CERT });
    const scram = fromEnv({
      env: {
        KAFKA_PRESET: "strimzi",
        KAFKA_BROKERS: "b:9092",
        KAFKA_SSL: "false",
        KAFKA_USERNAME: "u",
        KAFKA_PASSWORD: PASSWORD,
      },
    });
    assert.equal(scram.ssl, undefined);
    assert.deepEqual(scram.sasl, { mechanism: "scram-sha-512", username: "u", password: PASSWORD });
  });

  it("maps azure-event-hubs and warpstream", () => {
    const eh = fromEnv({ env: { KAFKA_PRESET: "azure-event-hubs", KAFKA_CONNECTION_STRING: EH_CONN } });
    assert.deepEqual(eh.brokers, ["ns1.servicebus.windows.net:9093"]);
    const ws = fromEnv({
      env: {
        KAFKA_PRESET: "warpstream",
        KAFKA_BROKERS: "ws:9092",
        KAFKA_AVAILABILITY_ZONE: "us-east-1a",
        KAFKA_IDEMPOTENT: "false",
      },
    });
    assert.equal(ws.clientIdSuffix, ",ws_az=us-east-1a");
    assert.equal(ws.producer?.idempotent, false);
    assert.equal(ws.ssl, undefined);
    const wsSasl = fromEnv({
      env: { KAFKA_PRESET: "warpstream", KAFKA_BROKERS: "ws:9092", KAFKA_USERNAME: "u", KAFKA_PASSWORD: PASSWORD },
    });
    assert.equal(wsSasl.ssl, true);
  });

  it("uses extend for MSK and for custom names, and extend wins over a built-in", () => {
    const msk = fromEnv({
      env: { KAFKA_PRESET: "msk-iam", KAFKA_BROKERS: "b:9098", AWS_REGION: "r" },
      extend: mskEnvPresets,
    });
    assert.equal(msk.name, "mskIam");
    const custom = fromEnv({ env: { KAFKA_PRESET: "local" }, extend: { local: () => ({ name: "mine" }) } });
    assert.equal(custom.name, "mine");
  });

  it("explains how to enable msk-iam and msk-scram without extend", () => {
    for (const name of ["msk-iam", "msk-scram"]) {
      assert.throws(
        () => fromEnv({ env: { KAFKA_PRESET: name } }),
        /import \{ mskEnvPresets \} from 'kafka-kit-js\/presets\/msk' and pass fromEnv\(\{ extend: mskEnvPresets \}\)/
      );
    }
  });

  it("lists the valid names for an unknown KAFKA_PRESET", () => {
    assert.throws(
      () => fromEnv({ env: { KAFKA_PRESET: "upstash" }, extend: { mine: () => ({ name: "mine" }) } }),
      /unknown KAFKA_PRESET 'upstash'.*aiven, azure-event-hubs, confluent-cloud, generic, local, mine, redpanda-cloud, strimzi, warpstream/
    );
  });

  it("names the missing or bad env var and never echoes a secret", () => {
    const secrets = [PASSWORD, EH_KEY];
    const cases: [Record<string, string>, string][] = [
      [{ KAFKA_PRESET: "confluent-cloud", KAFKA_USERNAME: "k", KAFKA_PASSWORD: PASSWORD }, "KAFKA_BROKERS"],
      [{ KAFKA_PRESET: "confluent-cloud", KAFKA_BROKERS: "b:1", KAFKA_PASSWORD: PASSWORD }, "KAFKA_USERNAME"],
      [{ KAFKA_PRESET: "confluent-cloud", KAFKA_BROKERS: "b:1", KAFKA_USERNAME: "k" }, "KAFKA_PASSWORD"],
      [
        {
          KAFKA_PRESET: "redpanda-cloud",
          KAFKA_BROKERS: "b:1",
          KAFKA_USERNAME: "u",
          KAFKA_PASSWORD: PASSWORD,
          KAFKA_SASL_MECHANISM: "plain",
        },
        "KAFKA_SASL_MECHANISM",
      ],
      [{ KAFKA_PRESET: "aiven", KAFKA_BROKERS: "b:1", KAFKA_USERNAME: "u", KAFKA_PASSWORD: PASSWORD }, "KAFKA_CA"],
      [
        {
          KAFKA_PRESET: "aiven",
          KAFKA_BROKERS: "b:1",
          KAFKA_CA: CERT,
          KAFKA_CA_FILE: CERT_FILE,
          KAFKA_PASSWORD: PASSWORD,
        },
        "KAFKA_CA_FILE",
      ],
      [
        { KAFKA_PRESET: "aiven", KAFKA_BROKERS: "b:1", KAFKA_CA: CERT, KAFKA_KEY: "k", KAFKA_PASSWORD: PASSWORD },
        "KAFKA_CERT",
      ],
      [
        { KAFKA_PRESET: "aiven", KAFKA_BROKERS: "b:1", KAFKA_CA: CERT, KAFKA_CERT: CERT, KAFKA_PASSWORD: PASSWORD },
        "KAFKA_KEY",
      ],
      [
        {
          KAFKA_PRESET: "aiven",
          KAFKA_BROKERS: "b:1",
          KAFKA_CA: CERT,
          KAFKA_CERT: CERT,
          KAFKA_KEY: "k",
          KAFKA_USERNAME: "u",
          KAFKA_PASSWORD: PASSWORD,
        },
        "KAFKA_USERNAME",
      ],
      [{ KAFKA_PRESET: "aiven", KAFKA_BROKERS: "b:1", KAFKA_CA: CERT, KAFKA_USERNAME: "u" }, "KAFKA_PASSWORD"],
      [{ KAFKA_PRESET: "aiven", KAFKA_BROKERS: "b:1", KAFKA_CA: CERT, KAFKA_PASSWORD: PASSWORD }, "KAFKA_CERT"],
      [{ KAFKA_PRESET: "strimzi", KAFKA_PASSWORD: PASSWORD }, "KAFKA_STRIMZI_CLUSTER"],
      [
        { KAFKA_PRESET: "strimzi", KAFKA_STRIMZI_CLUSTER: "c", KAFKA_STRIMZI_NAMESPACE: "n", KAFKA_STRIMZI_PORT: "x" },
        "KAFKA_STRIMZI_PORT",
      ],
      [{ KAFKA_PRESET: "strimzi", KAFKA_BROKERS: "b:1", KAFKA_USERNAME: "u" }, "KAFKA_PASSWORD"],
      [
        {
          KAFKA_PRESET: "strimzi",
          KAFKA_BROKERS: "b:1",
          KAFKA_USERNAME: "u",
          KAFKA_PASSWORD: PASSWORD,
          KAFKA_PASSWORD_FILE: "/p",
        },
        "KAFKA_PASSWORD_FILE",
      ],
      [{ KAFKA_PRESET: "strimzi", KAFKA_BROKERS: "b:1", KAFKA_SSL: "maybe", KAFKA_PASSWORD: PASSWORD }, "KAFKA_SSL"],
      [{ KAFKA_PRESET: "azure-event-hubs" }, "KAFKA_CONNECTION_STRING"],
      [{ KAFKA_PRESET: "warpstream", KAFKA_BROKERS: "b:1", KAFKA_IDEMPOTENT: "nope" }, "KAFKA_IDEMPOTENT"],
      [{ KAFKA_PRESET: "warpstream", KAFKA_BROKERS: "b:1", KAFKA_USERNAME: "u" }, "KAFKA_PASSWORD"],
      [{ KAFKA_USERNAME: "u", KAFKA_PASSWORD: PASSWORD }, "KAFKA_SASL_MECHANISM"],
      [{ KAFKA_PASSWORD: PASSWORD, KAFKA_SASL_MECHANISM: "plain" }, "KAFKA_USERNAME"],
      [{ KAFKA_SSL: "false", KAFKA_CA: CERT, KAFKA_PASSWORD: PASSWORD }, "KAFKA_SSL"],
    ];
    for (const [env, name] of cases) {
      assertThrowsWithoutSecrets(() => fromEnv({ env }), name, secrets);
    }
  });
});

describe("fromEnv() with process.env", () => {
  let saved: string | undefined;
  beforeEach(() => {
    saved = process.env.KAFKA_PRESET;
    process.env.KAFKA_PRESET = "local";
  });
  afterEach(() => {
    if (saved === undefined) delete process.env.KAFKA_PRESET;
    else process.env.KAFKA_PRESET = saved;
  });

  it("reads KAFKA_PRESET from process.env when no env is passed", () => {
    assert.equal(fromEnv().name, "local");
  });
});
