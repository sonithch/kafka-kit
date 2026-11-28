import { describe, it } from "node:test";
import assert from "node:assert/strict";
import type { Preset } from "../../../src/connection/types.js";
import { createMskIam, loadSigner } from "../../../src/presets/msk/iam.js";
import { mskEnvPresets, mskIam, mskScram } from "../../../src/presets/msk/index.js";
import { assertThrowsWithoutSecrets } from "../../helpers/secrets.js";

const IAM_BROKERS = ["b-1.c.kafka.us-east-1.amazonaws.com:9098", "b-2.c.kafka.us-east-1.amazonaws.com:9198"];
const PASSWORD = "msk-pass-T6";
const TOKEN_LIFETIME_MS = 900_000;

/** The oauthbearer provider of a preset. */
function providerOf(preset: Preset): () => Promise<{ value: string }> {
  const sasl = preset.sasl;
  assert.ok(sasl !== undefined && "oauthBearerProvider" in sasl);
  return sasl.oauthBearerProvider;
}

/** A fake clock plus a signer that issues numbered tokens valid for 900 s. */
function fakeSigner() {
  const clock = { now: 1_000_000 };
  const calls: unknown[] = [];
  let failNext = false;
  const generateToken = () => {
    calls.push(clock.now);
    if (failNext) {
      failNext = false;
      return Promise.reject(new Error("sts unavailable"));
    }
    return Promise.resolve({ token: `token-${calls.length}`, expiryTime: clock.now + TOKEN_LIFETIME_MS });
  };
  return {
    clock,
    calls,
    generateToken,
    failOnce: () => {
      failNext = true;
    },
  };
}

describe("mskIam()", () => {
  it("returns synchronously: OAUTHBEARER over TLS, 10 s connect timeout, no signer loaded yet", () => {
    let loads = 0;
    const preset = createMskIam(
      { brokers: IAM_BROKERS, region: "us-east-1" },
      {
        loadSigner: () => {
          loads += 1;
          return Promise.resolve({});
        },
      }
    );
    assert.ok(!(preset instanceof Promise));
    const { sasl, ...rest } = preset;
    assert.deepEqual(rest, { name: "mskIam", brokers: IAM_BROKERS, ssl: true, client: { connectionTimeout: 10_000 } });
    assert.equal(sasl?.mechanism, "oauthbearer");
    assert.equal(loads, 0);
  });

  it("memoizes the token and refreshes it after 80 % of its lifetime", async () => {
    const s = fakeSigner();
    const provider = providerOf(
      createMskIam({ brokers: IAM_BROKERS, generateToken: s.generateToken }, { now: () => s.clock.now })
    );
    assert.deepEqual(await provider(), { value: "token-1" });
    s.clock.now += TOKEN_LIFETIME_MS * 0.8 - 1;
    assert.deepEqual(await provider(), { value: "token-1" });
    assert.equal(s.calls.length, 1);
    s.clock.now += 1;
    assert.deepEqual(await provider(), { value: "token-2" });
    assert.equal(s.calls.length, 2);
  });

  it("shares one signer call between concurrent authentications", async () => {
    const s = fakeSigner();
    const provider = providerOf(
      createMskIam({ brokers: IAM_BROKERS, generateToken: s.generateToken }, { now: () => s.clock.now })
    );
    const tokens = await Promise.all([provider(), provider(), provider()]);
    assert.deepEqual(tokens, [{ value: "token-1" }, { value: "token-1" }, { value: "token-1" }]);
    assert.equal(s.calls.length, 1);
  });

  it("serves the old token while a refresh fails, but never past its expiryTime", async () => {
    const s = fakeSigner();
    const provider = providerOf(
      createMskIam({ brokers: IAM_BROKERS, generateToken: s.generateToken }, { now: () => s.clock.now })
    );
    await provider();
    s.clock.now += TOKEN_LIFETIME_MS * 0.9;
    s.failOnce();
    assert.deepEqual(await provider(), { value: "token-1" });
    s.clock.now += TOKEN_LIFETIME_MS * 0.1;
    s.failOnce();
    await assert.rejects(provider(), (err: Error) => {
      assert.match(err.message, /mskIam\(\) could not get an IAM auth token/);
      assert.match((err.cause as Error).message, /sts unavailable/);
      return true;
    });
    // Calls 2 and 3 failed, so the next token is the fourth signer call.
    assert.deepEqual(await provider(), { value: "token-4" });
    assert.equal(s.calls.length, 4);
  });

  it("rejects a malformed or already expired token without echoing it", async () => {
    const now = () => 5000;
    const bad = [
      { token: "", expiryTime: 9000 },
      { token: "tok-secret", expiryTime: 4000 },
      { token: "tok-secret" },
      null,
    ];
    for (const result of bad) {
      const provider = providerOf(
        createMskIam({ brokers: IAM_BROKERS, generateToken: () => Promise.resolve(result as never) }, { now })
      );
      await assert.rejects(provider(), (err: Error) => {
        assert.match(err.message, /mskIam\(\).*token/);
        assert.ok(!err.message.includes("tok-secret"));
        return true;
      });
    }
  });

  it("calls the matching signer function, also from a CJS default export", async () => {
    const seen: [string, unknown][] = [];
    const fn = (name: string) => (opts: unknown) => {
      seen.push([name, opts]);
      return Promise.resolve({ token: name, expiryTime: Date.now() + TOKEN_LIFETIME_MS });
    };
    const signer = {
      generateAuthToken: fn("default"),
      generateAuthTokenFromRole: fn("role"),
      generateAuthTokenFromProfile: fn("profile"),
      generateAuthTokenFromCredentialsProvider: fn("provider"),
    };
    const credentialsProvider = () => Promise.resolve({ accessKeyId: "a", secretAccessKey: "s" });
    const cases = [
      [{}, "default", { region: "eu-west-1" }],
      [{ roleArn: "arn:aws:iam::1:role/r" }, "role", { region: "eu-west-1", awsRoleArn: "arn:aws:iam::1:role/r" }],
      [{ profile: "dev" }, "profile", { region: "eu-west-1", awsProfileName: "dev" }],
      [{ credentialsProvider }, "provider", { region: "eu-west-1", awsCredentialsProvider: credentialsProvider }],
    ] as const;
    for (const [extra, name, opts] of cases) {
      seen.length = 0;
      const mod = name === "role" ? { default: signer } : signer;
      const preset = createMskIam(
        { brokers: IAM_BROKERS, region: "eu-west-1", ...extra },
        { loadSigner: () => Promise.resolve(mod) }
      );
      assert.deepEqual(await providerOf(preset)(), { value: name });
      assert.deepEqual(seen, [[name, opts]]);
    }
  });

  it("explains how to install the signer when it is missing", async () => {
    const preset = createMskIam(
      { brokers: IAM_BROKERS, region: "us-east-1" },
      { loadSigner: () => Promise.reject(new Error("Cannot find package 'aws-msk-iam-sasl-signer-js'")) }
    );
    await assert.rejects(providerOf(preset)(), (err: Error) => {
      assert.match(err.message, /optional peer dependency 'aws-msk-iam-sasl-signer-js'/);
      assert.match(err.message, /npm install aws-msk-iam-sasl-signer-js/);
      assert.ok(err.cause instanceof Error);
      return true;
    });
    const wrongShape = createMskIam(
      { brokers: IAM_BROKERS, region: "us-east-1" },
      { loadSigner: () => Promise.resolve({ default: null }) }
    );
    await assert.rejects(providerOf(wrongShape)(), /does not export generateAuthToken/);
  });

  it("the default loader imports the signer package by name and gives the install hint", async () => {
    // The signer is deliberately not installed in this repo.
    await assert.rejects(loadSigner(), /npm install aws-msk-iam-sasl-signer-js/);
  });

  it("warns when a broker port is not an MSK IAM port", () => {
    assert.equal(mskIam({ brokers: IAM_BROKERS, region: "r" }).warnings, undefined);
    const preset = mskIam({ brokers: "b-1.x:9092,b-2.x:9098", region: "r" });
    assert.deepEqual(preset.brokers, ["b-1.x:9092", "b-2.x:9098"]);
    assert.equal(preset.warnings?.length, 1);
    assert.match(preset.warnings[0] ?? "", /b-1\.x:9092.*9098.*9198/);
  });

  it("names the bad field", () => {
    const gen = () => Promise.resolve({ token: "t", expiryTime: 1 });
    assert.throws(() => mskIam({ brokers: [], region: "r" }), /mskIam\(\).*'brokers'/);
    assert.throws(() => mskIam({ brokers: IAM_BROKERS, region: "" }), /mskIam\(\).*'region'/);
    assert.throws(
      () => mskIam({ brokers: IAM_BROKERS, region: "r", roleArn: "a", profile: "p" }),
      /mskIam\(\).*roleArn.*profile/
    );
    assert.throws(
      () => mskIam({ brokers: IAM_BROKERS, generateToken: gen, profile: "p" }),
      /mskIam\(\).*generateToken/
    );
    // @ts-expect-error a non-function from a JavaScript caller
    assert.throws(() => mskIam({ brokers: IAM_BROKERS, generateToken: "x" }), /mskIam\(\).*'generateToken'/);
    // @ts-expect-error a non-function from a JavaScript caller
    assert.throws(
      () => mskIam({ brokers: IAM_BROKERS, region: "r", credentialsProvider: {} }),
      /'credentialsProvider'/
    );
  });
});

describe("mskScram()", () => {
  it("builds SASL/SCRAM-SHA-512 over TLS with a 10 s connect timeout", () => {
    assert.deepEqual(mskScram({ brokers: ["b-1.x:9096"], username: "app", password: PASSWORD }), {
      name: "mskScram",
      brokers: ["b-1.x:9096"],
      ssl: true,
      sasl: { mechanism: "scram-sha-512", username: "app", password: PASSWORD },
      client: { connectionTimeout: 10_000 },
    });
  });

  it("warns when a broker port is not an MSK SCRAM port", () => {
    const preset = mskScram({ brokers: ["b-1.x:9098", "b-2.x:9196", "b-3.x"], username: "app", password: PASSWORD });
    assert.match(preset.warnings?.[0] ?? "", /b-1\.x:9098, b-3\.x.*9096.*9196/);
    assert.ok(!(preset.warnings?.[0] ?? "").includes(PASSWORD));
  });

  it("names the bad field and never echoes the password", () => {
    const full = { brokers: ["b-1.x:9096"], username: "app", password: PASSWORD };
    assertThrowsWithoutSecrets(() => mskScram({ ...full, brokers: "" }), "brokers", [PASSWORD]);
    assertThrowsWithoutSecrets(() => mskScram({ ...full, username: "" }), "username", [PASSWORD]);
    assertThrowsWithoutSecrets(() => mskScram({ ...full, password: "" }), "password", []);
  });
});

describe("mskEnvPresets", () => {
  it("maps msk-iam and msk-scram env vars", () => {
    const iam = mskEnvPresets["msk-iam"]({ KAFKA_BROKERS: "b-1.x:9098", AWS_REGION: "eu-west-1" });
    assert.equal(iam.name, "mskIam");
    assert.deepEqual(iam.brokers, ["b-1.x:9098"]);
    const role = mskEnvPresets["msk-iam"]({
      KAFKA_BROKERS: "b-1.x:9098",
      AWS_REGION: "eu-west-1",
      KAFKA_MSK_ROLE_ARN: "arn:aws:iam::1:role/r",
      AWS_PROFILE: "ignored-with-a-role",
    });
    assert.equal(role.name, "mskIam");
    assert.equal(
      mskEnvPresets["msk-iam"]({ KAFKA_BROKERS: "b:9098", AWS_REGION: "r", AWS_PROFILE: "p" }).name,
      "mskIam"
    );
    const scram = mskEnvPresets["msk-scram"]({
      KAFKA_BROKERS: "b-1.x:9096",
      KAFKA_USERNAME: "u",
      KAFKA_PASSWORD: PASSWORD,
    });
    assert.deepEqual(scram.sasl, { mechanism: "scram-sha-512", username: "u", password: PASSWORD });
  });

  it("names the missing env var and never echoes the password", () => {
    const { "msk-iam": iam, "msk-scram": scram } = mskEnvPresets;
    assertThrowsWithoutSecrets(() => iam({ AWS_REGION: "r" }), "KAFKA_BROKERS", []);
    assertThrowsWithoutSecrets(() => iam({ KAFKA_BROKERS: "b:9098" }), "AWS_REGION", []);
    assertThrowsWithoutSecrets(() => scram({ KAFKA_BROKERS: "b:9096", KAFKA_PASSWORD: PASSWORD }), "KAFKA_USERNAME", [
      PASSWORD,
    ]);
    assertThrowsWithoutSecrets(() => scram({ KAFKA_BROKERS: "b:9096", KAFKA_USERNAME: "u" }), "KAFKA_PASSWORD", []);
  });
});
