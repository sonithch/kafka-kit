import { afterEach, beforeEach, describe, it } from "node:test";
import assert from "node:assert/strict";
import { CompressionTypes, type Kafka } from "kafkajs";
import { resolveConfig } from "../../../src/connection/resolve.js";
import type { Preset } from "../../../src/connection/types.js";
import {
  PRODUCER_MAX_IN_FLIGHT_REQUESTS,
  PRODUCER_MAX_IN_FLIGHT_REQUESTS_NON_IDEMPOTENT,
} from "../../../src/shared/defaults.js";
import { DEFAULT_CAPABILITIES } from "../../../src/shared/codecs.js";

const ENV_KEYS = ["KAFKA_BROKERS", "KAFKA_PARTITIONS", "KAFKA_REPLICATION_FACTOR"] as const;
const SECRET = "s3cr3t-password";
const fakeKafka = {} as unknown as Kafka;

function preset(overrides?: Partial<Preset>): Preset {
  return {
    name: "testPreset",
    brokers: ["preset:9092"],
    ssl: true,
    sasl: { mechanism: "plain", username: "preset-user", password: SECRET },
    ...overrides,
  };
}

describe("resolveConfig", () => {
  const saved: Partial<Record<(typeof ENV_KEYS)[number], string>> = {};
  beforeEach(() => {
    for (const key of ENV_KEYS) {
      saved[key] = process.env[key];
      Reflect.deleteProperty(process.env, key);
    }
  });
  afterEach(() => {
    for (const key of ENV_KEYS) {
      const value = saved[key];
      if (value === undefined) Reflect.deleteProperty(process.env, key);
      else process.env[key] = value;
    }
  });

  describe("without a preset", () => {
    it("uses the built-in defaults", () => {
      const resolved = resolveConfig({ clientId: "svc", brokers: ["a:9092"] });
      assert.equal(resolved.presetName, "custom");
      assert.deepEqual(resolved.brokers, ["a:9092"]);
      assert.deepEqual(resolved.clientConfig, {
        ssl: undefined,
        sasl: undefined,
        clientIdSuffix: undefined,
        tuning: {},
      });
      assert.deepEqual(resolved.producer, { idempotent: true, maxInFlightRequests: PRODUCER_MAX_IN_FLIGHT_REQUESTS });
      assert.deepEqual(resolved.consumer, {});
      assert.equal(resolved.defaultCompression, CompressionTypes.None);
      assert.deepEqual(resolved.topicDefaults, {});
      assert.deepEqual(resolved.capabilities, DEFAULT_CAPABILITIES);
      assert.deepEqual(resolved.warnings, []);
    });

    it("keeps explicit ssl and sasl", () => {
      const sasl = { mechanism: "plain", username: "u", password: SECRET } as const;
      const resolved = resolveConfig({ clientId: "svc", brokers: ["a:9092"], ssl: true, sasl });
      assert.equal(resolved.clientConfig?.ssl, true);
      assert.deepEqual(resolved.clientConfig.sasl, sasl);
    });

    it("throws when no brokers are configured", () => {
      assert.throws(() => resolveConfig({ clientId: "svc" }), /no Kafka brokers configured/);
    });
  });

  describe("brokers precedence: option > KAFKA_BROKERS > preset", () => {
    it("prefers the explicit option", () => {
      process.env.KAFKA_BROKERS = "env:9092";
      assert.deepEqual(resolveConfig({ clientId: "svc", brokers: ["opt:9092"], preset: preset() }).brokers, [
        "opt:9092",
      ]);
    });

    it("prefers KAFKA_BROKERS over the preset", () => {
      process.env.KAFKA_BROKERS = "env:9092";
      assert.deepEqual(resolveConfig({ clientId: "svc", preset: preset() }).brokers, ["env:9092"]);
    });

    it("falls back to the preset brokers", () => {
      assert.deepEqual(resolveConfig({ clientId: "svc", preset: preset() }).brokers, ["preset:9092"]);
      assert.deepEqual(resolveConfig({ clientId: "svc", brokers: [], preset: preset() }).brokers, ["preset:9092"]);
    });

    it("names the preset when it gives no usable brokers, without secrets", () => {
      for (const brokers of [undefined, [], ["SASL_SSL://bad:9092"]]) {
        const err = captureError(() => resolveConfig({ clientId: "svc", preset: preset({ brokers }) }));
        assert.match(err.message, /preset 'testPreset'/);
        assert.ok(!err.message.includes(SECRET));
      }
    });
  });

  describe("connection fields: option > preset", () => {
    it("explicit ssl and sasl override the preset", () => {
      const sasl = { mechanism: "scram-sha-512", username: "mine", password: "x" } as const;
      const resolved = resolveConfig({ clientId: "svc", preset: preset(), ssl: false, sasl });
      assert.equal(resolved.clientConfig?.ssl, false);
      assert.deepEqual(resolved.clientConfig.sasl, sasl);
    });

    it("uses the preset ssl, sasl, suffix and client tuning when no option is set", () => {
      const resolved = resolveConfig({
        clientId: "svc",
        preset: preset({ clientIdSuffix: ",ws_az=us-east-1a", client: { connectionTimeout: 10_000 } }),
      });
      assert.equal(resolved.clientConfig?.ssl, true);
      assert.equal(resolved.clientConfig.sasl?.mechanism, "plain");
      assert.equal(resolved.clientConfig.clientIdSuffix, ",ws_az=us-east-1a");
      assert.deepEqual(resolved.clientConfig.tuning, { connectionTimeout: 10_000 });
    });

    it("drops undefined tuning keys", () => {
      const resolved = resolveConfig({
        clientId: "svc",
        preset: preset({
          client: { connectionTimeout: undefined, requestTimeout: 60_000 },
          consumer: { sessionTimeout: undefined, heartbeatInterval: 3000 },
        }),
      });
      assert.deepEqual(resolved.clientConfig?.tuning, { requestTimeout: 60_000 });
      assert.deepEqual(resolved.consumer, { heartbeatInterval: 3000 });
    });
  });

  describe("compression: option > preset > None, limited by codecs", () => {
    it("prefers the explicit option, then the preset", () => {
      const p = preset({ defaultCompression: CompressionTypes.GZIP });
      assert.equal(resolveConfig({ clientId: "svc", preset: p }).defaultCompression, CompressionTypes.GZIP);
      assert.equal(
        resolveConfig({ clientId: "svc", preset: p, defaultCompression: CompressionTypes.Snappy }).defaultCompression,
        CompressionTypes.Snappy
      );
    });

    it("throws naming the preset and codec when the codec is not allowed", () => {
      const p = preset({
        name: "azureEventHubs",
        capabilities: { codecs: [CompressionTypes.None, CompressionTypes.GZIP] },
      });
      const err = captureError(() =>
        resolveConfig({ clientId: "svc", preset: p, defaultCompression: CompressionTypes.Snappy })
      );
      assert.match(err.message, /preset 'azureEventHubs' does not support Snappy compression; allowed: None, GZIP/);
      assert.ok(!err.message.includes(SECRET));
    });

    it("throws when the preset's own default codec is not allowed", () => {
      const p = preset({ defaultCompression: CompressionTypes.LZ4, capabilities: { codecs: [CompressionTypes.None] } });
      assert.throws(() => resolveConfig({ clientId: "svc", preset: p }), /does not support LZ4 compression/);
    });

    it("names an unknown codec value", () => {
      assert.throws(
        () =>
          resolveConfig({
            clientId: "svc",
            brokers: ["a:9092"],
            defaultCompression: 9 as unknown as CompressionTypes,
          }),
        /preset 'custom' does not support 9 compression/
      );
    });
  });

  describe("idempotence: option > preset > capabilities", () => {
    it("prefers the explicit option over the preset", () => {
      const p = preset({ producer: { idempotent: true } });
      assert.equal(resolveConfig({ clientId: "svc", preset: p, idempotent: false }).producer.idempotent, false);
      const off = preset({ producer: { idempotent: false } });
      assert.equal(resolveConfig({ clientId: "svc", preset: off }).producer.idempotent, false);
      assert.equal(resolveConfig({ clientId: "svc", preset: off, idempotent: true }).producer.idempotent, true);
    });

    it("uses 1 in-flight request without idempotence, 5 with it", () => {
      const off = resolveConfig({ clientId: "svc", brokers: ["a:9092"], idempotent: false });
      assert.deepEqual(off.producer, {
        idempotent: false,
        maxInFlightRequests: PRODUCER_MAX_IN_FLIGHT_REQUESTS_NON_IDEMPOTENT,
      });
    });

    it("defaults to non-idempotent when the cluster does not support it", () => {
      const p = preset({ capabilities: { idempotence: false } });
      assert.equal(resolveConfig({ clientId: "svc", preset: p }).producer.idempotent, false);
    });

    it("throws naming the preset when idempotent: true meets idempotence: false", () => {
      const p = preset({ name: "noIdem", capabilities: { idempotence: false } });
      assert.throws(
        () => resolveConfig({ clientId: "svc", preset: p, idempotent: true }),
        /preset 'noIdem' does not support the idempotent producer; set idempotent: false/
      );
      const own = preset({ name: "noIdem", capabilities: { idempotence: false }, producer: { idempotent: true } });
      assert.throws(() => resolveConfig({ clientId: "svc", preset: own }), /preset 'noIdem'/);
    });
  });

  it("merges nested producer tuning field by field", () => {
    const p = preset({ producer: { metadataMaxAge: 60_000, maxInFlightRequests: 3 } });
    assert.deepEqual(resolveConfig({ clientId: "svc", preset: p, idempotent: true }).producer, {
      idempotent: true,
      maxInFlightRequests: 3,
      metadataMaxAge: 60_000,
    });
  });

  it("merges capabilities over the defaults", () => {
    const p = preset({ capabilities: { canCreateTopics: false, idempotence: undefined } });
    assert.deepEqual(resolveConfig({ clientId: "svc", preset: p }).capabilities, {
      ...DEFAULT_CAPABILITIES,
      canCreateTopics: false,
    });
  });

  it("passes topic defaults and warnings through", () => {
    const p = preset({ topicDefaults: { partitions: 6, replicationFactor: undefined }, warnings: ["port 9092"] });
    const resolved = resolveConfig({ clientId: "svc", preset: p });
    assert.deepEqual(resolved.topicDefaults, { partitions: 6 });
    assert.deepEqual(resolved.warnings, ["port 9092"]);
  });

  it("throws naming the preset for a clientIdSuffix without a leading comma", () => {
    for (const clientIdSuffix of ["ws_az=a", "", " ,x"]) {
      assert.throws(
        () => resolveConfig({ clientId: "svc", preset: preset({ name: "warpstream", clientIdSuffix }) }),
        /preset 'warpstream' has an invalid clientIdSuffix .*must start with ","/
      );
    }
  });

  describe("with a caller-supplied kafka client", () => {
    it("ignores the preset connection fields but keeps capabilities, topic defaults and tuning", () => {
      const p = preset({
        brokers: undefined,
        clientIdSuffix: "not-validated",
        client: { connectionTimeout: 1 },
        producer: { metadataMaxAge: 5 },
        consumer: { sessionTimeout: 7 },
        topicDefaults: { partitions: 2 },
        capabilities: { canCreateTopics: false },
      });
      const resolved = resolveConfig({ clientId: "svc", kafka: fakeKafka, preset: p });
      assert.equal(resolved.brokers, undefined);
      assert.equal(resolved.clientConfig, undefined);
      assert.equal(resolved.capabilities.canCreateTopics, false);
      assert.deepEqual(resolved.topicDefaults, { partitions: 2 });
      assert.equal(resolved.producer.metadataMaxAge, 5);
      assert.deepEqual(resolved.consumer, { sessionTimeout: 7 });
      assert.equal(resolved.presetName, "testPreset");
    });

    it("still checks the codec and idempotence", () => {
      const p = preset({ capabilities: { codecs: [CompressionTypes.None], idempotence: false } });
      assert.throws(
        () =>
          resolveConfig({ clientId: "svc", kafka: fakeKafka, preset: p, defaultCompression: CompressionTypes.GZIP }),
        /does not support GZIP/
      );
      assert.throws(
        () => resolveConfig({ clientId: "svc", kafka: fakeKafka, preset: p, idempotent: true }),
        /idempotent producer/
      );
    });
  });
});

function captureError(fn: () => unknown): Error {
  try {
    fn();
  } catch (err) {
    assert.ok(err instanceof Error);
    return err;
  }
  assert.fail("expected an error");
}
