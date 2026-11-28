import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { logLevel } from "kafkajs";
import { buildKafkaConfig, createKafkaClient, kafkajsLogLevel } from "../../../src/client/create-client.js";
import { CLIENT_RETRY } from "../../../src/shared/defaults.js";

describe("createKafkaClient", () => {
  it("throws for an empty or blank clientId", () => {
    assert.throws(() => createKafkaClient(""), /clientId is required/);
    assert.throws(() => createKafkaClient("   "), /clientId is required/);
  });

  it("builds a client and routes kafkajs WARN/ERROR logs through the injected logger", () => {
    const logs: { level: string; msg: string }[] = [];
    const kafka = createKafkaClient("test-client", {
      brokers: ["broker:9092"],
      logger: {
        info: () => {},
        warn: (msg) => logs.push({ level: "warn", msg }),
        error: (msg) => logs.push({ level: "error", msg }),
      },
    });

    const internalLogger = kafka.logger();
    internalLogger.warn("a warning");
    internalLogger.error("an error");
    internalLogger.info("should be ignored by the bridge");

    assert.ok(logs.some((l) => l.level === "warn" && l.msg === "a warning"));
    assert.ok(logs.some((l) => l.level === "error" && l.msg === "an error"));
    assert.equal(logs.length, 2);
  });

  it("accepts ssl and sasl settings", () => {
    const kafka = createKafkaClient("secure-client", {
      brokers: ["broker:9092"],
      logger: { info: () => {}, warn: () => {}, error: () => {} },
      ssl: true,
      sasl: { mechanism: "plain", username: "u", password: "p" },
    });
    assert.equal(typeof kafka.producer, "function");
  });

  it("maps LOG_LEVEL to the kafkajs log level, defaulting to WARN", () => {
    const cases: [string | undefined, logLevel][] = [
      [undefined, logLevel.WARN],
      ["", logLevel.WARN],
      ["nonsense", logLevel.WARN],
      ["debug", logLevel.DEBUG],
      ["INFO", logLevel.INFO],
      ["error", logLevel.ERROR],
      ["silent", logLevel.NOTHING],
    ];
    try {
      for (const [env, expected] of cases) {
        if (env === undefined) delete process.env.LOG_LEVEL;
        else process.env.LOG_LEVEL = env;
        assert.equal(kafkajsLogLevel(), expected, `LOG_LEVEL=${env}`);
      }
    } finally {
      delete process.env.LOG_LEVEL;
    }
  });

  it("routes kafkajs INFO and DEBUG through the logger when LOG_LEVEL allows", () => {
    const logs: string[] = [];
    process.env.LOG_LEVEL = "debug";
    try {
      const kafka = createKafkaClient("test-client", {
        brokers: ["broker:9092"],
        logger: {
          info: (msg) => logs.push(`info:${msg}`),
          warn: () => {},
          error: () => {},
          debug: (msg) => logs.push(`debug:${msg}`),
        },
      });
      kafka.logger().info("joined group");
      kafka.logger().debug("fetch");
    } finally {
      delete process.env.LOG_LEVEL;
    }
    assert.ok(logs.includes("info:joined group"));
    assert.ok(logs.includes("debug:fetch"));
  });
});

describe("buildKafkaConfig", () => {
  const quiet = { info: () => {}, warn: () => {}, error: () => {} };

  it("sets tuning keys only when they are defined", () => {
    const config = buildKafkaConfig("svc", {
      brokers: ["broker:9092"],
      logger: quiet,
      tuning: { connectionTimeout: 10_000, requestTimeout: undefined, reauthenticationThreshold: 5000 },
    });
    assert.equal(config.connectionTimeout, 10_000);
    assert.equal(config.reauthenticationThreshold, 5000);
    assert.ok(!("requestTimeout" in config));
    assert.ok(!("authenticationTimeout" in config));
    assert.ok(!("ssl" in config));
    assert.ok(!("sasl" in config));
    assert.deepEqual(config.retry, CLIENT_RETRY);
  });

  it("works without options, using KAFKA_BROKERS and the default logger", () => {
    const saved = process.env.KAFKA_BROKERS;
    process.env.KAFKA_BROKERS = "env:9092";
    try {
      const config = buildKafkaConfig("svc");
      assert.equal(config.clientId, "svc");
      assert.deepEqual(config.brokers, ["env:9092"]);
      assert.ok(!("connectionTimeout" in config));
    } finally {
      if (saved === undefined) delete process.env.KAFKA_BROKERS;
      else process.env.KAFKA_BROKERS = saved;
    }
  });

  it("appends the clientIdSuffix to the trimmed clientId", () => {
    const config = buildKafkaConfig(" svc ", { brokers: ["broker:9092"], logger: quiet, clientIdSuffix: ",ws_az=a" });
    assert.equal(config.clientId, "svc,ws_az=a");
    assert.equal(buildKafkaConfig("svc", { brokers: ["broker:9092"], logger: quiet }).clientId, "svc");
  });

  it("logs the brokers and clientId but never the sasl password", () => {
    const entries: string[] = [];
    buildKafkaConfig("svc", {
      brokers: ["broker:9092"],
      logger: { ...quiet, info: (m, c) => entries.push(m + JSON.stringify(c)) },
      sasl: { mechanism: "plain", username: "u", password: "hunter2" },
    });
    assert.equal(entries.length, 1);
    assert.match(entries[0], /broker:9092/);
    assert.ok(!entries[0].includes("hunter2"));
  });
});
