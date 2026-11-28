import { describe, it, afterEach } from "node:test";
import assert from "node:assert/strict";
import { getBrokerList } from "../../../src/client/brokers.js";

describe("getBrokerList", () => {
  const originalEnv = process.env.KAFKA_BROKERS;

  afterEach(() => {
    if (originalEnv === undefined) delete process.env.KAFKA_BROKERS;
    else process.env.KAFKA_BROKERS = originalEnv;
  });

  it("uses explicit brokers when provided", () => {
    assert.deepEqual(getBrokerList(["a:9092", "b:9092"]), ["a:9092", "b:9092"]);
  });

  it("falls through to KAFKA_BROKERS when configuredBrokers is empty", () => {
    process.env.KAFKA_BROKERS = "a:9092, b:9092";
    assert.deepEqual(getBrokerList([]), ["a:9092", "b:9092"]);
  });

  it("throws when no brokers are configured anywhere", () => {
    delete process.env.KAFKA_BROKERS;
    assert.throws(() => getBrokerList(), /no Kafka brokers configured/);
    assert.throws(() => getBrokerList([]), /no Kafka brokers configured/);
    process.env.KAFKA_BROKERS = " , ";
    assert.throws(() => getBrokerList(), /no Kafka brokers configured/);
  });

  it("drops blank entries and trims whitespace", () => {
    process.env.KAFKA_BROKERS = "a:9092, ,b:9092,";
    assert.deepEqual(getBrokerList(), ["a:9092", "b:9092"]);
    assert.deepEqual(getBrokerList([" c:9092 ", ""]), ["c:9092"]);
  });

  it("rejects entries that aren't host:port", () => {
    assert.throws(() => getBrokerList(["localhost"]), /invalid broker address.*localhost; expected host:port/);
    assert.throws(() => getBrokerList(["a b:9092"]), /invalid broker/);
    assert.throws(() => getBrokerList(["a:b:9092"]), /invalid broker/);
  });

  it("explains scheme prefixes and IPv6 literals, which kafkajs can't parse", () => {
    assert.throws(() => getBrokerList(["SASL_SSL://b:9092"]), /drop the scheme prefix/);
    assert.throws(() => getBrokerList(["kafka+ssl://b:9096"]), /drop the scheme prefix/);
    assert.throws(() => getBrokerList(["[::1]:9092"]), /doesn't support IPv6 literals/);
  });

  it("accepts hostnames and IPv4 addresses", () => {
    const brokers = ["kafka-0.kafka.svc:9092", "10.0.0.5:9093", "localhost:19092"];
    assert.deepEqual(getBrokerList(brokers), brokers);
  });
});
