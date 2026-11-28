import { Kafka, type KafkaConfig, logLevel } from "kafkajs";
import { createLogger, type Logger } from "../shared/logger.js";
import { CLIENT_RETRY } from "../shared/defaults.js";
import { isNonBlankString } from "../shared/validate.js";
import { getBrokerList } from "./brokers.js";
import type { ClientTuning } from "../connection/types.js";
import { pickDefined } from "../connection/resolve.js";

const defaultLogger = createLogger("kafka-kit-client");

const KAFKAJS_LEVELS: Record<string, logLevel> = {
  debug: logLevel.DEBUG,
  info: logLevel.INFO,
  warn: logLevel.WARN,
  error: logLevel.ERROR,
  silent: logLevel.NOTHING,
};

/** kafkajs level from LOG_LEVEL; WARN when unset, since kafkajs INFO is chatty. */
export function kafkajsLogLevel(): logLevel {
  const configured = process.env.LOG_LEVEL?.trim().toLowerCase();
  return (configured ? KAFKAJS_LEVELS[configured] : undefined) ?? logLevel.WARN;
}

/** Options of {@link createKafkaClient}. */
export interface CreateKafkaClientOptions {
  /** Default: the `KAFKA_BROKERS` env var. */
  brokers?: string[] | undefined;
  /** Default: a JSON-lines logger named `kafka-kit-client`. */
  logger?: Logger | undefined;
  ssl?: KafkaConfig["ssl"] | undefined;
  sasl?: KafkaConfig["sasl"] | undefined;
  /** kafkajs timeouts; unset keys keep the kafkajs defaults. */
  tuning?: ClientTuning | undefined;
  /** Appended to the trimmed clientId, e.g. ",ws_az=us-east-1a". Default: none. */
  clientIdSuffix?: string | undefined;
}

/**
 * Build a kafkajs `Kafka` client with kafka-kit's default retry
 * policy and a logger bridge: kafkajs logs at or above {@link kafkajsLogLevel}
 * are routed through `Logger` (DEBUG only if the logger has `debug`).
 *
 * @throws {Error} If `clientId` is empty, or no valid brokers are configured.
 */
export function createKafkaClient(clientId: string, options?: CreateKafkaClientOptions): Kafka {
  return new Kafka(buildKafkaConfig(clientId, options));
}

/**
 * The kafkajs config behind {@link createKafkaClient}. Optional settings are
 * set only when given, so kafkajs keeps its own defaults.
 *
 * @throws {Error} If `clientId` is empty, or no valid brokers are configured.
 */
export function buildKafkaConfig(clientId: string, options?: CreateKafkaClientOptions): KafkaConfig {
  if (!isNonBlankString(clientId)) {
    throw new Error("kafkajs clientId is required and cannot be empty");
  }

  const cleanClientId = clientId.trim() + (options?.clientIdSuffix ?? "");
  const brokers = getBrokerList(options?.brokers);
  const log = options?.logger ?? defaultLogger;
  log.info("Kafka client configured", { brokers, clientId: cleanClientId });

  const config: KafkaConfig = {
    ...pickDefined(options?.tuning ?? {}),
    clientId: cleanClientId,
    brokers,
    logLevel: kafkajsLogLevel(),
    logCreator: () => (entry) => {
      const { level, log: entryLog } = entry;
      const { message, ...extra } = entryLog;
      if (level === logLevel.ERROR) {
        log.error(message, extra);
      } else if (level === logLevel.WARN) {
        log.warn(message, extra);
      } else if (level === logLevel.INFO) {
        log.info(message, extra);
      } else if (level === logLevel.DEBUG) {
        log.debug?.(message, extra);
      }
    },
    retry: { ...CLIENT_RETRY },
  };
  // Set only when given, so the config also type-checks under exactOptionalPropertyTypes.
  if (options?.ssl !== undefined) config.ssl = options.ssl;
  if (options?.sasl !== undefined) config.sasl = options.sasl;
  return config;
}
