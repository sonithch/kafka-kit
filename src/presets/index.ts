/**
 * Entry point for `kafka-kit-js/presets`: ready-made connection setups for
 * `KafkaServiceOptions.preset`. Amazon MSK presets live in `kafka-kit-js/presets/msk`.
 */
export { local } from "./local.js";
export type { LocalPresetOptions } from "./local.js";
export { confluentCloud } from "./confluent-cloud.js";
export type { ConfluentCloudPresetOptions } from "./confluent-cloud.js";
export { redpandaCloud } from "./redpanda-cloud.js";
export type { RedpandaCloudPresetOptions } from "./redpanda-cloud.js";
export { aiven } from "./aiven.js";
export type { AivenPresetOptions, AivenSaslOptions } from "./aiven.js";
export { strimzi } from "./strimzi.js";
export type { StrimziAuth, StrimziNoAuth, StrimziPresetOptions, StrimziScramAuth, StrimziTlsAuth } from "./strimzi.js";
export { azureEventHubs } from "./azure-event-hubs.js";
export type { AzureEventHubsPresetOptions } from "./azure-event-hubs.js";
export { warpstream } from "./warpstream.js";
export type { WarpStreamPresetOptions } from "./warpstream.js";
export { fromEnv } from "./from-env.js";
export type { FromEnvOptions } from "./from-env.js";
export type { EnvPresetFactory, PresetEnv } from "./env.js";
export type { Bootstrap, ScramMechanism } from "./internal.js";
export type { Preset } from "../connection/types.js";
