/**
 * Entry point for `kafka-kit-js/presets/msk`: Amazon MSK presets. `mskIam()`
 * needs the optional peer dependency `aws-msk-iam-sasl-signer-js`, loaded only
 * when the first broker authenticates.
 */
export { mskIam } from "./iam.js";
export type { AwsCredentials, MskAuthToken, MskIamPresetOptions } from "./iam.js";
export { mskScram } from "./scram.js";
export type { MskScramPresetOptions } from "./scram.js";
export { mskEnvPresets } from "./env.js";
