import { type EnvPresetFactory, envValue, requireEnv } from "../env.js";
import { mskIam } from "./iam.js";
import { mskScram } from "./scram.js";

/**
 * MSK entries for `fromEnv({ extend: mskEnvPresets })`:
 * - `KAFKA_PRESET=msk-iam`: KAFKA_BROKERS, AWS_REGION, optional KAFKA_MSK_ROLE_ARN,
 *   optional AWS_PROFILE (ignored when KAFKA_MSK_ROLE_ARN is set).
 * - `KAFKA_PRESET=msk-scram`: KAFKA_BROKERS, KAFKA_USERNAME, KAFKA_PASSWORD.
 */
export const mskEnvPresets: Readonly<{ "msk-iam": EnvPresetFactory; "msk-scram": EnvPresetFactory }> = Object.freeze({
  "msk-iam": (env) => {
    const roleArn = envValue(env, "KAFKA_MSK_ROLE_ARN");
    return mskIam({
      brokers: requireEnv(env, "KAFKA_BROKERS", "msk-iam"),
      region: requireEnv(env, "AWS_REGION", "msk-iam"),
      roleArn,
      profile: roleArn === undefined ? envValue(env, "AWS_PROFILE") : undefined,
    });
  },
  "msk-scram": (env) =>
    mskScram({
      brokers: requireEnv(env, "KAFKA_BROKERS", "msk-scram"),
      username: requireEnv(env, "KAFKA_USERNAME", "msk-scram"),
      password: requireEnv(env, "KAFKA_PASSWORD", "msk-scram"),
    }),
});
