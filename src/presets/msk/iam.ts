import type { OauthbearerProviderResponse } from "kafkajs";
import type { Preset } from "../../connection/types.js";
import { CLOUD_CONNECTION_TIMEOUT_MS, MSK_IAM_PORTS, MSK_TOKEN_REFRESH_RATIO } from "../../shared/defaults.js";
import { isNonBlankString } from "../../shared/validate.js";
import { type Bootstrap, fail, optionalString, requireOptions, toBrokers } from "../internal.js";
import { portWarning } from "./ports.js";

const NAME = "mskIam";
/** A variable specifier, so neither tsc nor esbuild resolves or bundles the optional peer dependency. */
const SIGNER_PACKAGE = "aws-msk-iam-sasl-signer-js";

/** An IAM auth token and its expiry time (epoch ms), as the AWS MSK IAM signer returns it. */
export interface MskAuthToken {
  token: string;
  expiryTime: number;
}

/** AWS credentials, as an AWS SDK v3 credentials provider resolves them. */
export interface AwsCredentials {
  accessKeyId: string;
  secretAccessKey: string;
  sessionToken?: string | undefined;
  expiration?: Date | undefined;
}

/**
 * Options for {@link mskIam}. Pick at most one credential source: `roleArn`,
 * `profile`, `credentialsProvider` or `generateToken`. With none, the AWS
 * default credentials chain is used.
 */
export interface MskIamPresetOptions {
  /** IAM bootstrap brokers (ports 9098 private, 9198 public). */
  brokers: Bootstrap;
  /** AWS region of the cluster, e.g. "us-east-1". Required unless `generateToken` is set. */
  region?: string | undefined;
  /** IAM role to assume for the token. */
  roleArn?: string | undefined;
  /** Named profile from the shared AWS config files. */
  profile?: string | undefined;
  /** AWS SDK v3 credentials provider, e.g. fromNodeProviderChain(). */
  credentialsProvider?: (() => Promise<AwsCredentials>) | undefined;
  /** Your own token source; skips the signer package. Called again after 80 % of each token's lifetime. */
  generateToken?: (() => Promise<MskAuthToken>) | undefined;
}

/** Test seams. Not part of the public API. */
export interface MskIamDeps {
  /** Loads the raw signer module; failures get the install hint. Default: a dynamic import of 'aws-msk-iam-sasl-signer-js'. */
  loadSigner?: (() => Promise<unknown>) | undefined;
  /** Clock in epoch ms. Default Date.now. */
  now?: (() => number) | undefined;
}

/**
 * Amazon MSK with IAM access control: SASL/OAUTHBEARER over TLS and a 10000 ms
 * connection timeout. Capabilities: all allowed. Adds a `warnings` entry when a
 * broker port is not 9098 or 9198.
 *
 * Needs the optional peer dependency `aws-msk-iam-sasl-signer-js` (unless you
 * pass `generateToken`). It is loaded with a dynamic import when the first
 * broker authenticates, so this function stays synchronous. The token is
 * memoized, refreshed after 80 % of its lifetime and never used past its
 * `expiryTime`; while a refresh fails, the old token is used until it expires.
 *
 * Open facts to verify: kafkajs re-authentication against the MSK session
 * lifetime on long-running clients; whether MSK Serverless can create topics
 * through IAM (`canCreateTopics` stays true).
 *
 * @throws {Error} Naming the missing or conflicting field.
 */
export function mskIam(options: MskIamPresetOptions): Preset {
  return createMskIam(options, {});
}

/** {@link mskIam} with test seams. */
export function createMskIam(options: MskIamPresetOptions, deps: MskIamDeps): Preset {
  const o = requireOptions(NAME, options);
  const brokers = toBrokers(NAME, "brokers", o.brokers);
  const importModule = deps.loadSigner;
  const generate = tokenSource(o, () => loadSigner(importModule));
  const provider = memoizedToken(generate, deps.now ?? Date.now);
  const warning = portWarning(NAME, brokers, MSK_IAM_PORTS, "IAM");
  return {
    name: NAME,
    brokers,
    ssl: true,
    sasl: { mechanism: "oauthbearer", oauthBearerProvider: provider },
    client: { connectionTimeout: CLOUD_CONNECTION_TIMEOUT_MS },
    ...(warning === undefined ? {} : { warnings: [warning] }),
  };
}

/** Import the optional signer package (or run `importModule`), with an install hint when it fails. */
export async function loadSigner(importModule: () => Promise<unknown> = importSigner): Promise<unknown> {
  try {
    return await importModule();
  } catch (cause) {
    throw new Error(
      `kafka-kit: mskIam() needs the optional peer dependency '${SIGNER_PACKAGE}'; run npm install ${SIGNER_PACKAGE}`,
      { cause }
    );
  }
}

async function importSigner(): Promise<unknown> {
  return (await import(SIGNER_PACKAGE)) as unknown;
}

type SignerCall = (options: Record<string, unknown>) => Promise<unknown>;

/** Check the options and return a function that fetches one raw token result. */
function tokenSource(o: MskIamPresetOptions, load: () => Promise<unknown>): () => Promise<unknown> {
  const roleArn = optionalString(NAME, "roleArn", o.roleArn);
  const profile = optionalString(NAME, "profile", o.profile);
  for (const field of ["credentialsProvider", "generateToken"] as const) {
    if (o[field] !== undefined && typeof o[field] !== "function") fail(NAME, `'${field}' must be a function`);
  }
  const { credentialsProvider, generateToken } = o;
  const sources = [
    roleArn && "roleArn",
    profile && "profile",
    credentialsProvider && "credentialsProvider",
    generateToken && "generateToken",
  ].filter(Boolean);
  if (sources.length > 1) fail(NAME, `takes one credential source, got ${sources.join(" and ")}`);
  if (generateToken !== undefined) return wrapErrors(generateToken);

  const region = optionalString(NAME, "region", o.region);
  if (region === undefined) fail(NAME, "requires 'region' (e.g. 'us-east-1')");
  const [fnName, args]: [string, Record<string, unknown>] =
    roleArn !== undefined
      ? ["generateAuthTokenFromRole", { region, awsRoleArn: roleArn }]
      : profile !== undefined
        ? ["generateAuthTokenFromProfile", { region, awsProfileName: profile }]
        : credentialsProvider !== undefined
          ? ["generateAuthTokenFromCredentialsProvider", { region, awsCredentialsProvider: credentialsProvider }]
          : ["generateAuthToken", { region }];
  return async () => {
    const sign = signerFunction(await load(), fnName);
    return wrapErrors(() => sign(args))();
  };
}

/** Name the preset in token-source errors, keeping the original as `cause`. */
function wrapErrors(fn: () => Promise<unknown>): () => Promise<unknown> {
  return async () => {
    try {
      return await fn();
    } catch (cause) {
      throw new Error("kafka-kit: mskIam() could not get an IAM auth token", { cause });
    }
  };
}

/** Read `name` from the module, or from its `default` export (the signer is CJS). */
function signerFunction(mod: unknown, name: string): SignerCall {
  for (const source of [mod, isObject(mod) ? mod.default : undefined]) {
    const fn: unknown = isObject(source) ? source[name] : undefined;
    if (typeof fn === "function") return fn as SignerCall;
  }
  throw new Error(`kafka-kit: mskIam(): '${SIGNER_PACKAGE}' does not export ${name}; install version ^1.0.3`);
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

interface CachedToken {
  token: string;
  expiryTime: number;
  refreshAt: number;
}

/**
 * An oauthbearer provider that reuses a token until MSK_TOKEN_REFRESH_RATIO of
 * its lifetime has passed. Concurrent calls share one fetch.
 */
function memoizedToken(
  generate: () => Promise<unknown>,
  now: () => number
): () => Promise<OauthbearerProviderResponse> {
  let cached: CachedToken | undefined;
  let inflight: Promise<CachedToken> | undefined;

  const fetchToken = async (): Promise<CachedToken> => {
    const result = await generate();
    const issuedAt = now();
    if (!isObject(result) || !isNonBlankString(result.token) || typeof result.expiryTime !== "number") {
      throw new Error("kafka-kit: mskIam() token source returned no { token, expiryTime }");
    }
    if (!(result.expiryTime > issuedAt)) {
      throw new Error("kafka-kit: mskIam() token source returned a token that has already expired");
    }
    const refreshAt = issuedAt + (result.expiryTime - issuedAt) * MSK_TOKEN_REFRESH_RATIO;
    return { token: result.token, expiryTime: result.expiryTime, refreshAt };
  };

  return async () => {
    if (cached !== undefined && now() < cached.refreshAt) return { value: cached.token };
    inflight ??= fetchToken().finally(() => {
      inflight = undefined;
    });
    try {
      cached = await inflight;
    } catch (err) {
      if (cached !== undefined && now() < cached.expiryTime) return { value: cached.token };
      throw err;
    }
    return { value: cached.token };
  };
}
