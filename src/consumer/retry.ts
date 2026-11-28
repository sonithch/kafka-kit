import type { ConsumerRetryPolicy } from "./types.js";
import type { Logger } from "../shared/logger.js";
import { sleep, withJitter } from "../shared/backoff.js";
import { isGroupMembershipError } from "./errors.js";

import { DEFAULT_RETRY_ATTEMPTS, DEFAULT_RETRY_BACKOFF_MS, RETRY_WAIT_HEARTBEAT_MS } from "../shared/defaults.js";

/** Name of retry stage `stage` (1-based) for `topic`, e.g. `orders.created.retry.1`. */
export function retryTopicName(topic: string, stage: number): string {
  return `${topic}.retry.${stage}`;
}

export interface RunWithRetriesParams {
  /** No policy means a single attempt. */
  policy?: ConsumerRetryPolicy | undefined;
  isPoisonPill: (error: unknown) => boolean;
  heartbeat: () => Promise<void>;
  logger: Logger;
  topic: string;
  /** Aborted when the consumer stops: ends the backoff early and calls `fn` no more. Default: none. */
  signal?: AbortSignal | undefined;
}

/**
 * Run `fn` up to `policy.attempts` times with exponential backoff (jittered
 * by default), heartbeating between attempts. Poison pills and group
 * membership errors are never retried.
 *
 * @throws The last error once attempts are exhausted, a poison pill or group
 *   membership error immediately, or heartbeat()'s error during a rebalance.
 * @throws `signal.reason` as soon as `signal` aborts during a backoff; `fn` is not called again.
 */
export async function runWithRetries(fn: () => Promise<void>, params: RunWithRetriesParams): Promise<void> {
  const { policy, isPoisonPill, heartbeat, logger, topic, signal } = params;
  const attempts = policy ? (policy.attempts ?? DEFAULT_RETRY_ATTEMPTS) : 1;
  const backoffMs = policy?.backoffMs ?? DEFAULT_RETRY_BACKOFF_MS;
  const jitter = policy?.jitter ?? true;

  for (let attempt = 1; ; attempt++) {
    try {
      await fn();
      return;
    } catch (err) {
      if (attempt >= attempts || isPoisonPill(err) || isGroupMembershipError(err)) throw err;
      logger.warn("Handler failed, retrying in place", { topic, attempt, error: String(err) });
      const delayMs = backoffMs * 2 ** (attempt - 1);
      await sleep(jitter ? withJitter(delayMs) : delayMs, signal);
      await heartbeat();
    }
  }
}

/**
 * Longest total in-place backoff of `policy`, in ms: the un-jittered sum of
 * `backoffMs * 2^(n-1)` over the waits between attempts. 0 without a policy.
 */
export function maxInPlaceBackoffMs(policy: ConsumerRetryPolicy | undefined): number {
  if (!policy) return 0;
  const attempts = policy.attempts ?? DEFAULT_RETRY_ATTEMPTS;
  const backoffMs = policy.backoffMs ?? DEFAULT_RETRY_BACKOFF_MS;
  // Sum of backoffMs * 2^(n-1) for n = 1 .. attempts-1.
  return backoffMs * (2 ** Math.max(attempts - 1, 0) - 1);
}

/**
 * Wait until `dueAt` (epoch ms), heartbeating at least every
 * `RETRY_WAIT_HEARTBEAT_MS` (3000 ms) so a long retry-topic delay doesn't
 * cost the consumer its group membership.
 *
 * @throws `signal.reason` as soon as `signal` aborts (e.g. on Consumer.stop()),
 *   so the message is left uncommitted and redelivered after a restart.
 */
export async function waitUntilDue(dueAt: number, heartbeat: () => Promise<void>, signal?: AbortSignal): Promise<void> {
  for (let wait = dueAt - Date.now(); wait > 0; wait = dueAt - Date.now()) {
    await sleep(Math.min(wait, RETRY_WAIT_HEARTBEAT_MS), signal);
    await heartbeat();
  }
}
