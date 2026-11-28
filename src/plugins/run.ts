/**
 * Internal: calls plugin hooks for the core. A hook that throws is logged
 * with the plugin name and never fails a send or a delivery.
 */

import type { Logger } from "../shared/logger.js";
import type { ConsumerEvent, DeliveryEvent, DeliveryResult, KafkaKitPlugin, SendEvent, SendResult } from "./types.js";

/** Hooks that take one event and return nothing. */
interface NotifyHooks {
  onDeliveryResult: DeliveryResult;
  onConsumerEvent: ConsumerEvent;
}

function logHookError(logger: Logger, plugin: KafkaKitPlugin, hook: string, error: unknown): void {
  logger.error("kafka-kit: plugin hook failed; ignoring it", { plugin: plugin.name, hook, error: String(error) });
}

/**
 * Call `onSend` on every plugin, in order, before a send. Returns the
 * function the caller must call with the send result; it calls the
 * plugins' result callbacks in reverse order, so the first plugin is the
 * outermost.
 */
export function emitSend(
  plugins: readonly KafkaKitPlugin[],
  event: SendEvent,
  logger: Logger
): (result: SendResult) => void {
  const callbacks: { plugin: KafkaKitPlugin; done: (result: SendResult) => void }[] = [];
  for (const plugin of plugins) {
    if (!plugin.onSend) continue;
    try {
      const done = plugin.onSend(event);
      if (done) callbacks.push({ plugin, done });
    } catch (err) {
      logHookError(logger, plugin, "onSend", err);
    }
  }
  return (result) => {
    for (const { plugin, done } of callbacks.reverse()) {
      try {
        done(result);
      } catch (err) {
        logHookError(logger, plugin, "onSend result", err);
      }
    }
  };
}

/** Call `hook` on every plugin that has it, in order. */
export function emitSafe<K extends keyof NotifyHooks>(
  plugins: readonly KafkaKitPlugin[],
  hook: K,
  event: NotifyHooks[K],
  logger: Logger
): void {
  for (const plugin of plugins) {
    // The cast pairs `hook` with its event type, which TypeScript can't correlate through the generic index.
    const fn = plugin[hook] as ((e: NotifyHooks[K]) => void) | undefined;
    if (!fn) continue;
    try {
      fn.call(plugin, event);
    } catch (err) {
      logHookError(logger, plugin, hook, err);
    }
  }
}

/**
 * Run `core` (one delivery) inside every plugin's `wrapDelivery`, with the
 * first plugin outermost. The result is always the core's result: a plugin
 * that throws, swallows the core error, calls `next()` twice or never calls
 * it cannot change whether the delivery succeeds. Misbehaving plugins are logged.
 */
export function composeDelivery(
  plugins: readonly KafkaKitPlugin[],
  event: DeliveryEvent,
  core: () => Promise<void>,
  logger: Logger
): Promise<void> {
  const run = plugins.reduceRight((inner, plugin) => wrapLayer(plugin, event, inner, logger), core);
  return run();
}

function wrapLayer(
  plugin: KafkaKitPlugin,
  event: DeliveryEvent,
  inner: () => Promise<void>,
  logger: Logger
): () => Promise<void> {
  const wrap = plugin.wrapDelivery;
  if (!wrap) return inner;
  return async () => {
    let run: Promise<void> | undefined;
    let innerFailure: { error: unknown } | undefined;
    const next = (): Promise<void> => {
      if (!run) {
        run = inner().catch((error: unknown) => {
          innerFailure = { error };
          throw error;
        });
        // A plugin may call next() without awaiting it. The failure still
        // reaches the caller through `run` below; this only keeps Node from
        // reporting it as an unhandled rejection in the meantime.
        void run.catch(() => undefined);
      }
      return run;
    };

    try {
      await wrap.call(plugin, event, next);
    } catch (err) {
      // Rethrowing the core error is the contract, not a plugin failure.
      if (innerFailure?.error !== err) logHookError(logger, plugin, "wrapDelivery", err);
    }
    if (!run) {
      logger.error("kafka-kit: plugin wrapDelivery did not call next(); running the delivery anyway", {
        plugin: plugin.name,
      });
      return next();
    }
    return run;
  };
}
