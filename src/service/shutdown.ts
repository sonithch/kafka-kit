import type { Logger } from "../shared/logger.js";
import type { ShutdownOptions } from "./types.js";
import { DEFAULT_SHUTDOWN_TIMEOUT_MS } from "../shared/defaults.js";

/**
 * Run `disconnect` on SIGTERM/SIGINT (e.g. a Kubernetes pod stop), then
 * exit. A second signal, or `timeoutMs` passing, exits immediately.
 */
export function shutdownOnSignals(
  disconnect: () => Promise<void>,
  logger: Logger,
  options: ShutdownOptions = {}
): () => void {
  const signals = options.signals ?? ["SIGTERM", "SIGINT"];
  const timeoutMs = options.timeoutMs ?? DEFAULT_SHUTDOWN_TIMEOUT_MS;
  const exit = options.exit ?? true;
  let shuttingDown = false;

  const onSignal = async (signal: NodeJS.Signals) => {
    if (shuttingDown) {
      if (exit) process.exit(1);
      return;
    }
    shuttingDown = true;
    logger.info("Shutdown signal received, disconnecting Kafka", { signal });

    let timer: NodeJS.Timeout | undefined;
    const outcome = await Promise.race([
      disconnect().then(
        () => "ok" as const,
        (err: unknown) => {
          logger.error("Kafka shutdown failed", { error: String(err) });
          return "failed" as const;
        }
      ),
      new Promise<"timeout">((resolve) => {
        timer = setTimeout(() => {
          resolve("timeout");
        }, timeoutMs);
      }),
    ]);
    clearTimeout(timer);
    if (outcome === "timeout") logger.warn("Kafka shutdown timed out", { timeoutMs });
    if (exit) process.exit(outcome === "ok" ? 0 : 1);
  };

  // onSignal never rejects: disconnect() failures are caught and logged above.
  const listener = (signal: NodeJS.Signals): void => {
    void onSignal(signal);
  };
  for (const signal of signals) process.on(signal, listener);
  return () => {
    for (const signal of signals) process.off(signal, listener);
  };
}
