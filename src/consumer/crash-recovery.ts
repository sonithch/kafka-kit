import type { Consumer as KafkaJSConsumer } from "kafkajs";
import type { Logger } from "../shared/logger.js";
import { withJitter } from "../shared/backoff.js";
import { CRASH_RESTART_BASE_MS, CRASH_RESTART_MAX_MS } from "../shared/defaults.js";

/** A lifecycle change seen by {@link CrashRecovery}; `restarts` is the count after the change. */
export type RecoveryEvent = "joined" | "crashed" | "restarting";

/**
 * kafkajs only restarts a crashed consumer for retriable errors; others
 * (e.g. group coordinator not found while a broker starts) leave it dead
 * for good. This restarts those via `restart`, with capped, jittered backoff
 * that resets once the consumer rejoins its group.
 */
export class CrashRecovery {
  private count = 0;
  private timer: NodeJS.Timeout | undefined;
  private stopped = false;
  /** Remove the GROUP_JOIN and CRASH listeners; called by {@link stop}. */
  private readonly removeListeners: (() => void)[];

  /**
   * @param onEvent Called on each group join, crash (also ones kafkajs
   *   restarts itself) and scheduled restart, until {@link stop}. Default: none.
   */
  constructor(
    raw: KafkaJSConsumer,
    private readonly topic: string,
    private readonly restart: () => Promise<void>,
    private readonly logger: Logger,
    private readonly onEvent: (type: RecoveryEvent, restarts: number) => void = () => undefined
  ) {
    this.removeListeners = [
      // stop() removes both listeners, so neither runs after it.
      raw.on(raw.events.GROUP_JOIN, () => {
        this.count = 0;
        this.onEvent("joined", 0);
      }),
      raw.on(raw.events.CRASH, ({ payload }) => {
        this.onEvent("crashed", this.count);
        if (!payload.restart) this.schedule(payload.error);
      }),
    ];
  }

  /** Consecutive restarts since the group was last joined. */
  get restarts(): number {
    return this.count;
  }

  private schedule(error: unknown): void {
    if (this.stopped) return;

    const delayMs = withJitter(Math.min(CRASH_RESTART_BASE_MS * 2 ** this.count, CRASH_RESTART_MAX_MS));
    this.count++;
    this.logger.error("Kafka consumer crashed; restarting", {
      topic: this.topic,
      restart: this.count,
      delayMs: Math.round(delayMs),
      error: String(error),
    });
    this.onEvent("restarting", this.count);

    if (this.timer) clearTimeout(this.timer);
    this.timer = setTimeout(() => {
      this.timer = undefined;
      if (this.stopped) return;
      // A crash after restart() emits CRASH again; a failure inside it lands here.
      this.restart().catch((err: unknown) => {
        this.schedule(err);
      });
    }, delayMs);
  }

  /** Cancel any pending restart and remove the kafkajs listeners, so later crashes and joins are ignored. */
  stop(): void {
    this.stopped = true;
    if (this.timer) clearTimeout(this.timer);
    for (const remove of this.removeListeners) remove();
    this.removeListeners.length = 0;
  }
}
