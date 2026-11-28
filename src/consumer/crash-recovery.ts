import type { Consumer as KafkaJSConsumer } from "kafkajs";
import type { Logger } from "../shared/logger.js";
import { withJitter } from "../shared/backoff.js";
import { CRASH_RESTART_BASE_MS, CRASH_RESTART_MAX_MS } from "../shared/defaults.js";

/**
 * kafkajs only restarts a crashed consumer for retriable errors; others
 * (e.g. group coordinator not found while a broker starts) leave it dead
 * for good. This restarts those via `restart`, with capped, jittered backoff
 * that resets once the consumer rejoins its group.
 */
export class CrashRecovery {
  /** Consecutive restarts since the group was last joined. */
  private restarts = 0;
  private timer: NodeJS.Timeout | undefined;
  private stopped = false;

  constructor(
    raw: KafkaJSConsumer,
    private readonly topic: string,
    private readonly restart: () => Promise<void>,
    private readonly logger: Logger
  ) {
    raw.on(raw.events.GROUP_JOIN, () => {
      this.restarts = 0;
    });
    raw.on(raw.events.CRASH, ({ payload }) => {
      if (!payload.restart) this.schedule(payload.error);
    });
  }

  private schedule(error: unknown): void {
    if (this.stopped) return;

    const delayMs = withJitter(Math.min(CRASH_RESTART_BASE_MS * 2 ** this.restarts, CRASH_RESTART_MAX_MS));
    this.restarts++;
    this.logger.error("Kafka consumer crashed; restarting", {
      topic: this.topic,
      restart: this.restarts,
      delayMs: Math.round(delayMs),
      error: String(error),
    });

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

  /** Cancel any pending restart and ignore later crashes. */
  stop(): void {
    this.stopped = true;
    if (this.timer) clearTimeout(this.timer);
  }
}
