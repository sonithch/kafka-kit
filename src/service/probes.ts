import type { IncomingMessage, ServerResponse } from "node:http";
import type { ClusterHealth } from "../admin/types.js";
import type { ConsumerStageStatus } from "../consumer/consumer.js";
import { HTTP_STATUS_OK, HTTP_STATUS_SERVICE_UNAVAILABLE, PROBE_MAX_CONSECUTIVE_RESTARTS } from "../shared/defaults.js";
import type { ProbeOptions, ProbeResult, Probes } from "./types.js";

/** What {@link createProbes} reads on every check. */
export interface ProbeSources {
  /** Status of every registered consumer stage. */
  stages: () => ConsumerStageStatus[];
  /** Cluster health; expected never to throw (a throw counts as unhealthy). */
  health: () => Promise<ClusterHealth>;
}

/**
 * Build the checks behind KafkaService.probes(). Both read the current
 * state on each call; nothing is cached and no timer is started.
 *
 * @throws {Error} If `maxConsecutiveRestarts` is not a positive integer.
 */
export function createProbes(sources: ProbeSources, options?: ProbeOptions): Probes {
  const maxRestarts = options?.maxConsecutiveRestarts ?? PROBE_MAX_CONSECUTIVE_RESTARTS;
  if (!Number.isInteger(maxRestarts) || maxRestarts < 1) {
    throw new Error(`kafka-kit: probes() maxConsecutiveRestarts must be a positive integer, got ${maxRestarts}`);
  }

  const snapshot = () => {
    const stages = sources.stages();
    const consumers = stages.map(({ groupId, topic, stage, state }) => ({ groupId, topic, stage, state }));
    return { stages, consumers };
  };

  const readiness = async (): Promise<ProbeResult> => {
    const { stages, consumers } = snapshot();
    const joined = stages.every((s) => s.state === "joined");
    const healthy = joined && (await sources.health()).isHealthy;
    return { ok: healthy, consumers };
  };

  const liveness = (): ProbeResult => {
    const { stages, consumers } = snapshot();
    // restarts resets on every join, so this only counts crashes without a rejoin.
    return { ok: stages.every((s) => s.restarts < maxRestarts), consumers };
  };

  const handler =
    (kind: "readiness" | "liveness") =>
    (_req: IncomingMessage, res: ServerResponse): void => {
      const send = (result: ProbeResult) => {
        res.writeHead(result.ok ? HTTP_STATUS_OK : HTTP_STATUS_SERVICE_UNAVAILABLE, {
          "content-type": "application/json",
        });
        res.end(JSON.stringify(result));
      };
      if (kind === "liveness") {
        send(liveness());
        return;
      }
      readiness().then(send, () => {
        send({ ok: false, consumers: snapshot().consumers });
      });
    };

  return { readiness, liveness, handler };
}
