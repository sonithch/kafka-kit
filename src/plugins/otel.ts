/**
 * Entry point for `kafka-kit-js/otel`: OpenTelemetry tracing for kafka-kit
 * sends and deliveries. Needs the optional peer dependency `@opentelemetry/api`.
 */

import {
  context,
  propagation,
  ROOT_CONTEXT,
  SpanKind,
  SpanStatusCode,
  trace,
  type Attributes,
  type Span,
  type TracerProvider,
} from "@opentelemetry/api";
import { DEFAULT_OTEL_TRACER_NAME } from "../shared/defaults.js";
import type { DeliveryEvent, KafkaKitPlugin } from "./types.js";

/** Options of {@link otel}. */
export interface OtelOptions {
  /** Provider of the tracer. Default: the global provider (`trace.getTracerProvider()`). */
  tracerProvider?: TracerProvider | undefined;
  /** Name of the tracer (instrumentation scope). Default "kafka-kit-js". */
  tracerName?: string | undefined;
}

/**
 * OpenTelemetry tracing plugin for `KafkaServiceOptions.plugins`.
 * - Each delivery runs in a CONSUMER span `"<topic> process"`, a child of
 *   the `traceparent` in the message headers (the global propagator reads them).
 * - Each send gets a PRODUCER span `"<topic> publish"`, a child of the active
 *   span, and the propagator writes its context into every message's headers.
 *   A retry or DLQ forward runs inside the delivery, so the trace stays
 *   connected across `orders → orders.retry.1 → orders.dlq`.
 *
 * Register a context manager and a propagator first (the OpenTelemetry Node
 * SDK does both); without them, spans are not linked across messages.
 */
export function otel(options?: OtelOptions): KafkaKitPlugin {
  const provider = options?.tracerProvider ?? trace.getTracerProvider();
  const tracer = provider.getTracer(options?.tracerName ?? DEFAULT_OTEL_TRACER_NAME);
  /** Consumer spans still open, so onDeliveryResult can set the outcome. */
  const open = new Map<string, Span>();

  return {
    name: "otel",
    wrapDelivery: async (event, next) => {
      const parent = propagation.extract(ROOT_CONTEXT, event.headers);
      const attributes: Attributes = {
        "messaging.system": "kafka",
        "messaging.operation.type": "process",
        "messaging.destination.name": event.topic,
        "messaging.destination.partition.id": String(event.partition),
        "messaging.consumer.group.name": event.groupId,
        "messaging.kafka.offset": Number(event.offset),
        "kafka_kit.stage": event.stage,
      };
      const span = tracer.startSpan(`${event.topic} process`, { kind: SpanKind.CONSUMER, attributes }, parent);
      const key = deliveryKey(event);
      open.set(key, span);
      try {
        await context.with(trace.setSpan(parent, span), next);
      } catch (err) {
        markFailed(span, err);
        throw err;
      } finally {
        open.delete(key);
        span.end();
      }
    },
    onDeliveryResult: (result) => {
      open.get(deliveryKey(result))?.setAttribute("kafka_kit.outcome", result.outcome);
    },
    onSend: (event) => {
      const attributes: Attributes = {
        "messaging.system": "kafka",
        "messaging.operation.type": "send",
        "messaging.destination.name": event.topic,
        "messaging.batch.message_count": event.headers.length,
      };
      if (event.kind !== "publish") attributes["kafka_kit.forward"] = event.kind;
      const active = context.active();
      const span = tracer.startSpan(`${event.topic} publish`, { kind: SpanKind.PRODUCER, attributes }, active);
      const spanContext = trace.setSpan(active, span);
      // Overwrites a traceparent copied from the consumed message, so a forward is a child of this span.
      for (const headers of event.headers) propagation.inject(spanContext, headers);
      return (result) => {
        if (result.error !== undefined) markFailed(span, result.error);
        span.end();
      };
    },
  };
}

function deliveryKey(event: DeliveryEvent): string {
  return `${event.groupId}\u0000${event.topic}\u0000${event.partition}\u0000${event.offset}`;
}

function markFailed(span: Span, error: unknown): void {
  span.recordException(error instanceof Error ? error : String(error));
  span.setStatus({ code: SpanStatusCode.ERROR, message: String(error) });
}
