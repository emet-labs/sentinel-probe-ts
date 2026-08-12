import type {
  BasicTracerProvider,
  Tracer,
  ReadableSpan,
} from "@opentelemetry/sdk-trace-base";
import { BasicTracerProvider as Provider } from "@opentelemetry/sdk-trace-base";
import type { ProducerEvent } from "../generated";
import { spanToEvent, type SpanContext } from "./span-to-event";

export interface EmissionOptions {
  tracerName: string; // e.g. "sentinel.probe"
  // span processor that the host wires to an OTLP exporter (out of SDK scope) or to an
  // in-process consumer that calls spanToEvent + applyFilter + ship/decide.
}

export interface ProbeTracer {
  tracer: Tracer;
  provider: BasicTracerProvider;
  /** Convert an ended span into a ProducerEvent. */
  toEvent(
    ctx: Omit<SpanContext, "span"> & { span: ReadableSpan },
  ): ProducerEvent;
}

/**
 * Create a Probe tracer that wraps @opentelemetry/sdk-trace-base.
 * The SDK does NOT own the OTLP exporter. ADR-0002: OTel is an adapter, not the substrate.
 * The Probe produces OTel spans; normalization to ProducerEvent is via spanToEvent;
 * actual OTLP export to Sentinel is the host's concern (or a future Adapter).
 */
export function createProbeTracer(opts: EmissionOptions): ProbeTracer {
  const provider = new Provider();
  const tracer = provider.getTracer(opts.tracerName);

  return {
    tracer,
    provider,
    toEvent(ctx) {
      return spanToEvent(ctx);
    },
  };
}

// Re-export for convenience
export { trace };
export type { ReadableSpan, ProducerEvent };
