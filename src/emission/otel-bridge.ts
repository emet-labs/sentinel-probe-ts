import type {
  BasicTracerProvider,
  ReadableSpan,
} from "@opentelemetry/sdk-trace-base";
import type { Tracer } from "@opentelemetry/api";
import { BasicTracerProvider as Provider } from "@opentelemetry/sdk-trace-base";
import type { ProducerEvent } from "../generated";
import { spanToEvent, type SpanContext } from "./span-to-event";

export interface EmissionOptions {
  tracerName: string;
}

export interface ProbeTracer {
  tracer: Tracer;
  provider: BasicTracerProvider;
  toEvent(
    ctx: Omit<SpanContext, "span"> & { span: ReadableSpan },
  ): ProducerEvent;
}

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

export type { ReadableSpan, ProducerEvent };
