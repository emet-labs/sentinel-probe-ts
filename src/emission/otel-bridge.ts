import type {
  ReadableSpan,
  SpanProcessor,
} from "@opentelemetry/sdk-trace-base";
import type { Tracer } from "@opentelemetry/api";
import {
  BasicTracerProvider as Provider,
  SimpleSpanProcessor,
} from "@opentelemetry/sdk-trace-base";
import type { BasicTracerProvider } from "@opentelemetry/sdk-trace-base";
import { OTLPTraceExporter } from "@opentelemetry/exporter-trace-otlp-proto";
import { CompressionAlgorithm } from "@opentelemetry/otlp-exporter-base";
import type { FilterStore } from "../client/filter-store";
import type { ProducerEvent } from "../generated";
import { applyFilter } from "../filter/apply-filter";
import {
  assertExportableProbeSpan,
  ProbeSpanExportError,
  producerEventFromProbeSpan,
  spanToEvent,
  type SpanContext,
} from "./span-to-event";

export interface EmissionOptions {
  tracerName: string;
  /**
   * OTLP/HTTP protobuf export to Sentinel. There is no default URL: omit
   * `otlp` and this tracer does not export.
   *
   * ADR-0002 said OpenTelemetry cannot talk back to the process that emitted
   * a span. Issue #398 excepts that limit for the Probe wire only, so this
   * reference client exports ended spans to Sentinel and receives Verdicts
   * as OTLP logs. It does not call SentinelDecisionService/Decide.
   */
  otlp?: ProbeOtlpExport;
  /** Caller's processors. They run before the OTLP exporter. */
  spanProcessors?: SpanProcessor[];
  /**
   * Event Filter the OTLP log receiver replaces. When the store holds a
   * filter, `applyFilter` runs before the next export. A dropped Event is
   * not exported. An empty store exports the span.
   */
  filterStore?: FilterStore;
}

export interface ProbeOtlpExport {
  /** Sentinel base URL, for example `http://127.0.0.1:8080`. */
  sentinelBaseUrl: string;
  /** Value of `x-sentinel-source-handle` on `POST /v1/traces`. */
  sourceHandle: string;
}

export interface ProbeTracer {
  tracer: Tracer;
  provider: BasicTracerProvider;
  /** Refusals from the OTLP exporter. A refused span is not POSTed. */
  exportRefusals(): readonly ProbeSpanExportError[];
  flush(): Promise<void>;
  shutdown(): Promise<void>;
  toEvent(
    ctx: Omit<SpanContext, "span"> & { span: ReadableSpan },
  ): ProducerEvent;
}

const SOURCE_HANDLE_HEADER = "x-sentinel-source-handle";

export function createProbeTracer(opts: EmissionOptions): ProbeTracer {
  const refusals: ProbeSpanExportError[] = [];
  const spanProcessors = [...(opts.spanProcessors ?? [])];
  if (opts.otlp !== undefined) {
    spanProcessors.push(
      new ProbeOtlpSpanProcessor(opts.otlp, refusals, opts.filterStore),
    );
  }
  const provider = new Provider({ spanProcessors });
  const tracer = provider.getTracer(opts.tracerName);

  return {
    tracer,
    provider,
    exportRefusals() {
      return [...refusals];
    },
    flush() {
      return provider.forceFlush();
    },
    shutdown() {
      return provider.shutdown();
    },
    toEvent(ctx) {
      return spanToEvent(ctx);
    },
  };
}

class ProbeOtlpSpanProcessor implements SpanProcessor {
  private readonly inner: SimpleSpanProcessor;

  constructor(
    otlp: ProbeOtlpExport,
    private readonly refusals: ProbeSpanExportError[],
    private readonly filterStore: FilterStore | undefined,
  ) {
    const sourceHandle = otlp.sourceHandle.trim();
    if (sourceHandle === "") {
      throw new ProbeSpanExportError(
        "x-sentinel-source-handle must not be blank",
      );
    }
    this.inner = new SimpleSpanProcessor(
      new OTLPTraceExporter({
        url: tracesUrl(otlp.sentinelBaseUrl),
        headers: { [SOURCE_HANDLE_HEADER]: sourceHandle },
        compression: CompressionAlgorithm.NONE,
      }),
    );
  }

  onStart(
    span: Parameters<SpanProcessor["onStart"]>[0],
    parentContext: Parameters<SpanProcessor["onStart"]>[1],
  ): void {
    this.inner.onStart(span, parentContext);
  }

  onEnd(span: ReadableSpan): void {
    try {
      assertExportableProbeSpan(span);
      if (this.droppedByFilter(span)) {
        return;
      }
    } catch (error) {
      if (error instanceof ProbeSpanExportError) {
        this.refusals.push(error);
        throw error;
      }
      throw error;
    }
    this.inner.onEnd(span);
  }

  /** Relevance projection (ADR-0006). An empty store exports the span. */
  private droppedByFilter(span: ReadableSpan): boolean {
    const filter = this.filterStore?.get();
    if (filter === undefined) {
      return false;
    }
    return applyFilter(producerEventFromProbeSpan(span), filter) === null;
  }

  forceFlush(): Promise<void> {
    return this.inner.forceFlush();
  }

  shutdown(): Promise<void> {
    return this.inner.shutdown();
  }
}

function tracesUrl(base: string): string {
  let parsed: URL;
  try {
    parsed = new URL(base);
  } catch {
    throw new ProbeSpanExportError(`Sentinel base URL is not a URL: ${base}`);
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    throw new ProbeSpanExportError("Sentinel base URL must be http or https");
  }
  const prefix = parsed.pathname.replace(/\/$/, "");
  parsed.pathname = `${prefix}/v1/traces`;
  parsed.search = "";
  parsed.hash = "";
  return parsed.href;
}

export type { ReadableSpan, ProducerEvent };
