import type {
  ReadableSpan,
  SpanExporter,
  SpanProcessor,
} from "@opentelemetry/sdk-trace-base";
import type { Attributes, AttributeValue, Tracer } from "@opentelemetry/api";
import { resourceFromAttributes } from "@opentelemetry/resources";
import {
  BasicTracerProvider as Provider,
  SimpleSpanProcessor,
} from "@opentelemetry/sdk-trace-base";
import type { BasicTracerProvider } from "@opentelemetry/sdk-trace-base";
import { ExportResultCode, type ExportResult } from "@opentelemetry/core";
import { OTLPTraceExporter } from "@opentelemetry/exporter-trace-otlp-proto";
import {
  CompressionAlgorithm,
  OTLPExporterBase,
} from "@opentelemetry/otlp-exporter-base";
import {
  convertLegacyHttpOptions,
  createOtlpHttpExportDelegate,
} from "@opentelemetry/otlp-exporter-base/node-http";
import {
  ProtobufTraceSerializer,
  TraceExporterMetricsHelper,
} from "@opentelemetry/otlp-transformer";
import type { FilterStore } from "../client/filter-store";
import type { ProducerEvent } from "../generated";
import { applyFilter } from "../filter/apply-filter";
import { rejectedSpans } from "../otlp/partial-success";
import type { SequenceAllocator, SequenceSlot } from "./sequence";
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
  /**
   * Sequence allocator for this source (#461). With it, the OTLP exporter
   * stamps `sentinel.sequence.epoch` and `sentinel.sequence.number` on each
   * span when it starts, unless the span already carries both, and marks the
   * slot when the span ends: exported on HTTP 2xx with zero rejected spans;
   * failed on any other response, an undecodable body or a client-side
   * refusal; filtered when the Event Filter drops it. Pass the sequence
   * attributes at start or not at all: a slot stamped at start and then
   * overwritten is never marked, and holds its epoch open.
   */
  sequence?: SequenceAllocator;
  /**
   * OTel resource attributes: `service.name` for a company collector, and the
   * provenance keys the deployment documents (`sentinel.source.id`, tier,
   * tenant, data class). Provenance belongs here, never on a span.
   */
  resourceAttributes?: Attributes;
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
const SEQUENCE_EPOCH_ATTRIBUTE = "sentinel.sequence.epoch";
const SEQUENCE_NUMBER_ATTRIBUTE = "sentinel.sequence.number";
/** OTel's component type for the OTLP/HTTP span exporter. */
const OTLP_HTTP_SPAN_EXPORTER = "otlp_http_span_exporter";

export function createProbeTracer(opts: EmissionOptions): ProbeTracer {
  const refusals: ProbeSpanExportError[] = [];
  const spanProcessors = [...(opts.spanProcessors ?? [])];
  if (opts.otlp !== undefined) {
    spanProcessors.push(
      new ProbeOtlpSpanProcessor(
        opts.otlp,
        refusals,
        opts.filterStore,
        opts.sequence,
      ),
    );
  }
  const provider = new Provider({
    spanProcessors,
    ...(opts.resourceAttributes === undefined
      ? {}
      : { resource: resourceFromAttributes(opts.resourceAttributes) }),
  });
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
  private readonly stamped = new WeakMap<object, SequenceSlot>();

  constructor(
    otlp: ProbeOtlpExport,
    private readonly refusals: ProbeSpanExportError[],
    private readonly filterStore: FilterStore | undefined,
    private readonly sequence: SequenceAllocator | undefined,
  ) {
    const sourceHandle = otlp.sourceHandle.trim();
    if (sourceHandle === "") {
      throw new ProbeSpanExportError(
        "x-sentinel-source-handle must not be blank",
      );
    }
    const config = {
      url: tracesUrl(otlp.sentinelBaseUrl),
      headers: { [SOURCE_HANDLE_HEADER]: sourceHandle },
      compression: CompressionAlgorithm.NONE,
    };
    this.inner = new SimpleSpanProcessor(
      sequence === undefined
        ? new OTLPTraceExporter(config)
        : new SequenceMarkingExporter(config, sequence, (span) =>
            this.slotOf(span),
          ),
    );
  }

  onStart(
    span: Parameters<SpanProcessor["onStart"]>[0],
    parentContext: Parameters<SpanProcessor["onStart"]>[1],
  ): void {
    if (
      this.sequence !== undefined &&
      (span.attributes[SEQUENCE_EPOCH_ATTRIBUTE] === undefined ||
        span.attributes[SEQUENCE_NUMBER_ATTRIBUTE] === undefined)
    ) {
      const slot = this.sequence.allocate();
      span.setAttribute(SEQUENCE_EPOCH_ATTRIBUTE, Number(slot.epoch));
      span.setAttribute(SEQUENCE_NUMBER_ATTRIBUTE, Number(slot.number));
      this.stamped.set(span, slot);
    }
    this.inner.onStart(span, parentContext);
  }

  onEnd(span: ReadableSpan): void {
    const slot = this.sequence === undefined ? undefined : this.slotOf(span);
    try {
      assertExportableProbeSpan(span);
      const dropped = this.filterDropEpoch(span);
      if (dropped !== undefined) {
        if (slot !== undefined) {
          this.sequence?.markFiltered(slot, dropped);
        }
        return;
      }
    } catch (error) {
      if (slot !== undefined) {
        this.sequence?.markFailed(slot);
      }
      if (error instanceof ProbeSpanExportError) {
        this.refusals.push(error);
        throw error;
      }
      throw error;
    }
    this.inner.onEnd(span);
  }

  /**
   * Relevance projection (ADR-0006). The epoch of the Filter that dropped
   * the span, or undefined when it is exported. An empty store exports it.
   */
  private filterDropEpoch(span: ReadableSpan): bigint | undefined {
    const filter = this.filterStore?.get();
    if (filter === undefined) {
      return undefined;
    }
    return applyFilter(producerEventFromProbeSpan(span), filter) === null
      ? filter.epoch
      : undefined;
  }

  /** The slot the span carries, else the one stamped on it at start. */
  private slotOf(span: ReadableSpan): SequenceSlot | undefined {
    const epoch = safeUint(span.attributes[SEQUENCE_EPOCH_ATTRIBUTE]);
    const number = safeUint(span.attributes[SEQUENCE_NUMBER_ATTRIBUTE]);
    if (epoch !== undefined && number !== undefined) {
      return { epoch, number };
    }
    return this.stamped.get(span);
  }

  forceFlush(): Promise<void> {
    return this.inner.forceFlush();
  }

  shutdown(): Promise<void> {
    return this.inner.shutdown();
  }
}

/**
 * OTel's OTLP/HTTP protobuf trace exporter, assembled from the same parts
 * `OTLPTraceExporter` uses (transport, retry, partial-success warning), with a
 * serializer that also reads `rejected_spans` from each response (#461).
 *
 * OTel 0.221.0 calls `deserializeResponse` and then the export callback
 * synchronously in one promise handler, so the count recorded by the tap is
 * the one for the export whose callback reads it. A 2xx response that was
 * never deserialized (its body could not be read) leaves no count, and the
 * export is not counted as a success.
 */
class SequenceMarkingExporter implements SpanExporter {
  private readonly inner: OTLPExporterBase<ReadableSpan[]>;
  private tapped: bigint | "undecodable" | undefined;

  constructor(
    config: ConstructorParameters<typeof OTLPTraceExporter>[0] & object,
    private readonly sequence: SequenceAllocator,
    private readonly slotOf: (span: ReadableSpan) => SequenceSlot | undefined,
  ) {
    const serializer: typeof ProtobufTraceSerializer = {
      serializeRequest: (spans) =>
        ProtobufTraceSerializer.serializeRequest(spans),
      deserializeResponse: (data) => {
        try {
          this.tapped = rejectedSpans(data);
        } catch {
          this.tapped = "undecodable";
        }
        return ProtobufTraceSerializer.deserializeResponse(data);
      },
    };
    this.inner = new OTLPExporterBase(
      createOtlpHttpExportDelegate(
        convertLegacyHttpOptions(config, "TRACES", "v1/traces", {
          "Content-Type": "application/x-protobuf",
        }),
        serializer,
        OTLP_HTTP_SPAN_EXPORTER,
        TraceExporterMetricsHelper,
        undefined,
      ),
    );
  }

  export(
    spans: ReadableSpan[],
    resultCallback: (result: ExportResult) => void,
  ): void {
    this.tapped = undefined;
    this.inner.export(spans, (result) => {
      const rejected = this.tapped;
      this.tapped = undefined;
      const exported =
        result.code === ExportResultCode.SUCCESS && rejected === 0n;
      for (const span of spans) {
        const slot = this.slotOf(span);
        if (slot === undefined) continue;
        if (exported) this.sequence.markExported(slot);
        else this.sequence.markFailed(slot);
      }
      resultCallback(result);
    });
  }

  forceFlush(): Promise<void> {
    return this.inner.forceFlush();
  }

  shutdown(): Promise<void> {
    return this.inner.shutdown();
  }
}

function safeUint(value: AttributeValue | undefined): bigint | undefined {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0
    ? BigInt(value)
    : undefined;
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
