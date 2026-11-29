import type {
  ReadableSpan,
  SpanProcessor,
} from "@opentelemetry/sdk-trace-base";
import type { Attributes, AttributeValue, Tracer } from "@opentelemetry/api";
import { resourceFromAttributes } from "@opentelemetry/resources";
import { BasicTracerProvider as Provider } from "@opentelemetry/sdk-trace-base";
import type { BasicTracerProvider } from "@opentelemetry/sdk-trace-base";
import type { FilterStore } from "../client/filter-store";
import type { ProducerEvent } from "../generated";
import { applyFilter } from "../filter/apply-filter";
import { SpanExportQueue, type AsyncExportOptions } from "./async-exporter";
import type { SequenceAllocator, SequenceSlot } from "./sequence";
import {
  assertExportableProbeSpan,
  ProbeSpanExportError,
  producerEventFromProbeSpan,
  spanToEvent,
  type SpanContext,
} from "./span-to-event";
import { bearerHeaders } from "../otlp/bearer";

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
  /**
   * Export a span whose remote parent carries no `sentinel.parent.event.id`
   * (a caller that is not a Probe: a browser, curl, a harness driver) as a
   * causal ROOT. Default false: such a span is refused. When true, the
   * exported copy has no parent span id at all and no causal edge, so a
   * Binding that needs the edge stays Inconclusive. The span the host holds
   * is not modified. A local (non-remote) parent without an Event id is
   * still refused.
   */
  allowUnattributedRemoteParent?: boolean;
  /**
   * Called for every Event that did not reach Sentinel (validation, encode,
   * transport, HTTP refusal, queue overflow). Never called from inside host
   * code paths in a way that can throw: a throwing callback is swallowed.
   */
  onError?: (error: Error) => void;
  /** Bounded async exporter tuning: queue, retries, timeouts. */
  export?: AsyncExportOptions;
  /**
   * Rate-limited error log. Default `console.warn`; at most one line per
   * `logIntervalMs` (default 30000), with a count of suppressed errors.
   */
  logger?: (message: string) => void;
  logIntervalMs?: number;
}

export interface ProbeOtlpExport {
  /** Sentinel base URL, for example `http://127.0.0.1:8080`. */
  sentinelBaseUrl: string;
  /** Value of `x-sentinel-source-handle` on `POST /v1/traces`. */
  sourceHandle: string;
  /**
   * Client token sent as `Authorization: Bearer` when Sentinel requires API
   * authentication (`SENTINEL_API_TOKENS_FILE`, #457). Omit for a loopback
   * Sentinel without a token file. A blank token is refused at construction.
   */
  bearerToken?: string;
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
const MAX_REFUSALS = 100;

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
        {
          allowUnattributedRemoteParent:
            opts.allowUnattributedRemoteParent === true,
          onError: errorReporter(opts),
          ...(opts.export === undefined ? {} : { export: opts.export }),
        },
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

interface ProcessorOptions {
  allowUnattributedRemoteParent: boolean;
  onError: (error: Error) => void;
  export?: AsyncExportOptions;
}

class ProbeOtlpSpanProcessor implements SpanProcessor {
  private readonly queue: SpanExportQueue;
  private readonly stamped = new WeakMap<object, SequenceSlot>();

  constructor(
    otlp: ProbeOtlpExport,
    private readonly refusals: ProbeSpanExportError[],
    private readonly filterStore: FilterStore | undefined,
    private readonly sequence: SequenceAllocator | undefined,
    private readonly options: ProcessorOptions,
  ) {
    const sourceHandle = otlp.sourceHandle.trim();
    if (sourceHandle === "") {
      throw new ProbeSpanExportError(
        "x-sentinel-source-handle must not be blank",
      );
    }
    let bearer: Record<string, string>;
    try {
      bearer = bearerHeaders(otlp.bearerToken);
    } catch (error) {
      throw new ProbeSpanExportError(asError(error).message);
    }
    this.queue = new SpanExportQueue(
      tracesUrl(otlp.sentinelBaseUrl),
      { ...bearer, [SOURCE_HANDLE_HEADER]: sourceHandle },
      sequence,
      (error) => this.report(error),
      options.export,
    );
  }

  onStart(span: Parameters<SpanProcessor["onStart"]>[0]): void {
    try {
      if (
        this.sequence !== undefined &&
        (span.attributes[SEQUENCE_EPOCH_ATTRIBUTE] === undefined ||
          span.attributes[SEQUENCE_NUMBER_ATTRIBUTE] === undefined)
      ) {
        // C1 limit: a span the sampler drops never reaches this processor (OTel
        // creates a non-recording span and skips onStart), so its attempt is
        // invisible here. Probes must keep the sampler at always-on.
        // C1: the first call of the hook entry, before any slot exists, so an
        // attempt that fails below is still counted in a readable epoch.
        this.sequence.noteAttempt();
        const slot = this.sequence.allocate();
        span.setAttribute(SEQUENCE_EPOCH_ATTRIBUTE, Number(slot.epoch));
        span.setAttribute(SEQUENCE_NUMBER_ATTRIBUTE, Number(slot.number));
        this.stamped.set(span, slot);
      }
    } catch (error) {
      this.report(asError(error));
    }
  }

  /**
   * Never throws into host code. A span that cannot be exported marks its
   * slot FAILED, so `complete_through` never passes it, and the error goes
   * to `onError` and the rate-limited log.
   */
  onEnd(span: ReadableSpan): void {
    let slot: SequenceSlot | undefined;
    try {
      slot = this.sequence === undefined ? undefined : this.slotOf(span);
      const exported = this.withoutUnattributedRemoteParent(span);
      assertExportableProbeSpan(exported);
      const dropped = this.filterDropEpoch(exported);
      if (dropped !== undefined) {
        if (slot !== undefined) {
          this.sequence?.markFiltered(slot, dropped);
        }
        return;
      }
      this.queue.enqueue(exported, slot);
    } catch (error) {
      try {
        if (slot !== undefined) {
          this.sequence?.markFailed(slot);
        }
        const err = asError(error);
        if (err instanceof ProbeSpanExportError) {
          if (this.refusals.length >= MAX_REFUSALS) this.refusals.shift();
          this.refusals.push(err);
        }
        this.report(err);
      } catch {
        // Nothing may propagate out of the span-end path.
      }
    }
  }

  private report(error: Error): void {
    try {
      this.options.onError(error);
    } catch {
      // A throwing callback must not reach host code.
    }
  }

  /**
   * The span to export. With the option on, a span whose remote parent names
   * no Event is a copy with no parent span id: the periphery refuses a span
   * that names a parent span id without a parent Event id.
   */
  private withoutUnattributedRemoteParent(span: ReadableSpan): ReadableSpan {
    const parent = span.parentSpanContext;
    if (
      !this.options.allowUnattributedRemoteParent ||
      parent === undefined ||
      parent.isRemote !== true ||
      hasText(span.attributes[PARENT_EVENT_ID_ATTRIBUTE])
    ) {
      return span;
    }
    const copy: unknown = Object.create(span, {
      parentSpanContext: { value: undefined, enumerable: true },
    });
    return isReadableSpan(copy) ? copy : span;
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
    return this.queue.flush();
  }

  shutdown(): Promise<void> {
    return this.queue.shutdown();
  }
}

function isReadableSpan(value: unknown): value is ReadableSpan {
  return typeof value === "object" && value !== null && "attributes" in value;
}

const PARENT_EVENT_ID_ATTRIBUTE = "sentinel.parent.event.id";

function hasText(value: AttributeValue | undefined): boolean {
  return typeof value === "string" && value.trim() !== "";
}

function asError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}

/** `onError` plus a log line at most once per interval. */
function errorReporter(opts: EmissionOptions): (error: Error) => void {
  const log = opts.logger ?? ((message: string) => console.warn(message));
  const interval = opts.logIntervalMs ?? 30_000;
  let lastLogged = Number.NEGATIVE_INFINITY;
  let suppressed = 0;
  return (error) => {
    const now = Date.now();
    if (now - lastLogged >= interval) {
      const extra =
        suppressed > 0 ? ` (+${String(suppressed)} suppressed)` : "";
      suppressed = 0;
      lastLogged = now;
      try {
        log(`[sentinel-probe] ${error.message}${extra}`);
      } catch {
        // logging must not throw
      }
    } else {
      suppressed += 1;
    }
    opts.onError?.(error);
  };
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
