import { randomUUID } from "node:crypto";
import type {
  Attributes,
  Context,
  Span,
  SpanKind,
  TimeInput,
} from "@opentelemetry/api";
import type { SpanProcessor } from "@opentelemetry/sdk-trace-base";
import { createFilterStore, type FilterStore } from "./client/filter-store";
import type { AsyncExportOptions } from "./emission/async-exporter";
import { saveSealedEpoch, takeSealedEpoch } from "./emission/epoch-state";
import { createProbeTracer, type ProbeTracer } from "./emission/otel-bridge";
import {
  createSequenceAllocator,
  type SequenceAllocator,
  type UnixClock,
} from "./emission/sequence";
import { probeSpanAttributes } from "./emission/span-to-event";
import { Sensitivity } from "./generated";
import {
  createCompletenessExporter,
  type CompletenessExporter,
} from "./otlp/completeness-exporter";
import {
  createCompletenessHeartbeat,
  type CompletenessHeartbeat,
  type CompletenessHeartbeatError,
} from "./otlp/completeness";
import {
  startVerdictLogReceiver,
  type VerdictLogReceiver,
  type VerdictLogReceiverOptions,
} from "./otlp/log-receiver";

export interface SentinelProbeOptions {
  /**
   * Sentinel base URL, for example `http://sentinel-live:8080`. Omit it to
   * switch the Sentinel export off (tests, `export.otlp: false`): Events still
   * reach `spanProcessors`, but nothing is sent, allocated or declared.
   */
  sentinelBaseUrl?: string;
  /**
   * Client credential this Probe presents as `Authorization: Bearer` on the
   * Event export and the completeness heartbeat, when Sentinel requires API
   * authentication (`SENTINEL_API_TOKENS_FILE`, #457). A blank or
   * non-`b64token` value is refused at construction. An injected
   * `completenessExporter` carries its own credential.
   */
  bearerToken?: string;
  /** The `x-sentinel-source-handle` of this source: one handle per service. */
  sourceHandle: string;
  /** `sentinel.schema.version` stamped on every Event. */
  schemaVersion: string;
  /** Defaults to the handle. */
  tracerName?: string;
  /** Claimed sensitivity of every Event. Defaults to INTERNAL. */
  sensitivity?: Sensitivity;
  /** Heartbeat interval in ms (1 000 - 59 999, 0 for none). Default 15 000. */
  heartbeatIntervalMs?: number;
  /** OTel resource attributes (service.name, provenance). */
  resourceAttributes?: Attributes;
  /** Extra processors, for example a dual export to a company collector. They run first. */
  spanProcessors?: SpanProcessor[];
  /**
   * Start the Probe log receiver, which replaces the Event Filter this probe
   * applies. It binds 127.0.0.1 unless `{ host, port }` says otherwise: a
   * containerised Probe sets `host: "0.0.0.0"`.
   */
  receiver?: boolean | VerdictLogReceiverOptions;
  /** Export a span with an unattributed remote parent as a causal root (default false). See `EmissionOptions`. */
  allowUnattributedRemoteParent?: boolean;
  /** Called for every Event that did not reach Sentinel. Never throws into the host. */
  onError?: (error: Error) => void;
  /**
   * Bounded async exporter: queue size (overflow drops the newest Event and
   * marks its slot FAILED), batch size, retry attempts and backoff
   * (the Probe SDK retry policy: transport errors and HTTP 408, 425, 429,
   * 500, 502, 503, 504; 5 attempts, 100 ms base, 5 s cap by default; see
   * `sdk/README.md`), timeouts.
   */
  export?: AsyncExportOptions;
  /** Rate-limited error log; default `console.warn`. */
  logger?: (message: string) => void;
  /** The last epoch of the previous run, if the host persisted it. */
  previousEpoch?: bigint;
  /**
   * A file this Probe keeps its sealed epoch in across restarts. `shutdown()` writes it
   * once Sentinel has accepted the close; the next start consumes it and declares the epoch
   * as its predecessor, so a restart needs no `rearm-activation`. A crash leaves no file.
   * One file per source and process, on storage that outlives the process. Delete it if
   * Sentinel's store is reset. `previousEpoch` takes precedence.
   */
  epochStateFile?: string;
  clock?: UnixClock;
  /** Heartbeat completeness exporter, injected for tests. */
  completenessExporter?: CompletenessExporter;
  /** A completeness signal Sentinel refused, or a regressed Filter epoch. */
  onHeartbeatError?: (error: CompletenessHeartbeatError) => void;
}

export interface StartEventOptions {
  attributes?: Attributes;
  /** The `sentinel.event.id` of the causal parent. */
  parentEventId?: string;
  /** Parent OTel context, for trace correlation. */
  context?: Context;
  startTime?: TimeInput;
  /** OTel span kind. Defaults to INTERNAL. */
  kind?: SpanKind;
}

export interface SentinelEvent {
  span: Span;
  /** The `sentinel.event.id`, to pass as `parentEventId` of a consequence. */
  eventId: string;
}

/**
 * One Probe for one source: the tracer, the sequence allocator, the
 * completeness heartbeat and the Event Filter store wired together (#461).
 * `startEvent` stamps every #398 attribute except the sequence pair, which
 * the allocator stamps and later marks exported, failed or filtered.
 */
export interface SentinelProbe {
  readonly tracer: ProbeTracer;
  readonly sequence: SequenceAllocator;
  /** Undefined when `sentinelBaseUrl` is omitted. */
  readonly heartbeat: CompletenessHeartbeat | undefined;
  readonly filterStore: FilterStore;
  /** Present when the receiver option was set. */
  readonly receiver: VerdictLogReceiver | undefined;
  /** Open an Event. End the span to export it. */
  startEvent(kind: string, options?: StartEventOptions): SentinelEvent;
  flush(): Promise<void>;
  /** Final heartbeat after in-flight exports settle, then stop everything. */
  shutdown(): Promise<void>;
}

export async function createSentinelProbe(
  options: SentinelProbeOptions,
): Promise<SentinelProbe> {
  const logger = options.logger ?? ((message: string) => console.warn(message));
  // Without an export nothing is declared, so there is nothing to carry over.
  const stateFile =
    options.sentinelBaseUrl === undefined ? undefined : options.epochStateFile;
  const carried =
    stateFile === undefined ? undefined : takeSealedEpoch(stateFile, logger);
  const previousEpoch = options.previousEpoch ?? carried;
  const sequence = createSequenceAllocator({
    ...(options.clock === undefined ? {} : { clock: options.clock }),
    ...(previousEpoch === undefined ? {} : { previousEpoch }),
  });
  const receiver =
    options.receiver === undefined || options.receiver === false
      ? undefined
      : await startVerdictLogReceiver(
          options.receiver === true ? {} : options.receiver,
        );
  const filterStore = receiver?.filterStore() ?? createFilterStore();
  const baseUrl = options.sentinelBaseUrl;
  const tracer = createProbeTracer({
    tracerName: options.tracerName ?? options.sourceHandle,
    ...(baseUrl === undefined
      ? {}
      : {
          otlp: {
            sentinelBaseUrl: baseUrl,
            sourceHandle: options.sourceHandle,
            ...(options.bearerToken === undefined
              ? {}
              : { bearerToken: options.bearerToken }),
          },
        }),
    filterStore,
    sequence,
    ...(options.allowUnattributedRemoteParent === undefined
      ? {}
      : {
          allowUnattributedRemoteParent: options.allowUnattributedRemoteParent,
        }),
    ...(options.onError === undefined ? {} : { onError: options.onError }),
    ...(options.export === undefined ? {} : { export: options.export }),
    ...(options.logger === undefined ? {} : { logger: options.logger }),
    ...(options.resourceAttributes === undefined
      ? {}
      : { resourceAttributes: options.resourceAttributes }),
    ...(options.spanProcessors === undefined
      ? {}
      : { spanProcessors: options.spanProcessors }),
  });
  const heartbeat =
    baseUrl === undefined
      ? undefined
      : createCompletenessHeartbeat({
          source: sequence,
          exporter:
            options.completenessExporter ??
            createCompletenessExporter({
              sentinelBaseUrl: baseUrl,
              sourceHandle: options.sourceHandle,
              ...(options.bearerToken === undefined
                ? {}
                : { bearerToken: options.bearerToken }),
            }),
          filterStore,
          ...(options.clock === undefined ? {} : { clock: options.clock }),
          ...(options.heartbeatIntervalMs === undefined
            ? {}
            : { intervalMs: options.heartbeatIntervalMs }),
          ...(options.onHeartbeatError === undefined
            ? {}
            : { onError: options.onHeartbeatError }),
        });
  heartbeat?.start();
  const sensitivity = options.sensitivity ?? Sensitivity.INTERNAL;

  let closing: Promise<void> | undefined;
  return {
    tracer,
    sequence,
    heartbeat,
    filterStore,
    receiver,
    startEvent(kind, startOptions = {}): SentinelEvent {
      const eventId = randomUUID();
      const stamped = probeSpanAttributes({
        eventId,
        sequenceEpoch: 0n,
        sequenceNumber: 0n,
        schemaVersion: options.schemaVersion,
        acknowledgedFilterEpoch: filterStore.getEpoch() ?? 0n,
        claimedSensitivity: sensitivity,
        ...(startOptions.parentEventId === undefined
          ? {}
          : { parentEventId: startOptions.parentEventId }),
      });
      // The allocator owns the sequence pair; stamping it here would bypass it.
      delete stamped["sentinel.sequence.epoch"];
      delete stamped["sentinel.sequence.number"];
      const span = tracer.tracer.startSpan(
        kind,
        {
          attributes: { ...startOptions.attributes, ...stamped },
          ...(startOptions.kind === undefined
            ? {}
            : { kind: startOptions.kind }),
          ...(startOptions.startTime === undefined
            ? {}
            : { startTime: startOptions.startTime }),
        },
        startOptions.context,
      );
      return { span, eventId };
    },
    flush: () => tracer.flush(),
    shutdown(): Promise<void> {
      closing ??= (async () => {
        await tracer.flush().catch(() => undefined);
        const closed = await heartbeat?.shutdown().catch(() => undefined);
        await tracer.shutdown().catch(() => undefined);
        if (stateFile !== undefined && closed !== undefined) {
          // Read after the tracer stopped: a late Event would have opened a new epoch.
          const last = sequence.declaration();
          const sealed =
            last.sealedAt !== undefined &&
            last.completeThrough === last.lastEmitted &&
            last.attempted === last.lastEmitted;
          const accepted =
            closed.every((report) => report.accepted) &&
            closed.some(
              (report) =>
                report.sequenceEpoch === last.epoch &&
                report.completeThrough === last.lastEmitted,
            );
          if (sealed && accepted) {
            saveSealedEpoch(stateFile, last.epoch, logger);
          }
        }
        await receiver?.close().catch(() => undefined);
      })();
      return closing;
    },
  };
}
