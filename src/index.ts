// @sentinel/probe-sdk — public entry point.
//
// The TypeScript Probe SDK reference implementation. Implements against the locked proto
// contract (#27, closed). The SDK:
//   - connects to Sentinel and holds the versioned Event Filter for its source
//   - wraps the OTel JS SDK to produce spans the OTLP Adapter normalizes
//   - applies attribute-level Filter projection before shipping (relevance, never sampling)
//   - enforces ASK_AND_BLOCK specs via the decision endpoint (ADR-0023 bounded fragment)
//   - reads source-tier from deployment config (ADR-0022, never hard-coded)
//
// The reference live path is OTLP/HTTP protobuf (#398). Ended spans are exported to
// Sentinel. Verdicts, DecideResponses, and Event Filters return as OTLP logs to
// the Probe log receiver. A received Event Filter replaces the filter store, and
// the next export applies it. ADR-0002's limit on OpenTelemetry talking back is
// excepted for this Probe wire only. `createSentinelTransport` remains compiled
// for the Connect client. The enforcement gate does not call
// SentinelDecisionService/Decide: it reads a DecideResponse from the OTLP log
// receiver.

// Client
export {
  ProbeClient,
  type ProbeClientConfig,
  type DecisionSource,
} from "./client/probe-client";
export { createFilterStore, type FilterStore } from "./client/filter-store";
export {
  createSentinelTransport,
  type TransportOptions,
} from "./client/transport";

// Filter
export { applyFilter } from "./filter/apply-filter";

// Emission
export {
  spanToEvent,
  probeSpanAttributes,
  assertExportableProbeSpan,
  producerEventFromProbeSpan,
  ProbeSpanExportError,
  SpanIdPredecessorError,
  type SpanContext,
  type ProbeSpanFields,
} from "./emission/span-to-event";
export {
  createProbeTracer,
  type EmissionOptions,
  type ProbeOtlpExport,
  type ProbeTracer,
} from "./emission/otel-bridge";

export {
  ProbeDeliveryError,
  type AsyncExportOptions,
  type ProbeDeliveryErrorKind,
} from "./emission/async-exporter";
export {
  extractParentEventId,
  injectParentEventId,
  PARENT_EVENT_ID_HEADER,
  type PropagationCarrier,
} from "./propagation";

// OTLP log receiver (Verdicts, DecideResponses, and Event Filters back to this process)
export {
  startVerdictLogReceiver,
  VERDICT_PAYLOAD_TYPE,
  type VerdictLogReceiver,
  type VerdictLogReceiverOptions,
  type DecisionTimer,
} from "./otlp/log-receiver";

// Enforcement
export {
  enforcementGate,
  type GateOutcome,
  type EnforcementGateDeps,
  type EnforcementGateOptions,
} from "./enforcement/enforcement-gate";
export { remainingTransportBudgetNs } from "./enforcement/monotonic-budget";

// Sequence numbers and completeness (#461)
export {
  createSequenceAllocator,
  SequenceError,
  SEQUENCE_MAX,
  type SequenceAllocator,
  type SequenceAllocatorOptions,
  type SequenceDeclaration,
  type SequenceErrorCode,
  type SequenceSlot,
  type EpochDeclaration,
  type FilteredRange,
  type UnixClock,
} from "./emission/sequence";
export {
  buildCompletenessSignal,
  createCompletenessHeartbeat,
  CompletenessHeartbeatError,
  DEFAULT_HEARTBEAT_INTERVAL_MS,
  type CompletenessHeartbeat,
  type CompletenessHeartbeatErrorCode,
  type CompletenessHeartbeatOptions,
  type CompletenessReport,
  type CompletenessSignalFields,
  type DeclarationSource,
  type HeartbeatTimers,
  type SourceActivity,
} from "./otlp/completeness";
export {
  createCompletenessExporter,
  type CompletenessExporter,
  type CompletenessExporterOptions,
  type CompletenessExportOutcome,
} from "./otlp/completeness-exporter";
export { rejectedSpans } from "./otlp/partial-success";

// One Probe per source: tracer, allocator, heartbeat and Filter store wired together
export {
  createSentinelProbe,
  type SentinelEvent,
  type SentinelProbe,
  type SentinelProbeOptions,
  type StartEventOptions,
} from "./probe";

// Config
export { loadSourceTierConfig, tierForHandle } from "./config/source-tier";
export { sourceTierConfigSchema, type SourceTierConfig } from "./config/schema";

// Util
export {
  bigintToInt128,
  int128ToBigint,
  hrTimeToNanoseconds,
} from "./util/int128";
export { generateRequestId, generateIdempotencyKey } from "./util/id";

// Re-export generated types for consumer convenience
export type {
  ProducerEvent,
  EventFilter,
  SpecificationFilter,
  EventMatch,
  DecideRequest,
  DecideResponse,
  SpecificationDecision,
  Verdict,
} from "./generated";
export {
  SourceTier,
  FailMode,
  DeliveryMode,
  DecisionAction,
  UnresolvedReason,
  Sensitivity,
  VerdictOutcome,
} from "./generated";
