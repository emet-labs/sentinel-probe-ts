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
// The live SagaShop integration test is blocked on #22 (enforcement decision seam) and #23
// (production OTLP Adapter). #10 closed by delivering a pure library evaluator, not a running
// Sentinel server, so it is no longer the blocker: no SentinelDecisionService is served anywhere
// in this repo. The SDK itself + unit tests against the proto contract are buildable now.

// Client
export { ProbeClient, type ProbeClientConfig } from "./client/probe-client";
export { createFilterStore, type FilterStore } from "./client/filter-store";
export {
  createSentinelTransport,
  type TransportOptions,
} from "./client/transport";

// Filter
export { applyFilter } from "./filter/apply-filter";

// Emission
export { spanToEvent, type SpanContext } from "./emission/span-to-event";
export {
  createProbeTracer,
  type EmissionOptions,
  type ProbeTracer,
} from "./emission/otel-bridge";

// Enforcement
export {
  enforcementGate,
  type GateOutcome,
  type EnforcementGateDeps,
  type EnforcementGateOptions,
} from "./enforcement/enforcement-gate";
export { remainingTransportBudgetNs } from "./enforcement/monotonic-budget";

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
} from "./generated";
export {
  SourceTier,
  FailMode,
  DeliveryMode,
  DecisionAction,
  UnresolvedReason,
  Sensitivity,
} from "./generated";
