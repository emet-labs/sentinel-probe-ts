// Re-export shim: gives the rest of src/ a single import surface for generated proto types.
// The actual _pb.ts files live in the gitignored .generated/typescript/ tree, produced at
// prebuild time by `buf generate --template buf.gen.typescript.yaml`. They are NEVER committed.

// --- common_pb ---
export * as model from "@sentinel-proto-gen/sentinel/model/v1/common_pb";
export type {
  Int128,
  OccurrenceTime,
  SequenceCoordinate,
  SourceIdentity,
  ProducerCompletenessSignal,
} from "@sentinel-proto-gen/sentinel/model/v1/common_pb";
export {
  SourceTier,
  Sensitivity,
  SourceCapability,
  SourceActivityState,
  ProducerCompletenessSignalSchema,
} from "@sentinel-proto-gen/sentinel/model/v1/common_pb";
export {
  Int128Schema,
  OccurrenceTimeSchema,
  SequenceCoordinateSchema,
} from "@sentinel-proto-gen/sentinel/model/v1/common_pb";

// --- event_pb ---
export type {
  ProducerEvent,
  AttributeEntry,
  AttributeValue,
  AttributeMap,
  AttributeArray,
  Event,
} from "@sentinel-proto-gen/sentinel/model/v1/event_pb";
export {
  ProducerEventSchema,
  AttributeEntrySchema,
  AttributeValueSchema,
  AttributeMapSchema,
  AttributeArraySchema,
} from "@sentinel-proto-gen/sentinel/model/v1/event_pb";

// --- filter_pb ---
export type {
  EventFilter,
  SpecificationFilter,
  EventMatch,
  EnforcementGateEvidence,
  BaselineEvidenceFilter,
} from "@sentinel-proto-gen/sentinel/model/v1/filter_pb";
export {
  FailMode,
  DeliveryMode,
  EvaluationMode,
  Readiness,
} from "@sentinel-proto-gen/sentinel/model/v1/filter_pb";
export {
  EventFilterSchema,
  SpecificationFilterSchema,
  EventMatchSchema,
} from "@sentinel-proto-gen/sentinel/model/v1/filter_pb";

// --- decision_pb ---
export type {
  DecideRequest,
  DecideResponse,
  SpecificationDecision,
} from "@sentinel-proto-gen/sentinel/probe/v1/decision_pb";
export {
  DecisionAction,
  UnresolvedReason,
} from "@sentinel-proto-gen/sentinel/probe/v1/decision_pb";
export {
  DecideRequestSchema,
  DecideResponseSchema,
  SpecificationDecisionSchema,
  SentinelDecisionService,
} from "@sentinel-proto-gen/sentinel/probe/v1/decision_pb";

// --- verdict_pb ---
export type { Verdict } from "@sentinel-proto-gen/sentinel/model/v1/verdict_pb";
export {
  VerdictOutcome,
  VerdictSchema,
} from "@sentinel-proto-gen/sentinel/model/v1/verdict_pb";
