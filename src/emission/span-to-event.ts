import { create } from "@bufbuild/protobuf";
import { isSpanContextValid } from "@opentelemetry/api";
import type { ReadableSpan } from "@opentelemetry/sdk-trace-base";
import type {
  Attributes,
  AttributeValue as OtelAttrValue,
} from "@opentelemetry/api";
import type {
  ProducerEvent,
  SequenceCoordinate,
  SourceCapability,
  Sensitivity,
  AttributeEntry,
  AttributeValue,
  AttributeArray,
  AttributeMap,
  OccurrenceTime,
} from "../generated";
import {
  ProducerEventSchema,
  AttributeEntrySchema,
  AttributeValueSchema,
  AttributeArraySchema,
  AttributeMapSchema,
  OccurrenceTimeSchema,
  SequenceCoordinateSchema,
  Int128Schema,
  Sensitivity as SensitivityEnum,
  SourceCapability as SourceCapabilityEnum,
} from "../generated";
import { hrTimeToNanoseconds } from "../util/int128";

// Reserved attribute keys — never included in ProducerEvent.attributes.
const SENTINEL_EVENT_ID = "sentinel.event.id";
const SENTINEL_PARENT_EVENT_ID = "sentinel.parent.event.id";
const SENTINEL_SEQUENCE_EPOCH = "sentinel.sequence.epoch";
const SENTINEL_SEQUENCE_NUMBER = "sentinel.sequence.number";
const SENTINEL_SCHEMA_VERSION = "sentinel.schema.version";
const SENTINEL_ACKNOWLEDGED_FILTER_EPOCH = "sentinel.acknowledged_filter_epoch";
const SENTINEL_CLAIMED_SENSITIVITY = "sentinel.claimed_sensitivity";
const SENTINEL_CLAIMED_CAPABILITIES = "sentinel.claimed_capabilities";
const SENTINEL_PREFIX = "sentinel.";

/** Span attributes the #398 trace contract owns. They are not domain attributes. */
const CONTRACT_ATTRIBUTE_KEYS = new Set([
  SENTINEL_EVENT_ID,
  SENTINEL_PARENT_EVENT_ID,
  SENTINEL_SEQUENCE_EPOCH,
  SENTINEL_SEQUENCE_NUMBER,
  SENTINEL_SCHEMA_VERSION,
  SENTINEL_ACKNOWLEDGED_FILTER_EPOCH,
  SENTINEL_CLAIMED_SENSITIVITY,
  SENTINEL_CLAIMED_CAPABILITIES,
]);

const SENSITIVITY_WIRE: Readonly<Record<Sensitivity, string>> = {
  [SensitivityEnum.UNSPECIFIED]: "SENSITIVITY_UNSPECIFIED",
  [SensitivityEnum.PUBLIC]: "SENSITIVITY_PUBLIC",
  [SensitivityEnum.INTERNAL]: "SENSITIVITY_INTERNAL",
  [SensitivityEnum.CONFIDENTIAL]: "SENSITIVITY_CONFIDENTIAL",
  [SensitivityEnum.RESTRICTED]: "SENSITIVITY_RESTRICTED",
};

const SENSITIVITY_BY_WIRE: Readonly<Record<string, Sensitivity>> = {
  SENSITIVITY_PUBLIC: SensitivityEnum.PUBLIC,
  SENSITIVITY_INTERNAL: SensitivityEnum.INTERNAL,
  SENSITIVITY_CONFIDENTIAL: SensitivityEnum.CONFIDENTIAL,
  SENSITIVITY_RESTRICTED: SensitivityEnum.RESTRICTED,
};

const CAPABILITY_WIRE: Readonly<Record<SourceCapability, string>> = {
  [SourceCapabilityEnum.UNSPECIFIED]: "SOURCE_CAPABILITY_UNSPECIFIED",
  [SourceCapabilityEnum.OBSERVE_BEFORE_EFFECT]:
    "SOURCE_CAPABILITY_OBSERVE_BEFORE_EFFECT",
  [SourceCapabilityEnum.CAUSAL_EDGES]: "SOURCE_CAPABILITY_CAUSAL_EDGES",
  [SourceCapabilityEnum.COMPLETENESS_SIGNALS]:
    "SOURCE_CAPABILITY_COMPLETENESS_SIGNALS",
  [SourceCapabilityEnum.BOUNDED_CLOCK_UNCERTAINTY]:
    "SOURCE_CAPABILITY_BOUNDED_CLOCK_UNCERTAINTY",
};

const CAPABILITY_BY_WIRE: Readonly<Record<string, SourceCapability>> = {
  SOURCE_CAPABILITY_OBSERVE_BEFORE_EFFECT:
    SourceCapabilityEnum.OBSERVE_BEFORE_EFFECT,
  SOURCE_CAPABILITY_CAUSAL_EDGES: SourceCapabilityEnum.CAUSAL_EDGES,
  SOURCE_CAPABILITY_COMPLETENESS_SIGNALS:
    SourceCapabilityEnum.COMPLETENESS_SIGNALS,
  SOURCE_CAPABILITY_BOUNDED_CLOCK_UNCERTAINTY:
    SourceCapabilityEnum.BOUNDED_CLOCK_UNCERTAINTY,
};

export interface SpanContext {
  span: ReadableSpan;
  sequence?: SequenceCoordinate;
  schemaVersion: string;
  acknowledgedEpoch?: bigint;
  claimedCapabilities?: SourceCapability[];
  claimedSensitivity?: Sensitivity;
  eventId: string; // the reserved sentinel.event.id from span attributes
  /**
   * Called when a causal predecessor falls back to spanId hex because
   * sentinel.event.id / sentinel.parent.event.id is missing from the
   * link/parent attributes (a producer contract violation — B3).
   * The OTLP export path does not send that fallback: it refuses the span.
   */
  onMalformedLink?: (source: "parent" | "link", spanId: string) => void;
}

/**
 * Fields the #398 trace contract requires on a shipped span.
 * Sequence and filter epoch are OTLP integers. Sensitivity is the proto enum
 * name `Sensitivity::from_raw` accepts; unspecified is not shipped because the
 * model rejects it.
 */
export interface ProbeSpanFields {
  eventId: string;
  sequenceEpoch: bigint;
  sequenceNumber: bigint;
  schemaVersion: string;
  acknowledgedFilterEpoch: bigint;
  claimedSensitivity: Sensitivity;
  claimedCapabilities?: readonly SourceCapability[];
  parentEventId?: string;
}

/** Why a span was not exported on the OTLP Probe wire. */
export class ProbeSpanExportError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "ProbeSpanExportError";
  }
}

/**
 * A causal predecessor would have been a span id. The export path refuses
 * the span instead of sending that fallback.
 */
export class SpanIdPredecessorError extends ProbeSpanExportError {
  readonly source: "parent" | "link";
  readonly spanId: string;

  constructor(source: "parent" | "link", spanId: string) {
    super(
      source === "parent"
        ? `refusing to export a parent predecessor that would fall back to span id ${spanId}`
        : `refusing to export a link predecessor that would fall back to span id ${spanId}`,
    );
    this.name = "SpanIdPredecessorError";
    this.source = source;
    this.spanId = spanId;
  }
}

/**
 * Attribute map for the #398 trace contract. Set these before the span ends
 * so the OTLP export carries the Event id, sequence, schema version, and
 * acknowledged filter epoch as span attributes.
 */
export function probeSpanAttributes(fields: ProbeSpanFields): Attributes {
  const eventId = requireText(fields.eventId, "sentinel.event.id");
  const schemaVersion = requireText(
    fields.schemaVersion,
    "sentinel.schema.version",
  );
  const attributes: Attributes = {
    [SENTINEL_EVENT_ID]: eventId,
    [SENTINEL_SEQUENCE_EPOCH]: otelUint(
      fields.sequenceEpoch,
      SENTINEL_SEQUENCE_EPOCH,
    ),
    [SENTINEL_SEQUENCE_NUMBER]: otelUint(
      fields.sequenceNumber,
      SENTINEL_SEQUENCE_NUMBER,
    ),
    [SENTINEL_SCHEMA_VERSION]: schemaVersion,
    [SENTINEL_ACKNOWLEDGED_FILTER_EPOCH]: otelUint(
      fields.acknowledgedFilterEpoch,
      SENTINEL_ACKNOWLEDGED_FILTER_EPOCH,
    ),
    [SENTINEL_CLAIMED_SENSITIVITY]: sensitivityWire(fields.claimedSensitivity),
  };
  if (fields.parentEventId !== undefined) {
    attributes[SENTINEL_PARENT_EVENT_ID] = requireText(
      fields.parentEventId,
      SENTINEL_PARENT_EVENT_ID,
    );
  }
  if (
    fields.claimedCapabilities !== undefined &&
    fields.claimedCapabilities.length > 0
  ) {
    attributes[SENTINEL_CLAIMED_CAPABILITIES] = fields.claimedCapabilities.map(
      (capability) => capabilityWire(capability),
    );
  }
  return attributes;
}

/**
 * Refuse a span whose OTLP export would not be a #398 ProducerEvent.
 * A missing causal id is a refusal. Span ids are not substituted.
 */
export function assertExportableProbeSpan(span: ReadableSpan): void {
  if (!span.ended) {
    throw new ProbeSpanExportError("span has not ended");
  }
  if (span.name.trim() === "") {
    throw new ProbeSpanExportError(
      "span name is the Event kind and must not be blank",
    );
  }
  if (
    span.droppedAttributesCount !== 0 ||
    span.droppedLinksCount !== 0 ||
    span.droppedEventsCount !== 0
  ) {
    throw new ProbeSpanExportError("span dropped attributes, links, or events");
  }
  const eventId = requireAttributeText(span, SENTINEL_EVENT_ID);
  requireAttributeText(span, SENTINEL_SCHEMA_VERSION);
  requireAttributeUint(span, SENTINEL_SEQUENCE_EPOCH);
  requireAttributeUint(span, SENTINEL_SEQUENCE_NUMBER);
  requireAttributeUint(span, SENTINEL_ACKNOWLEDGED_FILTER_EPOCH);
  requireAttributeSensitivity(span);
  requireAttributeCapabilities(span);
  rejectUnknownSentinelKeys(span.attributes);
  rejectNonFiniteAttributes(span.attributes);
  rejectSpanEvents(span);
  rejectResource(span);
  const predecessors = rejectSpanIdPredecessors(span);
  if (predecessors.includes(eventId)) {
    throw new ProbeSpanExportError(
      "a span cannot name itself as a predecessor",
    );
  }
  if (new Set(predecessors).size !== predecessors.length) {
    throw new ProbeSpanExportError("causal predecessors must be unique");
  }
}

/**
 * The ProducerEvent a shipped span's attributes describe.
 * Throws {@link ProbeSpanExportError} when the span is not a #398 export.
 * On success the result agrees with {@link spanToEvent}.
 */
export function producerEventFromProbeSpan(span: ReadableSpan): ProducerEvent {
  assertExportableProbeSpan(span);
  return spanToEvent({
    span,
    eventId: requireAttributeText(span, SENTINEL_EVENT_ID),
    schemaVersion: requireAttributeText(span, SENTINEL_SCHEMA_VERSION),
    sequence: requireSequence(span),
    acknowledgedEpoch: requireAttributeUint(
      span,
      SENTINEL_ACKNOWLEDGED_FILTER_EPOCH,
    ),
    claimedSensitivity: requireAttributeSensitivity(span),
    claimedCapabilities: capabilitiesFromAttribute(
      span.attributes[SENTINEL_CLAIMED_CAPABILITIES],
    ),
  });
}

/**
 * Convert an OTel Span (post-end, with links + parent) into a ProducerEvent.
 *
 * When the span carries the #398 attributes, those values are the Event id,
 * sequence, schema version, filter epoch, sensitivity, and claimed
 * capabilities. Context fields fill anything the span does not stamp.
 *
 * Causal-edge authority — the producer contract (B3):
 * - At span start, the producer assigns id = crypto.randomUUID() and stores it
 *   in span.setAttribute("sentinel.event.id", id).
 * - When linking to predecessor span A, the producer stamps
 *   link.attributes["sentinel.event.id"] = A's sentinel.event.id.
 * - For the parent, the producer threads the parent's sentinel.event.id into the
 *   child's attributes under "sentinel.parent.event.id".
 * - spanToEvent reads causal_predecessor_ids from each link's own
 *   attributes["sentinel.event.id"] and from the parent's
 *   "sentinel.parent.event.id"; falls back to spanId (hex) only if absent
 *   and flags the link as malformed (a producer contract violation).
 *   {@link assertExportableProbeSpan} refuses that fallback and does not export it.
 */
export function spanToEvent(ctx: SpanContext): ProducerEvent {
  const span = ctx.span;

  // Occurrence time: reconstruct as bigint nanoseconds (S10 — never through JS number)
  const occurrenceTime = buildOccurrenceTime(span);

  // Attributes: map OTel attributes to AttributeEntry[], skipping reserved keys
  const attributes = mapAttributes(span.attributes);

  // Causal predecessors: from links + parent (B3 contract)
  const causalPredecessorIds = collectCausalPredecessors(
    span,
    ctx.onMalformedLink,
  );

  const eventId =
    textFromAttribute(span.attributes[SENTINEL_EVENT_ID]) ?? ctx.eventId;
  const schemaVersion =
    textFromAttribute(span.attributes[SENTINEL_SCHEMA_VERSION]) ??
    ctx.schemaVersion;
  const sequence = sequenceFromAttributes(span.attributes) ?? ctx.sequence;
  const acknowledgedFilterEpoch =
    uintFromAttribute(span.attributes[SENTINEL_ACKNOWLEDGED_FILTER_EPOCH]) ??
    ctx.acknowledgedEpoch;
  const claimedSensitivity =
    sensitivityFromAttribute(span.attributes[SENTINEL_CLAIMED_SENSITIVITY]) ??
    ctx.claimedSensitivity ??
    SensitivityEnum.UNSPECIFIED;
  const claimedCapabilities =
    capabilitiesFromAttribute(span.attributes[SENTINEL_CLAIMED_CAPABILITIES]) ??
    ctx.claimedCapabilities ??
    [];

  return create(ProducerEventSchema, {
    id: eventId,
    sequence,
    schemaVersion,
    acknowledgedFilterEpoch,
    kind: span.name,
    occurrenceTime,
    attributes,
    claimedCapabilities,
    claimedSensitivity,
    causalPredecessorIds,
  });
}

function buildOccurrenceTime(span: ReadableSpan): OccurrenceTime | undefined {
  // Use the span's startTime as the occurrence time
  const ns = hrTimeToNanoseconds(span.startTime);
  return create(OccurrenceTimeSchema, {
    clockDomainId: "unix",
    nanoseconds: create(Int128Schema, {
      high: ns >> 64n, // arithmetic shift (signed)
      low: ns & 0xffffffffffffffffn, // unsigned mask
    }),
    uncertaintyNanoseconds: 0n,
  });
}

function mapAttributes(attrs: Attributes): AttributeEntry[] {
  const entries: AttributeEntry[] = [];
  for (const [key, value] of Object.entries(attrs)) {
    // Contract keys carry the Event, not domain attributes.
    if (CONTRACT_ATTRIBUTE_KEYS.has(key)) continue;
    if (value === null || value === undefined) continue;
    const mapped = mapOtelValue(value);
    if (mapped !== undefined) {
      entries.push(create(AttributeEntrySchema, { key, value: mapped }));
    }
  }
  return entries;
}

function mapOtelValue(
  value: OtelAttrValue | Uint8Array | null | undefined,
): AttributeValue | undefined {
  if (value === null || value === undefined) return undefined;
  if (typeof value === "string") {
    return create(AttributeValueSchema, {
      value: { case: "stringValue", value },
    });
  }
  if (typeof value === "boolean") {
    return create(AttributeValueSchema, {
      value: { case: "boolValue", value },
    });
  }
  if (typeof value === "number") {
    if (Number.isInteger(value)) {
      return create(AttributeValueSchema, {
        value: { case: "integerValue", value: BigInt(value) },
      });
    }
    return create(AttributeValueSchema, {
      value: { case: "doubleValue", value },
    });
  }
  if (Array.isArray(value)) {
    const values: AttributeValue[] = [];
    for (const item of value) {
      const mapped = mapOtelValue(item);
      if (mapped !== undefined) {
        values.push(mapped);
      }
    }
    const array: AttributeArray = create(AttributeArraySchema, { values });
    return create(AttributeValueSchema, {
      value: { case: "arrayValue", value: array },
    });
  }
  // OTel AttributeValue doesn't include plain objects, but handle defensively.
  // Check for Uint8Array first (S2) — it's typeof "object" but should be bytes_value.
  if (typeof value === "object" && value instanceof Uint8Array) {
    return create(AttributeValueSchema, {
      value: { case: "bytesValue", value },
    });
  }
  if (typeof value === "object") {
    const entries: AttributeEntry[] = [];
    for (const [k, v] of Object.entries(
      value as Record<string, OtelAttrValue>,
    )) {
      const mapped = mapOtelValue(v);
      if (mapped !== undefined) {
        entries.push(create(AttributeEntrySchema, { key: k, value: mapped }));
      }
    }
    const map: AttributeMap = create(AttributeMapSchema, { entries });
    return create(AttributeValueSchema, {
      value: { case: "mapValue", value: map },
    });
  }
  return undefined;
}

function collectCausalPredecessors(
  span: ReadableSpan,
  onMalformedLink?: (source: "parent" | "link", spanId: string) => void,
): string[] {
  const predecessors: string[] = [];

  // Parent: read "sentinel.parent.event.id" from the child span's own attributes
  const parentEventId = span.attributes[SENTINEL_PARENT_EVENT_ID];
  if (typeof parentEventId === "string") {
    predecessors.push(parentEventId);
  } else if (span.parentSpanContext) {
    // Fallback: use parent spanId hex — flag as malformed producer contract (B3)
    const spanId = span.parentSpanContext.spanId;
    predecessors.push(spanId);
    onMalformedLink?.("parent", spanId);
  }

  // Links: read sentinel.event.id from each link's own attributes (B3)
  for (const link of span.links) {
    const linkEventId = link.attributes?.[SENTINEL_EVENT_ID];
    if (typeof linkEventId === "string") {
      predecessors.push(linkEventId);
    } else {
      // Fallback: use linked spanId hex — flag as malformed producer contract (B3)
      const linkSpanId = link.context.spanId;
      predecessors.push(linkSpanId);
      onMalformedLink?.("link", linkSpanId);
    }
  }

  return predecessors;
}

function rejectSpanIdPredecessors(span: ReadableSpan): string[] {
  const predecessors: string[] = [];
  const parent = span.parentSpanContext;
  const parentEventId = textFromAttribute(
    span.attributes[SENTINEL_PARENT_EVENT_ID],
  );
  if (
    parent !== undefined &&
    isSpanContextValid(parent) &&
    parentEventId === undefined
  ) {
    throw new SpanIdPredecessorError("parent", parent.spanId);
  }
  if (
    span.attributes[SENTINEL_PARENT_EVENT_ID] !== undefined &&
    parentEventId === undefined
  ) {
    throw new ProbeSpanExportError(
      "sentinel.parent.event.id must be a non-blank string",
    );
  }
  if (parentEventId !== undefined) {
    predecessors.push(parentEventId);
  }

  for (const link of span.links) {
    if ((link.droppedAttributesCount ?? 0) !== 0) {
      throw new ProbeSpanExportError("link dropped attributes");
    }
    const attributes = link.attributes ?? {};
    for (const [key, value] of Object.entries(attributes)) {
      if (key.startsWith(SENTINEL_PREFIX) && key !== SENTINEL_EVENT_ID) {
        throw new ProbeSpanExportError(
          `unknown sentinel link attribute ${key}`,
        );
      }
      rejectNonFiniteValue(value, key);
    }
    const linkEventId = textFromAttribute(attributes[SENTINEL_EVENT_ID]);
    if (linkEventId === undefined) {
      throw new SpanIdPredecessorError("link", link.context.spanId);
    }
    predecessors.push(linkEventId);
  }
  return predecessors;
}

function rejectUnknownSentinelKeys(attributes: Attributes): void {
  for (const key of Object.keys(attributes)) {
    if (key.startsWith(SENTINEL_PREFIX) && !CONTRACT_ATTRIBUTE_KEYS.has(key)) {
      throw new ProbeSpanExportError(`unknown sentinel attribute ${key}`);
    }
  }
}

function rejectNonFiniteAttributes(attributes: Attributes): void {
  for (const [key, value] of Object.entries(attributes)) {
    if (CONTRACT_ATTRIBUTE_KEYS.has(key)) continue;
    rejectNonFiniteValue(value, key);
  }
}

function rejectNonFiniteValue(value: unknown, key: string): void {
  if (typeof value === "number") {
    if (!Number.isFinite(value)) {
      throw new ProbeSpanExportError(`non-finite double ${key}`);
    }
    return;
  }
  if (Array.isArray(value)) {
    for (const item of value) {
      rejectNonFiniteValue(item, key);
    }
    return;
  }
  if (value instanceof Uint8Array || value === null || value === undefined) {
    return;
  }
  if (typeof value === "object") {
    for (const [child, nested] of Object.entries(value)) {
      if (child.startsWith(SENTINEL_PREFIX)) {
        throw new ProbeSpanExportError(
          `unknown sentinel attribute ${key}.${child}`,
        );
      }
      rejectNonFiniteValue(nested, `${key}.${child}`);
    }
  }
}

function rejectSpanEvents(span: ReadableSpan): void {
  for (const event of span.events) {
    if ((event.droppedAttributesCount ?? 0) !== 0) {
      throw new ProbeSpanExportError("span event dropped attributes");
    }
    for (const [key, value] of Object.entries(event.attributes ?? {})) {
      if (key.startsWith(SENTINEL_PREFIX)) {
        throw new ProbeSpanExportError(
          `unknown sentinel span-event attribute ${key}`,
        );
      }
      rejectNonFiniteValue(value, key);
    }
  }
}

function rejectResource(span: ReadableSpan): void {
  for (const [key, value] of Object.entries(span.resource.attributes)) {
    rejectNonFiniteValue(value, key);
  }
}

function requireSequence(span: ReadableSpan): SequenceCoordinate {
  return create(SequenceCoordinateSchema, {
    epoch: requireAttributeUint(span, SENTINEL_SEQUENCE_EPOCH),
    sequence: requireAttributeUint(span, SENTINEL_SEQUENCE_NUMBER),
  });
}

function sequenceFromAttributes(
  attributes: Attributes,
): SequenceCoordinate | undefined {
  const epoch = uintFromAttribute(attributes[SENTINEL_SEQUENCE_EPOCH]);
  const sequence = uintFromAttribute(attributes[SENTINEL_SEQUENCE_NUMBER]);
  if (epoch === undefined || sequence === undefined) return undefined;
  return create(SequenceCoordinateSchema, { epoch, sequence });
}

function requireAttributeText(span: ReadableSpan, key: string): string {
  const text = textFromAttribute(span.attributes[key]);
  if (text === undefined) {
    throw new ProbeSpanExportError(`${key} must be a non-blank string`);
  }
  return text;
}

function requireAttributeUint(span: ReadableSpan, key: string): bigint {
  const value = span.attributes[key];
  if (value === undefined) {
    throw new ProbeSpanExportError(`${key} must be an integer attribute`);
  }
  const parsed = uintFromAttribute(value);
  if (parsed === undefined) {
    throw new ProbeSpanExportError(
      `${key} must be a non-negative safe integer`,
    );
  }
  return parsed;
}

function requireAttributeSensitivity(span: ReadableSpan): Sensitivity {
  const value = span.attributes[SENTINEL_CLAIMED_SENSITIVITY];
  if (value === undefined) {
    throw new ProbeSpanExportError(
      "sentinel.claimed_sensitivity is required because unspecified sensitivity is rejected",
    );
  }
  const parsed = sensitivityFromAttribute(value);
  if (parsed === undefined) {
    throw new ProbeSpanExportError(
      "sentinel.claimed_sensitivity must be a proto enum name other than SENSITIVITY_UNSPECIFIED",
    );
  }
  return parsed;
}

function requireAttributeCapabilities(span: ReadableSpan): void {
  const value = span.attributes[SENTINEL_CLAIMED_CAPABILITIES];
  if (value === undefined) return;
  if (capabilitiesFromAttribute(value) === undefined) {
    throw new ProbeSpanExportError(
      "sentinel.claimed_capabilities must be a string array of proto enum names",
    );
  }
}

function textFromAttribute(
  value: OtelAttrValue | undefined,
): string | undefined {
  if (typeof value !== "string") return undefined;
  if (value.trim() === "") return undefined;
  return value;
}

function uintFromAttribute(
  value: OtelAttrValue | undefined,
): bigint | undefined {
  if (typeof value !== "number") return undefined;
  if (!Number.isSafeInteger(value) || value < 0) return undefined;
  return BigInt(value);
}

function sensitivityFromAttribute(
  value: OtelAttrValue | undefined,
): Sensitivity | undefined {
  if (typeof value !== "string") return undefined;
  return SENSITIVITY_BY_WIRE[value];
}

function capabilitiesFromAttribute(
  value: OtelAttrValue | undefined,
): SourceCapability[] | undefined {
  if (value === undefined) return undefined;
  if (!Array.isArray(value)) return undefined;
  const capabilities: SourceCapability[] = [];
  for (const item of value) {
    if (typeof item !== "string") return undefined;
    const parsed = CAPABILITY_BY_WIRE[item];
    if (parsed === undefined) return undefined;
    capabilities.push(parsed);
  }
  return capabilities;
}

function requireText(value: string, field: string): string {
  if (value.trim() === "") {
    throw new ProbeSpanExportError(`${field} must not be blank`);
  }
  return value;
}

function otelUint(value: bigint, field: string): number {
  if (value < 0n || value > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new ProbeSpanExportError(
      `${field} does not fit in an OTLP integer attribute`,
    );
  }
  return Number(value);
}

function sensitivityWire(value: Sensitivity): string {
  if (value === SensitivityEnum.UNSPECIFIED) {
    throw new ProbeSpanExportError(
      "claimed sensitivity must not be unspecified",
    );
  }
  const wire = SENSITIVITY_WIRE[value];
  if (wire === undefined || wire === "SENSITIVITY_UNSPECIFIED") {
    throw new ProbeSpanExportError(
      `unknown claimed sensitivity ${String(value)}`,
    );
  }
  return wire;
}

function capabilityWire(value: SourceCapability): string {
  if (value === SourceCapabilityEnum.UNSPECIFIED) {
    throw new ProbeSpanExportError(
      "claimed capability must not be unspecified",
    );
  }
  const wire = CAPABILITY_WIRE[value];
  if (wire === undefined || wire === "SOURCE_CAPABILITY_UNSPECIFIED") {
    throw new ProbeSpanExportError(
      `unknown claimed capability ${String(value)}`,
    );
  }
  return wire;
}
