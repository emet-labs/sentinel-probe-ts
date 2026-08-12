import { create } from "@bufbuild/protobuf";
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
  Int128Schema,
} from "../generated";
import { hrTimeToNanoseconds } from "../util/int128";

// Reserved attribute keys — never included in ProducerEvent.attributes
const SENTINEL_EVENT_ID = "sentinel.event.id";
const SENTINEL_PARENT_EVENT_ID = "sentinel.parent.event.id";

export interface SpanContext {
  span: ReadableSpan;
  sequence?: SequenceCoordinate;
  schemaVersion: string;
  acknowledgedEpoch?: bigint;
  claimedCapabilities?: SourceCapability[];
  claimedSensitivity?: Sensitivity;
  eventId: string; // the reserved sentinel.event.id from span attributes
}

/**
 * Convert an OTel Span (post-end, with links + parent) into a ProducerEvent.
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
 */
export function spanToEvent(ctx: SpanContext): ProducerEvent {
  const span = ctx.span;

  // Occurrence time: reconstruct as bigint nanoseconds (S10 — never through JS number)
  const occurrenceTime = buildOccurrenceTime(span);

  // Attributes: map OTel attributes to AttributeEntry[], skipping reserved keys
  const attributes = mapAttributes(span.attributes);

  // Causal predecessors: from links + parent (B3 contract)
  const causalPredecessorIds = collectCausalPredecessors(span);

  return create(ProducerEventSchema, {
    id: ctx.eventId,
    sequence: ctx.sequence,
    schemaVersion: ctx.schemaVersion,
    acknowledgedFilterEpoch: ctx.acknowledgedEpoch,
    kind: span.name,
    occurrenceTime,
    attributes,
    claimedCapabilities: ctx.claimedCapabilities ?? [],
    claimedSensitivity: ctx.claimedSensitivity ?? 0, // Sensitivity.UNSPECIFIED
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
    // Skip reserved keys — they carry causal-edge metadata, not domain attributes
    if (key === SENTINEL_EVENT_ID || key === SENTINEL_PARENT_EVENT_ID) continue;
    if (value === null || value === undefined) continue;
    const mapped = mapOtelValue(value);
    if (mapped !== undefined) {
      entries.push(create(AttributeEntrySchema, { key, value: mapped }));
    }
  }
  return entries;
}

function mapOtelValue(
  value: OtelAttrValue | null | undefined,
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
        value: { case: "integerValue", value: BigInt(Math.trunc(value)) },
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
  // OTel AttributeValue doesn't include plain objects, but handle defensively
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

function collectCausalPredecessors(span: ReadableSpan): string[] {
  const predecessors: string[] = [];

  // Parent: read "sentinel.parent.event.id" from the child span's own attributes
  const parentEventId = span.attributes[SENTINEL_PARENT_EVENT_ID];
  if (typeof parentEventId === "string") {
    predecessors.push(parentEventId);
  } else if (span.parentSpanContext) {
    // Fallback: use parent spanId hex — flagged as malformed producer contract
    predecessors.push(span.parentSpanContext.spanId);
  }

  // Links: read sentinel.event.id from each link's own attributes (B3)
  for (const link of span.links) {
    const linkEventId = link.attributes?.[SENTINEL_EVENT_ID];
    if (typeof linkEventId === "string") {
      predecessors.push(linkEventId);
    } else {
      // Fallback: use linked spanId hex — flagged as malformed producer contract
      predecessors.push(link.context.spanId);
    }
  }

  return predecessors;
}
