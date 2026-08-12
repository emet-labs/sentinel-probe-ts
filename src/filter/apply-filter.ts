import { create } from "@bufbuild/protobuf";
import type {
  ProducerEvent,
  EventFilter,
  SpecificationFilter,
  AttributeEntry,
} from "../generated";
import { ProducerEventSchema } from "../generated";

/**
 * Project a ProducerEvent against the current EventFilter. Returns:
 *  - a (possibly attribute-trimmed) ProducerEvent if the event is relevant to at least one
 *    SpecificationFilter, or
 *  - null if no SpecificationFilter's EventMatch selects this event (drop entirely).
 *
 * This is RELEVANCE PROJECTION, not sampling (ADR-0006): it never drops a relevant event,
 * never drops an attribute any selecting spec could need, and never invents data.
 */
export function applyFilter(
  event: ProducerEvent,
  filter: EventFilter,
): ProducerEvent | null {
  const specs = filter.specifications;

  // 1. Collect the set of SpecificationFilters whose EventMatch selects `event`.
  const selecting = specs.filter((spec) => specSelects(spec, event));

  // 2. If no spec selects, drop entirely (sound: no spec depends on this event).
  if (selecting.length === 0) {
    return null;
  }

  // 3. Compute the projected-attribute-key union across all selecting specs.
  //    If any selecting spec has empty projectedAttributeKeys, keep all attributes
  //    (over-approximate upward — sound: the spec might need any attribute).
  const projectAll = selecting.some(
    (spec) =>
      spec.eventMatch === undefined ||
      spec.eventMatch.projectedAttributeKeys.length === 0,
  );

  let trimmedAttributes: AttributeEntry[];
  if (projectAll) {
    trimmedAttributes = event.attributes;
  } else {
    const projectedKeys = new Set<string>();
    for (const spec of selecting) {
      const keys = spec.eventMatch?.projectedAttributeKeys ?? [];
      for (const k of keys) projectedKeys.add(k);
    }
    trimmedAttributes = event.attributes.filter((entry) =>
      projectedKeys.has(entry.key),
    );
  }

  // 5. Return a new ProducerEvent with trimmed attributes and all other fields unchanged.
  //    causal_predecessor_ids is NEVER trimmed (ADR-0006).
  return create(ProducerEventSchema, {
    id: event.id,
    sequence: event.sequence,
    schemaVersion: event.schemaVersion,
    acknowledgedFilterEpoch: event.acknowledgedFilterEpoch,
    kind: event.kind,
    occurrenceTime: event.occurrenceTime,
    attributes: trimmedAttributes,
    claimedCapabilities: event.claimedCapabilities,
    claimedSensitivity: event.claimedSensitivity,
    causalPredecessorIds: event.causalPredecessorIds, // never trimmed
  });
}

/** A SpecificationFilter selects `event` iff its EventMatch's event_kinds is empty OR includes event.kind. */
export function specSelects(
  spec: SpecificationFilter,
  event: ProducerEvent,
): boolean {
  const match = spec.eventMatch;
  if (match === undefined) return true; // no EventMatch → selects all (defensive)
  const kinds = match.eventKinds;
  if (kinds.length === 0) return true; // empty event_kinds matches all kinds
  return kinds.includes(event.kind);
}
