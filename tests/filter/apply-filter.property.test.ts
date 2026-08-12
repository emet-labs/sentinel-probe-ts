import { describe, it, expect } from "vitest";
import fc from "fast-check";
import { create } from "@bufbuild/protobuf";
import {
  ProducerEventSchema,
  EventFilterSchema,
  SpecificationFilterSchema,
  EventMatchSchema,
  AttributeEntrySchema,
  AttributeValueSchema,
} from "../../src/generated";
import { applyFilter } from "../../src/filter/apply-filter";
import type {
  ProducerEvent,
  EventFilter,
  AttributeEntry,
} from "../../src/generated";

// Pinned run parameters: fast-check's default seed is Date.now() ^ Math.random(),
// which reads the wall clock and makes every run nondeterministic. Pinning the
// seed keeps this property test deterministic and clock-free at test time
// (issue #9's harness hermeticity contract) and makes any rare-input failure
// reproducible.
const PROPERTY_RUN_PARAMETERS = { seed: 0, numRuns: 200 } as const;

// Generators

const kindArb = fc
  .string({ minLength: 1, maxLength: 10 })
  .map((s) => `kind.${s}`);
const attrKeyArb = fc
  .string({ minLength: 1, maxLength: 10 })
  .map((s) => `key.${s}`);
const attrValueArb = fc.string({ minLength: 0, maxLength: 20 });

const attrEntryArb: fc.Arbitrary<AttributeEntry> = fc
  .tuple(attrKeyArb, attrValueArb)
  .map(([key, value]) =>
    create(AttributeEntrySchema, {
      key,
      value: create(AttributeValueSchema, {
        value: { case: "stringValue", value },
      }),
    }),
  );

const eventArb: fc.Arbitrary<ProducerEvent> = fc
  .tuple(
    kindArb,
    fc.array(attrEntryArb, { maxLength: 5 }),
    fc.array(fc.string(), { maxLength: 3 }),
  )
  .map(([kind, attributes, causalPredecessorIds]) =>
    create(ProducerEventSchema, {
      id: "prop-event",
      kind,
      schemaVersion: "sentinel.model.v1",
      attributes,
      causalPredecessorIds,
    }),
  );

const specArb = fc
  .tuple(
    fc.array(kindArb, { maxLength: 3 }),
    fc.array(attrKeyArb, { maxLength: 5 }),
  )
  .map(([eventKinds, projectedAttributeKeys]) =>
    create(SpecificationFilterSchema, {
      specificationId: "prop-spec",
      specificationVersion: "1.0.0",
      eventMatch: create(EventMatchSchema, {
        eventKinds,
        projectedAttributeKeys,
        deliveryMode: 0,
      }),
    }),
  );

const filterArb: fc.Arbitrary<EventFilter> = fc
  .array(specArb, { maxLength: 5 })
  .map((specifications) =>
    create(EventFilterSchema, { epoch: 1n, specifications }),
  );

// Soundness invariant:
// For every ProducerEvent e and EventFilter f, and for every SpecificationFilter s in f
// that selects e (e.kind matches s.event_match.event_kinds), the projected event e' = applyFilter(e, f)
// satisfies: (a) e' is not null, (b) e'.kind === e.kind, (c) e'.causal_predecessor_ids === e.causal_predecessor_ids,
// and (d) every attribute a of e with a.key in s.event_match.projected_attribute_keys
// (or s's projection set is empty) is present in e'.attributes with its original value.

function specSelects(specKind: string, eventKinds: string[]): boolean {
  if (eventKinds.length === 0) return true;
  return eventKinds.includes(specKind);
}

describe("applyFilter soundness property (ADR-0006)", () => {
  it("no relevant cause or attribute is ever dropped", () => {
    fc.assert(
      fc.property(eventArb, filterArb, (event, filter) => {
        const result = applyFilter(event, filter);

        for (const spec of filter.specifications) {
          const match = spec.eventMatch;
          if (match === undefined) continue;
          if (!specSelects(event.kind, match.eventKinds)) continue;

          // (a) e' is not null
          expect(result).not.toBeNull();
          const ePrime = result!;

          // (b) e'.kind === e.kind
          expect(ePrime.kind).toBe(event.kind);

          // (c) e'.causal_predecessor_ids === e.causal_predecessor_ids
          expect(ePrime.causalPredecessorIds).toEqual(
            event.causalPredecessorIds,
          );

          // (d) every relevant attribute is preserved
          if (match.projectedAttributeKeys.length === 0) {
            // empty projection set → all attributes should be preserved
            expect(ePrime.attributes.length).toBe(event.attributes.length);
            for (const a of event.attributes) {
              const found = ePrime.attributes.find((e) => e.key === a.key);
              expect(found).toBeDefined();
            }
          } else {
            // check each projected key that exists in the event
            for (const key of match.projectedAttributeKeys) {
              const original = event.attributes.find((a) => a.key === key);
              if (original) {
                const found = ePrime.attributes.find((a) => a.key === key);
                expect(found).toBeDefined();
              }
            }
          }
        }

        // If no spec selects, result is null — sound (no spec depends on this event)
        const anySelects = filter.specifications.some((spec) => {
          const match = spec.eventMatch;
          if (match === undefined) return true;
          return specSelects(event.kind, match.eventKinds);
        });
        if (!anySelects) {
          expect(result).toBeNull();
        }
      }),
      PROPERTY_RUN_PARAMETERS,
    );
  });

  it("causal_predecessor_ids are always preserved when event is selected", () => {
    fc.assert(
      fc.property(eventArb, filterArb, (event, filter) => {
        const result = applyFilter(event, filter);
        if (result !== null) {
          expect(result.causalPredecessorIds).toEqual(
            event.causalPredecessorIds,
          );
        }
      }),
      PROPERTY_RUN_PARAMETERS,
    );
  });
});
