import { describe, it, expect } from "vitest";
import fc from "fast-check";
import type { Attributes, AttributeValue } from "@opentelemetry/api";
import { create } from "@bufbuild/protobuf";
import { Sensitivity, SequenceCoordinateSchema } from "../../src/generated";
import {
  probeSpanAttributes,
  producerEventFromProbeSpan,
  ProbeSpanExportError,
  spanToEvent,
  type ProbeSpanFields,
} from "../../src/emission/span-to-event";
import { makeSpan } from "./span-stub";

// Pinned like tests/filter/apply-filter.property.test.ts. No wall clock.
const PROPERTY_RUN_PARAMETERS = { seed: 0, numRuns: 200 } as const;

const textArb = fc
  .string({ minLength: 1, maxLength: 24 })
  .filter((value) => value.trim() === value && value.trim() !== "");

const domainKeyArb = textArb.filter((key) => !key.startsWith("sentinel."));

const finiteValueArb: fc.Arbitrary<AttributeValue> = fc.oneof(
  fc.string({ maxLength: 20 }),
  fc.boolean(),
  fc.integer({ min: -1000, max: 1000 }),
  fc.double({
    noNaN: true,
    noDefaultInfinity: true,
    min: -1_000_000,
    max: 1_000_000,
  }),
  fc.array(fc.string({ maxLength: 8 }), { maxLength: 3 }),
);

const domainArb = fc
  .array(fc.tuple(domainKeyArb, finiteValueArb), { maxLength: 5 })
  .map((entries) => {
    const attributes: Record<string, AttributeValue> = {};
    for (const [key, value] of entries) {
      attributes[key] = value;
    }
    return attributes;
  });

const sensitivityArb = fc.constantFrom(
  Sensitivity.PUBLIC,
  Sensitivity.INTERNAL,
  Sensitivity.CONFIDENTIAL,
  Sensitivity.RESTRICTED,
);

const fieldsArb: fc.Arbitrary<ProbeSpanFields> = fc
  .record({
    eventId: textArb,
    sequenceEpoch: fc.integer({ min: 0, max: 30 }),
    sequenceNumber: fc.integer({ min: 0, max: 30 }),
    schemaVersion: fc.constant("sagashop-contract-v1"),
    acknowledgedFilterEpoch: fc.integer({ min: 1, max: 8 }),
    claimedSensitivity: sensitivityArb,
    parentEventId: fc.option(textArb, { nil: undefined }),
  })
  .map((fields) => ({
    eventId: fields.eventId,
    sequenceEpoch: BigInt(fields.sequenceEpoch),
    sequenceNumber: BigInt(fields.sequenceNumber),
    schemaVersion: fields.schemaVersion,
    acknowledgedFilterEpoch: BigInt(fields.acknowledgedFilterEpoch),
    claimedSensitivity: fields.claimedSensitivity,
    parentEventId: fields.parentEventId,
  }))
  .filter((fields) => fields.parentEventId !== fields.eventId);

function uintAttribute(value: AttributeValue | undefined): bigint {
  expect(typeof value).toBe("number");
  if (typeof value !== "number") {
    throw new Error("contract integer was not a number");
  }
  return BigInt(value);
}

function agrees(attributes: Attributes, name: string): void {
  const span = makeSpan({ name, attributes, startTime: [1_700_000_000, 0] });
  const event = producerEventFromProbeSpan(span);
  const via = spanToEvent({
    span,
    eventId: "context-id-must-not-win",
    schemaVersion: "context-schema-must-not-win",
    sequence: create(SequenceCoordinateSchema, { epoch: 99n, sequence: 99n }),
    acknowledgedEpoch: 99n,
    claimedSensitivity: Sensitivity.PUBLIC,
  });
  expect(event).toEqual(via);
  expect(event.id).toBe(attributes["sentinel.event.id"]);
  expect(event.schemaVersion).toBe(attributes["sentinel.schema.version"]);
  expect(event.sequence?.epoch).toBe(
    uintAttribute(attributes["sentinel.sequence.epoch"]),
  );
  expect(event.sequence?.sequence).toBe(
    uintAttribute(attributes["sentinel.sequence.number"]),
  );
  expect(event.acknowledgedFilterEpoch).toBe(
    uintAttribute(attributes["sentinel.acknowledged_filter_epoch"]),
  );
  expect(event.kind).toBe(name);
  expect(
    event.attributes.every((entry) => !entry.key.startsWith("sentinel.")),
  ).toBe(true);
  expect(
    event.causalPredecessorIds.every(
      (id) => id.length !== 16 || id.includes("-"),
    ),
  ).toBe(true);
}

describe("probe span attribute maps", () => {
  it("converts a valid map to the ProducerEvent spanToEvent builds", () => {
    fc.assert(
      fc.property(fieldsArb, domainArb, (fields, domain) => {
        const attributes: Attributes = {
          ...probeSpanAttributes(fields),
          ...domain,
        };
        agrees(attributes, "sagashop.order.ship.requested");
        for (const [key, value] of Object.entries(domain)) {
          const found = producerEventFromProbeSpan(
            makeSpan({
              name: "sagashop.order.ship.requested",
              attributes,
            }),
          ).attributes.find((entry) => entry.key === key);
          expect(found).toBeDefined();
          if (typeof value === "string") {
            expect(found?.value?.value).toEqual({ case: "stringValue", value });
          } else if (typeof value === "boolean") {
            expect(found?.value?.value).toEqual({ case: "boolValue", value });
          } else if (typeof value === "number" && Number.isInteger(value)) {
            expect(found?.value?.value).toEqual({
              case: "integerValue",
              value: BigInt(value),
            });
          } else if (typeof value === "number") {
            expect(found?.value?.value).toEqual({ case: "doubleValue", value });
          } else if (Array.isArray(value)) {
            expect(found?.value?.value.case).toBe("arrayValue");
          }
        }
      }),
      PROPERTY_RUN_PARAMETERS,
    );
  });

  it("accepts a random map or rejects it, and an acceptance matches spanToEvent", () => {
    fc.assert(
      fc.property(
        fieldsArb,
        domainArb,
        fc.constantFrom(
          "valid",
          "missing",
          "unknown",
          "nan",
          "parent-span-id",
          "link-span-id",
        ),
        (fields, domain, defect) => {
          const attributes: Attributes = {
            ...probeSpanAttributes(fields),
            ...domain,
          };
          if (defect === "missing") {
            delete attributes["sentinel.event.id"];
          } else if (defect === "unknown") {
            attributes["sentinel.extra"] = "no";
          } else if (defect === "nan") {
            attributes["rate"] = Number.NaN;
          }
          const span = makeSpan({
            name: "sagashop.order.ship.requested",
            attributes,
            parentSpanContext:
              defect === "parent-span-id"
                ? {
                    traceId: "ab".repeat(16),
                    spanId: "ef".repeat(8),
                    traceFlags: 1,
                  }
                : undefined,
            links:
              defect === "link-span-id"
                ? [
                    {
                      context: {
                        traceId: "ab".repeat(16),
                        spanId: "11".repeat(8),
                        traceFlags: 1,
                      },
                    },
                  ]
                : [],
          });
          try {
            const event = producerEventFromProbeSpan(span);
            const via = spanToEvent({
              span,
              eventId: event.id,
              schemaVersion: event.schemaVersion,
              sequence: event.sequence,
              acknowledgedEpoch: event.acknowledgedFilterEpoch,
              claimedSensitivity: event.claimedSensitivity,
              claimedCapabilities: [...event.claimedCapabilities],
            });
            expect(via).toEqual(event);
            expect(event.causalPredecessorIds).not.toContain("ef".repeat(8));
            expect(event.causalPredecessorIds).not.toContain("11".repeat(8));
          } catch (error) {
            expect(error).toBeInstanceOf(ProbeSpanExportError);
          }
        },
      ),
      PROPERTY_RUN_PARAMETERS,
    );
  });
});
