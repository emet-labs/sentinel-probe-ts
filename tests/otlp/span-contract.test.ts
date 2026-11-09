import { describe, it, expect } from "vitest";
import type { Link } from "@opentelemetry/api";
import { create } from "@bufbuild/protobuf";
import {
  Sensitivity,
  SequenceCoordinateSchema,
  SourceCapability,
} from "../../src/generated";
import {
  assertExportableProbeSpan,
  probeSpanAttributes,
  producerEventFromProbeSpan,
  ProbeSpanExportError,
  SpanIdPredecessorError,
  spanToEvent,
  type ProbeSpanFields,
} from "../../src/emission/span-to-event";
import { hrTimeToNanoseconds } from "../../src/util/int128";
import { int128ToBigint } from "../../src/util/int128";
import { makeSpan } from "./span-stub";

const fields: ProbeSpanFields = {
  eventId: "01f0c0ffee-charge",
  sequenceEpoch: 7n,
  sequenceNumber: 1n,
  schemaVersion: "sagashop-contract-v1",
  acknowledgedFilterEpoch: 1n,
  claimedSensitivity: Sensitivity.INTERNAL,
};

describe("probe span attributes", () => {
  it("stamps the #398 contract as span attributes", () => {
    const attributes = probeSpanAttributes(fields);
    expect(attributes["sentinel.event.id"]).toBe(fields.eventId);
    expect(attributes["sentinel.sequence.epoch"]).toBe(7);
    expect(attributes["sentinel.sequence.number"]).toBe(1);
    expect(attributes["sentinel.schema.version"]).toBe(fields.schemaVersion);
    expect(attributes["sentinel.acknowledged_filter_epoch"]).toBe(1);
    expect(attributes["sentinel.claimed_sensitivity"]).toBe(
      "SENSITIVITY_INTERNAL",
    );
    expect(attributes["sentinel.parent.event.id"]).toBeUndefined();
  });

  it("spanToEvent agrees with those attributes when the context disagrees", () => {
    const attributes = {
      ...probeSpanAttributes({
        ...fields,
        parentEventId: "01f0c0ffee-parent",
        claimedCapabilities: [SourceCapability.CAUSAL_EDGES],
      }),
      "sagashop.order.id": "order-1001",
      "sagashop.payment.status": "success",
    };
    const span = makeSpan({
      name: "sagashop.payment.charge.completed",
      attributes,
      startTime: [1700000000, 0],
    });
    const event = spanToEvent({
      span,
      eventId: "from-context",
      schemaVersion: "from-context",
      sequence: create(SequenceCoordinateSchema, { epoch: 99n, sequence: 99n }),
      acknowledgedEpoch: 99n,
      claimedSensitivity: Sensitivity.PUBLIC,
    });
    expect(event.id).toBe(fields.eventId);
    expect(event.schemaVersion).toBe(fields.schemaVersion);
    expect(event.sequence?.epoch).toBe(7n);
    expect(event.sequence?.sequence).toBe(1n);
    expect(event.acknowledgedFilterEpoch).toBe(1n);
    expect(event.kind).toBe("sagashop.payment.charge.completed");
    expect(event.claimedSensitivity).toBe(Sensitivity.INTERNAL);
    expect(event.claimedCapabilities).toEqual([SourceCapability.CAUSAL_EDGES]);
    expect(event.causalPredecessorIds).toEqual(["01f0c0ffee-parent"]);
    expect(event.attributes.map((entry) => entry.key)).toEqual([
      "sagashop.order.id",
      "sagashop.payment.status",
    ]);
    expect(event.occurrenceTime?.clockDomainId).toBe("unix");
    expect(event.occurrenceTime?.uncertaintyNanoseconds).toBe(0n);
    const nanos = event.occurrenceTime?.nanoseconds;
    expect(nanos).toBeDefined();
    if (nanos !== undefined) {
      expect(int128ToBigint(nanos)).toBe(hrTimeToNanoseconds(span.startTime));
    }
    expect(producerEventFromProbeSpan(span)).toEqual(event);
  });

  it("refuses a parent that would fall back to a span id", () => {
    const span = makeSpan({
      name: "sagashop.order.ship.requested",
      attributes: probeSpanAttributes(fields),
      parentSpanContext: {
        traceId: "ab".repeat(16),
        spanId: "ef".repeat(8),
        traceFlags: 1,
      },
    });
    expect(() => assertExportableProbeSpan(span)).toThrow(
      SpanIdPredecessorError,
    );
    try {
      assertExportableProbeSpan(span);
    } catch (error) {
      expect(error).toBeInstanceOf(SpanIdPredecessorError);
      if (error instanceof SpanIdPredecessorError) {
        expect(error.source).toBe("parent");
        expect(error.spanId).toBe("ef".repeat(8));
      }
    }
  });

  it("refuses a link that would fall back to a span id", () => {
    const link: Link = {
      context: {
        traceId: "ab".repeat(16),
        spanId: "11".repeat(8),
        traceFlags: 1,
      },
    };
    const span = makeSpan({
      name: "sagashop.order.ship.requested",
      attributes: probeSpanAttributes(fields),
      links: [link],
    });
    expect(() => producerEventFromProbeSpan(span)).toThrow(
      SpanIdPredecessorError,
    );
  });

  it("accepts a parent event id and does not substitute the span id", () => {
    const span = makeSpan({
      name: "sagashop.order.ship.requested",
      attributes: probeSpanAttributes({
        ...fields,
        eventId: "01f0c0ffee-ship",
        parentEventId: "01f0c0ffee-charge",
      }),
      parentSpanContext: {
        traceId: "ab".repeat(16),
        spanId: "ef".repeat(8),
        traceFlags: 1,
      },
    });
    const event = producerEventFromProbeSpan(span);
    expect(event.causalPredecessorIds).toEqual(["01f0c0ffee-charge"]);
    expect(event.causalPredecessorIds).not.toContain("ef".repeat(8));
  });

  it("refuses an unknown sentinel attribute and a non-finite double", () => {
    const unknown = makeSpan({
      name: "sagashop.order.ship.requested",
      attributes: {
        ...probeSpanAttributes(fields),
        "sentinel.not.a.contract": "no",
      },
    });
    expect(() => assertExportableProbeSpan(unknown)).toThrow(
      ProbeSpanExportError,
    );
    const infinite = makeSpan({
      name: "sagashop.order.ship.requested",
      attributes: {
        ...probeSpanAttributes(fields),
        rate: Number.POSITIVE_INFINITY,
      },
    });
    expect(() => assertExportableProbeSpan(infinite)).toThrow(
      ProbeSpanExportError,
    );
  });

  it("refuses unspecified sensitivity", () => {
    expect(() =>
      probeSpanAttributes({
        ...fields,
        claimedSensitivity: Sensitivity.UNSPECIFIED,
      }),
    ).toThrow(ProbeSpanExportError);
  });
});
