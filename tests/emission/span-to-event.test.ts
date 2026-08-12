import { describe, it, expect } from "vitest";
import type { ReadableSpan } from "@opentelemetry/sdk-trace-base";
import type {
  Attributes,
  SpanContext as OtelSpanContext,
  Link,
} from "@opentelemetry/api";
import {
  spanToEvent,
  type SpanContext,
} from "../../src/emission/span-to-event";

// Build a minimal ReadableSpan stub for testing.
// resource/instrumentationScope are not used by spanToEvent — stubbed with empty objects.
/* eslint-disable @typescript-eslint/no-unsafe-type-assertion */
function makeSpan(opts: {
  name: string;
  attributes?: Attributes;
  startTime?: [number, number];
  links?: Link[];
  parentSpanContext?: OtelSpanContext;
}): ReadableSpan {
  return {
    name: opts.name,
    kind: 0,
    spanContext: () => ({
      traceId: "t".repeat(32),
      spanId: "s".repeat(16),
      traceFlags: 0,
    }),
    parentSpanContext: opts.parentSpanContext,
    startTime: opts.startTime ?? [1700000000, 0],
    endTime: [1700000001, 0],
    status: { code: 0 },
    attributes: opts.attributes ?? {},
    links: opts.links ?? [],
    events: [],
    duration: [1, 0],
    ended: true,
    resource: {} as never,
    instrumentationScope: {} as never,
    droppedAttributesCount: 0,
    droppedEventsCount: 0,
    droppedLinksCount: 0,
  } as ReadableSpan;
}

function makeCtx(
  span: ReadableSpan,
  overrides: Partial<SpanContext> = {},
): SpanContext {
  return {
    span,
    schemaVersion: "sentinel.model.v1",
    eventId: "evt-uuid-1",
    ...overrides,
  };
}

describe("spanToEvent", () => {
  it("maps span.name to ProducerEvent.kind", () => {
    const span = makeSpan({ name: "approval.granted" });
    const event = spanToEvent(makeCtx(span));
    expect(event.kind).toBe("approval.granted");
  });

  it("maps eventId to ProducerEvent.id", () => {
    const span = makeSpan({ name: "test" });
    const event = spanToEvent(makeCtx(span, { eventId: "uuid-123" }));
    expect(event.id).toBe("uuid-123");
  });

  it("maps schemaVersion", () => {
    const span = makeSpan({ name: "test" });
    const event = spanToEvent(
      makeCtx(span, { schemaVersion: "sentinel.model.v1" }),
    );
    expect(event.schemaVersion).toBe("sentinel.model.v1");
  });

  it("stamps acknowledged_filter_epoch", () => {
    const span = makeSpan({ name: "test" });
    const event = spanToEvent(makeCtx(span, { acknowledgedEpoch: 42n }));
    expect(event.acknowledgedFilterEpoch).toBe(42n);
  });

  it("maps string attributes to string_value", () => {
    const span = makeSpan({
      name: "test",
      attributes: { approver: "alice", amount: "100" },
    });
    const event = spanToEvent(makeCtx(span));
    const approver = event.attributes.find((a) => a.key === "approver");
    expect(approver?.value?.value).toEqual({
      case: "stringValue",
      value: "alice",
    });
  });

  it("maps boolean attributes to bool_value", () => {
    const span = makeSpan({ name: "test", attributes: { approved: true } });
    const event = spanToEvent(makeCtx(span));
    const attr = event.attributes.find((a) => a.key === "approved");
    expect(attr?.value?.value).toEqual({ case: "boolValue", value: true });
  });

  it("maps integer numbers to integer_value (bigint)", () => {
    const span = makeSpan({ name: "test", attributes: { count: 42 } });
    const event = spanToEvent(makeCtx(span));
    const attr = event.attributes.find((a) => a.key === "count");
    expect(attr?.value?.value).toEqual({ case: "integerValue", value: 42n });
  });

  it("maps double numbers to double_value", () => {
    const span = makeSpan({ name: "test", attributes: { rate: 3.14 } });
    const event = spanToEvent(makeCtx(span));
    const attr = event.attributes.find((a) => a.key === "rate");
    expect(attr?.value?.value).toEqual({ case: "doubleValue", value: 3.14 });
  });

  it("maps Uint8Array to bytes_value (S2)", () => {
    const bytes = new Uint8Array([1, 2, 3]);
    const attrs: Record<string, unknown> = { payload: bytes };
    const span = makeSpan({
      name: "test",
      attributes: attrs as Attributes,
    });
    const event = spanToEvent(makeCtx(span));
    const attr = event.attributes.find((a) => a.key === "payload");
    expect(attr?.value?.value?.case).toBe("bytesValue");
    if (attr?.value?.value?.case === "bytesValue") {
      expect(attr.value.value.value).toEqual(bytes);
    }
  });

  it("maps array attributes to array_value", () => {
    const span = makeSpan({ name: "test", attributes: { tags: ["a", "b"] } });
    const event = spanToEvent(makeCtx(span));
    const attr = event.attributes.find((a) => a.key === "tags");
    expect(attr?.value?.value?.case).toBe("arrayValue");
    const arr = attr?.value?.value;
    if (arr?.case === "arrayValue") {
      expect(arr.value.values).toHaveLength(2);
    }
  });

  it("maps empty array to array_value with empty values", () => {
    const span = makeSpan({ name: "test", attributes: { empty: [] } });
    const event = spanToEvent(makeCtx(span));
    const attr = event.attributes.find((a) => a.key === "empty");
    expect(attr?.value?.value?.case).toBe("arrayValue");
  });

  it("skips null/undefined attribute values", () => {
    const span = makeSpan({
      name: "test",
      attributes: { keep: "yes", drop: undefined },
    });
    const event = spanToEvent(makeCtx(span));
    expect(event.attributes.find((a) => a.key === "keep")).toBeDefined();
    expect(event.attributes.find((a) => a.key === "drop")).toBeUndefined();
  });

  it("excludes reserved sentinel.event.id from ProducerEvent.attributes", () => {
    const span = makeSpan({
      name: "test",
      attributes: { "sentinel.event.id": "evt-uuid-1", "domain.key": "value" },
    });
    const event = spanToEvent(makeCtx(span));
    expect(
      event.attributes.find((a) => a.key === "sentinel.event.id"),
    ).toBeUndefined();
    expect(event.attributes.find((a) => a.key === "domain.key")).toBeDefined();
  });

  it("excludes reserved sentinel.parent.event.id from ProducerEvent.attributes", () => {
    const span = makeSpan({
      name: "test",
      attributes: {
        "sentinel.parent.event.id": "parent-uuid",
        "domain.key": "value",
      },
    });
    const event = spanToEvent(makeCtx(span));
    expect(
      event.attributes.find((a) => a.key === "sentinel.parent.event.id"),
    ).toBeUndefined();
  });
});

describe("spanToEvent causal predecessors (B3)", () => {
  it("reads parent event id from sentinel.parent.event.id attribute", () => {
    const span = makeSpan({
      name: "child",
      attributes: { "sentinel.parent.event.id": "parent-evt-id" },
    });
    const event = spanToEvent(makeCtx(span, { eventId: "child-evt-id" }));
    expect(event.causalPredecessorIds).toContain("parent-evt-id");
  });

  it("reads link predecessor from link.attributes[sentinel.event.id]", () => {
    const link: Link = {
      context: {
        traceId: "t".repeat(32),
        spanId: "l1".padEnd(16, "0"),
        traceFlags: 0,
      },
      attributes: { "sentinel.event.id": "third-evt-id" },
    };
    const span = makeSpan({
      name: "child",
      attributes: { "sentinel.parent.event.id": "parent-evt-id" },
      links: [link],
    });
    const event = spanToEvent(makeCtx(span, { eventId: "child-evt-id" }));
    expect(event.causalPredecessorIds).toEqual([
      "parent-evt-id",
      "third-evt-id",
    ]);
  });

  it("parent + link produce [parent_id, third_id] — exactly the joinable edges", () => {
    const parentSpanId = "p".repeat(16);
    const parentCtx: OtelSpanContext = {
      traceId: "t".repeat(32),
      spanId: parentSpanId,
      traceFlags: 0,
    };
    const link: Link = {
      context: {
        traceId: "t".repeat(32),
        spanId: "l1".padEnd(16, "0"),
        traceFlags: 0,
      },
      attributes: { "sentinel.event.id": "third-evt-id" },
    };
    const span = makeSpan({
      name: "child",
      attributes: { "sentinel.parent.event.id": "parent-evt-id" },
      links: [link],
      parentSpanContext: parentCtx,
    });
    const event = spanToEvent(makeCtx(span, { eventId: "child-evt-id" }));
    expect(event.causalPredecessorIds).toEqual([
      "parent-evt-id",
      "third-evt-id",
    ]);
  });

  it("falls back to spanId hex when sentinel.event.id is missing from link (malformed producer) and calls onMalformedLink", () => {
    const linkSpanId = "ab".padEnd(16, "0");
    const link: Link = {
      context: { traceId: "t".repeat(32), spanId: linkSpanId, traceFlags: 0 },
    };
    const span = makeSpan({ name: "child", links: [link] });
    const malformed: { source: string; spanId: string }[] = [];
    const event = spanToEvent(
      makeCtx(span, {
        onMalformedLink: (source, spanId) => malformed.push({ source, spanId }),
      }),
    );
    expect(event.causalPredecessorIds).toContain(linkSpanId);
    expect(malformed).toHaveLength(1);
    expect(malformed[0]!.source).toBe("link");
    expect(malformed[0]!.spanId).toBe(linkSpanId);
  });

  it("falls back to parent spanId when sentinel.parent.event.id is absent and calls onMalformedLink", () => {
    const parentSpanId = "parent123".padEnd(16, "0");
    const span = makeSpan({
      name: "child",
      parentSpanContext: {
        traceId: "t".repeat(32),
        spanId: parentSpanId,
        traceFlags: 0,
      },
    });
    const malformed: { source: string; spanId: string }[] = [];
    const event = spanToEvent(
      makeCtx(span, {
        onMalformedLink: (source, spanId) => malformed.push({ source, spanId }),
      }),
    );
    expect(event.causalPredecessorIds).toContain(parentSpanId);
    expect(malformed).toHaveLength(1);
    expect(malformed[0]!.source).toBe("parent");
    expect(malformed[0]!.spanId).toBe(parentSpanId);
  });

  it("falls back to parentSpanContext.spanId when sentinel.parent.event.id is absent", () => {
    const parentSpanId = "parent123".padEnd(16, "0");
    const span = makeSpan({
      name: "child",
      parentSpanContext: {
        traceId: "t".repeat(32),
        spanId: parentSpanId,
        traceFlags: 0,
      },
    });
    const event = spanToEvent(makeCtx(span));
    expect(event.causalPredecessorIds).toContain(parentSpanId);
  });

  it("no parent and no links → empty causal_predecessor_ids", () => {
    const span = makeSpan({ name: "root" });
    const event = spanToEvent(makeCtx(span));
    expect(event.causalPredecessorIds).toEqual([]);
  });
});
