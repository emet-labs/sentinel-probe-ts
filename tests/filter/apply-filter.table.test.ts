import { describe, it, expect } from "vitest";
import { create } from "@bufbuild/protobuf";
import {
  ProducerEventSchema,
  EventFilterSchema,
  SpecificationFilterSchema,
  EventMatchSchema,
  AttributeEntrySchema,
  AttributeValueSchema,
  DeliveryMode,
} from "../../src/generated";
import { applyFilter } from "../../src/filter/apply-filter";
import type {
  ProducerEvent,
  EventFilter,
  AttributeEntry,
} from "../../src/generated";

function attr(key: string, value: string): AttributeEntry {
  return create(AttributeEntrySchema, {
    key,
    value: create(AttributeValueSchema, {
      value: { case: "stringValue", value },
    }),
  });
}

function event(
  kind: string,
  attrs: AttributeEntry[],
  causalPredecessorIds: string[] = [],
): ProducerEvent {
  return create(ProducerEventSchema, {
    id: "test-event",
    kind,
    schemaVersion: "sentinel.model.v1",
    attributes: attrs,
    causalPredecessorIds,
  });
}

function spec(
  kinds: string[],
  keys: string[],
  deliveryMode: DeliveryMode = DeliveryMode.SHIP_ASYNC,
) {
  return create(SpecificationFilterSchema, {
    specificationId: "spec-1",
    specificationVersion: "1.0.0",
    eventMatch: create(EventMatchSchema, {
      eventKinds: kinds,
      projectedAttributeKeys: keys,
      deliveryMode,
    }),
  });
}

function filter(specs: ReturnType<typeof spec>[]): EventFilter {
  return create(EventFilterSchema, { epoch: 5n, specifications: specs });
}

describe("applyFilter table tests", () => {
  it("no specs select (kind mismatch) → null", () => {
    const e = event("transfer.initiated", [attr("amount", "100")]);
    const f = filter([spec(["approval.granted"], ["approver"])]);
    expect(applyFilter(e, f)).toBeNull();
  });

  it("kind matches single spec, project subset of attributes", () => {
    const e = event("approval.granted", [
      attr("approver", "alice"),
      attr("binding_id", "b-1"),
      attr("amount", "1000"),
    ]);
    const f = filter([spec(["approval.granted"], ["approver", "binding_id"])]);
    const result = applyFilter(e, f);
    expect(result).not.toBeNull();
    expect(result!.attributes).toHaveLength(2);
    expect(result!.attributes.map((a) => a.key)).toContain("approver");
    expect(result!.attributes.map((a) => a.key)).toContain("binding_id");
    expect(result!.attributes.map((a) => a.key)).not.toContain("amount");
  });

  it("selecting spec has empty projectedAttributeKeys → keep all attrs", () => {
    const e = event("approval.granted", [
      attr("approver", "alice"),
      attr("amount", "1000"),
    ]);
    const f = filter([spec(["approval.granted"], [])]);
    const result = applyFilter(e, f);
    expect(result).not.toBeNull();
    expect(result!.attributes).toHaveLength(2);
  });

  it("multiple selecting specs → union of projected keys", () => {
    const e = event("transfer.initiated", [
      attr("amount", "100"),
      attr("account", "acc-1"),
      attr("other", "x"),
    ]);
    const f = filter([
      spec(["transfer.initiated"], ["amount"]),
      spec([], ["account"]), // empty event_kinds matches all
    ]);
    const result = applyFilter(e, f);
    expect(result).not.toBeNull();
    const keys = result!.attributes.map((a) => a.key);
    expect(keys).toContain("amount");
    expect(keys).toContain("account");
    expect(keys).not.toContain("other");
  });

  it("one spec projects-all (empty keys), another projects subset → keep all (sound upward)", () => {
    const e = event("x", [attr("a", "1"), attr("b", "2")]);
    const f = filter([spec(["x"], []), spec(["x"], ["a"])]);
    const result = applyFilter(e, f);
    expect(result).not.toBeNull();
    expect(result!.attributes).toHaveLength(2);
  });

  it("empty filter (no specifications) → null", () => {
    const e = event("anything", [attr("k", "v")]);
    const f = filter([]);
    expect(applyFilter(e, f)).toBeNull();
  });

  it("event_kinds empty in a spec matches all kinds", () => {
    const e = event("anything", [attr("k", "v"), attr("drop", "x")]);
    const f = filter([spec([], ["k"])]);
    const result = applyFilter(e, f);
    expect(result).not.toBeNull();
    expect(result!.attributes).toHaveLength(1);
    expect(result!.attributes[0]!.key).toBe("k");
  });

  it("causal predecessors never trimmed even if not in projected keys", () => {
    const e = event("x", [attr("keep", "v")], ["pred-a", "pred-b"]);
    const f = filter([spec(["x"], [])]); // keep all attributes
    const result = applyFilter(e, f);
    expect(result).not.toBeNull();
    expect(result!.causalPredecessorIds).toEqual(["pred-a", "pred-b"]);
  });

  it("attribute with key not in any projection dropped", () => {
    const e = event("x", [attr("keep", "v"), attr("drop", "x")]);
    const f = filter([spec(["x"], ["keep"])]);
    const result = applyFilter(e, f);
    expect(result).not.toBeNull();
    expect(result!.attributes).toHaveLength(1);
    expect(result!.attributes[0]!.key).toBe("keep");
  });

  it("result preserves kind, id, schema_version, causal_predecessor_ids", () => {
    const e = event(
      "approval.granted",
      [attr("approver", "alice")],
      ["parent-1"],
    );
    const f = filter([spec(["approval.granted"], ["approver"])]);
    const result = applyFilter(e, f);
    expect(result).not.toBeNull();
    expect(result!.kind).toBe("approval.granted");
    expect(result!.id).toBe("test-event");
    expect(result!.schemaVersion).toBe("sentinel.model.v1");
    expect(result!.causalPredecessorIds).toEqual(["parent-1"]);
  });

  it("result preserves acknowledged_filter_epoch", () => {
    const e = create(ProducerEventSchema, {
      id: "evt",
      kind: "x",
      schemaVersion: "sentinel.model.v1",
      acknowledgedFilterEpoch: 42n,
      attributes: [attr("k", "v")],
    });
    const f = filter([spec(["x"], ["k"])]);
    const result = applyFilter(e, f);
    expect(result).not.toBeNull();
    expect(result!.acknowledgedFilterEpoch).toBe(42n);
  });
});
