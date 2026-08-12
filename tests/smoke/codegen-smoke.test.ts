import { describe, it, expect } from "vitest";
import { create } from "@bufbuild/protobuf";
import {
  type ProducerEvent,
  ProducerEventSchema,
  SentinelDecisionService,
  SourceTier,
  DecisionAction,
  FailMode,
  DeliveryMode,
} from "../../src/generated";

describe("codegen smoke test", () => {
  it("imports and constructs a ProducerEvent from generated types", () => {
    const event = create(ProducerEventSchema, {
      id: "test-event-id",
      kind: "approval.granted",
      schemaVersion: "sentinel.model.v1",
    });
    expect(event.id).toBe("test-event-id");
    expect(event.kind).toBe("approval.granted");
    expect(event.schemaVersion).toBe("sentinel.model.v1");
    expect(event.attributes).toEqual([]);
    expect(event.causalPredecessorIds).toEqual([]);
  });

  it("SentinelDecisionService descriptor is exported (service codegen works)", () => {
    expect(SentinelDecisionService).toBeDefined();
    expect(SentinelDecisionService.typeName).toBe(
      "sentinel.probe.v1.SentinelDecisionService",
    );
    // @bufbuild/protobuf v2 exposes the method map via `method` (singular).
    expect(SentinelDecisionService.method.decide).toBeDefined();
    expect(SentinelDecisionService.method.decide.methodKind).toBe("unary");
  });

  it("enums use prefix-stripped namespaced form (B2)", () => {
    expect(SourceTier.ANCHOR).toBe(1);
    expect(SourceTier.CONTRIBUTING).toBe(2);
    expect(FailMode.OPEN).toBe(1);
    expect(FailMode.CLOSED).toBe(2);
    expect(DeliveryMode.ASK_AND_BLOCK).toBe(2);
    expect(DecisionAction.PERMIT).toBe(1);
    expect(DecisionAction.DENY).toBe(2);
    expect(DecisionAction.DEFER).toBe(3);
  });

  it("ProducerEvent type is usable as a type annotation", () => {
    const event: ProducerEvent = create(ProducerEventSchema, {
      id: "x",
      kind: "k",
    });
    expect(event.id).toBe("x");
  });
});
