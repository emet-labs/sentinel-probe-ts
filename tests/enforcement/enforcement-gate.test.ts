import { describe, it, expect } from "vitest";
import { create } from "@bufbuild/protobuf";
import {
  ProducerEventSchema,
  EventFilterSchema,
  SpecificationFilterSchema,
  EventMatchSchema,
} from "../../src/generated";
import {
  DecisionAction,
  DeliveryMode,
  FailMode,
  EvaluationMode,
  Readiness,
  UnresolvedReason,
} from "../../src/generated";
import {
  enforcementGate,
  type EnforcementGateDeps,
} from "../../src/enforcement/enforcement-gate";
import { createMockDecideServer, makeResponse } from "./mock-decide-server";
import type {
  EventFilter,
  ProducerEvent,
  SpecificationFilter,
} from "../../src/generated";

function makeEvent(kind: string): ProducerEvent {
  return create(ProducerEventSchema, {
    id: "evt-1",
    kind,
    schemaVersion: "sentinel.model.v1",
  });
}

function makeSpec(
  kinds: string[],
  failMode: FailMode,
  deliveryMode: DeliveryMode,
  specId = "spec-1",
): SpecificationFilter {
  return create(SpecificationFilterSchema, {
    specificationId: specId,
    specificationVersion: "1.0.0",
    eventMatch: create(EventMatchSchema, {
      eventKinds: kinds,
      projectedAttributeKeys: [],
      deliveryMode,
    }),
    failMode,
    evaluationMode: EvaluationMode.ENFORCE,
    readiness: Readiness.ACTIVE,
    latencyBudgetNanoseconds: 10_000n,
  });
}

function makeFilter(epoch: bigint, specs: SpecificationFilter[]): EventFilter {
  return create(EventFilterSchema, { epoch, specifications: specs });
}

function makeDeps(
  mock: ReturnType<typeof createMockDecideServer>,
  nowNs: bigint,
  acceptedFailModeFor?: (spec: SpecificationFilter) => FailMode,
): EnforcementGateDeps {
  return {
    decide: (req) => mock.decide(req),
    nowMonotonicNs: () => nowNs,
    acceptedFailModeFor: acceptedFailModeFor ?? (() => FailMode.OPEN),
  };
}

describe("enforcementGate", () => {
  const opts = {
    sourceHandle: "gateway.tool-calls",
    requestId: "req-1",
    idempotencyKey: "idem-1",
  };
  const epoch = 5n;
  const askBlockSpec = makeSpec(
    ["transfer.initiated"],
    FailMode.OPEN,
    DeliveryMode.ASK_AND_BLOCK,
  );
  const closedAskBlockSpec = makeSpec(
    ["transfer.initiated"],
    FailMode.CLOSED,
    DeliveryMode.ASK_AND_BLOCK,
  );
  const shipAsyncSpec = makeSpec(
    ["transfer.initiated"],
    FailMode.OPEN,
    DeliveryMode.SHIP_ASYNC,
  );

  it("permit", async () => {
    const mock = createMockDecideServer({
      response: makeResponse(DecisionAction.PERMIT),
    });
    const result = await enforcementGate(
      makeEvent("transfer.initiated"),
      makeFilter(epoch, [askBlockSpec]),
      10_000n,
      makeDeps(mock, 0n),
      opts,
    );
    expect(result.kind).toBe("permit");
    expect(result.filterEpoch).toBe(epoch);
  });

  it("deny", async () => {
    const mock = createMockDecideServer({
      response: makeResponse(DecisionAction.DENY),
    });
    const result = await enforcementGate(
      makeEvent("transfer.initiated"),
      makeFilter(epoch, [askBlockSpec]),
      10_000n,
      makeDeps(mock, 0n),
      opts,
    );
    expect(result.kind).toBe("deny");
  });

  it("defer with budget remaining", async () => {
    const mock = createMockDecideServer({
      response: makeResponse(DecisionAction.DEFER),
    });
    const result = await enforcementGate(
      makeEvent("transfer.initiated"),
      makeFilter(epoch, [askBlockSpec]),
      10_000n,
      makeDeps(mock, 0n),
      opts,
    );
    expect(result.kind).toBe("defer");
  });

  it("defer budget exhausted, fail-open", async () => {
    const mock = createMockDecideServer({
      response: makeResponse(DecisionAction.DEFER),
    });
    const result = await enforcementGate(
      makeEvent("transfer.initiated"),
      makeFilter(epoch, [askBlockSpec]),
      10_000n,
      makeDeps(mock, 10_000n),
      opts,
    );
    expect(result.kind).toBe("fail-open-permit");
  });

  it("defer budget exhausted, fail-closed contracted", async () => {
    const mock = createMockDecideServer({
      response: makeResponse(DecisionAction.DEFER),
    });
    const result = await enforcementGate(
      makeEvent("transfer.initiated"),
      makeFilter(epoch, [closedAskBlockSpec]),
      10_000n,
      makeDeps(mock, 10_000n, () => FailMode.CLOSED),
      opts,
    );
    expect(result.kind).toBe("fail-closed-deny");
  });

  it("transport throws, fail-open default", async () => {
    const mock = createMockDecideServer({
      throw: new Error("connection refused"),
    });
    const result = await enforcementGate(
      makeEvent("transfer.initiated"),
      makeFilter(epoch, [askBlockSpec]),
      10_000n,
      makeDeps(mock, 0n),
      opts,
    );
    expect(result.kind).toBe("fail-open-permit");
  });

  it("transport throws, fail-closed contracted", async () => {
    const mock = createMockDecideServer({
      throw: new Error("connection refused"),
    });
    const result = await enforcementGate(
      makeEvent("transfer.initiated"),
      makeFilter(epoch, [closedAskBlockSpec]),
      10_000n,
      makeDeps(mock, 0n, () => FailMode.CLOSED),
      opts,
    );
    expect(result.kind).toBe("fail-closed-deny");
  });

  it("fail-closed declared but no contract accepted → downgrade to fail-open", async () => {
    const mock = createMockDecideServer({
      throw: new Error("connection refused"),
    });
    const result = await enforcementGate(
      makeEvent("transfer.initiated"),
      makeFilter(epoch, [closedAskBlockSpec]),
      10_000n,
      makeDeps(mock, 0n, () => FailMode.OPEN), // declared CLOSED but contract not accepted
      opts,
    );
    expect(result.kind).toBe("fail-open-permit");
  });

  it("S3 aggregate: mixed fail modes, transport error → fail-closed wins", async () => {
    const mock = createMockDecideServer({
      throw: new Error("connection refused"),
    });
    const openSpec = makeSpec(
      ["transfer.initiated"],
      FailMode.OPEN,
      DeliveryMode.ASK_AND_BLOCK,
      "open-spec",
    );
    const closedSpec = makeSpec(
      ["transfer.initiated"],
      FailMode.CLOSED,
      DeliveryMode.ASK_AND_BLOCK,
      "closed-spec",
    );
    const result = await enforcementGate(
      makeEvent("transfer.initiated"),
      makeFilter(epoch, [openSpec, closedSpec]),
      10_000n,
      makeDeps(mock, 0n, (spec) =>
        spec.specificationId === "closed-spec"
          ? FailMode.CLOSED
          : FailMode.OPEN,
      ),
      opts,
    );
    expect(result.kind).toBe("fail-closed-deny");
  });

  it("no enforcing (ship-async) specs → permit (no-op)", async () => {
    const mock = createMockDecideServer();
    const result = await enforcementGate(
      makeEvent("transfer.initiated"),
      makeFilter(epoch, [shipAsyncSpec]),
      10_000n,
      makeDeps(mock, 0n),
      opts,
    );
    expect(result.kind).toBe("permit");
    expect(mock.callCount).toBe(0);
  });

  it("S7: budget exhausted before call → applies fail mode without calling decide", async () => {
    const mock = createMockDecideServer({
      response: makeResponse(DecisionAction.PERMIT),
    });
    const result = await enforcementGate(
      makeEvent("transfer.initiated"),
      makeFilter(epoch, [askBlockSpec]),
      10_000n,
      makeDeps(mock, 10_000n),
      opts,
    );
    expect(result.kind).toBe("fail-open-permit");
    expect(mock.callCount).toBe(0);
  });

  it("DecisionAction.UNSPECIFIED → applies fail mode (not a blind permit)", async () => {
    const mock = createMockDecideServer({
      response: makeResponse(DecisionAction.UNSPECIFIED),
    });
    const result = await enforcementGate(
      makeEvent("transfer.initiated"),
      makeFilter(epoch, [askBlockSpec]),
      10_000n,
      makeDeps(mock, 0n),
      opts,
    );
    expect(result.kind).toBe("fail-open-permit");
  });

  it("S4: monotonic budget via injected clock", async () => {
    const mock = createMockDecideServer({
      response: makeResponse(DecisionAction.PERMIT),
    });
    const nowNs = 5000n;
    const deadline = 10_000n;
    await enforcementGate(
      makeEvent("transfer.initiated"),
      makeFilter(epoch, [askBlockSpec]),
      deadline,
      makeDeps(mock, nowNs),
      opts,
    );
    expect(mock.lastRequest?.remainingTransportBudgetNanoseconds).toBe(5000n);
  });

  it("uses the Specification budget when caller deadline is undefined", async () => {
    const mock = createMockDecideServer({
      response: makeResponse(DecisionAction.PERMIT),
    });
    const result = await enforcementGate(
      makeEvent("transfer.initiated"),
      makeFilter(epoch, [askBlockSpec]),
      undefined,
      makeDeps(mock, 0n),
      opts,
    );
    expect(result.kind).toBe("permit");
    expect(mock.lastRequest?.remainingTransportBudgetNanoseconds).toBe(10_000n);
  });

  it("S6: no budget, transport error, fail-open", async () => {
    const mock = createMockDecideServer({ throw: new Error("timeout") });
    const result = await enforcementGate(
      makeEvent("transfer.initiated"),
      makeFilter(epoch, [askBlockSpec]),
      undefined,
      makeDeps(mock, 0n),
      opts,
    );
    expect(result.kind).toBe("fail-open-permit");
  });

  it("S5: no filter held → no-filter (fail-open), no decide call", async () => {
    const mock = createMockDecideServer();
    const result = await enforcementGate(
      makeEvent("transfer.initiated"),
      undefined,
      10_000n,
      makeDeps(mock, 0n),
      opts,
    );
    expect(result.kind).toBe("no-filter");
    expect(result.filterEpoch).toBeUndefined();
    expect(mock.callCount).toBe(0);
  });

  it("S5: filter held, epoch unset → no-filter (fail-open)", async () => {
    const mock = createMockDecideServer();
    const filterNoEpoch = create(EventFilterSchema, {
      specifications: [askBlockSpec],
    });
    const result = await enforcementGate(
      makeEvent("transfer.initiated"),
      filterNoEpoch,
      10_000n,
      makeDeps(mock, 0n),
      opts,
    );
    expect(result.kind).toBe("no-filter");
    expect(mock.callCount).toBe(0);
  });

  it("idempotency key flows through to DecideRequest", async () => {
    const mock = createMockDecideServer({
      response: makeResponse(DecisionAction.PERMIT),
    });
    await enforcementGate(
      makeEvent("transfer.initiated"),
      makeFilter(epoch, [askBlockSpec]),
      10_000n,
      makeDeps(mock, 0n),
      { ...opts, idempotencyKey: "idem-key-42" },
    );
    expect(mock.lastRequest?.idempotencyKey).toBe("idem-key-42");
  });

  it("filterEpoch audited in every outcome", async () => {
    const mock = createMockDecideServer({
      response: makeResponse(DecisionAction.PERMIT),
    });
    const result = await enforcementGate(
      makeEvent("transfer.initiated"),
      makeFilter(42n, [askBlockSpec]),
      10_000n,
      makeDeps(mock, 0n),
      opts,
    );
    expect(result.filterEpoch).toBe(42n);
  });

  it("G5: unresolved reason surfaced in SpecificationDecision", async () => {
    const mock = createMockDecideServer({
      response: makeResponse(DecisionAction.DEFER, [
        {
          specificationId: "spec-1",
          specificationVersion: "1.0.0",
          action: DecisionAction.DEFER,
          failMode: FailMode.OPEN,
          unresolvedReason: UnresolvedReason.EVIDENCE_GAP,
        },
      ]),
    });
    const result = await enforcementGate(
      makeEvent("transfer.initiated"),
      makeFilter(epoch, [askBlockSpec]),
      10_000n,
      makeDeps(mock, 0n),
      opts,
    );
    expect(result.kind).toBe("defer");
  });

  it.each([
    [EvaluationMode.SHADOW, Readiness.ACTIVE],
    [EvaluationMode.DETECT, Readiness.ACTIVE],
    [EvaluationMode.ENFORCE, Readiness.WARMING],
  ])("excludes inactive mode/readiness %s/%s", async (mode, readiness) => {
    const mock = createMockDecideServer();
    const spec = makeSpec(
      ["transfer.initiated"],
      FailMode.CLOSED,
      DeliveryMode.ASK_AND_BLOCK,
    );
    spec.evaluationMode = mode;
    spec.readiness = readiness;
    const result = await enforcementGate(
      makeEvent("transfer.initiated"),
      makeFilter(epoch, [spec]),
      undefined,
      makeDeps(mock, 0n, () => FailMode.CLOSED),
      opts,
    );
    expect(result.kind).toBe("permit");
    expect(mock.callCount).toBe(0);
  });

  it("treats a missing eligible budget as exhausted without reading clock or deciding", async () => {
    const mock = createMockDecideServer();
    const spec = makeSpec(
      ["transfer.initiated"],
      FailMode.OPEN,
      DeliveryMode.ASK_AND_BLOCK,
    );
    spec.latencyBudgetNanoseconds = undefined;
    let clockCalls = 0;
    const deps = makeDeps(mock, 0n);
    deps.nowMonotonicNs = () => {
      clockCalls++;
      return 0n;
    };
    const result = await enforcementGate(
      makeEvent("transfer.initiated"),
      makeFilter(epoch, [spec]),
      undefined,
      deps,
      opts,
    );
    expect(result.kind).toBe("fail-open-permit");
    expect(clockCalls).toBe(0);
    expect(mock.callCount).toBe(0);
  });
});
