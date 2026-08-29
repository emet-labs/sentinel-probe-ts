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

  it("effective budget is the minimum across multiple eligible Specifications", async () => {
    const mock = createMockDecideServer({
      response: makeResponse(DecisionAction.PERMIT),
    });
    const specA = makeSpec(
      ["transfer.initiated"],
      FailMode.OPEN,
      DeliveryMode.ASK_AND_BLOCK,
      "spec-a",
    );
    specA.latencyBudgetNanoseconds = 50_000n;
    const specB = makeSpec(
      ["transfer.initiated"],
      FailMode.OPEN,
      DeliveryMode.ASK_AND_BLOCK,
      "spec-b",
    );
    specB.latencyBudgetNanoseconds = 8_000n;
    const specC = makeSpec(
      ["transfer.initiated"],
      FailMode.OPEN,
      DeliveryMode.ASK_AND_BLOCK,
      "spec-c",
    );
    specC.latencyBudgetNanoseconds = 20_000n;
    const result = await enforcementGate(
      makeEvent("transfer.initiated"),
      makeFilter(epoch, [specA, specB, specC]),
      undefined,
      makeDeps(mock, 0n),
      opts,
    );
    expect(result.kind).toBe("permit");
    expect(mock.lastRequest?.remainingTransportBudgetNanoseconds).toBe(8_000n);
  });

  it("DEFER is gated by the minimum eligible Specification budget, not the largest", async () => {
    const mock = createMockDecideServer({
      response: makeResponse(DecisionAction.DEFER),
    });
    const specA = makeSpec(
      ["transfer.initiated"],
      FailMode.OPEN,
      DeliveryMode.ASK_AND_BLOCK,
      "spec-a",
    );
    specA.latencyBudgetNanoseconds = 20_000n;
    const specB = makeSpec(
      ["transfer.initiated"],
      FailMode.OPEN,
      DeliveryMode.ASK_AND_BLOCK,
      "spec-b",
    );
    specB.latencyBudgetNanoseconds = 5_000n;
    // The clock advances, between entry and the post-response check, past the
    // smaller (5_000n) budget but not past the larger (20_000n) one. If the gate
    // picked the max instead of the min, this would still read "budget remaining"
    // and return defer instead of timing out.
    let calls = 0;
    const deps = makeDeps(mock, 0n);
    deps.nowMonotonicNs = () => {
      calls++;
      return calls <= 2 ? 0n : 5_000n;
    };
    const result = await enforcementGate(
      makeEvent("transfer.initiated"),
      makeFilter(epoch, [specA, specB]),
      undefined,
      deps,
      opts,
    );
    expect(result.kind).toBe("fail-open-permit");
    if (result.kind === "fail-open-permit") {
      expect(result.reason).toBe("defer-budget-exhausted");
    }
  });

  it("a smaller caller deadline still bounds the minimum Specification budget", async () => {
    const mock = createMockDecideServer({
      response: makeResponse(DecisionAction.PERMIT),
    });
    const specA = makeSpec(
      ["transfer.initiated"],
      FailMode.OPEN,
      DeliveryMode.ASK_AND_BLOCK,
      "spec-a",
    );
    specA.latencyBudgetNanoseconds = 50_000n;
    const specB = makeSpec(
      ["transfer.initiated"],
      FailMode.OPEN,
      DeliveryMode.ASK_AND_BLOCK,
      "spec-b",
    );
    specB.latencyBudgetNanoseconds = 20_000n;
    const result = await enforcementGate(
      makeEvent("transfer.initiated"),
      makeFilter(epoch, [specA, specB]),
      3_000n, // caller deadline is tighter than either Specification's budget
      makeDeps(mock, 0n),
      opts,
    );
    expect(result.kind).toBe("permit");
    expect(mock.lastRequest?.remainingTransportBudgetNanoseconds).toBe(3_000n);
  });

  it("without a caller deadline, DEFER still times out once the Specification budget is exhausted", async () => {
    const mock = createMockDecideServer({
      response: makeResponse(DecisionAction.DEFER),
    });
    // No caller deadline is passed at all: the Specification's own budget must be
    // enough, on its own, to eventually time out a DEFER. The clock starts at 0 (so
    // the pre-call budget check passes and the ask happens) and has advanced past the
    // Specification's 10_000n budget by the time the post-response check runs.
    let calls = 0;
    const deps = makeDeps(mock, 0n);
    deps.nowMonotonicNs = () => {
      calls++;
      return calls <= 2 ? 0n : 10_000n;
    };
    const result = await enforcementGate(
      makeEvent("transfer.initiated"),
      makeFilter(epoch, [askBlockSpec]),
      undefined,
      deps,
      opts,
    );
    expect(result.kind).toBe("fail-open-permit");
    if (result.kind === "fail-open-permit") {
      expect(result.reason).toBe("defer-budget-exhausted");
    }
    expect(mock.callCount).toBe(1);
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

  // A present-but-throwing monotonic clock propagates out of the gate. It is a caller bug,
  // not a runtime condition the gate degrades around, so it surfaces loudly rather than being
  // laundered into a fail-mode outcome (maintainer ruling on #123, reversing an earlier
  // catch-and-degrade plan). The other five SDKs already behave this way; these tests are the
  // executable record that TypeScript now does too. A *missing* clock callable is a separate
  // case that still degrades — covered last.
  //
  // The clock is read at exactly three sites: the anchor, the pre-call remaining budget, and
  // the post-DEFER re-check. `failingClockAt(n)` answers the first n-1 reads and throws on the
  // nth, plus the call counter so a test can pin how many reads happened.
  function failingClockAt(failOn: number, value = 0n) {
    const state = { calls: 0 };
    const clock = (): bigint => {
      state.calls++;
      if (state.calls === failOn) throw new Error("clock hardware fault");
      return value;
    };
    return { clock, state };
  }

  it("clock throw at the anchor read propagates, no decide call", async () => {
    const mock = createMockDecideServer({
      response: makeResponse(DecisionAction.PERMIT),
    });
    const { clock, state } = failingClockAt(1);
    const deps = makeDeps(mock, 0n);
    deps.nowMonotonicNs = clock;
    await expect(
      enforcementGate(
        makeEvent("transfer.initiated"),
        makeFilter(epoch, [askBlockSpec]),
        10_000n,
        deps,
        opts,
      ),
    ).rejects.toThrow("clock hardware fault");
    expect(state.calls).toBe(1);
    expect(mock.callCount).toBe(0);
  });

  it("clock throw at the pre-call remaining-budget read propagates, no decide call", async () => {
    const mock = createMockDecideServer({
      response: makeResponse(DecisionAction.PERMIT),
    });
    const { clock, state } = failingClockAt(2);
    const deps = makeDeps(mock, 0n);
    deps.nowMonotonicNs = clock;
    await expect(
      enforcementGate(
        makeEvent("transfer.initiated"),
        makeFilter(epoch, [askBlockSpec]),
        10_000n,
        deps,
        opts,
      ),
    ).rejects.toThrow("clock hardware fault");
    expect(state.calls).toBe(2);
    expect(mock.callCount).toBe(0);
  });

  it("clock throw at the post-DEFER re-check propagates rather than being relabelled a transport error", async () => {
    // This is the regression test for the narrowed try in step 7. While the try still wrapped
    // handleDecideResponse, this throw came back as fail-open-permit with the clock's own
    // message as the transport reason — a non-transport fault reported as a failed ask.
    const mock = createMockDecideServer({
      response: makeResponse(DecisionAction.DEFER),
    });
    const { clock, state } = failingClockAt(3);
    const deps = makeDeps(mock, 0n);
    deps.nowMonotonicNs = clock;
    await expect(
      enforcementGate(
        makeEvent("transfer.initiated"),
        makeFilter(epoch, [askBlockSpec]),
        10_000n,
        deps,
        opts,
      ),
    ).rejects.toThrow("clock hardware fault");
    expect(state.calls).toBe(3);
    expect(mock.callCount).toBe(1);
  });

  it("a contracted fail-closed Specification does not swallow a clock throw", async () => {
    // The rejected catch-and-degrade plan argued an escaping throw bypasses the partner's
    // declared fail mode. It does, deliberately: the fail mode covers a failed ask, not a
    // broken host clock, and a silent deny would hide the caller's bug.
    const mock = createMockDecideServer({
      response: makeResponse(DecisionAction.DEFER),
    });
    const { clock } = failingClockAt(3);
    const deps = makeDeps(mock, 0n, () => FailMode.CLOSED);
    deps.nowMonotonicNs = clock;
    await expect(
      enforcementGate(
        makeEvent("transfer.initiated"),
        makeFilter(epoch, [closedAskBlockSpec]),
        10_000n,
        deps,
        opts,
      ),
    ).rejects.toThrow("clock hardware fault");
    expect(mock.callCount).toBe(1);
  });

  it("a missing clock callable still degrades to clock-unavailable", async () => {
    // The other half of the ruling: only the *throwing* clock changed. An absent callable is
    // still the documented degradation, as it is in Go, Python and .NET.
    const mock = createMockDecideServer({
      response: makeResponse(DecisionAction.PERMIT),
    });
    const deps = makeDeps(mock, 0n);
    Reflect.deleteProperty(deps, "nowMonotonicNs");
    const result = await enforcementGate(
      makeEvent("transfer.initiated"),
      makeFilter(epoch, [askBlockSpec]),
      10_000n,
      deps,
      opts,
    );
    expect(result.kind).toBe("fail-open-permit");
    if (result.kind === "fail-open-permit") {
      expect(result.reason).toBe("clock-unavailable");
    }
    expect(result.filterEpoch).toBe(epoch);
    expect(mock.callCount).toBe(0);
  });

  it("a transport throw still reports the transport error", async () => {
    // Guards the narrowed try from the other side: covering the await alone must not change
    // how a genuine transport failure is labelled.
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
    if (result.kind === "fail-open-permit") {
      expect(result.reason).toBe("connection refused");
    }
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
