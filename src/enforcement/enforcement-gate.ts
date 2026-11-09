import type {
  ProducerEvent,
  EventFilter,
  SpecificationFilter,
  DecideRequest,
  DecideResponse,
} from "../generated";
import {
  DecisionAction,
  DeliveryMode,
  EvaluationMode,
  FailMode,
  Readiness,
  type SpecificationDecision,
} from "../generated";
import { create } from "@bufbuild/protobuf";
import { DecideRequestSchema } from "../generated";
import {
  monotonicDeltaNs,
  remainingBudget as budgetRemaining,
  type BudgetState,
} from "./monotonic-budget";
import { specSelects } from "../filter/apply-filter";

export type GateOutcome =
  | { kind: "permit"; filterEpoch: bigint | undefined }
  | { kind: "deny"; filterEpoch: bigint | undefined }
  | { kind: "defer"; filterEpoch: bigint | undefined }
  | {
      kind: "fail-open-permit";
      reason: string;
      filterEpoch: bigint | undefined;
    }
  | {
      kind: "fail-closed-deny";
      reason: string;
      filterEpoch: bigint | undefined;
    }
  | { kind: "no-filter"; filterEpoch: undefined };

export interface EnforcementGateDeps {
  /**
   * Reads the DecideResponse for this request. The reference implementation
   * waits on an OTLP log (`sentinel.payload.type` =
   * `sentinel.probe.v1.DecideResponse`, `sentinel.request_id` equal to
   * `request.requestId`). A missing log rejects once the remaining budget
   * elapses; the gate then applies the aggregate fail mode. A decode error,
   * including an unspecified action, rejects and is not a permit.
   */
  decide(request: DecideRequest): Promise<DecideResponse>;
  nowMonotonicNs(): bigint;
  acceptedFailModeFor(spec: SpecificationFilter): FailMode;
}

export interface EnforcementGateOptions {
  sourceHandle: string;
  requestId: string;
  idempotencyKey: string;
}

/**
 * Enforce an ASK_AND_BLOCK event. Returns the action the Probe must take.
 * - Snapshots `filter` (the same instance the host passed to applyFilter — S2).
 * - If no filter/epoch is held → fail-open per ADR-0023 conservative default (S5).
 * - Finds selecting SpecificationFilters whose EventMatch.delivery_mode === DeliveryMode.ASK_AND_BLOCK.
 * - If none ask-and-block: the event is ship-async; the gate is a no-op returning permit.
 * - Builds a DecideRequest with the ProducerEvent + remaining_transport_budget_nanoseconds.
 *   `deps.decide` reads the DecideResponse decoded from an OTLP log for that
 *   `request_id` (`ProbeClient.decideFunc`). It does not call
 *   SentinelDecisionService/Decide. The gate honors `DecideResponse.action`.
 * - On transport error, timeout (no matching log before the remaining budget),
 *   or DEFER: apply the aggregate fail mode (S3). An unspecified action is not
 *   a permit.
 * - A *missing* `nowMonotonicNs` callable degrades to the aggregate fail mode with the bare
 *   reason `clock-unavailable`, matching the nil/None guards in the Go, Python and .NET ports.
 * - A clock callable that *throws* is left to propagate, matching the other five SDKs. A
 *   present-but-unusable monotonic clock is a caller bug, not a runtime condition the gate
 *   degrades around, so it surfaces loudly instead of being laundered into a fail-mode
 *   outcome that hides it (maintainer ruling on #123).
 */
export async function enforcementGate(
  event: ProducerEvent,
  filter: EventFilter | undefined,
  deadlineNs: bigint | undefined,
  deps: EnforcementGateDeps,
  opts: EnforcementGateOptions,
): Promise<GateOutcome> {
  // 1. No-filter guard (S5).
  if (filter === undefined || filter.epoch === undefined) {
    return { kind: "no-filter", filterEpoch: undefined };
  }

  const filterEpoch = filter.epoch;

  // 2. Select enforcing specs: selects(event) AND delivery_mode === ASK_AND_BLOCK
  const enforcing = filter.specifications.filter(
    (spec) => specSelects(spec, event) && isEnforceable(spec),
  );

  // If none ask-and-block: ship-async, gate is no-op returning permit
  if (enforcing.length === 0) {
    return { kind: "permit", filterEpoch };
  }

  // 3. Determine effective fail mode per spec and aggregate (S3)
  const aggregateFailMode = computeAggregateFailMode(enforcing, deps);

  const budgets = enforcing.map((spec) => spec.latencyBudgetNanoseconds);
  if (budgets.some((budget) => budget === undefined || budget === 0n)) {
    return applyFailMode(aggregateFailMode, "budget-exhausted", filterEpoch);
  }
  // A missing clock callable is checked once, before the first read, mirroring
  // `deps.NowMonotonicNs == nil` in Go, `is None` in Python and `== null` in .NET. This is a
  // runtime guard for untyped JavaScript callers; the interface requires the method. A clock
  // that is present and throws is deliberately NOT caught — see the doc comment above.
  if (typeof deps.nowMonotonicNs !== "function") {
    return applyFailMode(aggregateFailMode, "clock-unavailable", filterEpoch);
  }
  const anchor = deps.nowMonotonicNs();
  let effective = budgets.reduce((a, b) => (b! < a! ? b : a))!;
  if (deadlineNs !== undefined) {
    const caller = monotonicDeltaNs(anchor, deadlineNs) ?? 0n;
    if (caller < effective) effective = caller;
  }
  const budgetState: BudgetState = { anchorNs: anchor, budgetNs: effective };

  // 4. Compute remaining budget
  const remainingBudget = budgetRemaining(budgetState, deps.nowMonotonicNs());
  if (remainingBudget === 0n) {
    return applyFailMode(aggregateFailMode, "budget-exhausted", filterEpoch);
  }

  // 6. Build DecideRequest
  const request = create(DecideRequestSchema, {
    requestId: opts.requestId,
    idempotencyKey: opts.idempotencyKey,
    sourceHandle: opts.sourceHandle,
    filterEpoch,
    producerEvent: event,
    remainingTransportBudgetNanoseconds: remainingBudget,
  });

  // 7. Ask. The try covers ONLY the await: a fault inside handleDecideResponse — a bug, or
  //    the post-DEFER clock read — must not be relabelled as a transport error and reported
  //    under a fail mode as though the ask had failed. Mirrors Gate.cs:192-213, where the
  //    catch wraps the awaited Decide alone.
  let response: DecideResponse;
  try {
    response = await deps.decide(request);
  } catch (err) {
    const reason = err instanceof Error ? err.message : "transport-error";
    return applyFailMode(aggregateFailMode, reason, filterEpoch);
  }

  // 8. Honour the answer.
  return handleDecideResponse(
    response,
    aggregateFailMode,
    filterEpoch,
    budgetState,
    deps,
  );
}

function handleDecideResponse(
  response: DecideResponse,
  aggregateFailMode: FailMode,
  filterEpoch: bigint | undefined,
  budgetState: BudgetState,
  deps: EnforcementGateDeps,
): GateOutcome {
  switch (response.action) {
    case DecisionAction.PERMIT:
      return { kind: "permit", filterEpoch };

    case DecisionAction.DENY:
      return { kind: "deny", filterEpoch };

    case DecisionAction.DEFER:
      // If budget remaining > 0, return defer; otherwise apply aggregate fail mode
      {
        // Third and last clock-read site. A throw here escapes the gate rather than being
        // caught as a transport error — which is only true because step 7 narrowed its try
        // to the awaited decide() alone.
        const remaining = budgetRemaining(budgetState, deps.nowMonotonicNs());
        if (remaining > 0n) {
          return { kind: "defer", filterEpoch };
        }
      }
      // Budget exhausted while deferred: apply the aggregate fail mode rather than
      // deferring indefinitely.
      return applyFailMode(
        aggregateFailMode,
        "defer-budget-exhausted",
        filterEpoch,
      );

    case DecisionAction.UNSPECIFIED:
    default:
      // Treat as unresolved; apply aggregate fail mode (do not permit blindly)
      return applyFailMode(
        aggregateFailMode,
        "unspecified-action",
        filterEpoch,
      );
  }
}

function applyFailMode(
  failMode: FailMode,
  reason: string,
  filterEpoch: bigint | undefined,
): GateOutcome {
  if (failMode === FailMode.CLOSED) {
    return { kind: "fail-closed-deny", reason, filterEpoch };
  }
  return { kind: "fail-open-permit", reason, filterEpoch };
}

/**
 * Aggregate fail mode (S3): if any enforcing spec is contracted fail-closed
 * (declared FailMode.CLOSED AND contract accepted), the error outcome is fail-closed-deny;
 * otherwise fail-open-permit.
 */
function computeAggregateFailMode(
  enforcing: SpecificationFilter[],
  deps: EnforcementGateDeps,
): FailMode {
  for (const spec of enforcing) {
    const declared = spec.failMode;
    const accepted = deps.acceptedFailModeFor(spec);
    // Fail-closed requires both declaration and accepted contract
    if (declared === FailMode.CLOSED && accepted === FailMode.CLOSED) {
      return FailMode.CLOSED;
    }
  }
  return FailMode.OPEN;
}

function isEnforceable(spec: SpecificationFilter): boolean {
  return (
    spec.eventMatch?.deliveryMode === DeliveryMode.ASK_AND_BLOCK &&
    spec.evaluationMode === EvaluationMode.ENFORCE &&
    spec.readiness === Readiness.ACTIVE
  );
}

// Re-export types for the public API
export type { DecisionAction, FailMode, SpecificationDecision };
