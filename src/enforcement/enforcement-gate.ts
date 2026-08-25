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
 * - Builds a DecideRequest with the ProducerEvent + remaining_transport_budget_nanoseconds,
 *   calls decide(), and honors the DecideResponse.action.
 * - On transport error, timeout (budget exhausted), or DEFER: apply the aggregate fail mode (S3).
 * - The clock is read at exactly three sites — the anchor, the pre-call remaining budget, and
 *   the post-DEFER re-check. A throw at any of them applies the aggregate fail mode with the
 *   bare reason `clock-unavailable`. TypeScript's recoverable-fault class is "any thrown
 *   value", so nothing escapes this gate from an unusable clock.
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
  let anchor: bigint;
  try {
    anchor = deps.nowMonotonicNs();
  } catch {
    return applyFailMode(aggregateFailMode, "clock-unavailable", filterEpoch);
  }
  let effective = budgets.reduce((a, b) => (b! < a! ? b : a))!;
  if (deadlineNs !== undefined) {
    const caller = monotonicDeltaNs(anchor, deadlineNs) ?? 0n;
    if (caller < effective) effective = caller;
  }
  const budgetState: BudgetState = { anchorNs: anchor, budgetNs: effective };

  // 4. Compute remaining budget
  let remainingBudget: bigint;
  try {
    remainingBudget = budgetRemaining(budgetState, deps.nowMonotonicNs());
  } catch {
    return applyFailMode(aggregateFailMode, "clock-unavailable", filterEpoch);
  }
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

  // 7. Ask. The try covers ONLY the await: a bug inside handleDecideResponse must not be
  //    relabelled as a transport error, and its own clock read degrades with its own reason.
  //    Mirrors Gate.cs:192-213, where the catch wraps the awaited Decide alone.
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
        // Third and last clock-read site. A clock that survived entry and the pre-call read
        // can still fail here, and an unusable clock is a degradation, not a transport
        // failure: the reason is the bare `clock-unavailable` literal the other two sites
        // already emit, not the clock's error message.
        let now: bigint;
        try {
          now = deps.nowMonotonicNs();
        } catch {
          return applyFailMode(
            aggregateFailMode,
            "clock-unavailable",
            filterEpoch,
          );
        }
        const remaining = budgetRemaining(budgetState, now);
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
