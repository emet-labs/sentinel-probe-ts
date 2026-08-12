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
  FailMode,
  type SpecificationDecision,
} from "../generated";
import { create } from "@bufbuild/protobuf";
import { DecideRequestSchema } from "../generated";
import { remainingTransportBudgetNs } from "./monotonic-budget";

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
  | { kind: "fail-open-permit"; reason: "no-filter"; filterEpoch: undefined };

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
    return {
      kind: "fail-open-permit",
      reason: "no-filter",
      filterEpoch: undefined,
    };
  }

  const filterEpoch = filter.epoch;

  // 2. Select enforcing specs: selects(event) AND delivery_mode === ASK_AND_BLOCK
  const enforcing = filter.specifications.filter(
    (spec) => specSelects(spec, event) && isAskAndBlock(spec),
  );

  // If none ask-and-block: ship-async, gate is no-op returning permit
  if (enforcing.length === 0) {
    return { kind: "permit", filterEpoch };
  }

  // 3. Determine effective fail mode per spec and aggregate (S3)
  const aggregateFailMode = computeAggregateFailMode(enforcing, deps);

  // 4. Compute remaining budget
  let remainingBudget: bigint | undefined;
  if (deadlineNs !== undefined) {
    remainingBudget = remainingTransportBudgetNs(
      deadlineNs,
      deps.nowMonotonicNs(),
    );
    // 5. Budget-exhausted-before-call (S7): apply fail mode WITHOUT calling decide
    if (remainingBudget === 0n) {
      return applyFailMode(aggregateFailMode, "budget-exhausted", filterEpoch);
    }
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

  // 7. Call decide, wrap in try/catch
  try {
    const response = await deps.decide(request);
    return handleDecideResponse(
      response,
      aggregateFailMode,
      filterEpoch,
      deadlineNs,
      deps,
    );
  } catch (err) {
    const reason = err instanceof Error ? err.message : "transport-error";
    return applyFailMode(aggregateFailMode, reason, filterEpoch);
  }
}

function handleDecideResponse(
  response: DecideResponse,
  aggregateFailMode: FailMode,
  filterEpoch: bigint | undefined,
  deadlineNs: bigint | undefined,
  deps: EnforcementGateDeps,
): GateOutcome {
  switch (response.action) {
    case DecisionAction.PERMIT:
      return { kind: "permit", filterEpoch };

    case DecisionAction.DENY:
      return { kind: "deny", filterEpoch };

    case DecisionAction.DEFER:
      // If budget remaining > 0, return defer; otherwise apply aggregate fail mode
      if (deadlineNs !== undefined) {
        const remaining = remainingTransportBudgetNs(
          deadlineNs,
          deps.nowMonotonicNs(),
        );
        if (remaining > 0n) {
          return { kind: "defer", filterEpoch };
        }
      } else {
        // No budget → defer indefinitely (no timeout path)
        return { kind: "defer", filterEpoch };
      }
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

function isAskAndBlock(spec: SpecificationFilter): boolean {
  return spec.eventMatch?.deliveryMode === DeliveryMode.ASK_AND_BLOCK;
}

function specSelects(spec: SpecificationFilter, event: ProducerEvent): boolean {
  const match = spec.eventMatch;
  if (match === undefined) return true;
  const kinds = match.eventKinds;
  if (kinds.length === 0) return true;
  return kinds.includes(event.kind);
}

// Re-export types for the public API
export type { DecisionAction, FailMode, SpecificationDecision };
