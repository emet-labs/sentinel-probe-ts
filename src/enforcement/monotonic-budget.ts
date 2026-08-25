/**
 * Compute remaining transport budget from a monotonic absolute deadline.
 * `deadlineNs` is a monotonic absolute = nowMonotonicNs() + latency_budget_ns (set at gate
 * entry). `nowNs` is the current monotonic reading (injected). Returns 0n if the deadline
 * has passed. Pure: no clock access, no side effects.
 *
 * remaining_transport_budget_nanoseconds is a local monotonic-clock-relative budget (proto
 * comment on DecideRequest.remaining_transport_budget_nanoseconds); it is NEVER an absolute
 * deadline from another clock domain.
 *
 * @deprecated Not called from the enforcement gate path since the effective budget became a
 * minimum over an anchor+relative-budget pair (`BudgetState`/`remainingBudget`, below) rather
 * than a single absolute deadline. Kept for API stability and exercised only by its own unit
 * tests; new code should use `remainingBudget`.
 */
export function remainingTransportBudgetNs(
  deadlineNs: bigint,
  nowNs: bigint,
): bigint {
  return monotonicDeltaNs(nowNs, deadlineNs) ?? 0n;
}

const MODULUS = 1n << 64n;
const HALF_RANGE = 1n << 63n;

function low64(value: bigint): bigint {
  const result = value % MODULUS;
  return result < 0n ? result + MODULUS : result;
}

export function monotonicDeltaNs(from: bigint, to: bigint): bigint | undefined {
  const delta = (low64(to) - low64(from) + MODULUS) % MODULUS;
  return delta < HALF_RANGE ? delta : undefined;
}

export interface BudgetState {
  anchorNs: bigint;
  budgetNs: bigint;
}

export function remainingBudget(state: BudgetState, nowNs: bigint): bigint {
  const elapsed = monotonicDeltaNs(state.anchorNs, nowNs);
  return elapsed === undefined || elapsed >= state.budgetNs
    ? 0n
    : state.budgetNs - elapsed;
}
