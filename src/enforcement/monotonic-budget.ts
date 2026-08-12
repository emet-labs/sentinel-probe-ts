/**
 * Compute remaining transport budget from a monotonic absolute deadline.
 * `deadlineNs` is a monotonic absolute = nowMonotonicNs() + latency_budget_ns (set at gate
 * entry). `nowNs` is the current monotonic reading (injected). Returns 0n if the deadline
 * has passed. Pure: no clock access, no side effects.
 *
 * remaining_transport_budget_nanoseconds is a local monotonic-clock-relative budget (proto
 * comment on DecideRequest.remaining_transport_budget_nanoseconds); it is NEVER an absolute
 * deadline from another clock domain.
 */
export function remainingTransportBudgetNs(
  deadlineNs: bigint,
  nowNs: bigint,
): bigint {
  const remaining = deadlineNs - nowNs;
  return remaining < 0n ? 0n : remaining;
}
