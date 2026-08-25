import { describe, expect, it } from "vitest";
import {
  monotonicDeltaNs,
  remainingBudget,
} from "../../src/enforcement/monotonic-budget";

describe("monotonic budget arithmetic", () => {
  it("supports negative origins and signed-boundary wrap", () => {
    expect(monotonicDeltaNs(-100n, -90n)).toBe(10n);
    expect(monotonicDeltaNs((1n << 63n) - 6n, -(1n << 63n) + 4n)).toBe(10n);
  });

  it("normalizes arbitrary-width instants to their low 64-bit pattern", () => {
    expect(monotonicDeltaNs((1n << 64n) - 5n, (1n << 64n) + 5n)).toBe(10n);
    expect(monotonicDeltaNs(-(1n << 64n) - 5n, -(1n << 64n) + 5n)).toBe(10n);
  });

  it("exhausts backwards and ambiguous half-range progress", () => {
    expect(monotonicDeltaNs(0n, -1n)).toBeUndefined();
    expect(monotonicDeltaNs(0n, 1n << 63n)).toBeUndefined();
    expect(
      remainingBudget({ anchorNs: 0n, budgetNs: (1n << 64n) - 1n }, 7n),
    ).toBe((1n << 64n) - 8n);
  });
});
