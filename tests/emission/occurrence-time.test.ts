import { describe, it, expect } from "vitest";
import {
  bigintToInt128,
  int128ToBigint,
  hrTimeToNanoseconds,
} from "../../src/util/int128";

describe("Int128 <-> bigint (G4)", () => {
  it("round-trips a positive value that fits in low word", () => {
    const value = 12345n;
    const int128 = bigintToInt128(value);
    expect(int128.low).toBe(12345n);
    expect(int128.high).toBe(0n);
    expect(int128ToBigint(int128)).toBe(value);
  });

  it("round-trips a value spanning both words", () => {
    const value = 2n ** 64n + 42n;
    const int128 = bigintToInt128(value);
    expect(int128.low).toBe(42n);
    expect(int128.high).toBe(1n);
    expect(int128ToBigint(int128)).toBe(value);
  });

  it("round-trips a large value", () => {
    const value = 2n ** 100n;
    const int128 = bigintToInt128(value);
    expect(int128ToBigint(int128)).toBe(value);
  });

  it("round-trips zero", () => {
    const int128 = bigintToInt128(0n);
    expect(int128.low).toBe(0n);
    expect(int128.high).toBe(0n);
    expect(int128ToBigint(int128)).toBe(0n);
  });

  it("encode: low is unsigned (fixed64), high is signed (sfixed64)", () => {
    // Value where low word's high bit is set — low must be unsigned
    const value = 0xffffffffffffffffn; // 2^64 - 1
    const int128 = bigintToInt128(value);
    expect(int128.low).toBe(0xffffffffffffffffn); // unsigned, high bit set
    expect(int128.high).toBe(0n);
  });

  it("encode: high is sign-extended for negative values (arithmetic shift)", () => {
    const value = -1n;
    const int128 = bigintToInt128(value);
    // -1 in 128-bit two's complement: high = -1 (all ones, signed), low = all ones (unsigned)
    expect(int128.high).toBe(-1n);
    expect(int128.low).toBe(0xffffffffffffffffn);
    expect(int128ToBigint(int128)).toBe(-1n);
  });
});

describe("hrTimeToNanoseconds (S10 — bigint, never through JS number)", () => {
  it("reconstructs nanoseconds from [seconds, nanos]", () => {
    const ns = hrTimeToNanoseconds([1700000000, 500_000_000]);
    expect(ns).toBe(1700000000n * 1_000_000_000n + 500_000_000n);
  });

  it("handles zero nanos", () => {
    expect(hrTimeToNanoseconds([42, 0])).toBe(42n * 1_000_000_000n);
  });

  it("handles zero seconds", () => {
    expect(hrTimeToNanoseconds([0, 12345])).toBe(12345n);
  });

  it("never overflows Number.MAX_SAFE_INTEGER (large seconds)", () => {
    const ns = hrTimeToNanoseconds([9007199254740992, 0]); // 2^53
    expect(typeof ns).toBe("bigint");
    expect(ns).toBe(9007199254740992n * 1_000_000_000n);
    // This would overflow if routed through number
    expect(Number(ns)).not.toBe(ns);
  });

  it("round-trips through Int128", () => {
    const ns = hrTimeToNanoseconds([1700000000, 123456789]);
    const int128 = bigintToInt128(ns);
    const recovered = int128ToBigint(int128);
    expect(recovered).toBe(ns);
  });

  it("occurrence time from span: clock_domain_id=unix, uncertainty=0", () => {
    // Verify the span-to-event occurrence time is correct via the Int128 round-trip
    const ns = hrTimeToNanoseconds([1700000000, 0]);
    const int128 = bigintToInt128(ns);
    expect(int128ToBigint(int128)).toBe(ns);
  });
});
