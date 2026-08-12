import { create } from "@bufbuild/protobuf";
import type { Int128 } from "../generated";
import { Int128Schema } from "../generated";

/**
 * Decode an Int128 (high sfixed64 signed + low fixed64 unsigned) into a bigint.
 * Value = high * 2^64 + low, with high interpreted as signed two's complement.
 */
/**
 * Decode an Int128 (high sfixed64 signed + low fixed64 unsigned) into a bigint.
 * Value = high * 2^64 + low, where high is already signed (sfixed64) and low is unsigned (fixed64).
 */
export function int128ToBigint(int128: Int128): bigint {
  return int128.high * 2n ** 64n + int128.low;
}

/**
 * Encode a bigint into an Int128 (G4 — direction matters).
 * `low` is `fixed64` (unsigned, always >= 0): `low = value & 0xffffffffffffffffn`.
 * `high` is `sfixed64` (signed, sign-extended): `high = value >> 64n` (arithmetic shift).
 */
export function bigintToInt128(value: bigint): Int128 {
  const low = value & 0xffffffffffffffffn; // unsigned low word
  const high = value >> 64n; // arithmetic (signed) shift for high word
  return create(Int128Schema, { high, low });
}

/**
 * Reconstruct nanoseconds from an OTel HrTime pair [seconds, nanos] as a bigint.
 * `nanoseconds = BigInt(seconds) * 1_000_000_000n + BigInt(nanos)`.
 * This is NEVER routed through a JS number (ms * 1e6 overflows Number.MAX_SAFE_INTEGER).
 */
export function hrTimeToNanoseconds(hrTime: [number, number]): bigint {
  return BigInt(hrTime[0]) * 1_000_000_000n + BigInt(hrTime[1]);
}
