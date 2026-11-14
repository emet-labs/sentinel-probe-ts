/**
 * The production-change roles' environment settings (#472), with no Protobuf
 * import, so the presenter can read the heartbeat setting without the
 * generated tree (review N9).
 */

const NANOS_PER_MS = 1_000_000n;

/** Producer time, in Unix nanoseconds. */
export interface ProducerClock {
  nowNanos(): bigint;
}

/**
 * `SENTINEL_DEMO_PRODUCER_NANOS` (digits only) pins producer time; it is
 * test-only. Unset, producer time is the wall clock. Anything else throws.
 */
export function producerClockFromEnv(
  env: NodeJS.ProcessEnv,
  wall: () => bigint = () => BigInt(Date.now()) * NANOS_PER_MS,
): ProducerClock {
  const pinned = env.SENTINEL_DEMO_PRODUCER_NANOS;
  if (pinned === undefined) {
    return { nowNanos: wall };
  }
  if (!/^[0-9]+$/.test(pinned)) {
    throw new Error(
      `SENTINEL_DEMO_PRODUCER_NANOS must be Unix nanoseconds (digits only), got ${JSON.stringify(pinned)}`,
    );
  }
  const nanos = BigInt(pinned);
  return { nowNanos: () => nanos };
}

/** Default heartbeat cadence: four per 60 s active-silence bound. */
export const DEFAULT_HEARTBEAT_MS = 15_000;

/**
 * `SENTINEL_DEMO_HEARTBEAT_MS`: unset is 15 000, `0` turns heartbeats off,
 * otherwise an integer from 1000 to 59999. Anything else throws.
 */
export function heartbeatInterval(env: NodeJS.ProcessEnv): number {
  const raw = env.SENTINEL_DEMO_HEARTBEAT_MS;
  if (raw === undefined) {
    return DEFAULT_HEARTBEAT_MS;
  }
  if (raw === "0") {
    return 0;
  }
  const value = /^[0-9]+$/.test(raw) ? Number(raw) : Number.NaN;
  if (!Number.isInteger(value) || value < 1_000 || value > 59_999) {
    throw new Error(
      `SENTINEL_DEMO_HEARTBEAT_MS must be 0 (off) or an integer from 1000 to 59999, got ${JSON.stringify(raw)}`,
    );
  }
  return value;
}

/**
 * `SENTINEL_DEMO_TIMING` (#474): unset or `0` is off, `1` turns on the
 * executor's latency stamps and its three settled `GET /v1/verdicts` reads. Anything
 * else throws. It is allowed on the pinned clock: the stamps are differences
 * of one process's monotonic clock, never Observation Time or producer time.
 * The presenter's own refusals live in `verdict-timing.ts`.
 */
export function timingSwitch(env: NodeJS.ProcessEnv): boolean {
  const raw = env.SENTINEL_DEMO_TIMING;
  if (raw === undefined || raw === "0") {
    return false;
  }
  if (raw === "1") {
    return true;
  }
  throw new Error(
    `SENTINEL_DEMO_TIMING must be unset, 0 or 1, got ${JSON.stringify(raw)}`,
  );
}
