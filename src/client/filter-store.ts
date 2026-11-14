import type { EventFilter } from "../generated";

/**
 * Holds the current EventFilter for the Probe's source and tracks the acknowledged epoch.
 *
 * The OTLP log receiver replaces the held reference when a
 * `sentinel.model.v1.EventFilter` log arrives. The SDK does not fetch
 * `GET /v1/filters/current`; that route stays a dashboard read.
 *
 * Reference-swap semantics (S2): `set` replaces the held reference atomically; `get` returns
 * that stable reference. The store never mutates a held EventFilter in place, so a caller
 * that snapshots the filter once for an emit+enforce flow holds a consistent object even if
 * a `set` arrives mid-flow.
 *
 * Epoch order (ADR-0006, versioned Filter push). Epochs are unsigned 64-bit and only move
 * forward. With *held* the held Filter's epoch and *new* the offered Filter's epoch, either
 * of which may be absent:
 *
 * - Nothing held: `set` applies any Filter, including epoch 0 and an epoch-less one.
 * - Held is absent: a Filter with an epoch (including 0) replaces it; an epoch-less one is a
 *   no-op.
 * - Held is present: only a strictly greater epoch replaces it. An equal epoch is a no-op,
 *   the ordinary at-least-once re-delivery. A lower or absent epoch is refused: a reordered
 *   or replayed push never downgrades the Filter or the acknowledged epoch.
 *
 * A `set` that returns false keeps the held reference and changes no later comparison. It
 * raises no error and logs nothing.
 *
 * An equal epoch is never applied, even when its content differs. The server rewrites the
 * current epoch in place when its Readiness flips Warming to Active, so whether a Probe
 * should accept that flip at an equal epoch is an open question (#534); the store
 * keeps its earlier behaviour until it is decided.
 *
 * After a server store reset, epochs restart from 1 and this store refuses them until the
 * Probe restarts. Restarting the Probe is the recovery.
 */
export interface FilterStore {
  /** Returns the held EventFilter reference, or undefined before the first set. Stable until the next set. */
  get(): EventFilter | undefined;
  getEpoch(): bigint | undefined;
  /**
   * Swap in a new filter reference under the epoch order above. Returns true when the
   * reference was replaced (first set, or a strictly newer epoch), false when it was kept.
   */
  set(filter: EventFilter): boolean;
  /**
   * Returns true when a Filter at `newEpoch` would be newer than the held one: no epoch is
   * held, or `newEpoch` is strictly greater. An absent `newEpoch` never refreshes a held
   * epoch.
   */
  shouldRefresh(newEpoch?: bigint): boolean;
}

export function createFilterStore(initial?: EventFilter): FilterStore {
  let current: EventFilter | undefined = initial;

  return {
    get(): EventFilter | undefined {
      return current;
    },
    getEpoch(): bigint | undefined {
      return current?.epoch;
    },
    set(filter: EventFilter): boolean {
      if (current !== undefined && !replaces(current.epoch, filter.epoch)) {
        return false; // equal, older, or epoch-less: keep the held reference
      }
      current = filter; // swap reference (S2)
      return true;
    },
    shouldRefresh(newEpoch?: bigint): boolean {
      const oldEpoch = current?.epoch;
      if (oldEpoch === undefined) return true; // no epoch held → refresh
      if (newEpoch === undefined) return false; // no new epoch to compare
      return newEpoch > oldEpoch;
    },
  };
}

/** Whether a Filter at `offered` replaces one held at `held`, per the epoch order above. */
function replaces(
  held: bigint | undefined,
  offered: bigint | undefined,
): boolean {
  if (offered === undefined) return false;
  if (held === undefined) return true;
  return offered > held;
}
