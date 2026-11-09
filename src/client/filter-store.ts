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
 */
export interface FilterStore {
  /** Returns the held EventFilter reference, or undefined before the first set. Stable until the next set. */
  get(): EventFilter | undefined;
  getEpoch(): bigint | undefined;
  /** Swap in a new filter reference; returns true if actually updated (epoch changed or first set). */
  set(filter: EventFilter): boolean;
  /** Returns true if the new filter's epoch differs from the held one. */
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
      const oldEpoch = current?.epoch;
      if (oldEpoch === filter.epoch && current !== undefined) {
        return false; // epoch unchanged, not first set → no update
      }
      current = filter; // swap reference (S2)
      return true;
    },
    shouldRefresh(newEpoch?: bigint): boolean {
      const oldEpoch = current?.epoch;
      if (oldEpoch === undefined) return true; // no filter held → refresh
      if (newEpoch === undefined) return false; // no new epoch to compare
      return oldEpoch !== newEpoch;
    },
  };
}
