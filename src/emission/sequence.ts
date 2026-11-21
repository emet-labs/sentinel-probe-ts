/**
 * Sequence allocator for one source (#461).
 *
 * The allocator hands out `(Sequence Epoch, sequence number)` slots and
 * tracks what became of each one, so a completeness heartbeat can declare
 * `last_emitted` (the highest number allocated) and `complete_through` (the
 * highest number below which every slot was exported successfully).
 *
 * `complete_through` never runs ahead of a successful export: it advances
 * only over EXPORTED slots, and an IN_FLIGHT, FAILED or FILTERED slot blocks
 * it. A slot the Event Filter dropped is FILTERED and does not advance
 * `complete_through` until #542 lands; its range is kept in `filtered`.
 *
 * A declared close (`complete_through == last_emitted` AND
 * `attempted == last_emitted`) seals the epoch (C2, amended 2026-11-15): a
 * heartbeat that runs between a hook entry's `noteAttempt()` and its
 * `allocate()` sees `attempted > last_emitted` and must not seal, so a sealed
 * epoch never has `attempted > last_emitted`. Sentinel refuses an epoch that advances after its close. The next
 * allocation therefore opens `max(epoch + 1, clock Unix ms)`. The roll is
 * lazy, so an idle source keeps its closed epoch until it emits again.
 *
 * Epoch chain (ADR-0024 amendment, `formal/wire-spec.md` section 5). Every hook
 * entry calls `noteAttempt()` first: it rolls a sealed epoch exactly as
 * `allocate()` would, then counts the attempt in the current epoch, before
 * any slot exists, so an attempt whose `allocate()` never happens is still
 * visible as `attempted > lastEmitted` (C1). The declaration that first
 * closes an epoch stamps `sealedAt` in the same step (C2); a roll links the
 * new epoch to its predecessor and keeps the closing declaration (C3).
 * `attempted` is never persisted (C4). One allocator per source identity (C6).
 *
 * JavaScript is single-threaded and no method awaits, so each method is one
 * atomic step; an allocation and a `declare()` cannot interleave.
 */

/** The largest epoch or sequence number: OTel attributes carry them as numbers. */
export const SEQUENCE_MAX = BigInt(Number.MAX_SAFE_INTEGER);

/** Unix wall clock in nanoseconds. Injected so no unit test reads a wall clock. */
export interface UnixClock {
  nowUnixNanos(): bigint;
}

/** One allocated `(Sequence Epoch, sequence number)`. */
export interface SequenceSlot {
  epoch: bigint;
  number: bigint;
}

/** Contiguous slots the Event Filter dropped under one Filter epoch. */
export interface FilteredRange {
  first: bigint;
  last: bigint;
  filterEpoch: bigint;
}

/** What one epoch declares. */
export interface EpochDeclaration {
  epoch: bigint;
  lastEmitted: bigint;
  completeThrough: bigint;
  /** The epoch this one followed, when known. Absent means unknown. */
  predecessorEpoch?: bigint | undefined;
  /** Producer Unix nanoseconds of the first closing declaration; absent while open. */
  sealedAt?: bigint | undefined;
  /** Hook entries counted before slot allocation. Absent on a legacy source. */
  attempted?: bigint | undefined;
}

/** The current epoch's declaration, and the final one of the epoch before it. */
export interface SequenceDeclaration extends EpochDeclaration {
  filtered: FilteredRange[];
  previous: EpochDeclaration | undefined;
}

export interface SequenceAllocatorOptions {
  /** Defaults to `Date.now()`. */
  clock?: UnixClock;
  /** Host-chosen first epoch. Defaults to the clock's Unix milliseconds. */
  epoch?: bigint;
  /**
   * The last epoch of the previous run, if the host persisted it. The new
   * epoch is then strictly greater even when the clock stepped back.
   */
  previousEpoch?: bigint;
}

export type SequenceErrorCode =
  "epoch-not-greater" | "sequence-overflow" | "invalid-epoch";

export class SequenceError extends Error {
  constructor(
    readonly code: SequenceErrorCode,
    message: string,
  ) {
    super(message);
    this.name = "SequenceError";
  }
}

export interface SequenceAllocator {
  /**
   * Count one hook entry. Call first on every hook entry, before filtering,
   * serialization or `allocate()`. Rolls a sealed epoch as `allocate()` would.
   */
  noteAttempt(): void;
  /** Allocate the next slot, opening a new epoch first if the current one is sealed. Never counts an attempt. */
  allocate(): SequenceSlot;
  /** The slot's Event reached Sentinel (HTTP 2xx and zero rejected spans). */
  markExported(slot: SequenceSlot): void;
  /** The slot's export failed. A later `markExported` may still succeed. */
  markFailed(slot: SequenceSlot): void;
  /** The Event Filter dropped the slot's Event under `filterEpoch`. */
  markFiltered(slot: SequenceSlot, filterEpoch: bigint): void;
  epoch(): bigint;
  highestAllocated(): bigint;
  /** Read-only snapshot. */
  declaration(): SequenceDeclaration;
  /**
   * Snapshot for a completeness signal; seals the epoch when it is a close.
   * `sealedAtNanos` is the producer clock reading the caller's row will carry
   * as `producer_reported_at`; it defaults to the allocator's clock. It is
   * recorded only by the first sealing declaration and never moves.
   */
  declare(sealedAtNanos?: bigint): SequenceDeclaration;
}

type SlotState = "in-flight" | "exported" | "failed" | "filtered";

export function createSequenceAllocator(
  options: SequenceAllocatorOptions = {},
): SequenceAllocator {
  const clock = options.clock ?? systemClock;
  const previousEpoch =
    options.previousEpoch === undefined
      ? undefined
      : checkedEpoch(options.previousEpoch, "previousEpoch");
  let epoch: bigint;
  if (options.epoch !== undefined) {
    epoch = checkedEpoch(options.epoch, "epoch");
    if (previousEpoch !== undefined && epoch <= previousEpoch) {
      throw new SequenceError(
        "epoch-not-greater",
        `epoch ${epoch} is not greater than the previous epoch ${previousEpoch}`,
      );
    }
  } else {
    const now = clockMillis(clock);
    epoch =
      previousEpoch === undefined
        ? now
        : max(now, nextEpoch(previousEpoch, "previousEpoch"));
    epoch = checkedEpoch(epoch, "clock");
  }

  let last = 0n;
  let completeThrough = 0n;
  let sealed = false;
  let states = new Map<bigint, SlotState>();
  let filteredSlots = new Map<bigint, bigint>();
  let previous: EpochDeclaration | undefined;
  let attempted = 0n;
  let sealedAt: bigint | undefined;
  let predecessor: bigint | undefined = previousEpoch;

  function rollIfSealed(): void {
    if (!sealed) {
      return;
    }
    const rolled = max(nextEpoch(epoch, "epoch"), clockMillis(clock));
    const next = checkedEpoch(rolled, "epoch");
    previous = {
      epoch,
      lastEmitted: last,
      completeThrough,
      predecessorEpoch: predecessor,
      sealedAt,
      attempted,
    };
    predecessor = epoch;
    epoch = next;
    last = 0n;
    completeThrough = 0n;
    attempted = 0n;
    sealedAt = undefined;
    states = new Map();
    filteredSlots = new Map();
    sealed = false;
  }

  function pending(slot: SequenceSlot): SlotState | undefined {
    if (
      slot.epoch !== epoch ||
      slot.number <= completeThrough ||
      slot.number > last
    ) {
      return undefined;
    }
    return states.get(slot.number);
  }

  function advance(): void {
    while (states.get(completeThrough + 1n) === "exported") {
      completeThrough += 1n;
      // Entries at or below complete_through are settled and may go.
      states.delete(completeThrough);
    }
  }

  function declaration(): SequenceDeclaration {
    return {
      epoch,
      lastEmitted: last,
      completeThrough,
      predecessorEpoch: predecessor,
      sealedAt,
      attempted,
      filtered: filteredRanges(filteredSlots),
      previous: previous === undefined ? undefined : { ...previous },
    };
  }

  return {
    noteAttempt(): void {
      rollIfSealed();
      attempted += 1n;
    },
    allocate(): SequenceSlot {
      rollIfSealed();
      if (last >= SEQUENCE_MAX) {
        throw new SequenceError(
          "sequence-overflow",
          `sequence numbers in epoch ${epoch} are exhausted`,
        );
      }
      last += 1n;
      states.set(last, "in-flight");
      return { epoch, number: last };
    },
    markExported(slot): void {
      const state = pending(slot);
      if (state === "in-flight" || state === "failed") {
        states.set(slot.number, "exported");
        advance();
      }
    },
    markFailed(slot): void {
      if (pending(slot) === "in-flight") {
        states.set(slot.number, "failed");
      }
    },
    markFiltered(slot, filterEpoch): void {
      if (pending(slot) === "in-flight") {
        states.set(slot.number, "filtered");
        filteredSlots.set(slot.number, filterEpoch);
      }
    },
    epoch(): bigint {
      return epoch;
    },
    highestAllocated(): bigint {
      return last;
    },
    declaration,
    declare(sealedAtNanos?: bigint): SequenceDeclaration {
      // C2 (amended): seal only when no hook entry is between noteAttempt()
      // and allocate(), i.e. attempted == last. Otherwise the row stays open.
      if (completeThrough === last && attempted <= last) {
        sealed = true;
        sealedAt ??= sealedAtNanos ?? clock.nowUnixNanos();
      }
      return declaration();
    },
  };
}

const systemClock: UnixClock = {
  nowUnixNanos(): bigint {
    return BigInt(Date.now()) * 1_000_000n;
  },
};

function clockMillis(clock: UnixClock): bigint {
  const nanos = clock.nowUnixNanos();
  return nanos < 0n ? 0n : nanos / 1_000_000n;
}

function checkedEpoch(value: bigint, name: string): bigint {
  if (value < 0n) {
    throw new SequenceError("invalid-epoch", `${name} must not be negative`);
  }
  if (value > SEQUENCE_MAX) {
    throw new SequenceError(
      "sequence-overflow",
      `${name} ${value} is above the largest epoch ${SEQUENCE_MAX}`,
    );
  }
  return value;
}

function nextEpoch(value: bigint, name: string): bigint {
  if (value >= SEQUENCE_MAX) {
    throw new SequenceError(
      "sequence-overflow",
      `${name} ${value} has no successor`,
    );
  }
  return value + 1n;
}

function max(a: bigint, b: bigint): bigint {
  return a > b ? a : b;
}

function filteredRanges(slots: Map<bigint, bigint>): FilteredRange[] {
  const ranges: FilteredRange[] = [];
  for (const number of [...slots.keys()].sort((a, b) =>
    a < b ? -1 : a > b ? 1 : 0,
  )) {
    const filterEpoch = slots.get(number) ?? 0n;
    const tail = ranges[ranges.length - 1];
    if (
      tail !== undefined &&
      tail.last + 1n === number &&
      tail.filterEpoch === filterEpoch
    ) {
      tail.last = number;
    } else {
      ranges.push({ first: number, last: number, filterEpoch });
    }
  }
  return ranges;
}
