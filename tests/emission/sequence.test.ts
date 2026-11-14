import { describe, expect, it } from "vitest";
import {
  createSequenceAllocator,
  SEQUENCE_MAX,
  SequenceError,
  type UnixClock,
} from "../../src/emission/sequence";

const E = 1_794_000_000_000n;

function manualClock(ms: bigint): UnixClock & { ms: bigint } {
  const clock = {
    ms,
    nowUnixNanos(): bigint {
      return clock.ms * 1_000_000n;
    },
  };
  return clock;
}

function thrown(action: () => unknown): unknown {
  try {
    action();
  } catch (error) {
    return error;
  }
  throw new Error("expected a throw");
}

describe("SequenceAllocator", () => {
  it("derives the epoch from the clock's Unix milliseconds", () => {
    const allocator = createSequenceAllocator({ clock: manualClock(E) });
    expect(allocator.epoch()).toBe(E);
    expect(allocator.highestAllocated()).toBe(0n);
    expect(allocator.allocate()).toEqual({ epoch: E, number: 1n });
    expect(allocator.allocate()).toEqual({ epoch: E, number: 2n });
    expect(allocator.highestAllocated()).toBe(2n);
  });

  it("takes a host epoch override", () => {
    const allocator = createSequenceAllocator({
      clock: manualClock(E),
      epoch: 42n,
    });
    expect(allocator.allocate()).toEqual({ epoch: 42n, number: 1n });
  });

  it("refuses an override that is not above the previous epoch", () => {
    const clock = manualClock(E);
    for (const epoch of [100n, 99n]) {
      expect(() =>
        createSequenceAllocator({ clock, epoch, previousEpoch: 100n }),
      ).toThrow(SequenceError);
      expect(
        thrown(() =>
          createSequenceAllocator({ clock, epoch, previousEpoch: 100n }),
        ),
      ).toMatchObject({ code: "epoch-not-greater" });
    }
    expect(
      createSequenceAllocator({
        clock,
        epoch: 101n,
        previousEpoch: 100n,
      }).epoch(),
    ).toBe(101n);
  });

  it("takes previousEpoch + 1 when the clock is behind it", () => {
    const behind = createSequenceAllocator({
      clock: manualClock(E - 60_000n),
      previousEpoch: E,
    });
    expect(behind.epoch()).toBe(E + 1n);
    const ahead = createSequenceAllocator({
      clock: manualClock(E + 60_000n),
      previousEpoch: E,
    });
    expect(ahead.epoch()).toBe(E + 60_000n);
  });

  it("advances complete_through only over a contiguous exported prefix", () => {
    const allocator = createSequenceAllocator({ clock: manualClock(E) });
    const [one, two, three] = [
      allocator.allocate(),
      allocator.allocate(),
      allocator.allocate(),
    ];
    allocator.markExported(three);
    expect(allocator.declaration().completeThrough).toBe(0n);
    allocator.markExported(one);
    expect(allocator.declaration().completeThrough).toBe(1n);
    allocator.markExported(two);
    expect(allocator.declaration()).toMatchObject({
      epoch: E,
      lastEmitted: 3n,
      completeThrough: 3n,
    });
  });

  it("holds complete_through below a failed slot until it is re-exported", () => {
    const allocator = createSequenceAllocator({ clock: manualClock(E) });
    const one = allocator.allocate();
    const two = allocator.allocate();
    const three = allocator.allocate();
    allocator.markExported(one);
    allocator.markFailed(two);
    allocator.markExported(three);
    expect(allocator.declaration().completeThrough).toBe(1n);
    allocator.markFailed(two);
    expect(allocator.declaration().completeThrough).toBe(1n);
    allocator.markExported(two);
    expect(allocator.declaration().completeThrough).toBe(3n);
  });

  it("records a Filter drop as filtered, never as exported (#542)", () => {
    const allocator = createSequenceAllocator({ clock: manualClock(E) });
    const slots = Array.from({ length: 6 }, () => allocator.allocate());
    const slot = (number: number) => slots[number - 1]!;
    allocator.markFiltered(slot(4), 4n);
    allocator.markFiltered(slot(2), 4n);
    allocator.markFiltered(slot(3), 4n);
    allocator.markFiltered(slot(5), 5n);
    allocator.markExported(slot(1));
    allocator.markExported(slot(6));
    // A filtered slot is terminal: a later export mark does not release it.
    allocator.markExported(slot(2));
    expect(allocator.declaration()).toMatchObject({
      lastEmitted: 6n,
      completeThrough: 1n,
      filtered: [
        { first: 2n, last: 4n, filterEpoch: 4n },
        { first: 5n, last: 5n, filterEpoch: 5n },
      ],
    });
  });

  it("ignores marks for unknown slots, other epochs and terminal slots", () => {
    const allocator = createSequenceAllocator({ clock: manualClock(E) });
    const one = allocator.allocate();
    allocator.markExported({ epoch: E, number: 2n });
    allocator.markExported({ epoch: E + 1n, number: 1n });
    allocator.markFiltered({ epoch: E, number: 0n }, 1n);
    expect(allocator.declaration().completeThrough).toBe(0n);
    allocator.markExported(one);
    allocator.markFailed(one);
    allocator.markFiltered(one, 3n);
    expect(allocator.declaration()).toMatchObject({
      completeThrough: 1n,
      filtered: [],
    });
  });

  it("seals on declare() of a close and rolls at the next allocation", () => {
    const clock = manualClock(E);
    const allocator = createSequenceAllocator({ clock });
    const one = allocator.allocate();
    allocator.markExported(one);
    // declaration() is read-only: it does not seal.
    allocator.declaration();
    expect(allocator.allocate()).toEqual({ epoch: E, number: 2n });
    allocator.markExported({ epoch: E, number: 2n });
    expect(allocator.declare()).toMatchObject({
      epoch: E,
      lastEmitted: 2n,
      completeThrough: 2n,
      previous: undefined,
    });
    // The roll is lazy: the epoch stays until the next allocation.
    expect(allocator.epoch()).toBe(E);
    expect(allocator.allocate()).toEqual({ epoch: E + 1n, number: 1n });
    expect(allocator.declaration()).toMatchObject({
      epoch: E + 1n,
      lastEmitted: 1n,
      completeThrough: 0n,
      filtered: [],
      previous: { epoch: E, lastEmitted: 2n, completeThrough: 2n },
    });
    clock.ms = E + 60_000n;
    allocator.markExported({ epoch: E + 1n, number: 1n });
    allocator.declare();
    expect(allocator.allocate()).toEqual({ epoch: E + 60_000n, number: 1n });
  });

  it("does not seal an open declaration", () => {
    const allocator = createSequenceAllocator({ clock: manualClock(E) });
    allocator.allocate();
    expect(allocator.declare()).toMatchObject({
      lastEmitted: 1n,
      completeThrough: 0n,
    });
    expect(allocator.allocate()).toEqual({ epoch: E, number: 2n });
  });

  it("seals a fresh epoch's (0, 0) declaration", () => {
    const allocator = createSequenceAllocator({ clock: manualClock(E) });
    expect(allocator.declare()).toMatchObject({
      epoch: E,
      lastEmitted: 0n,
      completeThrough: 0n,
    });
    expect(allocator.allocate()).toEqual({ epoch: E + 1n, number: 1n });
  });

  it("refuses to allocate past the maximum instead of wrapping", () => {
    const allocator = createSequenceAllocator({
      clock: manualClock(E),
      epoch: SEQUENCE_MAX,
    });
    allocator.declare();
    expect(() => allocator.allocate()).toThrow(SequenceError);
    expect(thrown(() => allocator.allocate())).toMatchObject({
      code: "sequence-overflow",
    });
    expect(() =>
      createSequenceAllocator({ clock: manualClock(E), epoch: -1n }),
    ).toThrow(SequenceError);
    expect(() =>
      createSequenceAllocator({
        clock: manualClock(E),
        epoch: SEQUENCE_MAX + 1n,
      }),
    ).toThrow(SequenceError);
  });

  it("never allocates in an epoch whose close was declared", () => {
    // Single-threaded JavaScript interleaves only at await points, so this
    // drives every allocate/declare interleaving of a short script.
    const allocator = createSequenceAllocator({ clock: manualClock(E) });
    const closed = new Set<bigint>();
    const seen = new Set<string>();
    const pending: { epoch: bigint; number: bigint }[] = [];
    let closes = 0;
    for (let round = 0; round < 300; round += 1) {
      if (round % 3 === 0) {
        const declared = allocator.declare();
        if (declared.completeThrough === declared.lastEmitted) {
          closed.add(declared.epoch);
          closes += 1;
        }
        continue;
      }
      const slot = allocator.allocate();
      expect(closed.has(slot.epoch)).toBe(false);
      const key = `${slot.epoch}:${slot.number}`;
      expect(seen.has(key)).toBe(false);
      seen.add(key);
      // Hold every fifth slot in flight across one declare, then export it.
      if (round % 5 === 1) {
        pending.push(slot);
      } else {
        allocator.markExported(slot);
        for (const held of pending.splice(0)) allocator.markExported(held);
      }
    }
    expect(closes).toBeGreaterThan(10);
  });
});
