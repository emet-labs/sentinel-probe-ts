import { fromBinary, toBinary } from "@bufbuild/protobuf";
import { describe, expect, it } from "vitest";
import {
  createSequenceAllocator,
  type SequenceDeclaration,
  type UnixClock,
} from "../../src/emission/sequence";
import {
  ProducerCompletenessSignalSchema,
  type ProducerCompletenessSignal,
} from "../../src/generated";
import {
  buildCompletenessSignal,
  createCompletenessHeartbeat,
} from "../../src/otlp/completeness";
import { int128ToBigint } from "../../src/util/int128";

// SDK obligations C1-C7 of formal/wire-spec.md section 5, on the allocator and
// the heartbeat that reads it.
const E = 1_794_000_000_000n;
const MS = 1_000_000n;

function manualClock(ms: bigint): UnixClock & { ms: bigint } {
  const clock = {
    ms,
    nowUnixNanos(): bigint {
      return clock.ms * MS;
    },
  };
  return clock;
}

/** One hook entry: the attempt first (C1), then the slot. */
function hookEntry(allocator: ReturnType<typeof createSequenceAllocator>) {
  allocator.noteAttempt();
  return allocator.allocate();
}

describe("C1 attempted", () => {
  it("counts a hook entry before any slot exists", () => {
    const allocator = createSequenceAllocator({ clock: manualClock(E) });
    expect(allocator.declaration()).toMatchObject({
      lastEmitted: 0n,
      attempted: 0n,
    });
    allocator.noteAttempt();
    expect(allocator.declaration()).toMatchObject({
      lastEmitted: 0n,
      attempted: 1n,
    });
  });

  it("allocate() never counts an attempt", () => {
    const allocator = createSequenceAllocator({ clock: manualClock(E) });
    allocator.allocate();
    allocator.allocate();
    expect(allocator.declaration()).toMatchObject({
      lastEmitted: 2n,
      attempted: 0n,
    });
  });

  it("keeps attempted >= lastEmitted when every entry allocates", () => {
    const allocator = createSequenceAllocator({ clock: manualClock(E) });
    for (let i = 0; i < 5; i += 1) hookEntry(allocator);
    expect(allocator.declaration()).toMatchObject({
      lastEmitted: 5n,
      attempted: 5n,
    });
  });

  it("shows a lost attempt: a hook entry that fails before allocate()", () => {
    const allocator = createSequenceAllocator({ clock: manualClock(E) });
    hookEntry(allocator);
    allocator.noteAttempt(); // entry two failed before reaching allocate()
    const declared = allocator.declaration();
    expect(declared.attempted).toBe(2n);
    expect(declared.lastEmitted).toBe(1n);
  });

  it("rolls a sealed epoch exactly as allocate() would, then counts there", () => {
    const clock = manualClock(E);
    const allocator = createSequenceAllocator({ clock });
    hookEntry(allocator);
    allocator.markExported({ epoch: E, number: 1n });
    allocator.declare(); // closes and seals
    clock.ms = E + 25n;
    // The lost attempt: nothing is ever allocated for it.
    allocator.noteAttempt();
    expect(allocator.epoch()).toBe(E + 25n);
    expect(allocator.declaration()).toMatchObject({
      epoch: E + 25n,
      lastEmitted: 0n,
      attempted: 1n,
      predecessorEpoch: E,
      previous: { epoch: E, lastEmitted: 1n, attempted: 1n },
    });
    // The allocation that follows lands in the already-rolled epoch.
    expect(allocator.allocate()).toEqual({ epoch: E + 25n, number: 1n });
  });

  it("does not roll or count when the rollover cannot be formed", () => {
    const allocator = createSequenceAllocator({
      clock: manualClock(E),
      epoch: BigInt(Number.MAX_SAFE_INTEGER),
    });
    allocator.declare();
    expect(() => allocator.noteAttempt()).toThrow();
    expect(allocator.declaration().attempted).toBe(0n);
  });
});

describe("C2 sealed_at", () => {
  it("a heartbeat between noteAttempt and allocate does not seal (amended C2)", () => {
    const allocator = createSequenceAllocator({ clock: manualClock(E) });
    allocator.noteAttempt(); // hook entry begun, allocate() pending
    const during = allocator.declare();
    expect(during.sealedAt).toBeUndefined();
    expect(during).toMatchObject({
      lastEmitted: 0n,
      completeThrough: 0n,
      attempted: 1n,
    });
    // The pending allocate lands in the same epoch: nothing sealed it.
    expect(allocator.allocate()).toEqual({ epoch: E, number: 1n });
    expect(allocator.declare().sealedAt).toBeUndefined();
  });

  it("stays open with complete_through == last_emitted while attempted > last_emitted", () => {
    const allocator = createSequenceAllocator({ clock: manualClock(E) });
    hookEntry(allocator);
    allocator.noteAttempt(); // second entry pending
    allocator.markExported({ epoch: E, number: 1n });
    const open = allocator.declare();
    expect(open).toMatchObject({
      lastEmitted: 1n,
      completeThrough: 1n,
      attempted: 2n,
    });
    expect(open.sealedAt).toBeUndefined();
    expect(allocator.allocate()).toEqual({ epoch: E, number: 2n });
  });

  it("seals on the first declaration after the pending allocate completes", () => {
    const clock = manualClock(E);
    const allocator = createSequenceAllocator({ clock });
    hookEntry(allocator);
    allocator.noteAttempt();
    allocator.markExported({ epoch: E, number: 1n });
    expect(allocator.declare().sealedAt).toBeUndefined();
    const slot = allocator.allocate();
    allocator.markExported(slot);
    clock.ms = E + 3n;
    const closed = allocator.declare();
    expect(closed.sealedAt).toBe((E + 3n) * MS);
    expect(closed.attempted).toBe(closed.lastEmitted);
  });

  it("never seals an epoch with attempted > last_emitted (a lost attempt)", () => {
    const allocator = createSequenceAllocator({ clock: manualClock(E) });
    hookEntry(allocator);
    allocator.noteAttempt(); // fails before allocate(), forever
    allocator.markExported({ epoch: E, number: 1n });
    for (let i = 0; i < 3; i += 1) {
      const d = allocator.declare();
      expect(d.sealedAt).toBeUndefined();
      expect(d.attempted).toBeGreaterThan(d.lastEmitted);
    }
    allocator.noteAttempt(); // no roll: the epoch is still open
    expect(allocator.epoch()).toBe(E);
  });

  it("still seals an idle epoch with no attempts", () => {
    const allocator = createSequenceAllocator({ clock: manualClock(E) });
    expect(allocator.declare().sealedAt).toBe(E * MS);
  });

  it("is absent while open and set by the first closing declaration", () => {
    const clock = manualClock(E);
    const allocator = createSequenceAllocator({ clock });
    hookEntry(allocator);
    expect(allocator.declare().sealedAt).toBeUndefined();
    allocator.markExported({ epoch: E, number: 1n });
    clock.ms = E + 7n;
    expect(allocator.declare().sealedAt).toBe((E + 7n) * MS);
  });

  it("takes the caller's report instant, the same clock as the row", () => {
    const allocator = createSequenceAllocator({ clock: manualClock(E) });
    expect(allocator.declare(123n).sealedAt).toBe(123n);
  });

  it("never moves across idle re-declarations", () => {
    const clock = manualClock(E);
    const allocator = createSequenceAllocator({ clock });
    const first = allocator.declare().sealedAt;
    clock.ms = E + 5_000n;
    expect(allocator.declare(clock.ms * MS).sealedAt).toBe(first);
    clock.ms = E + 9_000n;
    expect(allocator.declare().sealedAt).toBe(first);
  });
});

describe("C3 roll", () => {
  it("chains predecessor_epoch and keeps the closing declaration", () => {
    const clock = manualClock(E);
    const allocator = createSequenceAllocator({ clock });
    hookEntry(allocator);
    allocator.markExported({ epoch: E, number: 1n });
    const closing = allocator.declare();
    clock.ms = E + 10n;
    hookEntry(allocator);
    clock.ms = E + 20n;
    hookEntry(allocator);
    const declared = allocator.declaration();
    expect(declared.predecessorEpoch).toBe(E);
    expect(declared.previous).toEqual({
      epoch: E,
      lastEmitted: 1n,
      completeThrough: 1n,
      predecessorEpoch: undefined,
      sealedAt: closing.sealedAt,
      attempted: 1n,
    });
  });

  it("links a chain of three epochs", () => {
    const clock = manualClock(E);
    const allocator = createSequenceAllocator({ clock });
    const epochs: bigint[] = [];
    for (let i = 0; i < 3; i += 1) {
      clock.ms += 10n;
      const slot = hookEntry(allocator);
      epochs.push(slot.epoch);
      allocator.markExported(slot);
      allocator.declare();
    }
    expect(allocator.declaration().predecessorEpoch).toBe(epochs[1]);
    expect(allocator.declaration().previous?.predecessorEpoch).toBe(epochs[0]);
    expect(allocator.declaration().previous?.epoch).toBe(epochs[1]);
  });
});

describe("C4 restart", () => {
  it("sets predecessor_epoch only when a previous epoch is persisted", () => {
    const withPrevious = createSequenceAllocator({
      clock: manualClock(E),
      previousEpoch: E - 1_000n,
    });
    expect(withPrevious.declaration().predecessorEpoch).toBe(E - 1_000n);
    const without = createSequenceAllocator({ clock: manualClock(E) });
    expect(without.declaration().predecessorEpoch).toBeUndefined();
  });

  it("does not persist attempted: a new allocator starts at zero", () => {
    const first = createSequenceAllocator({ clock: manualClock(E) });
    first.noteAttempt();
    first.noteAttempt();
    const second = createSequenceAllocator({
      clock: manualClock(E),
      previousEpoch: first.epoch(),
    });
    expect(second.declaration().attempted).toBe(0n);
  });
});

function heartbeatOver(
  source: Parameters<typeof createCompletenessHeartbeat>[0]["source"],
  clock: UnixClock,
) {
  const sent: ProducerCompletenessSignal[] = [];
  const heartbeat = createCompletenessHeartbeat({
    source,
    exporter: {
      export(signal) {
        sent.push(signal);
        return Promise.resolve({ accepted: false, status: 409, body: "" });
      },
    },
    clock,
    intervalMs: 0,
  });
  return { heartbeat, sent };
}

describe("heartbeat emits the four fields", () => {
  it("sends attempted, sealed_at, predecessor_epoch and superseded on the re-send", async () => {
    const clock = manualClock(E);
    const allocator = createSequenceAllocator({ clock });
    const { heartbeat, sent } = heartbeatOver(allocator, clock);
    hookEntry(allocator);
    allocator.markExported({ epoch: E, number: 1n });
    await heartbeat.report(); // closes: not accepted, so it will be re-sent
    const closing = sent[0]!;
    expect(closing.attempted).toBe(1n);
    expect(closing.predecessorEpoch).toBeUndefined();
    expect(closing.superseded).toBeUndefined();
    const sealedAt = int128ToBigint(closing.sealedAt!.nanoseconds!);
    expect(sealedAt).toBe(E * MS);

    clock.ms = E + 10n;
    hookEntry(allocator);
    sent.length = 0;
    await heartbeat.report();
    const [resend, current] = sent;
    expect(resend).toMatchObject({
      sequenceEpoch: E,
      attempted: 1n,
      superseded: true,
    });
    expect(int128ToBigint(resend!.sealedAt!.nanoseconds!)).toBe(sealedAt);
    expect(resend!.predecessorEpoch).toBeUndefined();
    expect(current).toMatchObject({
      sequenceEpoch: E + 10n,
      predecessorEpoch: E,
      attempted: 1n,
    });
    expect(current!.sealedAt).toBeUndefined();
    expect(current!.superseded).toBeUndefined();

    // A second re-send changes nothing but the report instant.
    clock.ms = E + 17n;
    sent.length = 0;
    await heartbeat.report();
    const again = sent[0]!;
    expect(again.superseded).toBe(true);
    expect(again.attempted).toBe(1n);
    expect(int128ToBigint(again.sealedAt!.nanoseconds!)).toBe(sealedAt);
    expect(int128ToBigint(again.producerReportedAt!.nanoseconds!)).toBe(
      (E + 17n) * MS,
    );
  });

  it("C7: sealed_at is never after the row that carries it or any later row", async () => {
    const clock = manualClock(E);
    const allocator = createSequenceAllocator({ clock });
    const { heartbeat, sent } = heartbeatOver(allocator, clock);
    await heartbeat.report();
    clock.ms = E - 500n; // the wall clock steps back
    await heartbeat.report();
    clock.ms = E + 40n;
    await heartbeat.report();
    const sealedAt = int128ToBigint(sent[0]!.sealedAt!.nanoseconds!);
    for (const row of sent) {
      expect(sealedAt).toBeLessThanOrEqual(
        int128ToBigint(row.producerReportedAt!.nanoseconds!),
      );
      expect(int128ToBigint(row.sealedAt!.nanoseconds!)).toBe(sealedAt);
    }
  });

  it("reads the sealing instant from the row's own report clock", async () => {
    const clock = manualClock(E);
    const allocator = createSequenceAllocator({ clock });
    const { heartbeat, sent } = heartbeatOver(allocator, clock);
    await heartbeat.report();
    expect(int128ToBigint(sent[0]!.sealedAt!.nanoseconds!)).toBe(
      int128ToBigint(sent[0]!.producerReportedAt!.nanoseconds!),
    );
    expect(sent[0]!.sealedAt?.clockDomainId).toBe("unix");
  });

  it("(e) a source without the fields yields a legacy row: none of the four are set", async () => {
    const clock = manualClock(E);
    const legacy = {
      declaration(): SequenceDeclaration {
        return {
          epoch: E,
          lastEmitted: 1n,
          completeThrough: 1n,
          filtered: [],
          previous: undefined,
        };
      },
      declare(): SequenceDeclaration {
        return this.declaration();
      },
    };
    const { heartbeat, sent } = heartbeatOver(legacy, clock);
    await heartbeat.report();
    const decoded = fromBinary(
      ProducerCompletenessSignalSchema,
      toBinary(ProducerCompletenessSignalSchema, sent[0]!),
    );
    expect(decoded.attempted).toBeUndefined();
    expect(decoded.sealedAt).toBeUndefined();
    expect(decoded.predecessorEpoch).toBeUndefined();
    expect(decoded.superseded).toBeUndefined();
  });

  it("builder: absent fields are unset, present fields (even zero) are set", () => {
    const base = {
      sequenceEpoch: 1n,
      lastEmitted: 0n,
      completeThrough: 0n,
      acknowledgedFilterEpoch: 0n,
      activity: "active" as const,
      reportedAtNanos: 5n,
      activitySinceNanos: 5n,
    };
    const bare = buildCompletenessSignal(base);
    expect(bare.attempted).toBeUndefined();
    const full = fromBinary(
      ProducerCompletenessSignalSchema,
      toBinary(
        ProducerCompletenessSignalSchema,
        buildCompletenessSignal({
          ...base,
          attempted: 0n,
          predecessorEpoch: 0n,
          sealedAtNanos: 5n,
          superseded: true,
        }),
      ),
    );
    expect(full.attempted).toBe(0n);
    expect(full.predecessorEpoch).toBe(0n);
    expect(full.sealedAt?.clockDomainId).toBe("unix");
    expect(full.superseded).toBe(true);
  });
});
