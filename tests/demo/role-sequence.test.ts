import { create, toBinary } from "@bufbuild/protobuf";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  Heartbeat,
  PostQueue,
  RoleSequence,
  completenessSignal,
  heartbeatInterval,
  producerClockFromEnv,
  reportInstant,
  type ProducerClock,
} from "../../demo/role-sequence";
import {
  OccurrenceTimeSchema,
  ProducerCompletenessSignalSchema,
  SourceActivityState,
} from "../../src/generated";
import { bigintToInt128 } from "../../src/util/int128";

const MS = 1_000_000n;

/** A clock the test moves by hand, in nanoseconds. */
function manualClock(start: bigint): ProducerClock & { set(n: bigint): void } {
  let now = start;
  return {
    nowNanos: () => now,
    set: (value) => {
      now = value;
    },
  };
}

afterEach(() => {
  vi.useRealTimers();
});

describe("RoleSequence", () => {
  it("opens E0 at the clock's Unix ms, declared with one slot pending", () => {
    const clock = manualClock(1_794_000_000_123n * MS + 456n);
    const sequence = new RoleSequence(clock);
    expect(sequence.declaration()).toEqual({
      sequenceEpoch: 1_794_000_000_123n,
      lastEmitted: 1n,
      completeThrough: 0n,
    });
    const first = sequence.allocate();
    expect(first).toEqual({
      epoch: 1_794_000_000_123n,
      sequences: [1n],
      opened: false,
    });
    expect(sequence.declaration().lastEmitted).toBe(1n);
  });

  it("closes over the delivered slot, then opens a later epoch even when the clock steps back", () => {
    const clock = manualClock(1_000n * MS);
    const sequence = new RoleSequence(clock);
    const first = sequence.allocate();
    sequence.delivered(first.epoch, 1n);
    expect(sequence.declaration()).toEqual({
      sequenceEpoch: 1_000n,
      lastEmitted: 1n,
      completeThrough: 1n,
    });
    clock.set(10n * MS);
    const second = sequence.allocate();
    expect(second).toEqual({ epoch: 1_001n, sequences: [1n], opened: true });
    expect(sequence.declaration()).toEqual({
      sequenceEpoch: 1_001n,
      lastEmitted: 1n,
      completeThrough: 0n,
    });
    sequence.delivered(second.epoch, 1n);
    clock.set(5_000n * MS);
    const third = sequence.allocate();
    expect(third.epoch).toBe(5_000n);
    const seen = new Set([first.epoch, second.epoch, third.epoch]);
    expect(seen.size).toBe(3);
  });

  it("never moves complete_through past an undelivered slot", () => {
    const sequence = new RoleSequence(manualClock(1_000n * MS));
    sequence.delivered(sequence.allocate().epoch, 1n);
    const pair = sequence.allocate(2);
    expect(pair).toEqual({ epoch: 1_001n, sequences: [1n, 2n], opened: true });
    sequence.delivered(pair.epoch, 2n);
    expect(sequence.declaration().completeThrough).toBe(0n);
    sequence.delivered(pair.epoch, 1n);
    expect(sequence.declaration()).toEqual({
      sequenceEpoch: 1_001n,
      lastEmitted: 2n,
      completeThrough: 2n,
    });
  });

  it("refuses a delivery for an epoch that is no longer current", () => {
    const sequence = new RoleSequence(manualClock(1_000n * MS));
    const first = sequence.allocate();
    sequence.delivered(first.epoch, 1n);
    sequence.idleEpoch();
    expect(() => {
      sequence.delivered(first.epoch, 1n);
    }).toThrow(/not the current epoch/);
    expect(sequence.declaration()).toEqual({
      sequenceEpoch: 1_001n,
      lastEmitted: 0n,
      completeThrough: 0n,
    });
  });

  it("refuses an idle epoch while an allocated slot is undelivered", () => {
    const sequence = new RoleSequence(manualClock(1_000n * MS));
    const held = sequence.allocate();
    expect(() => sequence.idleEpoch()).toThrow(/undelivered/);
    expect(sequence.declaration()).toEqual({
      sequenceEpoch: 1_000n,
      lastEmitted: 1n,
      completeThrough: 0n,
    });
    sequence.delivered(held.epoch, 1n);
    expect(sequence.idleEpoch()).toBe(1_001n);
  });

  it("refuses to extend an open epoch: no slot is allocated without a declaration", () => {
    const sequence = new RoleSequence(manualClock(1_000n * MS));
    sequence.allocate();
    expect(() => sequence.allocate()).toThrow(/undelivered/);
    expect(() => sequence.allocate(2)).toThrow(/undelivered/);
    expect(sequence.declaration()).toEqual({
      sequenceEpoch: 1_000n,
      lastEmitted: 1n,
      completeThrough: 0n,
    });
  });

  it("widens a fresh epoch's one pending slot on its first allocation, so an approval and its revocation share E0", () => {
    const sequence = new RoleSequence(manualClock(1_000n * MS));
    expect(sequence.allocate(2)).toEqual({
      epoch: 1_000n,
      sequences: [1n, 2n],
      opened: false,
    });
    expect(sequence.declaration()).toEqual({
      sequenceEpoch: 1_000n,
      lastEmitted: 2n,
      completeThrough: 0n,
    });
    sequence.delivered(1_000n, 1n);
    expect(sequence.declaration()).toEqual({
      sequenceEpoch: 1_000n,
      lastEmitted: 2n,
      completeThrough: 1n,
    });
  });

  it("snapshots and restores an epoch mid-delivery", () => {
    const clock = manualClock(1_000n * MS);
    const sequence = new RoleSequence(clock);
    sequence.allocate();
    expect(sequence.snapshot()).toEqual({
      epoch: "1000",
      lastEmitted: "1",
      completeThrough: "0",
      allocatedThrough: "1",
      delivered: [],
    });
    const restored = RoleSequence.restore(clock, sequence.snapshot());
    restored.delivered(1_000n, 1n);
    expect(restored.declaration()).toEqual({
      sequenceEpoch: 1_000n,
      lastEmitted: 1n,
      completeThrough: 1n,
    });
    expect(restored.allocate()).toEqual({
      epoch: 1_001n,
      sequences: [1n],
      opened: true,
    });
  });

  it("refuses a saved state that contradicts itself", () => {
    const clock = manualClock(0n);
    expect(() =>
      RoleSequence.restore(clock, {
        epoch: "5",
        lastEmitted: "1",
        completeThrough: "2",
        allocatedThrough: "1",
        delivered: ["1", "2"],
      }),
    ).toThrow(/saved sequence state/);
    expect(() =>
      RoleSequence.restore(clock, {
        epoch: "x",
        lastEmitted: "1",
        completeThrough: "0",
        allocatedThrough: "0",
        delivered: [],
      }),
    ).toThrow(/saved sequence state/);
  });

  it("a fresh process after a saved epoch never reuses it, even on a pinned clock", () => {
    expect(
      RoleSequence.after(manualClock(1_000n * MS), 1_005n).declaration(),
    ).toEqual({ sequenceEpoch: 1_006n, lastEmitted: 1n, completeThrough: 0n });
    expect(
      RoleSequence.after(manualClock(2_000n * MS), 1_005n).declaration(),
    ).toEqual({ sequenceEpoch: 2_000n, lastEmitted: 1n, completeThrough: 0n });
  });

  it("reports each allocation, delivery and idle epoch through onChange", () => {
    let calls = 0;
    const sequence = new RoleSequence(manualClock(1_000n * MS), {
      onChange: () => {
        calls += 1;
      },
    });
    sequence.delivered(sequence.allocate().epoch, 1n);
    sequence.idleEpoch();
    expect(calls).toBe(3);
  });

  it("declares an idle epoch (0, 0), and the next allocation opens a new one", () => {
    const sequence = new RoleSequence(manualClock(1_000n * MS));
    sequence.delivered(sequence.allocate().epoch, 1n);
    const idle = sequence.idleEpoch();
    expect(idle).toBe(1_001n);
    expect(sequence.declaration()).toEqual({
      sequenceEpoch: 1_001n,
      lastEmitted: 0n,
      completeThrough: 0n,
    });
    const next = sequence.allocate();
    expect(next).toEqual({ epoch: 1_002n, sequences: [1n], opened: true });
  });
});

describe("environment", () => {
  it("pins the producer clock to SENTINEL_DEMO_PRODUCER_NANOS, else the wall clock", () => {
    const pinned = producerClockFromEnv({
      SENTINEL_DEMO_PRODUCER_NANOS: "1700000000000000000",
    });
    expect(pinned.nowNanos()).toBe(1_700_000_000_000_000_000n);
    const wall = producerClockFromEnv({}, () => 42n);
    expect(wall.nowNanos()).toBe(42n);
    for (const bad of ["", "12a", "-1", "1.5", " 1"]) {
      expect(() =>
        producerClockFromEnv({ SENTINEL_DEMO_PRODUCER_NANOS: bad }),
      ).toThrow(/SENTINEL_DEMO_PRODUCER_NANOS/);
    }
  });

  it("reads the heartbeat interval: 15 s default, 0 off, 1000..59999 ms", () => {
    expect(heartbeatInterval({})).toBe(15_000);
    expect(heartbeatInterval({ SENTINEL_DEMO_HEARTBEAT_MS: "0" })).toBe(0);
    expect(heartbeatInterval({ SENTINEL_DEMO_HEARTBEAT_MS: "1000" })).toBe(
      1_000,
    );
    expect(heartbeatInterval({ SENTINEL_DEMO_HEARTBEAT_MS: "59999" })).toBe(
      59_999,
    );
    for (const bad of ["999", "60000", "abc", "", "1e3", "-5", "2000.5"]) {
      expect(() =>
        heartbeatInterval({ SENTINEL_DEMO_HEARTBEAT_MS: bad }),
      ).toThrow(/SENTINEL_DEMO_HEARTBEAT_MS/);
    }
  });
});

describe("report instant", () => {
  it("never goes below activitySince or the last reported instant", () => {
    const clock = manualClock(2_000n);
    const state = { lastReported: 0n, activitySince: 1_500n };
    expect(reportInstant(clock, state)).toBe(2_000n);
    clock.set(1_000n);
    expect(reportInstant(clock, state)).toBe(2_000n);
    const early = { lastReported: 0n, activitySince: 3_000n };
    expect(reportInstant(clock, early)).toBe(3_000n);
    clock.set(4_000n);
    expect(reportInstant(clock, early)).toBe(4_000n);
  });
});

describe("completeness signal (#550 restatement contract)", () => {
  it("is ACTIVE on the unix clock with zero uncertainty and a constant activitySince", () => {
    const signal = completenessSignal(
      { sequenceEpoch: 7n, lastEmitted: 1n, completeThrough: 0n },
      3n,
      2_000n,
      1_000n,
    );
    expect(signal.sequenceEpoch).toBe(7n);
    expect(signal.lastEmitted).toBe(1n);
    expect(signal.completeThrough).toBe(0n);
    expect(signal.acknowledgedFilterEpoch).toBe(3n);
    expect(signal.activity).toBe(SourceActivityState.ACTIVE);
    expect(signal.activitySince).toEqual(
      create(OccurrenceTimeSchema, {
        clockDomainId: "unix",
        nanoseconds: bigintToInt128(1_000n),
        uncertaintyNanoseconds: 0n,
      }),
    );
    expect(signal.producerReportedAt?.clockDomainId).toBe("unix");
    expect(signal.producerReportedAt?.uncertaintyNanoseconds).toBe(0n);
  });

  it("encodes two restatements identically once producerReportedAt nanoseconds are zeroed", () => {
    const declaration = {
      sequenceEpoch: 1_794_000_000_123n,
      lastEmitted: 1n,
      completeThrough: 1n,
    };
    const since = 1_794_000_000_000_000_000n;
    const a = completenessSignal(
      declaration,
      2n,
      since + 15n * 1_000n * MS,
      since,
    );
    const b = completenessSignal(
      declaration,
      2n,
      since + 30n * 1_000n * MS,
      since,
    );
    expect(toBinary(ProducerCompletenessSignalSchema, a)).not.toEqual(
      toBinary(ProducerCompletenessSignalSchema, b),
    );
    for (const signal of [a, b]) {
      if (signal.producerReportedAt === undefined) {
        throw new Error("producerReportedAt is missing");
      }
      signal.producerReportedAt.nanoseconds = bigintToInt128(0n);
    }
    expect(toBinary(ProducerCompletenessSignalSchema, a)).toEqual(
      toBinary(ProducerCompletenessSignalSchema, b),
    );
  });
});

/** A send function the test resolves by hand, recording every body. */
function manualSend() {
  const sent: string[] = [];
  const pending: Array<(status: number) => void> = [];
  return {
    sent,
    pending,
    send: (body: Uint8Array) => {
      sent.push(new TextDecoder().decode(body));
      return new Promise<number>((resolve) => {
        pending.push(resolve);
      });
    },
  };
}

const bytes = (text: string) => new TextEncoder().encode(text);
const tick = () => new Promise((resolve) => setImmediate(resolve));

describe("PostQueue", () => {
  it("sends one at a time, in order, building each body at send time", async () => {
    const wire = manualSend();
    const queue = new PostQueue(wire.send);
    let state = "a";
    const first = queue.enqueue(() => bytes(`first:${state}`));
    const second = queue.enqueue(() => bytes(`second:${state}`));
    await tick();
    expect(wire.sent).toEqual(["first:a"]);
    state = "b";
    wire.pending[0]?.(200);
    expect(await first).toBe(200);
    await tick();
    expect(wire.sent).toEqual(["first:a", "second:b"]);
    wire.pending[1]?.(409);
    expect(await second).toBe(409);
  });

  it("skips a post whose build returns null", async () => {
    const wire = manualSend();
    const queue = new PostQueue(wire.send);
    expect(await queue.enqueue(() => null)).toBeNull();
    expect(wire.sent).toEqual([]);
  });

  it("resolves 0 on a transport error and never rejects", async () => {
    const queue = new PostQueue(() =>
      Promise.reject(new Error("ECONNREFUSED")),
    );
    await expect(queue.enqueue(() => bytes("x"))).resolves.toBe(0);
    const throwing = new PostQueue(() => {
      throw new Error("reset");
    });
    await expect(throwing.enqueue(() => bytes("y"))).resolves.toBe(0);
    const failingBuild = new PostQueue(() => Promise.resolve(200));
    await expect(
      failingBuild.enqueue(() => {
        throw new Error("bad build");
      }),
    ).resolves.toBe(0);
  });

  it("abandons queued posts on close: they resolve null and are never sent", async () => {
    const wire = manualSend();
    const queue = new PostQueue(wire.send);
    const first = queue.enqueue(() => bytes("first"));
    const second = queue.enqueue(() => bytes("second"));
    await tick();
    queue.abandon();
    wire.pending[0]?.(200);
    expect(await first).toBe(200);
    expect(await second).toBeNull();
    expect(wire.sent).toEqual(["first"]);
    expect(await queue.enqueue(() => bytes("third"))).toBeNull();
  });
});

describe("Heartbeat", () => {
  function setup() {
    vi.useFakeTimers();
    const sent: string[] = [];
    const queue = new PostQueue((body) => {
      sent.push(new TextDecoder().decode(body));
      return Promise.resolve(200);
    });
    const state = { inFlight: false, declaration: "E0(1,0)" };
    const statuses: number[] = [];
    const heartbeat = new Heartbeat({
      intervalMs: 1_000,
      queue,
      inFlight: () => state.inFlight,
      build: () => bytes(state.declaration),
      onStatus: (status) => statuses.push(status),
    });
    return { sent, state, heartbeat, queue, statuses };
  }

  it("restates every interval, including during a declared wait, and stops", async () => {
    const { sent, state, heartbeat, statuses } = setup();
    heartbeat.start();
    await vi.advanceTimersByTimeAsync(1_000);
    expect(sent).toEqual(["E0(1,0)"]);
    state.declaration = "E1(1,0) stalled";
    await vi.advanceTimersByTimeAsync(1_000);
    expect(sent).toEqual(["E0(1,0)", "E1(1,0) stalled"]);
    expect(statuses).toEqual([200, 200]);
    heartbeat.stop();
    await vi.advanceTimersByTimeAsync(5_000);
    expect(sent).toHaveLength(2);
  });

  it("posts nothing while a delivery is in flight, then exactly one catch-up after it ends", async () => {
    const { sent, state, heartbeat } = setup();
    heartbeat.start();
    state.inFlight = true;
    state.declaration = "E1(1,0) mid-delivery";
    await vi.advanceTimersByTimeAsync(1_000);
    await vi.advanceTimersByTimeAsync(1_000);
    expect(sent).toEqual([]);
    state.inFlight = false;
    state.declaration = "E1(1,1)";
    heartbeat.deliveryEnded();
    await vi.advanceTimersByTimeAsync(0);
    expect(sent).toEqual(["E1(1,1)"]);
    heartbeat.deliveryEnded();
    await vi.advanceTimersByTimeAsync(0);
    expect(sent).toEqual(["E1(1,1)"]);
    await vi.advanceTimersByTimeAsync(1_000);
    expect(sent).toEqual(["E1(1,1)", "E1(1,1)"]);
    heartbeat.stop();
  });

  it("decides the skip at send time: a tick queued behind a busy post cannot post mid-delivery", async () => {
    vi.useFakeTimers();
    const sent: string[] = [];
    const release: Array<(status: number) => void> = [];
    const queue = new PostQueue((body) => {
      sent.push(new TextDecoder().decode(body));
      return new Promise<number>((resolve) => {
        release.push(resolve);
      });
    });
    const state = { inFlight: false, declaration: "E0(1,1)" };
    const heartbeat = new Heartbeat({
      intervalMs: 1_000,
      queue,
      inFlight: () => state.inFlight,
      build: () => bytes(state.declaration),
    });
    heartbeat.start();
    const busy = queue.enqueue(() => bytes("busy"));
    await vi.advanceTimersByTimeAsync(1_000);
    expect(sent).toEqual(["busy"]);
    state.inFlight = true;
    state.declaration = "E1(1,0) mid-delivery";
    release[0]?.(200);
    await busy;
    await vi.advanceTimersByTimeAsync(0);
    expect(sent).toEqual(["busy"]);
    state.inFlight = false;
    state.declaration = "E1(1,1)";
    heartbeat.deliveryEnded();
    await vi.advanceTimersByTimeAsync(0);
    expect(sent).toEqual(["busy", "E1(1,1)"]);
    release[1]?.(200);
    heartbeat.stop();
  });

  it("is off at interval 0", async () => {
    const { sent, heartbeat } = setup();
    const off = new Heartbeat({
      intervalMs: 0,
      queue: new PostQueue(() => Promise.resolve(200)),
      inFlight: () => false,
      build: () => bytes("never"),
    });
    off.start();
    await vi.advanceTimersByTimeAsync(10_000);
    off.deliveryEnded();
    expect(sent).toEqual([]);
    heartbeat.stop();
  });
});
