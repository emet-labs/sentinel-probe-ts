/**
 * Role-owned causality state for the production-change demo roles (#472).
 *
 * Pure apart from the heartbeat's timer: no I/O, no process state. Each role
 * process owns one {@link RoleSequence} (its Sequence Epochs and sequence
 * numbers), one {@link ProducerClock}, one {@link PostQueue} that serialises
 * every completeness post, and one {@link Heartbeat}.
 *
 * TODO(#461): replace the allocator and heartbeat with the SDK helper once it
 * ships. Its "heartbeat on shutdown" must not apply to a stalled approval: a
 * stalled role is a crash before flush, and must go silent.
 */
import { create } from "@bufbuild/protobuf";
import {
  OccurrenceTimeSchema,
  ProducerCompletenessSignalSchema,
  SourceActivityState,
  type ProducerCompletenessSignal,
} from "../src/generated";
import { bigintToInt128 } from "../src/util/int128";
import type { ProducerClock } from "./role-env";

const NANOS_PER_MS = 1_000_000n;

export {
  DEFAULT_HEARTBEAT_MS,
  heartbeatInterval,
  producerClockFromEnv,
  type ProducerClock,
} from "./role-env";

/** What the role currently declares for its latest Sequence Epoch. */
export interface Declaration {
  sequenceEpoch: bigint;
  lastEmitted: bigint;
  completeThrough: bigint;
}

/**
 * A role's sequence state as it is saved to disk, every number in decimal, so
 * a restarted process can resume the epoch it stalled on (any-order demo).
 */
export interface SequenceState {
  epoch: string;
  lastEmitted: string;
  completeThrough: string;
  allocatedThrough: string;
  /** Delivered slots of the current epoch, ascending. */
  delivered: string[];
}

export interface RoleSequenceOptions {
  /** Called after every allocation, delivery and idle epoch; never on construction. */
  onChange?: () => void;
}

/** The slots one allocation reserved. */
export interface Allocation {
  epoch: bigint;
  sequences: bigint[];
  /** True when the allocation opened a new Sequence Epoch. */
  opened: boolean;
}

/**
 * Sequence Epochs and sequence numbers for one role.
 *
 * - `E0` is the clock's Unix ms at construction, declared `(last_emitted 1,
 *   complete_through 0)`: one slot pending. The first allocation spends it.
 * - A fresh, never-allocated epoch is widened by its first allocation: asked
 *   for more slots than it declared, it raises `last_emitted` on the same
 *   epoch instead of refusing, so an approval and its revocation can share
 *   the barrier epoch. Admission allows it: the activation barrier pins only
 *   `sequence_epoch` and `complete_through 0` (`compile/src/filter.rs`
 *   `activation_watermarks_for`), and the ledger lets `last_emitted` grow in
 *   an open epoch (`core/src/evidence.rs` `record_source`).
 * - An allocation on an epoch that holds a declared close opens
 *   `E' = max(E + 1, now ms)`: it never regresses and never reuses an epoch
 *   (#376, ADR-0035), even when the clock steps back. An allocation on an
 *   epoch that still has an undelivered slot is refused: the role never
 *   allocates a slot it has not declared, so a trigger source always
 *   declares a new epoch before it acts (review N2).
 * - An idle epoch is refused while a slot is undelivered, and a delivery
 *   for an epoch that is no longer current is refused: the role never
 *   declares a close over an Event it still holds (review N1).
 * - `complete_through` moves only over the contiguous delivered prefix. It
 *   never exceeds what was delivered; `last_emitted` may run ahead, which
 *   only keeps a Watermark open.
 */
export class RoleSequence {
  private readonly clock: ProducerClock;
  private readonly onChange: (() => void) | undefined;
  private epoch: bigint;
  private lastEmitted: bigint;
  private completeThrough: bigint;
  private allocatedThrough = 0n;
  private deliveredSlots = new Set<bigint>();

  constructor(clock: ProducerClock, options: RoleSequenceOptions = {}) {
    this.clock = clock;
    this.onChange = options.onChange;
    this.epoch = clock.nowNanos() / NANOS_PER_MS;
    this.lastEmitted = 1n;
    this.completeThrough = 0n;
  }

  /**
   * A sequence resumed from a saved state: the same epoch, its allocations
   * and deliveries. Throws when the state contradicts itself.
   */
  static restore(
    clock: ProducerClock,
    state: SequenceState,
    options: RoleSequenceOptions = {},
  ): RoleSequence {
    const decimal = (name: string, value: unknown): bigint => {
      if (typeof value !== "string" || !/^\d+$/.test(value)) {
        throw new Error(
          `saved sequence state is inconsistent: ${name} ${JSON.stringify(value)} is not a non-negative decimal`,
        );
      }
      return BigInt(value);
    };
    const epoch = decimal("epoch", state.epoch);
    const lastEmitted = decimal("lastEmitted", state.lastEmitted);
    const completeThrough = decimal("completeThrough", state.completeThrough);
    const allocatedThrough = decimal(
      "allocatedThrough",
      state.allocatedThrough,
    );
    if (!Array.isArray(state.delivered)) {
      throw new Error(
        "saved sequence state is inconsistent: delivered is not a list",
      );
    }
    const delivered = new Set<bigint>();
    for (const slot of state.delivered) {
      delivered.add(decimal("delivered slot", slot));
    }
    if (allocatedThrough > lastEmitted) {
      throw new Error(
        `saved sequence state is inconsistent: allocatedThrough ${allocatedThrough.toString()} exceeds lastEmitted ${lastEmitted.toString()}`,
      );
    }
    for (const slot of delivered) {
      if (slot < 1n || slot > allocatedThrough) {
        throw new Error(
          `saved sequence state is inconsistent: delivered slot ${slot.toString()} lies outside 1..${allocatedThrough.toString()}`,
        );
      }
    }
    let prefix = 0n;
    while (delivered.has(prefix + 1n)) {
      prefix += 1n;
    }
    if (prefix !== completeThrough) {
      throw new Error(
        `saved sequence state is inconsistent: completeThrough ${completeThrough.toString()} is not the delivered prefix ${prefix.toString()}`,
      );
    }
    const sequence = new RoleSequence(clock, options);
    sequence.epoch = epoch;
    sequence.lastEmitted = lastEmitted;
    sequence.completeThrough = completeThrough;
    sequence.allocatedThrough = allocatedThrough;
    sequence.deliveredSlots = delivered;
    return sequence;
  }

  /**
   * A fresh process after a saved epoch: `E0 = max(now ms, previous + 1)`,
   * declared `(1, 0)`, so it never reuses the saved epoch, even on a pinned
   * clock.
   */
  static after(
    clock: ProducerClock,
    previousEpoch: bigint,
    options: RoleSequenceOptions = {},
  ): RoleSequence {
    const sequence = new RoleSequence(clock, options);
    if (sequence.epoch <= previousEpoch) {
      sequence.epoch = previousEpoch + 1n;
    }
    return sequence;
  }

  /** The state a restarted process resumes from ({@link RoleSequence.restore}). */
  snapshot(): SequenceState {
    return {
      epoch: this.epoch.toString(),
      lastEmitted: this.lastEmitted.toString(),
      completeThrough: this.completeThrough.toString(),
      allocatedThrough: this.allocatedThrough.toString(),
      delivered: [...this.deliveredSlots]
        .sort((a, b) => (a < b ? -1 : a > b ? 1 : 0))
        .map((slot) => slot.toString()),
    };
  }

  allocate(n = 1): Allocation {
    const allocation = this.allocateSlots(n);
    this.onChange?.();
    return allocation;
  }

  private allocateSlots(n: number): Allocation {
    if (!Number.isInteger(n) || n < 1) {
      throw new Error("allocate takes a positive slot count");
    }
    const count = BigInt(n);
    const unspent = this.lastEmitted - this.allocatedThrough;
    if (unspent >= count) {
      return {
        epoch: this.epoch,
        sequences: this.take(count),
        opened: false,
      };
    }
    if (
      this.allocatedThrough === 0n &&
      this.completeThrough === 0n &&
      this.lastEmitted > 0n
    ) {
      // A fresh epoch's first allocation widens its pending slot.
      this.lastEmitted = count;
      return {
        epoch: this.epoch,
        sequences: this.take(count),
        opened: false,
      };
    }
    if (this.closed()) {
      this.openEpoch();
      this.lastEmitted = count;
      return { epoch: this.epoch, sequences: this.take(count), opened: true };
    }
    throw new Error(
      `epoch ${this.epoch.toString()} has an undelivered slot; deliver it before allocating again`,
    );
  }

  delivered(epoch: bigint, sequence: bigint): void {
    if (epoch !== this.epoch) {
      throw new Error(
        `epoch ${epoch.toString()} is not the current epoch ${this.epoch.toString()}; its delivery cannot be declared`,
      );
    }
    if (sequence < 1n || sequence > this.allocatedThrough) {
      throw new Error(
        `sequence ${sequence.toString()} was not allocated in epoch ${epoch.toString()}`,
      );
    }
    this.deliveredSlots.add(sequence);
    while (this.deliveredSlots.has(this.completeThrough + 1n)) {
      this.completeThrough += 1n;
    }
    this.onChange?.();
  }

  /** Opens `E'` declared `(0, 0)`: a declared close with nothing emitted. */
  idleEpoch(): bigint {
    if (this.allocatedThrough > this.completeThrough) {
      throw new Error(
        `epoch ${this.epoch.toString()} has an undelivered slot; an idle epoch would declare a close over it`,
      );
    }
    this.openEpoch();
    this.lastEmitted = 0n;
    this.onChange?.();
    return this.epoch;
  }

  declaration(): Declaration {
    return {
      sequenceEpoch: this.epoch,
      lastEmitted: this.lastEmitted,
      completeThrough: this.completeThrough,
    };
  }

  private closed(): boolean {
    return (
      this.completeThrough === this.lastEmitted &&
      this.allocatedThrough === this.lastEmitted
    );
  }

  private openEpoch(): void {
    const now = this.clock.nowNanos() / NANOS_PER_MS;
    this.epoch = now > this.epoch ? now : this.epoch + 1n;
    this.completeThrough = 0n;
    this.allocatedThrough = 0n;
    this.deliveredSlots = new Set();
  }

  private take(count: bigint): bigint[] {
    const sequences: bigint[] = [];
    for (let index = 0n; index < count; index += 1n) {
      this.allocatedThrough += 1n;
      sequences.push(this.allocatedThrough);
    }
    return sequences;
  }
}

/** Mutable report-instant state for one role process. */
export interface ReportState {
  lastReported: bigint;
  /** Constant for the process: the role's start instant. */
  activitySince: bigint;
}

/**
 * `max(now, last reported, activitySince)`. Without the clamp a backward
 * wall-clock step would report before `activitySince`, which Sentinel refuses
 * (`ActivitySinceAfterReport`) on every later post.
 */
export function reportInstant(
  clock: ProducerClock,
  state: ReportState,
): bigint {
  let instant = clock.nowNanos();
  if (instant < state.lastReported) instant = state.lastReported;
  if (instant < state.activitySince) instant = state.activitySince;
  state.lastReported = instant;
  return instant;
}

function unixInstant(nanos: bigint) {
  return create(OccurrenceTimeSchema, {
    clockDomainId: "unix",
    nanoseconds: bigintToInt128(nanos),
    uncertaintyNanoseconds: 0n,
  });
}

/**
 * One producer completeness signal. Every field except
 * `producerReportedAt` is constant for a given declaration and acknowledged
 * Filter epoch, so a heartbeat restatement is identical apart from those
 * nanoseconds (the #550 restatement contract).
 */
export function completenessSignal(
  d: Declaration,
  ackFilterEpoch: bigint,
  reportedAt: bigint,
  activeSince: bigint,
): ProducerCompletenessSignal {
  return create(ProducerCompletenessSignalSchema, {
    sequenceEpoch: d.sequenceEpoch,
    lastEmitted: d.lastEmitted,
    completeThrough: d.completeThrough,
    producerReportedAt: unixInstant(reportedAt),
    acknowledgedFilterEpoch: ackFilterEpoch,
    activity: SourceActivityState.ACTIVE,
    activitySince: unixInstant(activeSince),
  });
}

interface QueuedPost {
  build: () => Uint8Array | null;
  resolve: (status: number | null) => void;
}

/**
 * Serialises completeness posts, one at a time. Each body is built when it
 * is sent, never when it is queued, so a post always carries the role's
 * latest declaration and two posts can never arrive out of order (a stale
 * `(E, 1, 0)` after `(E, 1, 1)` is a regression Sentinel refuses).
 *
 * `build` may return `null`: nothing is posted and the post resolves `null`.
 * A post resolves the HTTP status, or `0` on a transport error. It never
 * rejects.
 */
export class PostQueue {
  private readonly send: (body: Uint8Array) => Promise<number>;
  private readonly queued: QueuedPost[] = [];
  private busy = false;
  private abandoned = false;

  constructor(send: (body: Uint8Array) => Promise<number>) {
    this.send = send;
  }

  enqueue(build: () => Uint8Array | null): Promise<number | null> {
    if (this.abandoned) {
      return Promise.resolve(null);
    }
    return new Promise((resolve) => {
      this.queued.push({ build, resolve });
      void this.drain();
    });
  }

  /** Drops every queued post (each resolves `null`); later posts are refused. */
  abandon(): void {
    this.abandoned = true;
    for (const post of this.queued.splice(0)) {
      post.resolve(null);
    }
  }

  private async drain(): Promise<void> {
    if (this.busy) {
      return;
    }
    this.busy = true;
    try {
      let post = this.queued.shift();
      while (post !== undefined) {
        post.resolve(await this.sendOne(post.build));
        post = this.abandoned ? undefined : this.queued.shift();
      }
    } finally {
      this.busy = false;
    }
  }

  private async sendOne(
    build: () => Uint8Array | null,
  ): Promise<number | null> {
    try {
      const body = build();
      if (body === null) {
        return null;
      }
      return await this.send(body);
    } catch {
      return 0;
    }
  }
}

export interface HeartbeatOptions {
  /** 0 turns the heartbeat off. */
  intervalMs: number;
  queue: PostQueue;
  /** True while a non-waiting delivery sits between allocation and its close. */
  inFlight: () => boolean;
  /** The restatement body: the role's current declaration. */
  build: () => Uint8Array;
  onStatus?: (status: number) => void;
}

/**
 * Restates the role's declaration every `intervalMs` on an `unref()`'d timer.
 * The skip is decided at send time: a tick whose turn in the queue comes
 * while a delivery is in flight posts nothing, so a heartbeat can never
 * declare a slot mid-delivery. After that delivery ends, one catch-up
 * heartbeat is posted. Declared waits (a pending approval request, a hold,
 * a stall) are not deliveries in flight, so they are restated.
 */
export class Heartbeat {
  private readonly options: HeartbeatOptions;
  private timer: ReturnType<typeof setInterval> | undefined;
  private skipped = false;
  private stopped = false;

  constructor(options: HeartbeatOptions) {
    this.options = options;
  }

  start(): void {
    if (this.options.intervalMs <= 0 || this.timer !== undefined) {
      return;
    }
    this.stopped = false;
    this.timer = setInterval(() => {
      this.post();
    }, this.options.intervalMs);
    this.timer.unref();
  }

  /** Call after a delivery's close post. Posts one heartbeat if a tick was skipped. */
  deliveryEnded(): void {
    if (this.skipped && !this.stopped && this.timer !== undefined) {
      this.skipped = false;
      this.post();
    }
  }

  stop(): void {
    this.stopped = true;
    if (this.timer !== undefined) {
      clearInterval(this.timer);
      this.timer = undefined;
    }
  }

  private post(): void {
    void this.options.queue
      .enqueue(() => {
        if (this.stopped) {
          return null;
        }
        if (this.options.inFlight()) {
          this.skipped = true;
          return null;
        }
        return this.options.build();
      })
      .then((status) => {
        if (status !== null) {
          this.options.onStatus?.(status);
        }
      });
  }
}
