import { create } from "@bufbuild/protobuf";
import type { FilterStore } from "../client/filter-store";
import type {
  EpochDeclaration,
  SequenceDeclaration,
  UnixClock,
} from "../emission/sequence";
import type { OccurrenceTime, ProducerCompletenessSignal } from "../generated";
import {
  OccurrenceTimeSchema,
  ProducerCompletenessSignalSchema,
  SourceActivityState,
} from "../generated";
import { bigintToInt128 } from "../util/int128";
import type { CompletenessExporter } from "./completeness-exporter";

/** The producer clock domain every heartbeat signal names. */
export const UNIX_CLOCK_DOMAIN = "unix";

/** Default heartbeat interval. Sentinel's active-silence bound is 60 s. */
export const DEFAULT_HEARTBEAT_INTERVAL_MS = 15_000;

export type SourceActivity = "active" | "idle";

/** Every field of one producer completeness signal. */
export interface CompletenessSignalFields {
  sequenceEpoch: bigint;
  lastEmitted: bigint;
  completeThrough: bigint;
  acknowledgedFilterEpoch: bigint;
  activity: SourceActivity;
  reportedAtNanos: bigint;
  activitySinceNanos: bigint;
  /** Epoch-chain fields 8-11 (ADR-0024 amendment). Absent leaves the field unset: a legacy row. */
  predecessorEpoch?: bigint | undefined;
  sealedAtNanos?: bigint | undefined;
  superseded?: boolean | undefined;
  attempted?: bigint | undefined;
}

/**
 * A `ProducerCompletenessSignal` with `last_emitted`, `complete_through` and
 * `acknowledged_filter_epoch` present even when zero, both times in the
 * `unix` clock domain with zero uncertainty.
 */
export function buildCompletenessSignal(
  fields: CompletenessSignalFields,
): ProducerCompletenessSignal {
  return create(ProducerCompletenessSignalSchema, {
    sequenceEpoch: fields.sequenceEpoch,
    lastEmitted: fields.lastEmitted,
    completeThrough: fields.completeThrough,
    producerReportedAt: unixTime(fields.reportedAtNanos),
    acknowledgedFilterEpoch: fields.acknowledgedFilterEpoch,
    activity:
      fields.activity === "idle"
        ? SourceActivityState.INTENTIONALLY_IDLE
        : SourceActivityState.ACTIVE,
    activitySince: unixTime(fields.activitySinceNanos),
    predecessorEpoch: fields.predecessorEpoch,
    sealedAt:
      fields.sealedAtNanos === undefined
        ? undefined
        : unixTime(fields.sealedAtNanos),
    superseded: fields.superseded,
    attempted: fields.attempted,
  });
}

function unixTime(nanoseconds: bigint): OccurrenceTime {
  return create(OccurrenceTimeSchema, {
    clockDomainId: UNIX_CLOCK_DOMAIN,
    nanoseconds: bigintToInt128(nanoseconds),
    uncertaintyNanoseconds: 0n,
  });
}

/** What a heartbeat declares from. A `SequenceAllocator` is one. */
export interface DeclarationSource {
  declaration(): SequenceDeclaration;
  /** `sealedAtNanos` is the report instant of the row this declaration feeds (C2). */
  declare(sealedAtNanos?: bigint): SequenceDeclaration;
}

/** One signal a report sent, and whether Sentinel accepted it. */
export interface CompletenessReport {
  sequenceEpoch: bigint;
  lastEmitted: bigint;
  completeThrough: bigint;
  acknowledgedFilterEpoch: bigint;
  accepted: boolean;
  /** HTTP status; 0 when there was no response. */
  status: number;
  signal: ProducerCompletenessSignal;
}

export type CompletenessHeartbeatErrorCode =
  "filter-epoch-regressed" | "not-accepted";

export class CompletenessHeartbeatError extends Error {
  constructor(
    readonly code: CompletenessHeartbeatErrorCode,
    message: string,
  ) {
    super(message);
    this.name = "CompletenessHeartbeatError";
  }
}

export interface HeartbeatTimers {
  setInterval(callback: () => void, ms: number): unknown;
  clearInterval(handle: unknown): void;
}

export interface CompletenessHeartbeatOptions {
  /** The source's allocator. */
  source: DeclarationSource;
  /** Sends each signal; `createCompletenessExporter` posts to `/v1/logs`. */
  exporter: CompletenessExporter;
  /** Its epoch is the acknowledged Filter epoch; no Filter held sends 0. */
  filterStore?: Pick<FilterStore, "getEpoch">;
  /** Defaults to `Date.now()`. */
  clock?: UnixClock;
  /**
   * Milliseconds between reports, 1 000 – 59 999. 0 schedules nothing and
   * reports only on `report()`. Defaults to 15 000.
   */
  intervalMs?: number;
  /** Defaults to the global timers; the handle is `unref()`'d. */
  timers?: HeartbeatTimers;
  /** A refused signal or a regressed Filter epoch. */
  onError?: (error: CompletenessHeartbeatError) => void;
}

export interface CompletenessHeartbeat {
  /** Schedule `report()` every interval. */
  start(): void;
  /**
   * Declare and send. Reports run one at a time; a call made during a
   * report causes exactly one more report after it, built when it starts.
   */
  report(): Promise<CompletenessReport[]>;
  /** The source is intentionally idle; the next allocation ends it. */
  declareIdle(): void;
  declareActive(): void;
  /** Go silent: cancel the schedule and send nothing more. */
  stop(): void;
  /** Cancel the schedule, send one final report after any running one, then stop. */
  shutdown(): Promise<CompletenessReport[]>;
}

interface Accepted {
  epoch: bigint;
  lastEmitted: bigint;
  completeThrough: bigint;
  ack: bigint;
}

/**
 * Periodic producer completeness for one source (#461).
 *
 * Each report declares the allocator's epoch, `last_emitted` and
 * `complete_through`. Between reports with no change, every field but
 * `producer_reported_at` is identical, so Sentinel treats the heartbeat as a
 * restatement and writes no Verdict revision. `producer_reported_at` never
 * goes backwards and never precedes `activity_since`, even when the clock
 * steps back.
 *
 * Before the first accepted signal of a new epoch, the previous epoch's final
 * declaration is restated once per report unless Sentinel already accepted it
 * under the current acknowledged Filter epoch. A heartbeat never regresses an
 * acknowledged Filter epoch within one Sequence Epoch: it sends nothing and
 * reports `filter-epoch-regressed`.
 */
export function createCompletenessHeartbeat(
  options: CompletenessHeartbeatOptions,
): CompletenessHeartbeat {
  const intervalMs = options.intervalMs ?? DEFAULT_HEARTBEAT_INTERVAL_MS;
  if (
    !Number.isInteger(intervalMs) ||
    (intervalMs !== 0 && (intervalMs < 1_000 || intervalMs > 59_999))
  ) {
    throw new RangeError(
      `heartbeat interval must be 0 or 1000-59999 ms, got ${intervalMs}`,
    );
  }
  const clock = options.clock ?? systemClock;
  const timers = options.timers ?? systemTimers;
  const onError = options.onError ?? (() => {});

  let activity: SourceActivity = "active";
  let activitySince = clock.nowUnixNanos();
  let idleMark: { epoch: bigint; lastEmitted: bigint } | undefined;
  let lastReportedAt = 0n;
  let lastAccepted: Accepted | undefined;
  const ackFloor = new Map<bigint, bigint>();
  let stopped = false;
  let handle: unknown;
  let running: Promise<CompletenessReport[]> | undefined;
  let queued: Promise<CompletenessReport[]> | undefined;

  function acknowledged(): bigint {
    return options.filterStore?.getEpoch() ?? 0n;
  }

  function now(): bigint {
    return max(max(clock.nowUnixNanos(), lastReportedAt), activitySince);
  }

  async function send(
    declared: EpochDeclaration,
    superseded: boolean,
    ack: bigint,
    moment: {
      reportedAt: bigint;
      activity: SourceActivity;
      activitySince: bigint;
    },
  ): Promise<CompletenessReport> {
    const signal = buildCompletenessSignal({
      sequenceEpoch: declared.epoch,
      lastEmitted: declared.lastEmitted,
      completeThrough: declared.completeThrough,
      acknowledgedFilterEpoch: ack,
      activity: moment.activity,
      reportedAtNanos: moment.reportedAt,
      activitySinceNanos: moment.activitySince,
      predecessorEpoch: declared.predecessorEpoch,
      sealedAtNanos: declared.sealedAt,
      // Only a re-declaration of an epoch already rolled past; never `false`.
      superseded: superseded ? true : undefined,
      attempted: declared.attempted,
    });
    let accepted: boolean;
    let status = 0;
    try {
      const outcome = await options.exporter.export(signal);
      accepted = outcome.accepted;
      status = outcome.status;
    } catch {
      accepted = false;
    }
    // Raised whatever the outcome: a timed-out send may still have landed.
    ackFloor.set(declared.epoch, max(ackFloor.get(declared.epoch) ?? 0n, ack));
    if (accepted) {
      lastAccepted = {
        epoch: declared.epoch,
        lastEmitted: declared.lastEmitted,
        completeThrough: declared.completeThrough,
        ack,
      };
    } else {
      onError(
        new CompletenessHeartbeatError(
          "not-accepted",
          `completeness signal for epoch ${declared.epoch} was not accepted (HTTP ${status})`,
        ),
      );
    }
    return {
      sequenceEpoch: declared.epoch,
      lastEmitted: declared.lastEmitted,
      completeThrough: declared.completeThrough,
      acknowledgedFilterEpoch: ack,
      accepted,
      status,
      signal,
    };
  }

  async function reportOnce(): Promise<CompletenessReport[]> {
    if (stopped) {
      return [];
    }
    const ack = acknowledged();
    const reportedAt = now();
    lastReportedAt = reportedAt;
    // The report instant is the sealing instant (C2, C7): same clock, same step.
    const declared = options.source.declare(reportedAt);
    if (
      activity === "idle" &&
      (idleMark === undefined ||
        idleMark.epoch !== declared.epoch ||
        idleMark.lastEmitted !== declared.lastEmitted)
    ) {
      activity = "active";
      activitySince = reportedAt;
    }
    // A report keeps one activity/time snapshot across the previous-epoch await.
    const moment = { reportedAt, activity, activitySince };
    const reports: CompletenessReport[] = [];
    const previous = declared.previous;
    if (
      previous !== undefined &&
      lastAccepted?.epoch !== declared.epoch &&
      !sameAccepted(lastAccepted, previous, ack) &&
      ack >= (ackFloor.get(previous.epoch) ?? 0n)
    ) {
      reports.push(await send(previous, true, ack, moment));
    }
    if (ack < (ackFloor.get(declared.epoch) ?? 0n)) {
      onError(
        new CompletenessHeartbeatError(
          "filter-epoch-regressed",
          `acknowledged Filter epoch ${ack} is below ${ackFloor.get(declared.epoch)} already sent for epoch ${declared.epoch}`,
        ),
      );
      return reports;
    }
    if (!stopped) {
      reports.push(await send(declared, false, ack, moment));
    }
    // Only the current epoch and its predecessor can be sent again.
    for (const epoch of [...ackFloor.keys()]) {
      if (epoch !== declared.epoch && epoch !== previous?.epoch) {
        ackFloor.delete(epoch);
      }
    }
    return reports;
  }

  function report(): Promise<CompletenessReport[]> {
    if (running === undefined) {
      running = reportOnce().finally(() => {
        running = undefined;
      });
      return running;
    }
    if (queued === undefined) {
      queued = running.then(
        () => {
          queued = undefined;
          return report();
        },
        () => {
          queued = undefined;
          return report();
        },
      );
    }
    return queued;
  }

  function cancel(): void {
    if (handle !== undefined) {
      timers.clearInterval(handle);
      handle = undefined;
    }
  }

  function markActivitySince(): void {
    activitySince = max(clock.nowUnixNanos(), lastReportedAt);
  }

  return {
    start(): void {
      if (stopped || handle !== undefined || intervalMs === 0) {
        return;
      }
      handle = timers.setInterval(() => {
        void report();
      }, intervalMs);
      unref(handle);
    },
    report,
    declareIdle(): void {
      if (activity === "idle") {
        return;
      }
      activity = "idle";
      markActivitySince();
      const declared = options.source.declaration();
      idleMark = { epoch: declared.epoch, lastEmitted: declared.lastEmitted };
    },
    declareActive(): void {
      if (activity === "active") {
        return;
      }
      activity = "active";
      markActivitySince();
    },
    stop(): void {
      cancel();
      stopped = true;
    },
    async shutdown(): Promise<CompletenessReport[]> {
      cancel();
      if (stopped) {
        return [];
      }
      const final = await report();
      stopped = true;
      return final;
    },
  };
}

function sameAccepted(
  accepted: Accepted | undefined,
  declared: EpochDeclaration,
  ack: bigint,
): boolean {
  return (
    accepted !== undefined &&
    accepted.epoch === declared.epoch &&
    accepted.lastEmitted === declared.lastEmitted &&
    accepted.completeThrough === declared.completeThrough &&
    accepted.ack === ack
  );
}

function max(a: bigint, b: bigint): bigint {
  return a > b ? a : b;
}

function unref(handle: unknown): void {
  if (isTimer(handle)) {
    handle.unref();
  }
}

function isTimer(handle: unknown): handle is ReturnType<typeof setInterval> {
  return (
    typeof handle === "object" &&
    handle !== null &&
    "unref" in handle &&
    typeof handle.unref === "function"
  );
}

const systemClock: UnixClock = {
  nowUnixNanos(): bigint {
    return BigInt(Date.now()) * 1_000_000n;
  },
};

const systemTimers: HeartbeatTimers = {
  setInterval(callback, ms) {
    return setInterval(callback, ms);
  },
  clearInterval(handle) {
    if (isTimer(handle)) {
      clearInterval(handle);
    }
  },
};
