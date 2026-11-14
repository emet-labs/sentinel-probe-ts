/**
 * Event-to-Verdict timing for the production-change demo (#474): the pure
 * half. The method is `docs/demo/verdict-latency.md`.
 *
 * The executor role stamps its own monotonic clock around the beat's effect
 * export and its closing completeness signal, and reads `GET /v1/verdicts`
 * before the export, after the export's ack and after the close's ack
 * (`production-change-app.ts`). Each read first settles on
 * `GET /v1/evaluations/queue`, because periphery evaluates after it
 * acknowledges (#454). This module classifies which of those two
 * exports formed the beat revision, does the arithmetic, decides the
 * discards, and summarises `verdict-timing-v1` lines. Every interval is a
 * difference of two stamps from that one process; nothing here reads a
 * clock, and no stamp is joined across processes.
 *
 * Importing this module is inert. `bun demo/verdict-timing.ts summarize
 * <file.jsonl>` prints the summary; it runs only when this file is the
 * entry point. The presenter screen never shows a figure.
 */
import { spawnSync } from "node:child_process";
import {
  accessSync,
  constants,
  readFileSync,
  realpathSync,
  statSync,
} from "node:fs";
import {
  dirname,
  isAbsolute,
  join,
  relative,
  resolve as resolvePath,
  sep,
} from "node:path";
import { fileURLToPath } from "node:url";
import { timingSwitch } from "./role-env";

/** The line schema; one line per beat per run. */
export const TIMING_SCHEMA = "verdict-timing-v1";
/** Below this many kept runs a beat's figures are not reportable. */
export const REPORTABLE_RUNS = 20;

export type BeatName = "valid" | "wrong target" | "stop approval";
const BEATS: readonly BeatName[] = ["valid", "wrong target", "stop approval"];

/** A refusal of timing mode. */
export class TimingRefused extends Error {
  override name = "TimingRefused";
}

export interface TimingRun {
  unattended: boolean;
  /** The pinned clock (the harness), never a presenter run. */
  pinned: boolean;
  /** `SENTINEL_DEMO_LISTEN`'s host, unbracketed. */
  listenHost: string;
  /** The repository root: the output file must lie outside it. */
  repoRoot: string;
  /** What a relative `SENTINEL_DEMO_TIMING_OUT` resolves against. */
  cwd: string;
}

export interface TimingConfig {
  /**
   * `SENTINEL_DEMO_TIMING_OUT`, absolute and outside the repository: lines
   * are appended here, never printed.
   */
  out: string;
}

const LOOPBACK_HOSTS = ["127.0.0.1", "::1", "localhost"];

/**
 * The presenter's timing switch. Off (`undefined`) unless
 * `SENTINEL_DEMO_TIMING=1`; on, it refuses anything but an `--unattended`
 * run on the wall clock, a loopback listen address, and a set
 * `SENTINEL_DEMO_TIMING_OUT` outside the repository. So timing never runs in
 * front of an audience, never on pinned Observation Time, always on one host,
 * and its lines cannot be committed by a stray `git add` (#555 review N4).
 */
export function timingFromEnv(
  env: NodeJS.ProcessEnv,
  run: TimingRun,
): TimingConfig | undefined {
  if (!timingSwitch(env)) {
    return undefined;
  }
  if (!run.unattended) {
    throw new TimingRefused(
      "SENTINEL_DEMO_TIMING=1 needs --unattended: timing never runs in an interactive demo",
    );
  }
  if (run.pinned) {
    throw new TimingRefused(
      "SENTINEL_DEMO_TIMING=1 refuses the pinned clock: timing lines come from wall-clock runs only",
    );
  }
  if (!LOOPBACK_HOSTS.includes(run.listenHost)) {
    throw new TimingRefused(
      `SENTINEL_DEMO_TIMING=1 needs a loopback SENTINEL_DEMO_LISTEN (127.0.0.1, ::1 or localhost), got ${run.listenHost}`,
    );
  }
  const out = env.SENTINEL_DEMO_TIMING_OUT;
  if (out === undefined || out.length === 0) {
    throw new TimingRefused(
      "SENTINEL_DEMO_TIMING=1 needs SENTINEL_DEMO_TIMING_OUT, the file the timing lines are appended to",
    );
  }
  const absolute = resolvePath(run.cwd, out);
  const fromRoot = relative(
    realNearest(resolvePath(run.repoRoot)),
    realNearest(absolute),
  );
  if (
    !(fromRoot === ".." || fromRoot.startsWith(`..${sep}`)) &&
    !isAbsolute(fromRoot)
  ) {
    throw new TimingRefused(
      `SENTINEL_DEMO_TIMING_OUT must be outside the repository, so measured lines are never committed; ${absolute} is inside the repository ${run.repoRoot}`,
    );
  }
  if (inGitWorkTree(nearestExistingDir(absolute))) {
    throw new TimingRefused(
      `SENTINEL_DEMO_TIMING_OUT must be outside every git work tree, so measured lines are never committed; ${absolute} is inside one`,
    );
  }
  return { out: absolute };
}

/** The nearest ancestor of `path` (or `path` itself) that exists. */
function nearestExisting(path: string): string {
  let current = path;
  for (;;) {
    try {
      statSync(current);
      return current;
    } catch {
      const parent = dirname(current);
      if (parent === current) return current;
      current = parent;
    }
  }
}

/**
 * `path` with symlinks resolved in its nearest existing ancestor, and the
 * part that does not exist yet appended unchanged.
 */
function realNearest(path: string): string {
  const existing = nearestExisting(path);
  let real = existing;
  try {
    real = realpathSync(existing);
  } catch {
    // Keep the lexical form; the comparison then errs toward the caller's path.
  }
  return join(real, relative(existing, path));
}

function nearestExistingDir(path: string): string {
  const existing = nearestExisting(path);
  try {
    return statSync(existing).isDirectory() ? existing : dirname(existing);
  } catch {
    return dirname(existing);
  }
}

/** True when git reports a work tree at `dir`; a missing git is not one. */
function inGitWorkTree(dir: string): boolean {
  const probe = spawnSync("git", ["-C", dir, "rev-parse", "--show-toplevel"], {
    stdio: "ignore",
  });
  return probe.error === undefined && probe.status === 0;
}

/**
 * Throws unless `out` is a writable file, or a new file in a writable
 * directory. The presenter calls it before anything starts, so a bad path
 * never turns a matched run into a failure at the end.
 */
export function assertWritable(out: string): void {
  let exists = true;
  try {
    statSync(out);
  } catch {
    exists = false;
  }
  try {
    if (exists) {
      if (!statSync(out).isFile()) {
        throw new Error("it is not a file");
      }
      accessSync(out, constants.W_OK);
    } else {
      accessSync(dirname(out), constants.W_OK);
    }
  } catch (error) {
    throw new TimingRefused(
      `SENTINEL_DEMO_TIMING_OUT ${out} cannot be written: ${error instanceof Error ? error.message : String(error)}`,
      { cause: error },
    );
  }
}

// ---------------------------------------------------------------------------
// What the executor reports
// ---------------------------------------------------------------------------

/** One Verdict as a `GET /v1/verdicts` snapshot lists it. */
export interface VerdictRef {
  id: string;
  revision: string;
  outcome: string;
  authority: string;
}

/**
 * The beat revision: the Verdict the beat's `waitForVerdict` returned after
 * the execute reply. Matched by id and revision, never by Binding text.
 */
export interface BeatRevision extends VerdictRef {
  /** Stop approval only: the detail's `inconclusive_reason`. */
  inconclusive_reason?: string;
}

/**
 * One `GET /v1/verdicts` read by the executor: every listed Verdict whose
 * Binding names the beat's workflow, and how many Verdicts the read listed
 * across every Specification. That count is context for the interval, not
 * the number the export pushed. The list is the store's first page only
 * (`PAGE_SIZE`): past it the beat revision can drop off the page and read
 * as `formed-later`, which discards rather than miscounts.
 */
export type Snapshot =
  | { ok: true; listed: number; items: VerdictRef[] }
  | { ok: false; error: string };

/**
 * The executor's `timing` reply object. Stamps are `process.hrtime.bigint()`
 * nanoseconds as decimal strings, from the executor process only.
 */
export interface ReplyTiming {
  /** The effect export resolved with no refusal. */
  export_delivered: boolean;
  /** The closing completeness signal's HTTP status; null if none was sent. */
  close_status: number | null;
  /** Immediately before the first Event end call (it triggers the OTLP send). */
  t_emit: string | null;
  /** `probe.flush()` resolved. */
  t_emit_ack: string | null;
  /** Immediately before `fetch` for the beat's closing completeness signal. */
  t_close: string | null;
  /** That `fetch` resolved. */
  t_close_ack: string | null;
  /** Before the effect export. */
  g_pre: Snapshot | null;
  /** After `t_emit_ack`, before `t_close`. */
  g_emit: Snapshot | null;
  /** After `t_close_ack`. */
  g_close: Snapshot | null;
  /**
   * Completeness posts the executor sent after the export was recorded as
   * delivered and before the close's own send. Such a post already declared
   * the delivered slot, so it, not the close, may have formed the Verdict.
   * Null when the close was never sent.
   */
  close_preceded: number | null;
}

/** Reads a role reply's `timing`; `undefined` when absent or malformed. */
export function readReplyTiming(value: unknown): ReplyTiming | undefined {
  if (!isRecord(value)) {
    return undefined;
  }
  const stamps = ["t_emit", "t_emit_ack", "t_close", "t_close_ack"] as const;
  if (
    typeof value.export_delivered !== "boolean" ||
    !(value.close_status === null || typeof value.close_status === "number") ||
    stamps.some((key) => !isStamp(value[key])) ||
    !(value.close_preceded === null || typeof value.close_preceded === "number")
  ) {
    return undefined;
  }
  const snapshots = ["g_pre", "g_emit", "g_close"] as const;
  const read = snapshots.map((key) => readSnapshot(value[key]));
  if (read.some((snapshot) => snapshot === "malformed")) {
    return undefined;
  }
  const [gPre, gEmit, gClose] = read.map((snapshot) =>
    snapshot === "malformed" ? null : snapshot,
  );
  return {
    export_delivered: value.export_delivered,
    close_status: value.close_status,
    t_emit: stampOf(value.t_emit),
    t_emit_ack: stampOf(value.t_emit_ack),
    t_close: stampOf(value.t_close),
    t_close_ack: stampOf(value.t_close_ack),
    g_pre: gPre ?? null,
    g_emit: gEmit ?? null,
    g_close: gClose ?? null,
    close_preceded: value.close_preceded,
  };
}

function isStamp(value: unknown): boolean {
  return (
    value === null || (typeof value === "string" && /^[0-9]+$/.test(value))
  );
}

function stampOf(value: unknown): string | null {
  return typeof value === "string" ? value : null;
}

function readSnapshot(value: unknown): Snapshot | null | "malformed" {
  if (value === null) {
    return null;
  }
  if (!isRecord(value)) {
    return "malformed";
  }
  if (value.ok === false) {
    return typeof value.error === "string"
      ? { ok: false, error: value.error }
      : "malformed";
  }
  const listed = value.items;
  if (
    value.ok !== true ||
    typeof value.listed !== "number" ||
    !Array.isArray(listed)
  ) {
    return "malformed";
  }
  const refs: VerdictRef[] = [];
  for (const item of listed) {
    if (
      !isRecord(item) ||
      typeof item.id !== "string" ||
      typeof item.revision !== "string" ||
      typeof item.outcome !== "string" ||
      typeof item.authority !== "string"
    ) {
      return "malformed";
    }
    refs.push({
      id: item.id,
      revision: item.revision,
      outcome: item.outcome,
      authority: item.authority,
    });
  }
  return { ok: true, listed: value.listed, items: refs };
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

// ---------------------------------------------------------------------------
// Classification
// ---------------------------------------------------------------------------

/**
 * Which export formed the beat revision.
 *
 * - `event-export`: `g_emit` holds it.
 * - `close`: `g_emit` does not and `g_close` does.
 * - `formed-later`: neither holds it (discarded and counted).
 * - `pre-existing`: `g_pre` holds it (discarded).
 */
export type Trigger =
  "event-export" | "close" | "formed-later" | "pre-existing";

function holds(snapshot: Snapshot | null, revision: VerdictRef): boolean {
  return (
    snapshot !== null &&
    snapshot.ok &&
    snapshot.items.some(
      (item) => item.id === revision.id && item.revision === revision.revision,
    )
  );
}

/** Classifies the beat revision by its id and revision. */
export function classify(revision: VerdictRef, timing: ReplyTiming): Trigger {
  if (holds(timing.g_pre, revision)) return "pre-existing";
  if (holds(timing.g_emit, revision)) return "event-export";
  if (holds(timing.g_close, revision)) return "close";
  return "formed-later";
}

/**
 * The first revision of the beat revision's id that already had the
 * expected outcome, and where it first appeared. It is the beat revision
 * itself when no earlier revision had that outcome. `undefined` when no
 * snapshot lists the id with that outcome.
 */
export function classifyFirst(
  revision: VerdictRef,
  timing: ReplyTiming,
): { revision: string; trigger: Trigger } | undefined {
  const reads: Array<[Trigger, Snapshot | null]> = [
    ["pre-existing", timing.g_pre],
    ["event-export", timing.g_emit],
    ["close", timing.g_close],
  ];
  for (const [trigger, snapshot] of reads) {
    if (snapshot === null || !snapshot.ok) {
      continue;
    }
    const found = snapshot.items.find(
      (item) => item.id === revision.id && item.outcome === revision.outcome,
    );
    if (found !== undefined) {
      return { revision: found.revision, trigger };
    }
  }
  return undefined;
}

// ---------------------------------------------------------------------------
// One line per beat
// ---------------------------------------------------------------------------

/** What the driver's timing hook hands the presenter for one beat. */
export interface BeatObservation {
  beat: BeatName;
  revision: BeatRevision;
  /** The executor's reply timing; absent when the role did not report it. */
  timing: ReplyTiming | undefined;
  /** {@link classify} of `revision`, when `timing` is present. */
  trigger: Trigger | undefined;
}

export interface RunMetadata {
  sha: string;
  dirty: boolean;
  store: string;
  /** `postgres --version`, or null when it could not be read. */
  postgres: string | null;
  heartbeat_ms: number;
  observation: "unpinned";
  bun: string | null;
  os: string;
  cpu: string;
  memory_bytes: number;
}

/** What the presenter knows about the whole run. */
export interface RunFacts {
  /** Every existing `--unattended` check passed. */
  checksPassed: boolean;
  /** The end-of-run re-read of this beat's Verdict by id. */
  reread: { revision: string; unchanged: boolean };
  meta: RunMetadata;
}

export type Discard =
  | "no-timing"
  | "check-failed"
  | "export-refused"
  | "close-refused"
  | "close-preceded"
  | "snapshot-failed"
  | "pre-existing"
  | "formed-later"
  | "missing-stamp"
  | "negative-interval";

export interface FirstTiming {
  revision: string;
  trigger: Trigger;
  l_pipeline_ns: string | null;
}

/** One `verdict-timing-v1` line. */
export interface TimingLine {
  schema: typeof TIMING_SCHEMA;
  beat: BeatName;
  kept: boolean;
  discard: Discard | null;
  revision: BeatRevision;
  trigger: Trigger | null;
  /** L_pipeline (beat revision): `t_ack - t0` of the classified export. */
  l_pipeline_ns: string | null;
  /** The matching read's listed count: context, not a push count. */
  listed: number | null;
  /** L_pipeline (first), for the earliest same-outcome revision. */
  first: FirstTiming | null;
  /** `t_close_ack - t_emit`, for the close trigger only. */
  close_from_emit_ns: string | null;
  reread: { revision: string; unchanged: boolean };
  meta: RunMetadata;
}

function interval(
  timing: ReplyTiming,
  trigger: Trigger,
): bigint | "missing" | undefined {
  const pair =
    trigger === "event-export"
      ? [timing.t_emit, timing.t_emit_ack]
      : trigger === "close"
        ? [timing.t_close, timing.t_close_ack]
        : undefined;
  if (pair === undefined) {
    return undefined;
  }
  const [start, ack] = pair;
  if (
    start === null ||
    ack === null ||
    start === undefined ||
    ack === undefined
  ) {
    return "missing";
  }
  return BigInt(ack) - BigInt(start);
}

function snapshotFor(timing: ReplyTiming, trigger: Trigger): Snapshot | null {
  return trigger === "event-export" ? timing.g_emit : timing.g_close;
}

/** The §1 arithmetic and discards for one beat of one run. */
export function beatTiming(
  observation: BeatObservation,
  facts: RunFacts,
): TimingLine {
  const line: TimingLine = {
    schema: TIMING_SCHEMA,
    beat: observation.beat,
    kept: false,
    discard: null,
    revision: observation.revision,
    trigger: null,
    l_pipeline_ns: null,
    listed: null,
    first: null,
    close_from_emit_ns: null,
    reread: facts.reread,
    meta: facts.meta,
  };
  const discard = (reason: Discard): TimingLine => ({
    ...line,
    discard: reason,
  });
  const timing = observation.timing;
  if (timing === undefined) return discard("no-timing");
  line.trigger = classify(observation.revision, timing);
  if (!facts.checksPassed) return discard("check-failed");
  if (!timing.export_delivered) return discard("export-refused");
  if (timing.close_status !== 200) return discard("close-refused");
  if (line.trigger === "close" && timing.close_preceded !== 0) {
    return discard("close-preceded");
  }
  if (
    [timing.g_pre, timing.g_emit, timing.g_close].some(
      (snapshot) => snapshot === null || !snapshot.ok,
    )
  ) {
    return discard("snapshot-failed");
  }
  const trigger = line.trigger;
  if (trigger === "pre-existing" || trigger === "formed-later") {
    return discard(trigger);
  }
  const headline = interval(timing, trigger);
  if (headline === "missing" || headline === undefined) {
    return discard("missing-stamp");
  }
  if (headline < 0n) return discard("negative-interval");
  const snapshot = snapshotFor(timing, trigger);
  line.l_pipeline_ns = headline.toString();
  line.listed = snapshot !== null && snapshot.ok ? snapshot.listed : null;
  const first = classifyFirst(observation.revision, timing);
  if (first !== undefined) {
    const value = interval(timing, first.trigger);
    line.first = {
      ...first,
      l_pipeline_ns:
        typeof value === "bigint" && value >= 0n ? value.toString() : null,
    };
  }
  if (
    trigger === "close" &&
    timing.t_emit !== null &&
    timing.t_close_ack !== null
  ) {
    const supplement = BigInt(timing.t_close_ack) - BigInt(timing.t_emit);
    line.close_from_emit_ns = supplement >= 0n ? supplement.toString() : null;
  }
  line.kept = true;
  return line;
}

/** Collects one run's observations and writes its lines exactly once. */
export interface TimingRecorder {
  /** The driver's timing hook. */
  hook(observation: BeatObservation): void;
  /** The end-of-run re-read of one beat's Verdict by id. */
  reread(beat: BeatName, value: { revision: string; unchanged: boolean }): void;
  /**
   * Writes one line per observed beat and returns how many; `undefined` if
   * already finished. A beat with no re-read never counts as unchanged.
   * Called from a `finally`, so a run that stopped on an error still counts
   * the beats it observed, as failed checks (#555 review N6).
   */
  finish(checksPassed: boolean, meta: RunMetadata): number | undefined;
}

export function timingRecorder(write: (text: string) => void): TimingRecorder {
  const observed: BeatObservation[] = [];
  const rereads = new Map<BeatName, { revision: string; unchanged: boolean }>();
  let finished = false;
  return {
    hook: (observation) => {
      observed.push(observation);
    },
    reread: (beat, value) => {
      rereads.set(beat, value);
    },
    finish: (checksPassed, meta) => {
      if (finished) {
        return undefined;
      }
      finished = true;
      const lines = observed.map((observation) =>
        beatTiming(observation, {
          checksPassed,
          reread: rereads.get(observation.beat) ?? {
            revision: observation.revision.revision,
            unchanged: false,
          },
          meta,
        }),
      );
      if (lines.length > 0) {
        write(lines.map((line) => `${encodeLine(line)}\n`).join(""));
      }
      return lines.length;
    },
  };
}

/** One line of JSON, no newline. */
export function encodeLine(line: TimingLine): string {
  return JSON.stringify(line);
}

const DISCARDS: readonly Discard[] = [
  "no-timing",
  "check-failed",
  "export-refused",
  "close-refused",
  "close-preceded",
  "snapshot-failed",
  "pre-existing",
  "formed-later",
  "missing-stamp",
  "negative-interval",
];
const TRIGGERS: readonly Trigger[] = [
  "event-export",
  "close",
  "formed-later",
  "pre-existing",
];

function oneOf<T extends string>(
  allowed: readonly T[],
  value: unknown,
  field: string,
): T {
  const found = allowed.find((candidate) => candidate === value);
  if (found === undefined) {
    throw new Error(`${field} is ${JSON.stringify(value)}`);
  }
  return found;
}

function text(row: Record<string, unknown>, field: string): string {
  const value = row[field];
  if (typeof value !== "string") {
    throw new Error(`${field} is not a string`);
  }
  return value;
}

function nanosOrNull(
  row: Record<string, unknown>,
  field: string,
): string | null {
  const value = row[field];
  if (value === null) return null;
  if (typeof value !== "string" || !/^[0-9]+$/.test(value)) {
    throw new Error(`${field} is not nanoseconds`);
  }
  return value;
}

function numberOrNull(
  row: Record<string, unknown>,
  field: string,
): number | null {
  const value = row[field];
  if (value === null) return null;
  if (typeof value !== "number") {
    throw new Error(`${field} is not a number`);
  }
  return value;
}

function textOrNull(
  row: Record<string, unknown>,
  field: string,
): string | null {
  return row[field] === null ? null : text(row, field);
}

function object(value: unknown, field: string): Record<string, unknown> {
  if (!isRecord(value)) {
    throw new Error(`${field} is not an object`);
  }
  return value;
}

function readLine(value: Record<string, unknown>): TimingLine {
  if (typeof value.kept !== "boolean") {
    throw new Error("kept is not a boolean");
  }
  const revision = object(value.revision, "revision");
  const reason = revision.inconclusive_reason;
  const first = value.first === null ? null : object(value.first, "first");
  const reread = object(value.reread, "reread");
  if (typeof reread.unchanged !== "boolean") {
    throw new Error("reread.unchanged is not a boolean");
  }
  const meta = object(value.meta, "meta");
  if (
    typeof meta.dirty !== "boolean" ||
    typeof meta.heartbeat_ms !== "number" ||
    typeof meta.memory_bytes !== "number" ||
    meta.observation !== "unpinned"
  ) {
    throw new Error("meta is malformed");
  }
  return {
    schema: TIMING_SCHEMA,
    beat: oneOf(BEATS, value.beat, "beat"),
    kept: value.kept,
    discard:
      value.discard === null ? null : oneOf(DISCARDS, value.discard, "discard"),
    revision: {
      id: text(revision, "id"),
      revision: text(revision, "revision"),
      outcome: text(revision, "outcome"),
      authority: text(revision, "authority"),
      ...(typeof reason === "string" ? { inconclusive_reason: reason } : {}),
    },
    trigger:
      value.trigger === null ? null : oneOf(TRIGGERS, value.trigger, "trigger"),
    l_pipeline_ns: nanosOrNull(value, "l_pipeline_ns"),
    listed: numberOrNull(value, "listed"),
    first:
      first === null
        ? null
        : {
            revision: text(first, "revision"),
            trigger: oneOf(TRIGGERS, first.trigger, "first.trigger"),
            l_pipeline_ns: nanosOrNull(first, "l_pipeline_ns"),
          },
    close_from_emit_ns: nanosOrNull(value, "close_from_emit_ns"),
    reread: { revision: text(reread, "revision"), unchanged: reread.unchanged },
    meta: {
      sha: text(meta, "sha"),
      dirty: meta.dirty,
      store: text(meta, "store"),
      postgres: textOrNull(meta, "postgres"),
      heartbeat_ms: meta.heartbeat_ms,
      observation: "unpinned",
      bun: textOrNull(meta, "bun"),
      os: text(meta, "os"),
      cpu: text(meta, "cpu"),
      memory_bytes: meta.memory_bytes,
    },
  };
}

/** Parses one line; throws unless it is a well-formed `verdict-timing-v1` line. */
export function parseLine(line: string): TimingLine {
  const value: unknown = JSON.parse(line);
  if (!isRecord(value) || value.schema !== TIMING_SCHEMA) {
    throw new Error(`not a ${TIMING_SCHEMA} line: ${line.slice(0, 80)}`);
  }
  try {
    return readLine(value);
  } catch (error) {
    throw new Error(
      `malformed ${TIMING_SCHEMA} line: ${error instanceof Error ? error.message : String(error)}`,
      { cause: error },
    );
  }
}

// ---------------------------------------------------------------------------
// Summary
// ---------------------------------------------------------------------------

/** Nearest rank: the value at rank `ceil(p / 100 * N)` of `sorted`. */
export function nearestRank(
  sorted: readonly bigint[],
  percentile: number,
): bigint {
  if (sorted.length === 0) {
    throw new Error("nearestRank needs at least one value");
  }
  const rank = Math.max(1, Math.ceil((percentile / 100) * sorted.length));
  const value = sorted[Math.min(rank, sorted.length) - 1];
  if (value === undefined) {
    throw new Error("nearestRank: rank out of range");
  }
  return value;
}

function ms(nanos: bigint): string {
  const negative = nanos < 0n;
  const abs = negative ? -nanos : nanos;
  const whole = abs / 1_000_000n;
  const micros = (abs % 1_000_000n) / 1_000n;
  return `${negative ? "-" : ""}${whole.toString()}.${micros.toString().padStart(3, "0")} ms`;
}

function distribution(
  label: string,
  values: bigint[],
  format: (value: bigint) => string = ms,
): string {
  if (values.length < REPORTABLE_RUNS) {
    return `${label}: N = ${String(values.length)}, below ${String(REPORTABLE_RUNS)}, not reportable`;
  }
  const sorted = [...values].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
  return `${label}: median ${format(nearestRank(sorted, 50))}, p95 ${format(nearestRank(sorted, 95))}, max ${format(nearestRank(sorted, 100))} (N = ${String(values.length)})`;
}

function nanos(values: Array<string | null | undefined>): bigint[] {
  return values.flatMap((value) =>
    value === null || value === undefined ? [] : [BigInt(value)],
  );
}

function counts<T extends string>(values: T[]): string {
  const tally = new Map<T, number>();
  for (const value of values) {
    tally.set(value, (tally.get(value) ?? 0) + 1);
  }
  return [...tally]
    .map(([value, count]) => `${value} ${String(count)}`)
    .join(", ");
}

function groupKey(meta: RunMetadata): string {
  return JSON.stringify([
    meta.sha,
    meta.dirty,
    meta.store,
    meta.postgres,
    meta.bun,
    meta.heartbeat_ms,
    meta.os,
    meta.cpu,
    meta.memory_bytes,
  ]);
}

function groupHeader(index: number, meta: RunMetadata): string {
  const heartbeat =
    meta.heartbeat_ms > 0 ? `${String(meta.heartbeat_ms / 1_000)} s` : "off";
  return `group ${String(index)}: commit ${meta.sha.slice(0, 12)}, ${meta.dirty ? "dirty" : "clean"}, store ${meta.store}, ${meta.postgres ?? "postgres unknown"}, bun ${meta.bun ?? "unknown"}, heartbeat ${heartbeat}, machine ${meta.os} / ${meta.cpu} / ${String(meta.memory_bytes)} bytes`;
}

/**
 * Per group of runs that share a commit, dirty flag, store, Postgres and Bun
 * versions, heartbeat interval and machine (never pooled across them, #555 review N5), and per
 * beat over kept runs: the headline, `first` and the close supplement as
 * median, p95 and max by nearest rank, or "not reportable" below
 * {@link REPORTABLE_RUNS}; discards counted by reason; and the formed-later
 * label, with that group's heartbeat, when most runs that passed every
 * other check formed later.
 */
export function summarize(lines: readonly TimingLine[]): string[] {
  const groups = new Map<string, TimingLine[]>();
  for (const line of lines) {
    const key = groupKey(line.meta);
    const group = groups.get(key);
    if (group === undefined) {
      groups.set(key, [line]);
    } else {
      group.push(line);
    }
  }
  const out: string[] = [];
  let index = 0;
  for (const group of groups.values()) {
    const [head] = group;
    if (head === undefined) {
      continue;
    }
    index += 1;
    out.push(groupHeader(index, head.meta));
    out.push(...summarizeGroup(group, head.meta.heartbeat_ms));
  }
  return out;
}

function summarizeGroup(
  lines: readonly TimingLine[],
  heartbeatMs: number,
): string[] {
  const out: string[] = [];
  for (const beat of BEATS) {
    const runs = lines.filter((line) => line.beat === beat);
    if (runs.length === 0) {
      continue;
    }
    const kept = runs.filter((line) => line.kept);
    const discarded = runs.flatMap((line) =>
      line.kept || line.discard === null ? [] : [line.discard],
    );
    out.push(
      `${beat}: ${String(runs.length)} runs, ${String(kept.length)} kept${discarded.length > 0 ? `; discarded ${counts(discarded)}` : ""}`,
    );
    const formedLater = discarded.filter(
      (reason) => reason === "formed-later",
    ).length;
    const candidates = kept.length + formedLater;
    if (formedLater * 2 > candidates) {
      const bound =
        heartbeatMs > 0
          ? `the delay a presenter would see is then bounded by the heartbeat interval (${String(heartbeatMs / 1_000)} s), the next post that evaluates`
          : "heartbeats were off in these runs, so no later post bounds the delay a presenter would see";
      out.push(
        `  L_pipeline (beat revision): not measurable: formed-later in ${String(formedLater)} of ${String(candidates)} runs; ${bound}`,
      );
    } else {
      out.push(
        `  ${distribution(
          "L_pipeline (beat revision)",
          nanos(kept.map((line) => line.l_pipeline_ns)),
        )}`,
      );
    }
    if (kept.length > 0) {
      out.push(
        `  triggers: ${counts(kept.flatMap((line) => (line.trigger === null ? [] : [line.trigger])))}`,
      );
    }
    out.push(
      `  ${distribution(
        "Verdicts listed after the forming export",
        kept.flatMap((line) =>
          line.listed === null ? [] : [BigInt(line.listed)],
        ),
        (value) => value.toString(),
      )}`,
    );
    out.push(
      `  ${distribution(
        "L_pipeline (first)",
        nanos(kept.map((line) => line.first?.l_pipeline_ns)),
      )}`,
    );
    out.push(
      `  ${distribution(
        "t_close_ack - t_emit (close trigger)",
        nanos(kept.map((line) => line.close_from_emit_ns)),
      )}`,
    );
  }
  return out;
}

function main(argv: string[]): void {
  const [command, file] = argv;
  if (command !== "summarize" || file === undefined) {
    process.stderr.write(
      "usage: bun demo/verdict-timing.ts summarize <file.jsonl>\n",
    );
    process.exit(2);
  }
  const lines = readFileSync(file, "utf8")
    .split("\n")
    .filter((line) => line.trim().length > 0)
    .map(parseLine);
  for (const line of summarize(lines)) {
    process.stdout.write(`${line}\n`);
  }
}

const entry = process.argv[1];
if (
  entry !== undefined &&
  resolvePath(entry) === fileURLToPath(import.meta.url)
) {
  main(process.argv.slice(2));
}
