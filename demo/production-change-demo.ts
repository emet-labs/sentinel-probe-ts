/**
 * Presenter CLI for the live production-change demo (#471): `just demo`.
 *
 * Runs the approval, broker and executor as real processes through the
 * TypeScript Probe against `sentinel-periphery` on 127.0.0.1:8080, with
 * Observation Time unpinned, then pauses before each of four beats: valid,
 * wrong target, revoked (#469), stop approval. Stop approval kills the
 * approval role, so it is last. It shares every step with the harness through
 * `production-change-driver.ts`. `tools/production-change-demo.sh` builds
 * everything and starts this file; run that, not this.
 *
 * The roles own their causality (#472): each builds its Event ids, allocates
 * its Sequence Epochs and sequence numbers, and posts a completeness
 * heartbeat every `SENTINEL_DEMO_HEARTBEAT_MS` (15 s by default). This file
 * only presents.
 *
 * `--unattended` skips the prompts, kills the approval itself, asserts the
 * four beats' outcomes (and CAT-2's, #469), the causal edges, the end-of-run re-reads and one
 * heartbeat interval with no revision moved, and exits 1 on any mismatch.
 *
 * `--unannounced` (#455) replaces beat 4 with an unannounced source death:
 * the approval role is killed with no declaration, the driver waits until
 * the Sources page reads it silent past its Liveness Floor, and only then does
 * the executor act. Unless already set, it shortens the floor to 20 s, the
 * heartbeat to 5 s and the liveness tick to 1 s, and says so on screen. It
 * needs the wall clock and heartbeats on, and is not timed.
 *
 * `SENTINEL_DEMO_TIMING=1` with `--unattended` (#474) appends one
 * `verdict-timing-v1` line per beat to `SENTINEL_DEMO_TIMING_OUT` and prints
 * only that path: no figure is ever printed here. A discarded run is never
 * a mismatch. The method is `docs/demo/verdict-latency.md`.
 *
 * `--shuffle [N] [--seed S]` (any-order demo) plays the scenarios in N
 * seeded random orders in one session (`any-order.ts`), re-reads every
 * Verdict after each unit, prints a per-scenario table and the seed, and
 * exits 1 on any order dependence. `--free` is a menu a judge presses in any
 * order, repeats included. `--with-unannounced` adds the unannounced source
 * death to either, with the demo floors. Both honour `SENTINEL_DEMO_LISTEN`.
 * `--free` also serves the `/demo` control room's control channel
 * (`control-server.ts`) on `SENTINEL_DEMO_CONTROL_LISTEN`, 127.0.0.1:8090 by
 * default: the same menu, pressed from the page or the terminal.
 *
 * The browser specs' opt-in hooks (#491), all off by default and refused
 * with exit 2 before anything starts: `SENTINEL_DEMO_CLOCK=pinned` and
 * `SENTINEL_DEMO_EVENTS_OUT` (`demo-hooks.ts`, `demo-events.ts`). Unset,
 * every check and every line is today's.
 *
 * Importing this module is inert: `main()` runs only when this file is the
 * entry point.
 */
import { execFileSync } from "node:child_process";
import {
  appendFileSync,
  existsSync,
  mkdtempSync,
  readFileSync,
  rmSync,
} from "node:fs";
import { cpus, platform, release, tmpdir, totalmem } from "node:os";
import { dirname, join, resolve as resolvePath } from "node:path";
import { createInterface } from "node:readline";
import type { Readable } from "node:stream";
import { fileURLToPath } from "node:url";
import {
  AUTHORITY_NOTE,
  DEFAULT_SHUFFLE_ORDERS,
  DRIVER_RUNNERS,
  DRIVER_SHUFFLE_DEPS,
  MAX_SEED,
  MAX_SHUFFLE_ORDERS,
  demoFloorsLine,
  freeExitCode,
  freeMenu,
  movedVerdicts,
  observeApproval,
  randomSeed,
  readPress,
  renderMenu,
  renderShuffleTable,
  renderUnitLine,
  runShuffle,
  runUnit,
  presentIds,
  satisfyFindings,
  scenario,
  scoreboard,
  seededOrders,
  shuffleExitCode,
  shuffleUnits,
  unitFindings,
  type FreeState,
  type ScenarioKind,
} from "./any-order";
import {
  DriverError,
  REPO_ROOT,
  Session,
  bindsWorkflow,
  delay,
  isRunning,
  killWithSigkill,
  RunIds,
  runApprovalRestart,
  settledSnapshot,
  assertPortFree,
  barrierReason,
  bootstrap,
  bundleContains,
  loadContract,
  prefixUncertainty,
  requireBootstrap,
  resolveHeartbeatMs,
  resolvePeripheryBin,
  roleStatus,
  runRevokedBeat,
  runStopApprovalBeat,
  runUnannouncedDeathBeat,
  runValidBeat,
  runWrongTargetBeat,
  getJson,
  inconclusiveReason,
  record,
  SILENT_SOURCE_DETAIL,
  silentSourceNamed,
  sourceLiveness,
  snapshot,
  splitListen,
  traceEvents,
  undeliveredWatermark,
  verdictById,
  verdictDetail,
  waitForVerdict,
  watermarkToken,
  type BeatResult,
  type Contract,
  type SourceCompleteness,
  type SourceLiveness,
  type TimingHook,
  type StopApprovalHooks,
  type UnannouncedDeathBeat,
  type UnannouncedWaits,
  type VerdictItem,
} from "./production-change-driver";
import {
  ControlState,
  controlOrigins,
  createControlInput,
  mergeMenuInputs,
  specificationOf,
  startControlServer,
  verdictRef,
  type CancellableMenuInput,
  type MenuSink,
  type ProcessRow,
} from "./control-server";
import {
  captureLineCount,
  sourceEpochs,
  writeCaptureManifest,
  type CaptureBeatInput,
  type CaptureWatermark,
} from "./production-change-capture";
import { evaluationSettled } from "./evaluation-queue";
import { demoEventSink, type DemoEventSink } from "./demo-events";
import {
  DemoHookRefused,
  stopApprovalNarration,
  clockBanner,
  demoHooksFromEnv,
  heartbeatLine,
  pinnedSkipLine,
  unannouncedNarration,
  wallOnlyChecks,
  type DemoHooks,
} from "./demo-hooks";
import {
  assertWritable,
  timingFromEnv,
  timingRecorder,
  type BeatName,
  type RunMetadata,
  type TimingRecorder,
} from "./verdict-timing";

export const ADR_0019_DISCLAIMER =
  "Self-hosted bootstrap demo. Per the ADR-0019 addendum it is a pre-M0 legibility artifact. It meets none of ADR-0019's Exit criteria, and it is not a design partner's first trustworthy Verdict. Detect-only, Shadow: no enforcement (#26). The revocation check convicts a revoked approval and never certifies an unrevoked one (#334, #469); an unannounced source death is available under --unannounced (#455). docs/adr/0019-design-partner-led-tracer-bullet.md#addendum-2026-09-17-from-256";

/** Waits for Enter. Lines typed before a prompt are discarded. */
export interface EnterGate {
  /** Always false: cooked mode keeps Ctrl-C a SIGINT to the process group. */
  readonly terminal: boolean;
  /** Resolves on the next line; rejects if input closes first. */
  wait(): Promise<void>;
  /** Drops a pending wait without resolving it. */
  cancel(): void;
  close(): void;
}

export function createEnterGate(input: Readable): EnterGate {
  const lines = createInterface({ input, terminal: false });
  let waiter:
    { resolve: () => void; reject: (error: Error) => void } | undefined;
  let closed = false;
  lines.on("line", () => {
    const current = waiter;
    waiter = undefined;
    current?.resolve();
  });
  lines.on("close", () => {
    closed = true;
    const current = waiter;
    waiter = undefined;
    current?.reject(
      new DriverError("input closed; rerun with --unattended to skip prompts"),
    );
  });
  return {
    terminal: lines.terminal,
    wait: () =>
      new Promise<void>((resolve, reject) => {
        if (closed) {
          reject(
            new DriverError(
              "input closed; rerun with --unattended to skip prompts",
            ),
          );
          return;
        }
        waiter = { resolve, reject };
      }),
    cancel: () => {
      waiter = undefined;
    },
    close: () => lines.close(),
  };
}

/** The `--free` menu's input: one choice at a time. */
export interface MenuInput {
  /**
   * Resolves on the next line typed after this call (a later call replaces
   * an earlier pending one); rejects if input closes first.
   */
  next(): Promise<string>;
  close(): void;
}

/**
 * Menu input for `--free`. Lines arriving with no pending {@link MenuInput.next}
 * (typed while a unit runs) are dropped, so a judge mashing keys never queues
 * a press. Cooked mode keeps Ctrl-C a SIGINT.
 */
export function createMenuInput(input: Readable): MenuInput {
  const lines = createInterface({ input, terminal: false });
  let waiter:
    | { resolve: (line: string) => void; reject: (error: Error) => void }
    | undefined;
  let closed = false;
  const closedError = () =>
    new DriverError("input closed; press q or Ctrl-C to stop");
  lines.on("line", (line) => {
    const current = waiter;
    waiter = undefined;
    current?.resolve(line);
  });
  lines.on("close", () => {
    closed = true;
    const current = waiter;
    waiter = undefined;
    current?.reject(closedError());
  });
  return {
    next: () =>
      new Promise<string>((resolve, reject) => {
        if (closed) {
          reject(closedError());
          return;
        }
        waiter = { resolve, reject };
      }),
    close: () => lines.close(),
  };
}

/**
 * Each of the contract's three sources must be listed and within-bound. A
 * missing row is a mismatch: absent evidence is never a pass.
 */
export function sourceMismatches(
  contract: Contract,
  rows: Array<Pick<SourceLiveness, "application" | "source" | "liveness">>,
): string[] {
  const mismatches: string[] = [];
  for (const expected of Object.values(contract.sources)) {
    const row = rows.find(
      (candidate) =>
        candidate.application === expected.application &&
        candidate.source === expected.source,
    );
    if (row === undefined) {
      mismatches.push(`source ${expected.application} is not listed`);
    } else if (row.liveness !== "within-bound") {
      mismatches.push(
        `source ${expected.application} is ${row.liveness}, not within-bound`,
      );
    }
  }
  return mismatches;
}

/**
 * Beat 4 must be Inconclusive for the declared-but-undelivered reason, with
 * open evidence, and both the Verdict and `/v1/sources` must show the
 * approval's open Watermark exactly as the approval role declared it before
 * it was killed: its own epoch, with `last_emitted = complete_through + 1`.
 *
 * On the Verdict (#553) that means the PrefixUncertainty detail's own segment
 * for the approval source, `<app>/<source> sequence_epoch=E last_emitted=L
 * complete_through=C`, with each bound printed by {@link watermarkToken}; and
 * the barrier's parenthetical for the approval source, which must exist and
 * must never say "no completeness signal". Another source's segment or parenthetical is
 * never read in its place. An Inconclusive for any other reason is a
 * mismatch.
 */
export function stopApprovalMismatches(
  beat: {
    verdict: VerdictItem;
    detail: Record<string, unknown>;
    approvalSource: SourceCompleteness | undefined;
    approvalDeclared: SourceCompleteness;
  },
  contract: Pick<Contract, "sources">,
): string[] {
  const mismatches: string[] = [];
  const assurance = record(beat.detail.assurance ?? {});
  if (beat.verdict.outcome !== "Inconclusive") {
    mismatches.push(`beat 4 is ${beat.verdict.outcome}, not Inconclusive`);
  }
  if (assurance.inconclusive_reason !== "PrefixUncertainty") {
    mismatches.push(
      `beat 4 Inconclusive reason is ${String(assurance.inconclusive_reason)}, not PrefixUncertainty`,
    );
  }
  if (assurance.open_evidence === "closed") {
    mismatches.push("beat 4 open evidence is closed");
  }
  const declared = beat.approvalDeclared;
  if (
    !/^[0-9]+$/.test(declared.lastEmitted) ||
    !/^[0-9]+$/.test(declared.completeThrough) ||
    BigInt(declared.lastEmitted) !== BigInt(declared.completeThrough) + 1n
  ) {
    mismatches.push(
      `the approval role declared (${declared.sequenceEpoch}, last ${declared.lastEmitted}, complete ${declared.completeThrough}), not one undelivered sequence`,
    );
  }
  const approval = contract.sources.approval;
  const prefix = prefixUncertainty(beat.detail) ?? "";
  const named = undeliveredWatermark(prefix, approval);
  const expected = {
    sequenceEpoch: declared.sequenceEpoch,
    lastEmitted: watermarkToken(declared.lastEmitted),
    completeThrough: watermarkToken(declared.completeThrough),
  };
  if (
    named === undefined ||
    named.sequenceEpoch !== expected.sequenceEpoch ||
    named.lastEmitted !== expected.lastEmitted ||
    named.completeThrough !== expected.completeThrough
  ) {
    mismatches.push(
      `beat 4's Verdict ${named === undefined ? "does not name the approval source as declared but undelivered" : `names the approval source at (${named.sequenceEpoch}, last ${named.lastEmitted}, complete ${named.completeThrough})`}, not (${expected.sequenceEpoch}, last ${expected.lastEmitted}, complete ${expected.completeThrough}): ${JSON.stringify(prefix)}`,
    );
  }
  const reason = barrierReason(prefix, approval);
  if (reason === undefined) {
    // The demo's Specification is published behind an activation barrier,
    // which never admits a source that supplied no Event. A Verdict whose
    // barrier sentence omits the approval source has changed shape.
    mismatches.push(
      "beat 4's barrier does not name the approval source, though a declared barrier holds every undelivered source",
    );
  } else if (reason === "no completeness signal") {
    mismatches.push(
      "beat 4's barrier says the approval source sent no completeness signal, though it declared one",
    );
  }
  const source = beat.approvalSource;
  if (
    source === undefined ||
    source.sequenceEpoch !== declared.sequenceEpoch ||
    source.lastEmitted !== declared.lastEmitted ||
    source.completeThrough !== declared.completeThrough
  ) {
    mismatches.push(
      `the approval source is ${source === undefined ? "not listed" : `at (${source.sequenceEpoch}, last ${source.lastEmitted}, complete ${source.completeThrough})`}, not (${declared.sequenceEpoch}, last ${declared.lastEmitted}, complete ${declared.completeThrough})`,
    );
  }
  return mismatches;
}

/**
 * The `--unannounced` beat 4 (#455) must be Inconclusive for the silent-source
 * reason: the Verdict's PrefixUncertainty detail names the approval source
 * under the frozen sentence, with the configured Liveness Floor.
 */
export function unannouncedDeathMismatches(
  beat: Pick<UnannouncedDeathBeat, "verdict" | "detail">,
  contract: Pick<Contract, "sources">,
  floorMs: number,
): string[] {
  const mismatches: string[] = [];
  const assurance = record(beat.detail.assurance ?? {});
  if (beat.verdict.outcome !== "Inconclusive") {
    mismatches.push(
      `beat 4 (unannounced) is ${beat.verdict.outcome}, not Inconclusive`,
    );
  }
  if (assurance.inconclusive_reason !== "PrefixUncertainty") {
    mismatches.push(
      `beat 4 (unannounced) Inconclusive reason is ${String(assurance.inconclusive_reason)}, not PrefixUncertainty`,
    );
  }
  const prefix = prefixUncertainty(beat.detail) ?? "";
  if (!prefix.startsWith(`${SILENT_SOURCE_DETAIL}: `)) {
    mismatches.push(
      `beat 4 (unannounced) uncertainty does not open with the silent-source sentence: ${JSON.stringify(prefix)}`,
    );
  }
  const named = silentSourceNamed(prefix, contract.sources.approval);
  if (named === undefined) {
    mismatches.push(
      `beat 4 (unannounced) does not name ${contract.sources.approval.application}/${contract.sources.approval.source} as silent: ${JSON.stringify(prefix)}`,
    );
  } else if (named.maxSilenceMs !== floorMs) {
    mismatches.push(
      `beat 4 (unannounced) names a ${String(named.maxSilenceMs)} ms floor, not the configured ${String(floorMs)} ms`,
    );
  }
  return mismatches;
}

/** The environment `--unannounced` fills in when the presenter left it unset (#455). */
export const UNANNOUNCED_DEFAULTS = {
  SENTINEL_DEMO_HEARTBEAT_MS: "5000",
  SENTINEL_LIVENESS_ACTIVE_MAX_SILENCE_MS: "20000",
  SENTINEL_LIVENESS_TICK_MS: "1000",
} as const;

/**
 * Applies {@link UNANNOUNCED_DEFAULTS} to `env` where unset or empty, and
 * returns the active Liveness Floor in ms that periphery will apply.
 */
export function applyUnannouncedDefaults(env: NodeJS.ProcessEnv): number {
  for (const [name, value] of Object.entries(UNANNOUNCED_DEFAULTS)) {
    if (env[name] === undefined || env[name] === "") {
      env[name] = value;
    }
  }
  const floor = Number(env.SENTINEL_LIVENESS_ACTIVE_MAX_SILENCE_MS);
  if (!Number.isSafeInteger(floor) || floor <= 0) {
    throw new DriverError(
      `SENTINEL_LIVENESS_ACTIVE_MAX_SILENCE_MS must be a positive whole number of milliseconds, got ${String(env.SENTINEL_LIVENESS_ACTIVE_MAX_SILENCE_MS)}`,
    );
  }
  return floor;
}

/**
 * AC2 for beats 1 and 2: the effect names exactly one predecessor, that
 * Event exists in `/v1/traces` with the approval kind from the approval
 * source, and it is the id the approval role itself last delivered.
 */
export function causalEdgeMismatches(
  name: string,
  beat: Pick<
    BeatResult,
    | "approvalEventId"
    | "approvalLastDelivered"
    | "predecessors"
    | "predecessorEvent"
  >,
  contract: Contract,
): string[] {
  const mismatches: string[] = [];
  if (
    beat.predecessors.length !== 1 ||
    beat.predecessors[0] !== beat.approvalEventId
  ) {
    mismatches.push(
      `${name}: the effect names ${JSON.stringify(beat.predecessors)}, not the approval id ${String(beat.approvalEventId)} returned over HTTP`,
    );
  }
  const event = beat.predecessorEvent;
  if (
    event === undefined ||
    event.kind !== contract.approval_kind ||
    event.source.application !== contract.sources.approval.application ||
    event.source.source !== contract.sources.approval.source
  ) {
    mismatches.push(
      `${name}: the predecessor is ${event === undefined ? "not in /v1/traces" : `${event.kind} from ${event.source.application}`}, not ${contract.approval_kind} from ${contract.sources.approval.application}`,
    );
  }
  if (beat.approvalEventId !== beat.approvalLastDelivered) {
    mismatches.push(
      `${name}: the approval id ${String(beat.approvalEventId)} is not the approval role's last delivered Event ${String(beat.approvalLastDelivered)}`,
    );
  }
  return mismatches;
}

/** AC5: producer time is the wall clock, within ten minutes of the driver's. */
export function occurrenceMismatches(
  occurrenceNanos: string | undefined,
  nowMs: number,
): string[] {
  if (occurrenceNanos === undefined || !/^[0-9]+$/.test(occurrenceNanos)) {
    return [`the valid effect has no Occurrence Time in /v1/traces`];
  }
  const ms = Number(BigInt(occurrenceNanos) / 1_000_000n);
  if (Math.abs(ms - nowMs) > 10 * 60 * 1_000) {
    return [
      `the valid effect occurred in ${String(new Date(ms).getUTCFullYear())}, not within 10 minutes of the wall clock`,
    ];
  }
  return [];
}

/**
 * The heartbeat check (§4b of the #472 plan), across one interval after the
 * re-reads: the live roles' Watermarks were observed again and stay
 * within-bound, and no Verdict revision moved. With #550, a heartbeat is a
 * restatement and writes no revision; without it, one does.
 */
export function heartbeatMismatches(
  contract: Contract,
  before: SourceLiveness[],
  after: SourceLiveness[],
  verdicts: Array<{ name: string; before: VerdictItem; after: VerdictItem }>,
): string[] {
  const mismatches: string[] = [];
  for (const expected of [contract.sources.broker, contract.sources.executor]) {
    const find = (rows: SourceLiveness[]) =>
      rows.find(
        (row) =>
          row.application === expected.application &&
          row.source === expected.source,
      );
    const was = find(before);
    const now = find(after);
    if (now === undefined || was === undefined) {
      mismatches.push(
        `heartbeat check: source ${expected.application} is not listed`,
      );
      continue;
    }
    if (now.observedAt === undefined || now.observedAt === was.observedAt) {
      mismatches.push(
        `heartbeat check: source ${expected.application} watermark.observed_at did not advance (${String(was.observedAt)} -> ${String(now.observedAt)})`,
      );
    }
    if (now.liveness !== "within-bound") {
      mismatches.push(
        `heartbeat check: source ${expected.application} is ${now.liveness}, not within-bound`,
      );
    }
  }
  for (const { name, before: was, after: now } of verdicts) {
    if (now.revision !== was.revision) {
      mismatches.push(
        `heartbeat check: ${name} revision moved across a heartbeat (${was.revision} -> ${now.revision})`,
      );
    }
  }
  return mismatches;
}

const SIGNAL_NUMBERS = { SIGHUP: 1, SIGINT: 2, SIGTERM: 15 } as const;

/**
 * A presenter's Ctrl-C ends an interactive demo normally (0). An unattended
 * run that a signal cuts short did not check everything, so it exits
 * 128 + the signal number.
 */
export function signalExitCode(
  signal: keyof typeof SIGNAL_NUMBERS,
  unattended: boolean,
): number {
  return unattended ? 128 + SIGNAL_NUMBERS[signal] : 0;
}

/**
 * One teardown for the whole process. The first caller's exit code wins;
 * a later caller waits for the same teardown, then exits with that code.
 */
export function createShutdown(
  close: () => Promise<void>,
  exit: (code: number) => void,
  log: (line: string) => void,
): (code: number) => Promise<void> {
  let first: { code: number; done: Promise<void> } | undefined;
  return async (code: number) => {
    first ??= {
      code,
      done: (async () => {
        log("Stopping the demo processes...");
        try {
          await close();
        } finally {
          log("Stopped. Rerun `just demo` to start again on a new database.");
        }
      })(),
    };
    try {
      await first.done;
    } finally {
      exit(first.code);
    }
  };
}

/** Which demo runs: the four beats, the `--free` menu, or a `--shuffle` proof run. */
export type DemoMode =
  | { kind: "beats" }
  | { kind: "free"; withUnannounced: boolean }
  | {
      kind: "shuffle";
      orders: number;
      seed: number | undefined;
      withUnannounced: boolean;
    };

export interface Options {
  store: "postgres" | "memory";
  unattended: boolean;
  /** Beat 4 is an unannounced source death (#455). */
  unannounced: boolean;
  mode: DemoMode;
  /** Empty directory for `capture.jsonl` and `manifest.json` (#473). */
  captureDir?: string;
}

const EXCLUSIVE = "--free, --shuffle and --unattended are mutually exclusive";

export function parseOptions(argv: string[]): Options | "help" {
  const options: Options = {
    store: "postgres",
    unattended: false,
    unannounced: false,
    mode: { kind: "beats" },
  };
  let free = false;
  let shuffle = false;
  let ordersText: string | undefined;
  let seedGiven = false;
  let seedText: string | undefined;
  let withUnannounced = false;
  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index];
    if (arg === "--unattended") {
      options.unattended = true;
    } else if (arg === "--unannounced") {
      options.unannounced = true;
    } else if (arg === "--free") {
      free = true;
    } else if (arg === "--shuffle") {
      shuffle = true;
      const next = argv[index + 1];
      if (next !== undefined && /^[0-9]+$/.test(next)) {
        ordersText = next;
        index += 1;
      }
    } else if (arg === "--seed") {
      seedGiven = true;
      seedText = argv[index + 1];
      if (seedText !== undefined) {
        index += 1;
      }
    } else if (arg === "--with-unannounced") {
      withUnannounced = true;
    } else if (arg === "--store") {
      const value = argv[index + 1];
      if (value !== "postgres" && value !== "memory") {
        throw new DriverError("--store takes postgres or memory");
      }
      options.store = value;
      index += 1;
    } else if (arg === "--capture") {
      const value = argv[index + 1];
      if (value === undefined || value.startsWith("-")) {
        throw new DriverError("--capture needs a directory");
      }
      options.captureDir = value;
      index += 1;
    } else if (arg === "-h" || arg === "--help") {
      return "help";
    } else {
      throw new DriverError(`unknown argument ${String(arg)}`);
    }
  }
  if ([free, shuffle, options.unattended].filter(Boolean).length > 1) {
    throw new DriverError(EXCLUSIVE);
  }
  if (options.unannounced && (free || shuffle)) {
    throw new DriverError(
      "--unannounced is the four-beat demo's beat 4; use --with-unannounced with --free or --shuffle",
    );
  }
  if (withUnannounced && !free && !shuffle) {
    throw new DriverError("--with-unannounced needs --free or --shuffle");
  }
  if (seedGiven && !shuffle) {
    throw new DriverError("--seed needs --shuffle");
  }
  if (options.captureDir !== undefined && !options.unattended) {
    throw new DriverError("--capture needs --unattended");
  }
  if (options.captureDir !== undefined && options.unannounced) {
    throw new DriverError(
      "--capture records the declared stop-approval beat, not --unannounced",
    );
  }
  if (free) {
    options.mode = { kind: "free", withUnannounced };
  } else if (shuffle) {
    const orders =
      ordersText === undefined ? DEFAULT_SHUFFLE_ORDERS : Number(ordersText);
    if (orders < 1 || orders > MAX_SHUFFLE_ORDERS) {
      throw new DriverError(
        `--shuffle takes 1 to ${String(MAX_SHUFFLE_ORDERS)} orders, got ${String(ordersText)}`,
      );
    }
    let seed: number | undefined;
    if (seedGiven) {
      seed =
        seedText !== undefined && /^[0-9]+$/.test(seedText)
          ? Number(seedText)
          : undefined;
      if (seed === undefined || seed > MAX_SEED) {
        throw new DriverError(
          `--seed takes a whole number from 0 to ${String(MAX_SEED)}, got ${seedText ?? "(nothing)"}`,
        );
      }
    }
    options.mode = { kind: "shuffle", orders, seed, withUnannounced };
  }
  return options;
}

/** A shuffle, like `--unattended`, did not check everything if a signal cut it short. */
export function signalsUnattended(options: Options): boolean {
  return options.unattended || options.mode.kind === "shuffle";
}

/** Why the browser-spec hooks cannot serve this mode, or undefined. */
export function modeRefusal(
  options: Options,
  hooks: Pick<DemoHooks, "clock" | "events">,
): string | undefined {
  const mode = options.mode;
  if (mode.kind === "beats") {
    return undefined;
  }
  if (hooks.clock.kind === "pinned") {
    if (mode.kind === "free") {
      return "--free needs periphery's own clock; unset SENTINEL_DEMO_CLOCK";
    }
    if (mode.withUnannounced) {
      return "--with-unannounced needs periphery's own clock; unset SENTINEL_DEMO_CLOCK";
    }
  }
  if (hooks.events !== null) {
    return "SENTINEL_DEMO_EVENTS_OUT is for the four-beat demo's browser specs; unset it for --free and --shuffle";
  }
  return undefined;
}

/**
 * Where the roles save their state: beside the launcher's pid file (its
 * per-run directory, which it removes), else a temp dir this CLI owns and
 * removes on shutdown.
 */
export function roleStateDirFor(
  env: NodeJS.ProcessEnv,
  makeTemp: () => string = () => mkdtempSync(join(tmpdir(), "sntl-roles-")),
): { dir: string; owned: boolean } {
  const pidFile = env.SENTINEL_DEMO_PID_FILE;
  if (pidFile !== undefined && pidFile !== "") {
    return { dir: join(dirname(pidFile), "roles"), owned: false };
  }
  return { dir: makeTemp(), owned: true };
}

/** Where `--free` serves the control channel when nothing else is set. */
export const DEFAULT_CONTROL_LISTEN = "127.0.0.1:8090";

/**
 * Where `--free` serves the `/demo` control room's control channel:
 * `SENTINEL_DEMO_CONTROL_LISTEN`, else {@link DEFAULT_CONTROL_LISTEN}. A
 * malformed value starts nothing.
 */
export function controlListen(env: NodeJS.ProcessEnv): {
  host: string;
  port: number;
  listen: string;
} {
  const listen = env.SENTINEL_DEMO_CONTROL_LISTEN ?? DEFAULT_CONTROL_LISTEN;
  try {
    return { ...splitListen(listen), listen };
  } catch (error) {
    if (error instanceof DriverError) {
      throw new DriverError(
        `SENTINEL_DEMO_CONTROL_LISTEN must be host:port, got ${listen}`,
      );
    }
    throw error;
  }
}

/**
 * The control room on periphery. The page reads 127.0.0.1:8090 by default,
 * so any other control channel is named in the page's `?control=`.
 */
export function controlRoomUrl(
  peripheryBase: string,
  controlUrl: string,
): string {
  return controlUrl === `http://${DEFAULT_CONTROL_LISTEN}`
    ? `${peripheryBase}/demo`
    : `${peripheryBase}/demo?control=${encodeURIComponent(`${controlUrl}/`)}`;
}

/** The `--free` control room's state while it is open: every screen line is logged to it. */
let controlLog: ControlState | undefined;

function say(line = ""): void {
  process.stdout.write(`${line}\n`);
  controlLog?.line(line);
}

function printVerdict(verdict: VerdictItem): void {
  say(`  Outcome:   ${verdict.outcome}`);
  say(`  Authority: ${verdict.authority}`);
  say(`  Binding:   ${verdict.binding}`);
}

function printBeat(beat: BeatResult): void {
  printVerdict(beat.verdict);
  for (const note of beat.notes) {
    say(`  - ${note}`);
  }
  say(`  Open: ${beat.url}`);
}

/** What a timing line records about the run (#474). Never printed. */
function runMetadata(store: string, heartbeatMs: number): RunMetadata {
  const read = (command: string, args: string[]): string | null => {
    try {
      return execFileSync(command, args, {
        cwd: REPO_ROOT,
        encoding: "utf8",
        stdio: ["ignore", "pipe", "ignore"],
      }).trim();
    } catch {
      return null;
    }
  };
  const processors = cpus();
  return {
    sha: read("git", ["rev-parse", "HEAD"]) ?? "unknown",
    dirty: (read("git", ["status", "--porcelain"]) ?? "?").length > 0,
    store,
    postgres: store === "postgres" ? read("postgres", ["--version"]) : null,
    heartbeat_ms: heartbeatMs,
    observation: "unpinned",
    bun: process.versions.bun ?? null,
    os: `${platform()} ${release()}`,
    cpu: `${processors[0]?.model ?? "unknown"} x ${String(processors.length)}`,
    memory_bytes: totalmem(),
  };
}

let session: Session | undefined;
/** A role state dir this CLI created; removed on shutdown. */
let ownedRoleStateDir: string | undefined;

/** Timing mode's run state; its lines are written from `main`'s `finally`. */
let timingRun:
  | {
      out: string;
      recorder: TimingRecorder;
      store: string;
      heartbeatMs: number;
    }
  | undefined;

/** Writes the run's timing lines once and prints only the path (#474). */
function finishTiming(checksPassed: boolean): void {
  const state = timingRun;
  if (state === undefined) {
    return;
  }
  try {
    const written = state.recorder.finish(
      checksPassed,
      runMetadata(state.store, state.heartbeatMs),
    );
    if (written !== undefined) {
      say(`timing: wrote ${String(written)} lines to ${state.out}`);
    }
  } catch (error) {
    // A discard is never a mismatch: a failed write changes no exit code.
    say(
      `timing: could not write ${state.out}: ${error instanceof Error ? error.message : String(error)}`,
    );
  }
}

const shutdown = createShutdown(
  async () => {
    try {
      await session?.close();
    } finally {
      if (ownedRoleStateDir !== undefined) {
        rmSync(ownedRoleStateDir, { recursive: true, force: true });
      }
    }
  },
  (code) => process.exit(code),
  say,
);

interface CaptureMark {
  lines: number;
  epochs: Record<string, string>;
}

async function markCapture(
  dir: string | undefined,
  base: string,
): Promise<CaptureMark | undefined> {
  if (dir === undefined) {
    return undefined;
  }
  const lines = captureLineCount(
    readFileSync(join(dir, "capture.jsonl"), "utf8"),
  );
  const sources = await getJson(`${base}/v1/sources`);
  return { lines, epochs: sourceEpochs(sources.body) };
}

function wireHex(detail: Record<string, unknown>): string {
  const hex = detail.wire_protobuf_hex;
  if (typeof hex !== "string" || hex.length === 0) {
    throw new DriverError("verdict detail has no wire_protobuf_hex");
  }
  return hex;
}

function approvalWatermark(beat: BeatResult): CaptureWatermark | null {
  const declared = Reflect.get(beat, "approvalDeclared");
  if (typeof declared !== "object" || declared === null) {
    return null;
  }
  const sequenceEpoch = Reflect.get(declared, "sequenceEpoch");
  const lastEmitted = Reflect.get(declared, "lastEmitted");
  const completeThrough = Reflect.get(declared, "completeThrough");
  if (
    typeof sequenceEpoch !== "string" ||
    typeof lastEmitted !== "string" ||
    typeof completeThrough !== "string"
  ) {
    return null;
  }
  return {
    sequence_epoch: sequenceEpoch,
    last_emitted: lastEmitted,
    complete_through: completeThrough,
  };
}

function beatCapture(
  mark: CaptureMark,
  workflowId: string,
  beat: BeatResult,
  watermark: CaptureWatermark | null,
): CaptureBeatInput {
  return {
    lineCount: mark.lines,
    workflowId,
    verdictId: beat.verdict.id,
    binding: beat.verdict.binding,
    outcome: beat.verdict.outcome,
    authority: beat.verdict.authority,
    reason: inconclusiveReason(beat.detail) ?? null,
    wireProtobufHex: wireHex(beat.detail),
    sourceEpochs: mark.epochs,
    approvalWatermark: watermark,
  };
}

async function run(
  options: Options,
  failures: string[],
  hooks: DemoHooks,
  events: DemoEventSink,
): Promise<void> {
  const expect = (what: string, ok: boolean): void => {
    if (!ok) {
      failures.push(what);
      say(`  MISMATCH: ${what}`);
    }
  };
  const gate = options.unattended ? undefined : createEnterGate(process.stdin);
  const pause = async (prompt: string, beat: 1 | 2 | 3 | 4): Promise<void> => {
    if (gate === undefined) {
      events.emit({ event: "prompt", beat });
      return;
    }
    say(prompt);
    // Synchronous, between the prompt and the wait: an Enter written after
    // this line cannot reach the gate before its waiter (#491).
    events.emit({ event: "prompt", beat });
    await gate.wait();
  };
  const checks = new Set(wallOnlyChecks(hooks));

  say(ADR_0019_DISCLAIMER);
  say();
  const listen = process.env.SENTINEL_DEMO_LISTEN ?? "127.0.0.1:8080";
  const { host, port } = splitListen(listen);
  const timing = timingFromEnv(process.env, {
    unattended: options.unattended,
    pinned: hooks.clock.kind === "pinned",
    listenHost: host,
    repoRoot: REPO_ROOT,
    cwd: process.cwd(),
  });
  if (timing !== undefined) {
    assertWritable(timing.out);
  }
  let floorMs: number | undefined;
  if (options.unannounced) {
    if (hooks.clock.kind === "pinned") {
      throw new DriverError(
        "--unannounced needs periphery's own clock: a pinned Observation Time never advances, so no source ever goes silent",
      );
    }
    if (timing !== undefined) {
      throw new DriverError(
        "--unannounced is not timed: its delay is the configured Liveness Floor (unset SENTINEL_DEMO_TIMING)",
      );
    }
    floorMs = applyUnannouncedDefaults(process.env);
  }
  await assertPortFree(host, port);
  const peripheryBin = resolvePeripheryBin(process.env, REPO_ROOT);
  if (!existsSync(peripheryBin)) {
    throw new DriverError(
      `${peripheryBin} is missing; \`just demo\` builds it`,
    );
  }
  const dashboardDir =
    process.env.SENTINEL_DASHBOARD_DIR ??
    resolvePath(REPO_ROOT, ".generated/demo/dashboard-dist");
  if (!bundleContains(dashboardDir, "Live Verdict control plane")) {
    throw new DriverError(
      `${dashboardDir} has no Verdict surface build; \`just demo\` builds it`,
    );
  }
  const contract = loadContract(REPO_ROOT);
  const contractText = readFileSync(
    resolvePath(REPO_ROOT, "docs/demo/production-change.md"),
    "utf8",
  );

  const heartbeatMs = resolveHeartbeatMs({ clock: hooks.clock });
  if (floorMs !== undefined && heartbeatMs === 0) {
    throw new DriverError(
      "--unannounced needs heartbeats on: with SENTINEL_DEMO_HEARTBEAT_MS=0 a live role would read silent too",
    );
  }
  if (timing !== undefined) {
    const out = timing.out;
    timingRun = {
      out,
      recorder: timingRecorder((text) => {
        appendFileSync(out, text);
      }),
      store: options.store,
      heartbeatMs,
    };
  }
  const s = await Session.start({
    repoRoot: REPO_ROOT,
    peripheryBin,
    dashboardDir,
    store: options.store,
    listen,
    clock: hooks.clock,
    verdictWait: { attempts: 150, intervalMs: 200 },
    pidFile: process.env.SENTINEL_DEMO_PID_FILE,
    heartbeatMs,
    timing: timing !== undefined,
    captureDir: options.captureDir,
  });
  session = s;
  const recorder = timingRun?.recorder;
  const timingHook: TimingHook | undefined =
    recorder === undefined
      ? undefined
      : (observation) => {
          recorder.hook(observation);
        };
  say("Processes (each a real OS process):");
  for (const { name, pid } of s.pids()) {
    say(`  ${name.padEnd(18)} pid ${String(pid)}`);
  }
  say(`  ${"driver".padEnd(18)} pid ${String(process.pid)}`);
  say(`  ${"fanout".padEnd(18)} in-process (inside the driver)`);
  say(
    `  ps -o pid,command -p ${[...s.pids().map(({ pid }) => pid), process.pid].join(",")}`,
  );
  say(clockBanner(hooks, options.store));
  say();

  const report = await bootstrap(s, contractText);
  requireBootstrap(report, contract);
  const bootstrapMark = await markCapture(options.captureDir, s.base);
  const epoch = report.epoch;
  say(
    `Specification ${contract.specification_id} and its revocation companion ${contract.revocation.specification_id} are Promoted, Active, and in Shadow (Filter epoch ${epoch}). Decide is not served.`,
  );
  const liveness = await sourceLiveness(s.base);
  for (const row of liveness) {
    say(`  Source ${row.application}: ${row.liveness}`);
  }
  if (checks.has("after-bootstrap-liveness")) {
    for (const mismatch of sourceMismatches(contract, liveness)) {
      expect(`after bootstrap, ${mismatch}`, false);
    }
  } else {
    say(`  ${pinnedSkipLine("after-bootstrap-liveness")}`);
  }
  say(heartbeatLine(hooks, heartbeatMs));
  if (floorMs !== undefined) {
    say(
      `  --unannounced: the Liveness Floor is ${String(floorMs / 1_000)} s and the liveness tick ${String(process.env.SENTINEL_LIVENESS_TICK_MS)} ms, configured short for this demo (the default floor is 60 s). Say so on screen.`,
    );
    if (floorMs < 3 * heartbeatMs) {
      say(
        `  Note: a floor under three heartbeats (${String(heartbeatMs / 1_000)} s each) can read a live role silent between heartbeats.`,
      );
    }
  }
  say(
    "  Each role owns its Event ids, Sequence Epochs and completeness; the driver only sends each role a command and reads what the role reports.",
  );
  say(
    `  Barrier epochs: ${Object.entries(report.barrierEpochs)
      .map(([role, epoch]) => `${role} ${epoch}`)
      .join(", ")}.`,
  );
  say(`Open ${s.base}/verdicts (Sources: ${s.base}/sources)`);
  say();
  events.emit({
    event: "ready",
    base: s.base,
    verdicts_url: `${s.base}/verdicts`,
    sources_url: `${s.base}/sources`,
    pids: [
      { name: "approval", pid: s.roles.approval.pid },
      { name: "broker", pid: s.roles.broker.pid },
      { name: "executor", pid: s.roles.executor.pid },
      // A periphery with no pid is refused by the schema, never written as 0.
      { name: "sentinel-periphery", pid: s.periphery.proc.pid ?? 0 },
      { name: "driver", pid: process.pid },
    ],
    store: options.store,
    clock: hooks.clock.kind,
  });

  say("Beat 1 of 4: valid approval.");
  say(
    "  The approval service grants deploy image=payments:2 to service/payments; the executor runs exactly that, naming the approval as its cause. This epoch is the one the activation barrier covered, so the Verdict can be Authoritative.",
  );
  await pause("Press Enter to run beat 1", 1);
  const valid = await runValidBeat(s, timingHook);
  const validMark = await markCapture(options.captureDir, s.base);
  printBeat(valid);
  for (const mismatch of causalEdgeMismatches("beat 1", valid, contract)) {
    expect(mismatch, false);
  }
  const validEffect = (await traceEvents(s.base)).find(
    (event) => event.id === valid.effectEventId,
  );
  const occurrence = validEffect?.occurrenceNanos;
  say(
    `  Producer time: the effect occurred in ${occurrence === undefined || !/^[0-9]+$/.test(occurrence) ? "(unknown)" : String(new Date(Number(BigInt(occurrence) / 1_000_000n)).getUTCFullYear())} (the role's own clock).`,
  );
  if (checks.has("producer-time")) {
    for (const mismatch of occurrenceMismatches(occurrence, Date.now())) {
      expect(mismatch, false);
    }
  } else {
    say(`  ${pinnedSkipLine("producer-time")}`);
  }
  expect("beat 1 is Satisfy", valid.verdict.outcome === "Satisfy");
  expect(
    "beat 1 is Authoritative",
    valid.verdict.authority === "Authoritative",
  );
  const validRevocation = await revocationVerdict(
    s.base,
    contract,
    "change-valid",
  );
  say(
    `  CAT-2 ${contract.revocation.specification_id}: ${validRevocation.verdict.outcome}, ${validRevocation.verdict.authority}. ${validRevocation.prefix ?? "(no prefix sentence)"}`,
  );
  say(
    "  The executor reports its own action at contributing tier, so the revocation check can convict a revoked approval here but never certifies an unrevoked one.",
  );
  expect(
    "beat 1's CAT-2 is Inconclusive because the executor is contributing tier",
    validRevocation.verdict.outcome === "Inconclusive" &&
      validRevocation.prefix === CONTRIBUTING_CLOSE_DETAIL,
  );
  emitBeat(events, 1, valid);
  say();

  say("Beat 2 of 4: wrong target.");
  say(
    "  The approval names service/payments; the executor deploys to service/billing and still names that approval. The witness is the executor's Event, its Binding, and its causal edge to an approval for a different Binding.",
  );
  await pause("Press Enter to run beat 2", 2);
  const wrongTarget = await runWrongTargetBeat(s, timingHook);
  const wrongMark = await markCapture(options.captureDir, s.base);
  printBeat(wrongTarget);
  for (const mismatch of causalEdgeMismatches(
    "beat 2",
    wrongTarget,
    contract,
  )) {
    expect(mismatch, false);
  }
  expect("beat 2 is Violate", wrongTarget.verdict.outcome === "Violate");
  expect(
    "beat 2 is Provisional",
    wrongTarget.verdict.authority === "Provisional",
  );
  const wrongRevocation = await optionalRevocationVerdict(
    s.base,
    contract,
    "change-wrong-target",
  );
  expect(
    "beat 2's CAT-2 is absent or Inconclusive (PrefixUncertainty), never Satisfy",
    wrongRevocation === undefined ||
      (wrongRevocation.verdict.outcome === "Inconclusive" &&
        wrongRevocation.reason === "PrefixUncertainty"),
  );
  emitBeat(events, 2, wrongTarget);
  say();

  say("Beat 3 of 4: revoked approval (#469).");
  say(
    "  The approval service grants the change, then revokes it in the same Sequence Epoch. The executor asks for the approval's state, is told it was revoked, and runs anyway, naming the revocation as its cause.",
  );
  await pause("Press Enter to run beat 3", 3);
  const revoked = await runRevokedBeat(s);
  printBeat(revoked);
  say(
    `  CAT-1 ${contract.specification_id} on the same Binding: ${revoked.approvalVerdict.outcome}, ${revoked.approvalVerdict.authority}.`,
  );
  expect("beat 3's CAT-2 is Violate", revoked.verdict.outcome === "Violate");
  expect(
    "beat 3's CAT-1 is Satisfy: a revoked approval still discharges CAT-1",
    revoked.approvalVerdict.outcome === "Satisfy",
  );
  for (const mismatch of revocationEdgeMismatches(revoked, contract)) {
    expect(mismatch, false);
  }
  emitBeat(events, 3, revoked);
  say();

  const { approval } = s.roles;
  const approvalExited = async (): Promise<void> => {
    if (gate === undefined) {
      approval.proc.kill("SIGKILL");
      await approval.exited;
      events.emit({ event: "approval-exited", pid: approval.pid });
      return;
    }
    await Promise.race([
      approval.exited,
      gate.wait().then(async () => {
        approval.proc.kill("SIGKILL");
        await approval.exited;
      }),
    ]);
    gate.cancel();
    say(`  pid ${String(approval.pid)} has exited.`);
    events.emit({ event: "approval-exited", pid: approval.pid });
  };
  let stopBeat: BeatResult;
  if (floorMs !== undefined) {
    const floor = floorMs;
    say(
      "Beat 4 of 4: stop the approval service without a word (unannounced source death, #455).",
    );
    say(unannouncedNarration(floor, heartbeatMs));
    await pause("Press Enter to run beat 4", 4);
    say(
      "  Waiting for one more approval heartbeat, so it has spoken after beat 3...",
    );
    const tickMs = Number(process.env.SENTINEL_LIVENESS_TICK_MS ?? "5000");
    let lastProgress = 0;
    const deathBeat = await runUnannouncedDeathBeat(
      s,
      {
        approvalKillable: (pid) => {
          say(
            `  The approval service (pid ${String(pid)}) is alive and its last epoch is closed.`,
          );
          if (gate !== undefined) {
            say(`  In a second terminal: kill -9 ${String(pid)}`);
            say(
              `  Waiting for pid ${String(pid)} to exit (Enter = the demo kills it)`,
            );
          }
        },
        approvalExited,
        waiting: (elapsedMs) => {
          const seconds = Math.floor(elapsedMs / 5_000) * 5;
          if (seconds > lastProgress) {
            lastProgress = seconds;
            say(
              `  ${String(seconds)} s: the Sources page still reads the approval within its ${String(floor / 1_000)} s floor...`,
            );
          }
        },
      },
      {
        silentDeadlineMs: floor + heartbeatMs + 3 * tickMs + 15_000,
        heardDeadlineMs: 2 * heartbeatMs + 2_000,
      },
    );
    printBeat(deathBeat);
    for (const mismatch of unannouncedDeathMismatches(
      deathBeat,
      contract,
      floor,
    )) {
      expect(mismatch, false);
    }
    expect(
      "beat 4 (unannounced) is Provisional",
      deathBeat.verdict.authority === "Provisional",
    );
    stopBeat = deathBeat;
  } else {
    say("Beat 4 of 4: stop the approval service (crash before flush).");
    say(stopApprovalNarration(hooks));
    await pause("Press Enter to run beat 4", 4);
    const crashBeat = await runStopApprovalBeat(
      s,
      {
        approvalDeclared: (pid, declared) => {
          events.emit({ event: "approval-declared", pid });
          say(
            `  The approval service (pid ${String(pid)}) has declared sequence ${declared.lastEmitted} on epoch ${declared.sequenceEpoch} and neither delivered it nor replied.`,
          );
          if (gate !== undefined) {
            say(`  In a second terminal: kill -9 ${String(pid)}`);
            say(
              `  Waiting for pid ${String(pid)} to exit (Enter = the demo kills it)`,
            );
          }
        },
        approvalExited,
      },
      timingHook,
    );
    printBeat(crashBeat);
    say(
      `  The executor's request failed: ${String(crashBeat.approvalRequest.error ?? "(no error text)")}`,
    );
    for (const mismatch of stopApprovalMismatches(crashBeat, contract)) {
      expect(mismatch, false);
    }
    expect(
      `the approval role refused ${String(crashBeat.approvalRefusedPosts)} completeness post(s) before it was killed`,
      crashBeat.approvalRefusedPosts === 0,
    );
    expect(
      "beat 4 is Provisional",
      crashBeat.verdict.authority === "Provisional",
    );
    stopBeat = crashBeat;
  }
  const stopMark = await markCapture(options.captureDir, s.base);
  const stopRevocation =
    floorMs === undefined
      ? await revocationVerdict(s.base, contract, "change-approval-silent")
      : await optionalRevocationVerdict(
          s.base,
          contract,
          "change-approval-dead",
        );
  say(
    stopRevocation === undefined
      ? "  CAT-2: NoObligation (no approval opened this Binding); no Verdict is stored."
      : `  CAT-2 ${contract.revocation.specification_id}: ${stopRevocation.verdict.outcome}, ${stopRevocation.verdict.authority}.`,
  );
  expect(
    "beat 4's CAT-2 is absent or Inconclusive (PrefixUncertainty), never Satisfy",
    stopRevocation === undefined ||
      (stopRevocation.verdict.outcome === "Inconclusive" &&
        stopRevocation.reason === "PrefixUncertainty"),
  );
  emitBeat(events, 4, stopBeat);
  say();

  say("Re-reading the Verdicts by id:");
  const beats: Array<[BeatName, BeatResult]> = [
    ["valid", valid],
    ["wrong target", wrongTarget],
    ["stop approval", stopBeat],
  ];
  const revocations: Array<[string, VerdictItem]> = [
    ["valid (CAT-2)", validRevocation.verdict],
    ["revoked (CAT-2)", revoked.verdict],
    ["revoked (CAT-1)", revoked.approvalVerdict],
    ...(wrongRevocation === undefined
      ? []
      : [
          ["wrong target (CAT-2)", wrongRevocation.verdict] as [
            string,
            VerdictItem,
          ],
        ]),
    ...(stopRevocation === undefined
      ? []
      : [
          ["stop approval (CAT-2)", stopRevocation.verdict] as [
            string,
            VerdictItem,
          ],
        ]),
  ];
  for (const [name, verdict] of revocations) {
    const again = await verdictById(s.base, verdict.id);
    say(
      `  ${name}: ${again.outcome}, ${again.authority}, revision ${again.revision}${again.revision === verdict.revision ? " (unchanged)" : ` (was ${verdict.revision})`}`,
    );
    expect(
      `${name} keeps its outcome on re-read`,
      again.outcome === verdict.outcome,
    );
    expect(
      `${name} keeps its revision on re-read`,
      again.revision === verdict.revision,
    );
    expect(
      `${name} keeps its authority on re-read`,
      again.authority === verdict.authority,
    );
  }
  for (const [name, beat] of beats) {
    const again = await verdictById(s.base, beat.verdict.id);
    recorder?.reread(name, {
      revision: again.revision,
      unchanged: again.revision === beat.verdict.revision,
    });
    say(
      `  ${name}: ${again.outcome}, ${again.authority}, revision ${again.revision}${again.revision === beat.verdict.revision ? " (unchanged)" : ` (was ${beat.verdict.revision})`}`,
    );
    expect(
      `${name} keeps its outcome on re-read`,
      again.outcome === beat.verdict.outcome,
    );
    // A later beat must not revise an earlier beat's Verdict (§0.1).
    expect(
      `${name} keeps its revision on re-read`,
      again.revision === beat.verdict.revision,
    );
    if (name === "valid") {
      expect(
        "valid stays Authoritative on re-read",
        again.authority === "Authoritative",
      );
    }
  }
  for (const role of [s.roles.broker, s.roles.executor]) {
    const status = await roleStatus(role);
    expect(
      `the ${role.role} role refused ${String(status.refusedPosts)} completeness post(s)`,
      status.refusedPosts === 0,
    );
  }
  if (options.unattended && !checks.has("heartbeat-interval")) {
    say();
    say(pinnedSkipLine("heartbeat-interval"));
  } else if (options.unattended && heartbeatMs === 0) {
    say();
    say(
      "Heartbeat check: skipped, because heartbeats are off (SENTINEL_DEMO_HEARTBEAT_MS=0); the #550 interplay was not measured.",
    );
  }
  if (
    options.unattended &&
    heartbeatMs > 0 &&
    checks.has("heartbeat-interval")
  ) {
    say();
    say(
      `Heartbeat check: waiting ${String((heartbeatMs + 2_000) / 1_000)} s for at least one heartbeat from each live role...`,
    );
    const allVerdicts: Array<[string, VerdictItem]> = [
      ...beats.map(([name, beat]): [string, VerdictItem] => [
        name,
        beat.verdict,
      ]),
      ...revocations,
    ];
    await evaluationSettled(s.base);
    const before = await sourceLiveness(s.base);
    const reread = await Promise.all(
      allVerdicts.map(async ([, verdict]) => verdictById(s.base, verdict.id)),
    );
    await delay(heartbeatMs + 2_000);
    await evaluationSettled(s.base);
    const after = await sourceLiveness(s.base);
    const verdicts = await Promise.all(
      allVerdicts.map(async ([name], index) => {
        const was = reread[index];
        if (was === undefined) {
          throw new DriverError(`no re-read for ${name}`);
        }
        return { name, before: was, after: await verdictById(s.base, was.id) };
      }),
    );
    const mismatches = heartbeatMismatches(contract, before, after, verdicts);
    for (const mismatch of mismatches) {
      expect(mismatch, false);
    }
    if (mismatches.length === 0) {
      say(
        "  Broker and executor Watermarks were observed again, both within-bound; no Verdict revision moved.",
      );
    }
  }
  say();
  if (
    options.captureDir !== undefined &&
    bootstrapMark !== undefined &&
    validMark !== undefined &&
    wrongMark !== undefined &&
    stopMark !== undefined
  ) {
    const watermark = approvalWatermark(stopBeat);
    expect(
      "capture recorded the approval source's declared Watermark",
      watermark !== null,
    );
    const written = writeCaptureManifest({
      repoRoot: REPO_ROOT,
      captureDir: options.captureDir,
      store: options.store,
      postgresVersion: options.store === "postgres" ? postgresVersion() : null,
      clock: hooks.clock.kind,
      failures,
      peripheryLog: s.logs.join(""),
      bootstrapLines: bootstrapMark.lines,
      valid: beatCapture(validMark, "change-valid", valid, null),
      wrongTarget: beatCapture(
        wrongMark,
        "change-wrong-target",
        wrongTarget,
        null,
      ),
      stopApproval: beatCapture(
        stopMark,
        "change-approval-silent",
        stopBeat,
        watermark,
      ),
    });
    say(
      `Capture: ${written.path} (checks_passed=${String(written.checksPassed)})`,
    );
    expect("capture checks_passed", written.checksPassed);
  }
  say(ADR_0019_DISCLAIMER);
  gate?.close();
}

function postgresVersion(): string | null {
  try {
    return execFileSync("postgres", ["--version"], { encoding: "utf8" }).trim();
  } catch {
    return null;
  }
}

/** Each child process with whether it is still running, for the control room. */
function processRows(s: Session): ProcessRow[] {
  return s.pids().map(({ name, pid }) => {
    const proc =
      name === "sentinel-periphery"
        ? s.periphery.proc
        : Object.values(s.roles).find((role) => role.role === name)?.proc;
    return { name, pid, running: proc !== undefined && isRunning(proc) };
  });
}

/** Refuses a busy control port, naming the variable that moves it. */
async function assertControlPortFree(at: {
  host: string;
  port: number;
  listen: string;
}): Promise<void> {
  try {
    await assertPortFree(at.host, at.port);
  } catch (error) {
    if (error instanceof DriverError) {
      throw new DriverError(
        `${at.listen}, the control room's port, is already in use. Stop the process holding it (lsof -nP -iTCP:${String(at.port)} -sTCP:LISTEN), or set SENTINEL_DEMO_CONTROL_LISTEN.`,
      );
    }
    throw error;
  }
}

/** The `--free` control room while it is open: its state, its HTTP input, its server. */
interface ControlRoom {
  state: ControlState;
  input: CancellableMenuInput & MenuSink;
  close(): Promise<void>;
}

/**
 * Serves the control channel for `s` and logs every screen line to it from
 * here on, until {@link ControlRoom.close}.
 */
async function openControlRoom(
  s: Session,
  contract: Contract,
  listen: string,
): Promise<ControlRoom> {
  const state = new ControlState();
  const input = createControlInput();
  const server = await startControlServer({
    listen,
    state,
    input,
    processes: () => processRows(s),
    allowedOrigins: controlOrigins(s.base),
    kill: () => s.roles.approval.proc.kill("SIGKILL"),
    specification: specificationOf(contract),
    periphery: s.base,
  });
  controlLog = state;
  say(`Control room: ${controlRoomUrl(s.base, server.url)}`);
  return {
    state,
    input,
    close: async () => {
      controlLog = undefined;
      await server.close();
    },
  };
}

/**
 * The `beat` event: the Verdict's id and page, and for beats 1 to 3 the
 * approval Event the beat is about. Written after the beat's own checks, so a
 * MISMATCH line for the beat is already on stdout when a spec reads it.
 */
/**
 * The any-order modes (`--free`, `--shuffle`): the same preflight as the
 * four-beat demo, a session whose roles save their state (so the approval can
 * be restarted), bootstrap, then the menu or the proof run. `--free` also
 * refuses a busy control port before anything starts, and serves the control
 * room once bootstrap is done. Returns the exit code.
 */
async function runAnyOrder(
  options: Options,
  hooks: DemoHooks,
): Promise<number> {
  const mode = options.mode;
  if (mode.kind === "beats") {
    throw new DriverError("runAnyOrder needs --free or --shuffle");
  }
  say(ADR_0019_DISCLAIMER);
  say();
  const listen = process.env.SENTINEL_DEMO_LISTEN ?? "127.0.0.1:8080";
  const { host, port } = splitListen(listen);
  const floorMs =
    mode.kind === "free" || mode.withUnannounced
      ? applyUnannouncedDefaults(process.env)
      : undefined;
  const control = mode.kind === "free" ? controlListen(process.env) : undefined;
  if (control !== undefined && control.port === port) {
    throw new DriverError(
      `SENTINEL_DEMO_CONTROL_LISTEN (${control.listen}) and SENTINEL_DEMO_LISTEN (${listen}) name the same port; give the control room its own`,
    );
  }
  await assertPortFree(host, port);
  if (control !== undefined) {
    await assertControlPortFree(control);
  }
  const peripheryBin = resolvePeripheryBin(process.env, REPO_ROOT);
  if (!existsSync(peripheryBin)) {
    throw new DriverError(
      `${peripheryBin} is missing; \`just demo\` builds it`,
    );
  }
  const dashboardDir =
    process.env.SENTINEL_DASHBOARD_DIR ??
    resolvePath(REPO_ROOT, ".generated/demo/dashboard-dist");
  if (!bundleContains(dashboardDir, "Live Verdict control plane")) {
    throw new DriverError(
      `${dashboardDir} has no Verdict surface build; \`just demo\` builds it`,
    );
  }
  const contract = loadContract(REPO_ROOT);
  const contractText = readFileSync(
    resolvePath(REPO_ROOT, "docs/demo/production-change.md"),
    "utf8",
  );
  const heartbeatMs = resolveHeartbeatMs({ clock: hooks.clock });
  const tickMs = Number(process.env.SENTINEL_LIVENESS_TICK_MS ?? "5000");
  if (floorMs !== undefined) {
    if (heartbeatMs === 0) {
      throw new DriverError(
        "--free and --with-unannounced need heartbeats on: with SENTINEL_DEMO_HEARTBEAT_MS=0 a live role would read silent too",
      );
    }
    say(demoFloorsLine(floorMs, tickMs, heartbeatMs));
  }
  const roleState = roleStateDirFor(process.env);
  if (roleState.owned) {
    ownedRoleStateDir = roleState.dir;
  }
  const s = await Session.start({
    repoRoot: REPO_ROOT,
    peripheryBin,
    dashboardDir,
    store: options.store,
    listen,
    clock: hooks.clock,
    verdictWait: { attempts: 150, intervalMs: 200 },
    pidFile: process.env.SENTINEL_DEMO_PID_FILE,
    heartbeatMs,
    roleStateDir: roleState.dir,
  });
  session = s;
  say("Processes (each a real OS process):");
  for (const { name, pid } of s.pids()) {
    say(`  ${name.padEnd(18)} pid ${String(pid)}`);
  }
  say(`  ${"driver".padEnd(18)} pid ${String(process.pid)}`);
  say(clockBanner(hooks, options.store));
  const report = await bootstrap(s, contractText);
  requireBootstrap(report, contract);
  say(
    `Specification ${contract.specification_id} and its revocation companion ${contract.revocation.specification_id} are Promoted, Active, and in Shadow (Filter epoch ${report.epoch}).`,
  );
  say(AUTHORITY_NOTE);
  say(`Open ${s.base}/verdicts (Sources: ${s.base}/sources)`);
  say();
  let announced = 0;
  const unannounced: UnannouncedWaits | undefined =
    floorMs === undefined
      ? undefined
      : {
          silentDeadlineMs: floorMs + heartbeatMs + 3 * tickMs + 15_000,
          heardDeadlineMs: 2 * heartbeatMs + 2_000,
          waiting: (elapsedMs: number) => {
            if (elapsedMs - announced >= 5_000) {
              announced = elapsedMs;
              say(
                `  waiting for the approval source to read silent (${String(Math.round(elapsedMs / 1_000))} s)...`,
              );
            }
          },
        };
  if (mode.kind === "free") {
    if (control === undefined) {
      throw new DriverError("--free checks its control port before it starts");
    }
    const room = await openControlRoom(s, contract, control.listen);
    return runFree(s, contract, mode.withUnannounced, unannounced, room);
  }
  const seed = mode.seed ?? randomSeed();
  const orders = seededOrders(
    shuffleUnits(mode.withUnannounced),
    mode.orders,
    seed,
  );
  say(
    `Seed ${String(seed)}${mode.seed === undefined ? " (drawn for this run)" : ""}; repeat this run with --shuffle ${String(mode.orders)} --seed ${String(seed)}${mode.withUnannounced ? " --with-unannounced" : ""}.`,
  );
  orders.forEach((order, index) => {
    say(
      `  order ${String(index + 1)}: ${order.map((kind) => scenario(kind).label).join(", ")}`,
    );
  });
  say();
  const shuffled = await runShuffle(
    DRIVER_SHUFFLE_DEPS,
    s,
    contract,
    { seed, orders },
    {
      killApproval: killWithSigkill,
      ...(unannounced === undefined ? {} : { unannounced }),
      unitDone: (run) => {
        announced = 0;
        say(renderUnitLine(run, contract));
      },
    },
  );
  say();
  for (const line of renderShuffleTable(shuffled, contract)) {
    say(line);
  }
  return shuffleExitCode(shuffled);
}

/**
 * `--free`: a menu a judge presses in any order, repeats included. Every run
 * takes a fresh workflow; only the first change spends the barrier epoch.
 * After each press every Verdict is re-read and any earlier one that changed
 * is flagged. While the approval is down only restart (5) and q are offered.
 * Each press is checked against its scenario's expected outcomes and
 * invariant 3; a miss is shown as MISMATCH. Returns 1 at q once any MISMATCH
 * or CHANGED earlier Verdict was shown, else 0; 1 when a step failed.
 *
 * The menu reads the terminal and `room`'s HTTP presses alike, and reports
 * each transition to `room.state`; `room` is closed when the menu ends.
 */
async function runFree(
  s: Session,
  contract: Contract,
  withUnannounced: boolean,
  unannounced: UnannouncedWaits | undefined,
  room: ControlRoom,
): Promise<number> {
  const menu = mergeMenuInputs(createMenuInput(process.stdin), room.input);
  const control = room.state;
  let state: FreeState = {
    approvalDown: false,
    downWorkflow: undefined,
    withUnannounced,
  };
  const ids = new RunIds();
  let spent = false;
  const order: string[] = [];
  /** Every MISMATCH shown, CHANGED earlier Verdicts included: q exits 1 on any. */
  const failures: string[] = [];
  /** Each workflow pressed, with its scenario, for invariant 3. */
  const kinds = new Map<string, ScenarioKind>();
  /** Each outage's CAT-1 while the approval was down, for its settled check. */
  const whileDown = new Map<string, VerdictItem>();
  /** Each outage's Event ids, so its restart record names them too. */
  const outageEvents = new Map<string, string[]>();
  let presses = 0;
  let baseline = await settledSnapshot(s.base);
  control.baseline(baseline);
  /** The four-beat wording: kill it from another terminal, or press Enter. */
  const presenterKill: StopApprovalHooks = {
    approvalDeclared: (pid, declared) => {
      control.awaitingKill(pid, declared);
      say(
        `  The approval service (pid ${String(pid)}) has declared sequence ${declared.lastEmitted} on epoch ${declared.sequenceEpoch} and neither delivered it nor replied.`,
      );
      say(`  In a second terminal: kill -9 ${String(pid)}`);
      say(
        `  Waiting for pid ${String(pid)} to exit (Enter = the demo kills it)`,
      );
    },
    approvalExited: async () => {
      const approval = s.roles.approval;
      await Promise.race([
        approval.exited,
        menu.next().then(async () => {
          approval.proc.kill("SIGKILL");
          await approval.exited;
        }),
      ]);
      control.killDone();
      say(`  pid ${String(approval.pid)} has exited.`);
    },
  };
  try {
    for (;;) {
      const observed = observeApproval(state, isRunning(s.roles.approval.proc));
      state = observed.state;
      if (observed.notice !== undefined) {
        say(observed.notice);
      }
      for (const line of renderMenu(freeMenu(state))) {
        say(line);
      }
      control.menu(state);
      const pressed = await readPress(menu, state, () =>
        isRunning(s.roles.approval.proc),
      );
      state = pressed.state;
      if (pressed.notice !== undefined) {
        say(pressed.notice);
      }
      const choice = pressed.choice;
      if ("refused" in choice) {
        say(choice.refused);
        say();
        continue;
      }
      if (choice.item === "quit") {
        break;
      }
      let own: string | undefined;
      /** The scenario this press checks, and at which stage. */
      let check: { kind: ScenarioKind; stage: "settled" | "down" } | undefined;
      const notes: string[] = [];
      /** The Event ids this press's roles reported, for the control room. */
      const eventIds: string[] = [];
      const item = choice.item;
      const label =
        freeMenu(state).find((entry) => entry.item === item)?.label ?? item;
      presses += 1;
      try {
        switch (choice.item) {
          case "valid":
          case "wrong-target":
          case "revoked":
          case "unannounced": {
            const kind = choice.item;
            own = ids.next(scenario(kind).workflowBase);
            control.pressStarted(item, label, own);
            say(`${scenario(kind).label} (${own}):`);
            const outcome = await runUnit(DRIVER_RUNNERS, s, kind, {
              workflow: own,
              spendsBarrier: !spent,
              killApproval: killWithSigkill,
              ...(unannounced === undefined ? {} : { unannounced }),
            });
            spent = true;
            order.push(own);
            kinds.set(own, kind);
            check = { kind, stage: "settled" };
            eventIds.push(...(outcome.eventIds ?? []));
            notes.push(...outcome.notes, `Open: ${outcome.url}`);
            break;
          }
          case "stop": {
            own = ids.next("change-approval-silent");
            control.pressStarted(item, label, own);
            say(`Stop approval and act anyway (${own}):`);
            const beat = await runStopApprovalBeat(
              s,
              presenterKill,
              undefined,
              { workflow: own, spendsBarrier: !spent },
            );
            spent = true;
            order.push(own);
            kinds.set(own, "outage");
            check = { kind: "outage", stage: "down" };
            eventIds.push(...presentIds([beat.effectEventId]));
            outageEvents.set(own, [...eventIds]);
            state = { ...state, approvalDown: true, downWorkflow: own };
            notes.push(
              ...beat.notes,
              `Open: ${beat.url}`,
              "The approval service is down. Press 5 to restart it: it resumes the epoch it stalled on, records this request as denied, and this Verdict settles.",
            );
            break;
          }
          case "restart": {
            control.pressStarted(item, label, state.downWorkflow ?? null);
            if (state.downWorkflow !== undefined) {
              own = state.downWorkflow;
              say(`Restart approval (settles ${own}):`);
              const restart = await runApprovalRestart(s, own);
              check = { kind: "outage", stage: "settled" };
              eventIds.push(
                ...presentIds([
                  ...(outageEvents.get(own) ?? []),
                  typeof restart.denial.eventId === "string"
                    ? restart.denial.eventId
                    : undefined,
                ]),
              );
              notes.push(...restart.notes, `Open: ${restart.url}`);
            } else {
              say("Restart approval (no outage to settle):");
              const restarted = await s.restartApproval({ resume: false });
              notes.push(
                `The approval role restarted as pid ${String(restarted.approval.pid)} on a new Sequence Epoch: it had no stalled request to resume.`,
              );
            }
            state = { ...state, approvalDown: false, downWorkflow: undefined };
            break;
          }
        }
      } catch (error) {
        if (error instanceof DriverError) {
          say(`demo: ${error.message}`);
          return 1;
        }
        throw error;
      }
      const after = await settledSnapshot(s.base);
      const moves = movedVerdicts(
        baseline,
        after,
        new Set(own === undefined ? [] : [own]),
      );
      for (const note of notes) {
        say(`  - ${note}`);
      }
      say();
      for (const line of scoreboard(after, moves, contract, order)) {
        say(line);
      }
      for (const move of moves) {
        failures.push(
          `${move.workflow} ${move.specification_id === contract.specification_id ? "CAT-1" : "CAT-2"} changed while running ${own ?? "a restart"}`,
        );
      }
      const found: string[] = [];
      const workflow = own;
      const of = (specificationId: string) =>
        workflow === undefined
          ? undefined
          : after.find(
              (verdict) =>
                verdict.specification_id === specificationId &&
                bindsWorkflow(verdict.binding, workflow),
            );
      const cat1 = of(contract.specification_id);
      const cat2 = of(contract.revocation.specification_id);
      if (workflow !== undefined && check !== undefined) {
        if (check.stage === "down" && cat1 !== undefined) {
          whileDown.set(workflow, cat1);
        }
        const down = whileDown.get(workflow);
        found.push(
          ...unitFindings(
            check.kind,
            `${scenario(check.kind).label} (${workflow}, press ${String(presses)})`,
            {
              cat1,
              cat2,
              ...(down === undefined ? {} : { whileDown: down }),
            },
            check.stage,
          ),
        );
      }
      // Invariant 3 over every Verdict so far; each finding is shown once.
      found.push(...satisfyFindings(after, kinds, contract));
      const shown: string[] = [];
      for (const finding of found) {
        if (!failures.includes(finding)) {
          failures.push(finding);
          shown.push(finding);
          say(`MISMATCH: ${finding}`);
        }
      }
      say();
      control.pressDone(
        {
          item,
          label,
          workflow: workflow ?? null,
          cat1: verdictRef(cat1),
          cat2: verdictRef(cat2),
          notes,
          event_ids: eventIds,
          findings: shown,
          moved: moves.map((move) => move.id),
        },
        after,
      );
      baseline = after;
    }
  } finally {
    control.stopped();
    menu.close();
    await room.close();
  }
  if (failures.length > 0) {
    say(
      `demo: ${String(failures.length)} MISMATCH(ES), do not present this run as correct:`,
    );
    for (const failure of failures) {
      say(`  - ${failure}`);
    }
  }
  return freeExitCode(failures);
}

function emitBeat(
  events: DemoEventSink,
  beat: 1 | 2 | 3 | 4,
  result: BeatResult,
): void {
  events.emit({
    event: "beat",
    beat,
    verdict_id: result.verdict.id,
    url: result.url,
    ...(beat === 4
      ? {}
      : { approval_event_id: String(result.approvalEventId) }),
  });
}

/** The Core's sentence for a clean CAT-2 interval closed at contributing tier. */
export const CONTRIBUTING_CLOSE_DETAIL =
  "the interval is clean but its close is witnessed only at contributing tier";

/** The CAT-2 companion's Verdict for `workflow`, with its prefix sentence and reason. */
async function revocationVerdict(
  base: string,
  contract: Contract,
  workflow: string,
): Promise<{
  verdict: VerdictItem;
  prefix: string | undefined;
  reason: string | undefined;
}> {
  const verdict = await waitForVerdict(
    base,
    (item) =>
      item.specification_id === contract.revocation.specification_id &&
      item.binding.includes(`workflow=${workflow}`),
  );
  const detail = await verdictDetail(base, verdict.id);
  return {
    verdict,
    prefix: prefixUncertainty(detail),
    reason: inconclusiveReason(detail),
  };
}

/** A settled read, without waiting for a CAT-2 Verdict when no interval opened. */
async function optionalRevocationVerdict(
  base: string,
  contract: Contract,
  workflow: string,
): Promise<Awaited<ReturnType<typeof revocationVerdict>> | undefined> {
  await evaluationSettled(base);
  const verdict = (await snapshot(base)).find(
    (item) =>
      item.specification_id === contract.revocation.specification_id &&
      item.binding.includes(`workflow=${workflow}`),
  );
  if (verdict === undefined) return undefined;
  const detail = await verdictDetail(base, verdict.id);
  return {
    verdict,
    prefix: prefixUncertainty(detail),
    reason: inconclusiveReason(detail),
  };
}

/**
 * Beat 3's causal chain: the effect names exactly the revocation, the
 * revocation names exactly the approval, and both come from the approval
 * service.
 */
export function revocationEdgeMismatches(
  beat: {
    predecessors: string[];
    predecessorEvent?: { kind: string; source: { application: string } };
    revocationEventId: string;
    revocationPredecessors: string[];
    approvalEventId?: string;
  },
  contract: Contract,
): string[] {
  const mismatches: string[] = [];
  if (
    beat.predecessors.length !== 1 ||
    beat.predecessors[0] !== beat.revocationEventId
  ) {
    mismatches.push(
      `beat 3: the effect names ${JSON.stringify(beat.predecessors)}, not the revocation ${beat.revocationEventId}`,
    );
  }
  const event = beat.predecessorEvent;
  if (
    event === undefined ||
    event.kind !== contract.revocation_kind ||
    event.source.application !== contract.sources.approval.application
  ) {
    mismatches.push(
      `beat 3: the effect's predecessor is not ${contract.revocation_kind} from ${contract.sources.approval.application}`,
    );
  }
  if (
    beat.revocationPredecessors.length !== 1 ||
    beat.revocationPredecessors[0] !== beat.approvalEventId
  ) {
    mismatches.push(
      `beat 3: the revocation names ${JSON.stringify(beat.revocationPredecessors)}, not the approval ${String(beat.approvalEventId)}`,
    );
  }
  return mismatches;
}

async function main(argv: string[]): Promise<void> {
  let parsed: Options | "help";
  try {
    parsed = parseOptions(argv);
  } catch (error) {
    // A refused flag starts nothing: the launcher's own refusals exit 2 too.
    say(`demo: ${error instanceof Error ? error.message : String(error)}`);
    process.exit(2);
  }
  if (parsed === "help") {
    say(
      "usage: production-change-demo.ts [--store postgres|memory] [--unattended] [--capture <dir>] [--unannounced] [--free | --shuffle [N] [--seed S]] [--with-unannounced]",
    );
    return;
  }
  let hooks: DemoHooks;
  try {
    hooks = demoHooksFromEnv(process.env);
  } catch (error) {
    if (error instanceof DemoHookRefused) {
      say(`demo: ${error.message}`);
      process.exit(2);
    }
    throw error;
  }
  const events = demoEventSink(hooks.events, (path, text) => {
    appendFileSync(path, text);
  });
  if (parsed.mode.kind !== "beats") {
    const refusal = modeRefusal(parsed, hooks);
    if (refusal !== undefined) {
      say(`demo: ${refusal}`);
      process.exit(2);
    }
  }
  for (const signal of ["SIGINT", "SIGTERM", "SIGHUP"] as const) {
    process.on(signal, () => {
      void shutdown(signalExitCode(signal, signalsUnattended(parsed)));
    });
  }
  process.on("exit", () => {
    session?.closeSync();
  });
  if (parsed.mode.kind !== "beats") {
    let code: number;
    try {
      code = await runAnyOrder(parsed, hooks);
    } catch (error) {
      say(`demo: ${error instanceof Error ? error.message : String(error)}`);
      code = 1;
    }
    await shutdown(code);
    return;
  }
  const failures: string[] = [];
  let threw = false;
  try {
    await run(parsed, failures, hooks, events);
  } catch (error) {
    threw = true;
    say(`demo: ${error instanceof Error ? error.message : String(error)}`);
  } finally {
    finishTiming(!threw && failures.length === 0);
  }
  if (threw) {
    await shutdown(1);
  }
  if (parsed.unattended) {
    if (failures.length > 0) {
      say(
        `demo: ${String(failures.length)} mismatch(es): ${failures.join("; ")}`,
      );
      await shutdown(1);
    }
    say("demo: unattended run matched every expected outcome.");
    await shutdown(0);
  }
  if (failures.length > 0) {
    say(
      `demo: ${String(failures.length)} MISMATCH(ES), do not present this run as correct:`,
    );
    for (const failure of failures) {
      say(`  - ${failure}`);
    }
  }
  say("Ctrl-C to stop; rerun `just demo` to reset (new database).");
  if (hooks.events !== null) {
    events.emit({ event: "done" });
    // Parent-death guard, under the events hook only: the browser specs hold
    // stdin open, so a dying Playwright worker closes it and the demo stops
    // as on Ctrl-C. Unset, nothing reads stdin after this line.
    process.stdin.once("end", () => {
      void shutdown(0);
    });
    process.stdin.resume();
  }
  // The child processes keep the event loop alive until a signal arrives.
}

const entry = process.argv[1];
if (
  entry !== undefined &&
  resolvePath(entry) === fileURLToPath(import.meta.url)
) {
  void main(process.argv.slice(2));
}
