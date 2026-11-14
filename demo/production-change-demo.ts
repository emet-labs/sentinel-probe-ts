/**
 * Presenter CLI for the live production-change demo (#471): `just demo`.
 *
 * Runs the approval, broker and executor as real processes through the
 * TypeScript Probe against `sentinel-periphery` on 127.0.0.1:8080, with
 * Observation Time unpinned, then pauses before each of three beats: valid,
 * wrong target, stop approval. It shares every step with the harness through
 * `production-change-driver.ts`. `tools/production-change-demo.sh` builds
 * everything and starts this file; run that, not this.
 *
 * The roles own their causality (#472): each builds its Event ids, allocates
 * its Sequence Epochs and sequence numbers, and posts a completeness
 * heartbeat every `SENTINEL_DEMO_HEARTBEAT_MS` (15 s by default). This file
 * only presents.
 *
 * `--unattended` skips the prompts, kills the approval itself, asserts the
 * three outcomes, the causal edges, the end-of-run re-reads and one
 * heartbeat interval with no revision moved, and exits 1 on any mismatch.
 *
 * `SENTINEL_DEMO_TIMING=1` with `--unattended` (#474) appends one
 * `verdict-timing-v1` line per beat to `SENTINEL_DEMO_TIMING_OUT` and prints
 * only that path: no figure is ever printed here. A discarded run is never
 * a mismatch. The method is `docs/demo/verdict-latency.md`.
 *
 * Importing this module is inert: `main()` runs only when this file is the
 * entry point.
 */
import { execFileSync } from "node:child_process";
import { appendFileSync, existsSync, readFileSync } from "node:fs";
import { cpus, platform, release, totalmem } from "node:os";
import { resolve as resolvePath } from "node:path";
import { createInterface } from "node:readline";
import type { Readable } from "node:stream";
import { fileURLToPath } from "node:url";
import {
  DriverError,
  REPO_ROOT,
  Session,
  delay,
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
  runStopApprovalBeat,
  runValidBeat,
  runWrongTargetBeat,
  record,
  sourceLiveness,
  splitListen,
  traceEvents,
  undeliveredWatermark,
  verdictById,
  watermarkToken,
  type BeatResult,
  type Contract,
  type SourceCompleteness,
  type SourceLiveness,
  type TimingHook,
  type VerdictItem,
} from "./production-change-driver";
import {
  assertWritable,
  timingFromEnv,
  timingRecorder,
  type BeatName,
  type RunMetadata,
  type TimingRecorder,
} from "./verdict-timing";

export const ADR_0019_DISCLAIMER =
  "Self-hosted bootstrap demo. Per the ADR-0019 addendum it is a pre-M0 legibility artifact. It meets none of ADR-0019's Exit criteria, and it is not a design partner's first trustworthy Verdict. Detect-only, Shadow: no enforcement (#26), no revocation (#334), no unannounced source death. docs/adr/0019-design-partner-led-tracer-bullet.md#addendum-2026-09-17-from-256";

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
 * Beat 3 must be Inconclusive for the declared-but-undelivered reason, with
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
    mismatches.push(`beat 3 is ${beat.verdict.outcome}, not Inconclusive`);
  }
  if (assurance.inconclusive_reason !== "PrefixUncertainty") {
    mismatches.push(
      `beat 3 Inconclusive reason is ${String(assurance.inconclusive_reason)}, not PrefixUncertainty`,
    );
  }
  if (assurance.open_evidence === "closed") {
    mismatches.push("beat 3 open evidence is closed");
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
      `beat 3's Verdict ${named === undefined ? "does not name the approval source as declared but undelivered" : `names the approval source at (${named.sequenceEpoch}, last ${named.lastEmitted}, complete ${named.completeThrough})`}, not (${expected.sequenceEpoch}, last ${expected.lastEmitted}, complete ${expected.completeThrough}): ${JSON.stringify(prefix)}`,
    );
  }
  const reason = barrierReason(prefix, approval);
  if (reason === undefined) {
    // The demo's Specification is published behind an activation barrier,
    // which never admits a source that supplied no Event. A Verdict whose
    // barrier sentence omits the approval source has changed shape.
    mismatches.push(
      "beat 3's barrier does not name the approval source, though a declared barrier holds every undelivered source",
    );
  } else if (reason === "no completeness signal") {
    mismatches.push(
      "beat 3's barrier says the approval source sent no completeness signal, though it declared one",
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

interface Options {
  store: "postgres" | "memory";
  unattended: boolean;
}

function parseOptions(argv: string[]): Options | "help" {
  const options: Options = { store: "postgres", unattended: false };
  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index];
    if (arg === "--unattended") {
      options.unattended = true;
    } else if (arg === "--store") {
      const value = argv[index + 1];
      if (value !== "postgres" && value !== "memory") {
        throw new DriverError("--store takes postgres or memory");
      }
      options.store = value;
      index += 1;
    } else if (arg === "-h" || arg === "--help") {
      return "help";
    } else {
      throw new DriverError(`unknown argument ${String(arg)}`);
    }
  }
  return options;
}

function say(line = ""): void {
  process.stdout.write(`${line}\n`);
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
    await session?.close();
  },
  (code) => process.exit(code),
  say,
);

async function run(options: Options, failures: string[]): Promise<void> {
  const expect = (what: string, ok: boolean): void => {
    if (!ok) {
      failures.push(what);
      say(`  MISMATCH: ${what}`);
    }
  };
  const gate = options.unattended ? undefined : createEnterGate(process.stdin);
  const pause = async (prompt: string): Promise<void> => {
    if (gate === undefined) {
      return;
    }
    say(prompt);
    await gate.wait();
  };

  say(ADR_0019_DISCLAIMER);
  say();
  const listen = process.env.SENTINEL_DEMO_LISTEN ?? "127.0.0.1:8080";
  const { host, port } = splitListen(listen);
  const timing = timingFromEnv(process.env, {
    unattended: options.unattended,
    pinned: false,
    listenHost: host,
    repoRoot: REPO_ROOT,
    cwd: process.cwd(),
  });
  if (timing !== undefined) {
    assertWritable(timing.out);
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

  const heartbeatMs = resolveHeartbeatMs({ clock: { kind: "wall" } });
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
    clock: { kind: "wall" },
    verdictWait: { attempts: 150, intervalMs: 200 },
    pidFile: process.env.SENTINEL_DEMO_PID_FILE,
    heartbeatMs,
    timing: timing !== undefined,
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
  say(`  Store: ${options.store}; Observation Time: periphery's own clock.`);
  say();

  const report = await bootstrap(s, contractText);
  requireBootstrap(report, contract);
  const epoch = report.epoch;
  say(
    `Specification ${contract.specification_id} is Promoted, Active, and in Shadow (Filter epoch ${epoch}). Decide is not served.`,
  );
  const liveness = await sourceLiveness(s.base);
  for (const row of liveness) {
    say(`  Source ${row.application}: ${row.liveness}`);
  }
  for (const mismatch of sourceMismatches(contract, liveness)) {
    expect(`after bootstrap, ${mismatch}`, false);
  }
  say(
    heartbeatMs > 0
      ? `  Each role posts a completeness heartbeat every ${String(heartbeatMs / 1_000)} s, so running roles stay within-bound on the Sources page.`
      : "  Heartbeats are off (SENTINEL_DEMO_HEARTBEAT_MS=0): sources show silent once a minute passes without completeness.",
  );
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

  say("Beat 1 of 3: valid approval.");
  say(
    "  The approval service grants deploy image=payments:2 to service/payments; the executor runs exactly that, naming the approval as its cause. This epoch is the one the activation barrier covered, so the Verdict can be Authoritative.",
  );
  await pause("Press Enter to run beat 1");
  const valid = await runValidBeat(s, timingHook);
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
  for (const mismatch of occurrenceMismatches(occurrence, Date.now())) {
    expect(mismatch, false);
  }
  expect("beat 1 is Satisfy", valid.verdict.outcome === "Satisfy");
  expect(
    "beat 1 is Authoritative",
    valid.verdict.authority === "Authoritative",
  );
  say();

  say("Beat 2 of 3: wrong target.");
  say(
    "  The approval names service/payments; the executor deploys to service/billing and still names that approval. The witness is the executor's Event, its Binding, and its causal edge to an approval for a different Binding.",
  );
  await pause("Press Enter to run beat 2");
  const wrongTarget = await runWrongTargetBeat(s, timingHook);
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
  say();

  say("Beat 3 of 3: stop the approval service (crash before flush).");
  say(
    "  The executor asks the approval role over HTTP. The approval role declares sequence 1 on a new epoch and is killed before it delivers the Event or replies. The executor's request fails, and it proceeds with no approval reference. This is a crash before flush, not silence detection: the killed role going silent on the Sources page a minute later is liveness, not a Verdict input (#455). The Verdict page names the open Watermark under Uncertainty, and the Sources page marks it open.",
  );
  await pause("Press Enter to run beat 3");
  const { approval } = s.roles;
  const stopBeat = await runStopApprovalBeat(
    s,
    {
      approvalDeclared: (pid, declared) => {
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
      approvalExited: async () => {
        if (gate === undefined) {
          approval.proc.kill("SIGKILL");
          await approval.exited;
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
      },
    },
    timingHook,
  );
  printBeat(stopBeat);
  say(
    `  The executor's request failed: ${String(stopBeat.approvalRequest.error ?? "(no error text)")}`,
  );
  for (const mismatch of stopApprovalMismatches(stopBeat, contract)) {
    expect(mismatch, false);
  }
  expect(
    `the approval role refused ${String(stopBeat.approvalRefusedPosts)} completeness post(s) before it was killed`,
    stopBeat.approvalRefusedPosts === 0,
  );
  expect("beat 3 is Provisional", stopBeat.verdict.authority === "Provisional");
  say();

  say("Re-reading the three Verdicts by id:");
  const beats: Array<[BeatName, BeatResult]> = [
    ["valid", valid],
    ["wrong target", wrongTarget],
    ["stop approval", stopBeat],
  ];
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
  if (options.unattended && heartbeatMs === 0) {
    say();
    say(
      "Heartbeat check: skipped, because heartbeats are off (SENTINEL_DEMO_HEARTBEAT_MS=0); the #550 interplay was not measured.",
    );
  }
  if (options.unattended && heartbeatMs > 0) {
    say();
    say(
      `Heartbeat check: waiting ${String((heartbeatMs + 2_000) / 1_000)} s for at least one heartbeat from each live role...`,
    );
    const before = await sourceLiveness(s.base);
    const reread = await Promise.all(
      beats.map(async ([, beat]) => verdictById(s.base, beat.verdict.id)),
    );
    await delay(heartbeatMs + 2_000);
    const after = await sourceLiveness(s.base);
    const verdicts = await Promise.all(
      beats.map(async ([name], index) => {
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
  say(ADR_0019_DISCLAIMER);
  gate?.close();
}

async function main(argv: string[]): Promise<void> {
  const parsed = parseOptions(argv);
  if (parsed === "help") {
    say(
      "usage: production-change-demo.ts [--store postgres|memory] [--unattended]",
    );
    return;
  }
  for (const signal of ["SIGINT", "SIGTERM", "SIGHUP"] as const) {
    process.on(signal, () => {
      void shutdown(signalExitCode(signal, parsed.unattended));
    });
  }
  process.on("exit", () => {
    session?.closeSync();
  });
  const failures: string[] = [];
  let threw = false;
  try {
    await run(parsed, failures);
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
  // The child processes keep the event loop alive until a signal arrives.
}

const entry = process.argv[1];
if (
  entry !== undefined &&
  resolvePath(entry) === fileURLToPath(import.meta.url)
) {
  void main(process.argv.slice(2));
}
