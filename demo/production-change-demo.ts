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
 * `--unattended` skips the prompts, kills the approval itself, asserts the
 * three outcomes and the end-of-run re-reads, and exits 1 on any mismatch.
 *
 * Importing this module is inert: `main()` runs only when this file is the
 * entry point.
 */
import { existsSync, readFileSync } from "node:fs";
import { resolve as resolvePath } from "node:path";
import { createInterface } from "node:readline";
import type { Readable } from "node:stream";
import { fileURLToPath } from "node:url";
import {
  DriverError,
  REPO_ROOT,
  Session,
  assertPortFree,
  bootstrap,
  bundleContains,
  loadContract,
  requireBootstrap,
  resolvePeripheryBin,
  runStopApprovalBeat,
  runValidBeat,
  runWrongTargetBeat,
  record,
  sourceLiveness,
  splitListen,
  verdictById,
  type BeatResult,
  type Contract,
  type SourceCompleteness,
  type SourceLiveness,
  type VerdictItem,
} from "./production-change-driver";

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
 * open evidence, and `/v1/sources` must show the approval's open Watermark
 * `(sequenceEpoch, last 1, complete 0)`. An Inconclusive for any other
 * reason is a mismatch.
 */
export function stopApprovalMismatches(
  beat: {
    verdict: VerdictItem;
    detail: Record<string, unknown>;
    approvalSource: SourceCompleteness | undefined;
  },
  sequenceEpoch: string,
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
  const source = beat.approvalSource;
  if (
    source === undefined ||
    source.sequenceEpoch !== sequenceEpoch ||
    source.lastEmitted !== "1" ||
    source.completeThrough !== "0"
  ) {
    mismatches.push(
      `the approval source is ${source === undefined ? "not listed" : `at (${source.sequenceEpoch}, last ${source.lastEmitted}, complete ${source.completeThrough})`}, not (${sequenceEpoch}, last 1, complete 0)`,
    );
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

let session: Session | undefined;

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

  const s = await Session.start({
    repoRoot: REPO_ROOT,
    peripheryBin,
    dashboardDir,
    store: options.store,
    listen,
    clock: { kind: "wall" },
    verdictWait: { attempts: 150, intervalMs: 200 },
    pidFile: process.env.SENTINEL_DEMO_PID_FILE,
  });
  session = s;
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
    "  (Sources show silent once a minute passes without completeness; only the beats post it.)",
  );
  say(
    "  In this version the driver tells each role what to emit and when; #472 moves causality, sequencing and heartbeats into the roles.",
  );
  say(`Open ${s.base}/verdicts (Sources: ${s.base}/sources)`);
  say();

  say("Beat 1 of 3: valid approval.");
  say(
    "  The approval service grants deploy image=payments:2 to service/payments; the executor runs exactly that, naming the approval as its cause. This epoch is the one the activation barrier covered, so the Verdict can be Authoritative.",
  );
  await pause("Press Enter to run beat 1");
  const valid = await runValidBeat(s, epoch);
  printBeat(valid);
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
  const wrongTarget = await runWrongTargetBeat(s, epoch, "12");
  printBeat(wrongTarget);
  expect("beat 2 is Violate", wrongTarget.verdict.outcome === "Violate");
  expect(
    "beat 2 is Provisional",
    wrongTarget.verdict.authority === "Provisional",
  );
  say();

  say("Beat 3 of 3: stop the approval service (crash before flush).");
  say(
    "  The approval source declares sequence 1 and its process is killed before that Event is delivered. The driver's request to the dead process fails, and the executor's effect is emitted anyway, with no approval reference. The open Watermark is on the Sources page.",
  );
  await pause("Press Enter to run beat 3");
  const { approval } = s.roles;
  const stopBeat = await runStopApprovalBeat(s, epoch, "13", {
    approvalDeclared: (pid) => {
      say(
        `  The approval service (pid ${String(pid)}) has declared sequence 1 and not flushed it.`,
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
  });
  printBeat(stopBeat);
  for (const mismatch of stopApprovalMismatches(stopBeat, "13")) {
    expect(mismatch, false);
  }
  expect("beat 3 is Provisional", stopBeat.verdict.authority === "Provisional");
  say();

  say("Re-reading the three Verdicts by id:");
  const beats: Array<[string, BeatResult]> = [
    ["valid", valid],
    ["wrong target", wrongTarget],
    ["stop approval", stopBeat],
  ];
  for (const [name, beat] of beats) {
    const again = await verdictById(s.base, beat.verdict.id);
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
  try {
    await run(parsed, failures);
  } catch (error) {
    say(`demo: ${error instanceof Error ? error.message : String(error)}`);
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
