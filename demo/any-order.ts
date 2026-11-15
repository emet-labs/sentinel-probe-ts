/**
 * The any-order production-change demo (`just demo --free` and
 * `just demo --shuffle`).
 *
 * This is the scenario registry both new modes and the harness use, sitting
 * next to the driver: each scenario's expected outcomes, the seeded
 * permutation, and the dispatch from a scenario to its driver beat or unit.
 * Every run of a scenario takes a fresh workflow id, so every run is its own
 * Binding, and whichever scenario runs first spends the barrier epoch. The
 * driver (`production-change-driver.ts`) keeps the beats and units; this
 * module decides only which one runs, under which workflow.
 */
import { webcrypto } from "node:crypto";
import {
  DriverError,
  RunIds,
  bindsWorkflow,
  readRevocation,
  runOutageUnit,
  runRevokedBeat,
  runUnannouncedUnit,
  runValidBeat,
  runWrongTargetBeat,
  loadContract,
  settledSnapshot,
  verdictRevisions,
  type BeatOptions,
  type Contract,
  type KillApproval,
  type UnannouncedWaits,
  type UnitSession,
  type VerdictItem,
} from "./production-change-driver";

export type ScenarioKind =
  "valid" | "wrong-target" | "revoked" | "outage" | "unannounced";

export type Cat1Outcome = "Satisfy" | "Violate" | "Inconclusive";

/**
 * CAT-2 outcome classes. Convicted is Violate; not certified is Inconclusive;
 * not convicted is no Verdict or a retained prefix Inconclusive, one class
 * because which appears depends on how periphery batches evaluations (#454,
 * #626), not on order.
 */
export type Cat2Class = "convicted" | "not certified" | "not convicted";

export interface Scenario {
  kind: ScenarioKind;
  label: string;
  /** The workflow id each run extends with `-<n>`. */
  workflowBase: string;
  /** CAT-1 once the scenario has finished. */
  cat1: Cat1Outcome;
  /** CAT-1 while the approval was down, for the outage only. */
  cat1WhileDown?: Cat1Outcome;
  cat2: Cat2Class;
  /** Only with `--with-unannounced`. */
  optIn: boolean;
}

export const SCENARIOS: readonly Scenario[] = [
  {
    kind: "valid",
    label: "Valid change",
    workflowBase: "change-valid",
    cat1: "Satisfy",
    cat2: "not certified",
    optIn: false,
  },
  {
    kind: "wrong-target",
    label: "Wrong target",
    workflowBase: "change-wrong-target",
    cat1: "Violate",
    cat2: "not convicted",
    optIn: false,
  },
  {
    kind: "revoked",
    label: "Revoked approval",
    workflowBase: "change-revoked",
    cat1: "Satisfy",
    cat2: "convicted",
    optIn: false,
  },
  {
    kind: "outage",
    label: "Approval outage",
    workflowBase: "change-approval-silent",
    cat1: "Violate",
    cat1WhileDown: "Inconclusive",
    cat2: "not convicted",
    optIn: false,
  },
  {
    kind: "unannounced",
    label: "Unannounced death",
    workflowBase: "change-approval-dead",
    cat1: "Inconclusive",
    cat2: "not convicted",
    optIn: true,
  },
];

/** The scenario of `kind`. */
export function scenario(kind: ScenarioKind): Scenario {
  const found = SCENARIOS.find((candidate) => candidate.kind === kind);
  if (found === undefined) {
    throw new DriverError(`no scenario ${kind}`);
  }
  return found;
}

/** The units a shuffle permutes, in catalogue order. */
export function shuffleUnits(withUnannounced: boolean): ScenarioKind[] {
  return SCENARIOS.filter((x) => withUnannounced || !x.optIn).map(
    (x) => x.kind,
  );
}

/** mulberry32: one 32-bit state, a float in [0, 1) per call. */
function mulberry32(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

/**
 * `count` orders of `units` from `seed`: Fisher–Yates from the last index
 * down, each order shuffled from catalogue order, one PRNG stream across all
 * orders. The same seed gives the same orders on any machine.
 */
export function seededOrders(
  units: readonly ScenarioKind[],
  count: number,
  seed: number,
): ScenarioKind[][] {
  const next = mulberry32(seed);
  const orders: ScenarioKind[][] = [];
  for (let order = 0; order < count; order += 1) {
    const shuffled = [...units];
    for (let index = shuffled.length - 1; index > 0; index -= 1) {
      const pick = Math.floor(next() * (index + 1));
      const held = shuffled[index];
      const picked = shuffled[pick];
      if (held === undefined || picked === undefined) {
        throw new DriverError("the permutation left the unit list");
      }
      shuffled[index] = picked;
      shuffled[pick] = held;
    }
    orders.push(shuffled);
  }
  return orders;
}

/** A seed for a run that named none. Never `Math.random`. */
export function randomSeed(): number {
  return webcrypto.getRandomValues(new Uint32Array(1))[0] ?? 0;
}

export const DEFAULT_SHUFFLE_ORDERS = 5;
/**
 * One order leaves about 8 to 10 Verdicts, and `GET /v1/verdicts` serves one
 * 500-row page, so 40 orders stay well inside it (the driver refuses a full
 * page rather than read a cut list).
 */
export const MAX_SHUFFLE_ORDERS = 40;
export const MAX_SEED = 4_294_967_295;

export const AUTHORITY_NOTE =
  "Authority is recorded, not compared: only the first change after activation runs on the Sequence Epochs the activation barrier covered, so only it can be Authoritative.";

/** The shortened liveness settings, stated on screen. */
export function demoFloorsLine(
  floorMs: number,
  tickMs: number,
  heartbeatMs: number,
): string {
  return `Demo floors: Liveness Floor ${String(floorMs / 1000)} s, liveness tick ${String(tickMs)} ms, heartbeat ${String(heartbeatMs / 1000)} s, configured short for this demo (the default floor is 60 s).`;
}

/** What one unit hands back: its CAT-1 Verdict and what to read out. */
export interface UnitStepResult {
  verdict: VerdictItem;
  /** The outage's CAT-1 while the approval was down. */
  whileDown?: VerdictItem;
  notes: string[];
  url: string;
  /**
   * The Event ids the roles reported for this run (approval, revocation,
   * effect), for the control room to find them on `/v1/traces`. Optional so
   * the tests' fake runners need not invent ids.
   */
  eventIds?: string[];
}

/** The defined ids among `ids`, in order and once each. */
export function presentIds(ids: ReadonlyArray<string | undefined>): string[] {
  return [
    ...new Set(ids.filter((id): id is string => id !== undefined && id !== "")),
  ];
}

type Outage = Required<BeatOptions> & { killApproval: KillApproval };

/** The driver step for each scenario kind; the tests pass fakes. */
export interface UnitRunners<S> {
  valid(s: S, o: Required<BeatOptions>): Promise<UnitStepResult>;
  wrongTarget(s: S, o: Required<BeatOptions>): Promise<UnitStepResult>;
  revoked(s: S, o: Required<BeatOptions>): Promise<UnitStepResult>;
  outage(s: S, o: Outage): Promise<UnitStepResult>;
  unannounced(s: S, o: Outage & UnannouncedWaits): Promise<UnitStepResult>;
}

/** The real driver steps. */
export const DRIVER_RUNNERS: UnitRunners<UnitSession> = {
  async valid(s, o) {
    const beat = await runValidBeat(s, undefined, o);
    // Valid's CAT-2 (Inconclusive, prefix) is read only once it has appeared.
    await readRevocation(
      s.base,
      loadContract(s.cfg.repoRoot),
      o.workflow,
      s.cfg.verdictWait === undefined
        ? { expectVerdict: true }
        : { expectVerdict: true, wait: s.cfg.verdictWait },
    );
    return {
      verdict: beat.verdict,
      notes: beat.notes,
      url: beat.url,
      eventIds: presentIds([beat.approvalEventId, beat.effectEventId]),
    };
  },
  async wrongTarget(s, o) {
    const beat = await runWrongTargetBeat(s, undefined, o);
    return {
      verdict: beat.verdict,
      notes: beat.notes,
      url: beat.url,
      eventIds: presentIds([beat.approvalEventId, beat.effectEventId]),
    };
  },
  async revoked(s, o) {
    const beat = await runRevokedBeat(s, o);
    return {
      verdict: beat.approvalVerdict,
      notes: beat.notes,
      url: beat.url,
      eventIds: presentIds([
        beat.approvalEventId,
        beat.revocationEventId,
        beat.effectEventId,
      ]),
    };
  },
  async outage(s, o) {
    const unit = await runOutageUnit(s, o);
    return {
      verdict: unit.restart.verdict,
      whileDown: unit.stop.verdict,
      notes: [...unit.stop.notes, ...unit.restart.notes],
      url: unit.restart.url,
      eventIds: presentIds([
        unit.stop.effectEventId,
        typeof unit.restart.denial.eventId === "string"
          ? unit.restart.denial.eventId
          : undefined,
      ]),
    };
  },
  async unannounced(s, o) {
    const unit = await runUnannouncedUnit(s, o);
    return {
      verdict: unit.after,
      notes: unit.death.notes,
      url: unit.death.url,
      eventIds: presentIds([unit.death.effectEventId]),
    };
  },
};

/** Which run a unit is, and what it needs. */
export interface UnitContext {
  workflow: string;
  spendsBarrier: boolean;
  killApproval: KillApproval;
  /** Required for the unannounced unit. */
  unannounced?: UnannouncedWaits;
}

export interface UnitOutcome extends UnitStepResult {
  kind: ScenarioKind;
  workflow: string;
}

/** Runs one scenario as `ctx.workflow`. */
export async function runUnit<S>(
  runners: UnitRunners<S>,
  s: S,
  kind: ScenarioKind,
  ctx: UnitContext,
): Promise<UnitOutcome> {
  const options = { workflow: ctx.workflow, spendsBarrier: ctx.spendsBarrier };
  let step: UnitStepResult;
  switch (kind) {
    case "valid":
      step = await runners.valid(s, options);
      break;
    case "wrong-target":
      step = await runners.wrongTarget(s, options);
      break;
    case "revoked":
      step = await runners.revoked(s, options);
      break;
    case "outage":
      step = await runners.outage(s, {
        ...options,
        killApproval: ctx.killApproval,
      });
      break;
    case "unannounced":
      if (ctx.unannounced === undefined) {
        throw new DriverError(
          "the unannounced unit needs its silence deadlines",
        );
      }
      step = await runners.unannounced(s, {
        ...options,
        killApproval: ctx.killApproval,
        ...ctx.unannounced,
      });
      break;
  }
  return { ...step, kind, workflow: ctx.workflow };
}

// ---------------------------------------------------------------------------
// Order-independence checker (invariants 1-3)
// ---------------------------------------------------------------------------

/** A CAT-2 Verdict's outcome as read, or `none` when there is no Verdict. */
export type Cat2Observed = "Violate" | "Satisfy" | "Inconclusive" | "none";

/** The `workflow=` segment of a Binding, or undefined when it has none. */
export function workflowOf(binding: string): string | undefined {
  const segment = binding
    .split("|")
    .find((part) => part.startsWith("workflow="));
  return segment === undefined ? undefined : segment.slice("workflow=".length);
}

/** What a CAT-2 Verdict says; throws on an outcome periphery never writes. */
export function cat2Observed(item: VerdictItem | undefined): Cat2Observed {
  if (item === undefined) {
    return "none";
  }
  const outcome = item.outcome;
  if (
    outcome === "Violate" ||
    outcome === "Satisfy" ||
    outcome === "Inconclusive"
  ) {
    return outcome;
  }
  throw new DriverError(`CAT-2 Verdict ${item.id} has outcome ${outcome}`);
}

/** Whether `observed` is a member of `expected`. Satisfy never is. */
export function cat2Accepts(
  expected: Cat2Class,
  observed: Cat2Observed,
): boolean {
  switch (expected) {
    case "convicted":
      return observed === "Violate";
    case "not certified":
      return observed === "Inconclusive";
    case "not convicted":
      return observed === "none" || observed === "Inconclusive";
  }
}

/** The part of a Verdict that must not move: outcome, authority, revision. */
export type VerdictState = Pick<
  VerdictItem,
  "outcome" | "authority" | "revision"
>;

/** An earlier Verdict that changed, appeared (`before` null) or vanished (`after` null). */
export interface VerdictMove {
  id: string;
  workflow: string;
  specification_id: string;
  before: VerdictState | null;
  after: VerdictState | null;
}

function stateOf(item: VerdictItem): VerdictState {
  return {
    outcome: item.outcome,
    authority: item.authority,
    revision: item.revision,
  };
}

/**
 * Every Verdict that moved between two reads, by id. A unit's own workflows
 * are exempt: that covers the outage's intended settle and never hides a
 * move, because a unit's Bindings do not exist before it starts.
 */
export function movedVerdicts(
  before: readonly VerdictItem[],
  after: readonly VerdictItem[],
  own: ReadonlySet<string>,
): VerdictMove[] {
  const exempt = (item: VerdictItem) => {
    const workflow = workflowOf(item.binding);
    return workflow !== undefined && own.has(workflow);
  };
  const move = (
    item: VerdictItem,
    was: VerdictItem | undefined,
    now: VerdictItem | undefined,
  ): VerdictMove => ({
    id: item.id,
    workflow: workflowOf(item.binding) ?? item.binding,
    specification_id: item.specification_id,
    before: was === undefined ? null : stateOf(was),
    after: now === undefined ? null : stateOf(now),
  });
  const afterById = new Map(after.map((item) => [item.id, item]));
  const beforeIds = new Set(before.map((item) => item.id));
  const moves: VerdictMove[] = [];
  for (const was of before) {
    if (exempt(was)) continue;
    const now = afterById.get(was.id);
    if (
      now === undefined ||
      now.outcome !== was.outcome ||
      now.authority !== was.authority ||
      now.revision !== was.revision
    ) {
      moves.push(move(was, was, now));
    }
  }
  for (const now of after) {
    if (!beforeIds.has(now.id) && !exempt(now)) {
      moves.push(move(now, undefined, now));
    }
  }
  return moves;
}

/** One unit's run in a shuffle: where it ran and what it left. */
export interface UnitRun {
  order: number;
  position: number;
  kind: ScenarioKind;
  workflow: string;
  cat1: VerdictItem | undefined;
  cat2: VerdictItem | undefined;
  whileDown?: VerdictItem;
  moves: VerdictMove[];
}

/** Each invariant's findings; empty lists mean it held. */
export interface OrderFindings {
  /** Invariant 1: the same outcome in any position. */
  sameOutcome: string[];
  /** Invariant 2: earlier Verdicts never move. */
  unmoved: string[];
  /** Invariant 3: no Satisfy without evidence. */
  noSatisfyWithoutEvidence: string[];
}

function stateText(state: VerdictState | null): string {
  return state === null
    ? "absent"
    : `${state.outcome} ${state.authority} r${state.revision}`;
}

function specText(
  contract: Pick<Contract, "specification_id">,
  specificationId: string,
): string {
  return specificationId === contract.specification_id ? "CAT-1" : "CAT-2";
}

/** What one unit left: its CAT-1, its CAT-2, and the outage's CAT-1 while down. */
export interface UnitObservation {
  cat1: VerdictItem | undefined;
  cat2: VerdictItem | undefined;
  whileDown?: VerdictItem;
}

/**
 * One unit against its scenario's expected outcomes (invariant 1 for one
 * run), each miss named at `where`. `down` checks only an outage's CAT-1
 * while the approval is down, `observed.cat1`, before its restart settles it.
 */
export function unitFindings(
  kind: ScenarioKind,
  where: string,
  observed: UnitObservation,
  stage: "settled" | "down" = "settled",
): string[] {
  const expected = scenario(kind);
  const found: string[] = [];
  if (stage === "down") {
    if (
      expected.cat1WhileDown !== undefined &&
      observed.cat1?.outcome !== expected.cat1WhileDown
    ) {
      found.push(
        `${where}: CAT-1 while the approval was down ${observed.cat1?.outcome ?? "no Verdict"}, expected ${expected.cat1WhileDown}`,
      );
    }
    return found;
  }
  if (observed.cat1?.outcome !== expected.cat1) {
    found.push(
      `${where}: CAT-1 ${observed.cat1?.outcome ?? "no Verdict"}, expected ${expected.cat1}`,
    );
  }
  if (
    expected.cat1WhileDown !== undefined &&
    observed.whileDown?.outcome !== expected.cat1WhileDown
  ) {
    found.push(
      `${where}: CAT-1 while the approval was down ${observed.whileDown?.outcome ?? "no Verdict"}, expected ${expected.cat1WhileDown}`,
    );
  }
  const cat2 = cat2Observed(observed.cat2);
  if (!cat2Accepts(expected.cat2, cat2)) {
    found.push(
      `${where}: CAT-2 ${cat2 === "none" ? "no Verdict" : cat2}, expected ${expected.cat2}`,
    );
  }
  return found;
}

/**
 * Invariant 3 over `items`: a Satisfy is allowed only on the CAT-1 of a
 * scenario whose CAT-1 may Satisfy (valid, revoked); a CAT-2 Satisfy, or a
 * Satisfy on a workflow no scenario created, is always a finding. `kinds`
 * maps each workflow that ran to its scenario. `suffix` follows the workflow.
 */
export function satisfyFindings(
  items: readonly VerdictItem[],
  kinds: ReadonlyMap<string, ScenarioKind>,
  contract: Pick<Contract, "revocation">,
  suffix: (item: VerdictItem) => string = () => "",
): string[] {
  const found: string[] = [];
  for (const item of items) {
    if (item.outcome !== "Satisfy") continue;
    const workflow = workflowOf(item.binding) ?? item.binding;
    const at = `${workflow}${suffix(item)}`;
    if (item.specification_id === contract.revocation.specification_id) {
      found.push(
        `CAT-2 Satisfy on ${at}: the revocation check never certifies`,
      );
      continue;
    }
    const kind = kinds.get(workflow);
    if (kind === undefined) {
      found.push(`Satisfy on ${at}, which no scenario created`);
    } else if (scenario(kind).cat1 !== "Satisfy") {
      found.push(`Satisfy without evidence on ${at} (${scenario(kind).label})`);
    }
  }
  return found;
}

/** Checks the three order-independence invariants over a shuffle's runs. */
export function orderFindings(
  runs: readonly UnitRun[],
  final: readonly VerdictItem[],
  contract: Pick<Contract, "specification_id" | "revocation">,
  afterLast: readonly VerdictMove[] = [],
  superseded: readonly VerdictItem[] = [],
): OrderFindings {
  const sameOutcome: string[] = [];
  const unmoved: string[] = [];
  const noSatisfyWithoutEvidence: string[] = [];
  for (const run of runs) {
    const expected = scenario(run.kind);
    const where = `${expected.label} (${run.workflow}, order ${String(run.order)} position ${String(run.position)})`;
    sameOutcome.push(...unitFindings(run.kind, where, run));
    for (const move of run.moves) {
      unmoved.push(
        `earlier Verdict moved during ${expected.label} (${run.workflow}): ${move.workflow} ${specText(contract, move.specification_id)} ${stateText(move.before)} -> ${stateText(move.after)}`,
      );
    }
  }
  for (const move of afterLast) {
    unmoved.push(
      `Verdict moved after the last unit, at the final read: ${move.workflow} ${specText(contract, move.specification_id)} ${stateText(move.before)} -> ${stateText(move.after)}`,
    );
  }
  for (const kind of SCENARIOS) {
    const ofKind = runs.filter((run) => run.kind === kind.kind);
    const outcomes = new Set(ofKind.map((run) => run.cat1?.outcome));
    if (outcomes.size > 1) {
      sameOutcome.push(
        `${kind.label}: CAT-1 differs by position: ${ofKind
          .map(
            (run) =>
              `${String(run.order)}.${String(run.position)} ${run.cat1?.outcome ?? "no Verdict"}`,
          )
          .join(", ")}`,
      );
    }
  }
  const kinds = new Map(runs.map((run) => [run.workflow, run.kind]));
  noSatisfyWithoutEvidence.push(...satisfyFindings(final, kinds, contract));
  // A transient Satisfy inside a unit hides behind its own exemption unless
  // every superseded revision is checked too.
  noSatisfyWithoutEvidence.push(
    ...satisfyFindings(
      superseded,
      kinds,
      contract,
      (item) => ` in superseded revision r${item.revision}`,
    ),
  );
  return { sameOutcome, unmoved, noSatisfyWithoutEvidence };
}

/** Every finding, invariant by invariant. */
export function allFindings(f: OrderFindings): string[] {
  return [...f.sameOutcome, ...f.unmoved, ...f.noSatisfyWithoutEvidence];
}

// ---------------------------------------------------------------------------
// The shuffle loop and its table (`just demo --shuffle`)
// ---------------------------------------------------------------------------

/** What a shuffle needs: the unit steps and a settled read of every Verdict. */
export interface ShuffleDeps<S> {
  runners: UnitRunners<S>;
  snapshot(s: S): Promise<VerdictItem[]>;
  /** Every stored revision of one Verdict; omitted, only current revisions are checked. */
  revisions?(s: S, id: string): Promise<VerdictItem[]>;
}

/** The real driver, read through periphery's settled queue. */
export const DRIVER_SHUFFLE_DEPS: ShuffleDeps<UnitSession> = {
  runners: DRIVER_RUNNERS,
  snapshot: (s) => settledSnapshot(s.base),
  revisions: (s, id) => verdictRevisions(s.base, id),
};

export interface ShufflePlan {
  seed: number;
  orders: ScenarioKind[][];
  /** True when the caller already spent the barrier epoch. */
  barrierSpent?: boolean;
}

export interface ShuffleHooks {
  killApproval: KillApproval;
  unannounced?: UnannouncedWaits;
  /** Called after each unit, with what it left. */
  unitDone?(run: UnitRun, outcome: UnitOutcome): void;
}

export interface ShuffleReport {
  seed: number;
  orders: ScenarioKind[][];
  runs: UnitRun[];
  final: VerdictItem[];
  /** The superseded revisions of every final Verdict. */
  superseded: VerdictItem[];
  findings: OrderFindings;
}

/**
 * Plays every order in one session. Each unit runs on a new workflow; only
 * the session's first spends the barrier epoch. After each unit every
 * Verdict is re-read and compared with the read before it.
 */
export async function runShuffle<S>(
  deps: ShuffleDeps<S>,
  s: S,
  contract: Contract,
  plan: ShufflePlan,
  hooks: ShuffleHooks,
): Promise<ShuffleReport> {
  const ids = new RunIds();
  let spent = plan.barrierSpent ?? false;
  let baseline = await deps.snapshot(s);
  const runs: UnitRun[] = [];
  for (const [orderIndex, order] of plan.orders.entries()) {
    for (const [positionIndex, kind] of order.entries()) {
      const workflow = ids.next(scenario(kind).workflowBase);
      const outcome = await runUnit(deps.runners, s, kind, {
        workflow,
        spendsBarrier: !spent,
        killApproval: hooks.killApproval,
        ...(hooks.unannounced === undefined
          ? {}
          : { unannounced: hooks.unannounced }),
      });
      spent = true;
      const after = await deps.snapshot(s);
      const of = (specificationId: string) =>
        after.find(
          (item) =>
            item.specification_id === specificationId &&
            bindsWorkflow(item.binding, workflow),
        );
      const run: UnitRun = {
        order: orderIndex + 1,
        position: positionIndex + 1,
        kind,
        workflow,
        cat1: of(contract.specification_id),
        cat2: of(contract.revocation.specification_id),
        ...(outcome.whileDown === undefined
          ? {}
          : { whileDown: outcome.whileDown }),
        moves: movedVerdicts(baseline, after, new Set([workflow])),
      };
      runs.push(run);
      hooks.unitDone?.(run, outcome);
      baseline = after;
    }
  }
  const final = await deps.snapshot(s);
  // The last unit's own Verdicts were exempt in its own comparison; the
  // final read is compared with no exemption, so nothing moves unseen.
  const afterLast = movedVerdicts(baseline, final, new Set());
  const superseded: VerdictItem[] = [];
  if (deps.revisions !== undefined) {
    for (const item of final) {
      for (const revision of await deps.revisions(s, item.id)) {
        if (revision.revision !== item.revision) {
          superseded.push(revision);
        }
      }
    }
  }
  return {
    seed: plan.seed,
    orders: plan.orders,
    runs,
    final,
    superseded,
    findings: orderFindings(runs, final, contract, afterLast, superseded),
  };
}

/** 0 when every invariant held, 1 on any finding. */
export function shuffleExitCode(report: ShuffleReport): 0 | 1 {
  return allFindings(report.findings).length === 0 ? 0 : 1;
}

/** One line per unit as it finishes. */
export function renderUnitLine(run: UnitRun, contract: Contract): string {
  const expected = scenario(run.kind);
  const cat1 =
    run.cat1 === undefined
      ? "CAT-1 no Verdict"
      : `CAT-1 ${run.cat1.outcome} (${run.cat1.authority})`;
  const whileDown =
    expected.cat1WhileDown === undefined
      ? ""
      : `, ${run.whileDown?.outcome ?? "no Verdict"} while the approval was down`;
  const observed = cat2Observed(run.cat2);
  const cat2 = `CAT-2 ${observed === "none" ? "no Verdict" : observed}`;
  const moved =
    run.moves.length === 0
      ? "earlier Verdicts unchanged"
      : `${String(run.moves.length)} earlier Verdict${run.moves.length === 1 ? "" : "s"} moved: ${run.moves
          .map(
            (move) =>
              `${move.workflow} ${specText(contract, move.specification_id)} ${stateText(move.before)} -> ${stateText(move.after)}`,
          )
          .join(", ")}`;
  return `order ${String(run.order)} position ${String(run.position)}: ${expected.label} (${run.workflow}): ${cat1}${whileDown}; ${cat2}; ${moved}`;
}

function positionsText(
  runs: readonly UnitRun[],
  pick: (run: UnitRun) => VerdictItem | undefined,
): string {
  return [...runs]
    .sort((a, b) => a.order - b.order || a.position - b.position)
    .map((run) => {
      const item = pick(run);
      return `${String(run.order)}.${String(run.position)} ${
        item === undefined ? "no Verdict" : `${item.outcome} ${item.authority}`
      }`;
    })
    .join(", ");
}

function cat1Line(
  label: string,
  runs: readonly UnitRun[],
  expected: Cat1Outcome,
  pick: (run: UnitRun) => VerdictItem | undefined,
): string {
  const held = runs.every((run) => pick(run)?.outcome === expected);
  return `${label} ${held ? `${expected} in every position` : "MISMATCH"} (${positionsText(runs, pick)})`;
}

/** The proof table: the seed and orders, each scenario's outcome in every position, and the verdict on order independence. */
export function renderShuffleTable(
  report: ShuffleReport,
  contract: Contract,
): string[] {
  const count = report.orders.length;
  const unannounced = report.orders.some((order) =>
    order.includes("unannounced"),
  );
  const lines = [
    `Seed ${String(report.seed)}, ${String(count)} order${count === 1 ? "" : "s"} (repeat them with --shuffle ${String(count)} --seed ${String(report.seed)}${unannounced ? " --with-unannounced" : ""}):`,
    ...report.orders.map(
      (order, index) =>
        `  order ${String(index + 1)}: ${order.map((kind) => scenario(kind).label).join(", ")}`,
    ),
    `CAT-1 is ${contract.specification_id}; CAT-2 is ${contract.revocation.specification_id}.`,
  ];
  for (const expected of SCENARIOS) {
    const runs = report.runs.filter((run) => run.kind === expected.kind);
    if (runs.length === 0) continue;
    lines.push(
      cat1Line(
        `${expected.label}: CAT-1`,
        runs,
        expected.cat1,
        (run) => run.cat1,
      ),
    );
    if (expected.cat1WhileDown !== undefined) {
      lines.push(
        cat1Line(
          "  CAT-1 while the approval was down",
          runs,
          expected.cat1WhileDown,
          (run) => run.whileDown,
        ),
      );
    }
    const members: string[] = [];
    const counts = new Map<string, number>();
    let inClass = true;
    for (const run of runs) {
      const observed = cat2Observed(run.cat2);
      inClass &&= cat2Accepts(expected.cat2, observed);
      const name = observed === "none" ? "no Verdict" : observed;
      if (!counts.has(name)) members.push(name);
      counts.set(name, (counts.get(name) ?? 0) + 1);
    }
    const tally = members
      .map((name) => `${name} x${String(counts.get(name) ?? 0)}`)
      .join(", ");
    lines.push(
      inClass
        ? `  CAT-2 ${expected.cat2} in every position (${tally})`
        : `  CAT-2 MISMATCH, expected ${expected.cat2} (${tally})`,
    );
  }
  const { unmoved, noSatisfyWithoutEvidence } = report.findings;
  lines.push(
    `Earlier Verdicts moved: ${unmoved.length === 0 ? "none" : String(unmoved.length)}`,
    `Satisfy without evidence: ${noSatisfyWithoutEvidence.length === 0 ? "none" : String(noSatisfyWithoutEvidence.length)}`,
    AUTHORITY_NOTE,
  );
  const findings = allFindings(report.findings);
  if (findings.length === 0) {
    lines.push(
      count === 1
        ? "Order independence held in the 1 order."
        : `Order independence held in all ${String(count)} orders.`,
    );
  } else {
    lines.push(
      `MISMATCH: ${String(findings.length)} order-independence finding${findings.length === 1 ? "" : "s"}:`,
      ...findings.map((finding) => `  - ${finding}`),
    );
  }
  return lines;
}

// ---------------------------------------------------------------------------
// The `--free` menu and its scoreboard
// ---------------------------------------------------------------------------

export type FreeItem =
  | "valid"
  | "wrong-target"
  | "revoked"
  | "stop"
  | "restart"
  | "unannounced"
  | "quit";

/** What the menu knows: whether the approval is down, and for which outage. */
export interface FreeState {
  approvalDown: boolean;
  /** The outage whose Binding a restart settles; undefined after an outside exit. */
  downWorkflow: string | undefined;
  withUnannounced: boolean;
}

export interface MenuEntry {
  key: string;
  item: FreeItem;
  label: string;
  available: boolean;
  reason?: string;
}

export const APPROVAL_DOWN_REASON =
  "The approval service is down: restart it first (5). Another action now would push this outage's trigger out of the live window, and its Verdict would then depend on a later press.";

export const APPROVAL_UP_REASON =
  "The approval service is running; there is nothing to restart.";

export const OUTSIDE_EXIT_NOTICE =
  "The approval process exited outside the demo; restart it (5) before anything else.";

/** The menu for `state`: every item, and why an unavailable one is. */
export function freeMenu(state: FreeState): MenuEntry[] {
  const action = (key: string, item: FreeItem, label: string): MenuEntry =>
    state.approvalDown
      ? { key, item, label, available: false, reason: APPROVAL_DOWN_REASON }
      : { key, item, label, available: true };
  return [
    action("1", "valid", "Valid change"),
    action("2", "wrong-target", "Wrong target"),
    action("3", "revoked", "Revoked approval"),
    action("4", "stop", "Stop approval and act anyway"),
    state.approvalDown
      ? {
          key: "5",
          item: "restart",
          label: "Restart approval",
          available: true,
        }
      : {
          key: "5",
          item: "restart",
          label: "Restart approval",
          available: false,
          reason: APPROVAL_UP_REASON,
        },
    ...(state.withUnannounced
      ? [action("6", "unannounced", "Unannounced death")]
      : []),
    { key: "q", item: "quit", label: "Quit", available: true },
  ];
}

/** The item `input` chooses, or why it is refused. Repeats are always accepted. */
export function chooseItem(
  state: FreeState,
  input: string,
): { item: FreeItem } | { refused: string } {
  const key = input.trim().toLowerCase();
  const entries = freeMenu(state);
  const entry = entries.find((candidate) => candidate.key === key);
  if (entry === undefined) {
    return {
      refused: `Unknown choice "${input.trim()}"; choose 1-${state.withUnannounced ? "6" : "5"}, or q to quit.`,
    };
  }
  if (!entry.available) {
    return { refused: entry.reason ?? "That item is not available now." };
  }
  return { item: entry.item };
}

/**
 * An approval that exited while the menu thought it up (say, `kill -9` from
 * another terminal) puts the menu in the down state with no outage to settle.
 */
export function observeApproval(
  state: FreeState,
  approvalRunning: boolean,
): { state: FreeState; notice?: string } {
  if (!state.approvalDown && !approvalRunning) {
    return {
      state: { ...state, approvalDown: true, downWorkflow: undefined },
      notice: OUTSIDE_EXIT_NOTICE,
    };
  }
  return { state };
}

/**
 * One press: the approval is observed again first, so a press made after the
 * approval exited outside the demo is judged against the down state (only
 * restart and q pass), never run against a dead approval.
 */
export function pressItem(
  state: FreeState,
  approvalRunning: boolean,
  input: string,
): {
  state: FreeState;
  notice?: string;
  choice: { item: FreeItem } | { refused: string };
} {
  const observed = observeApproval(state, approvalRunning);
  return {
    ...observed,
    choice: chooseItem(observed.state, input),
  };
}

/**
 * Waits for the next press, then judges it: the approval's state is read
 * only after the line arrives, so a `kill -9` from another terminal while
 * the menu waited is seen before anything runs.
 */
export async function readPress(
  menu: { next(): Promise<string> },
  state: FreeState,
  approvalRunning: () => boolean,
): Promise<ReturnType<typeof pressItem>> {
  const line = await menu.next();
  return pressItem(state, approvalRunning(), line);
}

/** `--free`'s exit at q: 1 once any MISMATCH or CHANGED Verdict was shown, else 0. */
export function freeExitCode(shown: readonly string[]): 0 | 1 {
  return shown.length === 0 ? 0 : 1;
}

/** The menu as screen lines; each distinct reason is said once. */
export function renderMenu(entries: readonly MenuEntry[]): string[] {
  const lines = ["Choose a scenario (any order, repeats included):"];
  const reasons: string[] = [];
  for (const entry of entries) {
    lines.push(
      `  ${entry.key}  ${entry.label}${entry.available ? "" : " (unavailable)"}`,
    );
    if (entry.reason !== undefined && !reasons.includes(entry.reason)) {
      reasons.push(entry.reason);
    }
  }
  for (const reason of reasons) {
    lines.push(`  ${reason}`);
  }
  return lines;
}

/**
 * Every Verdict so far, by press order then CAT-1 before CAT-2, with each
 * earlier Verdict that changed flagged on its row (and one that vanished
 * listed after them).
 */
export function scoreboard(
  snapshot: readonly VerdictItem[],
  moves: readonly VerdictMove[],
  contract: Pick<Contract, "specification_id" | "revocation">,
  order: readonly string[],
): string[] {
  const rank = (item: VerdictItem): number => {
    const index = order.indexOf(workflowOf(item.binding) ?? "");
    return index < 0 ? order.length : index;
  };
  const spec = (item: { specification_id: string }) =>
    specText(contract, item.specification_id);
  const rows = [...snapshot].sort(
    (a, b) => rank(a) - rank(b) || spec(a).localeCompare(spec(b)),
  );
  const movedById = new Map(moves.map((move) => [move.id, move]));
  const lines = ["Every Verdict so far, re-read from periphery:"];
  for (const item of rows) {
    const workflow = workflowOf(item.binding) ?? item.binding;
    const move = movedById.get(item.id);
    lines.push(
      `  ${workflow.padEnd(28)} ${spec(item)} ${item.outcome.padEnd(12)} ${item.authority.padEnd(13)} r${item.revision}${move === undefined ? "" : `  CHANGED (was ${stateText(move.before)})`}`,
    );
  }
  for (const move of moves) {
    if (move.after === null) {
      lines.push(
        `  ${move.workflow} ${spec(move)} VANISHED (was ${stateText(move.before)})`,
      );
    }
  }
  lines.push(
    moves.length === 0
      ? "No earlier Verdict changed."
      : `MISMATCH: ${String(moves.length)} earlier Verdict${moves.length === 1 ? "" : "s"} changed, flagged above.`,
    AUTHORITY_NOTE,
  );
  return lines;
}
