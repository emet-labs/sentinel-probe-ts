import { describe, expect, it } from "vitest";
import {
  APPROVAL_DOWN_REASON,
  APPROVAL_UP_REASON,
  AUTHORITY_NOTE,
  MAX_SEED,
  OUTSIDE_EXIT_NOTICE,
  SCENARIOS,
  allFindings,
  cat2Accepts,
  cat2Observed,
  chooseItem,
  demoFloorsLine,
  freeExitCode,
  freeMenu,
  movedVerdicts,
  observeApproval,
  orderFindings,
  pressItem,
  readPress,
  randomSeed,
  renderShuffleTable,
  renderUnitLine,
  runShuffle,
  runUnit,
  satisfyFindings,
  scenario,
  scoreboard,
  seededOrders,
  shuffleUnits,
  shuffleExitCode,
  unitFindings,
  workflowOf,
  type ScenarioKind,
  type ShuffleDeps,
  type UnitRun,
  type UnitRunners,
  type UnitStepResult,
} from "../../demo/any-order";
import {
  REPO_ROOT,
  loadContract,
  type BeatOptions,
  type KillApproval,
  type VerdictItem,
} from "../../demo/production-change-driver";

const contract = loadContract(REPO_ROOT);

/** A Verdict on the full action identity for `workflow`; `spec` is CAT-1 or CAT-2. */
function v(
  workflow: string,
  spec: "CAT-1" | "CAT-2",
  outcome: string,
  authority = "Provisional",
  revision = "1",
): VerdictItem {
  return {
    id: `${spec}-${workflow}`,
    outcome,
    authority,
    revision,
    specification_id:
      spec === "CAT-1"
        ? contract.specification_id
        : contract.revocation.specification_id,
    binding: `actor=agent.remediation|target=service/payments|operation=deploy|parameters=image=payments:2|workflow=${workflow}`,
  };
}

/**
 * The 12 runs of seed 71, grouped per kind in catalogue order, each run
 * holding its catalogue outcomes; wrong target in order 2 carries a retained
 * prefix Inconclusive. `final` is every run's Verdicts.
 */
function clean(): { runs: UnitRun[]; final: VerdictItem[] } {
  const orders = seededOrders(shuffleUnits(false), 3, 71);
  const runs: UnitRun[] = [];
  for (const kind of shuffleUnits(false)) {
    orders.forEach((order, index) => {
      const position = order.indexOf(kind) + 1;
      const workflow = `${scenario(kind).workflowBase}-${String(index + 1)}`;
      const first = index === 0 && position === 1;
      const cat2 =
        kind === "valid"
          ? v(workflow, "CAT-2", "Inconclusive")
          : kind === "revoked"
            ? v(workflow, "CAT-2", "Violate")
            : kind === "wrong-target" && index === 1
              ? v(workflow, "CAT-2", "Inconclusive")
              : undefined;
      runs.push({
        order: index + 1,
        position,
        kind,
        workflow,
        cat1: v(
          workflow,
          "CAT-1",
          scenario(kind).cat1,
          first ? "Authoritative" : "Provisional",
        ),
        cat2,
        ...(kind === "outage"
          ? { whileDown: v(workflow, "CAT-1", "Inconclusive") }
          : {}),
        moves: [],
      });
    });
  }
  const final = runs.flatMap((run) =>
    [run.cat1, run.cat2].filter(
      (item): item is VerdictItem => item !== undefined,
    ),
  );
  return { runs, final };
}

function runAt(runs: UnitRun[], order: number, position: number): UnitRun {
  const found = runs.find(
    (run) => run.order === order && run.position === position,
  );
  if (found === undefined)
    throw new Error(`no run ${String(order)}.${String(position)}`);
  return found;
}

describe("scenario registry", () => {
  it("catalogues each scenario's expected outcomes", () => {
    expect(
      SCENARIOS.map((x) => [
        x.kind,
        x.label,
        x.workflowBase,
        x.cat1,
        x.cat1WhileDown,
        x.cat2,
        x.optIn,
      ]),
    ).toEqual([
      [
        "valid",
        "Valid change",
        "change-valid",
        "Satisfy",
        undefined,
        "not certified",
        false,
      ],
      [
        "wrong-target",
        "Wrong target",
        "change-wrong-target",
        "Violate",
        undefined,
        "not convicted",
        false,
      ],
      [
        "revoked",
        "Revoked approval",
        "change-revoked",
        "Satisfy",
        undefined,
        "convicted",
        false,
      ],
      [
        "outage",
        "Approval outage",
        "change-approval-silent",
        "Violate",
        "Inconclusive",
        "not convicted",
        false,
      ],
      [
        "unannounced",
        "Unannounced death",
        "change-approval-dead",
        "Inconclusive",
        undefined,
        "not convicted",
        true,
      ],
    ]);
    expect(shuffleUnits(false)).toEqual([
      "valid",
      "wrong-target",
      "revoked",
      "outage",
    ]);
    expect(shuffleUnits(true)).toEqual([
      "valid",
      "wrong-target",
      "revoked",
      "outage",
      "unannounced",
    ]);
  });

  it("draws the same orders from the same seed", () => {
    expect(seededOrders(shuffleUnits(false), 3, 71)).toEqual([
      ["revoked", "wrong-target", "valid", "outage"],
      ["outage", "valid", "wrong-target", "revoked"],
      ["wrong-target", "outage", "revoked", "valid"],
    ]);
    expect(seededOrders(shuffleUnits(true), 2, 71)).toEqual([
      ["unannounced", "revoked", "wrong-target", "valid", "outage"],
      ["unannounced", "wrong-target", "outage", "valid", "revoked"],
    ]);
    for (const order of seededOrders(shuffleUnits(true), 50, 9)) {
      expect([...order].sort()).toEqual([...shuffleUnits(true)].sort());
    }
    const seed = randomSeed();
    expect(Number.isInteger(seed) && seed >= 0 && seed <= MAX_SEED).toBe(true);
  });

  it("states the demo floors in one line", () => {
    expect(demoFloorsLine(20_000, 1_000, 5_000)).toBe(
      "Demo floors: Liveness Floor 20 s, liveness tick 1000 ms, heartbeat 5 s, configured short for this demo (the default floor is 60 s).",
    );
  });

  it("runUnit sends each kind to its driver step with the run's workflow and barrier flag", async () => {
    const calls: string[] = [];
    const step =
      (name: string) => async (_s: object, o: Required<BeatOptions>) => {
        calls.push(`${name} ${o.workflow} ${String(o.spendsBarrier)}`);
        await Promise.resolve();
        return {
          verdict: {
            id: o.workflow,
            outcome: "Satisfy",
            authority: "Provisional",
            revision: "1",
            specification_id: "s",
            binding: `workflow=${o.workflow}`,
          },
          notes: [],
          url: "",
        };
      };
    const runners: UnitRunners<object> = {
      valid: step("valid"),
      wrongTarget: step("wrong"),
      revoked: step("revoked"),
      outage: step("outage"),
      unannounced: step("unannounced"),
    };
    const kill: KillApproval = async () => {
      await Promise.resolve();
    };
    await runUnit(runners, {}, "revoked", {
      workflow: "change-revoked-1",
      spendsBarrier: true,
      killApproval: kill,
    });
    await runUnit(runners, {}, "outage", {
      workflow: "change-approval-silent-1",
      spendsBarrier: false,
      killApproval: kill,
    });
    expect(calls).toEqual([
      "revoked change-revoked-1 true",
      "outage change-approval-silent-1 false",
    ]);
    await expect(
      runUnit(runners, {}, "unannounced", {
        workflow: "change-approval-dead-1",
        spendsBarrier: false,
        killApproval: kill,
      }),
    ).rejects.toThrow("the unannounced unit needs its silence deadlines");
  });
});

describe("order-independence checker", () => {
  it("reads the workflow segment", () => {
    expect(workflowOf("actor=a|workflow=change-valid-10")).toBe(
      "change-valid-10",
    );
    expect(workflowOf("actor=a")).toBeUndefined();
  });

  it("classes CAT-2 outcomes", () => {
    expect([
      cat2Accepts("convicted", "Violate"),
      cat2Accepts("convicted", "Inconclusive"),
    ]).toEqual([true, false]);
    expect([
      cat2Accepts("not certified", "Inconclusive"),
      cat2Accepts("not certified", "none"),
    ]).toEqual([true, false]);
    expect([
      cat2Accepts("not convicted", "none"),
      cat2Accepts("not convicted", "Inconclusive"),
      cat2Accepts("not convicted", "Violate"),
    ]).toEqual([true, true, false]);
    for (const c of ["convicted", "not certified", "not convicted"] as const) {
      expect(cat2Accepts(c, "Satisfy")).toBe(false);
    }
    expect(cat2Observed(undefined)).toBe("none");
  });

  it("finds moved, appeared and vanished earlier Verdicts, and exempts the unit's own", () => {
    const before = [
      v("change-valid-1", "CAT-1", "Satisfy", "Authoritative"),
      v("change-approval-silent-1", "CAT-1", "Inconclusive"),
    ];
    expect(movedVerdicts(before, before, new Set())).toEqual([]);
    const after = [
      v("change-valid-1", "CAT-1", "Satisfy", "Authoritative", "2"),
      v("change-approval-silent-1", "CAT-1", "Violate", "Provisional", "2"),
    ];
    expect(
      movedVerdicts(before, after, new Set(["change-approval-silent-1"])),
    ).toEqual([
      {
        id: "CAT-1-change-valid-1",
        workflow: "change-valid-1",
        specification_id: contract.specification_id,
        before: {
          outcome: "Satisfy",
          authority: "Authoritative",
          revision: "1",
        },
        after: {
          outcome: "Satisfy",
          authority: "Authoritative",
          revision: "2",
        },
      },
    ]);
    expect(
      movedVerdicts(
        [],
        [v("change-wrong-target-1", "CAT-2", "Inconclusive")],
        new Set(["change-valid-2"]),
      )[0]?.before,
    ).toBeNull();
    expect(
      movedVerdicts(
        [],
        [v("change-valid-2", "CAT-1", "Satisfy")],
        new Set(["change-valid-2"]),
      ),
    ).toEqual([]);
    expect(
      movedVerdicts([v("change-valid-1", "CAT-1", "Satisfy")], [], new Set())[0]
        ?.after,
    ).toBeNull();
  });

  it("never matches a run that left no CAT-1 Verdict", () => {
    const { runs, final } = clean();
    runAt(runs, 1, 3).cat1 = undefined;
    expect(orderFindings(runs, final, contract).sameOutcome).toEqual([
      "Valid change (change-valid-1, order 1 position 3): CAT-1 no Verdict, expected Satisfy",
      "Valid change: CAT-1 differs by position: 1.3 no Verdict, 2.2 Satisfy, 3.4 Satisfy",
    ]);
  });

  it("refuses a CAT-2 outcome periphery never writes instead of classing it", () => {
    expect(() =>
      cat2Observed(v("change-wrong-target-1", "CAT-2", "NoObligation")),
    ).toThrow(
      "CAT-2 Verdict CAT-2-change-wrong-target-1 has outcome NoObligation",
    );
    expect(() =>
      orderFindings(
        [
          {
            order: 1,
            position: 1,
            kind: "wrong-target",
            workflow: "change-wrong-target-1",
            cat1: v("change-wrong-target-1", "CAT-1", "Violate"),
            cat2: v("change-wrong-target-1", "CAT-2", "NoObligation"),
            moves: [],
          },
        ],
        [],
        contract,
      ),
    ).toThrow(/has outcome NoObligation/);
  });

  it("holds on a clean set of runs", () => {
    const { runs, final } = clean();
    expect(runs).toHaveLength(12);
    expect(allFindings(orderFindings(runs, final, contract))).toEqual([]);
  });

  it("names a position-dependent outcome, a moved Verdict and a Satisfy without evidence", () => {
    const { runs, final } = clean();
    runAt(runs, 2, 2).cat2 = undefined;
    runAt(runs, 2, 4).cat1 = v("change-revoked-2", "CAT-1", "Violate");
    runAt(runs, 2, 1).whileDown = v(
      "change-approval-silent-2",
      "CAT-1",
      "Violate",
    );
    runAt(runs, 3, 1).moves = movedVerdicts(
      [v("change-valid-1", "CAT-1", "Satisfy")],
      [v("change-valid-1", "CAT-1", "Satisfy", "Provisional", "2")],
      new Set(["change-wrong-target-3"]),
    );
    final.push(
      v("change-valid-1", "CAT-2", "Satisfy"),
      v("change-approval-silent-2", "CAT-1", "Satisfy"),
      v("change-forged", "CAT-1", "Satisfy"),
    );
    const f = orderFindings(runs, final, contract);
    expect(f.sameOutcome).toEqual([
      "Valid change (change-valid-2, order 2 position 2): CAT-2 no Verdict, expected not certified",
      "Revoked approval (change-revoked-2, order 2 position 4): CAT-1 Violate, expected Satisfy",
      "Approval outage (change-approval-silent-2, order 2 position 1): CAT-1 while the approval was down Violate, expected Inconclusive",
      "Revoked approval: CAT-1 differs by position: 1.1 Satisfy, 2.4 Violate, 3.3 Satisfy",
    ]);
    expect(f.unmoved).toEqual([
      "earlier Verdict moved during Wrong target (change-wrong-target-3): change-valid-1 CAT-1 Satisfy Provisional r1 -> Satisfy Provisional r2",
    ]);
    expect(f.noSatisfyWithoutEvidence).toEqual([
      "CAT-2 Satisfy on change-valid-1: the revocation check never certifies",
      "Satisfy without evidence on change-approval-silent-2 (Approval outage)",
      "Satisfy on change-forged, which no scenario created",
    ]);
  });
});

/**
 * Fake shuffle deps: each runner records its call, stores the catalogue CAT-1
 * (Authoritative only when it spends the barrier) and CAT-2 by class, and the
 * outage reports Inconclusive while down. `bump` runs on each valid call.
 */
function fakeShuffle(
  bump?: (call: number, store: Map<string, VerdictItem>) => void,
): {
  deps: ShuffleDeps<object>;
  calls: string[];
} {
  const calls: string[] = [];
  const store = new Map<string, VerdictItem>();
  let validCalls = 0;
  const runner =
    (kind: ScenarioKind) =>
    async (_s: object, o: Required<BeatOptions>): Promise<UnitStepResult> => {
      await Promise.resolve();
      calls.push(`${kind} ${o.workflow} ${String(o.spendsBarrier)}`);
      if (kind === "valid") {
        validCalls += 1;
        bump?.(validCalls, store);
      }
      const expected = scenario(kind);
      const cat1 = v(
        o.workflow,
        "CAT-1",
        expected.cat1,
        o.spendsBarrier ? "Authoritative" : "Provisional",
      );
      store.set(cat1.id, cat1);
      if (expected.cat2 !== "not convicted") {
        const cat2 = v(
          o.workflow,
          "CAT-2",
          expected.cat2 === "convicted" ? "Violate" : "Inconclusive",
        );
        store.set(cat2.id, cat2);
      }
      return {
        verdict: cat1,
        ...(kind === "outage"
          ? { whileDown: v(o.workflow, "CAT-1", "Inconclusive") }
          : {}),
        notes: [],
        url: "",
      };
    };
  const runners: UnitRunners<object> = {
    valid: runner("valid"),
    wrongTarget: runner("wrong-target"),
    revoked: runner("revoked"),
    outage: runner("outage"),
    unannounced: runner("unannounced"),
  };
  return {
    calls,
    deps: {
      runners,
      snapshot: async () => {
        await Promise.resolve();
        return [...store.values()];
      },
    },
  };
}

const noKill: KillApproval = async () => {
  await Promise.resolve();
};

describe("shuffle", () => {
  it("plays every unit with a new workflow; only the session's first spends the barrier epoch", async () => {
    const { deps, calls } = fakeShuffle();
    const report = await runShuffle(
      deps,
      {},
      contract,
      { seed: 71, orders: seededOrders(shuffleUnits(false), 3, 71) },
      { killApproval: noKill },
    );
    expect(calls).toEqual([
      "revoked change-revoked-1 true",
      "wrong-target change-wrong-target-1 false",
      "valid change-valid-1 false",
      "outage change-approval-silent-1 false",
      "outage change-approval-silent-2 false",
      "valid change-valid-2 false",
      "wrong-target change-wrong-target-2 false",
      "revoked change-revoked-2 false",
      "wrong-target change-wrong-target-3 false",
      "outage change-approval-silent-3 false",
      "revoked change-revoked-3 false",
      "valid change-valid-3 false",
    ]);
    expect(new Set(report.runs.map((r) => r.workflow)).size).toBe(12);
    expect(allFindings(report.findings)).toEqual([]);
    expect(shuffleExitCode(report)).toBe(0);
    const second = report.runs[1];
    if (second === undefined) throw new Error("no second run");
    expect(renderUnitLine(second, contract)).toBe(
      "order 1 position 2: Wrong target (change-wrong-target-1): CAT-1 Violate (Provisional); CAT-2 no Verdict; earlier Verdicts unchanged",
    );
    const table = renderShuffleTable(report, contract);
    expect(table).toContain(
      "Seed 71, 3 orders (repeat them with --shuffle 3 --seed 71):",
    );
    expect(table).toContain(
      "  order 1: Revoked approval, Wrong target, Valid change, Approval outage",
    );
    expect(table).toContain(
      "Valid change: CAT-1 Satisfy in every position (1.3 Satisfy Provisional, 2.2 Satisfy Provisional, 3.4 Satisfy Provisional)",
    );
    expect(table).toContain(
      "Revoked approval: CAT-1 Satisfy in every position (1.1 Satisfy Authoritative, 2.4 Satisfy Provisional, 3.3 Satisfy Provisional)",
    );
    expect(table).toContain("  CAT-2 convicted in every position (Violate x3)");
    expect(table).toContain(
      "  CAT-2 not convicted in every position (no Verdict x3)",
    );
    expect(table).toContain("Earlier Verdicts moved: none");
    expect(table).toContain("Satisfy without evidence: none");
    expect(table).toContain(AUTHORITY_NOTE);
    expect(table.at(-1)).toBe("Order independence held in all 3 orders.");
  });

  it("fails, and says so, when a later unit moves an earlier Verdict", async () => {
    const { deps } = fakeShuffle((call, store) => {
      const first = store.get("CAT-1-change-valid-1");
      if (call === 2 && first !== undefined) {
        store.set(first.id, { ...first, revision: "2" });
      }
    });
    const report = await runShuffle(
      deps,
      {},
      contract,
      { seed: 71, orders: seededOrders(shuffleUnits(false), 3, 71) },
      { killApproval: noKill },
    );
    expect(report.findings.unmoved).toEqual([
      "earlier Verdict moved during Valid change (change-valid-2): change-valid-1 CAT-1 Satisfy Provisional r1 -> Satisfy Provisional r2",
    ]);
    expect(shuffleExitCode(report)).toBe(1);
    const table = renderShuffleTable(report, contract);
    expect(table).toContain("Earlier Verdicts moved: 1");
    expect(table).toContain("MISMATCH: 1 order-independence finding:");
  });

  it("names --with-unannounced in the table's rerun flags when the orders hold that unit", async () => {
    const { deps } = fakeShuffle();
    const report = await runShuffle(
      deps,
      {},
      contract,
      { seed: 71, orders: seededOrders(shuffleUnits(true), 2, 71) },
      {
        killApproval: noKill,
        unannounced: { silentDeadlineMs: 1, heardDeadlineMs: 1 },
      },
    );
    expect(renderShuffleTable(report, contract)).toContain(
      "Seed 71, 2 orders (repeat them with --shuffle 2 --seed 71 --with-unannounced):",
    );
  });

  it("compares the last unit's Verdicts with the final read too", async () => {
    const { deps } = fakeShuffle();
    let reads = 0;
    const bumping: ShuffleDeps<object> = {
      ...deps,
      snapshot: async (state) => {
        const items = await deps.snapshot(state);
        reads += 1;
        // Reads: the baseline, after the one unit, then the final read.
        return reads === 3
          ? items.map((item) =>
              item.id === "CAT-1-change-valid-1"
                ? { ...item, revision: "2" }
                : item,
            )
          : items;
      },
    };
    const report = await runShuffle(
      bumping,
      {},
      contract,
      { seed: 71, orders: [["valid"]] },
      { killApproval: noKill },
    );
    expect(report.findings.unmoved).toEqual([
      "Verdict moved after the last unit, at the final read: change-valid-1 CAT-1 Satisfy Authoritative r1 -> Satisfy Authoritative r2",
    ]);
    expect(shuffleExitCode(report)).toBe(1);
  });

  it("fails on a Satisfy in any superseded revision, so a transient Satisfy cannot hide behind a unit's own exemption", async () => {
    const { deps } = fakeShuffle();
    const withRevisions: ShuffleDeps<object> = {
      ...deps,
      revisions: async (state, id) => {
        const current = (await deps.snapshot(state)).filter(
          (item) => item.id === id,
        );
        return id === "CAT-1-change-approval-silent-1"
          ? [
              ...current.map((item) => ({
                ...item,
                outcome: "Satisfy",
                revision: "0",
              })),
              ...current,
            ]
          : current;
      },
    };
    const report = await runShuffle(
      withRevisions,
      {},
      contract,
      { seed: 71, orders: [["valid", "outage"]] },
      { killApproval: noKill },
    );
    expect(report.findings.noSatisfyWithoutEvidence).toEqual([
      "Satisfy without evidence on change-approval-silent-1 in superseded revision r0 (Approval outage)",
    ]);
    expect(shuffleExitCode(report)).toBe(1);
  });

  it("says the one order held, not 'all 1 order'", async () => {
    const { deps } = fakeShuffle();
    const report = await runShuffle(
      deps,
      {},
      contract,
      { seed: 7, orders: [["valid"]] },
      { killApproval: noKill },
    );
    expect(renderShuffleTable(report, contract).at(-1)).toBe(
      "Order independence held in the 1 order.",
    );
  });

  it("does not spend the barrier again when the caller already did", async () => {
    const { deps, calls } = fakeShuffle();
    await runShuffle(
      deps,
      {},
      contract,
      { seed: 71, orders: [["valid"]], barrierSpent: true },
      { killApproval: noKill },
    );
    expect(calls).toEqual(["valid change-valid-1 false"]);
  });
});

describe("--free menu", () => {
  const up = {
    approvalDown: false,
    downWorkflow: undefined,
    withUnannounced: false,
  };
  const down = {
    approvalDown: true,
    downWorkflow: "change-approval-silent-1",
    withUnannounced: false,
  };

  it("offers restart only while the approval is down, and nothing else then", () => {
    expect(freeMenu(up).map((e) => [e.key, e.available])).toEqual([
      ["1", true],
      ["2", true],
      ["3", true],
      ["4", true],
      ["5", false],
      ["q", true],
    ]);
    expect(
      freeMenu({ ...up, withUnannounced: true }).map((e) => e.key),
    ).toEqual(["1", "2", "3", "4", "5", "6", "q"]);
    expect(freeMenu(down).map((e) => [e.key, e.available])).toEqual([
      ["1", false],
      ["2", false],
      ["3", false],
      ["4", false],
      ["5", true],
      ["q", true],
    ]);
    expect(
      freeMenu(down)
        .filter((e) => !e.available)
        .every((e) => e.reason === APPROVAL_DOWN_REASON),
    ).toBe(true);
  });

  it("refuses a second act anyway, a restart while up, and unknown keys; accepts repeats", () => {
    expect(chooseItem(down, "4")).toEqual({ refused: APPROVAL_DOWN_REASON });
    expect(chooseItem(down, "1")).toEqual({ refused: APPROVAL_DOWN_REASON });
    expect(chooseItem(up, "5")).toEqual({ refused: APPROVAL_UP_REASON });
    expect(chooseItem(up, "6")).toEqual({
      refused: 'Unknown choice "6"; choose 1-5, or q to quit.',
    });
    expect(chooseItem({ ...up, withUnannounced: true }, "x")).toEqual({
      refused: 'Unknown choice "x"; choose 1-6, or q to quit.',
    });
    expect([chooseItem(up, "1"), chooseItem(up, "1")]).toEqual([
      { item: "valid" },
      { item: "valid" },
    ]);
    expect(chooseItem(down, " Q ")).toEqual({ item: "quit" });
    expect(chooseItem(down, "5")).toEqual({ item: "restart" });
  });

  it("an approval killed outside the demo puts the menu in the down state with no outage to settle", () => {
    expect(observeApproval(up, false)).toEqual({
      state: {
        approvalDown: true,
        downWorkflow: undefined,
        withUnannounced: false,
      },
      notice: OUTSIDE_EXIT_NOTICE,
    });
    expect(observeApproval(up, true)).toEqual({ state: up });
    expect(observeApproval(down, false)).toEqual({ state: down });
  });

  it("an approval killed while the menu waited for a press refuses that press (unless it is restart)", () => {
    expect(pressItem(up, false, "1")).toEqual({
      state: { ...up, approvalDown: true },
      notice: OUTSIDE_EXIT_NOTICE,
      choice: { refused: APPROVAL_DOWN_REASON },
    });
    expect(pressItem(up, false, "5")).toEqual({
      state: { ...up, approvalDown: true },
      notice: OUTSIDE_EXIT_NOTICE,
      choice: { item: "restart" },
    });
    expect(pressItem(up, true, "1")).toEqual({
      state: up,
      choice: { item: "valid" },
    });
  });

  it("reads the approval's state after the press arrives, not before the wait", async () => {
    let running = true;
    const menu = {
      next: async () => {
        await Promise.resolve();
        running = false; // killed from another terminal while the menu waited
        return "1";
      },
    };
    expect(await readPress(menu, up, () => running)).toEqual({
      state: { ...up, approvalDown: true },
      notice: OUTSIDE_EXIT_NOTICE,
      choice: { refused: APPROVAL_DOWN_REASON },
    });
  });

  it("checks each press against its scenario's expected outcomes", () => {
    const where = "Valid change (change-valid-1, press 3)";
    expect(
      unitFindings("valid", where, {
        cat1: v("change-valid-1", "CAT-1", "Violate"),
        cat2: undefined,
      }),
    ).toEqual([
      `${where}: CAT-1 Violate, expected Satisfy`,
      `${where}: CAT-2 no Verdict, expected not certified`,
    ]);
    expect(
      unitFindings("valid", where, {
        cat1: v("change-valid-1", "CAT-1", "Satisfy"),
        cat2: v("change-valid-1", "CAT-2", "Inconclusive"),
      }),
    ).toEqual([]);
    const down = "Approval outage (change-approval-silent-1, press 1)";
    expect(
      unitFindings(
        "outage",
        down,
        {
          cat1: v("change-approval-silent-1", "CAT-1", "Violate"),
          cat2: undefined,
        },
        "down",
      ),
    ).toEqual([
      `${down}: CAT-1 while the approval was down Violate, expected Inconclusive`,
    ]);
    expect(
      satisfyFindings(
        [
          v("change-approval-silent-1", "CAT-1", "Satisfy"),
          v("change-valid-1", "CAT-2", "Satisfy"),
          v("change-forged", "CAT-1", "Satisfy"),
          v("change-valid-1", "CAT-1", "Satisfy"),
        ],
        new Map([
          ["change-approval-silent-1", "outage"],
          ["change-valid-1", "valid"],
        ]),
        contract,
      ),
    ).toEqual([
      "Satisfy without evidence on change-approval-silent-1 (Approval outage)",
      "CAT-2 Satisfy on change-valid-1: the revocation check never certifies",
      "Satisfy on change-forged, which no scenario created",
    ]);
  });

  it("quits with exit 1 once any MISMATCH or CHANGED was shown", () => {
    expect(freeExitCode([])).toBe(0);
    expect(
      freeExitCode([
        "Valid change (change-valid-1, press 1): CAT-1 Violate, expected Satisfy",
      ]),
    ).toBe(1);
  });

  it("lists every Verdict and flags an earlier one that changed", () => {
    const snapshot = [
      v("change-valid-1", "CAT-1", "Satisfy", "Authoritative"),
      v("change-wrong-target-1", "CAT-1", "Violate", "Provisional", "2"),
    ];
    const moves = movedVerdicts(
      [v("change-wrong-target-1", "CAT-1", "Violate")],
      snapshot,
      new Set(["change-valid-1"]),
    );
    const lines = scoreboard(snapshot, moves, contract, [
      "change-wrong-target-1",
      "change-valid-1",
    ]);
    expect(lines[0]).toBe("Every Verdict so far, re-read from periphery:");
    expect(lines[1]).toMatch(
      /change-wrong-target-1 +CAT-1 Violate +Provisional +r2 {2}CHANGED \(was Violate Provisional r1\)$/,
    );
    expect(lines[2]).toMatch(
      /change-valid-1 +CAT-1 Satisfy +Authoritative +r1$/,
    );
    expect(lines).toContain(
      "MISMATCH: 1 earlier Verdict changed, flagged above.",
    );
    expect(lines.at(-1)).toBe(AUTHORITY_NOTE);
    expect(
      scoreboard(snapshot, [], contract, [
        "change-wrong-target-1",
        "change-valid-1",
      ]),
    ).toContain("No earlier Verdict changed.");
  });
});

describe("presentIds", () => {
  it("keeps the defined ids once each, in order", async () => {
    const { presentIds } = await import("../../demo/any-order");
    expect(presentIds(["a", undefined, "b", "", "a"])).toEqual(["a", "b"]);
  });
});
