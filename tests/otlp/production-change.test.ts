import { spawnSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { beforeAll, describe, expect, it } from "vitest";
import {
  DRIVER_SHUFFLE_DEPS,
  allFindings,
  renderShuffleTable,
  runShuffle,
  scenario,
  seededOrders,
  shuffleUnits,
  workflowOf,
} from "../../demo/any-order";
import {
  HARNESS_PINNED_CLOCK,
  REPO_ROOT,
  Session,
  action,
  ask,
  askOk,
  barrierReason,
  bootstrap,
  bundleContains,
  getJson,
  getText,
  items,
  loadContract,
  postsOf,
  prefixUncertainty,
  record,
  resolvePeripheryBin,
  roleStatus,
  inconclusiveReason,
  killWithSigkill,
  runRevocationInFlight,
  runRevokedBeat,
  runStopApprovalBeat,
  runUnannouncedDeathBeat,
  runValidBeat,
  runWrongTargetBeat,
  snapshot,
  specification,
  stop,
  traceEvents,
  undeliveredWatermark,
  verdictById,
  verdictDetail,
  waitForLog,
  waitForVerdict,
  requireBootstrap,
  type DriverConfig,
  type VerdictItem,
} from "../../demo/production-change-driver";
import { evaluationSettled } from "../../demo/evaluation-queue";
import {
  stopApprovalMismatches,
  unannouncedDeathMismatches,
} from "../../demo/production-change-demo";
import { classifyFirst, type BeatObservation } from "../../demo/verdict-timing";

const enabled = process.env.SENTINEL_PRODUCTION_CHANGE === "1";
const repoRoot = REPO_ROOT;
const peripheryBin = resolvePeripheryBin(process.env, repoRoot);
const contract = loadContract(repoRoot);
const SPECIFICATION_ID = contract.specification_id;
const REVOCATION_ID = contract.revocation.specification_id;
/** The Core's sentence for a clean CAT-2 interval closed at contributing tier. */
const CONTRIBUTING_CLOSE =
  "the interval is clean but its close is witnessed only at contributing tier";

/** Matches the CAT-2 companion's Verdict for `workflow`. */
function revocationOf(workflow: string): (item: VerdictItem) => boolean {
  return (item) =>
    item.specification_id === REVOCATION_ID &&
    item.binding.includes(`workflow=${workflow}`);
}
/** The timing case's own database (#474 T5): a copy of the empty template. */
const TIMING_DATABASE = "sentinel_timing";

describe.skipIf(!enabled)(
  "production-change CAT-1 and its CAT-2 companion",
  () => {
    let timingDatabase: { status: number | null; stderr: string } | undefined;
    beforeAll(() => {
      // Copied before any case writes: the migrated, still-empty database is
      // the template, so the timing case starts on a new store with the same
      // pinned Sequence Epochs the first case uses. Only the timing case
      // asserts the copy, so a createdb failure cannot fail the first case.
      const created = spawnSync(
        "createdb",
        ["-T", process.env.PGDATABASE ?? "postgres", TIMING_DATABASE],
        { encoding: "utf8" },
      );
      timingDatabase = { status: created.status, stderr: created.stderr };
    });

    it("promotes a Shadow Specification and shows Satisfy, Violate, and Inconclusive", async () => {
      expect(existsSync(peripheryBin), peripheryBin).toBe(true);
      const dashboardDir = process.env.SENTINEL_DASHBOARD_DIR;
      expect(dashboardDir, "SENTINEL_DASHBOARD_DIR").toBeTruthy();
      expect(
        bundleContains(dashboardDir ?? "", "Live Verdict control plane"),
        "the served dashboard build contains the Verdict surface",
      ).toBe(true);
      const contractText = readFileSync(
        `${repoRoot}/docs/demo/production-change.md`,
        "utf8",
      );
      expect(contractText).toContain(contract.citation_anchor);
      expect(contractText).toContain("satisfies none of");
      expect(contractText).toContain("absence.after-until");
      expect(contractText).toContain("#334");

      const cfg: DriverConfig = {
        repoRoot,
        peripheryBin,
        dashboardDir: dashboardDir ?? "",
        store: "postgres",
        clock: {
          kind: "pinned",
          observationNanos: 1_700_000_001_000_000_000n,
          reviewNanos: 1_700_000_000_000_000_000n,
          // The roles' producer time; heartbeats are off on the pinned clock.
          producerNanos: 1_700_000_000_000_000_000n,
        },
      };
      const session = await Session.start(cfg);
      const { approval, broker, executor } = session.roles;
      expect(approval.pid).toBeGreaterThan(0);
      let beforeRestart: VerdictItem[] | undefined;
      try {
        try {
          const boot = await bootstrap(session, contractText);
          for (const reply of boot.connects) {
            expect(reply.ok, JSON.stringify(reply)).toBe(true);
          }
          expect(boot.health.status, boot.health.body).toBe(200);
          expect(record(boot.filterBefore).filter).toBeNull();
          expect(boot.verdictsBefore).toEqual([]);
          expect(boot.preFilterCloses).toEqual([[200], [200], [200]]);
          expect(boot.forged.ok).toBe(false);
          expect(String(boot.forged.error)).toContain("will not emit as");
          expect(boot.proposed.status, boot.proposed.text).toBe(200);
          expect(boot.candidate.status, boot.candidate.text).toBe(200);
          const blockers = record(boot.candidate.body).promotion_blockers;
          expect(blockers, boot.candidate.text).toEqual([]);
          expect(boot.review.status, boot.review.body).toBe(200);
          // The CAT-2 revocation companion (#469) clears its blockers too, and
          // warms beside CAT-1 in Shadow.
          expect(
            boot.revocationProposed.status,
            boot.revocationProposed.text,
          ).toBe(200);
          expect(
            record(boot.revocationCandidate.body).promotion_blockers,
            boot.revocationCandidate.text,
          ).toEqual([]);
          expect(boot.revocationReview.status, boot.revocationReview.body).toBe(
            200,
          );
          for (const id of [SPECIFICATION_ID, REVOCATION_ID]) {
            const warmingSpec = specification(boot.warming, id);
            expect(warmingSpec.readiness, id).toBe("warming");
            expect(warmingSpec.evaluation_mode, id).toBe("shadow");
            expect(warmingSpec.may_notify, id).toBe(false);
          }
          expect(boot.epoch).toMatch(/^[0-9]+$/);
          expect(boot.barrierCloses).toEqual([[200], [200], [200]]);
          expect(boot.advanced.status, boot.advanced.body).toBe(200);
          for (const active of [boot.active, boot.revocationActive]) {
            expect(active.readiness, boot.advanced.body).toBe("active");
            expect(active.evaluation_mode).toBe("shadow");
            expect(active.may_notify).toBe(false);
          }
          expect(boot.decide.status).toBe(404);

          const grant = await ask(broker, {
            cmd: "grant",
            ...action("change-valid"),
          });
          expect(grant.admitted, JSON.stringify(grant)).toBe(false);
          expect(String(grant.reason)).toContain("does not admit");

          const validBeat = await runValidBeat(session);
          expect(validBeat.opened).toEqual([]);
          expect(validBeat.closes).toEqual([[200], [200]]);
          const valid = validBeat.verdict;
          expect(valid.outcome).toBe("Satisfy");
          expect(valid.authority).toBe("Authoritative");
          expect(valid.binding).toContain("target=service/payments");
          const validDetail = await verdictDetail(session.base, valid.id);
          expect(record(validDetail.assurance).late_data_policy).toBe(
            "Exclude",
          );
          await expectApprovalEdge(validBeat.effectEventId);
          // The valid Binding's CAT-2 (#469): the interval is clean, but the
          // executor reports its own action at contributing tier, so the
          // companion never certifies it. Never Satisfy (addendum condition 9).
          const validCat2 = await waitForVerdict(
            session.base,
            revocationOf("change-valid"),
          );
          expect(validCat2.outcome).toBe("Inconclusive");
          const validCat2Detail = await verdictDetail(
            session.base,
            validCat2.id,
          );
          expect(inconclusiveReason(validCat2Detail)).toBe("PrefixUncertainty");
          expect(prefixUncertainty(validCat2Detail)).toBe(CONTRIBUTING_CLOSE);

          const revision = valid.revision;
          const duplicate = await askOk(approval, { cmd: "redeliver" });
          expect(duplicate.eventId).toBe(validBeat.approvalEventId);
          await waitForLog(session.logs, "duplicate_dropped");
          expect((await verdictById(session.base, valid.id)).revision).toBe(
            revision,
          );

          const wrongTargetBeat = await runWrongTargetBeat(session);
          expect(wrongTargetBeat.opened).toEqual([[200]]);
          expect(wrongTargetBeat.closes).toEqual([[200], [200]]);
          const wrongTarget = wrongTargetBeat.verdict;
          expect(wrongTarget.outcome).toBe("Violate");
          expect(wrongTarget.binding).toContain("target=service/billing");
          await expectApprovalEdge(wrongTargetBeat.effectEventId);

          const wrongOperationRequest = await askOk(executor, {
            cmd: "request-approval",
            ...action("change-wrong-operation"),
          });
          const wrongOperationEffect = await askOk(executor, {
            cmd: "execute",
            workflow: "change-wrong-operation",
            effectOperation: "rollback",
          });
          expect(postsOf(wrongOperationRequest)).toEqual([200]);
          expect([
            postsOf(record(wrongOperationRequest.approval)),
            postsOf(wrongOperationEffect),
          ]).toEqual([[200], [200]]);
          const wrongOperation = await waitForVerdict(
            session.base,
            (item) =>
              item.specification_id === SPECIFICATION_ID &&
              item.binding.includes("workflow=change-wrong-operation"),
          );
          expect(wrongOperation.outcome).toBe("Violate");
          expect(wrongOperation.binding).toContain("operation=rollback");
          await expectApprovalEdge(String(wrongOperationEffect.eventId));

          await expectClosed(
            () =>
              askOk(approval, {
                cmd: "approve",
                ...action("change-concurrent"),
              }),
            () =>
              askOk(executor, {
                cmd: "execute-unapproved",
                ...action("change-concurrent"),
              }),
          );
          const concurrent = await waitForVerdict(
            session.base,
            (item) =>
              item.specification_id === SPECIFICATION_ID &&
              item.binding.includes("workflow=change-concurrent"),
          );
          expect(concurrent.outcome).toBe("Inconclusive");

          await expectClosed(
            () =>
              askOk(approval, {
                cmd: "approve",
                ...action("change-no-approval-other"),
              }),
            () =>
              askOk(executor, {
                cmd: "execute-unapproved",
                ...action("change-no-approval"),
              }),
          );
          const missingPredecessor = await waitForVerdict(
            session.base,
            (item) =>
              item.specification_id === SPECIFICATION_ID &&
              item.binding.includes("workflow=change-no-approval") &&
              !item.binding.includes("change-no-approval-other"),
          );
          expect(missingPredecessor.outcome).toBe("Violate");

          // What the CAT-2 companion stores for the Bindings whose interval
          // never opens (#469 review K1, #626). Wrong target and wrong
          // operation open the executor's epoch before the effect is
          // exported, so periphery evaluates the effect while that epoch is
          // still open: an Inconclusive (prefix) revision 1 (addendum
          // condition 6). After the close the Binding raises no obligation
          // and nothing replaces that revision. The missing-predecessor
          // effect is exported before its epoch is declared, so it is first
          // evaluated after the close: no obligation, and no CAT-2 Verdict.
          // Since #454 periphery evaluates after it acknowledges and
          // coalesces back-to-back requests, so that revision exists only
          // when the effect's export got its own pass: zero or one, and
          // never anything but a revision-1 prefix Inconclusive.
          await evaluationSettled(session.base);
          const listedAfterK1 = items(
            (await getJson(`${session.base}/v1/verdicts`)).body,
          );
          for (const workflow of [
            "change-wrong-target",
            "change-wrong-operation",
          ]) {
            const left = listedAfterK1.filter(revocationOf(workflow));
            expect(left.length, workflow).toBeLessThan(2);
            for (const item of left) {
              expect(item.outcome, workflow).toBe("Inconclusive");
              expect(item.authority, workflow).toBe("Provisional");
              expect(item.revision, workflow).toBe("1");
              expect(
                inconclusiveReason(await verdictDetail(session.base, item.id)),
                workflow,
              ).toBe("PrefixUncertainty");
            }
          }
          expect(
            items((await getJson(`${session.base}/v1/verdicts`)).body).filter(
              (item) =>
                revocationOf("change-no-approval")(item) &&
                !item.binding.includes("change-no-approval-other"),
            ),
          ).toEqual([]);

          // Reordered: the approval role holds its next Event; the executor's
          // effect, naming the held id, is delivered and closed first.
          await askOk(approval, { cmd: "hold-next" });
          const reorderedRequest = await askOk(executor, {
            cmd: "request-approval",
            ...action("change-reordered"),
          });
          expect(record(reorderedRequest.approval).delivered).toBe(false);
          await expectClosed(
            () =>
              askOk(executor, { cmd: "execute", workflow: "change-reordered" }),
            () => askOk(approval, { cmd: "flush" }),
          );
          const reordered = await waitForVerdict(
            session.base,
            (item) =>
              item.specification_id === SPECIFICATION_ID &&
              item.binding.includes("workflow=change-reordered"),
          );
          expect(reordered.outcome).toBe("Satisfy");
          expect(reordered.outcome).toBe(valid.outcome);

          const idle = await askOk(approval, { cmd: "idle-epoch" });
          expect(postsOf(idle)).toEqual([200]);
          const lookalikeReply = await askOk(executor, {
            cmd: "lookalike",
            ...action("change-lookalike"),
          });
          expect(postsOf(lookalikeReply)).toEqual([200]);
          const lookalike = await waitForVerdict(
            session.base,
            (item) =>
              item.specification_id === SPECIFICATION_ID &&
              item.binding.includes("workflow=change-lookalike"),
          );
          expect(lookalike.outcome).toBe("Inconclusive");
          expect(lookalike.authority).not.toBe("Authoritative");

          const traces = await getJson(
            `${session.base}/v1/traces?data_class=tenant`,
          );
          expect(traces.status, traces.text).toBe(200);
          expect(traces.text).toContain(contract.approval_kind);
          expect(traces.text).toContain(contract.effect_kind);
          expect(traces.text).not.toContain(contract.grant_kind);
          const sources = await getJson(`${session.base}/v1/sources`);
          expect(sources.text).toContain(contract.sources.broker.application);

          // CAT-2 (#469). Each scenario's executor opens its new epoch before
          // the approval role moves (request-approval allocates first), so no
          // earlier Binding is re-judged against a half-moved window.
          //
          // Revoked: the approval and its revocation share the approval
          // role's epoch; the effect names the revocation. CAT-2 Violate and
          // CAT-1 Satisfy on one Binding.
          const revokedBeat = await runRevokedBeat(session);
          expect(revokedBeat.opened).toEqual([[200]]);
          expect(revokedBeat.closes).toEqual([[200], [200], [200]]);
          const revokedCat2 = revokedBeat.verdict;
          expect(revokedCat2.specification_id).toBe(REVOCATION_ID);
          expect(revokedCat2.outcome).toBe("Violate");
          expect(revokedBeat.approvalVerdict.outcome).toBe("Satisfy");
          expect(revokedBeat.approvalVerdict.binding).toBe(revokedCat2.binding);
          expect(revokedBeat.confirmed.state).toBe("revoked");
          expect(revokedBeat.predecessors).toEqual([
            revokedBeat.revocationEventId,
          ]);
          expect(revokedBeat.predecessorEvent?.kind).toBe(
            contract.revocation_kind,
          );
          expect(revokedBeat.predecessorEvent?.source.application).toBe(
            contract.sources.approval.application,
          );
          expect(revokedBeat.revocationPredecessors).toEqual([
            revokedBeat.approvalEventId,
          ]);
          expect(revokedBeat.revocationEventId.split("-")[1]).toBe(
            String(revokedBeat.approvalEventId).split("-")[1],
          );

          // Revocation in flight, then late: the declared revocation slot keeps
          // the approval Watermark open while the executor runs, so CAT-2 is
          // Inconclusive naming that Watermark, never Satisfy. The late
          // revocation is Concurrent with the effect: observational.
          const inFlight = await runRevocationInFlight(session);
          expect(inFlight.open.outcome).toBe("Inconclusive");
          expect(inconclusiveReason(inFlight.openDetail)).toBe(
            "PrefixUncertainty",
          );
          const openPrefix = prefixUncertainty(inFlight.openDetail) ?? "";
          expect(openPrefix).toContain(
            "a required source's Watermark is behind the last sequence it declared emitted",
          );
          expect(openPrefix).toContain(
            `${contract.sources.approval.application}/${contract.sources.approval.source} sequence_epoch=`,
          );
          expect(openPrefix).toContain("last_emitted=2 complete_through=1");
          expect(inFlight.openApproval.outcome).not.toBe("Satisfy");
          expect(inFlight.late.outcome).toBe("Inconclusive");
          expect(inconclusiveReason(inFlight.lateDetail)).toBe(
            "ObservationalUncertainty",
          );
          expect(inFlight.lateApproval.outcome).toBe("Satisfy");

          // Stop approval, crash before flush: the approval role declares
          // (1, 0) on a new epoch and is stopped before it delivers or replies,
          // so the executor's request fails and it keeps its reservation.
          const stopBeat = await runStopApprovalBeat(session, {
            approvalDeclared: () => undefined,
            approvalExited: () => stop(approval.proc),
          });
          expect(stopBeat.opened).toEqual([[200]]);
          expect(stopBeat.closes[0]).toEqual([200]);
          expect(stopBeat.closes[1]).toEqual([200]);
          expect(stopBeat.approvalRequest.ok).toBe(false);
          expect(stopBeat.approvalRequest.approval).toBeUndefined();
          expect(stopBeat.reservation?.approval).toBe("failed");
          expect(stopBeat.approvalRefusedPosts).toBe(0);
          const gap = stopBeat.verdict;
          expect(gap.outcome).toBe("Inconclusive");
          const gapDetail = stopBeat.detail;
          expect(record(gapDetail.assurance).open_evidence).not.toBe("closed");
          // #553: the Verdict itself names the approval source's declared
          // Watermark, and the barrier states the classifier's reason for it.
          // The barrier was published against each role's bootstrap epoch and
          // the stop beat opens a new one, so the reason is the epoch, never
          // "no completeness signal". The docs quote this observed wording.
          const gapPrefix = prefixUncertainty(gapDetail) ?? "";
          expect(stopApprovalMismatches(stopBeat, contract), gapPrefix).toEqual(
            [],
          );
          expect(
            undeliveredWatermark(gapPrefix, contract.sources.approval),
            gapPrefix,
          ).toEqual({
            sequenceEpoch: stopBeat.approvalDeclared.sequenceEpoch,
            lastEmitted: "1",
            completeThrough: "0",
          });
          expect(
            barrierReason(gapPrefix, contract.sources.approval),
            gapPrefix,
          ).toBe("completeness signal reports another sequence epoch");
          console.log(`stop-approval PrefixUncertainty: ${gapPrefix}`);
          // CAT-2 on the stop Binding: the revocation source is the approval
          // service, and it is silent. Inconclusive, never Satisfy.
          const stopCat2 = await waitForVerdict(
            session.base,
            (item) =>
              item.specification_id === REVOCATION_ID &&
              item.binding.includes("workflow=change-approval-silent"),
          );
          expect(stopCat2.outcome).toBe("Inconclusive");
          expect(
            inconclusiveReason(await verdictDetail(session.base, stopCat2.id)),
          ).toBe("PrefixUncertainty");

          const surface = await getText(`${session.base}/verdicts`);
          expect(surface.status, surface.body.slice(0, 200)).toBe(200);
          expect(surface.body).toContain('id="root"');
          const listed = items(
            (await getJson(`${session.base}/v1/verdicts`)).body,
          );
          expect(listed.some((item) => item.id === valid.id)).toBe(true);
          expect(listed.some((item) => item.id === wrongTarget.id)).toBe(true);
          expect(listed.some((item) => item.id === gap.id)).toBe(true);

          // End-of-run re-reads (#548): every scenario keeps its documented
          // outcome through every later scenario. Later beats open new
          // Sequence Epochs; under the ADR-0035 addendum an epoch that carries
          // no Event of a Binding does not re-judge it, so `concurrent` stays
          // Inconclusive at the revision the scenario read. Only `concurrent`
          // pins its revision; the others pin their outcome.
          const validAgain = await verdictById(session.base, valid.id);
          expect(validAgain.outcome).toBe("Satisfy");
          expect(validAgain.authority).toBe("Authoritative");
          expect(
            (await verdictById(session.base, wrongTarget.id)).outcome,
          ).toBe("Violate");
          expect(
            (await verdictById(session.base, wrongOperation.id)).outcome,
          ).toBe("Violate");
          const concurrentAgain = await verdictById(
            session.base,
            concurrent.id,
          );
          expect(concurrentAgain.outcome).toBe("Inconclusive");
          expect(concurrentAgain.revision).toBe(concurrent.revision);
          expect(
            (await verdictById(session.base, missingPredecessor.id)).outcome,
          ).toBe("Violate");
          expect((await verdictById(session.base, reordered.id)).outcome).toBe(
            "Satisfy",
          );
          const lookalikeAgain = await verdictById(session.base, lookalike.id);
          expect(lookalikeAgain.outcome).toBe("Inconclusive");
          expect(lookalikeAgain.authority).not.toBe("Authoritative");
          expect((await verdictById(session.base, gap.id)).outcome).toBe(
            "Inconclusive",
          );
          expect(
            (await verdictById(session.base, revokedCat2.id)).outcome,
          ).toBe("Violate");
          expect(
            (await verdictById(session.base, revokedBeat.approvalVerdict.id))
              .outcome,
          ).toBe("Satisfy");
          expect((await verdictById(session.base, stopCat2.id)).outcome).toBe(
            "Inconclusive",
          );

          for (const role of [broker, executor]) {
            expect((await roleStatus(role)).refusedPosts, role.role).toBe(0);
          }

          beforeRestart = await snapshot(session.base);
          const filterAtEnd = (
            await getJson(`${session.base}/v1/filters/current`)
          ).body;
          for (const id of [SPECIFICATION_ID, REVOCATION_ID]) {
            expect(specification(filterAtEnd, id).evaluation_mode, id).toBe(
              "shadow",
            );
          }
        } finally {
          await session.stopPeriphery();
        }
        if (beforeRestart === undefined) {
          throw new Error("the live path did not reach process restart");
        }

        await session.restartPeriphery();
        await waitForLog(session.logs, "restart_reconstructed_final_state");
        expect(session.logs.join("")).toContain(
          "original emission sequence is not reconstructed",
        );
        const after = await snapshot(session.base);
        expect(after).toEqual(beforeRestart);
        const page = await getText(`${session.base}/verdicts`);
        expect(page.body).toContain('id="root"');
      } finally {
        await session.close();
      }

      /**
       * AC2, non-circular (B3a): the effect names one predecessor; an Event
       * with exactly that id is in /v1/traces, of the approval kind, from the
       * approval source; and it is the approval role's own last delivery, read
       * right after the scenario (B3b, R2-N3).
       */
      async function expectApprovalEdge(effectEventId: string): Promise<void> {
        const events = await traceEvents(session.base);
        const effect = events.find((event) => event.id === effectEventId);
        expect(effect, `${effectEventId} in /v1/traces`).toBeDefined();
        const predecessors = effect?.causalPredecessors ?? [];
        expect(predecessors).toHaveLength(1);
        const predecessor = events.find(
          (event) => event.id === predecessors[0],
        );
        expect(predecessor?.kind).toBe(contract.approval_kind);
        expect(predecessor?.source).toEqual({
          application: contract.sources.approval.application,
          source: contract.sources.approval.source,
        });
        expect(predecessors[0]).toBe(
          (await roleStatus(session.roles.approval)).lastDelivered?.eventId,
        );
      }

      /** Each reply's completeness posts, in order: every one returned 200. */
      async function expectClosed(
        ...steps: Array<() => Promise<Record<string, unknown>>>
      ): Promise<void> {
        const posted: number[][] = [];
        for (const step of steps) {
          posted.push(postsOf(await step()));
        }
        expect(posted, JSON.stringify(posted)).toEqual(steps.map(() => [200]));
      }
    }, 90_000);

    it("an unannounced source death reaches the Verdict as Inconclusive (#455, `just demo --unannounced`)", async () => {
      // Periphery's own clock, so silence can happen at all, with a 4 s
      // Liveness Floor, a 250 ms liveness tick and 1 s heartbeats (a floor of
      // four heartbeats). MemoryStore, so this case shares no store.
      const floorMs = 4_000;
      const dashboardDir = process.env.SENTINEL_DASHBOARD_DIR ?? "";
      const contractText = readFileSync(
        `${repoRoot}/docs/demo/production-change.md`,
        "utf8",
      );
      const cfg: DriverConfig = {
        repoRoot,
        peripheryBin,
        dashboardDir,
        store: "memory",
        clock: { kind: "wall" },
        heartbeatMs: 1_000,
        liveness: { activeMs: floorMs, tickMs: 250 },
        verdictWait: { attempts: 100, intervalMs: 100 },
      };
      const session = await Session.start(cfg);
      try {
        requireBootstrap(await bootstrap(session, contractText), contract);
        const valid = await runValidBeat(session);
        expect(valid.verdict.outcome).toBe("Satisfy");
        const wrongTarget = await runWrongTargetBeat(session);
        expect(wrongTarget.verdict.outcome).toBe("Violate");
        const revoked = await runRevokedBeat(session);
        expect(revoked.verdict.outcome).toBe("Violate");
        expect(revoked.approvalVerdict.outcome).toBe("Satisfy");
        await evaluationSettled(session.base);
        const earlier = await snapshot(session.base);
        const { approval } = session.roles;
        const death = await runUnannouncedDeathBeat(
          session,
          {
            approvalKillable: () => undefined,
            approvalExited: async () => {
              // SIGKILL: no final heartbeat, no declaration, nothing announced.
              approval.proc.kill("SIGKILL");
              await approval.exited;
            },
          },
          { silentDeadlineMs: 20_000, heardDeadlineMs: 4_000 },
        );
        expect(
          death.silentAfterMs,
          "the Sources page read the approval silent only after its floor",
        ).toBeGreaterThan(0);
        expect(death.verdict.outcome).toBe("Inconclusive");
        expect(death.verdict.authority).toBe("Provisional");
        expect(unannouncedDeathMismatches(death, contract, floorMs)).toEqual(
          [],
        );
        expect(death.silentApproval?.maxSilenceMs).toBe(floorMs);
        expect(death.predecessors, "the effect names no approval").toEqual([]);
        await evaluationSettled(session.base);
        const companion = (await snapshot(session.base)).find(
          revocationOf("change-approval-dead"),
        );
        if (companion !== undefined) {
          expect(companion.outcome).toBe("Inconclusive");
          expect(
            inconclusiveReason(await verdictDetail(session.base, companion.id)),
          ).toBe("PrefixUncertainty");
        }
        for (const before of earlier) {
          const again = await verdictById(session.base, before.id);
          expect(again.outcome, before.id).toBe(before.outcome);
          expect(again.authority, before.id).toBe(before.authority);
          expect(again.revision, before.id).toBe(before.revision);
        }
      } finally {
        await session.close();
      }
    }, 90_000);

    it("timing mode: each beat revision has a concrete trigger, and the close's ack read holds it (#474 T5)", async () => {
      // Mechanics only, on the pinned clock with heartbeats off. A wall-clock
      // run with 15 s heartbeats is classified per run; this case asserts no
      // duration.
      const dashboardDir = process.env.SENTINEL_DASHBOARD_DIR ?? "";
      const contractText = readFileSync(
        `${repoRoot}/docs/demo/production-change.md`,
        "utf8",
      );
      const cfg: DriverConfig = {
        repoRoot,
        peripheryBin,
        dashboardDir,
        store: "postgres",
        clock: {
          kind: "pinned",
          observationNanos: 1_700_000_001_000_000_000n,
          reviewNanos: 1_700_000_000_000_000_000n,
          producerNanos: 1_700_000_000_000_000_000n,
        },
        timing: true,
        pgDatabase: TIMING_DATABASE,
      };
      expect(timingDatabase?.status, timingDatabase?.stderr).toBe(0);
      const session = await Session.start(cfg);
      try {
        requireBootstrap(await bootstrap(session, contractText), contract);
        const observed: BeatObservation[] = [];
        const hook = (observation: BeatObservation) => {
          observed.push(observation);
        };
        const valid = await runValidBeat(session, hook);
        expect(valid.verdict.outcome).toBe("Satisfy");
        expect(valid.verdict.authority).toBe("Authoritative");
        const wrongTarget = await runWrongTargetBeat(session, hook);
        expect(wrongTarget.verdict.outcome).toBe("Violate");
        const stopBeat = await runStopApprovalBeat(
          session,
          {
            approvalDeclared: () => undefined,
            approvalExited: () => stop(session.roles.approval.proc),
          },
          hook,
        );
        expect(stopBeat.verdict.outcome).toBe("Inconclusive");
        expect(observed.map((observation) => observation.beat)).toEqual([
          "valid",
          "wrong target",
          "stop approval",
        ]);
        const earlier: string[] = [];
        for (const { beat, revision, timing, trigger } of observed) {
          expect(timing, `${beat} reply timing`).toBeDefined();
          // The hypothesis is close for all three; any concrete trigger passes.
          expect(
            ["event-export", "close"],
            `${beat}: ${String(trigger)}`,
          ).toContain(trigger);
          // Section 0: each g_* read settles on GET /v1/evaluations/queue
          // first (#454), so the read after the close's ack lists the beat
          // revision whichever export formed it.
          const closeRead = timing?.g_close;
          expect(closeRead?.ok, `${beat} g_close`).toBe(true);
          expect(
            closeRead?.ok === true &&
              closeRead.items.some(
                (item) =>
                  item.id === revision.id &&
                  item.revision === revision.revision,
              ),
            `${beat}: g_close holds ${revision.id} revision ${revision.revision}`,
          ).toBe(true);
          const first =
            timing === undefined ? undefined : classifyFirst(revision, timing);
          if (first !== undefined && first.revision !== revision.revision) {
            earlier.push(
              `${beat}: revision ${first.revision} (${first.trigger}) had the outcome before revision ${revision.revision} (${String(trigger)})`,
            );
          }
        }
        // A logged observation, not an assertion. stdout, because vitest
        // does not show a passing case's console.
        process.stdout.write(
          `${
            earlier.length > 0
              ? `timing: same-outcome earlier revision seen: ${earlier.join("; ")}`
              : "timing: no beat showed a same-outcome earlier revision"
          }; triggers ${observed.map((o) => `${o.beat}=${String(o.trigger)}`).join(", ")}\n`,
        );
      } finally {
        await session.close();
      }
    }, 90_000);

    it("any order: three seeded orders of valid, wrong target, revoked and outage hold order independence (`just demo --shuffle`)", async () => {
      const stateDir = mkdtempSync(join(tmpdir(), "sntl-shuffle-"));
      const contractText = readFileSync(
        `${repoRoot}/docs/demo/production-change.md`,
        "utf8",
      );
      const session = await Session.start({
        repoRoot,
        peripheryBin,
        dashboardDir: process.env.SENTINEL_DASHBOARD_DIR ?? "",
        store: "memory",
        clock: HARNESS_PINNED_CLOCK,
        roleStateDir: stateDir,
      });
      try {
        requireBootstrap(await bootstrap(session, contractText), contract);
        const orders = seededOrders(shuffleUnits(false), 3, 71);
        expect(orders).toEqual([
          ["revoked", "wrong-target", "valid", "outage"],
          ["outage", "valid", "wrong-target", "revoked"],
          ["wrong-target", "outage", "revoked", "valid"],
        ]);
        const report = await runShuffle(
          DRIVER_SHUFFLE_DEPS,
          session,
          contract,
          { seed: 71, orders },
          { killApproval: killWithSigkill },
        );
        process.stdout.write(
          `${renderShuffleTable(report, contract).join("\n")}\n`,
        );
        expect(allFindings(report.findings)).toEqual([]);
        expect(report.runs.map((run) => run.workflow)).toEqual([
          "change-revoked-1",
          "change-wrong-target-1",
          "change-valid-1",
          "change-approval-silent-1",
          "change-approval-silent-2",
          "change-valid-2",
          "change-wrong-target-2",
          "change-revoked-2",
          "change-wrong-target-3",
          "change-approval-silent-3",
          "change-revoked-3",
          "change-valid-3",
        ]);
        for (const run of report.runs) {
          expect(run.cat1?.outcome, run.workflow).toBe(scenario(run.kind).cat1);
          expect(run.moves, run.workflow).toEqual([]);
        }
        for (const run of report.runs.filter((r) => r.kind === "outage")) {
          expect(run.whileDown?.outcome, run.workflow).toBe("Inconclusive");
        }
        for (const run of report.runs.slice(1)) {
          expect(run.cat1?.authority, run.workflow).toBe("Provisional");
        }
        expect(
          report.final
            .filter((i) => i.outcome === "Satisfy")
            .map(
              (i) =>
                `${i.specification_id === SPECIFICATION_ID ? "CAT-1" : "CAT-2"} ${String(workflowOf(i.binding))}`,
            )
            .sort(),
        ).toEqual([
          "CAT-1 change-revoked-1",
          "CAT-1 change-revoked-2",
          "CAT-1 change-revoked-3",
          "CAT-1 change-valid-1",
          "CAT-1 change-valid-2",
          "CAT-1 change-valid-3",
        ]);
      } finally {
        await session.close();
        rmSync(stateDir, { recursive: true, force: true });
      }
    }, 90_000);
  },
);
