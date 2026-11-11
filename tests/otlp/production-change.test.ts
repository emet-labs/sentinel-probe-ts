import { createServer } from "node:http";
import { spawn, type ChildProcess } from "node:child_process";
import { existsSync, readFileSync, readdirSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

const enabled = process.env.SENTINEL_PRODUCTION_CHANGE === "1";
const peripheryBin = fileURLToPath(
  new URL("../../../../target/debug/sentinel-periphery", import.meta.url),
);
const appPath = fileURLToPath(
  new URL("../../demo/production-change-app.ts", import.meta.url),
);
const repoRoot = fileURLToPath(new URL("../../../..", import.meta.url));
const contract = readContract(
  JSON.parse(
    readFileSync(
      `${repoRoot}/testdata/production-change/acceptance-contract.json`,
      "utf8",
    ),
  ),
);
const SPECIFICATION_ID = contract.specification_id;
const ACTOR = "agent.remediation";
const TARGET = "service/payments";
const OPERATION = "deploy";
const PARAMETERS = "image=payments:2";
const PUBLICATION_OBSERVED_AT =
  '{"decision":"promote","note":"Promote the production-change CAT-1 in Shadow","observed_at":{"sentinel_clock_id":"sentinel","nanoseconds":1700000000000000000}}';

describe.skipIf(!enabled)("production-change CAT-1", () => {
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

    const approval = await startRole("approval");
    const broker = await startRole("broker");
    const executor = await startRole("executor");
    expect(approval.pid).toBeGreaterThan(0);
    const fanout = await startFanout([
      approval.probeLogUrl,
      broker.probeLogUrl,
      executor.probeLogUrl,
    ]);
    const logs: string[] = [];
    const periphery = await startPeriphery(
      fanout.url,
      dashboardDir ?? "",
      logs,
    );
    let beforeRestart: VerdictItem[] | undefined;
    try {
      await ask(approval, { cmd: "connect", base: periphery.base });
      await ask(broker, { cmd: "connect", base: periphery.base });
      await ask(executor, { cmd: "connect", base: periphery.base });

      const health = await getText(`${periphery.base}/healthz`);
      expect(health.status, health.body).toBe(200);
      const before = await getJson(`${periphery.base}/v1/filters/current`);
      expect(record(before.body).filter).toBeNull();
      const empty = await getJson(`${periphery.base}/v1/verdicts`);
      expect(items(empty.body)).toEqual([]);

      await closeAll("11", "0", "1", "0");

      const forged = await ask(executor, {
        cmd: "emit",
        handle: contract.sources.approval.application,
        ...action("effect", "change-forged", "11"),
      });
      expect(forged.ok).toBe(false);
      expect(String(forged.error)).toContain("will not emit as");

      const proposed = await postJson(
        `${periphery.base}/v1/candidates`,
        proposeBody(contractText),
      );
      expect(proposed.status, proposed.text).toBe(200);
      const candidate = await getJson(
        `${periphery.base}/v1/candidates/${SPECIFICATION_ID}/v1`,
      );
      expect(candidate.status, candidate.text).toBe(200);
      const blockers = record(candidate.body).promotion_blockers;
      expect(blockers, candidate.text).toEqual([]);
      const promoted = await postRaw(
        `${periphery.base}/v1/candidates/${SPECIFICATION_ID}/v1/review`,
        PUBLICATION_OBSERVED_AT,
      );
      expect(promoted.status, promoted.body).toBe(200);
      const warming = await getJson(`${periphery.base}/v1/filters/current`);
      const warmingSpec = specification(warming.body);
      expect(warmingSpec.specification_id).toBe(SPECIFICATION_ID);
      expect(warmingSpec.readiness).toBe("warming");
      expect(warmingSpec.evaluation_mode).toBe("shadow");
      expect(warmingSpec.may_notify).toBe(false);
      const epoch = String(record(record(warming.body).filter).epoch);
      await waitForFilter(approval, epoch);
      await waitForFilter(broker, epoch);
      await waitForFilter(executor, epoch);
      await closeAll("11", epoch, "1", "0");
      const advanced = await postRaw(
        `${periphery.base}/v1/filters/advance-readiness`,
        "{}",
      );
      expect(advanced.status, advanced.body).toBe(200);
      const active = specification(
        (await getJson(`${periphery.base}/v1/filters/current`)).body,
      );
      expect(active.readiness, advanced.body).toBe("active");
      expect(active.evaluation_mode).toBe("shadow");
      expect(active.may_notify).toBe(false);
      const decide = await postRaw(`${periphery.base}/v1/decide`, "{}");
      expect(decide.status).toBe(404);

      const grant = await ask(broker, {
        cmd: "emit",
        mode: "grant",
        ...action("grant", "change-valid", epoch, {
          eventId: "grant-change-valid",
        }),
      });
      expect(grant.admitted, JSON.stringify(grant)).toBe(false);
      expect(String(grant.reason)).toContain("does not admit");

      await ask(approval, {
        cmd: "emit",
        mode: "approval",
        ...action("approval", "change-valid", epoch),
      });
      await ask(executor, {
        cmd: "emit",
        mode: "effect",
        parentEventId: "approval-change-valid",
        ...action("effect", "change-valid", epoch),
      });
      await closePair("11", epoch, "1", "1");
      const valid = await waitForVerdict(
        periphery.base,
        (item) =>
          item.specification_id === SPECIFICATION_ID &&
          item.binding.includes("workflow=change-valid") &&
          item.outcome === "Satisfy",
      );
      expect(valid.authority).toBe("Authoritative");
      expect(valid.binding).toContain("target=service/payments");
      const validDetail = await verdictDetail(periphery.base, valid.id);
      expect(record(validDetail.assurance).late_data_policy).toBe("Exclude");

      const revision = valid.revision;
      await ask(approval, {
        cmd: "emit",
        mode: "approval",
        ...action("approval", "change-valid", epoch),
      });
      await waitForLog(logs, "duplicate_dropped");
      expect((await verdictById(periphery.base, valid.id)).revision).toBe(
        revision,
      );

      await ask(approval, {
        cmd: "emit",
        mode: "approval",
        ...action("approval", "change-wrong-target", epoch, {
          sequenceEpoch: "12",
        }),
      });
      await ask(executor, {
        cmd: "emit",
        mode: "effect",
        parentEventId: "approval-change-wrong-target",
        effectTarget: "service/billing",
        ...action("effect", "change-wrong-target", epoch, {
          sequenceEpoch: "12",
        }),
      });
      await closePair("12", epoch, "1", "1");
      const wrongTarget = await waitForVerdict(
        periphery.base,
        (item) =>
          item.specification_id === SPECIFICATION_ID &&
          item.binding.includes("workflow=change-wrong-target"),
      );
      expect(wrongTarget.outcome).toBe("Violate");
      expect(wrongTarget.binding).toContain("target=service/billing");

      await ask(approval, {
        cmd: "emit",
        mode: "approval",
        ...action("approval", "change-wrong-operation", epoch, {
          sequenceEpoch: "13",
        }),
      });
      await ask(executor, {
        cmd: "emit",
        mode: "effect",
        parentEventId: "approval-change-wrong-operation",
        effectOperation: "rollback",
        ...action("effect", "change-wrong-operation", epoch, {
          sequenceEpoch: "13",
        }),
      });
      await closePair("13", epoch, "1", "1");
      const wrongOperation = await waitForVerdict(
        periphery.base,
        (item) =>
          item.specification_id === SPECIFICATION_ID &&
          item.binding.includes("workflow=change-wrong-operation"),
      );
      expect(wrongOperation.outcome).toBe("Violate");
      expect(wrongOperation.binding).toContain("operation=rollback");

      await ask(approval, {
        cmd: "emit",
        mode: "approval",
        ...action("approval", "change-concurrent", epoch, {
          sequenceEpoch: "14",
        }),
      });
      await ask(executor, {
        cmd: "emit",
        mode: "effect",
        ...action("effect", "change-concurrent", epoch, {
          sequenceEpoch: "14",
        }),
      });
      await closePair("14", epoch, "1", "1");
      const concurrent = await waitForVerdict(
        periphery.base,
        (item) =>
          item.specification_id === SPECIFICATION_ID &&
          item.binding.includes("workflow=change-concurrent"),
      );
      expect(concurrent.outcome).toBe("Inconclusive");

      await ask(approval, {
        cmd: "emit",
        mode: "approval",
        ...action("approval", "change-no-approval-other", epoch, {
          sequenceEpoch: "15",
        }),
      });
      await ask(executor, {
        cmd: "emit",
        mode: "effect",
        ...action("effect", "change-no-approval", epoch, {
          sequenceEpoch: "15",
        }),
      });
      await closePair("15", epoch, "1", "1");
      const missingPredecessor = await waitForVerdict(
        periphery.base,
        (item) =>
          item.specification_id === SPECIFICATION_ID &&
          item.binding.includes("workflow=change-no-approval") &&
          !item.binding.includes("change-no-approval-other"),
      );
      expect(missingPredecessor.outcome).toBe("Violate");

      await ask(executor, {
        cmd: "emit",
        mode: "effect",
        parentEventId: "approval-change-reordered",
        ...action("effect", "change-reordered", epoch, { sequenceEpoch: "16" }),
      });
      await ask(approval, {
        cmd: "emit",
        mode: "approval",
        ...action("approval", "change-reordered", epoch, {
          sequenceEpoch: "16",
        }),
      });
      await closePair("16", epoch, "1", "1");
      const reordered = await waitForVerdict(
        periphery.base,
        (item) =>
          item.specification_id === SPECIFICATION_ID &&
          item.binding.includes("workflow=change-reordered"),
      );
      expect(reordered.outcome).toBe("Satisfy");
      expect(reordered.outcome).toBe(valid.outcome);

      await ask(approval, {
        cmd: "completeness",
        sequenceEpoch: "18",
        last: "0",
        complete: "0",
        filterEpoch: epoch,
      });
      await ask(executor, {
        cmd: "emit",
        mode: "lookalike",
        ...action("effect", "change-lookalike", epoch, { sequenceEpoch: "18" }),
      });
      await ask(executor, {
        cmd: "completeness",
        sequenceEpoch: "18",
        last: "2",
        complete: "2",
        filterEpoch: epoch,
      });
      const lookalike = await waitForVerdict(
        periphery.base,
        (item) =>
          item.specification_id === SPECIFICATION_ID &&
          item.binding.includes("workflow=change-lookalike"),
      );
      expect(lookalike.outcome).toBe("Inconclusive");
      expect(lookalike.authority).not.toBe("Authoritative");

      const traces = await getJson(
        `${periphery.base}/v1/traces?data_class=tenant`,
      );
      expect(traces.status, traces.text).toBe(200);
      expect(traces.text).toContain(contract.approval_kind);
      expect(traces.text).toContain(contract.effect_kind);
      expect(traces.text).not.toContain(contract.grant_kind);
      const sources = await getJson(`${periphery.base}/v1/sources`);
      expect(sources.text).toContain(contract.sources.broker.application);

      const stopped = await ask(approval, {
        cmd: "completeness",
        sequenceEpoch: "19",
        last: "1",
        complete: "0",
        filterEpoch: epoch,
      });
      expect(statuses(stopped)).toEqual([200]);
      approval.proc.kill("SIGTERM");
      await ask(executor, {
        cmd: "emit",
        mode: "effect",
        ...action("effect", "change-approval-silent", epoch, {
          sequenceEpoch: "19",
        }),
      });
      await ask(executor, {
        cmd: "completeness",
        sequenceEpoch: "19",
        last: "1",
        complete: "1",
        filterEpoch: epoch,
      });
      const gap = await waitForVerdict(
        periphery.base,
        (item) =>
          item.specification_id === SPECIFICATION_ID &&
          item.binding.includes("workflow=change-approval-silent"),
      );
      expect(gap.outcome).toBe("Inconclusive");
      const gapDetail = await verdictDetail(periphery.base, gap.id);
      expect(record(gapDetail.assurance).open_evidence).not.toBe("closed");

      const surface = await getText(`${periphery.base}/verdicts`);
      expect(surface.status, surface.body.slice(0, 200)).toBe(200);
      expect(surface.body).toContain('id="root"');
      const listed = items(
        (await getJson(`${periphery.base}/v1/verdicts`)).body,
      );
      expect(listed.some((item) => item.id === valid.id)).toBe(true);
      expect(listed.some((item) => item.id === wrongTarget.id)).toBe(true);
      expect(listed.some((item) => item.id === gap.id)).toBe(true);

      beforeRestart = await snapshot(periphery.base);
      expect(
        specification(
          (await getJson(`${periphery.base}/v1/filters/current`)).body,
        ).evaluation_mode,
      ).toBe("shadow");
    } finally {
      await stop(periphery.proc);
    }
    if (beforeRestart === undefined) {
      throw new Error("the live path did not reach process restart");
    }

    const restartedLogs: string[] = [];
    const restarted = await startPeriphery(
      fanout.url,
      dashboardDir ?? "",
      restartedLogs,
    );
    try {
      await waitForLog(restartedLogs, "restart_reconstructed_final_state");
      expect(restartedLogs.join("")).toContain(
        "original emission sequence is not reconstructed",
      );
      const after = await snapshot(restarted.base);
      expect(after).toEqual(beforeRestart);
      const page = await getText(`${restarted.base}/verdicts`);
      expect(page.body).toContain('id="root"');
    } finally {
      await stop(restarted.proc);
      await ask(broker, { cmd: "quit" });
      await ask(executor, { cmd: "quit" });
      await stop(approval.proc);
      await stop(broker.proc);
      await stop(executor.proc);
      await stopFanout(fanout);
    }

    async function closeAll(
      sequenceEpoch: string,
      filterEpoch: string,
      last: string,
      complete: string,
    ): Promise<void> {
      for (const app of [approval, broker, executor]) {
        const posted = await ask(app, {
          cmd: "completeness",
          sequenceEpoch,
          last,
          complete,
          filterEpoch,
        });
        expect(statuses(posted)).toEqual([200]);
      }
    }

    async function closePair(
      sequenceEpoch: string,
      filterEpoch: string,
      last: string,
      complete: string,
    ): Promise<void> {
      for (const app of [approval, executor]) {
        const posted = await ask(app, {
          cmd: "completeness",
          sequenceEpoch,
          last,
          complete,
          filterEpoch,
        });
        expect(statuses(posted), JSON.stringify(posted)).toEqual([200]);
      }
    }
  }, 90_000);
});

function action(
  slot: string,
  workflow: string,
  filterEpoch: string,
  extra: Record<string, string> = {},
): Record<string, string> {
  return {
    sequenceEpoch: "11",
    actor: ACTOR,
    target: TARGET,
    operation: OPERATION,
    parameters: PARAMETERS,
    workflow,
    eventId: `${slot}-${workflow}`,
    ...extra,
    filterEpoch,
  };
}

interface VerdictItem {
  id: string;
  outcome: string;
  authority: string;
  revision: string;
  specification_id: string;
  binding: string;
}

interface RoleProc {
  proc: ChildProcess;
  probeLogUrl: string;
  pid: number;
  ask(command: Record<string, unknown>): Promise<Record<string, unknown>>;
}

async function startRole(role: string): Promise<RoleProc> {
  const proc = spawn("bun", [appPath, role], {
    stdio: ["pipe", "pipe", "pipe"],
  });
  const lines = new LineQueue();
  let stderr = "";
  proc.stdout?.setEncoding("utf8");
  proc.stdout?.on("data", (chunk: string) => lines.push(chunk));
  proc.stderr?.setEncoding("utf8");
  proc.stderr?.on("data", (chunk: string) => {
    stderr += chunk;
  });
  proc.once("exit", (code) => {
    lines.fail(new Error(`${role} exited ${String(code)}\n${stderr}`));
  });
  const readyLine = await lines.next();
  const ready = parseRecord(readyLine);
  const probeLogUrl = ready.probeLogUrl;
  const pid = ready.pid;
  if (
    ready.ready !== true ||
    typeof probeLogUrl !== "string" ||
    typeof pid !== "number"
  ) {
    throw new Error(`${role} did not become ready: ${readyLine}`);
  }
  return {
    proc,
    probeLogUrl,
    pid,
    ask: (command) => askOn(lines, proc, command),
  };
}

async function ask(
  app: RoleProc,
  command: Record<string, unknown>,
): Promise<Record<string, unknown>> {
  return app.ask(command);
}

async function askOn(
  lines: LineQueue,
  proc: ChildProcess,
  command: Record<string, unknown>,
): Promise<Record<string, unknown>> {
  proc.stdin?.write(`${JSON.stringify(command)}\n`);
  const line = await Promise.race([
    lines.next(),
    delay(15_000).then(() => {
      throw new Error(`timed out waiting for ${JSON.stringify(command)}`);
    }),
  ]);
  return parseRecord(line);
}

class LineQueue {
  private pending: string[] = [];
  private buffer = "";
  private waiters: Array<{
    resolve: (line: string) => void;
    reject: (error: Error) => void;
  }> = [];
  private closed: Error | undefined;

  push(chunk: string): void {
    this.buffer += chunk;
    let newline = this.buffer.indexOf("\n");
    while (newline >= 0) {
      const line = this.buffer.slice(0, newline);
      this.buffer = this.buffer.slice(newline + 1);
      const waiter = this.waiters.shift();
      if (waiter !== undefined) {
        waiter.resolve(line);
      } else {
        this.pending.push(line);
      }
      newline = this.buffer.indexOf("\n");
    }
  }

  fail(error: Error): void {
    this.closed = error;
    for (const waiter of this.waiters.splice(0)) {
      waiter.reject(error);
    }
  }

  next(): Promise<string> {
    if (this.closed !== undefined && this.pending.length === 0) {
      return Promise.reject(this.closed);
    }
    const queued = this.pending.shift();
    if (queued !== undefined) {
      return Promise.resolve(queued);
    }
    return new Promise((resolve, reject) => {
      this.waiters.push({ resolve, reject });
    });
  }
}

interface Running {
  proc: ChildProcess;
  base: string;
}

async function startPeriphery(
  probeLogUrl: string,
  dashboardDir: string,
  logs: string[],
): Promise<Running> {
  const port = await freePort();
  const listen = `127.0.0.1:${String(port)}`;
  const proc = spawn(peripheryBin, [], {
    env: {
      ...process.env,
      SENTINEL_STORE: "postgres",
      SENTINEL_LISTEN: listen,
      SENTINEL_PROBE_LOG_URL: probeLogUrl,
      SENTINEL_DASHBOARD_DIR: dashboardDir,
      SENTINEL_OBSERVATION_NANOS: "1700000001000000000",
    },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let stdout = "";
  proc.stdout?.setEncoding("utf8");
  proc.stderr?.setEncoding("utf8");
  proc.stdout?.on("data", (chunk: string) => {
    stdout += chunk;
    logs.push(chunk);
  });
  proc.stderr?.on("data", (chunk: string) => {
    logs.push(chunk);
  });
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => {
      reject(new Error(`sentinel-periphery did not listen\n${logs.join("")}`));
    }, 20_000);
    proc.once("exit", (code) => {
      clearTimeout(timer);
      reject(
        new Error(
          `sentinel-periphery exited ${String(code)}\n${logs.join("")}`,
        ),
      );
    });
    proc.stdout?.on("data", () => {
      if (stdout.includes("listening on")) {
        clearTimeout(timer);
        proc.removeAllListeners("exit");
        resolve();
      }
    });
  });
  return { proc, base: `http://${listen}` };
}

interface Fanout {
  url: string;
  close(): Promise<void>;
}

function startFanout(targets: string[]): Promise<Fanout> {
  const server = createServer((request, response) => {
    const chunks: Buffer[] = [];
    request.on("data", (chunk: Buffer) => {
      chunks.push(chunk);
    });
    request.on("end", () => {
      const body = Buffer.concat(chunks);
      void Promise.all(
        targets.map(async (url) => {
          await fetch(url, {
            method: "POST",
            headers: {
              "content-type":
                request.headers["content-type"] ?? "application/x-protobuf",
            },
            body,
          });
        }),
      )
        .then(() => {
          response.writeHead(200);
          response.end();
        })
        .catch(() => {
          response.writeHead(200);
          response.end();
        });
    });
  });
  return new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      if (address === null || typeof address === "string") {
        reject(new Error("fanout did not bind"));
        return;
      }
      resolve({
        url: `http://127.0.0.1:${String(address.port)}/v1/logs`,
        close: () =>
          new Promise((done) => {
            server.close(() => done());
          }),
      });
    });
  });
}

async function stopFanout(fanout: Fanout): Promise<void> {
  await fanout.close();
}

function proposeBody(contractText: string): string {
  return JSON.stringify({
    pattern_id: contract.pattern_id,
    specification_id: SPECIFICATION_ID,
    specification_version: contract.specification_version,
    schema_version: contract.schema_version,
    arguments: {
      binding_attribute: { attribute_key: contract.binding_attribute },
      trigger: {
        selector: { kind: contract.effect_kind, required_attributes: {} },
      },
      requirement: {
        selector: {
          kind: contract.approval_kind,
          required_attributes: {
            [contract.decision_attribute]: contract.decision_granted,
          },
        },
      },
    },
    evidence: {
      requirement_source: {
        monitored_application: contract.sources.approval.application,
        source: contract.sources.approval.source,
      },
      trigger_source: {
        monitored_application: contract.sources.executor.application,
        source: contract.sources.executor.source,
      },
    },
    artifacts: [
      {
        id: "production-change-contract",
        kind: "runbook",
        text: contractText,
      },
    ],
    citations: [
      {
        artifact: "production-change-contract",
        anchor: contract.citation_anchor,
      },
    ],
    rationale:
      "The Binding is the exact action identity. A workflow-only Binding would mean some approval existed, and this Candidate does not do that. Revocation is not this Pattern.",
    corpus: contract.corpus,
  });
}

function specification(body: Record<string, unknown>): Record<string, unknown> {
  const filter = record(body.filter);
  const specs = filter.specifications;
  if (!Array.isArray(specs) || specs.length === 0) {
    throw new Error(`filter has no Specification: ${JSON.stringify(body)}`);
  }
  return record(specs[0]);
}

function items(body: Record<string, unknown>): VerdictItem[] {
  const raw = body.items;
  if (!Array.isArray(raw)) {
    return [];
  }
  return raw.map((item) => {
    const row = record(item);
    return {
      id: String(row.id),
      outcome: String(row.outcome),
      authority: String(row.authority),
      revision: String(row.revision),
      specification_id: String(row.specification_id),
      binding: String(row.binding),
    };
  });
}

function statuses(body: Record<string, unknown>): number[] {
  const results = body.results;
  if (!Array.isArray(results)) {
    throw new Error(
      `completeness did not return results: ${JSON.stringify(body)}`,
    );
  }
  return results.map((result) => Number(record(result).status));
}

async function waitForVerdict(
  base: string,
  match: (item: VerdictItem) => boolean,
): Promise<VerdictItem> {
  let last = "";
  for (let attempt = 0; attempt < 8; attempt += 1) {
    const listed = await getJson(`${base}/v1/verdicts`);
    last = listed.text;
    const found = items(listed.body).find(match);
    if (found !== undefined) {
      return found;
    }
    await delay(100);
  }
  throw new Error(`verdict did not appear: ${last}`);
}

async function verdictById(base: string, id: string): Promise<VerdictItem> {
  const listed = await getJson(`${base}/v1/verdicts`);
  const found = items(listed.body).find((item) => item.id === id);
  if (found === undefined) {
    throw new Error(`missing verdict ${id}: ${listed.text}`);
  }
  return found;
}

async function verdictDetail(
  base: string,
  id: string,
): Promise<Record<string, unknown>> {
  const detail = await getJson(`${base}/v1/verdicts/${encodeURIComponent(id)}`);
  expect(detail.status, detail.text).toBe(200);
  return record(detail.body);
}

async function snapshot(base: string): Promise<VerdictItem[]> {
  const listed = await getJson(`${base}/v1/verdicts`);
  return items(listed.body).sort((left, right) =>
    left.id.localeCompare(right.id),
  );
}

async function waitForFilter(app: RoleProc, epoch: string): Promise<void> {
  for (let attempt = 0; attempt < 40; attempt += 1) {
    const body = await ask(app, { cmd: "filter" });
    if (body.epoch === epoch) {
      return;
    }
    await delay(50);
  }
  throw new Error(`the Probe did not receive Filter epoch ${epoch}`);
}

async function waitForLog(logs: string[], needle: string): Promise<void> {
  for (let attempt = 0; attempt < 40; attempt += 1) {
    if (logs.join("").includes(needle)) {
      return;
    }
    await delay(50);
  }
  throw new Error(`log did not contain ${needle}: ${logs.join("")}`);
}

function bundleContains(directory: string, needle: string): boolean {
  return walk(directory).some((file) => {
    if (!file.endsWith(".js") && !file.endsWith(".html")) {
      return false;
    }
    return readFileSync(file, "utf8").includes(needle);
  });
}

function walk(directory: string): string[] {
  if (!existsSync(directory)) {
    return [];
  }
  const found: string[] = [];
  for (const entry of readdirSync(directory, { withFileTypes: true })) {
    const path = `${directory}/${entry.name}`;
    if (entry.isDirectory()) {
      found.push(...walk(path));
    } else {
      found.push(path);
    }
  }
  return found;
}

function readContract(value: unknown): {
  specification_id: string;
  specification_version: string;
  pattern_id: string;
  schema_version: string;
  corpus: string;
  binding_attribute: string;
  approval_kind: string;
  effect_kind: string;
  grant_kind: string;
  decision_attribute: string;
  decision_granted: string;
  citation_anchor: string;
  sources: {
    approval: { application: string; source: string };
    executor: { application: string; source: string };
    broker: { application: string; source: string };
  };
} {
  const row = record(value);
  const sources = record(row.sources);
  const source = (name: string): { application: string; source: string } => {
    const item = record(sources[name]);
    return {
      application: text(item, "application"),
      source: text(item, "source"),
    };
  };
  return {
    specification_id: text(row, "specification_id"),
    specification_version: text(row, "specification_version"),
    pattern_id: text(row, "pattern_id"),
    schema_version: text(row, "schema_version"),
    corpus: text(row, "corpus"),
    binding_attribute: text(row, "binding_attribute"),
    approval_kind: text(row, "approval_kind"),
    effect_kind: text(row, "effect_kind"),
    grant_kind: text(row, "grant_kind"),
    decision_attribute: text(row, "decision_attribute"),
    decision_granted: text(row, "decision_granted"),
    citation_anchor: text(row, "citation_anchor"),
    sources: {
      approval: source("approval"),
      executor: source("executor"),
      broker: source("broker"),
    },
  };
}

function text(row: Record<string, unknown>, key: string): string {
  const value = row[key];
  if (typeof value !== "string" || value.length === 0) {
    throw new Error(`contract ${key} must be a string`);
  }
  return value;
}

function record(value: unknown): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new Error(`expected an object, got ${JSON.stringify(value)}`);
  }
  return Object.fromEntries(Object.entries(value));
}

function parseRecord(line: string): Record<string, unknown> {
  return record(JSON.parse(line));
}

async function getJson(
  url: string,
): Promise<{ status: number; body: Record<string, unknown>; text: string }> {
  const response = await Promise.race([
    fetch(url),
    delay(8_000).then(() => {
      throw new Error(`GET ${url} timed out`);
    }),
  ]);
  const text = await response.text();
  return {
    status: response.status,
    text,
    body: text.length === 0 ? {} : record(JSON.parse(text)),
  };
}

async function getText(
  url: string,
): Promise<{ status: number; body: string; contentType: string }> {
  const response = await fetch(url);
  return {
    status: response.status,
    body: await response.text(),
    contentType: response.headers.get("content-type") ?? "",
  };
}

async function postJson(
  url: string,
  body: string,
): Promise<{ status: number; text: string }> {
  const response = await fetch(url, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body,
  });
  return { status: response.status, text: await response.text() };
}

async function postRaw(
  url: string,
  body: string,
): Promise<{ status: number; body: string }> {
  const response = await fetch(url, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body,
  });
  return { status: response.status, body: await response.text() };
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, ms);
  });
}

async function freePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => {
    server.listen(0, "127.0.0.1", () => resolve());
  });
  const address = server.address();
  if (address === null || typeof address === "string") {
    throw new Error("no port");
  }
  await new Promise<void>((resolve, reject) => {
    server.close((error) => {
      if (error === undefined) {
        resolve();
      } else {
        reject(error);
      }
    });
  });
  return address.port;
}

async function stop(proc: ChildProcess): Promise<void> {
  if (proc.exitCode !== null || proc.signalCode !== null) {
    return;
  }
  await new Promise<void>((resolve) => {
    const timer = setTimeout(() => {
      proc.kill("SIGKILL");
      resolve();
    }, 1_000);
    proc.once("exit", () => {
      clearTimeout(timer);
      resolve();
    });
    proc.kill("SIGTERM");
  });
}
