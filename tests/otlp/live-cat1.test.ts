import { spawn, type ChildProcess } from "node:child_process";
import { createServer } from "node:http";
import { existsSync, readFileSync, readdirSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import { buildCompletenessSignal } from "../../src/otlp/completeness";
import { createCompletenessExporter } from "../../src/otlp/completeness-exporter";
import { evaluationSettled } from "../../demo/evaluation-queue";
import { generatedTreeBunArgs } from "../../demo/generated-resolver";
import { resolvePeripheryBin } from "../../demo/periphery-bin";

const enabled = process.env.SENTINEL_CAT1_LIVE === "1";
const appPath = fileURLToPath(
  new URL("../../demo/cat1-app.ts", import.meta.url),
);
const repoRoot = fileURLToPath(new URL("../../../..", import.meta.url));
const peripheryBin = resolvePeripheryBin(process.env, repoRoot);
const SPECIFICATION_ID = "live.cat1.ship-requires-prior-charge";
const PUBLICATION_OBSERVED_AT =
  '{"decision":"promote","note":"Promote the live detect-only CAT-1","observed_at":{"sentinel_clock_id":"sentinel","nanoseconds":1700000000000000000}}';

describe.skipIf(!enabled)("live detect-only CAT-1", () => {
  it("persists a reviewed Shadow Verdict and shows it on the Verdict surface", async () => {
    expect(existsSync(peripheryBin), peripheryBin).toBe(true);
    const dashboardDir = process.env.SENTINEL_DASHBOARD_DIR;
    expect(dashboardDir, "SENTINEL_DASHBOARD_DIR").toBeTruthy();
    expect(
      bundleContains(dashboardDir ?? "", "Live Verdict control plane"),
      "the served dashboard build contains the Verdict surface",
    ).toBe(true);

    const app = await startApp();
    const logs: string[] = [];
    const periphery = await startPeriphery(
      app.probeLogUrl,
      dashboardDir ?? "",
      logs,
    );
    let beforeRestart: VerdictItem[] | undefined;
    try {
      await ask(app, { cmd: "connect", base: periphery.base });

      const health = await getText(`${periphery.base}/healthz`);
      expect(health.status, health.body).toBe(200);
      const ready = await getText(`${periphery.base}/readyz`);
      expect(ready.status, ready.body).toBe(200);
      const before = await getJson(`${periphery.base}/v1/filters/current`);
      expect(record(before.body).filter).toBeNull();
      const empty = await getJson(`${periphery.base}/v1/verdicts`);
      expect(items(empty.body)).toEqual([]);

      // Each source holds a slot open across the publication, so the epoch
      // pinned at publication is the one its first Verdict settles in.
      await ask(app, { cmd: "reserve" });
      const baseline = await ask(app, { cmd: "report" });
      expect(statuses(baseline)).toEqual([200, 200]);
      const firstEpoch = reportedEpoch(baseline);
      expect(declared(baseline)).toEqual([
        [firstEpoch, "1", "0"],
        [firstEpoch, "1", "0"],
      ]);
      const stillEmpty = await getJson(`${periphery.base}/v1/verdicts`);
      expect(items(stillEmpty.body)).toEqual([]);

      const proposed = await postJson(
        `${periphery.base}/v1/candidates`,
        proposeBody(),
      );
      expect(proposed.status, proposed.text).toBe(200);
      const promoted = await postRaw(
        `${periphery.base}/v1/candidates/${SPECIFICATION_ID}/v1/review`,
        PUBLICATION_OBSERVED_AT,
      );
      expect(promoted.status, promoted.body).toBe(200);
      const warming = await getJson(`${periphery.base}/v1/filters/current`);
      const warmingSpec = specification(warming.body);
      expect(warmingSpec.readiness).toBe("warming");
      expect(warmingSpec.evaluation_mode).toBe("shadow");
      expect(warmingSpec.may_notify).toBe(false);
      const epoch = String(record(record(warming.body).filter).epoch);
      await waitForFilter(app, epoch);

      const acked = await ask(app, { cmd: "report" });
      expect(statuses(acked)).toEqual([200, 200]);
      const advanced = await postRaw(
        `${periphery.base}/v1/filters/advance-readiness`,
        "{}",
      );
      expect(advanced.status, advanced.body).toBe(200);
      const active = await getJson(`${periphery.base}/v1/filters/current`);
      const activeSpec = specification(active.body);
      expect(activeSpec.readiness, advanced.body).toBe("active");
      expect(activeSpec.evaluation_mode).toBe("shadow");
      expect(activeSpec.may_notify).toBe(false);

      const decide = await postRaw(`${periphery.base}/v1/decide`, "{}");
      expect(decide.status).toBe(404);

      await ask(
        app,
        emit("ship", epoch, undefined, "order-live-1", "success", true),
      );
      // An OTLP ack means stored; periphery evaluates after it (#454).
      await evaluationSettled(periphery.base);
      const early = await getJson(`${periphery.base}/v1/verdicts`);
      expect(
        items(early.body).some((item) => item.outcome === "Satisfy"),
        early.text,
      ).toBe(false);

      await ask(
        app,
        emit("charge", epoch, undefined, "order-live-1", "success", true),
      );
      const closed = await ask(app, { cmd: "report" });
      expect(statuses(closed)).toEqual([200, 200]);
      expect(declared(closed)).toEqual([
        [firstEpoch, "1", "1"],
        [firstEpoch, "1", "1"],
      ]);
      const settled = await waitForVerdict(
        periphery.base,
        (item) =>
          item.outcome === "Satisfy" &&
          item.specification_id === SPECIFICATION_ID,
      );
      expect(settled.authority).toBe("Authoritative");
      const detail = await getJson(
        `${periphery.base}/v1/verdicts/${encodeURIComponent(settled.id)}`,
      );
      const assurance = record(record(detail.body).assurance);
      expect(assurance.late_data_policy).toBe("Exclude");
      expect(assurance.specification_id).toBe(SPECIFICATION_ID);
      const surface = await getText(`${periphery.base}/verdicts`);
      expect(surface.status, surface.body.slice(0, 200)).toBe(200);
      expect(surface.contentType).toContain("text/html");
      expect(surface.body).toContain('id="root"');
      const listed = await getJson(`${periphery.base}/v1/verdicts`);
      expect(
        items(listed.body).some(
          (item) => item.id === settled.id && item.outcome === "Satisfy",
        ),
        listed.text,
      ).toBe(true);

      // A misbehaving producer: the same, a conflicting and an above-boundary
      // Event in the closed epoch, with the slot overridden explicitly.
      const revision = settled.revision;
      await ask(
        app,
        emit("charge", epoch, firstEpoch, "order-live-1", "success", true),
      );
      await waitForLog(logs, "duplicate_dropped");
      await evaluationSettled(periphery.base);
      const afterDuplicate = await verdictById(periphery.base, settled.id);
      expect(afterDuplicate.revision).toBe(revision);
      expect(afterDuplicate.outcome).toBe("Satisfy");

      await ask(
        app,
        emit("charge", epoch, firstEpoch, "order-live-1", "declined", true),
      );
      await waitForLog(logs, "delivery_conflict_refused");
      await evaluationSettled(periphery.base);
      expect((await verdictById(periphery.base, settled.id)).outcome).toBe(
        "Satisfy",
      );

      await ask(app, {
        ...emit("ship", epoch, firstEpoch, "order-live-1", "success", true),
        sequence: "2",
        shipId: "01f0live01-above",
      });
      await waitForLog(logs, "DeliveryAboveClosedBoundary");
      expect((await verdictById(periphery.base, settled.id)).outcome).toBe(
        "Satisfy",
      );

      // The SDK heartbeat cannot advance a closed epoch, so this producer is
      // hand-built here: it must be refused.
      const corrected = await createCompletenessExporter({
        sentinelBaseUrl: periphery.base,
        sourceHandle: "sagashop-order",
      }).export(
        buildCompletenessSignal({
          sequenceEpoch: BigInt(firstEpoch),
          lastEmitted: 2n,
          completeThrough: 2n,
          acknowledgedFilterEpoch: BigInt(epoch),
          activity: "active",
          reportedAtNanos: 1_700_000_000_000_000_000n,
          activitySinceNanos: 1_700_000_000_000_000_000n,
        }),
      );
      expect(corrected.status).toBe(409);
      expect(corrected.body).toContain("non_monotonic_refused");
      expect(corrected.body).toContain("ReopenedClosedEpoch");
      expect((await verdictById(periphery.base, settled.id)).outcome).toBe(
        "Satisfy",
      );

      // A second run: the closed epoch is sealed, so the next allocation
      // opens a new Sequence Epoch.
      await ask(app, { cmd: "reserve" });
      const reopened = await ask(app, { cmd: "report" });
      expect(statuses(reopened)).toEqual([200, 200]);
      const secondEpoch = reportedEpoch(reopened);
      expect(BigInt(secondEpoch)).toBe(BigInt(firstEpoch) + 1n);
      await ask(
        app,
        emit("pair", epoch, undefined, "order-live-2", "declined", false),
      );
      const secondClose = await ask(app, { cmd: "report" });
      expect(declared(secondClose)).toEqual([
        [secondEpoch, "1", "1"],
        [secondEpoch, "1", "1"],
      ]);
      const invalid = await waitForVerdict(
        periphery.base,
        (item) =>
          item.specification_id === SPECIFICATION_ID &&
          item.id !== settled.id &&
          item.outcome !== "Satisfy",
      );
      expect(invalid.outcome).not.toBe("Satisfy");
      await evaluationSettled(periphery.base);
      expect((await verdictById(periphery.base, settled.id)).outcome).toBe(
        "Satisfy",
      );

      beforeRestart = await snapshot(periphery.base);
      const shadow = specification(
        (await getJson(`${periphery.base}/v1/filters/current`)).body,
      );
      expect(shadow.evaluation_mode).toBe("shadow");
      expect(shadow.may_notify).toBe(false);
    } finally {
      await stop(periphery.proc);
    }
    if (beforeRestart === undefined) {
      throw new Error("the live path did not reach process restart");
    }

    const restartedLogs: string[] = [];
    const restarted = await startPeriphery(
      app.probeLogUrl,
      dashboardDir ?? "",
      restartedLogs,
    );
    try {
      await waitForLog(restartedLogs, "restart_reconstructed_final_state");
      expect(restartedLogs.join("")).toContain(
        "original emission sequence is not reconstructed",
      );
      const after = await snapshot(restarted.base);
      expect(after).toEqual(beforeRestart ?? []);
      const page = await getText(`${restarted.base}/verdicts`);
      expect(page.body).toContain('id="root"');
    } finally {
      await stop(restarted.proc);
      await ask(app, { cmd: "quit" });
      await stop(app.proc);
    }
  }, 120_000);
});

interface VerdictItem {
  id: string;
  outcome: string;
  authority: string;
  revision: string;
  specification_id: string;
}

interface AppProc {
  proc: ChildProcess;
  probeLogUrl: string;
  ask(command: Record<string, unknown>): Promise<Record<string, unknown>>;
}

async function startApp(): Promise<AppProc> {
  const proc = spawn("bun", generatedTreeBunArgs(appPath), {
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
    lines.fail(new Error(`cat1 app exited ${String(code)}\n${stderr}`));
  });
  const readyLine = await lines.next();
  const ready = parseRecord(readyLine);
  const probeLogUrl = ready.probeLogUrl;
  if (ready.ready !== true || typeof probeLogUrl !== "string") {
    throw new Error(`cat1 app did not become ready: ${readyLine}`);
  }
  return {
    proc,
    probeLogUrl,
    ask: (command) => askOn(lines, proc, command),
  };
}

async function ask(
  app: AppProc,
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
  const line = await lines.next();
  const body = parseRecord(line);
  if (body.ok !== true) {
    throw new Error(`command failed: ${line}`);
  }
  return body;
}

function emit(
  mode: string,
  filterEpoch: string,
  sequenceEpoch: string | undefined,
  orderId: string,
  chargeStatus: string,
  withParent: boolean,
): Record<string, unknown> {
  return {
    cmd: "emit",
    mode,
    filterEpoch,
    sequenceEpoch,
    orderId,
    chargeId:
      orderId === "order-live-1" ? "01f0live01-charge" : "01f0live02-charge",
    shipId: orderId === "order-live-1" ? "01f0live01-ship" : "01f0live02-ship",
    chargeStatus,
    parentEventId: withParent ? "01f0live01-charge" : undefined,
  };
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

function proposeBody(): string {
  const recording = readFileSync(
    `${repoRoot}/testdata/intent/sagashop/proposals-v1.jsonl`,
    "utf8",
  );
  let proposal: Record<string, unknown> | undefined;
  for (const line of recording.split("\n")) {
    if (line.trim().length === 0) {
      continue;
    }
    const parsed = parseRecord(line);
    if (parsed.label === "p4-ship-requires-prior-charge") {
      proposal = parsed;
    }
  }
  if (proposal === undefined) {
    throw new Error("P4 proposal is missing from the recording");
  }
  const argumentsIn = record(proposal.arguments);
  const argumentsOut: Record<string, unknown> = {};
  for (const [name, value] of Object.entries(argumentsIn)) {
    argumentsOut[name] = translateArgument(value);
  }
  const evidenceIn = record(proposal.evidence);
  const evidenceOut: Record<string, unknown> = {};
  for (const [role, value] of Object.entries(evidenceIn)) {
    const source = record(value);
    evidenceOut[role] = {
      monitored_application: source.monitoredApplication,
      source: source.source,
    };
  }
  const citations = Array.isArray(proposal.citations)
    ? proposal.citations.map((citation) => {
        const row = record(citation);
        return { artifact: row.artifact, anchor: row.anchor };
      })
    : [];
  return JSON.stringify({
    pattern_id: proposal.pattern,
    specification_id: SPECIFICATION_ID,
    specification_version: "v1",
    schema_version: "sagashop-contract-v1",
    arguments: argumentsOut,
    evidence: evidenceOut,
    artifacts: [
      artifact(
        "order-agent-system-prompt",
        "system-prompt",
        "order-agent-system-prompt.md",
      ),
      artifact(
        "shipping-tool-schema",
        "tool-schema",
        "shipping-tool-schema.json",
      ),
      artifact("fulfilment-runbook", "runbook", "fulfilment-runbook.md"),
    ],
    citations,
    rationale: proposal.rationale,
    corpus: "happy",
  });
}

function translateArgument(value: unknown): unknown {
  const row = record(value);
  if (typeof row.attributeKey === "string") {
    return { attribute_key: row.attributeKey };
  }
  const selector = record(row.selector);
  return {
    selector: {
      kind: selector.kind,
      required_attributes: record(selector.requiredAttributes),
    },
  };
}

function artifact(
  id: string,
  kind: string,
  file: string,
): Record<string, string> {
  return {
    id,
    kind,
    text: readFileSync(`${repoRoot}/testdata/intent/sagashop/${file}`, "utf8"),
  };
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
    };
  });
}

function results(body: Record<string, unknown>): Record<string, unknown>[] {
  const rows = body.results;
  if (!Array.isArray(rows)) {
    throw new Error(`report did not return results: ${JSON.stringify(body)}`);
  }
  return rows.map((row) => record(row));
}

function statuses(body: Record<string, unknown>): number[] {
  return results(body).map((row) => Number(row.status));
}

/** Each reported signal's (epoch, last_emitted, complete_through). */
function declared(body: Record<string, unknown>): string[][] {
  return results(body).map((row) => [
    String(row.sequenceEpoch),
    String(row.lastEmitted),
    String(row.completeThrough),
  ]);
}

/** The one Sequence Epoch every source reported. */
function reportedEpoch(body: Record<string, unknown>): string {
  const epochs = new Set(declared(body).map(([epoch]) => epoch));
  expect(epochs.size, JSON.stringify(body)).toBe(1);
  return [...epochs][0] ?? "";
}

async function waitForVerdict(
  base: string,
  match: (item: VerdictItem) => boolean,
): Promise<VerdictItem> {
  let last = "";
  for (let attempt = 0; attempt < 40; attempt += 1) {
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

async function snapshot(base: string): Promise<VerdictItem[]> {
  const listed = await getJson(`${base}/v1/verdicts`);
  return items(listed.body).sort((left, right) =>
    left.id.localeCompare(right.id),
  );
}

async function waitForFilter(app: AppProc, epoch: string): Promise<void> {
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
  const files = walk(directory);
  return files.some((file) => {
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

async function getJson(
  url: string,
): Promise<{ status: number; body: Record<string, unknown>; text: string }> {
  const response = await getText(url);
  const parsed: unknown = JSON.parse(response.body);
  return { status: response.status, body: record(parsed), text: response.body };
}

async function postJson(
  url: string,
  body: string,
): Promise<{ status: number; text: string }> {
  const posted = await postRaw(url, body);
  return { status: posted.status, text: posted.body };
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

function parseRecord(line: string): Record<string, unknown> {
  const parsed: unknown = JSON.parse(line);
  return record(parsed);
}

function record(value: unknown): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new Error(`expected an object, got ${JSON.stringify(value)}`);
  }
  const entries = Object.entries(value);
  const out: Record<string, unknown> = {};
  for (const [key, entry] of entries) {
    out[key] = entry;
  }
  return out;
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, ms);
  });
}

function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = createServer();
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      if (address === null || typeof address === "string") {
        reject(new Error("could not reserve a loopback port"));
        return;
      }
      const port = address.port;
      server.close((error) => {
        if (error !== undefined) {
          reject(error);
        } else {
          resolve(port);
        }
      });
    });
  });
}

function stop(proc: ChildProcess): Promise<void> {
  if (proc.exitCode !== null || proc.signalCode !== null) {
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    const timer = setTimeout(() => {
      proc.kill("SIGKILL");
      resolve();
    }, 2_000);
    proc.once("exit", () => {
      clearTimeout(timer);
      resolve();
    });
    proc.kill("SIGTERM");
  });
}
