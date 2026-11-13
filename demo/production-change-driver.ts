/**
 * Shared driver for the production-change CAT-1 (#287, #471).
 *
 * Both the presenter demo (`just demo`, `production-change-demo.ts`) and the
 * harness (`tests/otlp/production-change.test.ts`) run the approval, broker
 * and executor roles and `sentinel-periphery` through this module, so the
 * demo cannot drift from what the harness asserts.
 *
 * Importing it has no side effects. It does not import vitest; a failed step
 * throws {@link DriverError}. The driver itself POSTs only to Candidates,
 * review, `advance-readiness` and `decide`. Every completeness signal and
 * every exported Event comes from a role process through the TypeScript Probe.
 */
import { spawn, type ChildProcess } from "node:child_process";
import { appendFileSync, existsSync, readFileSync, readdirSync } from "node:fs";
import { createServer } from "node:http";
import { connect } from "node:net";
import { isAbsolute, resolve as resolvePath } from "node:path";
import { fileURLToPath } from "node:url";

/** A driver step failed. The message says which and carries the response. */
export class DriverError extends Error {
  override name = "DriverError";
}

/** Directory of the TypeScript SDK (`sdk/typescript`). */
export const SDK_ROOT = fileURLToPath(new URL("..", import.meta.url));
/** Repository root. */
export const REPO_ROOT = fileURLToPath(new URL("../../..", import.meta.url));
const APP_PATH = fileURLToPath(
  new URL("./production-change-app.ts", import.meta.url),
);
const RESOLVER_PATH = fileURLToPath(
  new URL("./generated-resolver.ts", import.meta.url),
);

export const ACTOR = "agent.remediation";
export const TARGET = "service/payments";
export const OPERATION = "deploy";
export const PARAMETERS = "image=payments:2";

/**
 * The one clock setting. `pinned` fixes both Sentinel's Observation Time and
 * the review instant (the harness). `wall` leaves Observation Time to
 * periphery's edge clock and reviews at the wall-clock instant (the demo).
 */
export type Clock =
  | { kind: "pinned"; observationNanos: bigint; reviewNanos: bigint }
  | { kind: "wall"; now?: () => bigint };

export interface DriverConfig {
  repoRoot: string;
  peripheryBin: string;
  dashboardDir: string;
  store: "postgres" | "memory";
  /** `host:port`. Omitted, each periphery start takes a free loopback port. */
  listen?: string;
  clock: Clock;
  /** Verdict polling budget. Default 8 × 100 ms. */
  verdictWait?: { attempts: number; intervalMs: number };
  /** `SENTINEL_DEMO_PID_FILE`: each child's `<pid> <name>` is appended. */
  pidFile?: string;
}

export type Role = "approval" | "broker" | "executor";

export interface Contract {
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
}

export interface VerdictItem {
  id: string;
  outcome: string;
  authority: string;
  revision: string;
  specification_id: string;
  binding: string;
}

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/**
 * `SENTINEL_PERIPHERY_BIN`, else `$CARGO_TARGET_DIR/debug/sentinel-periphery`,
 * else `<repo>/target/debug/sentinel-periphery`. Relative paths resolve
 * against the repository root, as Cargo resolves `CARGO_TARGET_DIR` there.
 */
export function resolvePeripheryBin(
  env: NodeJS.ProcessEnv,
  repoRoot: string,
): string {
  const explicit = env.SENTINEL_PERIPHERY_BIN;
  if (explicit !== undefined && explicit.length > 0) {
    return absoluteFrom(repoRoot, explicit);
  }
  const targetDir = env.CARGO_TARGET_DIR;
  const base =
    targetDir !== undefined && targetDir.length > 0
      ? absoluteFrom(repoRoot, targetDir)
      : resolvePath(repoRoot, "target");
  return resolvePath(base, "debug", "sentinel-periphery");
}

function absoluteFrom(root: string, path: string): string {
  return isAbsolute(path) ? path : resolvePath(root, path);
}

/**
 * The environment `sentinel-periphery` runs with. A `wall` clock deletes an
 * inherited `SENTINEL_OBSERVATION_NANOS`, so the demo cannot run pinned by
 * accident; `pinned` sets it.
 */
export function peripheryEnv(
  base: NodeJS.ProcessEnv,
  cfg: Pick<DriverConfig, "store" | "dashboardDir" | "clock">,
  probeLogUrl: string,
  listen: string,
): NodeJS.ProcessEnv {
  const env: NodeJS.ProcessEnv = {
    ...base,
    SENTINEL_STORE: cfg.store,
    SENTINEL_LISTEN: listen,
    SENTINEL_PROBE_LOG_URL: probeLogUrl,
    SENTINEL_DASHBOARD_DIR: cfg.dashboardDir,
  };
  if (cfg.clock.kind === "pinned") {
    env.SENTINEL_OBSERVATION_NANOS = cfg.clock.observationNanos.toString();
  } else {
    delete env.SENTINEL_OBSERVATION_NANOS;
  }
  return env;
}

/**
 * The `bun` argv for one role. `--preload` resolves the generated tree's
 * `@bufbuild/protobuf` imports (see `generated-resolver.ts`); `--no-install`
 * keeps a missing package an error instead of a network fetch.
 */
export function roleArgs(role: Role): string[] {
  return ["--no-install", "--preload", RESOLVER_PATH, APP_PATH, role];
}

/** The review body. The BigInt digits are spliced in, never rounded. */
export function reviewBody(observedAtNanos: bigint): string {
  return `{"decision":"promote","note":"Promote the production-change CAT-1 in Shadow","observed_at":{"sentinel_clock_id":"sentinel","nanoseconds":${observedAtNanos.toString()}}}`;
}

function reviewNanos(clock: Clock): bigint {
  if (clock.kind === "pinned") {
    return clock.reviewNanos;
  }
  return (clock.now ?? wallNanos)();
}

function wallNanos(): bigint {
  return BigInt(Date.now()) * 1_000_000n;
}

export function loadContract(repoRoot: string): Contract {
  return readContract(
    JSON.parse(
      readFileSync(
        `${repoRoot}/testdata/production-change/acceptance-contract.json`,
        "utf8",
      ),
    ),
  );
}

/** Throws when something already accepts connections on `host:port`. */
export async function assertPortFree(
  host: string,
  port: number,
): Promise<void> {
  const busy = await new Promise<boolean>((resolve) => {
    const socket = connect({ host, port });
    socket.once("connect", () => {
      socket.destroy();
      resolve(true);
    });
    socket.once("error", () => {
      socket.destroy();
      resolve(false);
    });
  });
  if (busy) {
    throw new DriverError(
      `${host}:${String(port)} is already in use. Stop the process holding it (lsof -nP -iTCP:${String(port)} -sTCP:LISTEN), or set SENTINEL_DEMO_LISTEN.`,
    );
  }
}

/** Splits `host:port`, or `[ipv6]:port`; the host comes back unbracketed. */
export function splitListen(listen: string): { host: string; port: number } {
  const colon = listen.lastIndexOf(":");
  const port = Number(listen.slice(colon + 1));
  let host = listen.slice(0, Math.max(colon, 0));
  const bracketed = host.startsWith("[");
  if (bracketed) {
    host = host.endsWith("]") ? host.slice(1, -1) : "";
  }
  if (
    colon <= 0 ||
    host.length === 0 ||
    (!bracketed && host.includes(":")) ||
    !Number.isInteger(port) ||
    port <= 0 ||
    port > 65_535
  ) {
    throw new DriverError(`listen must be host:port, got ${listen}`);
  }
  return { host, port };
}

// ---------------------------------------------------------------------------
// Processes
// ---------------------------------------------------------------------------

export interface RoleProc {
  role: Role;
  proc: ChildProcess;
  probeLogUrl: string;
  pid: number;
  /** Resolves when the process has exited. */
  exited: Promise<void>;
  ask(command: Record<string, unknown>): Promise<Record<string, unknown>>;
}

function recordPid(pidFile: string | undefined, pid: number, name: string) {
  if (pidFile !== undefined && pidFile.length > 0) {
    appendFileSync(pidFile, `${String(pid)} ${name}\n`);
  }
}

function exitedPromise(proc: ChildProcess): Promise<void> {
  if (proc.exitCode !== null || proc.signalCode !== null) {
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    proc.once("exit", () => resolve());
  });
}

export async function startRole(
  role: Role,
  options: { pidFile?: string } = {},
): Promise<RoleProc> {
  const proc = spawn("bun", roleArgs(role), {
    cwd: SDK_ROOT,
    stdio: ["pipe", "pipe", "pipe"],
  });
  if (proc.pid !== undefined) {
    recordPid(options.pidFile, proc.pid, `production-change-app.ts ${role}`);
  }
  // A write to a killed role raises EPIPE on stdin; the exit handler below is
  // what reports the failure.
  proc.stdin?.on("error", () => undefined);
  const exited = exitedPromise(proc);
  const lines = new LineQueue();
  let stderr = "";
  proc.stdout?.setEncoding("utf8");
  proc.stdout?.on("data", (chunk: string) => lines.push(chunk));
  proc.stderr?.setEncoding("utf8");
  proc.stderr?.on("data", (chunk: string) => {
    stderr += chunk;
  });
  proc.once("exit", (code, signal) => {
    lines.fail(
      new DriverError(
        `${role} exited ${String(code ?? signal)}${stderr.length > 0 ? `\n${stderr}` : ""}`,
      ),
    );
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
    throw new DriverError(`${role} did not become ready: ${readyLine}`);
  }
  if (pid !== proc.pid) {
    throw new DriverError(
      `${role} reported pid ${String(pid)} but the spawned process is ${String(proc.pid)}`,
    );
  }
  return {
    role,
    proc,
    probeLogUrl,
    pid,
    exited,
    ask: (command) => askOn(lines, proc, command),
  };
}

export async function ask(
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
  let timer: NodeJS.Timeout | undefined;
  const line = await Promise.race([
    lines.next(),
    new Promise<never>((_resolve, reject) => {
      timer = setTimeout(() => {
        reject(
          new DriverError(`timed out waiting for ${JSON.stringify(command)}`),
        );
      }, 15_000);
    }),
  ]).finally(() => clearTimeout(timer));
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
    const queued = this.pending.shift();
    if (queued !== undefined) {
      return Promise.resolve(queued);
    }
    if (this.closed !== undefined) {
      return Promise.reject(this.closed);
    }
    return new Promise((resolve, reject) => {
      this.waiters.push({ resolve, reject });
    });
  }
}

export interface Fanout {
  url: string;
  close(): Promise<void>;
}

/** One loopback OTLP log receiver that forwards to every role's receiver. */
export function startFanout(targets: string[]): Promise<Fanout> {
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
        reject(new DriverError("fanout did not bind"));
        return;
      }
      resolve({
        url: `http://127.0.0.1:${String(address.port)}/v1/logs`,
        close: () =>
          new Promise((done) => {
            server.close(() => done());
            if (typeof server.closeAllConnections === "function") {
              server.closeAllConnections();
            }
          }),
      });
    });
  });
}

export interface Running {
  proc: ChildProcess;
  base: string;
}

/** Starts periphery; ready means `GET /healthz` answers 200. */
export async function startPeriphery(
  cfg: DriverConfig,
  probeLogUrl: string,
  logs: string[],
): Promise<Running> {
  const listen = cfg.listen ?? `127.0.0.1:${String(await freePort())}`;
  const proc = spawn(cfg.peripheryBin, [], {
    env: peripheryEnv(process.env, cfg, probeLogUrl, listen),
    stdio: ["ignore", "pipe", "pipe"],
  });
  if (proc.pid !== undefined) {
    recordPid(cfg.pidFile, proc.pid, "sentinel-periphery");
  }
  proc.stdout?.setEncoding("utf8");
  proc.stderr?.setEncoding("utf8");
  proc.stdout?.on("data", (chunk: string) => {
    logs.push(chunk);
  });
  proc.stderr?.on("data", (chunk: string) => {
    logs.push(chunk);
  });
  const base = `http://${listen}`;
  let exited: string | undefined;
  proc.once("exit", (code, signal) => {
    exited = String(code ?? signal);
  });
  for (let attempt = 0; attempt < 200; attempt += 1) {
    if (exited !== undefined) {
      throw new DriverError(
        `sentinel-periphery exited ${exited}\n${logs.join("")}`,
      );
    }
    try {
      const response = await fetch(`${base}/healthz`);
      await response.text();
      if (response.status === 200) {
        return { proc, base };
      }
    } catch {
      // Not listening yet.
    }
    await delay(100);
  }
  proc.kill("SIGKILL");
  throw new DriverError(`sentinel-periphery did not listen\n${logs.join("")}`);
}

/** SIGTERM, then SIGKILL after one second. Resolves once the process exited. */
export async function stop(proc: ChildProcess): Promise<void> {
  if (proc.exitCode !== null || proc.signalCode !== null) {
    return;
  }
  await new Promise<void>((resolve) => {
    const timer = setTimeout(() => {
      proc.kill("SIGKILL");
    }, 1_000);
    proc.once("exit", () => {
      clearTimeout(timer);
      resolve();
    });
    proc.kill("SIGTERM");
  });
}

function running(proc: ChildProcess): boolean {
  return proc.exitCode === null && proc.signalCode === null;
}

/** One run: three roles, the fanout and periphery. */
export class Session {
  readonly roles: { approval: RoleProc; broker: RoleProc; executor: RoleProc };
  readonly fanout: Fanout;
  readonly cfg: DriverConfig;
  periphery: Running;
  logs: string[];
  private closing: Promise<void> | undefined;

  private constructor(
    cfg: DriverConfig,
    roles: { approval: RoleProc; broker: RoleProc; executor: RoleProc },
    fanout: Fanout,
    periphery: Running,
    logs: string[],
  ) {
    this.cfg = cfg;
    this.roles = roles;
    this.fanout = fanout;
    this.periphery = periphery;
    this.logs = logs;
  }

  get base(): string {
    return this.periphery.base;
  }

  /** Starts the roles, the fanout and periphery. Cleans up on failure. */
  static async start(cfg: DriverConfig): Promise<Session> {
    const started: RoleProc[] = [];
    let fanout: Fanout | undefined;
    try {
      for (const role of ["approval", "broker", "executor"] as const) {
        started.push(await startRole(role, { pidFile: cfg.pidFile }));
      }
      const [approval, broker, executor] = started;
      if (
        approval === undefined ||
        broker === undefined ||
        executor === undefined
      ) {
        throw new DriverError("a role did not start");
      }
      fanout = await startFanout(started.map((role) => role.probeLogUrl));
      const logs: string[] = [];
      const periphery = await startPeriphery(cfg, fanout.url, logs);
      return new Session(
        cfg,
        { approval, broker, executor },
        fanout,
        periphery,
        logs,
      );
    } catch (error) {
      await Promise.all(started.map((role) => stop(role.proc)));
      await fanout?.close();
      throw error;
    }
  }

  /** Stops periphery only; the roles and the fanout keep running. */
  async stopPeriphery(): Promise<void> {
    await stop(this.periphery.proc);
  }

  /** Starts periphery again on the retained store, with fresh logs. */
  async restartPeriphery(): Promise<void> {
    await this.stopPeriphery();
    const logs: string[] = [];
    this.periphery = await startPeriphery(this.cfg, this.fanout.url, logs);
    this.logs = logs;
  }

  /** Idempotent. Skips exited processes. SIGTERM, then SIGKILL after 1 s. */
  close(): Promise<void> {
    this.closing ??= (async () => {
      await stop(this.periphery.proc);
      await Promise.all(
        Object.values(this.roles).map((role) => stop(role.proc)),
      );
      await this.fanout.close();
    })();
    return this.closing;
  }

  /** `process.on("exit")` backstop: SIGKILL whatever is still running. */
  closeSync(): void {
    for (const proc of [
      this.periphery.proc,
      ...Object.values(this.roles).map((role) => role.proc),
    ]) {
      if (running(proc)) {
        proc.kill("SIGKILL");
      }
    }
  }

  /** Every child PID, for the presenter banner. */
  pids(): Array<{ name: string; pid: number }> {
    const pids: Array<{ name: string; pid: number }> = [];
    for (const role of Object.values(this.roles)) {
      pids.push({ name: role.role, pid: role.pid });
    }
    if (this.periphery.proc.pid !== undefined) {
      pids.push({ name: "sentinel-periphery", pid: this.periphery.proc.pid });
    }
    return pids;
  }
}

// ---------------------------------------------------------------------------
// Bootstrap: Candidate, Promotion, activation barrier
// ---------------------------------------------------------------------------

export interface BootstrapReport {
  connects: Array<Record<string, unknown>>;
  health: { status: number; body: string };
  filterBefore: Record<string, unknown>;
  verdictsBefore: VerdictItem[];
  /** Per role, the statuses of the pre-Filter `(11, 1, 0)` completeness. */
  preFilterCloses: number[][];
  forged: Record<string, unknown>;
  proposed: { status: number; text: string };
  candidate: { status: number; text: string; body: Record<string, unknown> };
  review: { status: number; body: string };
  warming: Record<string, unknown>;
  epoch: string;
  /** Per role, the statuses of the barrier `(11, 1, 0)` completeness. */
  barrierCloses: number[][];
  advanced: { status: number; body: string };
  active: Record<string, unknown>;
  decide: { status: number };
}

/**
 * Connects the roles, proposes and reviews the Candidate, and clears the
 * activation barrier. The barrier epoch 11 is declared open with one Event
 * pending, `(last_emitted 1, complete_through 0)`: the valid beat spends that
 * slot and is therefore Authoritative; every later beat opens a new epoch and
 * stays Provisional. If the slot is never spent the Watermark stays open,
 * which is Inconclusive, never a pass.
 */
export async function bootstrap(
  s: Session,
  contractText: string,
): Promise<BootstrapReport> {
  const contract = loadContract(s.cfg.repoRoot);
  const { approval, broker, executor } = s.roles;
  const connects: Array<Record<string, unknown>> = [];
  for (const role of [approval, broker, executor]) {
    connects.push(await ask(role, { cmd: "connect", base: s.base }));
  }
  const health = await getText(`${s.base}/healthz`);
  const filterBefore = (await getJson(`${s.base}/v1/filters/current`)).body;
  const verdictsBefore = items((await getJson(`${s.base}/v1/verdicts`)).body);
  const preFilterCloses = await closeAll(s, "11", "0", "1", "0");
  const forged = await ask(executor, {
    cmd: "emit",
    handle: contract.sources.approval.application,
    ...action("effect", "change-forged", "11"),
  });
  const proposed = await postJson(
    `${s.base}/v1/candidates`,
    proposeBody(contract, contractText),
  );
  const candidate = await getJson(
    `${s.base}/v1/candidates/${contract.specification_id}/v1`,
  );
  const review = await postRaw(
    `${s.base}/v1/candidates/${contract.specification_id}/v1/review`,
    reviewBody(reviewNanos(s.cfg.clock)),
  );
  const warming = (await getJson(`${s.base}/v1/filters/current`)).body;
  const epoch = String(record(warming.filter).epoch);
  for (const role of [approval, broker, executor]) {
    await waitForFilter(role, epoch);
  }
  const barrierCloses = await closeAll(s, "11", epoch, "1", "0");
  const advanced = await postRaw(
    `${s.base}/v1/filters/advance-readiness`,
    "{}",
  );
  const active = specification(
    (await getJson(`${s.base}/v1/filters/current`)).body,
  );
  const decide = await postRaw(`${s.base}/v1/decide`, "{}");
  return {
    connects,
    health,
    filterBefore,
    verdictsBefore,
    preFilterCloses,
    forged,
    proposed,
    candidate: {
      status: candidate.status,
      text: candidate.text,
      body: candidate.body,
    },
    review,
    warming,
    epoch,
    barrierCloses,
    advanced,
    active,
    decide: { status: decide.status },
  };
}

/** The harness checks the report with `expect`; the demo uses this. */
export function requireBootstrap(r: BootstrapReport, contract: Contract): void {
  const fail = (what: string, detail: unknown): never => {
    throw new DriverError(
      `bootstrap: ${what}: ${typeof detail === "string" ? detail : JSON.stringify(detail)}`,
    );
  };
  if (r.connects.some((reply) => reply.ok !== true)) {
    fail("a role did not connect", r.connects);
  }
  if (r.health.status !== 200) fail("healthz", r.health);
  if (r.filterBefore.filter !== null) {
    fail("an Event Filter was already published", r.filterBefore);
  }
  if (r.verdictsBefore.length !== 0) {
    fail("the store already holds Verdicts (rerun for a new database)", "");
  }
  for (const statuses of [...r.preFilterCloses, ...r.barrierCloses]) {
    if (statuses.length !== 1 || statuses[0] !== 200) {
      fail("a completeness signal was refused", statuses);
    }
  }
  if (
    r.forged.ok !== false ||
    !String(r.forged.error).includes("will not emit as")
  ) {
    fail("the executor emitted as the approval handle", r.forged);
  }
  if (r.proposed.status !== 200) fail("propose", r.proposed.text);
  if (r.candidate.status !== 200) fail("candidate read", r.candidate.text);
  const blockers = r.candidate.body.promotion_blockers;
  if (!Array.isArray(blockers) || blockers.length !== 0) {
    fail("Promotion blockers are not empty", r.candidate.text);
  }
  if (r.review.status !== 200) fail("review", r.review.body);
  const warming = specification(r.warming);
  if (
    warming.specification_id !== contract.specification_id ||
    warming.readiness !== "warming" ||
    warming.evaluation_mode !== "shadow" ||
    warming.may_notify !== false
  ) {
    fail("the published Specification is not Warming in Shadow", warming);
  }
  if (r.advanced.status !== 200) fail("advance-readiness", r.advanced.body);
  if (
    r.active.readiness !== "active" ||
    r.active.evaluation_mode !== "shadow" ||
    r.active.may_notify !== false
  ) {
    fail("the Specification did not become Active in Shadow", r.active);
  }
  if (r.decide.status !== 404) fail("Decide is served", r.decide);
}

// ---------------------------------------------------------------------------
// Beats
// ---------------------------------------------------------------------------

/**
 * What a beat needs from a run: the base URL, the three roles and the repo
 * root and polling budget. `Session` satisfies it; the unit tests pass a
 * fake periphery and recording roles.
 */
export interface BeatSession {
  readonly base: string;
  readonly roles: { approval: RoleProc; broker: RoleProc; executor: RoleProc };
  readonly cfg: Pick<DriverConfig, "repoRoot" | "verdictWait">;
}

export interface BeatResult {
  verdict: VerdictItem;
  detail: Record<string, unknown>;
  /** The Verdict's page on the served surface. */
  url: string;
  /** Plain lines a presenter can read out; never revision numbers. */
  notes: string[];
  /**
   * Statuses of the trigger source's opening signal for a post-barrier beat
   * (the executor declares the new Sequence Epoch before the approval posts
   * anything). Empty for the valid beat, which spends the barrier epoch.
   */
  opened: number[][];
  /** Statuses of each closing completeness signal the beat posted, in order. */
  closes: number[][];
}

function specificationMatch(
  contract: Contract,
  workflow: string,
): (item: VerdictItem) => boolean {
  return (item) =>
    item.specification_id === contract.specification_id &&
    item.binding.includes(`workflow=${workflow}`);
}

async function beatResult(
  s: BeatSession,
  verdict: VerdictItem,
  notes: string[],
  signals: { opened: number[][]; closes: number[][] },
  detail?: Record<string, unknown>,
): Promise<BeatResult> {
  return {
    verdict,
    detail: detail ?? (await verdictDetail(s.base, verdict.id)),
    url: `${s.base}/verdicts/${encodeURIComponent(verdict.id)}`,
    notes,
    opened: signals.opened,
    closes: signals.closes,
  };
}

/**
 * The executor, the trigger source, opens `sequenceEpoch` with slot 1
 * pending, before the approval posts anything for the beat (§0.1 of the
 * #471 plan). Evaluation pairs each required source's latest epoch
 * independently, so if the approval moved first, the window would pair the
 * approval's new epoch with the executor's previous one and re-evaluate the
 * previous beat's Binding. With the executor first, no window holds an old
 * trigger Event.
 */
async function openTriggerEpoch(
  s: BeatSession,
  sequenceEpoch: string,
  filterEpoch: string,
): Promise<number[][]> {
  const opened = [
    statuses(
      await ask(s.roles.executor, {
        cmd: "completeness",
        sequenceEpoch,
        last: "1",
        complete: "0",
        filterEpoch,
      }),
    ),
  ];
  requireClosed(opened);
  return opened;
}

async function closeOne(
  app: RoleProc,
  sequenceEpoch: string,
  filterEpoch: string,
): Promise<number[]> {
  return statuses(
    await ask(app, {
      cmd: "completeness",
      sequenceEpoch,
      last: "1",
      complete: "1",
      filterEpoch,
    }),
  );
}

function requireClosed(closes: number[][]): void {
  for (const statuses of closes) {
    if (statuses.length !== 1 || statuses[0] !== 200) {
      throw new DriverError(
        `a completeness signal was refused: ${JSON.stringify(closes)}`,
      );
    }
  }
}

/**
 * Valid approval on Sequence Epoch 11, the barrier epoch: the approval, then
 * the executor's effect naming it, then both sources close. Settles on
 * Satisfy.
 */
export async function runValidBeat(
  s: BeatSession,
  filterEpoch: string,
): Promise<BeatResult> {
  const contract = loadContract(s.cfg.repoRoot);
  const { approval, executor } = s.roles;
  await ask(approval, {
    cmd: "emit",
    mode: "approval",
    ...action("approval", "change-valid", filterEpoch),
  });
  await ask(executor, {
    cmd: "emit",
    mode: "effect",
    parentEventId: "approval-change-valid",
    ...action("effect", "change-valid", filterEpoch),
  });
  const closes = await closePair(s, "11", filterEpoch, "1", "1");
  requireClosed(closes);
  const verdict = await waitForVerdict(
    s.base,
    specificationMatch(contract, "change-valid"),
    (item) => item.outcome === "Satisfy",
    s.cfg.verdictWait,
  );
  const detail = await verdictDetail(s.base, verdict.id);
  return beatResult(
    s,
    verdict,
    [
      "The approval names the exact action that ran, and the executor's Event names that approval as its causal predecessor.",
      `Late-data policy: ${String(record(detail.assurance).late_data_policy)}.`,
    ],
    { opened: [], closes },
    detail,
  );
}

/**
 * Wrong target on a new Sequence Epoch: the approval names
 * `service/payments`; the executor runs `service/billing` and still names
 * that approval. Settles on Violate. The notes carry the witness: both
 * Bindings and the effect's causal edge.
 *
 * Order: the executor opens the epoch, then the approval emits and closes,
 * then the executor emits and closes.
 */
export async function runWrongTargetBeat(
  s: BeatSession,
  filterEpoch: string,
  sequenceEpoch: string,
): Promise<BeatResult> {
  const contract = loadContract(s.cfg.repoRoot);
  const { approval, executor } = s.roles;
  const opened = await openTriggerEpoch(s, sequenceEpoch, filterEpoch);
  const approved = await ask(approval, {
    cmd: "emit",
    mode: "approval",
    ...action("approval", "change-wrong-target", filterEpoch, {
      sequenceEpoch,
    }),
  });
  const approvalClosed = await closeOne(approval, sequenceEpoch, filterEpoch);
  const executed = await ask(executor, {
    cmd: "emit",
    mode: "effect",
    parentEventId: "approval-change-wrong-target",
    effectTarget: "service/billing",
    ...action("effect", "change-wrong-target", filterEpoch, { sequenceEpoch }),
  });
  const closes = [
    approvalClosed,
    await closeOne(executor, sequenceEpoch, filterEpoch),
  ];
  requireClosed(closes);
  const verdict = await waitForVerdict(
    s.base,
    specificationMatch(contract, "change-wrong-target"),
    (item) => item.outcome === "Violate",
    s.cfg.verdictWait,
  );
  const predecessors = await causalPredecessors(
    s.base,
    "effect-change-wrong-target",
  );
  const detail = await verdictDetail(s.base, verdict.id);
  const basis = record(detail.assurance).settlement_basis;
  return beatResult(
    s,
    verdict,
    [
      `Executor's Binding: ${String(executed.identity)}`,
      `Approval's Binding: ${String(approved.identity)}`,
      `The executor's Event names ${predecessors.length > 0 ? predecessors.join(", ") : "no Event"} as its causal predecessor: causality without the same action identity is not approval of the action that ran.`,
      basis === null || basis === undefined
        ? `${verdict.authority} Violate. The Verdict is Provisional and names no settlement basis, because the activation barrier did not cover this epoch. The witness is the two Bindings and the causal edge above.`
        : `Settlement basis on the Verdict page: ${JSON.stringify(basis)}.`,
    ],
    { opened, closes },
    detail,
  );
}

export interface StopApprovalHooks {
  /** The approval has declared sequence 1 and not flushed it; kill it now. */
  approvalDeclared(pid: number): void;
  /** Resolves once the approval process has exited. */
  approvalExited(): Promise<void>;
}

/** The approval source's completeness as `/v1/sources` reports it. */
export interface SourceCompleteness {
  sequenceEpoch: string;
  lastEmitted: string;
  completeThrough: string;
}

/**
 * Stop approval, D-12 crash before flush. The executor opens the epoch
 * first. The approval source then declares `(last_emitted 1,
 * complete_through 0)`: sequence 1 is declared and never delivered. The
 * approval process is killed. In #471 the driver performs both roles' steps
 * (#472 moves them into the roles): its emit to the dead approval process
 * fails, and it then has the executor emit its effect with no approval
 * reference and close. Settles on Inconclusive. The open Watermark is on
 * `/v1/sources`; the Verdict's envelope records the approval source as
 * not-recorded, because the source supplied no Event to this Binding.
 */
export async function runStopApprovalBeat(
  s: BeatSession,
  filterEpoch: string,
  sequenceEpoch: string,
  hooks: StopApprovalHooks,
): Promise<
  BeatResult & {
    approvalRequestError: string;
    approvalSource: SourceCompleteness | undefined;
  }
> {
  const contract = loadContract(s.cfg.repoRoot);
  const { approval, executor } = s.roles;
  const opened = await openTriggerEpoch(s, sequenceEpoch, filterEpoch);
  const declared = statuses(
    await ask(approval, {
      cmd: "completeness",
      sequenceEpoch,
      last: "1",
      complete: "0",
      filterEpoch,
    }),
  );
  requireClosed([declared]);
  hooks.approvalDeclared(approval.pid);
  await hooks.approvalExited();
  let approvalRequestError: string | undefined;
  try {
    await ask(approval, {
      cmd: "emit",
      mode: "approval",
      ...action("approval", "change-approval-silent", filterEpoch, {
        sequenceEpoch,
      }),
    });
  } catch (error) {
    approvalRequestError =
      error instanceof Error ? error.message.split("\n")[0] : String(error);
  }
  if (approvalRequestError === undefined) {
    throw new DriverError(
      "the approval request succeeded after the approval process was stopped",
    );
  }
  await ask(executor, {
    cmd: "emit",
    mode: "effect",
    ...action("effect", "change-approval-silent", filterEpoch, {
      sequenceEpoch,
    }),
  });
  const closed = statuses(
    await ask(executor, {
      cmd: "completeness",
      sequenceEpoch,
      last: "1",
      complete: "1",
      filterEpoch,
    }),
  );
  requireClosed([closed]);
  const verdict = await waitForVerdict(
    s.base,
    specificationMatch(contract, "change-approval-silent"),
    (item) => item.outcome === "Inconclusive",
    s.cfg.verdictWait,
  );
  const detail = await verdictDetail(s.base, verdict.id);
  const reason = record(detail.assurance).inconclusive_reason;
  const approvalSource = await approvalSourceCompleteness(s.base, contract);
  const notes = [
    "The driver's request to the stopped approval process failed; the executor's effect was emitted with no approval reference.",
    ...(typeof reason === "string" ? [`Inconclusive reason: ${reason}.`] : []),
    approvalSource === undefined
      ? `Sources page (${s.base}/sources): the approval source has no completeness row.`
      : `Sources page (${s.base}/sources): the approval source reads "epoch ${approvalSource.sequenceEpoch} through ${approvalSource.completeThrough}"; the page does not render last emitted. From /v1/sources: Sequence Epoch ${approvalSource.sequenceEpoch}, last emitted ${approvalSource.lastEmitted}, complete through ${approvalSource.completeThrough}. Sequence ${approvalSource.lastEmitted} was declared and never delivered, so the Watermark is open.`,
    "The Verdict page's Assurance Envelope lists the approval source as not-recorded: the source supplied no Event to this Binding. Show the Watermark on the Sources page; the declared last emitted comes from the terminal.",
  ];
  return {
    ...(await beatResult(
      s,
      verdict,
      notes,
      { opened, closes: [declared, closed] },
      detail,
    )),
    approvalRequestError,
    approvalSource,
  };
}

function isApprovalSource(contract: Contract, source: unknown): boolean {
  if (typeof source !== "object" || source === null) {
    return false;
  }
  return (
    Reflect.get(source, "monitored_application_id") ===
      contract.sources.approval.application &&
    Reflect.get(source, "source_id") === contract.sources.approval.source
  );
}

async function approvalSourceCompleteness(
  base: string,
  contract: Contract,
): Promise<SourceCompleteness | undefined> {
  const sources = await getJson(`${base}/v1/sources`);
  const rows = sources.body.items;
  if (!Array.isArray(rows)) {
    return undefined;
  }
  const row = rows
    .map(record)
    .find(
      (candidate) =>
        candidate.status === "recorded" &&
        isApprovalSource(contract, candidate.source),
    );
  if (row === undefined) {
    return undefined;
  }
  const completeness = record(row.completeness);
  return {
    sequenceEpoch: String(completeness.sequence_epoch),
    lastEmitted: String(completeness.last_emitted),
    completeThrough: String(completeness.complete_through),
  };
}

/** One `/v1/sources` row: which source, and its liveness status. */
export interface SourceLiveness {
  application: string;
  source: string;
  liveness: string;
}

/** Source liveness rows from `/v1/sources`. Empty when there are none. */
export async function sourceLiveness(base: string): Promise<SourceLiveness[]> {
  const sources = await getJson(`${base}/v1/sources`);
  const rows = sources.body.items;
  if (!Array.isArray(rows)) {
    return [];
  }
  return rows.map(record).map((row) => ({
    application: String(record(row.source).monitored_application_id),
    source: String(record(row.source).source_id),
    liveness:
      row.status === "recorded"
        ? String(record(row.liveness).status)
        : "not-recorded",
  }));
}

async function causalPredecessors(
  base: string,
  eventId: string,
): Promise<string[]> {
  const traces = await getJson(`${base}/v1/traces?data_class=tenant`);
  const traceItems = traces.body.items;
  if (!Array.isArray(traceItems)) {
    return [];
  }
  for (const trace of traceItems.map(record)) {
    const events = trace.events;
    if (!Array.isArray(events)) {
      continue;
    }
    for (const event of events.map(record)) {
      if (String(event.id).includes(eventId)) {
        const predecessors = event.causal_predecessors;
        return Array.isArray(predecessors) ? predecessors.map(String) : [];
      }
    }
  }
  return [];
}

// ---------------------------------------------------------------------------
// Primitives
// ---------------------------------------------------------------------------

export function action(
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

async function closeRoles(
  roles: RoleProc[],
  sequenceEpoch: string,
  filterEpoch: string,
  last: string,
  complete: string,
): Promise<number[][]> {
  const closes: number[][] = [];
  for (const app of roles) {
    const posted = await ask(app, {
      cmd: "completeness",
      sequenceEpoch,
      last,
      complete,
      filterEpoch,
    });
    closes.push(statuses(posted));
  }
  return closes;
}

/** Completeness from approval, broker and executor. Returns each status list. */
export function closeAll(
  s: BeatSession,
  sequenceEpoch: string,
  filterEpoch: string,
  last: string,
  complete: string,
): Promise<number[][]> {
  const { approval, broker, executor } = s.roles;
  return closeRoles(
    [approval, broker, executor],
    sequenceEpoch,
    filterEpoch,
    last,
    complete,
  );
}

/** Completeness from the approval, then the executor. */
export function closePair(
  s: BeatSession,
  sequenceEpoch: string,
  filterEpoch: string,
  last: string,
  complete: string,
): Promise<number[][]> {
  const { approval, executor } = s.roles;
  return closeRoles(
    [approval, executor],
    sequenceEpoch,
    filterEpoch,
    last,
    complete,
  );
}

/**
 * Waits for a Verdict matching `match`, then for `settle`. On timeout it
 * returns the last matching revision; it throws only if nothing matched.
 */
export async function waitForVerdict(
  base: string,
  match: (item: VerdictItem) => boolean,
  settle?: (item: VerdictItem) => boolean,
  wait: { attempts: number; intervalMs: number } = {
    attempts: 8,
    intervalMs: 100,
  },
): Promise<VerdictItem> {
  let last = "";
  let matched: VerdictItem | undefined;
  for (let attempt = 0; attempt < wait.attempts; attempt += 1) {
    const listed = await getJson(`${base}/v1/verdicts`);
    last = listed.text;
    const found = items(listed.body).find(match);
    if (found !== undefined) {
      matched = found;
      if (settle === undefined || settle(found)) {
        return found;
      }
    }
    await delay(wait.intervalMs);
  }
  if (matched !== undefined) {
    return matched;
  }
  throw new DriverError(`verdict did not appear: ${last}`);
}

export async function verdictById(
  base: string,
  id: string,
): Promise<VerdictItem> {
  const listed = await getJson(`${base}/v1/verdicts`);
  const found = items(listed.body).find((item) => item.id === id);
  if (found === undefined) {
    throw new DriverError(`missing verdict ${id}: ${listed.text}`);
  }
  return found;
}

export async function verdictDetail(
  base: string,
  id: string,
): Promise<Record<string, unknown>> {
  const detail = await getJson(`${base}/v1/verdicts/${encodeURIComponent(id)}`);
  if (detail.status !== 200) {
    throw new DriverError(
      `verdict detail ${id} returned ${String(detail.status)}: ${detail.text}`,
    );
  }
  return record(detail.body);
}

export async function snapshot(base: string): Promise<VerdictItem[]> {
  const listed = await getJson(`${base}/v1/verdicts`);
  return items(listed.body).sort((left, right) =>
    left.id.localeCompare(right.id),
  );
}

export async function waitForFilter(
  app: RoleProc,
  epoch: string,
): Promise<void> {
  for (let attempt = 0; attempt < 40; attempt += 1) {
    const body = await ask(app, { cmd: "filter" });
    if (body.epoch === epoch) {
      return;
    }
    await delay(50);
  }
  throw new DriverError(`the Probe did not receive Filter epoch ${epoch}`);
}

export async function waitForLog(
  logs: string[],
  needle: string,
): Promise<void> {
  for (let attempt = 0; attempt < 40; attempt += 1) {
    if (logs.join("").includes(needle)) {
      return;
    }
    await delay(50);
  }
  throw new DriverError(`log did not contain ${needle}: ${logs.join("")}`);
}

export function bundleContains(directory: string, needle: string): boolean {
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

export function proposeBody(contract: Contract, contractText: string): string {
  return JSON.stringify({
    pattern_id: contract.pattern_id,
    specification_id: contract.specification_id,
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

export function specification(
  body: Record<string, unknown>,
): Record<string, unknown> {
  const filter = record(body.filter);
  const specs = filter.specifications;
  if (!Array.isArray(specs) || specs.length === 0) {
    throw new DriverError(
      `filter has no Specification: ${JSON.stringify(body)}`,
    );
  }
  return record(specs[0]);
}

export function items(body: Record<string, unknown>): VerdictItem[] {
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

export function statuses(body: Record<string, unknown>): number[] {
  const results = body.results;
  if (!Array.isArray(results)) {
    throw new DriverError(
      `completeness did not return results: ${JSON.stringify(body)}`,
    );
  }
  return results.map((result) => Number(record(result).status));
}

function readContract(value: unknown): Contract {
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
    throw new DriverError(`contract ${key} must be a string`);
  }
  return value;
}

export function record(value: unknown): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new DriverError(`expected an object, got ${JSON.stringify(value)}`);
  }
  return Object.fromEntries(Object.entries(value));
}

function parseRecord(line: string): Record<string, unknown> {
  return record(JSON.parse(line));
}

export async function getJson(
  url: string,
): Promise<{ status: number; body: Record<string, unknown>; text: string }> {
  let timer: NodeJS.Timeout | undefined;
  const response = await Promise.race([
    fetch(url),
    new Promise<never>((_resolve, reject) => {
      timer = setTimeout(() => {
        reject(new DriverError(`GET ${url} timed out`));
      }, 8_000);
    }),
  ]).finally(() => clearTimeout(timer));
  const body = await response.text();
  return {
    status: response.status,
    text: body,
    body: body.length === 0 ? {} : record(JSON.parse(body)),
  };
}

export async function getText(
  url: string,
): Promise<{ status: number; body: string; contentType: string }> {
  const response = await fetch(url);
  return {
    status: response.status,
    body: await response.text(),
    contentType: response.headers.get("content-type") ?? "",
  };
}

export async function postJson(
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

export async function postRaw(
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

export function delay(ms: number): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, ms);
  });
}

export async function freePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => {
    server.listen(0, "127.0.0.1", () => resolve());
  });
  const address = server.address();
  if (address === null || typeof address === "string") {
    throw new DriverError("no port");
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
