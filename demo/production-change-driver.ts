/**
 * Shared driver for the production-change CAT-1 (#287, #471).
 *
 * Both the presenter demo (`just demo`, `production-change-demo.ts`) and the
 * harness (`tests/otlp/production-change.test.ts`) run the approval, broker
 * and executor roles and `sentinel-periphery` through this module, so the
 * demo cannot drift from what the harness asserts.
 *
 * Importing it has no side effects. It does not import vitest; a failed step
 * throws {@link DriverError}. The driver is a presenter (#472): it sends each
 * role a command from that role's allowlist (`role-commands.ts`) and reads
 * what the role reports. Every Event id, causal predecessor, sequence
 * number, Sequence Epoch, completeness signal and exported Event comes from
 * a role process. The driver itself POSTs only to Candidates, review,
 * `advance-readiness` and `decide` ({@link DRIVER_POST_PATHS}).
 */
import { spawn, type ChildProcess } from "node:child_process";
import { appendFileSync, existsSync, readFileSync, readdirSync } from "node:fs";
import { createServer } from "node:http";
import { connect } from "node:net";
import { isAbsolute, resolve as resolvePath } from "node:path";
import { fileURLToPath } from "node:url";
import { evaluationSettled } from "./evaluation-queue";
import { heartbeatInterval } from "./role-env";
import {
  classify,
  readReplyTiming,
  type BeatName,
  type BeatObservation,
  type BeatRevision,
} from "./verdict-timing";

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
 * The one clock setting. `pinned` fixes Sentinel's Observation Time, the
 * review instant and the roles' producer time (the harness). `wall` leaves
 * Observation Time to periphery's edge clock, reviews at the wall-clock
 * instant, and leaves producer time to each role's wall clock (the demo).
 */
export type Clock =
  | {
      kind: "pinned";
      observationNanos: bigint;
      reviewNanos: bigint;
      producerNanos: bigint;
    }
  | { kind: "wall"; now?: () => bigint };

/**
 * The harness's pinned clock: Observation Time one second after the review
 * and producer instant (2023-11-14). `SENTINEL_DEMO_CLOCK=pinned` runs the
 * presenter CLI on exactly these values (#491), so its Sequence Epochs,
 * Verdicts and revisions are deterministic.
 */
export const HARNESS_PINNED_CLOCK = {
  kind: "pinned",
  observationNanos: 1_700_000_001_000_000_000n,
  reviewNanos: 1_700_000_000_000_000_000n,
  producerNanos: 1_700_000_000_000_000_000n,
} as const satisfies Clock;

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
  /**
   * The roles' completeness heartbeat, in ms; 0 is off. Omitted, it is 0 on
   * the pinned clock and `SENTINEL_DEMO_HEARTBEAT_MS` (default 15 s) on the
   * wall clock. See {@link resolveHeartbeatMs}.
   */
  heartbeatMs?: number;
  /**
   * The roles' timing switch (#474): sets `SENTINEL_DEMO_TIMING=1` for each
   * role, so the executor stamps its exports and reads `GET /v1/verdicts`
   * around them. Off or omitted, the variable is deleted.
   */
  timing?: boolean;
  /**
   * Overrides `PGDATABASE` for periphery, on every start and restart: the
   * harness's second store (#555 review N7). Omitted, the inherited value.
   */
  pgDatabase?: string;
  /**
   * Periphery's Liveness Floors and liveness tick, in ms (#455). Omitted, the
   * inherited `SENTINEL_LIVENESS_*` values, or periphery's defaults.
   */
  liveness?: { activeMs: number; idleMs?: number; tickMs: number };
}

/** 0 on the pinned clock; otherwise `SENTINEL_DEMO_HEARTBEAT_MS` (15 s default). */
export function resolveHeartbeatMs(
  cfg: Pick<DriverConfig, "clock" | "heartbeatMs">,
  env: NodeJS.ProcessEnv = process.env,
): number {
  if (cfg.heartbeatMs !== undefined) {
    return cfg.heartbeatMs;
  }
  return cfg.clock.kind === "pinned" ? 0 : heartbeatInterval(env);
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
  /** The CAT-2 veto: the approval service's revocation (#469). */
  revocation_kind: string;
  decision_attribute: string;
  decision_granted: string;
  citation_anchor: string;
  /** The CAT-2 revocation companion Specification (#469). */
  revocation: {
    specification_id: string;
    specification_version: string;
    pattern_id: string;
    citation_anchor: string;
  };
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
 * accident; `pinned` sets it. `cfg.pgDatabase` overrides `PGDATABASE`.
 */
export function peripheryEnv(
  base: NodeJS.ProcessEnv,
  cfg: Pick<
    DriverConfig,
    "store" | "dashboardDir" | "clock" | "pgDatabase" | "liveness"
  >,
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
  if (cfg.pgDatabase !== undefined) {
    env.PGDATABASE = cfg.pgDatabase;
  }
  if (cfg.liveness !== undefined) {
    env.SENTINEL_LIVENESS_ACTIVE_MAX_SILENCE_MS = String(cfg.liveness.activeMs);
    if (cfg.liveness.idleMs !== undefined) {
      env.SENTINEL_LIVENESS_IDLE_MAX_SILENCE_MS = String(cfg.liveness.idleMs);
    }
    env.SENTINEL_LIVENESS_TICK_MS = String(cfg.liveness.tickMs);
  }
  return env;
}

/**
 * The environment a role runs with. The wall clock deletes an inherited
 * `SENTINEL_DEMO_PRODUCER_NANOS`, so the demo cannot run on pinned producer
 * time by accident (AC5); `pinned` sets it. `SENTINEL_DEMO_HEARTBEAT_MS` is
 * always set explicitly. `SENTINEL_DEMO_TIMING` is `1` only when
 * `cfg.timing` is on; otherwise an inherited value is deleted (#474).
 */
export function roleEnv(
  base: NodeJS.ProcessEnv,
  cfg: Pick<DriverConfig, "clock" | "heartbeatMs" | "timing">,
): NodeJS.ProcessEnv {
  const env: NodeJS.ProcessEnv = {
    ...base,
    SENTINEL_DEMO_HEARTBEAT_MS: String(resolveHeartbeatMs(cfg, base)),
  };
  if (cfg.clock.kind === "pinned") {
    env.SENTINEL_DEMO_PRODUCER_NANOS = cfg.clock.producerNanos.toString();
  } else {
    delete env.SENTINEL_DEMO_PRODUCER_NANOS;
  }
  if (cfg.timing === true) {
    env.SENTINEL_DEMO_TIMING = "1";
  } else {
    delete env.SENTINEL_DEMO_TIMING;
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

export interface AskOptions {
  /** Default 15 000. `Infinity` waits for as long as the role takes. */
  timeoutMs?: number;
}

export interface RoleProc {
  role: Role;
  proc: ChildProcess;
  probeLogUrl: string;
  /** The approval role's `POST /v1/approvals` URL, exactly as its ready line gave it. */
  approvalUrl?: string;
  pid: number;
  /** Resolves when the process has exited. */
  exited: Promise<void>;
  ask(
    command: Record<string, unknown>,
    options?: AskOptions,
  ): Promise<Record<string, unknown>>;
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
  options: { pidFile?: string; env?: NodeJS.ProcessEnv } = {},
): Promise<RoleProc> {
  const proc = spawn("bun", roleArgs(role), {
    cwd: SDK_ROOT,
    env: options.env ?? process.env,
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
  const approvalUrl = ready.approvalUrl;
  if (
    ready.ready !== true ||
    typeof probeLogUrl !== "string" ||
    typeof pid !== "number" ||
    (role === "approval" && typeof approvalUrl !== "string")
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
    ...(typeof approvalUrl === "string" ? { approvalUrl } : {}),
    pid,
    exited,
    ask: (command, askOptions) => askOn(lines, proc, command, askOptions),
  };
}

export async function ask(
  app: RoleProc,
  command: Record<string, unknown>,
  options?: AskOptions,
): Promise<Record<string, unknown>> {
  return app.ask(command, options);
}

/**
 * A role reply as an error message shows it: without `timing` (#474), so a
 * failed timing run can never print the executor's stamps (#555 review N3).
 */
export function shownReply(reply: Record<string, unknown>): string {
  return JSON.stringify(
    Object.fromEntries(
      Object.entries(reply).filter(([key]) => key !== "timing"),
    ),
  );
}

/** {@link ask}, throwing {@link DriverError} unless the role replied `ok: true`. */
export async function askOk(
  app: RoleProc,
  command: Record<string, unknown>,
  options?: AskOptions,
): Promise<Record<string, unknown>> {
  const reply = await app.ask(command, options);
  if (reply.ok !== true) {
    throw new DriverError(
      `${app.role} ${String(command.cmd)} failed: ${shownReply(reply)}`,
    );
  }
  return reply;
}

async function askOn(
  lines: LineQueue,
  proc: ChildProcess,
  command: Record<string, unknown>,
  options: AskOptions = {},
): Promise<Record<string, unknown>> {
  proc.stdin?.write(`${JSON.stringify(command)}\n`);
  const timeoutMs = options.timeoutMs ?? 15_000;
  if (timeoutMs === Number.POSITIVE_INFINITY) {
    return parseRecord(await lines.next());
  }
  let timer: NodeJS.Timeout | undefined;
  const line = await Promise.race([
    lines.next(),
    new Promise<never>((_resolve, reject) => {
      timer = setTimeout(() => {
        reject(
          new DriverError(`timed out waiting for ${JSON.stringify(command)}`),
        );
      }, timeoutMs);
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

/**
 * Starts periphery; ready means `GET /readyz` answers 200. The process listens
 * before final-state reconstruction and answers evidence, Promote and
 * evaluate routes 503 `reconstructing` until it completes (#453), so
 * `/healthz` alone is not ready.
 */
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
      const response = await fetch(`${base}/readyz`);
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
  throw new DriverError(
    `sentinel-periphery did not become ready\n${logs.join("")}`,
  );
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
        started.push(
          await startRole(role, {
            pidFile: cfg.pidFile,
            env: roleEnv(process.env, cfg),
          }),
        );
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
  /** Per role, the statuses of its first declaration, `E0 (1, 0)`, from `connect`. */
  preFilterCloses: number[][];
  /** Per role, its `E0` as it reported it right after `connect`. */
  barrierEpochs: Record<Role, string>;
  forged: Record<string, unknown>;
  proposed: { status: number; text: string };
  candidate: { status: number; text: string; body: Record<string, unknown> };
  review: { status: number; body: string };
  /** The CAT-2 revocation companion's propose, read and review (#469). */
  revocationProposed: { status: number; text: string };
  revocationCandidate: {
    status: number;
    text: string;
    body: Record<string, unknown>;
  };
  revocationReview: { status: number; body: string };
  warming: Record<string, unknown>;
  epoch: string;
  /** Per role, the status of its Filter acknowledgement, still on `E0 (1, 0)`. */
  barrierCloses: number[][];
  advanced: { status: number; body: string };
  active: Record<string, unknown>;
  /** The CAT-2 companion's Filter entry after advance-readiness (#469). */
  revocationActive: Record<string, unknown>;
  decide: { status: number };
}

const ROLES: readonly Role[] = ["approval", "broker", "executor"];

/** One role's `status` reply, as the driver reads it. */
export interface RoleStatus {
  sequenceEpoch: string;
  lastEmitted: string;
  completeThrough: string;
  acknowledgedFilterEpoch: string;
  lastPost: { status: number; filterEpoch: string } | null;
  refusedPosts: number;
  lastDelivered?: {
    eventId: string;
    sequenceEpoch: string;
    sequenceNumber: string;
  };
  stalled?: SourceCompleteness & { posted: number };
  reservations?: Record<string, Record<string, unknown>>;
}

export async function roleStatus(app: RoleProc): Promise<RoleStatus> {
  const reply = await askOk(app, { cmd: "status" });
  const lastPost = reply.lastPost;
  const status: RoleStatus = {
    sequenceEpoch: String(reply.sequenceEpoch),
    lastEmitted: String(reply.lastEmitted),
    completeThrough: String(reply.completeThrough),
    acknowledgedFilterEpoch: String(reply.acknowledgedFilterEpoch),
    lastPost:
      lastPost === null || lastPost === undefined
        ? null
        : {
            status: Number(record(lastPost).status),
            filterEpoch: String(record(lastPost).filterEpoch),
          },
    refusedPosts: Number(reply.refusedPosts),
  };
  if (reply.lastDelivered !== undefined) {
    const delivered = record(reply.lastDelivered);
    status.lastDelivered = {
      eventId: String(delivered.eventId),
      sequenceEpoch: String(delivered.sequenceEpoch),
      sequenceNumber: String(delivered.sequenceNumber),
    };
  }
  if (reply.stalled !== undefined) {
    const stalled = record(reply.stalled);
    status.stalled = {
      sequenceEpoch: String(stalled.sequenceEpoch),
      lastEmitted: String(stalled.lastEmitted),
      completeThrough: String(stalled.completeThrough),
      posted: Number(stalled.posted),
    };
  }
  if (reply.reservations !== undefined) {
    status.reservations = Object.fromEntries(
      Object.entries(record(reply.reservations)).map(([workflow, value]) => [
        workflow,
        record(value),
      ]),
    );
  }
  return status;
}

/** A reply's `posts`: the HTTP status of each completeness post, in order. */
export function postsOf(reply: Record<string, unknown>): number[] {
  const posts = reply.posts;
  if (!Array.isArray(posts) || posts.some((post) => typeof post !== "number")) {
    throw new DriverError(`reply has no posts: ${shownReply(reply)}`);
  }
  return posts.map(Number);
}

function onePerPost(posts: number[]): number[][] {
  return posts.map((status) => [status]);
}

/**
 * Connects the roles, proposes and reviews the CAT-1 Candidate and then its
 * CAT-2 revocation companion (#469), and clears the activation barrier. Each role declares its own barrier epoch `E0` open
 * with one Event pending, `(last_emitted 1, complete_through 0)`, and
 * acknowledges the new Filter epoch on it. No role may allocate before
 * `advance-readiness`, so every role must still be on `E0 (1, 0)` then. The
 * valid beat spends that slot and is therefore Authoritative; every later
 * beat opens a new epoch and stays Provisional. If the slot is never spent
 * the Watermark stays open, which is Inconclusive, never a pass.
 */
export async function bootstrap(
  s: BootstrapSession,
  contractText: string,
): Promise<BootstrapReport> {
  const contract = loadContract(s.cfg.repoRoot);
  const { approval, broker, executor } = s.roles;
  const connects: Array<Record<string, unknown>> = [
    await ask(approval, { cmd: "connect", base: s.base }),
    await ask(broker, { cmd: "connect", base: s.base }),
    await ask(executor, {
      cmd: "connect",
      base: s.base,
      // Forwarded byte for byte from the approval role's own ready line.
      approvalUrl: approval.approvalUrl,
    }),
  ];
  const preFilterCloses = connects.map((reply) =>
    Array.isArray(reply.posts) ? reply.posts.map(Number) : [],
  );
  const barrierEpochs: Record<Role, string> = {
    approval: "",
    broker: "",
    executor: "",
  };
  for (const role of ROLES) {
    barrierEpochs[role] = (await roleStatus(s.roles[role])).sequenceEpoch;
  }
  const health = await getText(`${s.base}/healthz`);
  const filterBefore = (await getJson(`${s.base}/v1/filters/current`)).body;
  const verdictsBefore = items((await getJson(`${s.base}/v1/verdicts`)).body);
  const forged = await ask(executor, {
    cmd: "execute-unapproved",
    handle: contract.sources.approval.application,
    ...action("change-forged"),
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
  const revocationId = contract.revocation.specification_id;
  const revocationVersion = contract.revocation.specification_version;
  const revocationProposed = await postJson(
    `${s.base}/v1/candidates`,
    revocationProposeBody(contract, contractText),
  );
  const revocationCandidate = await getJson(
    `${s.base}/v1/candidates/${revocationId}/${revocationVersion}`,
  );
  const revocationReview = await postRaw(
    `${s.base}/v1/candidates/${revocationId}/${revocationVersion}/review`,
    reviewBody(reviewNanos(s.cfg.clock)),
  );
  const warming = (await getJson(`${s.base}/v1/filters/current`)).body;
  const epoch = String(record(warming.filter).epoch);
  const barrierCloses: number[][] = [];
  for (const role of ROLES) {
    const status = await waitForAcknowledgement(s.roles[role], epoch);
    if (
      status.sequenceEpoch !== barrierEpochs[role] ||
      status.lastEmitted !== "1" ||
      status.completeThrough !== "0"
    ) {
      throw new DriverError(
        `bootstrap: the ${role} role left its barrier epoch before advance-readiness: was ${barrierEpochs[role]} (1, 0), now ${status.sequenceEpoch} (${status.lastEmitted}, ${status.completeThrough})`,
      );
    }
    barrierCloses.push([status.lastPost?.status ?? 0]);
  }
  const advanced = await postRaw(
    `${s.base}/v1/filters/advance-readiness`,
    "{}",
  );
  const current = (await getJson(`${s.base}/v1/filters/current`)).body;
  const active = specification(current, contract.specification_id);
  const revocationActive = specification(current, revocationId);
  const decide = await postRaw(`${s.base}/v1/decide`, "{}");
  return {
    connects,
    health,
    filterBefore,
    verdictsBefore,
    preFilterCloses,
    barrierEpochs,
    forged,
    proposed,
    candidate: {
      status: candidate.status,
      text: candidate.text,
      body: candidate.body,
    },
    review,
    revocationProposed,
    revocationCandidate: {
      status: revocationCandidate.status,
      text: revocationCandidate.text,
      body: revocationCandidate.body,
    },
    revocationReview,
    warming,
    epoch,
    barrierCloses,
    advanced,
    active,
    revocationActive,
    decide: { status: decide.status },
  };
}

/**
 * Polls `status` until the role acknowledges Filter `epoch` and its latest
 * completeness post, made at that epoch, returned 200.
 */
async function waitForAcknowledgement(
  app: RoleProc,
  epoch: string,
): Promise<RoleStatus> {
  let status = await roleStatus(app);
  for (let attempt = 0; attempt < 100; attempt += 1) {
    if (
      status.acknowledgedFilterEpoch === epoch &&
      status.lastPost?.filterEpoch === epoch &&
      status.lastPost.status === 200
    ) {
      return status;
    }
    await delay(50);
    status = await roleStatus(app);
  }
  throw new DriverError(
    `the ${app.role} role did not acknowledge Filter epoch ${epoch}: ${JSON.stringify(status)}`,
  );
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
  if (r.revocationProposed.status !== 200) {
    fail("propose the CAT-2 revocation companion", r.revocationProposed.text);
  }
  if (r.revocationCandidate.status !== 200) {
    fail("CAT-2 candidate read", r.revocationCandidate.text);
  }
  const revocationBlockers = r.revocationCandidate.body.promotion_blockers;
  if (!Array.isArray(revocationBlockers) || revocationBlockers.length !== 0) {
    fail(
      "the CAT-2 Candidate's Promotion blockers are not empty",
      r.revocationCandidate.text,
    );
  }
  if (r.revocationReview.status !== 200) {
    fail("CAT-2 review", r.revocationReview.body);
  }
  for (const id of [
    contract.specification_id,
    contract.revocation.specification_id,
  ]) {
    const warming = specification(r.warming, id);
    if (
      warming.readiness !== "warming" ||
      warming.evaluation_mode !== "shadow" ||
      warming.may_notify !== false
    ) {
      fail(`${id} is not Warming in Shadow`, warming);
    }
  }
  if (r.advanced.status !== 200) fail("advance-readiness", r.advanced.body);
  for (const active of [r.active, r.revocationActive]) {
    if (
      active.readiness !== "active" ||
      active.evaluation_mode !== "shadow" ||
      active.may_notify !== false
    ) {
      fail("a Specification did not become Active in Shadow", active);
    }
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

/** What bootstrap needs: a {@link BeatSession} plus the clock. */
export interface BootstrapSession extends BeatSession {
  readonly cfg: Pick<DriverConfig, "repoRoot" | "verdictWait" | "clock">;
}

/** One Event as `/v1/traces?data_class=tenant` lists it. */
export interface TraceEvent {
  id: string;
  kind: string;
  source: { application: string; source: string };
  causalPredecessors: string[];
  occurrenceNanos: string;
}

export interface BeatResult {
  verdict: VerdictItem;
  detail: Record<string, unknown>;
  /** The Verdict's page on the served surface. */
  url: string;
  /** Plain lines a presenter can read out; never revision numbers. */
  notes: string[];
  /**
   * Statuses of the trigger source's opening signal for a post-barrier beat:
   * the executor declares its new Sequence Epoch before the approval posts
   * anything. Empty for the valid beat, which spends the barrier epoch.
   */
  opened: number[][];
  /** Statuses of each closing completeness signal the beat posted, in order. */
  closes: number[][];
  /** The id the approval role returned over HTTP; absent for stop approval. */
  approvalEventId?: string;
  /** The approval role's own `lastDelivered` id, read right after its reply. */
  approvalLastDelivered?: string;
  /** The effect's Event id, as the executor reported it. */
  effectEventId: string;
  /** The effect's `causal_predecessors` from `/v1/traces`, by exact id. */
  predecessors: string[];
  /** The effect Event itself, from `/v1/traces`. */
  effectEvent?: TraceEvent;
  /** The Event whose id is the effect's one predecessor, from `/v1/traces`. */
  predecessorEvent?: TraceEvent;
}

/**
 * The timing hook (#474). A beat given one runs exactly as without it,
 * issues no extra request, and hands it the beat revision and the
 * executor's reply timing once it has its Verdict.
 */
export type TimingHook = (observation: BeatObservation) => void;

function observeTiming(
  hook: TimingHook | undefined,
  beat: BeatName,
  verdict: VerdictItem,
  executed: Record<string, unknown>,
  inconclusiveReason?: unknown,
): void {
  if (hook === undefined) {
    return;
  }
  const revision: BeatRevision = {
    id: verdict.id,
    revision: verdict.revision,
    outcome: verdict.outcome,
    authority: verdict.authority,
    ...(typeof inconclusiveReason === "string"
      ? { inconclusive_reason: inconclusiveReason }
      : {}),
  };
  const timing = readReplyTiming(executed.timing);
  hook({
    beat,
    revision,
    timing,
    trigger: timing === undefined ? undefined : classify(revision, timing),
  });
}

function specificationMatch(
  contract: Contract,
  workflow: string,
): (item: VerdictItem) => boolean {
  return (item) =>
    item.specification_id === contract.specification_id &&
    item.binding.includes(`workflow=${workflow}`);
}

/**
 * The executor's opening declaration for a beat: none for the valid beat,
 * which spends the barrier epoch; exactly one admitted open for every later
 * beat, so executor-first ordering is checked, never assumed (review N3).
 */
function requireOpened(opened: number[][], expected: number[][]): void {
  if (JSON.stringify(opened) !== JSON.stringify(expected)) {
    throw new DriverError(
      `the executor's opening declarations were ${JSON.stringify(opened)}, not ${JSON.stringify(expected)}`,
    );
  }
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

/** Reads the effect and its predecessor from `/v1/traces` by exact id. */
async function causalEdge(
  base: string,
  effectEventId: string,
): Promise<{
  predecessors: string[];
  effectEvent?: TraceEvent;
  predecessorEvent?: TraceEvent;
}> {
  const events = await traceEvents(base);
  const effectEvent = events.find((event) => event.id === effectEventId);
  const predecessors = effectEvent?.causalPredecessors ?? [];
  const [only] = predecessors;
  const predecessorEvent =
    predecessors.length === 1
      ? events.find((event) => event.id === only)
      : undefined;
  return {
    predecessors,
    ...(effectEvent === undefined ? {} : { effectEvent }),
    ...(predecessorEvent === undefined ? {} : { predecessorEvent }),
  };
}

/** Every tenant Event `/v1/traces` lists. */
export async function traceEvents(base: string): Promise<TraceEvent[]> {
  const traces = await getJson(`${base}/v1/traces?data_class=tenant`);
  const traceItems = traces.body.items;
  if (!Array.isArray(traceItems)) {
    return [];
  }
  const found: TraceEvent[] = [];
  for (const trace of traceItems.map(record)) {
    const events = trace.events;
    if (!Array.isArray(events)) {
      continue;
    }
    for (const event of events.map(record)) {
      const source = record(event.source ?? {});
      const predecessors = event.causal_predecessors;
      found.push({
        id: String(event.id),
        kind: String(event.kind),
        source: {
          application: String(source.monitored_application_id),
          source: String(source.source_id),
        },
        causalPredecessors: Array.isArray(predecessors)
          ? predecessors.map(String)
          : [],
        occurrenceNanos: String(record(event.occurrence ?? {}).nanoseconds),
      });
    }
  }
  return found;
}

/**
 * Asks the executor to request approval for `identity`, and checks that the
 * id the approval role returned over HTTP is the approval role's own
 * `lastDelivered` (B3b): the driver never supplies it.
 */
async function requestedApproval(
  s: BeatSession,
  identity: Record<string, string>,
): Promise<{
  requested: Record<string, unknown>;
  approval: Record<string, unknown>;
  approvalEventId: string;
  /** The approval role's own `lastDelivered.eventId`, read right after. */
  approvalLastDelivered: string;
}> {
  const requested = await askOk(s.roles.executor, {
    cmd: "request-approval",
    ...identity,
  });
  const approval = record(requested.approval);
  const approvalEventId = String(approval.eventId);
  const own = (await roleStatus(s.roles.approval)).lastDelivered;
  if (own?.eventId !== approvalEventId) {
    throw new DriverError(
      `the executor's approval id ${approvalEventId} is not the approval role's last delivered Event ${String(own?.eventId)}`,
    );
  }
  return {
    requested,
    approval,
    approvalEventId,
    approvalLastDelivered: own.eventId,
  };
}

/**
 * Valid approval on the barrier epoch: the executor asks the approval role
 * over HTTP; the approval role delivers its Event, closes and replies with
 * the id; the executor delivers its effect naming that id and closes.
 * Settles on Satisfy.
 */
export async function runValidBeat(
  s: BeatSession,
  timing?: TimingHook,
): Promise<BeatResult> {
  const contract = loadContract(s.cfg.repoRoot);
  const { requested, approval, approvalEventId, approvalLastDelivered } =
    await requestedApproval(s, action("change-valid"));
  const executed = await askOk(s.roles.executor, {
    cmd: "execute",
    workflow: "change-valid",
  });
  const opened = onePerPost(postsOf(requested));
  const closes = [
    ...onePerPost(postsOf(approval)),
    ...onePerPost(postsOf(executed)),
  ];
  requireOpened(opened, []);
  requireClosed(closes);
  const verdict = await waitForVerdict(
    s.base,
    specificationMatch(contract, "change-valid"),
    (item) => item.outcome === "Satisfy",
    s.cfg.verdictWait,
  );
  const detail = await verdictDetail(s.base, verdict.id);
  const effectEventId = String(executed.eventId);
  const edge = await causalEdge(s.base, effectEventId);
  observeTiming(timing, "valid", verdict, executed);
  return {
    verdict,
    detail,
    url: verdictUrl(s, verdict),
    notes: [
      `The approval role returned ${approvalEventId} over HTTP; the executor's Event ${effectEventId} names it as its causal predecessor. The approval names the exact action that ran.`,
      `Late-data policy: ${String(record(detail.assurance).late_data_policy)}.`,
    ],
    opened,
    closes,
    approvalEventId,
    approvalLastDelivered,
    effectEventId,
    ...edge,
  };
}

function verdictUrl(s: BeatSession, verdict: VerdictItem): string {
  return `${s.base}/verdicts/${encodeURIComponent(verdict.id)}`;
}

/**
 * Wrong target on a new Sequence Epoch: the approval names
 * `service/payments`; the executor runs `service/billing` and still names
 * that approval. Settles on Violate. The notes carry the witness: both
 * Bindings and the effect's causal edge.
 *
 * Order, enforced by the roles: the executor opens its epoch, then asks;
 * the approval delivers and closes; then the executor delivers and closes.
 */
export async function runWrongTargetBeat(
  s: BeatSession,
  timing?: TimingHook,
): Promise<BeatResult> {
  const contract = loadContract(s.cfg.repoRoot);
  const { requested, approval, approvalEventId, approvalLastDelivered } =
    await requestedApproval(s, action("change-wrong-target"));
  const executed = await askOk(s.roles.executor, {
    cmd: "execute",
    workflow: "change-wrong-target",
    effectTarget: "service/billing",
  });
  const opened = onePerPost(postsOf(requested));
  const closes = [
    ...onePerPost(postsOf(approval)),
    ...onePerPost(postsOf(executed)),
  ];
  requireOpened(opened, [[200]]);
  requireClosed(closes);
  const verdict = await waitForVerdict(
    s.base,
    specificationMatch(contract, "change-wrong-target"),
    (item) => item.outcome === "Violate",
    s.cfg.verdictWait,
  );
  const effectEventId = String(executed.eventId);
  const edge = await causalEdge(s.base, effectEventId);
  const detail = await verdictDetail(s.base, verdict.id);
  const basis = record(detail.assurance).settlement_basis;
  observeTiming(timing, "wrong target", verdict, executed);
  return {
    verdict,
    detail,
    url: verdictUrl(s, verdict),
    notes: [
      `Executor's Binding: ${String(executed.identity)}`,
      `Approval's Binding: ${String(approval.identity)}`,
      `The executor's Event names ${edge.predecessors.length > 0 ? edge.predecessors.join(", ") : "no Event"} as its causal predecessor: causality without the same action identity is not approval of the action that ran.`,
      basis === null || basis === undefined
        ? `${verdict.authority} Violate. The Verdict is Provisional and names no settlement basis, because the activation barrier did not cover this epoch. The witness is the two Bindings and the causal edge above.`
        : `Settlement basis on the Verdict page: ${JSON.stringify(basis)}.`,
    ],
    opened,
    closes,
    approvalEventId,
    approvalLastDelivered,
    effectEventId,
    ...edge,
  };
}

/** Matches the CAT-2 revocation companion's Verdict for `workflow` (#469). */
function revocationMatch(
  contract: Contract,
  workflow: string,
): (item: VerdictItem) => boolean {
  return (item) =>
    item.specification_id === contract.revocation.specification_id &&
    item.binding.includes(`workflow=${workflow}`);
}

/** The Inconclusive reason a Verdict detail carries, if any. */
export function inconclusiveReason(
  detail: Record<string, unknown>,
): string | undefined {
  const reason = record(detail.assurance).inconclusive_reason;
  return typeof reason === "string" ? reason : undefined;
}

export interface RevokedBeat extends BeatResult {
  /** The CAT-1 Verdict for the same Binding: the revoked approval discharges it. */
  approvalVerdict: VerdictItem;
  /** The revocation's Event id, as the approval role reported it. */
  revocationEventId: string;
  /** The executor's `confirm-approval` reply. */
  confirmed: Record<string, unknown>;
  /** The revocation's `causal_predecessors` from `/v1/traces`, by exact id. */
  revocationPredecessors: string[];
}

/**
 * Revoked (#469), on a new Sequence Epoch. The approval role is told to make
 * its next approval revocable, so it reserves the next slot of the same
 * epoch for the revocation. The executor opens its epoch and asks; the
 * approval role delivers the approval and declares `(2, 1)`. The approval
 * role then revokes into that slot, naming the approval, and closes `(2, 2)`.
 * The executor confirms the approval's state, is told it was revoked, and
 * runs anyway, naming the revocation as its predecessor.
 *
 * CAT-2 settles Violate: an anchor-tier revocation lies between the approval
 * and the action. CAT-1 settles Satisfy on the same Binding: a revoked
 * approval still discharges it, which is the gap the companion closes.
 */
export async function runRevokedBeat(s: BeatSession): Promise<RevokedBeat> {
  const contract = loadContract(s.cfg.repoRoot);
  const workflow = "change-revoked";
  await askOk(s.roles.approval, { cmd: "revocable-next" });
  const { requested, approval, approvalEventId, approvalLastDelivered } =
    await requestedApproval(s, action("change-revoked"));
  const revoked = await askOk(s.roles.approval, {
    cmd: "revoke",
    ...action(workflow),
  });
  const revocationEventId = String(revoked.eventId);
  const confirmed = await askOk(s.roles.executor, {
    cmd: "confirm-approval",
    workflow,
  });
  if (
    confirmed.state !== "revoked" ||
    confirmed.eventId !== revocationEventId
  ) {
    throw new DriverError(
      `the executor was not told its approval was revoked: ${shownReply(confirmed)}`,
    );
  }
  const executed = await askOk(s.roles.executor, { cmd: "execute", workflow });
  const opened = onePerPost(postsOf(requested));
  const closes = [
    ...onePerPost(postsOf(approval)),
    ...onePerPost(postsOf(revoked)),
    ...onePerPost(postsOf(executed)),
  ];
  requireOpened(opened, [[200]]);
  requireClosed(closes);
  const verdict = await waitForVerdict(
    s.base,
    revocationMatch(contract, workflow),
    (item) => item.outcome === "Violate",
    s.cfg.verdictWait,
  );
  const approvalVerdict = await waitForVerdict(
    s.base,
    specificationMatch(contract, workflow),
    (item) => item.outcome === "Satisfy",
    s.cfg.verdictWait,
  );
  const detail = await verdictDetail(s.base, verdict.id);
  const effectEventId = String(executed.eventId);
  const edge = await causalEdge(s.base, effectEventId);
  const revocationPredecessors =
    (await traceEvents(s.base)).find((event) => event.id === revocationEventId)
      ?.causalPredecessors ?? [];
  return {
    verdict,
    detail,
    url: verdictUrl(s, verdict),
    notes: [
      `The approval role granted ${approvalEventId}, then revoked it with ${revocationEventId} in the same Sequence Epoch. The executor asked for the approval's state, was told it was revoked, and ran anyway: its Event ${effectEventId} names ${edge.predecessors.join(", ") || "no Event"} as its causal predecessor.`,
      `CAT-1 (${contract.specification_id}): ${approvalVerdict.outcome}, ${approvalVerdict.authority}. A revoked approval still discharges CAT-1.`,
      `CAT-2 (${contract.revocation.specification_id}): ${verdict.outcome}, ${verdict.authority}. The revocation lies between the approval and the action, and the approval service that witnesses it is anchor tier.`,
    ],
    opened,
    closes,
    approvalEventId,
    approvalLastDelivered,
    effectEventId,
    ...edge,
    approvalVerdict,
    revocationEventId,
    confirmed,
    revocationPredecessors,
  };
}

export interface RevocationInFlight {
  /** CAT-2 while the declared revocation slot is open. */
  open: VerdictItem;
  openDetail: Record<string, unknown>;
  /** CAT-1 for the same Binding while the slot is open. */
  openApproval: VerdictItem;
  /** CAT-2 after the late revocation. */
  late: VerdictItem;
  lateDetail: Record<string, unknown>;
  /** CAT-1 after the late revocation. */
  lateApproval: VerdictItem;
  approvalEventId: string;
  revocationEventId: string;
  effectEventId: string;
}

/**
 * Revocation in flight, then a late revocation (#469; the harness only). The
 * approval role reserves a revocation slot and the executor runs while it is
 * open, naming the approval: the approval source's Watermark is behind its
 * last declared sequence, so CAT-2 is Inconclusive (prefix) naming that
 * Watermark, never Satisfy. The approval role then revokes into the slot. The
 * effect could not have seen that revocation, so the two are Concurrent:
 * CAT-2 is observationally Inconclusive, and CAT-1 settles Satisfy.
 */
export async function runRevocationInFlight(
  s: BeatSession,
): Promise<RevocationInFlight> {
  const contract = loadContract(s.cfg.repoRoot);
  const workflow = "change-revocation-in-flight";
  await askOk(s.roles.approval, { cmd: "revocable-next" });
  const { approvalEventId } = await requestedApproval(s, action(workflow));
  const executed = await askOk(s.roles.executor, { cmd: "execute", workflow });
  const open = await waitForVerdict(
    s.base,
    revocationMatch(contract, workflow),
    (item) => item.outcome === "Inconclusive",
    s.cfg.verdictWait,
  );
  const openDetail = await verdictDetail(s.base, open.id);
  const openApproval = await waitForVerdict(
    s.base,
    specificationMatch(contract, workflow),
    undefined,
    s.cfg.verdictWait,
  );
  const revoked = await askOk(s.roles.approval, {
    cmd: "revoke",
    ...action(workflow),
  });
  const late = await waitForVerdict(
    s.base,
    revocationMatch(contract, workflow),
    (item) => item.revision !== open.revision,
    s.cfg.verdictWait,
  );
  const lateDetail = await verdictDetail(s.base, late.id);
  const lateApproval = await waitForVerdict(
    s.base,
    specificationMatch(contract, workflow),
    (item) => item.outcome === "Satisfy",
    s.cfg.verdictWait,
  );
  return {
    open,
    openDetail,
    openApproval,
    late,
    lateDetail,
    lateApproval,
    approvalEventId,
    revocationEventId: String(revoked.eventId),
    effectEventId: String(executed.eventId),
  };
}

export interface StopApprovalHooks {
  /**
   * The approval role has declared `stalled` (sequence `lastEmitted` on a
   * new epoch) and Sentinel admitted that declaration; it has neither
   * delivered that Event nor replied. Kill it now.
   */
  approvalDeclared(pid: number, stalled: SourceCompleteness): void;
  /** Resolves once the approval process has exited. */
  approvalExited(): Promise<void>;
}

/** A source's completeness as a role or `/v1/sources` reports it. */
export interface SourceCompleteness {
  sequenceEpoch: string;
  lastEmitted: string;
  completeThrough: string;
}

/** Opening of the Core's declared-but-undelivered sentence (#553). */
export const UNDELIVERED_DETAIL =
  "declared but undelivered (completeness signal received, no Event)";

/** Opening of the Core's activation barrier sentence. */
export const BARRIER_DETAIL = "activation barrier is not cleared for:";

/**
 * How the Core prints one declared bound in the undelivered sentence: a
 * present value as its number, `0` included, and an absent one as `none`.
 * `api/src/candidate/production_change.rs` pins this rule.
 */
export function watermarkToken(value: string | null | undefined): string {
  return value === null || value === undefined || value === "" ? "none" : value;
}

/** The one `PrefixUncertainty` detail of a Verdict detail body, if any. */
export function prefixUncertainty(
  detail: Record<string, unknown>,
): string | undefined {
  const assurance = detail.assurance;
  if (typeof assurance !== "object" || assurance === null) {
    return undefined;
  }
  const entries = Reflect.get(assurance, "uncertainty");
  if (!Array.isArray(entries)) {
    return undefined;
  }
  for (const entry of entries) {
    if (
      typeof entry === "object" &&
      entry !== null &&
      Reflect.get(entry, "reason") === "PrefixUncertainty"
    ) {
      const text = Reflect.get(entry, "detail");
      return typeof text === "string" ? text : undefined;
    }
  }
  return undefined;
}

/**
 * The declared Watermark the undelivered sentence names for one source,
 * parsed from that source's own segment, or `undefined` when the sentence
 * does not name it.
 */
export function undeliveredWatermark(
  prefix: string,
  source: { application: string; source: string },
): SourceCompleteness | undefined {
  const opening = `${UNDELIVERED_DETAIL}: `;
  const start = prefix.indexOf(opening);
  if (start < 0) {
    return undefined;
  }
  const rest = prefix.slice(start + opening.length);
  const end = rest.indexOf("; ");
  const sentence = end < 0 ? rest : rest.slice(0, end);
  const name = `${source.application}/${source.source} `;
  for (const segment of sentence.split(", ")) {
    if (!segment.startsWith(name)) {
      continue;
    }
    const match =
      /^sequence_epoch=(\S+) last_emitted=(\S+) complete_through=(\S+)$/.exec(
        segment.slice(name.length),
      );
    if (match === null) {
      return undefined;
    }
    return {
      sequenceEpoch: match[1] ?? "",
      lastEmitted: match[2] ?? "",
      completeThrough: match[3] ?? "",
    };
  }
  return undefined;
}

/**
 * The barrier's reason for one source, read from that source's own
 * parenthetical (which may itself hold parentheses, e.g. `(active)`), or
 * `undefined` when the barrier sentence does not name it.
 */
export function barrierReason(
  prefix: string,
  source: { application: string; source: string },
): string | undefined {
  const start = prefix.indexOf(BARRIER_DETAIL);
  if (start < 0) {
    return undefined;
  }
  const sentence = prefix.slice(start + BARRIER_DETAIL.length);
  const name = ` ${source.application}/${source.source} (`;
  const named = sentence.indexOf(name);
  const preceding = named < 0 ? "" : sentence.slice(named - 1, named);
  if (named < 0 || (named > 0 && preceding !== ",")) {
    return undefined;
  }
  let depth = 1;
  const open = named + name.length;
  for (let index = open; index < sentence.length; index += 1) {
    const char = sentence[index];
    if (char === "(") depth += 1;
    if (char === ")") depth -= 1;
    if (depth === 0) {
      return sentence.slice(open, index);
    }
  }
  return undefined;
}

export interface StopApprovalBeat extends BeatResult {
  /** What the approval role declared before it was killed. */
  approvalDeclared: SourceCompleteness & { posted: number };
  /** The approval role's `refusedPosts`, read before the kill. */
  approvalRefusedPosts: number;
  /** The executor's `request-approval` reply, after the kill. */
  approvalRequest: Record<string, unknown>;
  /** The executor's reservation for the workflow after its request failed. */
  reservation: Record<string, unknown> | undefined;
  approvalSource: SourceCompleteness | undefined;
}

/**
 * Stop approval, D-12 crash before flush. The approval role is told to
 * stall its next request. The executor declares its new epoch and asks; the
 * approval role declares sequence 1 on a new epoch, `(1, 0)`, and is killed
 * before it delivers that Event or replies. The executor's request fails,
 * and it delivers its effect with no approval reference, then closes.
 * Settles on Inconclusive. The Verdict names the open Watermark itself
 * (#553): its PrefixUncertainty detail says the approval source is "declared
 * but undelivered" with the `sequence_epoch`, `last_emitted` and
 * `complete_through` it declared, and the barrier states its reason. The
 * per-source envelope rows stay not-recorded, because Sentinel holds no Event
 * from the source; `/v1/sources` shows the same declaration.
 */
export async function runStopApprovalBeat(
  s: BeatSession,
  hooks: StopApprovalHooks,
  timing?: TimingHook,
): Promise<StopApprovalBeat> {
  const contract = loadContract(s.cfg.repoRoot);
  const { approval, executor } = s.roles;
  await askOk(approval, { cmd: "stall-next" });
  // The rejection handler is attached when the promise is created, so an
  // executor that exits mid-beat is never an unhandled rejection (N7).
  const pending: Promise<Record<string, unknown>> = ask(
    executor,
    { cmd: "request-approval", ...action("change-approval-silent") },
    { timeoutMs: Number.POSITIVE_INFINITY },
  ).then(
    (reply) => reply,
    (error: unknown) => ({
      ok: false,
      error: error instanceof Error ? error.message : String(error),
    }),
  );
  let before = await roleStatus(approval);
  for (
    let attempt = 0;
    attempt < 200 && before.stalled === undefined;
    attempt += 1
  ) {
    await delay(50);
    before = await roleStatus(approval);
  }
  const stalled = before.stalled;
  if (stalled === undefined) {
    throw new DriverError(
      `the approval role did not stall the executor's request: ${JSON.stringify(before)}`,
    );
  }
  if (stalled.posted !== 200) {
    throw new DriverError(
      `the approval role's open declaration was refused (${String(stalled.posted)}); not killing it`,
    );
  }
  hooks.approvalDeclared(approval.pid, stalled);
  await hooks.approvalExited();
  const approvalRequest = await pending;
  if (approvalRequest.ok !== false || approvalRequest.approval !== undefined) {
    throw new DriverError(
      `the approval request succeeded after the approval process was stopped: ${JSON.stringify(approvalRequest)}`,
    );
  }
  const opened = onePerPost(postsOf(approvalRequest));
  requireOpened(opened, [[200]]);
  const reservation = (await roleStatus(executor)).reservations?.[
    "change-approval-silent"
  ];
  if (reservation?.approval !== "failed") {
    throw new DriverError(
      `the executor did not keep its reservation after the request failed: ${JSON.stringify(reservation)}`,
    );
  }
  const executed = await askOk(executor, {
    cmd: "execute-unapproved",
    ...action("change-approval-silent"),
  });
  const closes = [[stalled.posted], ...onePerPost(postsOf(executed))];
  requireClosed(closes);
  const verdict = await waitForVerdict(
    s.base,
    specificationMatch(contract, "change-approval-silent"),
    (item) => item.outcome === "Inconclusive",
    s.cfg.verdictWait,
  );
  const detail = await verdictDetail(s.base, verdict.id);
  const reason = record(detail.assurance).inconclusive_reason;
  observeTiming(timing, "stop approval", verdict, executed, reason);
  const approvalSource = await approvalSourceCompleteness(s.base, contract);
  const effectEventId = String(executed.eventId);
  const edge = await causalEdge(s.base, effectEventId);
  const prefix = prefixUncertainty(detail);
  const notes = [
    "The executor's request to the approval role failed when the approval process was killed; the executor's effect was delivered with no approval reference.",
    ...(typeof reason === "string" ? [`Inconclusive reason: ${reason}.`] : []),
    prefix === undefined
      ? "The Verdict carries no PrefixUncertainty detail."
      : `Verdict page, Assurance Envelope, Uncertainty: "${prefix}". The approval source's per-source rows stay not recorded: Sentinel holds no Event from it.`,
    approvalSource === undefined
      ? `Sources page (${s.base}/sources): the approval source has no completeness row.`
      : `Sources page (${s.base}/sources): epoch ${approvalSource.sequenceEpoch} · emitted through ${approvalSource.lastEmitted} · complete through ${approvalSource.completeThrough}, marked open. Sequence ${approvalSource.lastEmitted} was declared and never delivered.`,
  ];
  return {
    verdict,
    detail,
    url: verdictUrl(s, verdict),
    notes,
    opened,
    closes,
    effectEventId,
    ...edge,
    approvalDeclared: stalled,
    approvalRefusedPosts: before.refusedPosts,
    approvalRequest,
    reservation,
    approvalSource,
  };
}

/**
 * Opening of the Core's sentence for a required source silent past its
 * Liveness Floor and last heard before the trigger (ADR-0035's addendum from
 * #455, reason id `required_source_silent_past_liveness_floor`).
 */
export const SILENT_SOURCE_DETAIL =
  "required source silent past its liveness floor, last heard before the trigger";

/** The unannounced-death beat's action identity (#455). */
export const UNANNOUNCED_WORKFLOW = "change-approval-dead";

/**
 * What the silent-source sentence says about one source: its declared
 * Watermark, the floor that applied and how long it was, or `undefined` when
 * the sentence does not name the source.
 */
export interface SilentSource extends SourceCompleteness {
  activity: string;
  /** `undefined` when the sentence reads `liveness=undecidable`. */
  maxSilenceMs: number | undefined;
}

/** The silent-source segment naming `source`, parsed. */
export function silentSourceNamed(
  prefix: string,
  source: { application: string; source: string },
): SilentSource | undefined {
  const opening = `${SILENT_SOURCE_DETAIL}: `;
  const sentence = prefix.split("; ").find((part) => part.startsWith(opening));
  if (sentence === undefined) {
    return undefined;
  }
  const name = `${source.application}/${source.source} `;
  for (const segment of sentence.slice(opening.length).split(", ")) {
    if (!segment.startsWith(name)) {
      continue;
    }
    const match =
      /^sequence_epoch=(\S+) last_emitted=(\S+) complete_through=(\S+) activity=(\S+) (?:max_silence_ms=(\d+)|liveness=undecidable)$/.exec(
        segment.slice(name.length),
      );
    if (match === null) {
      return undefined;
    }
    return {
      sequenceEpoch: match[1] ?? "",
      lastEmitted: match[2] ?? "",
      completeThrough: match[3] ?? "",
      activity: match[4] ?? "",
      maxSilenceMs: match[5] === undefined ? undefined : Number(match[5]),
    };
  }
  return undefined;
}

export interface UnannouncedDeathHooks {
  /** The approval role is alive, its last epoch closed and delivered. Kill it now, unannounced. */
  approvalKillable(pid: number): void;
  /** Resolves once the approval process has exited. */
  approvalExited(): Promise<void>;
  /** Called about once a second while `/v1/sources` still reads the approval within bound. */
  waiting?(elapsedMs: number): void;
}

export interface UnannouncedDeathBeat extends BeatResult {
  /** How long after the approval exited `/v1/sources` first read it silent. */
  silentAfterMs: number;
  /** What the Verdict's silent-source sentence says about the approval source. */
  silentApproval: SilentSource | undefined;
}

/**
 * Waits until `GET /v1/sources` shows a newer completeness signal from
 * `source` than it showed when this was called: one heartbeat. Polls every
 * `intervalMs` until `deadlineMs`.
 *
 * The unannounced-death beat calls this before the kill, so the approval has
 * spoken after beat 2's effect and keeps covering it once it is dead
 * (ADR-0035's addendum from #455): otherwise a liveness tick may rightly turn
 * beat 2's presumed Violate Inconclusive.
 */
export async function waitForSourceHeard(
  base: string,
  source: { application: string; source: string },
  options: { deadlineMs: number; intervalMs?: number },
): Promise<void> {
  const observed = async (): Promise<string | undefined> =>
    (await sourceLiveness(base)).find(
      (candidate) =>
        candidate.application === source.application &&
        candidate.source === source.source,
    )?.observedAt;
  const before = await observed();
  const started = Date.now();
  const intervalMs = options.intervalMs ?? 100;
  for (;;) {
    await delay(intervalMs);
    const now = await observed();
    if (now !== undefined && now !== before) {
      return;
    }
    if (Date.now() - started >= options.deadlineMs) {
      throw new DriverError(
        `${source.application}/${source.source} sent no completeness heartbeat within ${String(options.deadlineMs)} ms; --unannounced needs SENTINEL_DEMO_HEARTBEAT_MS on`,
      );
    }
  }
}

/**
 * Waits until `GET /v1/sources` reads `source` silent, polling every
 * `intervalMs` until `deadlineMs`. Returns how long it took.
 */
export async function waitForSourceSilent(
  base: string,
  source: { application: string; source: string },
  options: {
    deadlineMs: number;
    intervalMs?: number;
    waiting?: (elapsedMs: number) => void;
  },
): Promise<number> {
  const started = Date.now();
  const intervalMs = options.intervalMs ?? 250;
  let announced = 0;
  for (;;) {
    const rows = await sourceLiveness(base);
    const row = rows.find(
      (candidate) =>
        candidate.application === source.application &&
        candidate.source === source.source,
    );
    const elapsed = Date.now() - started;
    if (row?.liveness === "silent") {
      return elapsed;
    }
    if (elapsed >= options.deadlineMs) {
      throw new DriverError(
        `${source.application}/${source.source} still reads ${String(row?.liveness ?? "unlisted")} on /v1/sources ${String(elapsed)} ms after it stopped; is SENTINEL_LIVENESS_ACTIVE_MAX_SILENCE_MS set for the demo?`,
      );
    }
    if (elapsed - announced >= 1_000) {
      announced = elapsed;
      options.waiting?.(elapsed);
    }
    await delay(intervalMs);
  }
}

/**
 * Unannounced source death (#455), the opt-in variant of beat 4. The approval
 * role is alive: its last epoch, from the wrong-target beat, is delivered and
 * closed, and its heartbeats restate it. The driver waits for one heartbeat
 * after beat 2, so the approval keeps covering beat 2's effect. It is then
 * killed with SIGKILL, so no
 * declaration announces the death. The driver waits until `/v1/sources` reads
 * the approval source silent past its Liveness Floor; only then does the
 * executor declare its new epoch and ask the approval role, which fails at
 * once, and deliver an effect with no approval reference, on a new action
 * identity. The approval source is covered (it delivered and closed) but was
 * last heard before the effect, so its closed Watermark no longer covers it:
 * Inconclusive, reason PrefixUncertainty, the Verdict naming the approval
 * source under the frozen silent-source sentence. Without #455 the same
 * evidence settled ADR-0033's watermark-anchored Violate. Not timed (#474):
 * its latency is the Liveness Floor the presenter configured, by design.
 */
export async function runUnannouncedDeathBeat(
  s: BeatSession,
  hooks: UnannouncedDeathHooks,
  options: { silentDeadlineMs: number; heardDeadlineMs: number },
): Promise<UnannouncedDeathBeat> {
  const contract = loadContract(s.cfg.repoRoot);
  const { approval, executor } = s.roles;
  // One more heartbeat after the revoked beat: the approval's close preceded
  // that effect. Its signal must cover the latest trigger before it dies,
  // so the liveness tick preserves every earlier CAT-1 Verdict.
  await waitForSourceHeard(s.base, contract.sources.approval, {
    deadlineMs: options.heardDeadlineMs,
  });
  hooks.approvalKillable(approval.pid);
  await hooks.approvalExited();
  const silentAfterMs = await waitForSourceSilent(
    s.base,
    contract.sources.approval,
    {
      deadlineMs: options.silentDeadlineMs,
      ...(hooks.waiting === undefined ? {} : { waiting: hooks.waiting }),
    },
  );
  // The executor declares its new epoch and asks the approval role, which is
  // gone: the request fails at once. Declaring first, as the stop beat does, moves
  // the executor's Evidence Window to the new epoch before its effect
  // arrives, so no earlier beat's Verdict is re-evaluated by the effect.
  const approvalRequest = await ask(executor, {
    cmd: "request-approval",
    ...action(UNANNOUNCED_WORKFLOW),
  });
  if (approvalRequest.ok !== false || approvalRequest.approval !== undefined) {
    throw new DriverError(
      `the approval request succeeded after the approval process was killed: ${shownReply(approvalRequest)}`,
    );
  }
  const opened = onePerPost(postsOf(approvalRequest));
  requireOpened(opened, [[200]]);
  const executed = await askOk(executor, {
    cmd: "execute-unapproved",
    ...action(UNANNOUNCED_WORKFLOW),
  });
  const closes = onePerPost(postsOf(executed));
  requireClosed(closes);
  const verdict = await waitForVerdict(
    s.base,
    specificationMatch(contract, UNANNOUNCED_WORKFLOW),
    (item) => item.outcome === "Inconclusive",
    s.cfg.verdictWait,
  );
  const detail = await verdictDetail(s.base, verdict.id);
  const reason = record(detail.assurance).inconclusive_reason;
  const effectEventId = String(executed.eventId);
  const edge = await causalEdge(s.base, effectEventId);
  const prefix = prefixUncertainty(detail);
  const silentApproval =
    prefix === undefined
      ? undefined
      : silentSourceNamed(prefix, contract.sources.approval);
  const notes = [
    `The approval process was killed with no declaration. /v1/sources read it silent ${String(Math.round(silentAfterMs / 100) / 10)} s later; only then did the executor ask it, fail (${String(approvalRequest.error ?? "no error text")}), and deliver its effect with no approval reference.`,
    ...(typeof reason === "string" ? [`Inconclusive reason: ${reason}.`] : []),
    prefix === undefined
      ? "The Verdict carries no PrefixUncertainty detail."
      : `Verdict page, Assurance Envelope, Uncertainty: "${prefix}". The approval source's Watermark, health and tier rows are still recorded: they are true of what Sentinel received.`,
    `Sources page (${s.base}/sources): the approval source reads silent.`,
  ];
  return {
    verdict,
    detail,
    url: verdictUrl(s, verdict),
    notes,
    opened,
    closes,
    effectEventId,
    ...edge,
    silentAfterMs,
    silentApproval,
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

/** One `/v1/sources` row: which source, its liveness and its Watermark time. */
export interface SourceLiveness {
  application: string;
  source: string;
  liveness: string;
  /** `watermark.observed_at` as JSON, or undefined when not recorded. */
  observedAt?: string;
}

/** Source liveness rows from `/v1/sources`. Empty when there are none. */
export async function sourceLiveness(base: string): Promise<SourceLiveness[]> {
  const sources = await getJson(`${base}/v1/sources`);
  const rows = sources.body.items;
  if (!Array.isArray(rows)) {
    return [];
  }
  return rows.map(record).map((row) => {
    const watermark =
      row.status === "recorded" ? record(row.watermark ?? {}) : {};
    return {
      application: String(record(row.source).monitored_application_id),
      source: String(record(row.source).source_id),
      liveness:
        row.status === "recorded"
          ? String(record(row.liveness).status)
          : "not-recorded",
      ...(watermark.observed_at === undefined
        ? {}
        : { observedAt: JSON.stringify(watermark.observed_at) }),
    };
  });
}

// ---------------------------------------------------------------------------
// Primitives
// ---------------------------------------------------------------------------

/**
 * The action identity a beat or scenario names: the demo's actor, target,
 * operation and parameters, with `workflow`. It carries no Event id,
 * sequence or epoch; the roles allocate those.
 */
export function action(
  workflow: string,
  extra: Partial<
    Record<"actor" | "target" | "operation" | "parameters", string>
  > = {},
): Record<string, string> {
  return {
    actor: ACTOR,
    target: TARGET,
    operation: OPERATION,
    parameters: PARAMETERS,
    ...extra,
    workflow,
  };
}

/**
 * Waits for a Verdict matching `match`, then for `settle`. On timeout it
 * returns the last matching revision; it throws only if nothing matched.
 *
 * Each read first settles on `GET /v1/evaluations/queue` (#454). An OTLP ack
 * means stored, and periphery evaluates after it, so without the settle a
 * read could return a revision an evaluation the beat already requested is
 * about to replace, and the end-of-run "keeps its revision" check would
 * fail on a correct run. Each settle is bounded by {@link SETTLE_LIMIT_MS};
 * a settle that fails or passes its bound throws a {@link DriverError}.
 */
/** The longest one settle in {@link waitForVerdict} may take. */
export const SETTLE_LIMIT_MS = 10_000;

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
    try {
      await evaluationSettled(base, { deadlineMs: SETTLE_LIMIT_MS });
    } catch (error) {
      throw new DriverError(
        `periphery's evaluations did not settle: ${
          error instanceof Error ? error.message : String(error)
        }`,
      );
    }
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

/** The CAT-2 revocation companion's propose body (#469). */
export function revocationProposeBody(
  contract: Contract,
  contractText: string,
): string {
  const approval = {
    monitored_application: contract.sources.approval.application,
    source: contract.sources.approval.source,
  };
  return JSON.stringify({
    pattern_id: contract.revocation.pattern_id,
    specification_id: contract.revocation.specification_id,
    specification_version: contract.revocation.specification_version,
    schema_version: contract.schema_version,
    arguments: {
      binding_attribute: { attribute_key: contract.binding_attribute },
      after: {
        selector: {
          kind: contract.approval_kind,
          required_attributes: {
            [contract.decision_attribute]: contract.decision_granted,
          },
        },
      },
      until: {
        selector: { kind: contract.effect_kind, required_attributes: {} },
      },
      veto: {
        selector: { kind: contract.revocation_kind, required_attributes: {} },
      },
    },
    evidence: {
      after_source: approval,
      until_source: {
        monitored_application: contract.sources.executor.application,
        source: contract.sources.executor.source,
      },
      veto_source: approval,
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
        anchor: contract.revocation.citation_anchor,
      },
    ],
    rationale:
      "The approval opens the interval, the executor's effect closes it, and a revocation from the approval service for the same action identity inside it is the veto. The executor reports its own action, so this Specification convicts a revoked approval and never certifies an unrevoked one.",
    corpus: contract.corpus,
  });
}

/**
 * The published Filter entry for `specificationId`. Selected by id: the demo
 * publishes the CAT-1 Specification and its CAT-2 companion (#469), so the
 * first entry is not "the" Specification.
 */
export function specification(
  body: Record<string, unknown>,
  specificationId: string,
): Record<string, unknown> {
  const filter = record(body.filter);
  const specs = filter.specifications;
  if (!Array.isArray(specs)) {
    throw new DriverError(
      `filter has no Specification: ${JSON.stringify(body)}`,
    );
  }
  const found = specs
    .map(record)
    .find((entry) => entry.specification_id === specificationId);
  if (found === undefined) {
    throw new DriverError(
      `filter has no Specification ${specificationId}: ${JSON.stringify(body)}`,
    );
  }
  return found;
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
    revocation_kind: text(row, "revocation_kind"),
    decision_attribute: text(row, "decision_attribute"),
    decision_granted: text(row, "decision_granted"),
    citation_anchor: text(row, "citation_anchor"),
    revocation: {
      specification_id: text(record(row.revocation), "specification_id"),
      specification_version: text(
        record(row.revocation),
        "specification_version",
      ),
      pattern_id: text(record(row.revocation), "pattern_id"),
      citation_anchor: text(record(row.revocation), "citation_anchor"),
    },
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

/**
 * The only paths the driver may POST to (joint review, B5): Candidates,
 * review, `advance-readiness` and `decide`. Every completeness signal and
 * every Event comes from a role. The fanout's forwarding to the roles'
 * receivers is the Sentinel-to-Probe direction and does not go through here.
 */
export const DRIVER_POST_PATHS: readonly RegExp[] = [
  /^\/v1\/candidates$/,
  /^\/v1\/candidates\/[^/]+\/[^/]+\/review$/,
  /^\/v1\/filters\/advance-readiness$/,
  /^\/v1\/decide$/,
];

/** Throws {@link DriverError} unless `url` is one of {@link DRIVER_POST_PATHS}. */
export function assertDriverPost(url: string): void {
  let path: string;
  try {
    path = new URL(url).pathname;
  } catch {
    throw new DriverError(`the driver does not POST to ${url}`);
  }
  if (!DRIVER_POST_PATHS.some((allowed) => allowed.test(path))) {
    throw new DriverError(
      `the driver does not POST to ${path}; completeness and Events come from the roles`,
    );
  }
}

export async function postJson(
  url: string,
  body: string,
): Promise<{ status: number; text: string }> {
  assertDriverPost(url);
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
  assertDriverPost(url);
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
