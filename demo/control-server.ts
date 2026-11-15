/**
 * The `--free` control channel (`demo-control-v1`): a loopback HTTP server
 * the `/demo` control room reads and presses. It mirrors the `--free` menu
 * loop and only reads and presses: the menu loop, its refusals, its checks
 * and its scoreboard stay in `production-change-demo.ts`, which reports each
 * transition to a {@link ControlState}. A press from the terminal and a press
 * from the page are the same press.
 *
 * Endpoints:
 * - `GET /v1/demo/state?since=<n>`: the {@link ControlView} below.
 * - `POST /v1/demo/press` with `{"key":"1"}`: 202 `{accepted: true}` when the
 *   menu is waiting and would take the key; else 409 `{refused: <sentence>}`
 *   with the menu's own sentence. `q` is refused: quit from the terminal.
 * - `POST /v1/demo/kill`: in `awaiting-kill` only, SIGKILL to the approval
 *   process (the same as Enter in the terminal); 409 otherwise.
 * Every refusal body is `{refused: <sentence>}`. Bodies are capped at 1 KiB.
 * CORS allows only the given origins (periphery's and the dashboard dev
 * server's); a POST or preflight from any other `Origin` is a 403, and no
 * response names a foreign origin in `Access-Control-Allow-Origin`.
 *
 * `ControlView`, every key snake_case (the dashboard mirrors it with a Zod
 * schema in `dashboard/src/features/demo/schemas.ts`):
 * - `schema`: always `"demo-control-v1"`.
 * - `phase`: `"menu"` (waiting for a press), `"running"` (a press is
 *   running, or the session is still starting), `"awaiting-kill"` (the
 *   approval declared its next Event and waits to be killed), `"stopped"`.
 * - `menu`: the `freeMenu` entries without quit: `key`, `item`, `label`,
 *   `available`, and `reason` only when unavailable. Availability is the
 *   menu's, so it holds only in `"menu"`; there an approval that exited
 *   outside the demo already shows as down.
 * - `approval_down`: whether the menu holds the approval service down.
 * - `current`: the press running now (`item`, `label`, `workflow` or null,
 *   `started_at_ms`), or null.
 * - `kill`: in `"awaiting-kill"`, the approval's `pid` and the declaration it
 *   made (`sequence_epoch`, `last_emitted`, decimal strings); else null.
 * - `processes`: `name`, `pid`, `running` for the approval, broker, executor
 *   and `sentinel-periphery`.
 * - `presses`: one {@link PressRecord} per finished press, oldest first:
 *   `n` (1-based), `item`, `label`, `workflow` (a restart names the outage it
 *   settles; null for a restart with nothing to settle), `started_at_ms`,
 *   `finished_at_ms`, `cat1` and `cat2` (`id`, `outcome`, `authority`,
 *   `revision`, or null when periphery holds no such Verdict for the
 *   workflow), `notes` (the lines the terminal lists under the press),
 *   `event_ids` (the Event ids the roles reported, to find on `/v1/traces`),
 *   `findings` (the MISMATCH sentences this press showed) and `moved` (the
 *   ids of earlier Verdicts that changed, appeared or vanished).
 * - `verdicts`: every Verdict in the settled read after the last press:
 *   `id`, `specification_id`, `binding`, `workflow` (the Binding's
 *   `workflow=` segment, or null), `outcome`, `authority`, `revision`.
 * - `log`: the driver's screen lines after `since`: `cursor` (the number of
 *   the last line written; pass it back as `since`) and `lines` (`n`, `text`).
 *   The last 2000 lines are kept.
 * - `specification`: `cat1` (the approval Specification) and `revocation`,
 *   each `id` and `citation_anchor`, from the acceptance contract.
 * - `periphery`: periphery's base URL.
 */
import {
  createServer,
  type IncomingMessage,
  type ServerResponse,
} from "node:http";
import {
  freeMenu,
  observeApproval,
  pressItem,
  workflowOf,
  type FreeState,
  type MenuEntry,
} from "./any-order";
import {
  DriverError,
  type Contract,
  type VerdictItem,
} from "./production-change-driver";
import type { MenuInput } from "./production-change-demo";

export const CONTROL_SCHEMA = "demo-control-v1";

export type ControlPhase = "menu" | "running" | "awaiting-kill" | "stopped";

/** A Verdict as one press read it. */
export interface VerdictRef {
  id: string;
  outcome: string;
  authority: string;
  revision: string;
}

/** One finished press. */
export interface PressRecord {
  n: number;
  item: string;
  label: string;
  workflow: string | null;
  started_at_ms: number;
  finished_at_ms: number;
  cat1: VerdictRef | null;
  cat2: VerdictRef | null;
  notes: string[];
  /** The Event ids the roles reported for this press, to find on `/v1/traces`. */
  event_ids: string[];
  findings: string[];
  moved: string[];
}

/** One of the session's OS processes. */
export interface ProcessRow {
  name: string;
  pid: number;
  running: boolean;
}

/** One Verdict of the settled snapshot. */
export interface ControlVerdict {
  id: string;
  specification_id: string;
  binding: string;
  workflow: string | null;
  outcome: string;
  authority: string;
  revision: string;
}

/** The press running now. */
export interface CurrentPress {
  item: string;
  label: string;
  workflow: string | null;
  started_at_ms: number;
}

/** The approval process waiting to be killed, and what it declared. */
export interface KillOffer {
  pid: number;
  sequence_epoch: string;
  last_emitted: string;
}

/** One driver screen line. */
export interface LogLine {
  n: number;
  text: string;
}

export interface SpecificationRef {
  id: string;
  citation_anchor: string;
}

/** The two Specifications the demo checks. */
export interface SpecificationView {
  cat1: SpecificationRef;
  revocation: SpecificationRef;
}

/** `GET /v1/demo/state`; the file's header describes every field. */
export interface ControlView {
  schema: typeof CONTROL_SCHEMA;
  phase: ControlPhase;
  menu: MenuEntry[];
  approval_down: boolean;
  current: CurrentPress | null;
  kill: KillOffer | null;
  processes: ProcessRow[];
  presses: PressRecord[];
  verdicts: ControlVerdict[];
  log: { cursor: number; lines: LogLine[] };
  specification: SpecificationView;
  periphery: string;
}

/** What {@link ControlState} knows; the server adds the rest. */
export type ControlStateView = Omit<ControlView, "specification" | "periphery">;

/** The {@link ProcessRow} name of the approval role. */
export const APPROVAL_PROCESS = "approval";

export const BUSY_REFUSAL = "A scenario is running; wait for it to finish.";
export const QUIT_REFUSAL = "Quit from the terminal.";
export const STOPPED_REFUSAL = "The live session has ended.";
export const NO_KILL_REFUSAL =
  "The approval service is not waiting to be killed.";
export const KILL_FAILED_REFUSAL =
  "The approval service could not be signalled; it may have exited already.";

/** The dashboard dev server's origins (`just run`). */
export const DASHBOARD_DEV_ORIGINS = [
  "http://127.0.0.1:5173",
  "http://localhost:5173",
] as const;

const LOG_CAPACITY = 2_000;
const BODY_LIMIT = 1_024;

/** The CORS allowlist: periphery's origin and the dashboard dev origins. */
export function controlOrigins(peripheryBase: string): string[] {
  const periphery = new URL(peripheryBase);
  // A loopback periphery answers as both 127.0.0.1 and localhost; a page
  // opened at either address is the same control room.
  const twin = new URL(periphery.origin);
  if (twin.hostname === "127.0.0.1") twin.hostname = "localhost";
  else if (twin.hostname === "localhost") twin.hostname = "127.0.0.1";
  return [
    ...new Set([periphery.origin, twin.origin, ...DASHBOARD_DEV_ORIGINS]),
  ];
}

/** The acceptance contract's two Specifications and their citation anchors. */
export function specificationOf(
  contract: Pick<
    Contract,
    "specification_id" | "citation_anchor" | "revocation"
  >,
): SpecificationView {
  return {
    cat1: {
      id: contract.specification_id,
      citation_anchor: contract.citation_anchor,
    },
    revocation: {
      id: contract.revocation.specification_id,
      citation_anchor: contract.revocation.citation_anchor,
    },
  };
}

/** The part of a Verdict a press record keeps, or null when there is none. */
export function verdictRef(item: VerdictItem | undefined): VerdictRef | null {
  return item === undefined
    ? null
    : {
        id: item.id,
        outcome: item.outcome,
        authority: item.authority,
        revision: item.revision,
      };
}

function controlVerdict(item: VerdictItem): ControlVerdict {
  return {
    id: item.id,
    specification_id: item.specification_id,
    binding: item.binding,
    workflow: workflowOf(item.binding) ?? null,
    outcome: item.outcome,
    authority: item.authority,
    revision: item.revision,
  };
}

/**
 * The `--free` session as the menu sees it. The menu loop calls one method
 * per transition; {@link view} reads it.
 */
export class ControlState {
  private phaseNow: ControlPhase = "running";
  private lastMenu: FreeState | undefined;
  private current: CurrentPress | null = null;
  private killOffer: KillOffer | null = null;
  private readonly presses: PressRecord[] = [];
  private verdicts: ControlVerdict[] = [];
  private readonly lines: LogLine[] = [];
  private cursor = 0;
  private readonly now: () => number;
  private readonly capacity: number;

  constructor(options: { now?: () => number; logCapacity?: number } = {}) {
    this.now = options.now ?? Date.now;
    this.capacity = options.logCapacity ?? LOG_CAPACITY;
  }

  get phase(): ControlPhase {
    return this.phaseNow;
  }

  /** The menu is offered for `state` and waits for a press. */
  menu(state: FreeState): void {
    this.phaseNow = "menu";
    this.lastMenu = state;
    this.current = null;
    this.killOffer = null;
  }

  /** A press runs `item` as `workflow` (a restart: the outage it settles). */
  pressStarted(item: string, label: string, workflow: string | null): void {
    this.phaseNow = "running";
    this.current = { item, label, workflow, started_at_ms: this.now() };
  }

  /** The approval at `pid` declared its next Event and waits to be killed. */
  awaitingKill(
    pid: number,
    declared: { sequenceEpoch: string; lastEmitted: string },
  ): void {
    this.phaseNow = "awaiting-kill";
    this.killOffer = {
      pid,
      sequence_epoch: declared.sequenceEpoch,
      last_emitted: declared.lastEmitted,
    };
  }

  /** The approval process has exited. */
  killDone(): void {
    if (this.phaseNow === "awaiting-kill") {
      this.phaseNow = "running";
    }
    this.killOffer = null;
  }

  /** The settled read before the first press. */
  baseline(snapshot: readonly VerdictItem[]): void {
    this.verdicts = snapshot.map(controlVerdict);
  }

  /** The press finished; `snapshot` is the settled read after it. */
  pressDone(
    record: Omit<PressRecord, "n" | "started_at_ms" | "finished_at_ms">,
    snapshot: readonly VerdictItem[],
  ): void {
    const finished = this.now();
    this.presses.push({
      ...record,
      n: this.presses.length + 1,
      started_at_ms: this.current?.started_at_ms ?? finished,
      finished_at_ms: finished,
    });
    this.verdicts = snapshot.map(controlVerdict);
    this.current = null;
    this.killOffer = null;
  }

  /** One driver screen line. */
  line(text: string): void {
    this.cursor += 1;
    this.lines.push({ n: this.cursor, text });
    if (this.lines.length > this.capacity) {
      this.lines.splice(0, this.lines.length - this.capacity);
    }
  }

  /** The menu loop has ended. */
  stopped(): void {
    this.phaseNow = "stopped";
    this.current = null;
    this.killOffer = null;
  }

  /**
   * Why a press of `key` from the control channel is refused now, or
   * undefined when the waiting menu would take it. The approval is observed
   * again first, as the menu does, so a press after an outside exit is judged
   * against the down state.
   */
  pressRefusal(
    key: string,
    processes: readonly ProcessRow[],
  ): string | undefined {
    if (key.trim().toLowerCase() === "q") {
      return QUIT_REFUSAL;
    }
    if (this.phaseNow === "stopped") {
      return STOPPED_REFUSAL;
    }
    if (this.phaseNow !== "menu" || this.lastMenu === undefined) {
      return BUSY_REFUSAL;
    }
    const approval = processes.find((row) => row.name === APPROVAL_PROCESS);
    const { choice } = pressItem(this.lastMenu, approval?.running ?? true, key);
    return "refused" in choice ? choice.refused : undefined;
  }

  /** The session after log line `since`, with `processes` as read now. */
  view(since: number, processes: ProcessRow[]): ControlStateView {
    let state = this.lastMenu;
    const approval = processes.find((row) => row.name === APPROVAL_PROCESS);
    if (
      this.phaseNow === "menu" &&
      state !== undefined &&
      approval !== undefined
    ) {
      state = observeApproval(state, approval.running).state;
    }
    return {
      schema: CONTROL_SCHEMA,
      phase: this.phaseNow,
      menu:
        state === undefined
          ? []
          : freeMenu(state)
              .filter((entry) => entry.item !== "quit")
              .map((entry) => ({ ...entry })),
      approval_down: state?.approvalDown ?? false,
      current: this.current === null ? null : { ...this.current },
      kill: this.killOffer === null ? null : { ...this.killOffer },
      processes: processes.map((row) => ({ ...row })),
      presses: this.presses.map((press) => ({
        ...press,
        notes: [...press.notes],
        event_ids: [...press.event_ids],
        findings: [...press.findings],
        moved: [...press.moved],
      })),
      verdicts: this.verdicts.map((item) => ({ ...item })),
      log: {
        cursor: this.cursor,
        lines: this.lines
          .filter((line) => line.n > since)
          .map((line) => ({ ...line })),
      },
    };
  }
}

/** Where HTTP presses land. */
export interface MenuSink {
  /** Resolves the pending menu waiter with `line`; false when none is pending. */
  offer(line: string): boolean;
}

/** A menu input whose pending wait can be dropped. */
export interface CancellableMenuInput extends MenuInput {
  /** Drops a pending wait without resolving it. */
  cancel(): void;
}

/**
 * A {@link MenuInput} fed by HTTP presses. Like the terminal's, a press with
 * no pending {@link MenuInput.next} is not queued: {@link MenuSink.offer}
 * returns false.
 */
export function createControlInput(): CancellableMenuInput & MenuSink {
  let waiter:
    | { resolve: (line: string) => void; reject: (error: Error) => void }
    | undefined;
  let closed = false;
  const closedError = () => new DriverError("the control channel is closed");
  return {
    next: () =>
      new Promise<string>((resolve, reject) => {
        if (closed) {
          reject(closedError());
          return;
        }
        waiter = { resolve, reject };
      }),
    offer: (line) => {
      const current = waiter;
      if (current === undefined) {
        return false;
      }
      waiter = undefined;
      current.resolve(line);
      return true;
    },
    cancel: () => {
      waiter = undefined;
    },
    close: () => {
      closed = true;
      const current = waiter;
      waiter = undefined;
      current?.reject(closedError());
    },
  };
}

/**
 * One menu fed by two inputs: `next()` settles with whichever settles first
 * (a line, or the rejection of a closed input, as the terminal menu always
 * did) and cancels the other's wait when it can be cancelled. An input that
 * cannot (the terminal's) keeps its stale wait until the next `next()`
 * replaces it, so a line typed while a press runs is still dropped.
 * `close()` closes both.
 */
export function mergeMenuInputs(
  a: MenuInput & { cancel?(): void },
  b: MenuInput & { cancel?(): void },
): MenuInput {
  return {
    next: () =>
      new Promise<string>((resolve, reject) => {
        let done = false;
        const race = (
          input: MenuInput,
          other: MenuInput & { cancel?(): void },
        ) => {
          input.next().then(
            (line) => {
              if (done) return;
              done = true;
              other.cancel?.();
              resolve(line);
            },
            (error: unknown) => {
              if (done) return;
              done = true;
              other.cancel?.();
              reject(error);
            },
          );
        };
        race(a, b);
        race(b, a);
      }),
    close: () => {
      a.close();
      b.close();
    },
  };
}

export interface ControlServerOptions {
  /** `host:port`; port 0 takes an ephemeral port. */
  listen: string;
  state: ControlState;
  input: MenuSink;
  processes: () => ProcessRow[];
  allowedOrigins: string[];
  /** Sends SIGKILL to the approval process; false when it could not. */
  kill: () => boolean;
  specification: SpecificationView;
  periphery: string;
}

export interface ControlServer {
  /** The server's base URL, without a trailing slash. */
  url: string;
  close(): Promise<void>;
}

type Answer = { status: number; body: unknown };

const refusal = (status: number, refused: string): Answer => ({
  status,
  body: { refused },
});
const ACCEPTED: Answer = { status: 202, body: { accepted: true } };
/** Each endpoint and its one method. */
const ROUTES = new Map([
  ["/v1/demo/state", "GET"],
  ["/v1/demo/press", "POST"],
  ["/v1/demo/kill", "POST"],
]);

function hostPort(listen: string): { host: string; port: number } {
  const colon = listen.lastIndexOf(":");
  let host = listen.slice(0, Math.max(colon, 0));
  if (host.startsWith("[") && host.endsWith("]")) {
    host = host.slice(1, -1);
  }
  const port = Number(listen.slice(colon + 1));
  if (
    colon <= 0 ||
    host.length === 0 ||
    !Number.isInteger(port) ||
    port < 0 ||
    port > 65_535
  ) {
    throw new DriverError(
      `the control server's listen must be host:port, got ${listen}`,
    );
  }
  return { host, port };
}

/** The body as text, or `too-large` once it passes {@link BODY_LIMIT}. */
function readBody(request: IncomingMessage): Promise<string | "too-large"> {
  return new Promise((resolve, reject) => {
    const declared = Number(request.headers["content-length"] ?? "0");
    if (declared > BODY_LIMIT) {
      request.resume();
      resolve("too-large");
      return;
    }
    const chunks: Buffer[] = [];
    let size = 0;
    let over = false;
    request.on("data", (chunk: Buffer) => {
      if (over) return;
      size += chunk.length;
      if (size > BODY_LIMIT) {
        over = true;
        chunks.length = 0;
        resolve("too-large");
        return;
      }
      chunks.push(chunk);
    });
    request.on("end", () => {
      if (!over) resolve(Buffer.concat(chunks).toString("utf8"));
    });
    request.on("error", reject);
  });
}

function keyOf(text: string): string | undefined {
  try {
    const parsed: unknown = JSON.parse(text);
    if (
      typeof parsed === "object" &&
      parsed !== null &&
      "key" in parsed &&
      typeof parsed.key === "string"
    ) {
      return parsed.key;
    }
  } catch {
    // Not JSON: refused below.
  }
  return undefined;
}

/** Starts the control channel on `options.listen`. */
export async function startControlServer(
  options: ControlServerOptions,
): Promise<ControlServer> {
  const { host, port } = hostPort(options.listen);
  const allowed = new Set(options.allowedOrigins);

  const press = (text: string): Answer => {
    const key = keyOf(text);
    if (key === undefined) {
      return refusal(400, 'Send {"key":"<menu key>"}.');
    }
    const refused = options.state.pressRefusal(key, options.processes());
    if (refused !== undefined) {
      return refusal(409, refused);
    }
    return options.input.offer(key) ? ACCEPTED : refusal(409, BUSY_REFUSAL);
  };

  const kill = (): Answer => {
    if (options.state.phase !== "awaiting-kill") {
      return refusal(409, NO_KILL_REFUSAL);
    }
    return options.kill() ? ACCEPTED : refusal(409, KILL_FAILED_REFUSAL);
  };

  const state = (search: URLSearchParams): Answer => {
    const since = search.get("since") ?? "0";
    if (!/^[0-9]+$/.test(since)) {
      return refusal(400, "since must be a whole number.");
    }
    const view: ControlView = {
      ...options.state.view(Number(since), options.processes()),
      specification: options.specification,
      periphery: options.periphery,
    };
    return { status: 200, body: view };
  };

  const handle = async (
    request: IncomingMessage,
    response: ServerResponse,
  ): Promise<void> => {
    const origin = request.headers.origin;
    const allowedOrigin =
      origin !== undefined && allowed.has(origin) ? origin : undefined;
    const cors: Record<string, string> =
      allowedOrigin === undefined
        ? { vary: "Origin" }
        : { vary: "Origin", "access-control-allow-origin": allowedOrigin };
    const send = (answer: Answer, extra: Record<string, string> = {}) => {
      response.writeHead(answer.status, {
        "content-type": "application/json",
        "cache-control": "no-store",
        ...cors,
        ...extra,
      });
      response.end(JSON.stringify(answer.body));
    };
    const url = new URL(request.url ?? "/", "http://control.invalid");
    const method = request.method ?? "GET";
    const route = ROUTES.get(url.pathname);

    if (method === "OPTIONS") {
      request.resume();
      if (allowedOrigin === undefined) {
        send(refusal(403, "This origin may not use the control channel."));
        return;
      }
      response.writeHead(204, {
        ...cors,
        "access-control-allow-methods": "GET, POST",
        "access-control-allow-headers": "content-type",
        "access-control-max-age": "600",
      });
      response.end();
      return;
    }
    if (route === undefined) {
      request.resume();
      send(refusal(404, "No such control endpoint."));
      return;
    }
    if (method !== route) {
      request.resume();
      send(refusal(405, `Use ${route}.`), { allow: route });
      return;
    }
    if (method === "GET") {
      request.resume();
      send(state(url.searchParams));
      return;
    }
    if (origin !== undefined && allowedOrigin === undefined) {
      request.resume();
      send(refusal(403, "This origin may not use the control channel."));
      return;
    }
    const body = await readBody(request);
    if (body === "too-large") {
      send(refusal(413, "The request body is over 1 KiB."), {
        connection: "close",
      });
      return;
    }
    send(url.pathname === "/v1/demo/press" ? press(body) : kill());
  };

  const server = createServer((request, response) => {
    handle(request, response).catch((error: unknown) => {
      if (!response.headersSent) {
        response.writeHead(500, { "content-type": "application/json" });
      }
      response.end(
        JSON.stringify({
          refused: error instanceof Error ? error.message : String(error),
        }),
      );
    });
  });
  await new Promise<void>((resolve, reject) => {
    const failed = (error: Error) => {
      reject(
        new DriverError(
          `the control room could not listen on ${options.listen}: ${error.message}`,
        ),
      );
    };
    server.once("error", failed);
    server.listen(port, host, () => {
      server.off("error", failed);
      resolve();
    });
  });
  const address = server.address();
  if (address === null || typeof address === "string") {
    server.close();
    throw new DriverError("the control server did not bind");
  }
  const shown = host.includes(":") ? `[${host}]` : host;
  return {
    url: `http://${shown}:${String(address.port)}`,
    close: () =>
      new Promise<void>((done) => {
        server.close(() => done());
        if (typeof server.closeAllConnections === "function") {
          server.closeAllConnections();
        }
      }),
  };
}
