import { request } from "node:http";
import { afterEach, describe, expect, it } from "vitest";
import {
  APPROVAL_DOWN_REASON,
  APPROVAL_UP_REASON,
  chooseItem,
  type FreeState,
} from "../../demo/any-order";
import {
  BUSY_REFUSAL,
  CONTROL_SCHEMA,
  ControlState,
  QUIT_REFUSAL,
  controlOrigins,
  createControlInput,
  mergeMenuInputs,
  specificationOf,
  startControlServer,
  type ProcessRow,
} from "../../demo/control-server";
import {
  REPO_ROOT,
  loadContract,
  type VerdictItem,
} from "../../demo/production-change-driver";

const contract = loadContract(REPO_ROOT);
const up: FreeState = {
  approvalDown: false,
  downWorkflow: undefined,
  withUnannounced: false,
};
const down: FreeState = { ...up, approvalDown: true };
const DEV = "http://127.0.0.1:5173";
const PERIPHERY = "http://127.0.0.1:8080";

interface Reply {
  status: number;
  headers: Record<string, string | string[] | undefined>;
  body: unknown;
}

/** One request with full control over its headers (an Origin included). */
function call(
  url: string,
  method: string,
  path: string,
  options: { origin?: string; body?: string } = {},
): Promise<Reply> {
  return new Promise((resolve, reject) => {
    const headers: Record<string, string> = {};
    if (options.origin !== undefined) headers.origin = options.origin;
    if (options.body !== undefined) {
      headers["content-type"] = "application/json";
    }
    const req = request(new URL(path, url), { method, headers }, (res) => {
      const chunks: Buffer[] = [];
      res.on("data", (chunk: Buffer) => chunks.push(chunk));
      res.on("end", () => {
        const text = Buffer.concat(chunks).toString("utf8");
        resolve({
          status: res.statusCode ?? 0,
          headers: res.headers,
          body: text.length === 0 ? undefined : JSON.parse(text),
        });
      });
    });
    req.on("error", reject);
    req.end(options.body);
  });
}

const open: Array<{ close(): Promise<void> }> = [];
afterEach(async () => {
  await Promise.all(open.splice(0).map((server) => server.close()));
});

/** A control server on an ephemeral port over a fresh state and input. */
async function serve(processes: ProcessRow[] = []) {
  const state = new ControlState();
  const input = createControlInput();
  const kills: number[] = [];
  const server = await startControlServer({
    listen: "127.0.0.1:0",
    state,
    input,
    processes: () => processes,
    allowedOrigins: controlOrigins(PERIPHERY),
    kill: () => {
      kills.push(Date.now());
      return true;
    },
    specification: specificationOf(contract),
    periphery: PERIPHERY,
  });
  open.push(server);
  const press = (key: unknown, origin = DEV) =>
    call(server.url, "POST", "/v1/demo/press", {
      origin,
      body: JSON.stringify({ key }),
    });
  return { state, input, kills, server, press };
}

/** Whether `promise` has settled after the event loop turns once. */
async function settled(promise: Promise<unknown>): Promise<boolean> {
  let done = false;
  promise.then(
    () => {
      done = true;
    },
    () => {
      done = true;
    },
  );
  await new Promise((resolve) => setImmediate(resolve));
  return done;
}

function verdict(
  workflow: string,
  specificationId: string,
  outcome: string,
): VerdictItem {
  return {
    id: `v-${workflow}-${specificationId}`,
    outcome,
    authority: "Provisional",
    revision: "1",
    specification_id: specificationId,
    binding: `actor=agent.remediation|target=service/payments|operation=deploy|parameters=image=payments:2|workflow=${workflow}`,
  };
}

describe("control state", () => {
  it("view reflects the menu", () => {
    const state = new ControlState();
    state.menu(up);
    const view = state.view(0, []);
    expect(view.schema).toBe(CONTROL_SCHEMA);
    expect(view.phase).toBe("menu");
    expect(view.approval_down).toBe(false);
    expect(view.current).toBeNull();
    expect(view.kill).toBeNull();
    expect(view.menu.map((entry) => entry.key)).toEqual([
      "1",
      "2",
      "3",
      "4",
      "5",
    ]);
    expect(view.menu.find((entry) => entry.key === "5")).toEqual({
      key: "5",
      item: "restart",
      label: "Restart approval",
      available: false,
      reason: APPROVAL_UP_REASON,
    });
    expect(view.menu.find((entry) => entry.key === "1")).toEqual({
      key: "1",
      item: "valid",
      label: "Valid change",
      available: true,
    });
  });

  it("reflects an outside exit", () => {
    const state = new ControlState();
    state.menu(down);
    const view = state.view(0, []);
    expect(view.approval_down).toBe(true);
    for (const key of ["1", "2", "3", "4"]) {
      expect(view.menu.find((entry) => entry.key === key)).toMatchObject({
        available: false,
        reason: APPROVAL_DOWN_REASON,
      });
    }
    expect(view.menu.find((entry) => entry.key === "5")).toMatchObject({
      available: true,
    });
    // Killed from another terminal while the menu waits: the next read shows
    // it down before anyone presses.
    const idle = new ControlState();
    idle.menu(up);
    const outside = idle.view(0, [
      { name: "approval", pid: 4123, running: false },
    ]);
    expect(outside.approval_down).toBe(true);
    expect(outside.menu.find((entry) => entry.key === "1")).toMatchObject({
      available: false,
      reason: APPROVAL_DOWN_REASON,
    });
    expect(outside.menu.find((entry) => entry.key === "5")).toMatchObject({
      available: true,
    });
  });

  it("log cursor", () => {
    const state = new ControlState();
    state.line("a");
    state.line("b");
    state.line("c");
    expect(state.view(1, []).log).toEqual({
      cursor: 3,
      lines: [
        { n: 2, text: "b" },
        { n: 3, text: "c" },
      ],
    });
    expect(state.view(3, []).log).toEqual({ cursor: 3, lines: [] });
    for (let index = 0; index < 2_001; index += 1) {
      state.line(`line ${String(index)}`);
    }
    const all = state.view(0, []).log;
    expect(all.cursor).toBe(2_004);
    expect(all.lines).toHaveLength(2_000);
    expect(all.lines[0]).toEqual({ n: 5, text: "line 1" });
    expect(all.lines.at(-1)).toEqual({ n: 2_004, text: "line 2000" });
  });

  it("press records", () => {
    let clock = 1_000;
    const state = new ControlState({ now: () => clock });
    state.menu(up);
    state.pressStarted("valid", "Valid change", "change-valid-1");
    expect(state.view(0, []).phase).toBe("running");
    expect(state.view(0, []).current).toEqual({
      item: "valid",
      label: "Valid change",
      workflow: "change-valid-1",
      started_at_ms: 1_000,
    });
    clock = 4_500;
    const cat1 = verdict(
      "change-valid-1",
      contract.specification_id,
      "Satisfy",
    );
    const cat2 = verdict(
      "change-valid-1",
      contract.revocation.specification_id,
      "Inconclusive",
    );
    state.pressDone(
      {
        item: "valid",
        label: "Valid change",
        workflow: "change-valid-1",
        cat1: {
          id: cat1.id,
          outcome: cat1.outcome,
          authority: cat1.authority,
          revision: cat1.revision,
        },
        cat2: null,
        notes: ["Open: http://127.0.0.1:8080/verdicts/x"],
        event_ids: ["approval-7-1", "executor-8-1"],
        findings: [],
        moved: [],
      },
      [cat1, cat2, { ...cat1, id: "no-workflow", binding: "workflow-less" }],
    );
    const view = state.view(0, []);
    expect(view.current).toBeNull();
    expect(view.presses).toHaveLength(1);
    const [record] = view.presses;
    expect(record).toMatchObject({
      n: 1,
      item: "valid",
      workflow: "change-valid-1",
      started_at_ms: 1_000,
      finished_at_ms: 4_500,
      cat1: { id: cat1.id, outcome: "Satisfy" },
      cat2: null,
      event_ids: ["approval-7-1", "executor-8-1"],
    });
    expect(record?.finished_at_ms).toBeGreaterThanOrEqual(
      record?.started_at_ms ?? Infinity,
    );
    expect(view.verdicts).toEqual([
      {
        id: cat1.id,
        specification_id: contract.specification_id,
        binding: cat1.binding,
        workflow: "change-valid-1",
        outcome: "Satisfy",
        authority: "Provisional",
        revision: "1",
      },
      expect.objectContaining({ id: cat2.id, workflow: "change-valid-1" }),
      expect.objectContaining({ id: "no-workflow", workflow: null }),
    ]);
    // A restart is its own record, naming the outage it settles.
    state.menu(down);
    state.pressStarted(
      "restart",
      "Restart approval",
      "change-approval-silent-2",
    );
    state.pressDone(
      {
        item: "restart",
        label: "Restart approval",
        workflow: "change-approval-silent-2",
        cat1: null,
        cat2: null,
        notes: [],
        event_ids: [],
        findings: [],
        moved: [],
      },
      [],
    );
    expect(state.view(0, []).presses.map((press) => press.n)).toEqual([1, 2]);
    expect(state.view(0, []).presses[1]?.workflow).toBe(
      "change-approval-silent-2",
    );
    state.stopped();
    expect(state.view(0, []).phase).toBe("stopped");
  });

  it("carries the contract's two Specifications", () => {
    expect(specificationOf(contract)).toEqual({
      cat1: {
        id: "production.change.executor-requires-prior-approval",
        citation_anchor: contract.citation_anchor,
      },
      revocation: {
        id: "production.change.no-revocation-before-execution",
        citation_anchor: contract.revocation.citation_anchor,
      },
    });
    expect(controlOrigins("http://127.0.0.1:18620")).toEqual([
      "http://127.0.0.1:18620",
      "http://localhost:18620",
      "http://127.0.0.1:5173",
      "http://localhost:5173",
    ]);
    expect(controlOrigins("http://127.0.0.1:5173")).toEqual([
      "http://127.0.0.1:5173",
      "http://localhost:5173",
    ]);
  });
});

describe("menu inputs", () => {
  it("mergeMenuInputs resolves either", async () => {
    const first = createControlInput();
    const second = createControlInput();
    const merged = mergeMenuInputs(first, second);
    const next = merged.next();
    expect(second.offer("3")).toBe(true);
    await expect(next).resolves.toBe("3");
    expect(first.offer("1")).toBe(false);
    const again = merged.next();
    expect(first.offer("2")).toBe(true);
    await expect(again).resolves.toBe("2");
    expect(second.offer("4")).toBe(false);
    merged.close();
    await expect(first.next()).rejects.toThrow();
    await expect(second.next()).rejects.toThrow();
  });

  it("a control input offers only to a pending next", async () => {
    const input = createControlInput();
    expect(input.offer("1")).toBe(false);
    const next = input.next();
    expect(input.offer("2")).toBe(true);
    expect(input.offer("3")).toBe(false);
    await expect(next).resolves.toBe("2");
  });
});

describe("control server", () => {
  it("press is accepted only while the menu waits", async () => {
    const { state, input, press } = await serve();
    state.menu(up);
    const next = input.next();
    const reply = await press("1");
    expect(reply.status).toBe(202);
    expect(reply.body).toEqual({ accepted: true });
    expect(reply.headers["access-control-allow-origin"]).toBe(DEV);
    await expect(next).resolves.toBe("1");
  });

  it("refuses a press while running", async () => {
    const { state, input, press } = await serve();
    state.menu(up);
    const idle = await press("1");
    expect(idle.status).toBe(409);
    expect(idle.body).toEqual({ refused: BUSY_REFUSAL });
    expect(BUSY_REFUSAL).toBe("A scenario is running; wait for it to finish.");
    // A pending next during a run (the stop beat's Enter) is never pressed.
    const next = input.next();
    state.pressStarted("valid", "Valid change", "change-valid-1");
    const running = await press("1");
    expect(running.status).toBe(409);
    expect(running.body).toEqual({ refused: BUSY_REFUSAL });
    expect(await settled(next)).toBe(false);
    expect(input.offer("x")).toBe(true);
  });

  it("refuses quit and unknown keys", async () => {
    const { state, input, press } = await serve();
    state.menu(up);
    const next = input.next();
    const quit = await press("q");
    expect(quit.status).toBe(409);
    expect(quit.body).toEqual({ refused: QUIT_REFUSAL });
    expect(QUIT_REFUSAL).toBe("Quit from the terminal.");
    const unknown = await press("9");
    expect(unknown.status).toBe(409);
    const expected = chooseItem(up, "9");
    expect("refused" in expected && expected.refused).toBe(
      'Unknown choice "9"; choose 1-5, or q to quit.',
    );
    expect(unknown.body).toEqual(expected);
    const restart = await press("5");
    expect(restart.body).toEqual({ refused: APPROVAL_UP_REASON });
    const malformed = await press(5);
    expect(malformed.status).toBe(400);
    expect(await settled(next)).toBe(false);
  });

  it("judges a press against an outside exit", async () => {
    const processes: ProcessRow[] = [
      { name: "approval", pid: 4123, running: true },
    ];
    const { state, input, press } = await serve(processes);
    state.menu(up);
    const next = input.next();
    processes[0] = { name: "approval", pid: 4123, running: false };
    const refused = await press("1");
    expect(refused.status).toBe(409);
    expect(refused.body).toEqual({ refused: APPROVAL_DOWN_REASON });
    const restart = await press("5");
    expect(restart.status).toBe(202);
    await expect(next).resolves.toBe("5");
  });

  it("refuses a foreign origin", async () => {
    const { state, input, press, server } = await serve();
    state.menu(up);
    const next = input.next();
    const evil = await press("1", "http://evil.test");
    expect(evil.status).toBe(403);
    expect(evil.headers["access-control-allow-origin"]).toBeUndefined();
    const killed = await call(server.url, "POST", "/v1/demo/kill", {
      origin: "null",
    });
    expect(killed.status).toBe(403);
    expect(await settled(next)).toBe(false);
    const read = await call(server.url, "GET", "/v1/demo/state", {
      origin: "http://evil.test",
    });
    expect(read.status).toBe(200);
    expect(read.headers["access-control-allow-origin"]).toBeUndefined();
    const preflight = await call(server.url, "OPTIONS", "/v1/demo/press", {
      origin: "http://evil.test",
    });
    expect(preflight.status).toBe(403);
    expect(preflight.headers["access-control-allow-origin"]).toBeUndefined();
    for (const origin of [DEV, "http://localhost:5173", PERIPHERY]) {
      const allowed = await call(server.url, "OPTIONS", "/v1/demo/press", {
        origin,
      });
      expect(allowed.status).toBe(204);
      expect(allowed.headers["access-control-allow-origin"]).toBe(origin);
      expect(allowed.headers["access-control-allow-methods"]).toBe("GET, POST");
      expect(allowed.headers["access-control-allow-headers"]).toBe(
        "content-type",
      );
    }
    // No Origin at all is a terminal (curl), not a page: it may press.
    const terminal = await call(server.url, "POST", "/v1/demo/press", {
      body: JSON.stringify({ key: "1" }),
    });
    expect(terminal.status).toBe(202);
    await expect(next).resolves.toBe("1");
  });

  it("kill only while awaiting", async () => {
    const { state, input, kills, server, press } = await serve();
    const kill = () =>
      call(server.url, "POST", "/v1/demo/kill", { origin: DEV, body: "{}" });
    state.menu(up);
    const early = await kill();
    expect(early.status).toBe(409);
    expect(early.body).toMatchObject({ refused: expect.any(String) });
    expect(kills).toHaveLength(0);
    state.pressStarted(
      "stop",
      "Stop approval and act anyway",
      "change-approval-silent-1",
    );
    const pending = input.next();
    state.awaitingKill(4123, {
      sequenceEpoch: "1731600000000",
      lastEmitted: "1",
    });
    const view = state.view(0, []);
    expect(view.phase).toBe("awaiting-kill");
    expect(view.kill).toEqual({
      pid: 4123,
      sequence_epoch: "1731600000000",
      last_emitted: "1",
    });
    // A press now would be the stop beat's Enter: refused, never offered.
    expect((await press("1")).status).toBe(409);
    expect(await settled(pending)).toBe(false);
    const sent = await kill();
    expect(sent.status).toBe(202);
    expect(sent.body).toEqual({ accepted: true });
    expect(kills).toHaveLength(1);
    expect(state.view(0, []).phase).toBe("awaiting-kill");
    state.killDone();
    expect(state.view(0, []).phase).toBe("running");
    expect(state.view(0, []).kill).toBeNull();
    expect((await kill()).status).toBe(409);
  });

  it("serves the state with its Specifications, processes and log", async () => {
    const processes: ProcessRow[] = [
      { name: "approval", pid: 11, running: true },
      { name: "broker", pid: 12, running: true },
      { name: "executor", pid: 13, running: true },
      { name: "sentinel-periphery", pid: 14, running: true },
    ];
    const { state, server } = await serve(processes);
    state.menu(up);
    state.line("first");
    state.line("second");
    const reply = await call(server.url, "GET", "/v1/demo/state?since=1", {
      origin: PERIPHERY,
    });
    expect(reply.status).toBe(200);
    expect(reply.headers["access-control-allow-origin"]).toBe(PERIPHERY);
    expect(reply.body).toMatchObject({
      schema: "demo-control-v1",
      phase: "menu",
      processes,
      presses: [],
      verdicts: [],
      log: { cursor: 2, lines: [{ n: 2, text: "second" }] },
      specification: specificationOf(contract),
      periphery: PERIPHERY,
    });
    const malformed = await call(server.url, "GET", "/v1/demo/state?since=x");
    expect(malformed.status).toBe(400);
    const missing = await call(server.url, "GET", "/v1/nothing");
    expect(missing.status).toBe(404);
  });

  it("caps a request body at 1 KiB", async () => {
    const { state, input, server } = await serve();
    state.menu(up);
    const next = input.next();
    const reply = await call(server.url, "POST", "/v1/demo/press", {
      origin: DEV,
      body: JSON.stringify({ key: "1", pad: "x".repeat(2_048) }),
    });
    expect(reply.status).toBe(413);
    expect(await settled(next)).toBe(false);
  });
});
