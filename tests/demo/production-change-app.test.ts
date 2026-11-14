import { mkdtempSync, rmSync } from "node:fs";
import { createServer, type IncomingMessage, type Server } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { create, fromBinary, toBinary } from "@bufbuild/protobuf";
import { diag, DiagLogLevel, type DiagLogger } from "@opentelemetry/api";
import {
  afterAll,
  afterEach,
  beforeAll,
  describe,
  expect,
  it,
  vi,
} from "vitest";
import {
  DENIED_DECISION,
  PARTIAL_SUCCESS_WARNING,
  createRole,
  parseRoleArgs,
  type RoleInstance,
} from "../../demo/production-change-app";
import { readRoleState, writeRoleState } from "../../demo/role-state";
import type { Role } from "../../demo/role-commands";
import { REPO_ROOT, loadContract } from "../../demo/production-change-driver";
import {
  EventFilterSchema,
  EventMatchSchema,
  ProducerCompletenessSignalSchema,
  SpecificationFilterSchema,
  type ProducerCompletenessSignal,
} from "../../src/generated";
import {
  EVENT_FILTER_PAYLOAD_TYPE,
  decodeProbeLogExport,
  encodeProbeLogExport,
} from "../../src/otlp/log-codec";

const contract = loadContract(REPO_ROOT);
const IDLE_PLACEHOLDER = create(ProducerCompletenessSignalSchema);
const PIN = 1_700_000_000_000_000_000n;
const E0 = 1_700_000_000_000n;
const IDENTITY = {
  actor: "agent.remediation",
  target: "service/payments",
  operation: "deploy",
  parameters: "image=payments:2",
  workflow: "change-valid",
};
const KINDS = [contract.approval_kind, contract.effect_kind];

// ---------------------------------------------------------------------------
// A fake periphery on 127.0.0.1:0: records /v1/logs and /v1/traces in one
// timeline, and can delay, refuse or partially accept either route.
// ---------------------------------------------------------------------------

interface LogPost {
  handle: string;
  signal: ProducerCompletenessSignal;
}

type LogAnswer = number | Promise<number>;

interface FakePeriphery {
  base: string;
  timeline: string[];
  logs: LogPost[];
  traces: Buffer[];
  onLog: (post: LogPost, index: number) => LogAnswer;
  onTrace: (body: Buffer) => Buffer;
  /** The canned `GET /v1/verdicts` body (#474 T4). */
  verdicts: unknown;
  /** Runs inside each `GET /v1/verdicts`, before it answers. */
  onVerdicts: () => Promise<void> | void;
  /** `requested` and `completed` for each `GET /v1/evaluations/queue` (#454). */
  onQueue: () => { requested: number; completed: number };
  close(): Promise<void>;
}

function decl(signal: ProducerCompletenessSignal): string {
  return `${signal.sequenceEpoch.toString()}:${String(signal.lastEmitted)}/${String(signal.completeThrough)}@${String(signal.acknowledgedFilterEpoch)}`;
}

function readAll(request: IncomingMessage): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    request.on("data", (chunk: Buffer) => chunks.push(chunk));
    request.on("end", () => resolve(Buffer.concat(chunks)));
    request.on("error", reject);
  });
}

const servers: Server[] = [];

async function listen(server: Server): Promise<string> {
  servers.push(server);
  await new Promise<void>((resolve) => {
    server.listen(0, "127.0.0.1", () => resolve());
  });
  const address = server.address();
  if (address === null || typeof address === "string") {
    throw new Error("no port");
  }
  return `http://127.0.0.1:${String(address.port)}`;
}

function closeServer(server: Server): Promise<void> {
  return new Promise((resolve) => {
    server.closeAllConnections();
    server.close(() => resolve());
  });
}

async function fakePeriphery(): Promise<FakePeriphery> {
  const fake: FakePeriphery = {
    base: "",
    timeline: [],
    logs: [],
    traces: [],
    onLog: () => 200,
    onTrace: () => Buffer.alloc(0),
    verdicts: { items: [] },
    onVerdicts: () => undefined,
    onQueue: () => ({ requested: 0, completed: 0 }),
    close: () => Promise.resolve(),
  };
  const server = createServer((request, response) => {
    void readAll(request).then(async (body) => {
      if (request.url === "/v1/evaluations/queue" && request.method === "GET") {
        fake.timeline.push("settle");
        const { requested, completed } = fake.onQueue();
        response.writeHead(200, { "content-type": "application/json" });
        response.end(
          JSON.stringify({
            requested,
            completed,
            idle: completed >= requested,
            passes: completed,
            coalesced: 0,
            failed_passes: 0,
            pushes: { sent: 0, failed: 0, unchanged: 0, owed: 0 },
          }),
        );
        return;
      }
      if (request.url === "/v1/verdicts" && request.method === "GET") {
        fake.timeline.push("verdicts");
        await fake.onVerdicts();
        response.writeHead(200, { "content-type": "application/json" });
        response.end(JSON.stringify(fake.verdicts));
        return;
      }
      if (request.url === "/v1/logs") {
        const [log] = decodeProbeLogExport(body);
        if (log === undefined || log.body.kind !== "bytes") {
          response.writeHead(400);
          response.end();
          return;
        }
        const post = {
          handle: String(request.headers["x-sentinel-source-handle"]),
          signal: fromBinary(ProducerCompletenessSignalSchema, log.body.value),
        };
        const index = fake.logs.push(post) - 1;
        fake.timeline.push(`logs ${decl(post.signal)}`);
        const status = await fake.onLog(post, index);
        response.writeHead(status);
        response.end();
        return;
      }
      if (request.url === "/v1/traces") {
        fake.traces.push(body);
        fake.timeline.push("traces");
        response.writeHead(200, { "content-type": "application/x-protobuf" });
        response.end(fake.onTrace(body));
        return;
      }
      response.writeHead(404);
      response.end();
    });
  });
  fake.base = await listen(server);
  fake.close = () => closeServer(server);
  return fake;
}

/** `ExportTraceServiceResponse { partial_success { rejected_spans, error_message } }`. */
function partialSuccess(rejected: number, text: string): Buffer {
  const encoded = Buffer.from(text);
  const inner = Buffer.concat([
    rejected > 0 ? Buffer.from([0x08, rejected]) : Buffer.alloc(0),
    Buffer.from([0x12, encoded.length]),
    encoded,
  ]);
  return Buffer.concat([Buffer.from([0x0a, inner.length]), inner]);
}

/**
 * Every exported Event with its OTLP trace and parent identifiers left out: name, start and
 * end time, and attributes, as raw protobuf bytes. Two exports of the same
 * cached Event must give the same digest.
 */
function eventDigests(body: Buffer): string[] {
  const digests: string[] = [];
  const fields = (bytes: Buffer): Array<{ field: number; value: Buffer }> => {
    const out: Array<{ field: number; value: Buffer }> = [];
    let pos = 0;
    const varint = (): number => {
      let value = 0;
      let shift = 0;
      for (;;) {
        const byte = bytes[pos] ?? 0;
        pos += 1;
        value += (byte & 0x7f) * 2 ** shift;
        if ((byte & 0x80) === 0) return value;
        shift += 7;
      }
    };
    while (pos < bytes.length) {
      const tag = varint();
      const field = Math.floor(tag / 8);
      const wire = tag % 8;
      const start = pos;
      if (wire === 0) varint();
      else if (wire === 1) pos += 8;
      else if (wire === 5) pos += 4;
      else if (wire === 2) {
        const length = varint();
        out.push({ field, value: bytes.subarray(pos, pos + length) });
        pos += length;
        continue;
      }
      out.push({ field, value: bytes.subarray(start, pos) });
    }
    return out;
  };
  for (const resource of fields(body).filter((f) => f.field === 1)) {
    for (const scope of fields(resource.value).filter((f) => f.field === 2)) {
      for (const otlp of fields(scope.value).filter((f) => f.field === 2)) {
        digests.push(
          fields(otlp.value)
            .filter((f) => [5, 7, 8, 9].includes(f.field))
            .map((f) => `${String(f.field)}:${f.value.toString("hex")}`)
            .join(","),
        );
      }
    }
  }
  return digests;
}

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

const exitSpy = vi.spyOn(process, "exit");
const roles: RoleInstance[] = [];
let periphery: FakePeriphery;

beforeAll(() => {
  exitSpy.mockImplementation(() => {
    throw new Error("createRole must never call process.exit");
  });
});

afterEach(async () => {
  await Promise.all(roles.splice(0).map((role) => role.close()));
  await Promise.all(servers.splice(0).map((server) => closeServer(server)));
  diag.disable();
});

afterAll(() => {
  expect(exitSpy).not.toHaveBeenCalled();
  exitSpy.mockRestore();
});

async function start(
  role: Role,
  options: {
    heartbeatMs?: number;
    diagnostics?: string[];
    timing?: boolean;
    monotonic?: () => bigint;
    stateDir?: string;
    resume?: boolean;
  } = {},
): Promise<RoleInstance> {
  const instance = await createRole({
    role,
    clock: { nowNanos: () => PIN },
    heartbeatMs: options.heartbeatMs ?? 0,
    diagnostics: (line) => options.diagnostics?.push(line),
    ...(options.timing === undefined ? {} : { timing: options.timing }),
    ...(options.stateDir === undefined ? {} : { stateDir: options.stateDir }),
    ...(options.resume === undefined ? {} : { resume: options.resume }),
    ...(options.monotonic === undefined
      ? {}
      : { monotonic: options.monotonic }),
  });
  roles.push(instance);
  return instance;
}

async function ask(
  role: RoleInstance,
  command: Record<string, unknown>,
): Promise<Record<string, unknown>> {
  return role.command(JSON.stringify(command));
}

async function pushFilter(
  role: RoleInstance,
  epoch: bigint,
  kinds: string[] = KINDS,
): Promise<void> {
  const filter = create(EventFilterSchema, {
    epoch,
    specifications: [
      create(SpecificationFilterSchema, {
        specificationId: contract.specification_id,
        specificationVersion: "v1",
        eventMatch: create(EventMatchSchema, { eventKinds: kinds }),
      }),
    ],
  });
  const response = await fetch(String(role.ready.probeLogUrl), {
    method: "POST",
    headers: { "content-type": "application/x-protobuf" },
    body: Buffer.from(
      encodeProbeLogExport({
        payloadType: EVENT_FILTER_PAYLOAD_TYPE,
        body: toBinary(EventFilterSchema, filter),
      }),
    ),
  });
  expect(response.status).toBe(200);
}

async function waitFor(
  what: string,
  predicate: () => boolean | Promise<boolean>,
  timeoutMs = 2_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error(`timed out waiting for ${what}`);
}

/** Connects, then pushes Filter epoch 2 and waits for its acknowledgement. */
async function connected(
  role: RoleInstance,
  extra: Record<string, unknown> = {},
  kinds: string[] = KINDS,
): Promise<void> {
  const reply = await ask(role, {
    cmd: "connect",
    base: periphery.base,
    ...extra,
  });
  expect(reply, JSON.stringify(reply)).toMatchObject({
    ok: true,
    posts: [200],
  });
  const before = periphery.logs.length;
  await pushFilter(role, 2n, kinds);
  await waitFor("the Filter acknowledgement", async () => {
    const status = await ask(role, { cmd: "status" });
    return (
      periphery.logs.length >= before + 1 &&
      JSON.stringify(status.lastPost) ===
        JSON.stringify({ status: 200, filterEpoch: "2" })
    );
  });
}

function approvalUrl(role: RoleInstance): string {
  return String(role.ready.approvalUrl);
}

function postApproval(
  role: RoleInstance,
  identity: Record<string, string> = IDENTITY,
): Promise<{ status: number; body: Record<string, unknown> }> {
  return fetch(approvalUrl(role), {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(identity),
  }).then(async (response) => ({
    status: response.status,
    body: recordOf(JSON.parse(await response.text())),
  }));
}

function recordOf(value: unknown): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new Error("expected a JSON object");
  }
  return Object.fromEntries(Object.entries(value));
}

/** A stand-in approval endpoint that records into the periphery's timeline. */
async function approvalStub(): Promise<{ url: string; requests: string[] }> {
  const requests: string[] = [];
  let next = 0;
  const server = createServer((request, response) => {
    void readAll(request).then((body) => {
      next += 1;
      requests.push(body.toString("utf8"));
      periphery.timeline.push("approval request");
      response.writeHead(200, { "content-type": "application/json" });
      response.end(
        JSON.stringify({
          ok: true,
          eventId: `approval-stub-${String(next)}`,
          sequenceEpoch: "7",
          sequenceNumber: "1",
          delivered: true,
          posts: [200],
        }),
      );
    });
  });
  const base = await listen(server);
  return { url: `${base}/v1/approvals`, requests };
}

function resetPeriphery(): void {
  periphery.timeline.length = 0;
  periphery.logs.length = 0;
  periphery.traces.length = 0;
  periphery.onLog = () => 200;
  periphery.onTrace = () => Buffer.alloc(0);
  periphery.verdicts = { items: [] };
  periphery.onVerdicts = () => undefined;
}

describe("production-change role (in process, against a fake periphery)", () => {
  beforeAll(async () => {
    periphery = await fakePeriphery();
    servers.splice(0);
  });

  afterAll(async () => {
    await periphery.close();
  });

  afterEach(() => {
    resetPeriphery();
  });

  it("approval: exports the Event it names, then closes, and replies with that id", async () => {
    const approval = await start("approval");
    expect(approval.ready.approvalUrl).toMatch(
      /^http:\/\/127\.0\.0\.1:\d+\/v1\/approvals$/,
    );
    await connected(approval);
    expect(periphery.logs.map((post) => decl(post.signal))).toEqual([
      `${E0.toString()}:1/0@0`,
      `${E0.toString()}:1/0@2`,
    ]);
    const answer = await postApproval(approval);
    expect(answer.status).toBe(200);
    const eventId = `approval-${E0.toString()}-1`;
    expect(answer.body).toMatchObject({
      ok: true,
      eventId,
      sequenceEpoch: E0.toString(),
      sequenceNumber: "1",
      delivered: true,
      posts: [200],
    });
    expect(periphery.traces).toHaveLength(1);
    expect(periphery.traces[0]?.includes(Buffer.from(eventId))).toBe(true);
    expect(periphery.timeline.slice(-2)).toEqual([
      "traces",
      `logs ${E0.toString()}:1/1@2`,
    ]);
    const status = await ask(approval, { cmd: "status" });
    expect(status.lastDelivered).toEqual({
      eventId,
      sequenceEpoch: E0.toString(),
      sequenceNumber: "1",
    });
    expect(status.refusedPosts).toBe(0);
  });

  it("stall-next: reports the stall only after its open post returns 200, and never exports or replies", async () => {
    const approval = await start("approval");
    await connected(approval);
    expect((await postApproval(approval)).status).toBe(200);
    expect(await ask(approval, { cmd: "stall-next" })).toMatchObject({
      ok: true,
    });
    let release: (status: number) => void = () => undefined;
    periphery.onLog = () =>
      new Promise<number>((resolve) => {
        release = resolve;
      });
    let answered = false;
    const pending = postApproval(approval).then(
      () => {
        answered = true;
      },
      () => undefined,
    );
    const open = `${(E0 + 1n).toString()}:1/0@2`;
    await waitFor("the open post", () =>
      periphery.timeline.includes(`logs ${open}`),
    );
    expect((await ask(approval, { cmd: "status" })).stalled).toBeUndefined();
    release(200);
    await waitFor(
      "the stall",
      async () =>
        (await ask(approval, { cmd: "status" })).stalled !== undefined,
    );
    expect((await ask(approval, { cmd: "status" })).stalled).toEqual({
      sequenceEpoch: (E0 + 1n).toString(),
      lastEmitted: "1",
      completeThrough: "0",
      posted: 200,
    });
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(answered).toBe(false);
    expect(periphery.traces).toHaveLength(1);
    await ask(approval, { cmd: "quit" });
    await approval.close();
    await pending;
    expect(answered).toBe(false);
    expect(periphery.traces).toHaveLength(1);
  });

  it("stall-next: a refused open post is reported and the request is answered 502", async () => {
    const approval = await start("approval");
    await connected(approval);
    await ask(approval, { cmd: "stall-next" });
    periphery.onLog = () => 409;
    const answer = await postApproval(approval);
    expect(answer.status).toBe(502);
    expect(answer.body).toMatchObject({ ok: false, posts: [409] });
    const status = await ask(approval, { cmd: "status" });
    expect(status.stalled).toMatchObject({ posted: 409 });
    expect(status.refusedPosts).toBe(1);
    expect(periphery.traces).toHaveLength(0);
  });

  it("executor: declares its new epoch before the approval sees the request, and names the returned id", async () => {
    const stub = await approvalStub();
    const executor = await start("executor");
    await connected(executor, { approvalUrl: stub.url });
    const valid = await ask(executor, { cmd: "request-approval", ...IDENTITY });
    expect(valid).toMatchObject({
      ok: true,
      posts: [],
      approval: { eventId: "approval-stub-1", posts: [200] },
    });
    const executed = await ask(executor, {
      cmd: "execute",
      workflow: "change-valid",
    });
    expect(executed).toMatchObject({
      ok: true,
      posts: [200],
      eventId: `executor-${E0.toString()}-1`,
      parentEventId: "approval-stub-1",
    });
    expect(
      periphery.traces.at(-1)?.includes(Buffer.from("approval-stub-1")),
    ).toBe(true);
    periphery.timeline.length = 0;
    const second = await ask(executor, {
      cmd: "request-approval",
      ...IDENTITY,
      workflow: "change-wrong-target",
    });
    expect(second).toMatchObject({ ok: true, posts: [200] });
    expect(periphery.timeline).toEqual([
      `logs ${(E0 + 1n).toString()}:1/0@2`,
      "approval request",
    ]);
    expect(stub.requests).toHaveLength(2);
    expect(JSON.parse(stub.requests[1] ?? "{}")).toEqual({
      ...IDENTITY,
      workflow: "change-wrong-target",
    });
    const wrong = await ask(executor, {
      cmd: "execute",
      workflow: "change-wrong-target",
      effectTarget: "service/billing",
    });
    expect(wrong).toMatchObject({
      ok: true,
      parentEventId: "approval-stub-2",
      eventId: `executor-${(E0 + 1n).toString()}-1`,
    });
    expect(String(wrong.identity)).toContain("target=service/billing");
  });

  describe("revocation (#469)", () => {
    const REVOKED = { ...IDENTITY, workflow: "change-revoked" };
    const WITH_REVOCATION = [...KINDS, contract.revocation_kind];

    function postStatus(
      role: RoleInstance,
      identity: Record<string, string>,
    ): Promise<{ status: number; body: Record<string, unknown> }> {
      return fetch(`${approvalUrl(role)}/status`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(identity),
      }).then(async (response) => ({
        status: response.status,
        body: recordOf(JSON.parse(await response.text())),
      }));
    }

    it("revocable-next declares a revocation slot in the approval's own epoch, and revoke fills it", async () => {
      const approval = await start("approval");
      await connected(approval, {}, WITH_REVOCATION);
      // Spend E0, as the valid beat does; the revocable approval opens E1.
      expect((await postApproval(approval)).status).toBe(200);
      const E1 = E0 + 1n;
      expect(await ask(approval, { cmd: "revocable-next" })).toMatchObject({
        ok: true,
      });
      periphery.timeline.length = 0;
      const granted = await postApproval(approval, REVOKED);
      const approvalId = `approval-${E1.toString()}-1`;
      expect(granted.status).toBe(200);
      expect(granted.body).toMatchObject({
        ok: true,
        eventId: approvalId,
        sequenceEpoch: E1.toString(),
        sequenceNumber: "1",
      });
      // Delivered at 1; the close declares (2, 1): slot 2 is open.
      expect(periphery.timeline).toEqual([
        "traces",
        `logs ${E1.toString()}:2/1@2`,
      ]);
      const held = await ask(approval, { cmd: "status" });
      expect(held.revocationSlots).toEqual({
        [`actor=agent.remediation|target=service/payments|operation=deploy|parameters=image=payments:2|workflow=change-revoked`]:
          {
            sequenceEpoch: E1.toString(),
            sequenceNumber: "2",
            approval: approvalId,
          },
      });

      // Status emits nothing.
      const traces = periphery.traces.length;
      const logs = periphery.logs.length;
      expect((await postStatus(approval, REVOKED)).body).toMatchObject({
        ok: true,
        eventId: approvalId,
        state: "granted",
      });
      expect(periphery.traces).toHaveLength(traces);
      expect(periphery.logs).toHaveLength(logs);

      periphery.timeline.length = 0;
      const revoked = await ask(approval, { cmd: "revoke", ...REVOKED });
      const revocationId = `approval-${E1.toString()}-2`;
      expect(revoked).toMatchObject({
        ok: true,
        cmd: "revoke",
        posts: [200],
        eventId: revocationId,
        sequenceEpoch: E1.toString(),
        sequenceNumber: "2",
        parentEventId: approvalId,
      });
      // Same epoch as the approval: the window that holds one holds both.
      expect(periphery.timeline).toEqual([
        "traces",
        `logs ${E1.toString()}:2/2@2`,
      ]);
      expect(
        periphery.traces
          .at(-1)
          ?.includes(Buffer.from(contract.revocation_kind)),
      ).toBe(true);
      expect((await postStatus(approval, REVOKED)).body).toMatchObject({
        ok: true,
        eventId: revocationId,
        state: "revoked",
      });
      expect(
        (await ask(approval, { cmd: "status" })).revocationSlots,
      ).toBeUndefined();
    });

    it("revocable-next on a fresh E0: the approval and its revocation share the barrier epoch", async () => {
      const approval = await start("approval");
      await connected(approval, {}, WITH_REVOCATION);
      await ask(approval, { cmd: "revocable-next" });
      expect((await postApproval(approval)).body).toMatchObject({
        ok: true,
        eventId: `approval-${E0.toString()}-1`,
        sequenceEpoch: E0.toString(),
      });
      expect(periphery.timeline.slice(-2)).toEqual([
        "traces",
        `logs ${E0.toString()}:2/1@2`,
      ]);
      expect(await ask(approval, { cmd: "revoke", ...IDENTITY })).toMatchObject(
        { ok: true, eventId: `approval-${E0.toString()}-2` },
      );
      expect(periphery.timeline.slice(-2)).toEqual([
        "traces",
        `logs ${E0.toString()}:2/2@2`,
      ]);
    });

    it("revoke refuses an identity with no declared slot, and status 404s an unknown identity", async () => {
      const approval = await start("approval");
      await connected(approval, {}, WITH_REVOCATION);
      expect(await ask(approval, { cmd: "revoke", ...REVOKED })).toMatchObject({
        ok: false,
        cmd: "revoke",
      });
      expect(
        String((await ask(approval, { cmd: "revoke", ...REVOKED })).error),
      ).toContain("holds no declared revocation slot");
      expect(periphery.traces).toHaveLength(0);
      expect((await postStatus(approval, REVOKED)).status).toBe(404);
    });

    it("the executor's confirm-approval names the revocation the approval role reports", async () => {
      const approval = await start("approval");
      await connected(approval, {}, WITH_REVOCATION);
      const executor = await start("executor");
      await connected(
        executor,
        { approvalUrl: approvalUrl(approval) },
        WITH_REVOCATION,
      );
      // Spend both roles' E0 with the valid action.
      await ask(executor, { cmd: "request-approval", ...IDENTITY });
      await ask(executor, { cmd: "execute", workflow: "change-valid" });

      await ask(approval, { cmd: "revocable-next" });
      const requested = await ask(executor, {
        cmd: "request-approval",
        ...REVOKED,
      });
      const approvalId = String(recordOf(requested.approval).eventId);
      const revoked = await ask(approval, { cmd: "revoke", ...REVOKED });
      const confirmed = await ask(executor, {
        cmd: "confirm-approval",
        workflow: "change-revoked",
      });
      expect(confirmed).toMatchObject({
        ok: true,
        cmd: "confirm-approval",
        posts: [],
        eventId: revoked.eventId,
        previous: approvalId,
        state: "revoked",
      });
      const executed = await ask(executor, {
        cmd: "execute",
        workflow: "change-revoked",
      });
      expect(executed).toMatchObject({
        ok: true,
        parentEventId: revoked.eventId,
      });
    });
  });

  describe("restart (any-order demo)", () => {
    const STALLED = { ...IDENTITY, workflow: "change-approval-silent-1" };
    const made: string[] = [];
    /** A role state dir this test removes afterwards. */
    const tempDir = (): string => {
      const dir = mkdtempSync(join(tmpdir(), "sntl-role-"));
      made.push(dir);
      return dir;
    };

    afterEach(() => {
      for (const dir of made.splice(0)) {
        rmSync(dir, { recursive: true, force: true });
      }
    });

    it("resume: a restarted approval delivers a denial into the slot it stalled on, then closes the epoch", async () => {
      const stateDir = tempDir();
      const first = await start("approval", { stateDir });
      await connected(first);
      expect((await postApproval(first)).status).toBe(200); // spends E0
      await ask(first, { cmd: "stall-next" });
      void postApproval(first, STALLED).catch(() => undefined);
      await waitFor(
        "the stall",
        async () => (await ask(first, { cmd: "status" })).stalled !== undefined,
      );
      expect(readRoleState(stateDir, "approval")?.stalled).toEqual({
        epoch: (E0 + 1n).toString(),
        sequence: "1",
        identity: STALLED,
      });
      await first.close(); // a crash: nothing is posted or exported
      resetPeriphery();
      const second = await start("approval", { stateDir, resume: true });
      expect(
        await ask(second, { cmd: "connect", base: periphery.base }),
      ).toMatchObject({ ok: true, posts: [200] });
      expect(periphery.logs.map((post) => decl(post.signal))).toEqual([
        `${(E0 + 1n).toString()}:1/0@2`,
      ]);
      expect((await ask(second, { cmd: "status" })).resumable).toEqual({
        sequenceEpoch: (E0 + 1n).toString(),
        sequenceNumber: "1",
        identity:
          "actor=agent.remediation|target=service/payments|operation=deploy|parameters=image=payments:2|workflow=change-approval-silent-1",
      });
      expect(await ask(second, { cmd: "deny-stalled" })).toMatchObject({
        ok: true,
        cmd: "deny-stalled",
        posts: [200],
        eventId: `approval-${(E0 + 1n).toString()}-1`,
        sequenceEpoch: (E0 + 1n).toString(),
        sequenceNumber: "1",
        identity:
          "actor=agent.remediation|target=service/payments|operation=deploy|parameters=image=payments:2|workflow=change-approval-silent-1",
      });
      expect(periphery.traces).toHaveLength(1);
      expect(periphery.traces[0]?.includes(Buffer.from(DENIED_DECISION))).toBe(
        true,
      );
      expect(
        periphery.traces[0]?.includes(Buffer.from(contract.decision_granted)),
      ).toBe(false);
      expect(periphery.timeline.slice(-2)).toEqual([
        "traces",
        `logs ${(E0 + 1n).toString()}:1/1@2`,
      ]);
      expect(await ask(second, { cmd: "deny-stalled" })).toMatchObject({
        ok: false,
        error:
          "nothing is stalled: deny-stalled needs a role resumed from a stalled request",
      });
      expect((await postApproval(second)).body).toMatchObject({
        ok: true,
        eventId: `approval-${(E0 + 2n).toString()}-1`,
      });
    });

    it("a fresh start with saved state acknowledges the saved Filter on an epoch after the saved one", async () => {
      const stateDir = tempDir();
      const first = await start("approval", { stateDir });
      await connected(first);
      await postApproval(first);
      await first.close();
      resetPeriphery();
      const second = await start("approval", { stateDir });
      expect(
        await ask(second, { cmd: "connect", base: periphery.base }),
      ).toMatchObject({ ok: true, posts: [200] });
      expect(periphery.logs.map((post) => decl(post.signal))).toEqual([
        `${(E0 + 1n).toString()}:1/0@2`,
      ]);
      expect((await ask(second, { cmd: "deny-stalled" })).ok).toBe(false);
    });

    it("resume without saved state is refused before the role is ready", async () => {
      const clock = { nowNanos: () => PIN };
      await expect(
        createRole({
          role: "approval",
          clock,
          heartbeatMs: 0,
          stateDir: tempDir(),
          resume: true,
        }),
      ).rejects.toThrow(/no saved state for approval/);
      await expect(
        createRole({
          role: "approval",
          clock,
          heartbeatMs: 0,
          env: {},
          resume: true,
        }),
      ).rejects.toThrow(/SENTINEL_DEMO_ROLE_STATE_DIR/);
    });

    it("resume is refused before ready unless the saved stall is an allocated, undelivered slot of the saved epoch", async () => {
      const stateDir = tempDir();
      const first = await start("approval", { stateDir });
      await connected(first);
      await postApproval(first); // spends E0: saved, but nothing stalled
      await first.close();
      const clock = { nowNanos: () => PIN };
      await expect(
        createRole({
          role: "approval",
          clock,
          heartbeatMs: 0,
          stateDir,
          resume: true,
        }),
      ).rejects.toThrow(
        "--resume found no stalled request in the saved state for approval",
      );
      const saved = readRoleState(stateDir, "approval");
      if (saved === undefined) throw new Error("no saved state");
      const identity = { ...IDENTITY, workflow: "change-approval-silent-1" };
      writeRoleState(stateDir, {
        ...saved,
        stalled: { epoch: "1", sequence: "1", identity },
      });
      await expect(
        createRole({
          role: "approval",
          clock,
          heartbeatMs: 0,
          stateDir,
          resume: true,
        }),
      ).rejects.toThrow(
        `--resume refused: the saved stalled slot 1/1 is not on the saved Sequence Epoch ${E0.toString()}`,
      );
      writeRoleState(stateDir, {
        ...saved,
        stalled: { epoch: saved.sequence.epoch, sequence: "1", identity },
      });
      await expect(
        createRole({
          role: "approval",
          clock,
          heartbeatMs: 0,
          stateDir,
          resume: true,
        }),
      ).rejects.toThrow(
        `--resume refused: the saved stalled slot ${E0.toString()}/1 was already delivered`,
      );
      writeRoleState(stateDir, {
        ...saved,
        stalled: { epoch: saved.sequence.epoch, sequence: "2", identity },
      });
      await expect(
        createRole({
          role: "approval",
          clock,
          heartbeatMs: 0,
          stateDir,
          resume: true,
        }),
      ).rejects.toThrow(
        `--resume refused: the saved stalled slot ${E0.toString()}/2 was never allocated on Sequence Epoch ${E0.toString()}`,
      );
    });

    it("executor: reconnect-approval sends the next request to the restarted approval's URL", async () => {
      const before = await approvalStub();
      const after = await approvalStub();
      const executor = await start("executor");
      await connected(executor, { approvalUrl: before.url });
      expect(
        await ask(executor, {
          cmd: "reconnect-approval",
          approvalUrl: "http://example.com/v1/approvals",
        }),
      ).toMatchObject({
        ok: false,
        error: "approvalUrl must be a loopback http URL",
      });
      expect(
        await ask(executor, {
          cmd: "reconnect-approval",
          approvalUrl: after.url,
        }),
      ).toEqual({ ok: true, cmd: "reconnect-approval" });
      expect(
        (await ask(executor, { cmd: "request-approval", ...IDENTITY })).ok,
      ).toBe(true);
      expect([before.requests.length, after.requests.length]).toEqual([0, 1]);
    });

    it("parses the role and --resume from argv", () => {
      expect(parseRoleArgs(["approval"])).toEqual({
        role: "approval",
        resume: false,
      });
      expect(parseRoleArgs(["approval", "--resume"])).toEqual({
        role: "approval",
        resume: true,
      });
      expect(() => parseRoleArgs(["approval", "--resum"])).toThrow(
        "unknown role argument --resum",
      );
    });
  });

  it("executor: a refused open declaration sends no approval request", async () => {
    const stub = await approvalStub();
    const executor = await start("executor");
    await connected(executor, { approvalUrl: stub.url });
    await ask(executor, { cmd: "request-approval", ...IDENTITY });
    await ask(executor, { cmd: "execute", workflow: "change-valid" });
    periphery.onLog = () => 409;
    const refused = await ask(executor, {
      cmd: "request-approval",
      ...IDENTITY,
      workflow: "change-refused",
    });
    expect(refused).toMatchObject({ ok: false, posts: [409] });
    expect(refused.approval).toBeUndefined();
    expect(stub.requests).toHaveLength(1);
  });

  it("executor: a failed approval request keeps the reservation as failed", async () => {
    const executor = await start("executor");
    await connected(executor, {
      approvalUrl: "http://127.0.0.1:1/v1/approvals",
    });
    const failed = await ask(executor, {
      cmd: "request-approval",
      ...IDENTITY,
    });
    expect(failed.ok).toBe(false);
    expect(failed.approval).toBeUndefined();
    const status = await ask(executor, { cmd: "status" });
    expect(status.reservations).toEqual({
      "change-valid": {
        sequenceEpoch: E0.toString(),
        sequenceNumber: "1",
        approval: "failed",
      },
    });
    expect(
      await ask(executor, { cmd: "execute", workflow: "change-valid" }),
    ).toMatchObject({ ok: false });
    const unapproved = await ask(executor, {
      cmd: "execute-unapproved",
      ...IDENTITY,
    });
    expect(unapproved).toMatchObject({
      ok: true,
      eventId: `executor-${E0.toString()}-1`,
      posts: [200],
    });
    expect(unapproved.parentEventId).toBeUndefined();
    expect(
      (await ask(executor, { cmd: "status" })).reservations,
    ).toBeUndefined();
  });

  describe("delivery check against the installed otlp-exporter-base", () => {
    it("a partial success with rejected Events is not delivered: no close, complete_through stays", async () => {
      const approval = await start("approval");
      await connected(approval);
      periphery.onTrace = () =>
        partialSuccess(1, "append_events conflicted: slot_conflict");
      const posts = periphery.logs.length;
      const reply = await ask(approval, { cmd: "approve", ...IDENTITY });
      expect(reply).toMatchObject({ ok: false, posts: [] });
      expect(String(reply.error)).toContain("rejected 1");
      expect(periphery.traces).toHaveLength(1);
      expect(periphery.logs).toHaveLength(posts);
      const status = await ask(approval, { cmd: "status" });
      expect(status.completeThrough).toBe("0");
      expect(status.lastDelivered).toBeUndefined();
    });

    it("an Event the Filter drops is not delivered", async () => {
      const approval = await start("approval");
      await connected(approval, {}, [contract.effect_kind]);
      const posts = periphery.logs.length;
      const reply = await ask(approval, { cmd: "approve", ...IDENTITY });
      expect(reply).toMatchObject({ ok: false, admitted: false, posts: [] });
      expect(periphery.traces).toHaveLength(0);
      expect(periphery.logs).toHaveLength(posts);
      expect((await ask(approval, { cmd: "status" })).completeThrough).toBe(
        "0",
      );
    });

    it("a partial success with zero rejected Events is delivered, and the previous diag logger is restored", async () => {
      const seen: string[] = [];
      const testLogger: DiagLogger = {
        error: () => undefined,
        info: () => undefined,
        debug: () => undefined,
        verbose: () => undefined,
        warn: (text) => seen.push(text),
      };
      diag.setLogger(testLogger, DiagLogLevel.WARN);
      const approval = await start("approval");
      await connected(approval);
      periphery.onTrace = () => partialSuccess(0, "an unrelated note");
      const reply = await ask(approval, { cmd: "approve", ...IDENTITY });
      expect(reply).toMatchObject({ ok: true, posts: [200] });
      expect((await ask(approval, { cmd: "status" })).completeThrough).toBe(
        "1",
      );
      expect(seen).toContain(PARTIAL_SUCCESS_WARNING);
      diag.warn("after the flush");
      expect(seen.at(-1)).toBe("after the flush");
    });
  });

  it("hold-next and flush: replies undelivered only after the open post, then exports and closes", async () => {
    const approval = await start("approval");
    await connected(approval);
    await ask(approval, { cmd: "approve", ...IDENTITY });
    expect(await ask(approval, { cmd: "hold-next" })).toMatchObject({
      ok: true,
    });
    let release: (status: number) => void = () => undefined;
    periphery.onLog = () =>
      new Promise<number>((resolve) => {
        release = resolve;
      });
    let answered = false;
    const pending = postApproval(approval, {
      ...IDENTITY,
      workflow: "change-reordered",
    }).then((answer) => {
      answered = true;
      return answer;
    });
    await waitFor("the open post", () =>
      periphery.timeline.includes(`logs ${(E0 + 1n).toString()}:1/0@2`),
    );
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(answered).toBe(false);
    release(200);
    periphery.onLog = () => 200;
    const held = await pending;
    const eventId = `approval-${(E0 + 1n).toString()}-1`;
    expect(held.body).toMatchObject({
      ok: true,
      delivered: false,
      eventId,
      posts: [200],
    });
    expect(periphery.traces).toHaveLength(1);
    const flushed = await ask(approval, { cmd: "flush" });
    expect(flushed).toMatchObject({ ok: true, eventId, posts: [200] });
    expect(periphery.traces).toHaveLength(2);
    expect(periphery.traces[1]?.includes(Buffer.from(eventId))).toBe(true);
    expect(periphery.timeline.slice(-2)).toEqual([
      "traces",
      `logs ${(E0 + 1n).toString()}:1/1@2`,
    ]);
  });

  it("redeliver: refuses before any delivery, then repeats the cached Event exactly", async () => {
    const approval = await start("approval");
    await connected(approval);
    expect(await ask(approval, { cmd: "redeliver" })).toMatchObject({
      ok: false,
      error: "nothing has been delivered yet",
    });
    const first = await ask(approval, { cmd: "approve", ...IDENTITY });
    expect(first.ok).toBe(true);
    const before = await ask(approval, { cmd: "status" });
    const posts = periphery.logs.length;
    periphery.onTrace = () =>
      partialSuccess(0, "append_events classified 1 deliveries as duplicate");
    const again = await ask(approval, { cmd: "redeliver" });
    expect(again).toMatchObject({
      ok: true,
      posts: [],
      eventId: first.eventId,
      sequenceEpoch: first.sequenceEpoch,
      sequenceNumber: first.sequenceNumber,
    });
    expect(periphery.logs).toHaveLength(posts);
    expect(await ask(approval, { cmd: "status" })).toEqual(before);
    expect(periphery.traces).toHaveLength(2);
    const [original, repeated] = periphery.traces.map(eventDigests);
    expect(original).toHaveLength(1);
    expect(repeated).toEqual(original);
    periphery.onTrace = () =>
      partialSuccess(1, "append_events conflicted: evidence_conflict");
    expect((await ask(approval, { cmd: "redeliver" })).ok).toBe(false);
    periphery.onTrace = () => Buffer.alloc(0);
    expect((await ask(approval, { cmd: "redeliver" })).ok).toBe(false);
  });

  it("refuses a forged handle before allocating anything", async () => {
    const executor = await start("executor");
    const before = await ask(executor, { cmd: "status" });
    const forged = await ask(executor, {
      cmd: "execute-unapproved",
      ...IDENTITY,
      workflow: "change-forged",
      handle: contract.sources.approval.application,
    });
    expect(forged.ok).toBe(false);
    expect(String(forged.error)).toContain("will not emit as");
    expect(await ask(executor, { cmd: "status" })).toEqual(before);
    expect(before).toMatchObject({
      sequenceEpoch: E0.toString(),
      lastEmitted: "1",
      completeThrough: "0",
    });
  });

  it("posts once per new Filter epoch, and nothing on a same-epoch re-push", async () => {
    const broker = await start("broker");
    await connected(broker);
    const posts = periphery.logs.length;
    await pushFilter(broker, 2n);
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(periphery.logs).toHaveLength(posts);
    await pushFilter(broker, 3n);
    await waitFor("epoch 3", () => periphery.logs.length === posts + 1);
    const last = periphery.logs.at(-1);
    expect(last === undefined ? "" : decl(last.signal)).toBe(
      `${E0.toString()}:1/0@3`,
    );
  });

  it("refuses an idle epoch while a held approval is undelivered (review N1)", async () => {
    const approval = await start("approval");
    await connected(approval);
    await ask(approval, { cmd: "approve", ...IDENTITY });
    await ask(approval, { cmd: "hold-next" });
    const held = await postApproval(approval, {
      ...IDENTITY,
      workflow: "change-reordered",
    });
    expect(held.body).toMatchObject({ ok: true, delivered: false });
    const posts = periphery.logs.length;
    const idle = await ask(approval, { cmd: "idle-epoch" });
    expect(idle.ok).toBe(false);
    expect(String(idle.error)).toMatch(/undelivered/);
    expect(periphery.logs).toHaveLength(posts);
    expect(await ask(approval, { cmd: "status" })).toMatchObject({
      sequenceEpoch: (E0 + 1n).toString(),
      lastEmitted: "1",
      completeThrough: "0",
    });
    const flushed = await ask(approval, { cmd: "flush" });
    expect(flushed).toMatchObject({ ok: true, posts: [200] });
    expect(decl(periphery.logs.at(-1)?.signal ?? IDLE_PLACEHOLDER)).toBe(
      `${(E0 + 1n).toString()}:1/1@2`,
    );
    expect(await ask(approval, { cmd: "idle-epoch" })).toMatchObject({
      ok: true,
      posts: [200],
      sequenceEpoch: (E0 + 2n).toString(),
    });
  });

  it("never asks for approval on an epoch it has not declared (review N2)", async () => {
    const stub = await approvalStub();
    const executor = await start("executor");
    await connected(executor, { approvalUrl: stub.url });
    await ask(executor, { cmd: "request-approval", ...IDENTITY });
    await ask(executor, { cmd: "execute", workflow: "change-valid" });
    periphery.onTrace = () =>
      partialSuccess(1, "append_events conflicted: slot_conflict");
    const failed = await ask(executor, {
      cmd: "execute-unapproved",
      ...IDENTITY,
      workflow: "change-failed",
    });
    expect(failed.ok).toBe(false);
    periphery.onTrace = () => Buffer.alloc(0);
    const posts = periphery.logs.length;
    const refused = await ask(executor, {
      cmd: "request-approval",
      ...IDENTITY,
      workflow: "change-next",
    });
    expect(refused.ok).toBe(false);
    expect(String(refused.error)).toMatch(/undelivered/);
    expect(stub.requests).toHaveLength(1);
    expect(periphery.logs).toHaveLength(posts);
  });

  it("broker grant: an admitted grant that is not delivered is a failure (review N6)", async () => {
    const broker = await start("broker");
    await connected(broker, {}, [contract.grant_kind]);
    periphery.onTrace = () =>
      partialSuccess(1, "append_events conflicted: slot_conflict");
    const grant = await ask(broker, { cmd: "grant", ...IDENTITY });
    expect(grant).toMatchObject({
      ok: false,
      admitted: true,
      delivered: false,
    });
    expect(String(grant.reason)).toContain("Sentinel rejected 1");
  });

  it("broker grant: the Filter drops it and nothing is posted", async () => {
    const broker = await start("broker");
    await connected(broker);
    const posts = periphery.logs.length;
    const grant = await ask(broker, { cmd: "grant", ...IDENTITY });
    expect(grant).toMatchObject({ ok: true, admitted: false, posts: [] });
    expect(String(grant.reason)).toContain("does not admit");
    expect(periphery.traces).toHaveLength(0);
    expect(periphery.logs).toHaveLength(posts);
  });

  it("counts a refused heartbeat and keeps answering", async () => {
    const diagnostics: string[] = [];
    const executor = await start("executor", { heartbeatMs: 40, diagnostics });
    await connected(executor, {
      approvalUrl: "http://127.0.0.1:1/v1/approvals",
    });
    periphery.onLog = () => 500;
    await waitFor(
      "a refused heartbeat",
      async () =>
        Number((await ask(executor, { cmd: "status" })).refusedPosts) >= 1,
    );
    const status = await ask(executor, { cmd: "status" });
    expect(status.ok).toBe(true);
    expect(status).toMatchObject({ sequenceEpoch: E0.toString() });
    expect(diagnostics.some((line) => line.includes("500"))).toBe(true);
    expect(
      periphery.logs.every((post) =>
        decl(post.signal).startsWith(`${E0.toString()}:1/0@`),
      ),
    ).toBe(true);
  });

  describe("timing switch (#474 T4)", () => {
    const VERDICTS = {
      items: [
        {
          id: "verdict-valid",
          revision: "2",
          outcome: "Satisfy",
          authority: "Authoritative",
          specification_id: contract.specification_id,
          binding:
            "actor=agent.remediation|target=service/payments|operation=deploy|parameters=image=payments:2|workflow=change-valid",
        },
        {
          id: "verdict-other",
          revision: "1",
          outcome: "Violate",
          authority: "Provisional",
          specification_id: contract.specification_id,
          binding: "actor=a|workflow=change-valid-other",
        },
      ],
    };
    const VALID_CLOSE = `logs ${E0.toString()}:1/1@2`;

    /** A monotonic clock that counts its reads: 1, 2, 3, ... */
    function counter(onRead?: () => void): {
      read: () => bigint;
      reads: () => number;
    } {
      let reads = 0;
      return {
        read: () => {
          onRead?.();
          reads += 1;
          return BigInt(reads);
        },
        reads: () => reads,
      };
    }

    async function approvedExecutor(options: {
      timing: boolean;
      monotonic: () => bigint;
      heartbeatMs?: number;
    }): Promise<RoleInstance> {
      const stub = await approvalStub();
      const executor = await start("executor", options);
      await connected(executor, { approvalUrl: stub.url });
      expect(
        await ask(executor, { cmd: "request-approval", ...IDENTITY }),
      ).toMatchObject({ ok: true, posts: [] });
      periphery.verdicts = VERDICTS;
      periphery.timeline.length = 0;
      return executor;
    }

    it("off: no timing key, no monotonic read and no GET", async () => {
      const clock = counter();
      const executor = await approvedExecutor({
        timing: false,
        monotonic: clock.read,
      });
      const executed = await ask(executor, {
        cmd: "execute",
        workflow: "change-valid",
      });
      expect(executed).toMatchObject({ ok: true, posts: [200] });
      expect("timing" in executed).toBe(false);
      const unapproved = await ask(executor, {
        cmd: "execute-unapproved",
        ...IDENTITY,
        workflow: "change-unapproved",
      });
      expect(unapproved).toMatchObject({ ok: true });
      expect("timing" in unapproved).toBe(false);
      expect(periphery.timeline).not.toContain("verdicts");
      expect(periphery.timeline).not.toContain("settle");
      expect(clock.reads()).toBe(0);
    });

    it("on: g_pre, the trace export, g_emit, the close and g_close, in that order, each stamp in its place", async () => {
      const clock = counter(() => periphery.timeline.push("stamp"));
      const executor = await approvedExecutor({
        timing: true,
        monotonic: clock.read,
      });
      const executed = await ask(executor, {
        cmd: "execute",
        workflow: "change-valid",
      });
      expect(executed).toMatchObject({ ok: true, posts: [200] });
      // Every GET sits outside both timed intervals: t_emit after g_pre,
      // t_emit_ack before g_emit, and the close's stamps around its post.
      // Each Verdict read settles on the evaluation queue first (#454).
      expect(periphery.timeline).toEqual([
        "settle",
        "verdicts",
        "stamp",
        "traces",
        "stamp",
        "settle",
        "verdicts",
        "stamp",
        VALID_CLOSE,
        "stamp",
        "settle",
        "verdicts",
      ]);
      const snapshot = {
        ok: true,
        listed: 2,
        items: [
          {
            id: "verdict-valid",
            revision: "2",
            outcome: "Satisfy",
            authority: "Authoritative",
          },
        ],
      };
      expect(executed.timing).toEqual({
        export_delivered: true,
        close_status: 200,
        t_emit: "1",
        t_emit_ack: "2",
        t_close: "3",
        t_close_ack: "4",
        g_pre: snapshot,
        g_emit: snapshot,
        g_close: snapshot,
        close_preceded: 0,
      });
      periphery.timeline.length = 0;
      const unapproved = await ask(executor, {
        cmd: "execute-unapproved",
        ...IDENTITY,
        workflow: "change-unapproved",
      });
      expect(unapproved).toMatchObject({ ok: true });
      expect(
        periphery.timeline.filter((entry) => entry === "verdicts"),
      ).toHaveLength(3);
      expect(unapproved.timing).toMatchObject({
        t_emit: "5",
        t_emit_ack: "6",
        t_close: "7",
        t_close_ack: "8",
        g_close: { ok: true, listed: 2, items: [] },
      });
    });

    it("on: posts queued ahead of the close never take its stamps, and the close's stamps exclude the queue wait", async () => {
      const clock = counter(() => periphery.timeline.push("stamp"));
      const executor = await approvedExecutor({
        timing: true,
        monotonic: clock.read,
        heartbeatMs: 40,
      });
      let release: (status: number) => void = () => undefined;
      let hung = false;
      periphery.onLog = () => {
        if (hung) return 200;
        hung = true;
        return new Promise<number>((resolve) => {
          release = resolve;
        });
      };
      await waitFor("a hung heartbeat", () => hung);
      // A new Filter epoch while the heartbeat hangs: its acknowledgement is
      // a non-null post queued ahead of the close.
      await pushFilter(executor, 3n);
      const pending = ask(executor, {
        cmd: "execute",
        workflow: "change-valid",
      });
      await waitFor(
        "g_emit behind the hung heartbeat",
        () =>
          periphery.timeline.filter((entry) => entry === "verdicts").length >=
          2,
      );
      await new Promise((resolve) => setTimeout(resolve, 50));
      periphery.timeline.push("release");
      release(200);
      const executed = await pending;
      expect(executed).toMatchObject({ ok: true, posts: [200] });
      const timeline = periphery.timeline;
      const released = timeline.indexOf("release");
      const stamps = timeline.flatMap((entry, index) =>
        entry === "stamp" ? [index] : [],
      );
      expect(stamps).toHaveLength(4);
      const [emit, emitAck, close, closeAck] = stamps;
      // The export's stamps came before the release; the close's after it.
      expect(emitAck ?? Infinity).toBeLessThan(released);
      expect(emit ?? Infinity).toBeLessThan(emitAck ?? 0);
      const posts = timeline.flatMap((entry, index) =>
        index > released && entry.startsWith("logs ") ? [index] : [],
      );
      expect(posts.length).toBeGreaterThanOrEqual(2);
      const [acknowledgement, closePost] = posts;
      // The Filter acknowledgement went first, outside the close's stamps;
      // the close's stamps bracket exactly the second post.
      expect(close ?? 0).toBeGreaterThan(acknowledgement ?? Infinity);
      expect(timeline.slice((close ?? 0) + 1, closeAck)).toEqual([
        timeline[closePost ?? 0],
      ]);
      expect(timeline[closePost ?? 0]).toBe(`logs ${E0.toString()}:1/1@3`);
      // The hung heartbeat was posted before any stamp.
      const heartbeat = timeline.findIndex((entry) =>
        entry.startsWith(`logs ${E0.toString()}:1/0@2`),
      );
      expect(heartbeat).toBeGreaterThanOrEqual(0);
      expect(heartbeat).toBeLessThan(emit ?? 0);
      // The acknowledgement declared the delivered slot before the close:
      // the run is discarded as close-preceded.
      expect(executed.timing).toMatchObject({
        t_close: "3",
        t_close_ack: "4",
        close_status: 200,
        close_preceded: 1,
      });
    });

    it("on: each Verdict read waits until the evaluations requested before it have completed (#454)", async () => {
      const executor = await approvedExecutor({
        timing: true,
        monotonic: counter().read,
      });
      // The second queue read of each settle still shows the earlier
      // request outstanding; the third shows it completed.
      let reads = 0;
      periphery.onQueue = () => {
        reads += 1;
        const round = reads % 3;
        return { requested: 4, completed: round === 0 ? 4 : 3 };
      };
      const executed = await ask(executor, {
        cmd: "execute",
        workflow: "change-valid",
      });
      expect(executed).toMatchObject({ ok: true, posts: [200] });
      const readOrder = periphery.timeline
        .filter((entry) => entry === "settle" || entry === "verdicts")
        .join(" ");
      expect(readOrder).toBe(
        Array.from({ length: 3 }, () => "settle settle settle verdicts").join(
          " ",
        ),
      );
    });

    it("a Filter acknowledgement sent during g_emit does not count as preceding the close", async () => {
      const executor = await approvedExecutor({
        timing: true,
        monotonic: counter().read,
      });
      let reads = 0;
      periphery.onVerdicts = async () => {
        reads += 1;
        // The second read is g_emit: delivery is not recorded yet, so the
        // acknowledgement is built with the old declaration.
        if (reads !== 2) return;
        await pushFilter(executor, 3n);
        await waitFor("the Filter acknowledgement", () =>
          periphery.timeline.some((entry) => entry.endsWith("@3")),
        );
      };
      const executed = await ask(executor, {
        cmd: "execute",
        workflow: "change-valid",
      });
      expect(executed).toMatchObject({ ok: true, posts: [200] });
      expect(reads).toBe(3);
      expect(executed.timing).toMatchObject({ close_preceded: 0 });
    });
  });

  it("close() is bounded with a stalled request and a hung /v1/logs", async () => {
    const approval = await start("approval", { heartbeatMs: 40 });
    await connected(approval);
    await ask(approval, { cmd: "stall-next" });
    const posts = periphery.logs.length;
    periphery.onLog = () => new Promise<number>(() => undefined);
    void postApproval(approval).catch(() => undefined);
    await waitFor("a hung post", () => periphery.logs.length > posts);
    const started = Date.now();
    await approval.close();
    expect(Date.now() - started).toBeLessThan(600);
  });
});
