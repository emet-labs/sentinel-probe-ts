import { ChildProcess } from "node:child_process";
import { createServer as createHttpServer } from "node:http";
import { createServer } from "node:net";
import { PassThrough } from "node:stream";
import { describe, expect, it } from "vitest";
import {
  isGeneratedFile,
  rewriteProtobufSpecifiers,
} from "../../demo/generated-resolver";
import {
  ADR_0019_DISCLAIMER,
  causalEdgeMismatches,
  createEnterGate,
  createShutdown,
  heartbeatMismatches,
  occurrenceMismatches,
  signalExitCode,
  sourceMismatches,
  stopApprovalMismatches,
  unannouncedDeathMismatches,
  applyUnannouncedDefaults,
  UNANNOUNCED_DEFAULTS,
} from "../../demo/production-change-demo";
import {
  DriverError,
  REPO_ROOT,
  askOk,
  barrierReason,
  watermarkToken,
  assertDriverPost,
  assertPortFree,
  bootstrap,
  loadContract,
  peripheryEnv,
  postRaw,
  postsOf,
  requireBootstrap,
  runRevokedBeat,
  resolvePeripheryBin,
  reviewBody,
  roleArgs,
  roleEnv,
  SILENT_SOURCE_DETAIL,
  silentSourceNamed,
  runStopApprovalBeat,
  runValidBeat,
  runWrongTargetBeat,
  splitListen,
  type BootstrapSession,
  type RoleProc,
  type SourceLiveness,
  type TimingHook,
} from "../../demo/production-change-driver";
import type { BeatObservation } from "../../demo/verdict-timing";
import { parseCommand, type Role } from "../../demo/role-commands";

const ROOT = "/repo";

describe("resolvePeripheryBin", () => {
  it("prefers SENTINEL_PERIPHERY_BIN, absolute or relative to the repository", () => {
    expect(
      resolvePeripheryBin(
        { SENTINEL_PERIPHERY_BIN: "/opt/bin/sentinel-periphery" },
        ROOT,
      ),
    ).toBe("/opt/bin/sentinel-periphery");
    expect(
      resolvePeripheryBin(
        {
          SENTINEL_PERIPHERY_BIN: "out/sentinel-periphery",
          CARGO_TARGET_DIR: "/shared",
        },
        ROOT,
      ),
    ).toBe("/repo/out/sentinel-periphery");
  });

  it("honours an absolute or relative CARGO_TARGET_DIR", () => {
    expect(
      resolvePeripheryBin({ CARGO_TARGET_DIR: "/shared/target" }, ROOT),
    ).toBe("/shared/target/debug/sentinel-periphery");
    expect(resolvePeripheryBin({ CARGO_TARGET_DIR: "../tgt" }, ROOT)).toBe(
      "/tgt/debug/sentinel-periphery",
    );
  });

  it("falls back to <repo>/target", () => {
    expect(resolvePeripheryBin({}, ROOT)).toBe(
      "/repo/target/debug/sentinel-periphery",
    );
    expect(resolvePeripheryBin({ CARGO_TARGET_DIR: "" }, ROOT)).toBe(
      "/repo/target/debug/sentinel-periphery",
    );
  });
});

describe("peripheryEnv", () => {
  const cfg = {
    store: "postgres" as const,
    dashboardDir: "/repo/dashboard/dist",
  };

  it("removes an inherited SENTINEL_OBSERVATION_NANOS on the wall clock", () => {
    const env = peripheryEnv(
      { SENTINEL_OBSERVATION_NANOS: "1", PGHOST: "/tmp/pg" },
      { ...cfg, clock: { kind: "wall", now: () => 0n } },
      "http://127.0.0.1:1/v1/logs",
      "127.0.0.1:8080",
    );
    expect("SENTINEL_OBSERVATION_NANOS" in env).toBe(false);
    expect(env.PGHOST).toBe("/tmp/pg");
    expect(env.SENTINEL_LISTEN).toBe("127.0.0.1:8080");
    expect(env.SENTINEL_STORE).toBe("postgres");
    expect(env.SENTINEL_PROBE_LOG_URL).toBe("http://127.0.0.1:1/v1/logs");
    expect(env.SENTINEL_DASHBOARD_DIR).toBe("/repo/dashboard/dist");
  });

  it("pins Observation Time on the pinned clock", () => {
    const env = peripheryEnv(
      {},
      {
        ...cfg,
        clock: {
          kind: "pinned",
          observationNanos: 1_700_000_001_000_000_000n,
          reviewNanos: 1_700_000_000_000_000_000n,
          producerNanos: 1_700_000_000_000_000_000n,
        },
      },
      "http://127.0.0.1:1/v1/logs",
      "127.0.0.1:9",
    );
    expect(env.SENTINEL_OBSERVATION_NANOS).toBe("1700000001000000000");
  });

  it("points periphery at cfg.pgDatabase, and leaves PGDATABASE alone otherwise (#555 review N7)", () => {
    const wall = { ...cfg, clock: { kind: "wall" as const } };
    const base = { PGDATABASE: "postgres", PGHOST: "/tmp/pg" };
    expect(
      peripheryEnv(base, { ...wall, pgDatabase: "sentinel_timing" }, "u", "l")
        .PGDATABASE,
    ).toBe("sentinel_timing");
    expect(peripheryEnv(base, wall, "u", "l").PGDATABASE).toBe("postgres");
    expect(base.PGDATABASE).toBe("postgres");
  });

  it("passes cfg.liveness to periphery, and leaves inherited floors alone otherwise (#455)", () => {
    const wall = { ...cfg, clock: { kind: "wall" as const } };
    const base = { SENTINEL_LIVENESS_ACTIVE_MAX_SILENCE_MS: "60000" };
    const env = peripheryEnv(
      base,
      { ...wall, liveness: { activeMs: 4_000, tickMs: 250 } },
      "u",
      "l",
    );
    expect(env.SENTINEL_LIVENESS_ACTIVE_MAX_SILENCE_MS).toBe("4000");
    expect(env.SENTINEL_LIVENESS_TICK_MS).toBe("250");
    expect("SENTINEL_LIVENESS_IDLE_MAX_SILENCE_MS" in env).toBe(false);
    expect(
      peripheryEnv(base, wall, "u", "l")
        .SENTINEL_LIVENESS_ACTIVE_MAX_SILENCE_MS,
    ).toBe("60000");
  });
});

describe("silentSourceNamed (#455)", () => {
  const approval = {
    application: "production-approval",
    source: "production-change-demo",
  };
  const segment =
    "production-approval/production-change-demo sequence_epoch=1731000000000 last_emitted=2 complete_through=2 activity=active max_silence_ms=20000";

  it("reads the approval source's segment past other sources and a folded barrier sentence", () => {
    expect(
      silentSourceNamed(
        `${SILENT_SOURCE_DETAIL}: app/other sequence_epoch=1 last_emitted=1 complete_through=1 activity=idle max_silence_ms=900000, ${segment}; activation barrier is not cleared for: x`,
        approval,
      ),
    ).toEqual({
      sequenceEpoch: "1731000000000",
      lastEmitted: "2",
      completeThrough: "2",
      activity: "active",
      maxSilenceMs: 20000,
    });
  });

  it("reads an undecidable source, and nothing from another sentence", () => {
    expect(
      silentSourceNamed(
        `${SILENT_SOURCE_DETAIL}: production-approval/production-change-demo sequence_epoch=1 last_emitted=none complete_through=none activity=active liveness=undecidable`,
        approval,
      )?.maxSilenceMs,
    ).toBeUndefined();
    expect(
      silentSourceNamed(
        `G1 a required source supplied no Event; ${segment}`,
        approval,
      ),
    ).toBeUndefined();
  });
});

describe("role processes", () => {
  it("preload the generated-tree resolver and never auto-install", () => {
    const args = roleArgs("approval");
    expect(args[0]).toBe("--no-install");
    expect(args[1]).toBe("--preload");
    expect(args[2]).toMatch(/demo\/generated-resolver\.ts$/);
    expect(args[3]).toMatch(/demo\/production-change-app\.ts$/);
    expect(args[4]).toBe("approval");
  });

  it("rewrites only @bufbuild/protobuf specifiers, bare and subpath", () => {
    const source = [
      'import { fileDesc } from "@bufbuild/protobuf/codegenv2";',
      "import type { Message } from '@bufbuild/protobuf';",
      'import { other } from "@bufbuild/protobuf-extra";',
      'import { local } from "./common_pb";',
    ].join("\n");
    const rewritten = rewriteProtobufSpecifiers(
      source,
      (specifier) => `/sdk/node_modules/${specifier}/index.js`,
    );
    expect(rewritten).toContain(
      '"/sdk/node_modules/@bufbuild/protobuf/codegenv2/index.js"',
    );
    expect(rewritten).toContain(
      "'/sdk/node_modules/@bufbuild/protobuf/index.js'",
    );
    expect(rewritten).toContain('"@bufbuild/protobuf-extra"');
    expect(rewritten).toContain('"./common_pb"');
    expect(
      isGeneratedFile("/repo/.generated/typescript/sentinel/a_pb.ts"),
    ).toBe(true);
    expect(isGeneratedFile("/repo/sdk/typescript/src/generated/index.ts")).toBe(
      false,
    );
  });
});

describe("reviewBody", () => {
  it("splices the exact BigInt digits on the sentinel clock", () => {
    const body = reviewBody(1_731_500_000_123_456_789n);
    expect(body).toContain('"nanoseconds":1731500000123456789}');
    expect(body).toContain('"sentinel_clock_id":"sentinel"');
    expect(reviewBody(1_700_000_000_000_000_000n)).toBe(
      '{"decision":"promote","note":"Promote the production-change CAT-1 in Shadow","observed_at":{"sentinel_clock_id":"sentinel","nanoseconds":1700000000000000000}}',
    );
  });
});

describe("presenter", () => {
  it("states the ADR-0019 addendum distinction", () => {
    expect(ADR_0019_DISCLAIMER).toContain("none of");
    expect(ADR_0019_DISCLAIMER).toContain("first trustworthy Verdict");
    expect(ADR_0019_DISCLAIMER).toContain(
      "docs/adr/0019-design-partner-led-tracer-bullet.md#addendum-2026-09-17-from-256",
    );
  });

  it("discards lines typed before a prompt and reads in cooked mode", async () => {
    const input = new PassThrough();
    const gate = createEnterGate(input);
    expect(gate.terminal).toBe(false);
    input.write("early\nearlier\n");
    await new Promise((resolve) => setImmediate(resolve));
    let passed = false;
    const waiting = gate.wait().then(() => {
      passed = true;
    });
    await new Promise((resolve) => setImmediate(resolve));
    expect(passed).toBe(false);
    input.write("\n");
    await waiting;
    expect(passed).toBe(true);
    gate.close();
  });

  it("rejects a pending prompt when input closes", async () => {
    const input = new PassThrough();
    const gate = createEnterGate(input);
    const waiting = gate.wait();
    input.end();
    await expect(waiting).rejects.toThrow(/--unattended/);
  });
});

describe("listen address", () => {
  it("refuses a port something already listens on", async () => {
    const server = createServer();
    await new Promise<void>((resolve) => {
      server.listen(0, "127.0.0.1", () => resolve());
    });
    const address = server.address();
    if (address === null || typeof address === "string") {
      throw new Error("no port");
    }
    await expect(assertPortFree("127.0.0.1", address.port)).rejects.toThrow(
      /already in use/,
    );
    await new Promise<void>((resolve) => {
      server.close(() => resolve());
    });
    await expect(
      assertPortFree("127.0.0.1", address.port),
    ).resolves.toBeUndefined();
  });

  it("splits host:port and rejects anything else", () => {
    expect(splitListen("127.0.0.1:8080")).toEqual({
      host: "127.0.0.1",
      port: 8080,
    });
    expect(() => splitListen("8080")).toThrow(/host:port/);
    expect(() => splitListen("127.0.0.1:0")).toThrow(/host:port/);
  });
});

describe("listen address (IPv6)", () => {
  it("splits a bracketed IPv6 host", () => {
    expect(splitListen("[::1]:8080")).toEqual({ host: "::1", port: 8080 });
    expect(() => splitListen("[::1]")).toThrow(/host:port/);
  });
});

// ---------------------------------------------------------------------------
// The driver is a presenter (#472). Fake roles parse every driver command
// with the real per-command allowlist (AC1, driver side); a fake periphery
// records every driver POST. In every post-barrier beat the executor opens
// its epoch before the approval posts anything; the roles enforce it, and
// the beat order below is what the driver asks for.
// ---------------------------------------------------------------------------

const contract = loadContract(REPO_ROOT);
const DISTINCTIVE_URL = "http://127.0.0.1:1/v1/approvals?x=Ab%2F";

interface FakeTrace {
  id: string;
  kind: string;
  application: string;
  predecessors: string[];
}

interface FakePeriphery {
  base: string;
  posts: string[];
  /** Every request as `METHOD url`, and every role command, in order (#474 T4). */
  events: string[];
  traces: FakeTrace[];
  reviewed: boolean;
  close(): Promise<void>;
}

/**
 * The PrefixUncertainty the Core writes for the canned `/v1/sources` rows, as
 * if each had declared and delivered nothing (#553): G1, the declared
 * Watermarks, then the barrier's reason, which is another epoch.
 */
function undeliveredUncertainty(sources: unknown[]): unknown[] {
  const named: string[] = [];
  for (const row of sources) {
    const source: unknown = Reflect.get(Object(row), "source");
    const completeness: unknown = Reflect.get(Object(row), "completeness");
    if (
      typeof source !== "object" ||
      source === null ||
      typeof completeness !== "object" ||
      completeness === null
    )
      continue;
    const text = (value: unknown) =>
      value === null || value === undefined ? "none" : String(value);
    named.push(
      `${text(Reflect.get(source, "monitored_application_id"))}/${text(Reflect.get(source, "source_id"))} sequence_epoch=${text(Reflect.get(completeness, "sequence_epoch"))} last_emitted=${text(Reflect.get(completeness, "last_emitted"))} complete_through=${text(Reflect.get(completeness, "complete_through"))}`,
    );
  }
  if (named.length === 0) return [];
  const barrier = named
    .map(
      (segment) =>
        `${segment.split(" ")[0] ?? ""} (completeness signal reports another sequence epoch)`,
    )
    .join(", ");
  return [
    {
      reason: "PrefixUncertainty",
      detail: `G1 a required source supplied no Event; declared but undelivered (completeness signal received, no Event): ${named.join(", ")}; activation barrier is not cleared for: ${barrier}`,
    },
  ];
}

/** Canned periphery: bootstrap routes, one Verdict per workflow, sources and traces. */
async function fakePeriphery(
  outcomes: Record<string, string>,
  sources: unknown[] = [],
  revocationOutcomes: Record<string, string> = {},
): Promise<FakePeriphery> {
  const rows = [
    ...Object.entries(outcomes).map(([workflow, outcome]) => ({
      id: `id-${workflow}`,
      outcome,
      authority: "Provisional",
      revision: "1",
      specification_id: contract.specification_id,
      binding: `actor=a|workflow=${workflow}`,
    })),
    ...Object.entries(revocationOutcomes).map(([workflow, outcome]) => ({
      id: `revocation-id-${workflow}`,
      outcome,
      authority: "Provisional",
      revision: "1",
      specification_id: contract.revocation.specification_id,
      binding: `actor=a|workflow=${workflow}`,
    })),
  ];
  const fake: FakePeriphery = {
    base: "",
    posts: [],
    events: [],
    traces: [],
    reviewed: false,
    close: () => Promise.resolve(),
  };
  let active = false;
  const spec = (specification_id: string) => ({
    specification_id,
    readiness: active ? "active" : "warming",
    evaluation_mode: "shadow",
    may_notify: false,
  });
  const server = createHttpServer((request, response) => {
    const url = request.url ?? "";
    fake.events.push(`${String(request.method)} ${url}`);
    let status = 200;
    let body: unknown = {};
    if (request.method === "POST") {
      fake.posts.push(url);
      if (url.endsWith("/review")) fake.reviewed = true;
      if (url === "/v1/filters/advance-readiness") active = true;
      if (url === "/v1/decide") status = 404;
    } else if (url === "/healthz") {
      body = {};
    } else if (url === "/v1/filters/current") {
      body = fake.reviewed
        ? {
            filter: {
              epoch: 5,
              specifications: [
                spec(contract.specification_id),
                spec(contract.revocation.specification_id),
              ],
            },
          }
        : { filter: null };
    } else if (url.startsWith("/v1/candidates/")) {
      body = { promotion_blockers: [] };
    } else if (url === "/v1/evaluations/queue") {
      body = {
        requested: 0,
        completed: 0,
        idle: true,
        passes: 0,
        coalesced: 0,
        failed_passes: 0,
        pushes: { sent: 0, failed: 0, unchanged: 0, owed: 0 },
      };
    } else if (url === "/v1/verdicts") {
      body = { items: fake.reviewed ? rows : [] };
    } else if (url.startsWith("/v1/verdicts/")) {
      body = {
        status: "found",
        assurance: {
          inconclusive_reason: "PrefixUncertainty",
          open_evidence: "no-closure-claim",
          settlement_basis: null,
          watermarks: [],
          uncertainty: undeliveredUncertainty(sources),
        },
      };
    } else if (url === "/v1/sources") {
      body = { items: sources };
    } else if (url.startsWith("/v1/traces")) {
      body = {
        items: [
          {
            events: fake.traces.map((event) => ({
              id: event.id,
              kind: event.kind,
              source: {
                monitored_application_id: event.application,
                source_id: contract.sources.approval.source,
              },
              causal_predecessors: event.predecessors,
              occurrence: { nanoseconds: 1 },
            })),
          },
        ],
      };
    }
    request.resume();
    response.writeHead(status, { "content-type": "application/json" });
    response.end(JSON.stringify(body));
  });
  await new Promise<void>((resolve) => {
    server.listen(0, "127.0.0.1", () => resolve());
  });
  const address = server.address();
  if (address === null || typeof address === "string") {
    throw new Error("no port");
  }
  fake.base = `http://127.0.0.1:${String(address.port)}`;
  fake.close = () =>
    new Promise<void>((resolve) => {
      server.close(() => resolve());
    });
  return fake;
}

interface FakeState {
  log: string[];
  periphery: FakePeriphery;
  epoch: Record<Role, bigint>;
  connectedApprovalUrl?: string;
  lastDelivered?: string;
  /** The approval role reports a different lastDelivered than it returned. */
  lieAboutApproval: boolean;
  stallNext: boolean;
  stalledPosted: number;
  stalled?: { sequenceEpoch: string; posted: number };
  /** Resolves the executor's pending request once the approval is dead. */
  releaseRequest?: (reply: Record<string, unknown>) => void;
  /** The executor exits while its request is pending. */
  executorExitsDuringRequest: boolean;
  /** A role allocates during bootstrap. */
  moveEpochOnFilter?: Role;
  failedReservation: boolean;
  /** The executor's execute replies carry a canned `timing` object. */
  replyTiming: boolean;
  /** Whether each role has spent its barrier epoch's reserved slot. */
  spent: Record<"approval" | "executor", boolean>;
  /** The revocation the approval role delivered (#469). */
  revoked?: string;
  /** The predecessor `confirm-approval` replaced the approval with. */
  confirmed?: string;
}

/** The epoch a role's next action uses: E0 first, then a new one each time. */
function nextEpoch(state: FakeState, role: "approval" | "executor"): boolean {
  if (!state.spent[role]) {
    state.spent[role] = true;
    return false;
  }
  state.epoch[role] += 1n;
  return true;
}

/** A role that parses every command with the real allowlist and records it. */
function fakeRole(role: Role, state: FakeState): RoleProc {
  const reply = (fields: Record<string, unknown>) =>
    Promise.resolve({ ok: true, ...fields });
  return {
    role,
    pid: role === "approval" ? 101 : role === "broker" ? 102 : 103,
    probeLogUrl: "http://127.0.0.1:1/v1/logs",
    ...(role === "approval" ? { approvalUrl: DISTINCTIVE_URL } : {}),
    proc: new ChildProcess(),
    exited: Promise.resolve(),
    ask: (command) => {
      const parsed = parseCommand(role, JSON.stringify(command));
      state.log.push(`${role} ${parsed.cmd}`);
      state.periphery.events.push(`${role} ${parsed.cmd}`);
      const epoch = state.epoch[role];
      switch (parsed.cmd) {
        case "connect":
          if (role === "executor") {
            state.connectedApprovalUrl = parsed.approvalUrl;
          }
          return reply({ cmd: "connect", posts: [200] });
        case "status": {
          const acknowledged = state.periphery.reviewed ? "5" : "0";
          if (
            state.periphery.reviewed &&
            state.moveEpochOnFilter === role &&
            epoch < 1_000_001n
          ) {
            state.epoch[role] = 1_000_001n;
          }
          return reply({
            cmd: "status",
            sequenceEpoch: state.epoch[role].toString(),
            lastEmitted: "1",
            completeThrough: "0",
            acknowledgedFilterEpoch: acknowledged,
            lastPost: { status: 200, filterEpoch: acknowledged },
            refusedPosts: 0,
            ...(role === "approval" && state.lastDelivered !== undefined
              ? {
                  lastDelivered: {
                    eventId: state.lieAboutApproval
                      ? "approval-somebody-else"
                      : state.lastDelivered,
                    sequenceEpoch: epoch.toString(),
                    sequenceNumber: "1",
                  },
                }
              : {}),
            ...(role === "approval" && state.stalled !== undefined
              ? {
                  stalled: {
                    sequenceEpoch: state.stalled.sequenceEpoch,
                    lastEmitted: "1",
                    completeThrough: "0",
                    posted: state.stalled.posted,
                  },
                }
              : {}),
            ...(role === "executor"
              ? {
                  reservations: {
                    "change-approval-silent": {
                      approval: state.failedReservation ? "failed" : "pending",
                    },
                  },
                }
              : {}),
          });
        }
        case "execute-unapproved":
          if (parsed.handle !== undefined) {
            return reply({
              ok: false,
              cmd: parsed.cmd,
              error: `executor will not emit as ${parsed.handle}`,
            });
          }
          return reply({
            cmd: parsed.cmd,
            posts: [200],
            eventId: `executor-${epoch.toString()}-1`,
            identity: parsed.identity.workflow,
            ...(state.replyTiming
              ? { timing: cannedTiming(parsed.identity.workflow) }
              : {}),
          });
        case "stall-next":
          state.stallNext = true;
          return reply({ cmd: parsed.cmd });
        case "request-approval": {
          const opened = nextEpoch(state, "executor") ? [200] : [];
          if (state.stallNext) {
            state.stallNext = false;
            nextEpoch(state, "approval");
            state.stalled = {
              sequenceEpoch: state.epoch.approval.toString(),
              posted: state.stalledPosted,
            };
            if (state.executorExitsDuringRequest) {
              return Promise.reject(new DriverError("executor exited 1"));
            }
            return new Promise((resolve) => {
              state.releaseRequest = resolve;
            }).then(() => ({
              ok: false,
              cmd: parsed.cmd,
              posts: opened,
              error: "the approval request failed: socket hang up",
            }));
          }
          nextEpoch(state, "approval");
          const eventId = `approval-${state.epoch.approval.toString()}-1`;
          state.lastDelivered = eventId;
          state.periphery.traces.push({
            id: eventId,
            kind: contract.approval_kind,
            application: contract.sources.approval.application,
            predecessors: [],
          });
          return reply({
            cmd: parsed.cmd,
            posts: opened,
            approval: {
              eventId,
              posts: [200],
              identity: `identity-${parsed.identity.workflow}`,
            },
          });
        }
        case "revoke": {
          const eventId = `approval-${state.epoch.approval.toString()}-2`;
          state.revoked = eventId;
          state.periphery.traces.push({
            id: eventId,
            kind: contract.revocation_kind,
            application: contract.sources.approval.application,
            predecessors:
              state.lastDelivered === undefined ? [] : [state.lastDelivered],
          });
          return reply({ cmd: parsed.cmd, posts: [200], eventId });
        }
        case "confirm-approval":
          state.confirmed = state.revoked ?? state.lastDelivered;
          return reply({
            cmd: parsed.cmd,
            posts: [],
            eventId: state.confirmed,
            previous: state.lastDelivered,
            state: state.revoked === undefined ? "granted" : "revoked",
          });
        case "execute": {
          const eventId = `executor-${state.epoch.executor.toString()}-1`;
          const predecessor = state.confirmed ?? state.lastDelivered;
          state.confirmed = undefined;
          state.periphery.traces.push({
            id: eventId,
            kind: contract.effect_kind,
            application: contract.sources.executor.application,
            predecessors: predecessor === undefined ? [] : [predecessor],
          });
          return reply({
            cmd: parsed.cmd,
            posts: [200],
            eventId,
            identity: `identity-${parsed.workflow}`,
            ...(state.replyTiming
              ? { timing: cannedTiming(parsed.workflow) }
              : {}),
          });
        }
        default:
          return reply({ cmd: parsed.cmd });
      }
    },
  };
}

function fakeSession(
  periphery: FakePeriphery,
  overrides: Partial<FakeState> = {},
): { session: BootstrapSession; state: FakeState } {
  const state: FakeState = {
    log: [],
    periphery,
    epoch: { approval: 1_000_000n, broker: 1_000_000n, executor: 1_000_000n },
    lieAboutApproval: false,
    stallNext: false,
    stalledPosted: 200,
    executorExitsDuringRequest: false,
    failedReservation: true,
    replyTiming: false,
    spent: { approval: false, executor: false },
    ...overrides,
  };
  const session: BootstrapSession = {
    base: periphery.base,
    cfg: {
      repoRoot: REPO_ROOT,
      verdictWait: { attempts: 2, intervalMs: 1 },
      clock: { kind: "wall", now: () => 1n },
    },
    roles: {
      approval: fakeRole("approval", state),
      broker: fakeRole("broker", state),
      executor: fakeRole("executor", state),
    },
  };
  return { session, state };
}

const APPROVAL_SOURCE_ROW = (epoch: string) => ({
  status: "recorded",
  source: {
    monitored_application_id: contract.sources.approval.application,
    source_id: contract.sources.approval.source,
  },
  completeness: {
    sequence_epoch: epoch,
    last_emitted: "1",
    complete_through: "0",
  },
});

const stopHooks = (state: FakeState) => ({
  approvalDeclared: (pid: number, declared: { sequenceEpoch: string }) => {
    state.log.push(`hook declared ${String(pid)} ${declared.sequenceEpoch}`);
  },
  approvalExited: async () => {
    await new Promise((resolve) => setImmediate(resolve));
    state.log.push("hook exited");
    state.releaseRequest?.({});
  },
});

const ALL = {
  "change-valid": "Satisfy",
  "change-wrong-target": "Violate",
  "change-approval-silent": "Inconclusive",
};

describe("driver as presenter", () => {
  it("bootstrap forwards the approval URL byte for byte and asserts every role is still on E0", async () => {
    const periphery = await fakePeriphery(ALL);
    const { session, state } = fakeSession(periphery);
    try {
      const report = await bootstrap(session, "contract text");
      expect(state.connectedApprovalUrl).toBe(DISTINCTIVE_URL);
      expect(report.preFilterCloses).toEqual([[200], [200], [200]]);
      expect(report.barrierCloses).toEqual([[200], [200], [200]]);
      expect(report.barrierEpochs).toEqual({
        approval: "1000000",
        broker: "1000000",
        executor: "1000000",
      });
      expect(report.forged.ok).toBe(false);
      requireBootstrap(report, contract);
    } finally {
      await periphery.close();
    }
  });

  it("bootstrap fails when a role's epoch moved before advance-readiness", async () => {
    const periphery = await fakePeriphery(ALL);
    const { session } = fakeSession(periphery, {
      moveEpochOnFilter: "broker",
    });
    try {
      await expect(bootstrap(session, "contract text")).rejects.toThrow(
        /broker role left its barrier epoch/,
      );
      expect(periphery.posts).not.toContain("/v1/filters/advance-readiness");
    } finally {
      await periphery.close();
    }
  });

  it("POSTs only to the four driver paths over bootstrap and all three beats", async () => {
    const periphery = await fakePeriphery(ALL, [
      APPROVAL_SOURCE_ROW("1000002"),
    ]);
    const { session, state } = fakeSession(periphery);
    try {
      await bootstrap(session, "contract text");
      await runValidBeat(session);
      await runWrongTargetBeat(session);
      await runStopApprovalBeat(session, stopHooks(state));
      expect(new Set(periphery.posts)).toEqual(
        new Set([
          "/v1/candidates",
          `/v1/candidates/${contract.specification_id}/v1/review`,
          `/v1/candidates/${contract.revocation.specification_id}/v1/review`,
          "/v1/filters/advance-readiness",
          "/v1/decide",
        ]),
      );
    } finally {
      await periphery.close();
    }
    expect(() => {
      assertDriverPost("http://127.0.0.1:9/v1/logs");
    }).toThrow(DriverError);
    expect(() => {
      assertDriverPost("http://127.0.0.1:9/v1/traces");
    }).toThrow(DriverError);
    await expect(postRaw("http://127.0.0.1:9/v1/logs", "{}")).rejects.toThrow(
      /does not POST/,
    );
  });

  it("revoked: the effect names the revocation, which names the approval; CAT-2 Violate, CAT-1 Satisfy (#469)", async () => {
    const periphery = await fakePeriphery({ "change-revoked": "Satisfy" }, [], {
      "change-revoked": "Violate",
    });
    const { session, state } = fakeSession(periphery, {
      spent: { approval: true, executor: true },
    });
    periphery.reviewed = true;
    try {
      const beat = await runRevokedBeat(session);
      expect(state.log).toEqual([
        "approval revocable-next",
        "executor request-approval",
        "approval status",
        "approval revoke",
        "executor confirm-approval",
        "executor execute",
      ]);
      expect(beat.verdict).toMatchObject({
        outcome: "Violate",
        specification_id: contract.revocation.specification_id,
      });
      expect(beat.approvalVerdict).toMatchObject({
        outcome: "Satisfy",
        specification_id: contract.specification_id,
      });
      expect(beat.confirmed).toMatchObject({ state: "revoked" });
      expect(beat.predecessors).toEqual([beat.revocationEventId]);
      expect(beat.predecessorEvent?.kind).toBe(contract.revocation_kind);
      expect(beat.revocationPredecessors).toEqual([beat.approvalEventId]);
      expect(beat.opened).toEqual([[200]]);
      expect(beat.closes).toEqual([[200], [200], [200]]);
    } finally {
      await periphery.close();
    }
  });

  it("revoked: refuses to run on when the executor was not told of the revocation (#469)", async () => {
    const periphery = await fakePeriphery({}, [], {});
    const { session, state } = fakeSession(periphery, {
      spent: { approval: true, executor: true },
    });
    periphery.reviewed = true;
    const ask = session.roles.approval.ask;
    session.roles.approval.ask = (command) =>
      command.cmd === "revoke"
        ? Promise.resolve({
            ok: true,
            cmd: "revoke",
            posts: [200],
            eventId: "approval-x-2",
          })
        : ask(command);
    try {
      await expect(runRevokedBeat(session)).rejects.toThrow(
        /not told its approval was revoked/,
      );
      expect(state.log).not.toContain("executor execute");
    } finally {
      await periphery.close();
    }
  });

  it("valid: names the id the approval returned, and reads the predecessor by exact id", async () => {
    const periphery = await fakePeriphery(ALL);
    const { session, state } = fakeSession(periphery);
    periphery.reviewed = true;
    try {
      const beat = await runValidBeat(session);
      expect(state.log).toEqual([
        "executor request-approval",
        "approval status",
        "executor execute",
      ]);
      expect(beat.approvalEventId).toBe("approval-1000000-1");
      expect(beat.approvalLastDelivered).toBe("approval-1000000-1");
      expect(beat.effectEventId).toBe("executor-1000000-1");
      expect(beat.predecessors).toEqual(["approval-1000000-1"]);
      expect(beat.predecessorEvent?.kind).toBe(contract.approval_kind);
      expect(beat.opened).toEqual([]);
      expect(beat.closes).toEqual([[200], [200]]);
      periphery.traces.push({
        id: "approval-1000000-10",
        kind: "decoy",
        application: "decoy",
        predecessors: [],
      });
      expect(causalEdgeMismatches("beat 1", beat, contract)).toEqual([]);
    } finally {
      await periphery.close();
    }
  });

  it("throws when the executor's approval id is not the approval role's own last delivery (B3b)", async () => {
    const periphery = await fakePeriphery(ALL);
    const { session } = fakeSession(periphery, { lieAboutApproval: true });
    try {
      await expect(runValidBeat(session)).rejects.toThrow(
        /not the approval role's last delivered Event/,
      );
    } finally {
      await periphery.close();
    }
  });

  it("wrong target: executor request-approval, then executor execute", async () => {
    const periphery = await fakePeriphery(ALL);
    const { session, state } = fakeSession(periphery);
    periphery.reviewed = true;
    try {
      state.spent = { approval: true, executor: true };
      const beat = await runWrongTargetBeat(session);
      expect(state.log).toEqual([
        "executor request-approval",
        "approval status",
        "executor execute",
      ]);
      expect(beat.opened).toEqual([[200]]);
      expect(beat.closes).toEqual([[200], [200]]);
      const notes = beat.notes.join("\n");
      expect(notes).toContain("no settlement basis");
      expect(notes).toContain("identity-change-wrong-target");
    } finally {
      await periphery.close();
    }
  });

  it("throws when a post-barrier beat did not open a new executor epoch (review N3)", async () => {
    const periphery = await fakePeriphery(ALL);
    periphery.reviewed = true;
    const { session } = fakeSession(periphery);
    try {
      // The executor has not spent E0, so its request opens nothing.
      await expect(runWrongTargetBeat(session)).rejects.toThrow(
        /opening declarations were \[\], not \[\[200\]\]/,
      );
    } finally {
      await periphery.close();
    }
  });

  it("stop approval: stall, request (pending), poll until stalled, hooks, then execute-unapproved", async () => {
    const periphery = await fakePeriphery(ALL, [
      APPROVAL_SOURCE_ROW("1000001"),
    ]);
    const { session, state } = fakeSession(periphery);
    periphery.reviewed = true;
    try {
      state.spent = { approval: true, executor: true };
      const beat = await runStopApprovalBeat(session, stopHooks(state));
      expect(state.log).toEqual([
        "approval stall-next",
        "executor request-approval",
        "approval status",
        "hook declared 101 1000001",
        "hook exited",
        "executor status",
        "executor execute-unapproved",
      ]);
      expect(beat.opened).toEqual([[200]]);
      expect(beat.closes).toEqual([[200], [200]]);
      expect(beat.approvalRequest.ok).toBe(false);
      expect(beat.approvalRequest.approval).toBeUndefined();
      expect(beat.reservation?.approval).toBe("failed");
      expect(beat.approvalDeclared).toEqual({
        sequenceEpoch: "1000001",
        lastEmitted: "1",
        completeThrough: "0",
        posted: 200,
      });
      expect(stopApprovalMismatches(beat, contract)).toEqual([]);
      const notes = beat.notes.join("\n");
      expect(notes).toContain(`${periphery.base}/sources`);
      expect(notes).toContain(
        `declared but undelivered (completeness signal received, no Event): ${contract.sources.approval.application}/${contract.sources.approval.source} sequence_epoch=1000001 last_emitted=1 complete_through=0`,
      );
      expect(notes).not.toContain("does not render last emitted");
    } finally {
      await periphery.close();
    }
  });

  it("stop approval throws before any kill when the open declaration was refused", async () => {
    const periphery = await fakePeriphery(ALL);
    const { session, state } = fakeSession(periphery, { stalledPosted: 409 });
    try {
      await expect(
        runStopApprovalBeat(session, stopHooks(state)),
      ).rejects.toThrow(/open declaration was refused \(409\)/);
      expect(state.log).not.toContain("hook exited");
      expect(state.log).not.toContain("executor execute-unapproved");
    } finally {
      state.releaseRequest?.({});
      await periphery.close();
    }
  });

  it("stop approval handles an executor that exits while its request is pending", async () => {
    const periphery = await fakePeriphery(ALL);
    const { session, state } = fakeSession(periphery, {
      executorExitsDuringRequest: true,
    });
    try {
      await expect(
        runStopApprovalBeat(session, stopHooks(state)),
      ).rejects.toThrow(DriverError);
      expect(state.log).not.toContain("executor execute-unapproved");
    } finally {
      await periphery.close();
    }
  });
});

// ---------------------------------------------------------------------------
// Off-path invariance (#474 T4): the timing hook adds no request and no role
// command. TODAY is the sequence this driver issued before #474, recorded
// from this fake: every request as METHOD url, and every role command. Since
// #454 each Verdict wait settles on GET /v1/evaluations/queue first.
// ---------------------------------------------------------------------------

const TODAY = [
  "approval connect",
  "broker connect",
  "executor connect",
  "approval status",
  "broker status",
  "executor status",
  "GET /healthz",
  "GET /v1/filters/current",
  "GET /v1/verdicts",
  "executor execute-unapproved",
  "POST /v1/candidates",
  "GET /v1/candidates/production.change.executor-requires-prior-approval/v1",
  "POST /v1/candidates/production.change.executor-requires-prior-approval/v1/review",
  "POST /v1/candidates",
  "GET /v1/candidates/production.change.no-revocation-before-execution/v1",
  "POST /v1/candidates/production.change.no-revocation-before-execution/v1/review",
  "GET /v1/filters/current",
  "approval status",
  "broker status",
  "executor status",
  "POST /v1/filters/advance-readiness",
  "GET /v1/filters/current",
  "POST /v1/decide",
  "executor request-approval",
  "approval status",
  "executor execute",
  "GET /v1/evaluations/queue",
  "GET /v1/verdicts",
  "GET /v1/verdicts/id-change-valid",
  "GET /v1/traces?data_class=tenant",
  "executor request-approval",
  "approval status",
  "executor execute",
  "GET /v1/evaluations/queue",
  "GET /v1/verdicts",
  "GET /v1/traces?data_class=tenant",
  "GET /v1/verdicts/id-change-wrong-target",
  "approval stall-next",
  "executor request-approval",
  "approval status",
  "executor status",
  "executor execute-unapproved",
  "GET /v1/evaluations/queue",
  "GET /v1/verdicts",
  "GET /v1/verdicts/id-change-approval-silent",
  "GET /v1/sources",
  "GET /v1/traces?data_class=tenant",
];

/** The executor's canned reply timing: the close formed revision 1. */
function cannedTiming(workflow: string) {
  return {
    export_delivered: true,
    close_status: 200,
    t_emit: "1",
    t_emit_ack: "2",
    t_close: "3",
    t_close_ack: "4",
    close_preceded: 0,
    g_pre: { ok: true, listed: 0, items: [] },
    g_emit: { ok: true, listed: 0, items: [] },
    g_close: {
      ok: true,
      listed: 3,
      items: [
        {
          id: `id-${workflow}`,
          revision: "1",
          outcome: Object.entries(ALL).find(([name]) => name === workflow)?.[1],
          authority: "Provisional",
        },
      ],
    },
  };
}

describe("timing hook (T4)", () => {
  async function runAll(hook?: TimingHook): Promise<string[]> {
    const periphery = await fakePeriphery(ALL, [
      APPROVAL_SOURCE_ROW("1000002"),
    ]);
    const { session, state } = fakeSession(periphery, {
      replyTiming: hook !== undefined,
    });
    try {
      await bootstrap(session, "contract text");
      await runValidBeat(session, hook);
      await runWrongTargetBeat(session, hook);
      await runStopApprovalBeat(session, stopHooks(state), hook);
      return periphery.events;
    } finally {
      await periphery.close();
    }
  }

  it("with timing off, the driver issues exactly today's requests and role commands", async () => {
    expect(await runAll()).toEqual(TODAY);
  });

  it("with timing on, the sequence is unchanged and each beat is classified by id and revision", async () => {
    const observed: BeatObservation[] = [];
    expect(await runAll((observation) => observed.push(observation))).toEqual(
      TODAY,
    );
    expect(
      observed.map(({ beat, revision, trigger }) => ({
        beat,
        id: revision.id,
        revision: revision.revision,
        trigger,
      })),
    ).toEqual([
      { beat: "valid", id: "id-change-valid", revision: "1", trigger: "close" },
      {
        beat: "wrong target",
        id: "id-change-wrong-target",
        revision: "1",
        trigger: "close",
      },
      {
        beat: "stop approval",
        id: "id-change-approval-silent",
        revision: "1",
        trigger: "close",
      },
    ]);
    expect(observed[2]?.revision.inconclusive_reason).toBe("PrefixUncertainty");
    expect(observed[0]?.revision.inconclusive_reason).toBeUndefined();
  });
});

describe("timing stamps never reach an error message (#555 review N3)", () => {
  const STAMP = "987654321987654321";
  const failed = {
    ok: false,
    cmd: "execute",
    error: "a completeness post was refused: [409]",
    timing: { t_emit: STAMP, t_emit_ack: STAMP },
  };

  it("askOk drops the reply's timing from its DriverError", async () => {
    const executor: RoleProc = {
      role: "executor",
      pid: 103,
      probeLogUrl: "http://127.0.0.1:1/v1/logs",
      proc: new ChildProcess(),
      exited: Promise.resolve(),
      ask: () => Promise.resolve(failed),
    };
    const error: unknown = await askOk(executor, { cmd: "execute" }).catch(
      (caught: unknown) => caught,
    );
    expect(error).toBeInstanceOf(DriverError);
    const text = error instanceof Error ? error.message : "";
    expect(text).toContain("a completeness post was refused");
    expect(text).not.toContain(STAMP);
    expect(text).not.toContain("timing");
  });

  it("postsOf drops the reply's timing from its DriverError", () => {
    expect(() => postsOf(failed)).toThrow(DriverError);
    expect(() => postsOf(failed)).not.toThrow(STAMP);
  });
});

describe("roleEnv", () => {
  it("deletes an inherited producer pin on the wall clock, sets it when pinned, and always sets the heartbeat", () => {
    const wall = roleEnv(
      {
        SENTINEL_DEMO_PRODUCER_NANOS: "1",
        SENTINEL_DEMO_HEARTBEAT_MS: "2000",
        PATH: "/bin",
      },
      { clock: { kind: "wall" } },
    );
    expect("SENTINEL_DEMO_PRODUCER_NANOS" in wall).toBe(false);
    expect(wall.SENTINEL_DEMO_HEARTBEAT_MS).toBe("2000");
    expect(wall.PATH).toBe("/bin");
    expect(
      roleEnv({}, { clock: { kind: "wall" } }).SENTINEL_DEMO_HEARTBEAT_MS,
    ).toBe("15000");
    const pinned = roleEnv(
      { SENTINEL_DEMO_HEARTBEAT_MS: "2000" },
      {
        clock: {
          kind: "pinned",
          observationNanos: 1n,
          reviewNanos: 1n,
          producerNanos: 1_700_000_000_000_000_000n,
        },
      },
    );
    expect(pinned.SENTINEL_DEMO_PRODUCER_NANOS).toBe("1700000000000000000");
    expect(pinned.SENTINEL_DEMO_HEARTBEAT_MS).toBe("0");
  });

  it("sets SENTINEL_DEMO_TIMING only when timing is on, and deletes an inherited one otherwise (#474)", () => {
    const base = { PATH: "/bin", SENTINEL_DEMO_HEARTBEAT_MS: "2000" };
    const wall = { clock: { kind: "wall" as const } };
    const today = roleEnv(base, wall);
    for (const inherited of ["1", "0", "garbage"]) {
      const off = roleEnv({ ...base, SENTINEL_DEMO_TIMING: inherited }, wall);
      expect("SENTINEL_DEMO_TIMING" in off).toBe(false);
      expect(off).toEqual(today);
      expect(
        roleEnv(
          { ...base, SENTINEL_DEMO_TIMING: inherited },
          {
            ...wall,
            timing: false,
          },
        ),
      ).toEqual(today);
    }
    // SENTINEL_DEMO_TIMING is the one difference timing makes.
    const { SENTINEL_DEMO_TIMING: added, ...rest } = roleEnv(base, {
      ...wall,
      timing: true,
    });
    expect(added).toBe("1");
    expect(rest).toEqual(today);
    const pinned = roleEnv(base, {
      clock: {
        kind: "pinned",
        observationNanos: 1n,
        reviewNanos: 1n,
        producerNanos: 1n,
      },
      timing: true,
    });
    expect(pinned.SENTINEL_DEMO_TIMING).toBe("1");
  });
});

// ---------------------------------------------------------------------------
// Unattended checks (B4): absent evidence is a mismatch, never a pass.
// ---------------------------------------------------------------------------

describe("unattended checks", () => {
  const all = (liveness: string) => [
    { ...contract.sources.approval, liveness },
    { ...contract.sources.broker, liveness },
    { ...contract.sources.executor, liveness },
  ];

  it("requires every contract source, within-bound", () => {
    expect(sourceMismatches(contract, all("within-bound"))).toEqual([]);
    expect(sourceMismatches(contract, [])).toHaveLength(3);
    expect(
      sourceMismatches(contract, all("within-bound").slice(1)),
    ).toHaveLength(1);
    expect(sourceMismatches(contract, all("silent"))).toHaveLength(3);
  });

  const approvalName = `${contract.sources.approval.application}/${contract.sources.approval.source}`;
  const executorName = `${contract.sources.executor.application}/${contract.sources.executor.source}`;
  const declared1 = {
    sequenceEpoch: "1794000000123",
    lastEmitted: "1",
    completeThrough: "0",
  };
  /** The Core's PrefixUncertainty for the stop beat: the approval named with `declared`. */
  const stopPrefix = (
    declared: {
      sequenceEpoch: string;
      lastEmitted: string;
      completeThrough: string;
    },
    approvalReason = "completeness signal reports another sequence epoch",
  ) =>
    `G1 a required source supplied no Event; declared but undelivered (completeness signal received, no Event): ${approvalName} sequence_epoch=${declared.sequenceEpoch} last_emitted=${declared.lastEmitted} complete_through=${declared.completeThrough}; activation barrier is not cleared for: ${approvalName} (${approvalReason}), ${executorName} (completeness signal reports another sequence epoch)`;

  const stopBeat = (
    overrides: {
      outcome?: string;
      reason?: string;
      openEvidence?: string;
      source?: {
        sequenceEpoch: string;
        lastEmitted: string;
        completeThrough: string;
      };
      declared?: {
        sequenceEpoch: string;
        lastEmitted: string;
        completeThrough: string;
      };
      prefix?: string | undefined;
    } = {},
  ) => ({
    verdict: {
      id: "x",
      outcome: overrides.outcome ?? "Inconclusive",
      authority: "Provisional",
      revision: "1",
      specification_id: contract.specification_id,
      binding: "b",
    },
    detail: {
      assurance: {
        inconclusive_reason: overrides.reason ?? "PrefixUncertainty",
        open_evidence: overrides.openEvidence ?? "no-closure-claim",
        uncertainty:
          "prefix" in overrides && overrides.prefix === undefined
            ? []
            : [
                {
                  reason: "PrefixUncertainty",
                  detail:
                    overrides.prefix ??
                    stopPrefix(overrides.declared ?? declared1),
                },
              ],
      },
    },
    approvalSource:
      "source" in overrides
        ? overrides.source
        : {
            sequenceEpoch: "1794000000123",
            lastEmitted: "1",
            completeThrough: "0",
          },
    approvalDeclared: overrides.declared ?? {
      sequenceEpoch: "1794000000123",
      lastEmitted: "1",
      completeThrough: "0",
    },
  });

  it("checks the stop-approval reason, open evidence and the role-reported open Watermark", () => {
    expect(stopApprovalMismatches(stopBeat(), contract)).toEqual([]);
    expect(
      stopApprovalMismatches(stopBeat({ outcome: "Satisfy" }), contract),
    ).not.toEqual([]);
    expect(
      stopApprovalMismatches(stopBeat({ reason: "Other" }), contract),
    ).not.toEqual([]);
    expect(
      stopApprovalMismatches(stopBeat({ openEvidence: "closed" }), contract),
    ).not.toEqual([]);
    expect(
      stopApprovalMismatches(stopBeat({ source: undefined }), contract),
    ).not.toEqual([]);
    const closed = {
      sequenceEpoch: "1794000000123",
      lastEmitted: "1",
      completeThrough: "1",
    };
    expect(
      stopApprovalMismatches(stopBeat({ source: closed }), contract),
    ).not.toEqual([]);
    // The declared epoch is the role's, not a literal: a different epoch on
    // /v1/sources is a mismatch even with the right counters.
    expect(
      stopApprovalMismatches(
        stopBeat({
          source: {
            sequenceEpoch: "13",
            lastEmitted: "1",
            completeThrough: "0",
          },
        }),
        contract,
      ),
    ).not.toEqual([]);
    // last_emitted must be complete_through + 1.
    expect(
      stopApprovalMismatches(
        stopBeat({ declared: closed, source: closed }),
        contract,
      ),
    ).not.toEqual([]);
    const two = {
      sequenceEpoch: "1794000000124",
      lastEmitted: "2",
      completeThrough: "1",
    };
    expect(
      stopApprovalMismatches(
        stopBeat({ declared: two, source: two }),
        contract,
      ),
    ).toEqual([]);
  });

  it("checks the Verdict names the approval source's declared Watermark (#553)", () => {
    // Missing sentence.
    expect(
      stopApprovalMismatches(stopBeat({ prefix: undefined }), contract),
    ).not.toEqual([]);
    expect(
      stopApprovalMismatches(
        stopBeat({ prefix: "G1 a required source supplied no Event" }),
        contract,
      ),
    ).not.toEqual([]);
    // Epoch mismatch.
    expect(
      stopApprovalMismatches(
        stopBeat({
          prefix: stopPrefix({ ...declared1, sequenceEpoch: "13" }),
        }),
        contract,
      ),
    ).not.toEqual([]);
    // last_emitted mismatch.
    expect(
      stopApprovalMismatches(
        stopBeat({ prefix: stopPrefix({ ...declared1, lastEmitted: "2" }) }),
        contract,
      ),
    ).not.toEqual([]);
    // complete_through: the token rule, `0` and not `none`.
    expect(
      stopApprovalMismatches(
        stopBeat({
          prefix: stopPrefix({ ...declared1, completeThrough: "none" }),
        }),
        contract,
      ),
    ).not.toEqual([]);
    // "no completeness signal" for the approval source.
    expect(
      stopApprovalMismatches(
        stopBeat({
          prefix: stopPrefix(declared1, "no completeness signal"),
        }),
        contract,
      ),
    ).not.toEqual([]);
    // The barrier must name the approval source: under a declared barrier an
    // undelivered source is always pending (#553 review N5).
    expect(
      stopApprovalMismatches(
        stopBeat({
          prefix: `G1 a required source supplied no Event; declared but undelivered (completeness signal received, no Event): ${approvalName} sequence_epoch=1794000000123 last_emitted=1 complete_through=0`,
        }),
        contract,
      ),
    ).toEqual([
      "beat 4's barrier does not name the approval source, though a declared barrier holds every undelivered source",
    ]);
    // Per source: the executor's segment alone does not stand in for the
    // approval's, and another source's "no completeness signal" is not the
    // approval's.
    expect(
      stopApprovalMismatches(
        stopBeat({
          prefix: `G1 a required source supplied no Event; declared but undelivered (completeness signal received, no Event): ${executorName} sequence_epoch=1794000000123 last_emitted=1 complete_through=0`,
        }),
        contract,
      ),
    ).not.toEqual([]);
    expect(
      stopApprovalMismatches(
        stopBeat({
          prefix: `G1 a required source supplied no Event; declared but undelivered (completeness signal received, no Event): ${approvalName} sequence_epoch=1794000000123 last_emitted=1 complete_through=0; activation barrier is not cleared for: ${approvalName} (completeness signal reaches the activation Watermark but the source supplied no Event), ${executorName} (no completeness signal)`,
        }),
        contract,
      ),
    ).toEqual([]);
  });

  it("parses one source's barrier reason through nested parentheses", () => {
    const prefix = `G1 a required source supplied no Event; activation barrier is not cleared for: ${executorName} (source emitted through 1 and declared no completed boundary (active)), ${approvalName} (completeness signal reports another sequence epoch)`;
    expect(barrierReason(prefix, contract.sources.executor)).toBe(
      "source emitted through 1 and declared no completed boundary (active)",
    );
    expect(barrierReason(prefix, contract.sources.approval)).toBe(
      "completeness signal reports another sequence epoch",
    );
    expect(barrierReason(prefix, contract.sources.broker)).toBeUndefined();
    expect(watermarkToken("0")).toBe("0");
    expect(watermarkToken(null)).toBe("none");
  });

  it("checks the causal edge against the approval kind, source and the approval role's own id", () => {
    const edge = {
      approvalEventId: "approval-1-1",
      approvalLastDelivered: "approval-1-1",
      predecessors: ["approval-1-1"],
      predecessorEvent: {
        id: "approval-1-1",
        kind: contract.approval_kind,
        source: { ...contract.sources.approval },
        causalPredecessors: [],
        occurrenceNanos: "1",
      },
    };
    expect(causalEdgeMismatches("beat 1", edge, contract)).toEqual([]);
    expect(
      causalEdgeMismatches(
        "beat 1",
        { ...edge, predecessorEvent: undefined },
        contract,
      ),
    ).not.toEqual([]);
    expect(
      causalEdgeMismatches(
        "beat 1",
        {
          ...edge,
          predecessorEvent: { ...edge.predecessorEvent, kind: "lookalike" },
        },
        contract,
      ),
    ).not.toEqual([]);
    expect(
      causalEdgeMismatches(
        "beat 1",
        {
          ...edge,
          predecessorEvent: {
            ...edge.predecessorEvent,
            source: { ...contract.sources.executor },
          },
        },
        contract,
      ),
    ).not.toEqual([]);
    expect(
      causalEdgeMismatches(
        "beat 1",
        { ...edge, approvalLastDelivered: "approval-1-2" },
        contract,
      ),
    ).not.toEqual([]);
  });

  it("requires producer time within ten minutes of the wall clock", () => {
    const now = Date.UTC(2026, 10, 13);
    expect(
      occurrenceMismatches((BigInt(now) * 1_000_000n).toString(), now),
    ).toEqual([]);
    expect(
      occurrenceMismatches("1700000000000000000", now).join(" "),
    ).toContain("2023");
    expect(occurrenceMismatches(undefined, now)).not.toEqual([]);
  });

  it("fails the heartbeat check on an unchanged observed_at or a moved revision, with the exact line", () => {
    const row = (
      source: { application: string; source: string },
      observedAt: string,
      liveness = "within-bound",
    ): SourceLiveness => ({ ...source, liveness, observedAt });
    const before = [
      row(contract.sources.broker, "1"),
      row(contract.sources.executor, "1"),
    ];
    const after = [
      row(contract.sources.broker, "2"),
      row(contract.sources.executor, "2"),
    ];
    const verdict = (revision: string) => ({
      id: "v",
      outcome: "Inconclusive",
      authority: "Provisional",
      revision,
      specification_id: contract.specification_id,
      binding: "b",
    });
    const same = [
      { name: "stop approval", before: verdict("3"), after: verdict("3") },
    ];
    expect(heartbeatMismatches(contract, before, after, same)).toEqual([]);
    expect(heartbeatMismatches(contract, before, before, same)).toEqual([
      `heartbeat check: source ${contract.sources.broker.application} watermark.observed_at did not advance (1 -> 1)`,
      `heartbeat check: source ${contract.sources.executor.application} watermark.observed_at did not advance (1 -> 1)`,
    ]);
    expect(
      heartbeatMismatches(contract, before, after, [
        { name: "stop approval", before: verdict("3"), after: verdict("4") },
      ]),
    ).toEqual([
      "heartbeat check: stop approval revision moved across a heartbeat (3 -> 4)",
    ]);
    expect(
      heartbeatMismatches(
        contract,
        before,
        [
          row(contract.sources.broker, "2", "silent"),
          row(contract.sources.executor, "2"),
        ],
        same,
      ),
    ).toEqual([
      `heartbeat check: source ${contract.sources.broker.application} is silent, not within-bound`,
    ]);
  });
});

// ---------------------------------------------------------------------------
// Shutdown (N1): one teardown, one exit code, decided by the first caller.
// ---------------------------------------------------------------------------

describe("shutdown", () => {
  it("exits nonzero on a signal only when unattended", () => {
    expect(signalExitCode("SIGINT", true)).toBe(130);
    expect(signalExitCode("SIGTERM", true)).toBe(143);
    expect(signalExitCode("SIGHUP", true)).toBe(129);
    expect(signalExitCode("SIGINT", false)).toBe(0);
  });

  it("a second call waits for the first teardown and keeps its code", async () => {
    let release: () => void = () => undefined;
    let closes = 0;
    const exits: number[] = [];
    const shutdown = createShutdown(
      () => {
        closes += 1;
        return new Promise<void>((resolve) => {
          release = resolve;
        });
      },
      (code) => {
        exits.push(code);
      },
      () => undefined,
    );
    const first = shutdown(130);
    const second = shutdown(1);
    await new Promise((resolve) => setImmediate(resolve));
    expect(exits).toEqual([]);
    release();
    await Promise.all([first, second]);
    expect(closes).toBe(1);
    expect(exits).toEqual([130, 130]);
  });
});

describe("--unannounced (#455)", () => {
  const contract = loadContract(REPO_ROOT);
  const approval = contract.sources.approval;
  const beat = (
    outcome: string,
    detail: string,
    reason = "PrefixUncertainty",
  ) => ({
    verdict: {
      id: "spec:v1:x",
      outcome,
      authority: "Provisional",
      revision: "1",
      specification_id: contract.specification_id,
      binding: "workflow=change-approval-dead",
    },
    detail: {
      assurance: {
        inconclusive_reason: reason,
        uncertainty: [{ reason: "PrefixUncertainty", detail }],
      },
    },
  });
  const named = `${SILENT_SOURCE_DETAIL}: ${approval.application}/${approval.source} sequence_epoch=9 last_emitted=2 complete_through=2 activity=active max_silence_ms=20000`;

  it("accepts the silent-source Inconclusive with the configured floor", () => {
    expect(
      unannouncedDeathMismatches(beat("Inconclusive", named), contract, 20_000),
    ).toEqual([]);
  });

  it("names a Violate, another sentence, and another floor", () => {
    expect(
      unannouncedDeathMismatches(beat("Violate", named), contract, 20_000),
    ).toEqual([expect.stringContaining("is Violate, not Inconclusive")]);
    const other = unannouncedDeathMismatches(
      beat("Inconclusive", "G1 a required source supplied no Event"),
      contract,
      20_000,
    );
    expect(other).toHaveLength(2);
    expect(
      unannouncedDeathMismatches(beat("Inconclusive", named), contract, 60_000),
    ).toEqual([expect.stringContaining("not the configured 60000 ms")]);
  });

  it("fills only what the presenter left unset, and refuses a nonsense floor", () => {
    const env: NodeJS.ProcessEnv = { SENTINEL_DEMO_HEARTBEAT_MS: "3000" };
    expect(applyUnannouncedDefaults(env)).toBe(20_000);
    expect(env.SENTINEL_DEMO_HEARTBEAT_MS).toBe("3000");
    expect(env.SENTINEL_LIVENESS_TICK_MS).toBe(
      UNANNOUNCED_DEFAULTS.SENTINEL_LIVENESS_TICK_MS,
    );
    expect(() =>
      applyUnannouncedDefaults({
        SENTINEL_LIVENESS_ACTIVE_MAX_SILENCE_MS: "20s",
      }),
    ).toThrow(DriverError);
  });
});
