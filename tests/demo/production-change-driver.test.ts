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
  createEnterGate,
  createShutdown,
  signalExitCode,
  sourceMismatches,
  stopApprovalMismatches,
} from "../../demo/production-change-demo";
import {
  DriverError,
  REPO_ROOT,
  assertPortFree,
  loadContract,
  peripheryEnv,
  resolvePeripheryBin,
  reviewBody,
  roleArgs,
  runStopApprovalBeat,
  runWrongTargetBeat,
  splitListen,
  type Role,
  type RoleProc,
  type BeatSession,
} from "../../demo/production-change-driver";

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
        },
      },
      "http://127.0.0.1:1/v1/logs",
      "127.0.0.1:9",
    );
    expect(env.SENTINEL_OBSERVATION_NANOS).toBe("1700000001000000000");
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
// Beat command order (§0.1 of the #471 plan): in every post-barrier beat the
// executor, the trigger source, opens the new Sequence Epoch before the
// approval posts anything, so a mixed window never holds an old trigger.
// ---------------------------------------------------------------------------

const contract = loadContract(REPO_ROOT);

interface FakePeriphery {
  base: string;
  close(): Promise<void>;
}

/** Canned periphery: one Verdict per workflow, plus sources and traces. */
async function fakePeriphery(
  outcomes: Record<string, string>,
  sources: unknown[] = [],
): Promise<FakePeriphery> {
  const rows = Object.entries(outcomes).map(([workflow, outcome]) => ({
    id: `id-${workflow}`,
    outcome,
    authority: "Provisional",
    revision: "1",
    specification_id: contract.specification_id,
    binding: `actor=a|workflow=${workflow}`,
  }));
  const server = createHttpServer((request, response) => {
    const url = request.url ?? "";
    let body: unknown = {};
    if (url === "/v1/verdicts") {
      body = { items: rows };
    } else if (url.startsWith("/v1/verdicts/")) {
      body = {
        status: "found",
        assurance: {
          inconclusive_reason: "PrefixUncertainty",
          open_evidence: "no-closure-claim",
          settlement_basis: null,
          watermarks: [],
        },
      };
    } else if (url === "/v1/sources") {
      body = { items: sources };
    } else if (url.startsWith("/v1/traces")) {
      body = { items: [] };
    }
    response.writeHead(200, { "content-type": "application/json" });
    response.end(JSON.stringify(body));
  });
  await new Promise<void>((resolve) => {
    server.listen(0, "127.0.0.1", () => resolve());
  });
  const address = server.address();
  if (address === null || typeof address === "string") {
    throw new Error("no port");
  }
  return {
    base: `http://127.0.0.1:${String(address.port)}`,
    close: () =>
      new Promise<void>((resolve) => {
        server.close(() => resolve());
      }),
  };
}

/** A role that records every command into the shared log. */
function fakeRole(
  role: Role,
  log: string[],
  state: { approvalDead: boolean },
): RoleProc {
  return {
    role,
    pid: role === "approval" ? 101 : role === "broker" ? 102 : 103,
    probeLogUrl: "http://127.0.0.1:1/v1/logs",
    proc: new ChildProcess(),
    exited: Promise.resolve(),
    ask: (command) => {
      if (role === "approval" && state.approvalDead) {
        return Promise.reject(new DriverError("approval exited SIGKILL"));
      }
      const shape =
        command.cmd === "completeness"
          ? `${String(command.sequenceEpoch)}:${String(command.last)}/${String(command.complete)}`
          : String(command.mode);
      log.push(`${role} ${String(command.cmd)} ${shape}`);
      return Promise.resolve({
        results: [{ status: 200 }],
        identity: `identity-${role}`,
      });
    },
  };
}

function fakeSession(
  base: string,
  log: string[],
): {
  session: BeatSession;
  state: { approvalDead: boolean };
} {
  const state = { approvalDead: false };
  const session: BeatSession = {
    base,
    cfg: { repoRoot: REPO_ROOT, verdictWait: { attempts: 2, intervalMs: 1 } },
    roles: {
      approval: fakeRole("approval", log, state),
      broker: fakeRole("broker", log, state),
      executor: fakeRole("executor", log, state),
    },
  };
  return { session, state };
}

describe("beat command order", () => {
  it("wrong target: the executor opens the epoch before any approval command", async () => {
    const periphery = await fakePeriphery({ "change-wrong-target": "Violate" });
    const log: string[] = [];
    const { session } = fakeSession(periphery.base, log);
    try {
      const beat = await runWrongTargetBeat(session, "1", "12");
      expect(log).toEqual([
        "executor completeness 12:1/0",
        "approval emit approval",
        "approval completeness 12:1/1",
        "executor emit effect",
        "executor completeness 12:1/1",
      ]);
      expect(beat.opened).toEqual([[200]]);
      expect(beat.closes).toEqual([[200], [200]]);
    } finally {
      await periphery.close();
    }
  });

  it("wrong target: says the page shows no settlement basis while it is null", async () => {
    const periphery = await fakePeriphery({ "change-wrong-target": "Violate" });
    const { session } = fakeSession(periphery.base, []);
    try {
      const beat = await runWrongTargetBeat(session, "1", "12");
      const notes = beat.notes.join("\n");
      expect(notes).toContain("no settlement basis");
      expect(notes).not.toContain("appears once the Verdict settles");
    } finally {
      await periphery.close();
    }
  });

  it("stop approval: executor opens, approval declares, nothing emits before the approval exits", async () => {
    const periphery = await fakePeriphery(
      { "change-approval-silent": "Inconclusive" },
      [
        {
          status: "recorded",
          source: {
            monitored_application_id: contract.sources.approval.application,
            source_id: contract.sources.approval.source,
          },
          completeness: {
            sequence_epoch: "13",
            last_emitted: "1",
            complete_through: "0",
          },
        },
      ],
    );
    const log: string[] = [];
    const { session, state } = fakeSession(periphery.base, log);
    try {
      const beat = await runStopApprovalBeat(session, "1", "13", {
        approvalDeclared: (pid) => {
          log.push(`hook declared ${String(pid)}`);
        },
        approvalExited: async () => {
          await new Promise((resolve) => setImmediate(resolve));
          log.push("hook exited");
          state.approvalDead = true;
        },
      });
      expect(log).toEqual([
        "executor completeness 13:1/0",
        "approval completeness 13:1/0",
        "hook declared 101",
        "hook exited",
        "executor emit effect",
        "executor completeness 13:1/1",
      ]);
      expect(beat.opened).toEqual([[200]]);
      expect(beat.closes).toEqual([[200], [200]]);
      expect(beat.approvalRequestError).toContain("approval exited");
      expect(beat.approvalSource).toEqual({
        sequenceEpoch: "13",
        lastEmitted: "1",
        completeThrough: "0",
      });
      const notes = beat.notes.join("\n");
      expect(notes).toContain(`${periphery.base}/sources`);
      expect(notes).not.toMatch(/Watermark on this Verdict: not recorded/);
    } finally {
      await periphery.close();
    }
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
      },
    },
    approvalSource:
      "source" in overrides
        ? overrides.source
        : { sequenceEpoch: "13", lastEmitted: "1", completeThrough: "0" },
  });

  it("checks the stop-approval reason, open evidence and the open Watermark", () => {
    expect(stopApprovalMismatches(stopBeat(), "13")).toEqual([]);
    expect(
      stopApprovalMismatches(stopBeat({ outcome: "Satisfy" }), "13"),
    ).not.toEqual([]);
    expect(
      stopApprovalMismatches(stopBeat({ reason: "Other" }), "13"),
    ).not.toEqual([]);
    expect(
      stopApprovalMismatches(stopBeat({ openEvidence: "closed" }), "13"),
    ).not.toEqual([]);
    expect(
      stopApprovalMismatches(stopBeat({ source: undefined }), "13"),
    ).not.toEqual([]);
    expect(
      stopApprovalMismatches(
        stopBeat({
          source: {
            sequenceEpoch: "13",
            lastEmitted: "1",
            completeThrough: "1",
          },
        }),
        "13",
      ),
    ).not.toEqual([]);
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
