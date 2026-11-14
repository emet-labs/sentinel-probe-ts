/**
 * The real approval role under bun (review N8): vitest runs on Node, the
 * roles run under bun, and exiting on stdin EOF with a stalled request, a
 * live endpoint and an unref'd timer is runtime-specific.
 */
import { spawn, spawnSync } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer, type Server } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { create, toBinary } from "@bufbuild/protobuf";
import { afterEach, describe, expect, it } from "vitest";
import {
  REPO_ROOT,
  SDK_ROOT,
  askOk,
  loadContract,
  roleArgs,
  roleStatus,
  startRole,
  type RoleProc,
} from "../../demo/production-change-driver";
import {
  EventFilterSchema,
  EventMatchSchema,
  SpecificationFilterSchema,
} from "../../src/generated";
import {
  EVENT_FILTER_PAYLOAD_TYPE,
  encodeProbeLogExport,
} from "../../src/otlp/log-codec";

const hasBun = spawnSync("bun", ["--version"]).status === 0;
const contract = loadContract(REPO_ROOT);
const servers: Server[] = [];

afterEach(async () => {
  await Promise.all(
    servers.splice(0).map(
      (server) =>
        new Promise<void>((resolve) => {
          server.closeAllConnections();
          server.close(() => resolve());
        }),
    ),
  );
});

function record(value: unknown): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new Error(`expected a JSON object, got ${JSON.stringify(value)}`);
  }
  return Object.fromEntries(Object.entries(value));
}

/** A periphery stand-in that answers 200 to everything and records each path. */
async function fakePeriphery(): Promise<{ base: string; seen: string[] }> {
  const seen: string[] = [];
  const periphery = createServer((request, response) => {
    seen.push(String(request.url));
    request.resume();
    request.on("end", () => {
      response.writeHead(200);
      response.end();
    });
  });
  servers.push(periphery);
  await new Promise<void>((resolve) => {
    periphery.listen(0, "127.0.0.1", () => resolve());
  });
  const address = periphery.address();
  if (address === null || typeof address === "string") {
    throw new Error("no port");
  }
  return { base: `http://127.0.0.1:${String(address.port)}`, seen };
}

/** Pushes Filter epoch 2 (approval and effect kinds) to a role's receiver. */
async function pushFilter(url: string): Promise<void> {
  const filter = create(EventFilterSchema, {
    epoch: 2n,
    specifications: [
      create(SpecificationFilterSchema, {
        specificationId: contract.specification_id,
        eventMatch: create(EventMatchSchema, {
          eventKinds: [contract.approval_kind, contract.effect_kind],
        }),
      }),
    ],
  });
  await fetch(url, {
    method: "POST",
    headers: { "content-type": "application/x-protobuf" },
    body: Buffer.from(
      encodeProbeLogExport({
        payloadType: EVENT_FILTER_PAYLOAD_TYPE,
        body: toBinary(EventFilterSchema, filter),
      }),
    ),
  });
}

describe("the approval role process under bun", () => {
  it.skipIf(!hasBun)(
    `exits within 2 s of stdin EOF with a stalled request, and never exports${hasBun ? "" : " (skipped: bun is not on PATH)"}`,
    async () => {
      const { base, seen } = await fakePeriphery();

      const proc = spawn("bun", roleArgs("approval"), {
        cwd: SDK_ROOT,
        env: {
          ...process.env,
          SENTINEL_DEMO_PRODUCER_NANOS: "1700000000000000000",
          SENTINEL_DEMO_HEARTBEAT_MS: "1000",
        },
        stdio: ["pipe", "pipe", "pipe"],
      });
      const exited = new Promise<number | null>((resolve) => {
        proc.once("exit", (code) => resolve(code));
      });
      const replies = createInterface({ input: proc.stdout })[
        Symbol.asyncIterator
      ]();
      const next = async (): Promise<Record<string, unknown>> => {
        const line = await replies.next();
        if (line.done === true) {
          throw new Error("the role closed stdout");
        }
        return record(JSON.parse(line.value));
      };
      const ask = async (command: Record<string, unknown>) => {
        proc.stdin.write(`${JSON.stringify(command)}\n`);
        return next();
      };
      try {
        const ready = await next();
        expect(ready.ready).toBe(true);
        expect(await ask({ cmd: "connect", base })).toMatchObject({
          ok: true,
          posts: [200],
        });
        await pushFilter(String(ready.probeLogUrl));
        expect(await ask({ cmd: "stall-next" })).toMatchObject({ ok: true });
        void fetch(String(ready.approvalUrl), {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            actor: "agent.remediation",
            target: "service/payments",
            operation: "deploy",
            parameters: "image=payments:2",
            workflow: "change-approval-silent",
          }),
        }).catch(() => undefined);
        let stalled: unknown;
        for (
          let attempt = 0;
          attempt < 100 && stalled === undefined;
          attempt += 1
        ) {
          stalled = (await ask({ cmd: "status" })).stalled;
          if (stalled === undefined) {
            await new Promise((resolve) => setTimeout(resolve, 20));
          }
        }
        expect(stalled).toMatchObject({ posted: 200, lastEmitted: "1" });

        const closedAt = Date.now();
        proc.stdin.end();
        const code = await Promise.race([
          exited,
          new Promise<"hung">((resolve) => {
            setTimeout(() => resolve("hung"), 2_000);
          }),
        ]);
        expect(code).toBe(0);
        expect(Date.now() - closedAt).toBeLessThan(2_000);
        expect(seen).not.toContain("/v1/traces");
        expect(seen.every((url) => url === "/v1/logs")).toBe(true);
      } finally {
        if (proc.exitCode === null && proc.signalCode === null) {
          proc.kill("SIGKILL");
        }
      }
    },
    15_000,
  );

  it.skipIf(!hasBun)(
    `a SIGKILLed stalled approval restarted with --resume denies into the same slot${hasBun ? "" : " (skipped: bun is not on PATH)"}`,
    async () => {
      const { base, seen } = await fakePeriphery();
      const stateDir = mkdtempSync(join(tmpdir(), "sntl-resume-"));
      const env = {
        ...process.env,
        SENTINEL_DEMO_PRODUCER_NANOS: "1700000000000000000",
        SENTINEL_DEMO_HEARTBEAT_MS: "0",
        SENTINEL_DEMO_ROLE_STATE_DIR: stateDir,
      };
      const running: RoleProc[] = [];
      try {
        const spawned: number[] = [];
        const first = await startRole("approval", {
          env,
          onSpawn: (proc) => spawned.push(proc.pid ?? -1),
        });
        running.push(first);
        expect(spawned).toEqual([first.pid]);
        await askOk(first, { cmd: "connect", base });
        await pushFilter(first.probeLogUrl);
        await askOk(first, { cmd: "stall-next" });
        void fetch(String(first.approvalUrl), {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            actor: "agent.remediation",
            target: "service/payments",
            operation: "deploy",
            parameters: "image=payments:2",
            workflow: "change-approval-silent-1",
          }),
        }).catch(() => undefined);
        let stalled: unknown;
        for (
          let attempt = 0;
          attempt < 100 && stalled === undefined;
          attempt += 1
        ) {
          stalled = (await roleStatus(first)).stalled;
          if (stalled === undefined) {
            await new Promise((resolve) => setTimeout(resolve, 20));
          }
        }
        expect(stalled).toMatchObject({ posted: 200 });
        first.proc.kill("SIGKILL");
        await first.exited;
        expect(seen).not.toContain("/v1/traces");
        const second = await startRole("approval", { env, resume: true });
        running.push(second);
        expect(await askOk(second, { cmd: "connect", base })).toMatchObject({
          posts: [200],
        });
        const denied = await askOk(second, { cmd: "deny-stalled" });
        expect(denied).toMatchObject({
          eventId: "approval-1700000000000-1",
          sequenceEpoch: "1700000000000",
          sequenceNumber: "1",
          posts: [200],
        });
        expect(
          String(denied.identity).endsWith(
            "|workflow=change-approval-silent-1",
          ),
        ).toBe(true);
        expect(seen).toContain("/v1/traces");
      } finally {
        for (const role of running) {
          if (role.proc.exitCode === null && role.proc.signalCode === null) {
            role.proc.kill("SIGKILL");
          }
        }
        rmSync(stateDir, { recursive: true, force: true });
      }
    },
    20_000,
  );
});
