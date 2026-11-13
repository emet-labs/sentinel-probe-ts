/**
 * The real approval role under bun (review N8): vitest runs on Node, the
 * roles run under bun, and exiting on stdin EOF with a stalled request, a
 * live endpoint and an unref'd timer is runtime-specific.
 */
import { spawn, spawnSync } from "node:child_process";
import { createServer, type Server } from "node:http";
import { createInterface } from "node:readline";
import { create, toBinary } from "@bufbuild/protobuf";
import { afterEach, describe, expect, it } from "vitest";
import {
  REPO_ROOT,
  SDK_ROOT,
  loadContract,
  roleArgs,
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

describe("the approval role process under bun", () => {
  it.skipIf(!hasBun)(
    `exits within 2 s of stdin EOF with a stalled request, and never exports${hasBun ? "" : " (skipped: bun is not on PATH)"}`,
    async () => {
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
      const base = `http://127.0.0.1:${String(address.port)}`;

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
        await fetch(String(ready.probeLogUrl), {
          method: "POST",
          headers: { "content-type": "application/x-protobuf" },
          body: Buffer.from(
            encodeProbeLogExport({
              payloadType: EVENT_FILTER_PAYLOAD_TYPE,
              body: toBinary(EventFilterSchema, filter),
            }),
          ),
        });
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
});
