import { createServer, type Server } from "node:http";
import { afterEach, describe, expect, it } from "vitest";
import {
  EvaluationNotSettled,
  evaluationSettled,
} from "../../demo/evaluation-queue";

// A fake GET /v1/evaluations/queue on 127.0.0.1:0 (#454): each read answers
// the next body from `answers`, repeating the last one.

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

function queue(requested: number, completed: number) {
  return {
    requested,
    completed,
    idle: completed >= requested,
    passes: completed,
    coalesced: 0,
    failed_passes: 0,
    pushes: { sent: 0, failed: 0, unchanged: 0, owed: 0 },
  };
}

async function fakeQueue(
  answers: Array<{ status: number; body: unknown }>,
): Promise<{ base: string; reads: () => number }> {
  let reads = 0;
  const server = createServer((request, response) => {
    if (request.url !== "/v1/evaluations/queue" || request.method !== "GET") {
      response.writeHead(404);
      response.end();
      return;
    }
    const answer = answers[Math.min(reads, answers.length - 1)];
    reads += 1;
    response.writeHead(answer?.status ?? 500, {
      "content-type": "application/json",
    });
    response.end(JSON.stringify(answer?.body ?? {}));
  });
  servers.push(server);
  await new Promise<void>((resolve) => {
    server.listen(0, "127.0.0.1", () => resolve());
  });
  const address = server.address();
  if (address === null || typeof address === "string") {
    throw new Error("no port");
  }
  return {
    base: `http://127.0.0.1:${String(address.port)}`,
    reads: () => reads,
  };
}

describe("evaluationSettled (#454)", () => {
  it("waits until completed reaches the requested count it first read", async () => {
    const fake = await fakeQueue([
      { status: 200, body: queue(3, 1) },
      { status: 200, body: queue(4, 2) },
      { status: 200, body: queue(5, 3) },
    ]);
    const settled = await evaluationSettled(fake.base, { pollMs: 1 });
    // A request made after the first read (4, then 5) is not waited for.
    expect(settled.completed).toBe(3);
    expect(fake.reads()).toBe(3);
  });

  it("resolves on the first read when nothing is outstanding", async () => {
    const fake = await fakeQueue([{ status: 200, body: queue(0, 0) }]);
    const settled = await evaluationSettled(fake.base);
    expect(settled.idle).toBe(true);
    expect(fake.reads()).toBe(1);
  });

  it("refuses a failing route and a malformed body", async () => {
    const failing = await fakeQueue([{ status: 503, body: {} }]);
    await expect(evaluationSettled(failing.base)).rejects.toThrow(
      EvaluationNotSettled,
    );
    const malformed = await fakeQueue([
      { status: 200, body: { ...queue(1, 0), completed: "1" } },
    ]);
    await expect(evaluationSettled(malformed.base)).rejects.toThrow(
      /completed is not a count/,
    );
  });

  it("gives up at the deadline instead of hanging", async () => {
    const fake = await fakeQueue([{ status: 200, body: queue(2, 1) }]);
    await expect(
      evaluationSettled(fake.base, { deadlineMs: 0, pollMs: 1 }),
    ).rejects.toThrow(/did not settle within 0 ms: completed 1 of 2/);
  });
});
