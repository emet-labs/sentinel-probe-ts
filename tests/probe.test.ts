import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { createServer, type Server } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { createSentinelProbe } from "../src/probe";
import type { CompletenessExporter } from "../src/otlp/completeness-exporter";
import type { ProducerCompletenessSignal } from "../src/generated";

const servers: Server[] = [];
afterEach(async () => {
  await Promise.all(
    servers
      .splice(0)
      .map(
        (server) =>
          new Promise<void>((resolve) => server.close(() => resolve())),
      ),
  );
});

async function fakeSentinel(
  status: number,
): Promise<{ url: string; hits: () => number }> {
  let hits = 0;
  const server = createServer((request, response) => {
    request.resume();
    request.on("end", () => {
      hits += 1;
      response.writeHead(status, { "content-type": "application/x-protobuf" });
      response.end();
    });
  });
  servers.push(server);
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (address === null || typeof address === "string")
    throw new Error("no port");
  return { url: `http://127.0.0.1:${String(address.port)}`, hits: () => hits };
}

function capture(): {
  exporter: CompletenessExporter;
  signals: ProducerCompletenessSignal[];
} {
  const signals: ProducerCompletenessSignal[] = [];
  return {
    signals,
    exporter: {
      export(signal) {
        signals.push(signal);
        return Promise.resolve({ accepted: true, status: 200, body: "" });
      },
    },
  };
}

describe("createSentinelProbe", () => {
  it("presents the bearer token on the Event export and the completeness heartbeat (#457)", async () => {
    const seen: [string, string | undefined][] = [];
    const server = createServer((request, response) => {
      request.resume();
      request.on("end", () => {
        seen.push([request.url ?? "", request.headers.authorization]);
        response.writeHead(200, { "content-type": "application/x-protobuf" });
        response.end();
      });
    });
    servers.push(server);
    await new Promise<void>((resolve) =>
      server.listen(0, "127.0.0.1", resolve),
    );
    const address = server.address();
    if (address === null || typeof address === "string")
      throw new Error("no port");
    const probe = await createSentinelProbe({
      sentinelBaseUrl: `http://127.0.0.1:${String(address.port)}`,
      bearerToken: "probe-secret",
      sourceHandle: "svc",
      schemaVersion: "v1",
      heartbeatIntervalMs: 0,
      export: { maxBatchSize: 1 },
    });
    probe.startEvent("thing.requested").span.end();
    await probe.flush();
    await probe.heartbeat?.report();
    await probe.shutdown();
    expect(new Set(seen.map(([path]) => path))).toEqual(
      new Set(["/v1/traces", "/v1/logs"]),
    );
    expect(seen.map(([, authorization]) => authorization)).toEqual(
      seen.map(() => "Bearer probe-secret"),
    );
  });

  it("stamps the contract, allocates sequence and closes complete_through", async () => {
    const sentinel = await fakeSentinel(200);
    const { exporter, signals } = capture();
    const probe = await createSentinelProbe({
      sentinelBaseUrl: sentinel.url,
      sourceHandle: "svc",
      schemaVersion: "v1",
      heartbeatIntervalMs: 0,
      completenessExporter: exporter,
      export: { maxBatchSize: 1 },
    });
    const first = probe.startEvent("thing.requested", { attributes: { a: 1 } });
    first.span.end();
    const second = probe.startEvent("thing.completed", {
      parentEventId: first.eventId,
    });
    second.span.end();
    await probe.flush();
    expect(sentinel.hits()).toBe(2);
    const [report] = (await probe.heartbeat?.report()) ?? [];
    expect(report?.lastEmitted).toBe(2n);
    expect(report?.completeThrough).toBe(2n);
    expect(first.eventId).not.toBe(second.eventId);
    await probe.shutdown();
    expect(signals.length).toBeGreaterThanOrEqual(1);
  });

  it("does not advance complete_through past a failed export", async () => {
    const sentinel = await fakeSentinel(500);
    const { exporter } = capture();
    const errors: Error[] = [];
    const probe = await createSentinelProbe({
      sentinelBaseUrl: sentinel.url,
      sourceHandle: "svc",
      schemaVersion: "v1",
      heartbeatIntervalMs: 0,
      completenessExporter: exporter,
      onError: (error) => errors.push(error),
      logger: () => {},
    });
    probe.startEvent("thing.requested").span.end();
    await probe.flush();
    expect(errors).toHaveLength(1);
    expect(errors[0]).toMatchObject({ kind: "http", details: { status: 500 } });
    const [report] = (await probe.heartbeat?.report()) ?? [];
    expect(report?.lastEmitted).toBe(1n);
    expect(report?.completeThrough).toBe(0n);
    await probe.shutdown();
  });

  it("starts a receiver that owns the Filter store when asked", async () => {
    const sentinel = await fakeSentinel(200);
    const probe = await createSentinelProbe({
      sentinelBaseUrl: sentinel.url,
      sourceHandle: "svc",
      schemaVersion: "v1",
      heartbeatIntervalMs: 0,
      receiver: true,
      completenessExporter: capture().exporter,
    });
    expect(probe.receiver?.filterStore()).toBe(probe.filterStore);
    await probe.shutdown();
  });
});

describe("createSentinelProbe without a Sentinel URL", () => {
  it("sends nothing and declares nothing, but Events reach the processors", async () => {
    const seen: string[] = [];
    const probe = await createSentinelProbe({
      sourceHandle: "svc",
      schemaVersion: "v1",
      spanProcessors: [
        {
          onStart() {},
          onEnd(span) {
            seen.push(span.name);
          },
          forceFlush: () => Promise.resolve(),
          shutdown: () => Promise.resolve(),
        },
      ],
    });
    probe.startEvent("thing.requested").span.end();
    await probe.flush();
    expect(seen).toEqual(["thing.requested"]);
    expect(probe.heartbeat).toBeUndefined();
    await probe.shutdown();
  });
});

describe("epochStateFile (EME-490)", () => {
  async function run(
    url: string,
    file: string,
    accepted: boolean,
  ): Promise<{ epoch: bigint; predecessor: bigint | undefined }> {
    const probe = await createSentinelProbe({
      sentinelBaseUrl: url,
      sourceHandle: "svc",
      schemaVersion: "v1",
      heartbeatIntervalMs: 0,
      epochStateFile: file,
      completenessExporter: {
        export: () =>
          Promise.resolve({
            accepted,
            status: accepted ? 200 : 503,
            body: "",
          }),
      },
    });
    probe.startEvent("tool.requested").span.end();
    await probe.flush();
    const { epoch, predecessorEpoch } = probe.sequence.declaration();
    await probe.shutdown();
    return { epoch, predecessor: predecessorEpoch };
  }

  it("carries an accepted sealed epoch into the next run, once", async () => {
    const directory = mkdtempSync(join(tmpdir(), "sentinel-epoch-"));
    try {
      const file = join(directory, "epoch");
      const { url } = await fakeSentinel(200);

      const first = await run(url, file, true);
      expect(first.predecessor).toBeUndefined();
      expect(existsSync(file)).toBe(true);

      // Sentinel refuses the next run's close: nothing is left to claim.
      const second = await run(url, file, false);
      expect(second.predecessor).toBe(first.epoch);
      expect(second.epoch > first.epoch).toBe(true);
      expect(existsSync(file)).toBe(false);

      const third = await run(url, file, true);
      expect(third.predecessor).toBeUndefined();
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });
});
