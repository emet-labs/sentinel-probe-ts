import { readFileSync } from "node:fs";
import { createServer, type Server } from "node:http";
import { create } from "@bufbuild/protobuf";
import { diag } from "@opentelemetry/api";
import type { ReadableSpan } from "@opentelemetry/sdk-trace-base";
import { afterEach, describe, expect, it } from "vitest";
import { z } from "zod";
import { createFilterStore } from "../../src/client/filter-store";
import { createProbeTracer } from "../../src/emission/otel-bridge";
import {
  createSequenceAllocator,
  type SequenceAllocator,
} from "../../src/emission/sequence";
import { probeSpanAttributes } from "../../src/emission/span-to-event";
import {
  DeliveryMode,
  EventFilterSchema,
  EventMatchSchema,
  Sensitivity,
  SpecificationFilterSchema,
} from "../../src/generated";

const E = 1_794_000_000_000n;
const CHARGE = "sagashop.payment.charge.completed";

interface Reply {
  status: number;
  body?: string;
}

/** A fake Sentinel on 127.0.0.1 answering each trace export with the next reply. */
async function fakeSentinel(replies: Reply[]): Promise<{
  server: Server;
  url: string;
  received: Buffer[];
}> {
  const received: Buffer[] = [];
  const server = createServer((request, response) => {
    const chunks: Buffer[] = [];
    request.on("data", (chunk: Buffer) => chunks.push(chunk));
    request.on("end", () => {
      received.push(Buffer.concat(chunks));
      const reply = replies.shift() ?? { status: 200 };
      const body = Buffer.from(reply.body ?? "", "hex");
      response.writeHead(reply.status, {
        "content-type": "application/x-protobuf",
        "content-length": String(body.length),
      });
      response.end(body);
    });
  });
  await new Promise<void>((resolve) =>
    server.listen(0, "127.0.0.1", () => resolve()),
  );
  const address = server.address();
  if (address === null || typeof address === "string") {
    throw new Error("fake Sentinel did not bind");
  }
  return { server, url: `http://127.0.0.1:${String(address.port)}`, received };
}

function manualClock(ms: bigint) {
  return {
    nowUnixNanos(): bigint {
      return ms * 1_000_000n;
    },
  };
}

function isReadable(span: unknown): span is ReadableSpan {
  return typeof span === "object" && span !== null && "attributes" in span;
}

/** The #398 attributes a host sets, without the sequence pair. */
function hostAttributes(eventId: string) {
  const attributes = probeSpanAttributes({
    eventId,
    sequenceEpoch: 0n,
    sequenceNumber: 0n,
    schemaVersion: "sagashop-contract-v1",
    acknowledgedFilterEpoch: 0n,
    claimedSensitivity: Sensitivity.INTERNAL,
  });
  delete attributes["sentinel.sequence.epoch"];
  delete attributes["sentinel.sequence.number"];
  return attributes;
}

describe("OTel bridge with a sequence allocator", () => {
  const servers: Server[] = [];

  it("taps the OTel exporter version it was written against", () => {
    // The tap relies on otlp-export-delegate calling deserializeResponse and
    // then the export callback in one promise handler. Re-check it, and the
    // tests below, before moving these packages.
    for (const name of ["otlp-exporter-base", "otlp-transformer"]) {
      const manifest = z
        .object({ version: z.string() })
        .parse(
          JSON.parse(
            readFileSync(
              new URL(
                `../../node_modules/@opentelemetry/${name}/package.json`,
                import.meta.url,
              ),
              "utf8",
            ),
          ),
        );
      expect(manifest.version, name).toBe("0.221.0");
    }
  });
  afterEach(async () => {
    diag.disable();
    await Promise.all(
      servers.splice(0).map(
        (server) =>
          new Promise<void>((resolve) => {
            server.close(() => resolve());
          }),
      ),
    );
  });

  async function emit(
    replies: Reply[],
    allocator: SequenceAllocator,
    spans: (tracer: ReturnType<typeof createProbeTracer>) => void,
    filterStore = createFilterStore(),
  ) {
    const sentinel = await fakeSentinel(replies);
    servers.push(sentinel.server);
    const probe = createProbeTracer({
      tracerName: "sagashop-payment",
      otlp: { sentinelBaseUrl: sentinel.url, sourceHandle: "sagashop-payment" },
      sequence: allocator,
      filterStore,
      export: { maxBatchSize: 1 },
      logger: () => {},
    });
    try {
      spans(probe);
      await probe.flush();
    } finally {
      await probe.shutdown();
    }
    return { probe, received: sentinel.received };
  }

  it("stamps the slot at start and marks it exported on 200 with no rejection", async () => {
    const allocator = createSequenceAllocator({ clock: manualClock(E) });
    const { received } = await emit([{ status: 200 }], allocator, (probe) => {
      const span = probe.tracer.startSpan(CHARGE, {
        attributes: hostAttributes("charge-1"),
      });
      if (!isReadable(span)) throw new Error("the SDK span is readable");
      expect(span.attributes["sentinel.sequence.epoch"]).toBe(Number(E));
      expect(span.attributes["sentinel.sequence.number"]).toBe(1);
      span.end();
    });
    expect(received).toHaveLength(1);
    expect(allocator.declaration()).toMatchObject({
      epoch: E,
      lastEmitted: 1n,
      completeThrough: 1n,
    });
  });

  it("marks failed on 200 with rejected spans", async () => {
    const allocator = createSequenceAllocator({ clock: manualClock(E) });
    await emit(
      // partial_success { rejected_spans: 1 }, then a clean 200.
      [{ status: 200, body: "0a020801" }, { status: 200 }],
      allocator,
      (probe) => {
        probe.tracer
          .startSpan(CHARGE, { attributes: hostAttributes("charge-1") })
          .end();
      },
    );
    expect(allocator.declaration()).toMatchObject({
      lastEmitted: 1n,
      completeThrough: 0n,
    });
    // FAILED, not lost: a host re-export that succeeds releases the prefix.
    allocator.markExported({ epoch: E, number: 1n });
    expect(allocator.declaration().completeThrough).toBe(1n);
  });

  it("marks failed on 500 and on an undecodable 200 body", async () => {
    const allocator = createSequenceAllocator({ clock: manualClock(E) });
    await emit(
      [{ status: 500 }, { status: 200, body: "0a0508" }, { status: 200 }],
      allocator,
      (probe) => {
        for (const id of ["charge-1", "charge-2", "charge-3"]) {
          probe.tracer
            .startSpan(CHARGE, { attributes: hostAttributes(id) })
            .end();
        }
      },
    );
    expect(allocator.declaration()).toMatchObject({
      lastEmitted: 3n,
      completeThrough: 0n,
    });
    allocator.markExported({ epoch: E, number: 1n });
    allocator.markExported({ epoch: E, number: 2n });
    expect(allocator.declaration().completeThrough).toBe(3n);
  });

  it("counts every hook entry as an attempt, a failed one included (C1)", async () => {
    const allocator = createSequenceAllocator({ clock: manualClock(E) });
    const failing: SequenceAllocator = {
      ...allocator,
      allocate() {
        throw new Error("allocation failed after the attempt was counted");
      },
    };
    const { probe } = await emit([{ status: 200 }], failing, (tracer) => {
      expect(() =>
        tracer.tracer.startSpan(CHARGE, {
          attributes: hostAttributes("charge-1"),
        }),
      ).not.toThrow();
    });
    expect(probe).toBeDefined();
    expect(allocator.declaration()).toMatchObject({
      lastEmitted: 0n,
      attempted: 1n,
    });
  });

  it("does not count an attempt for a span that carries its own slot", async () => {
    const allocator = createSequenceAllocator({ clock: manualClock(E) });
    const reserved = allocator.allocate();
    await emit([{ status: 200 }], allocator, (probe) => {
      probe.tracer
        .startSpan(CHARGE, {
          attributes: {
            ...hostAttributes("charge-1"),
            "sentinel.sequence.epoch": Number(reserved.epoch),
            "sentinel.sequence.number": Number(reserved.number),
          },
        })
        .end();
    });
    expect(allocator.declaration().attempted).toBe(0n);
  });

  it("leaves a host-stamped slot alone and marks it", async () => {
    const allocator = createSequenceAllocator({ clock: manualClock(E) });
    const reserved = allocator.allocate();
    await emit([{ status: 200 }], allocator, (probe) => {
      probe.tracer
        .startSpan(CHARGE, {
          attributes: {
            ...hostAttributes("charge-1"),
            "sentinel.sequence.epoch": Number(reserved.epoch),
            "sentinel.sequence.number": Number(reserved.number),
          },
        })
        .end();
    });
    expect(allocator.highestAllocated()).toBe(1n);
    expect(allocator.declaration().completeThrough).toBe(1n);
  });

  it("marks a client-side refusal failed and posts nothing", async () => {
    const allocator = createSequenceAllocator({ clock: manualClock(E) });
    const { received } = await emit([], allocator, (probe) => {
      const attributes = hostAttributes("charge-1");
      delete attributes["sentinel.event.id"];
      const span = probe.tracer.startSpan(CHARGE, { attributes });
      expect(() => span.end()).not.toThrow();
    });
    expect(received).toHaveLength(0);
    expect(allocator.declaration()).toMatchObject({
      lastEmitted: 1n,
      completeThrough: 0n,
      filtered: [],
    });
    allocator.markExported({ epoch: E, number: 1n });
    expect(allocator.declaration().completeThrough).toBe(1n);
  });

  it("marks a Filter drop filtered with the Filter's epoch", async () => {
    const allocator = createSequenceAllocator({ clock: manualClock(E) });
    const filterStore = createFilterStore(
      create(EventFilterSchema, {
        epoch: 4n,
        specifications: [
          create(SpecificationFilterSchema, {
            specificationId: "sagashop.p4.ship-requires-prior-charge",
            specificationVersion: "v1",
            eventMatch: create(EventMatchSchema, {
              eventKinds: ["sagashop.order.ship.requested"],
              projectedAttributeKeys: [],
              deliveryMode: DeliveryMode.SHIP_ASYNC,
            }),
          }),
        ],
      }),
    );
    const { received } = await emit(
      [],
      allocator,
      (probe) => {
        probe.tracer
          .startSpan(CHARGE, { attributes: hostAttributes("charge-1") })
          .end();
      },
      filterStore,
    );
    expect(received).toHaveLength(0);
    expect(allocator.declaration()).toMatchObject({
      lastEmitted: 1n,
      completeThrough: 0n,
      filtered: [{ first: 1n, last: 1n, filterEpoch: 4n }],
    });
  });
});
