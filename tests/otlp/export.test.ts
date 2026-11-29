import { createServer, type IncomingMessage, type Server } from "node:http";
import { describe, it, expect, afterEach } from "vitest";
import type { SpanProcessor } from "@opentelemetry/sdk-trace-base";
import { Sensitivity } from "../../src/generated";
import { createProbeTracer } from "../../src/emission/otel-bridge";
import {
  probeSpanAttributes,
  SpanIdPredecessorError,
  type ProbeSpanFields,
} from "../../src/emission/span-to-event";

const fields: ProbeSpanFields = {
  eventId: "01f0c0ffee-charge",
  sequenceEpoch: 7n,
  sequenceNumber: 1n,
  schemaVersion: "sagashop-contract-v1",
  acknowledgedFilterEpoch: 1n,
  claimedSensitivity: Sensitivity.INTERNAL,
};

interface Captured {
  url: string | undefined;
  headers: IncomingMessage["headers"];
  body: Buffer;
}

describe("OTLP trace export", () => {
  const servers: Server[] = [];

  afterEach(async () => {
    await Promise.all(servers.splice(0).map((server) => close(server)));
  });

  it("sends Authorization: Bearer when a bearerToken is configured (#457)", async () => {
    const captured: Captured[] = [];
    const server = await listen(captured);
    servers.push(server);
    const probe = createProbeTracer({
      tracerName: "sagashop-payment",
      otlp: {
        sentinelBaseUrl: baseUrl(server),
        sourceHandle: "sagashop-payment",
        bearerToken: "probe-token",
      },
    });
    try {
      const span = probe.tracer.startSpan("sagashop.payment.charge.completed", {
        attributes: {
          ...probeSpanAttributes(fields),
          "sagashop.payment.status": "success",
          "sagashop.order.id": "order-1001",
        },
      });
      span.end();
      await probe.flush();
      expect(probe.exportRefusals()).toEqual([]);
    } finally {
      await probe.shutdown();
    }
    expect(captured).toHaveLength(1);
    expect(captured[0]?.headers.authorization).toBe("Bearer probe-token");
    expect(captured[0]?.headers["x-sentinel-source-handle"]).toBe(
      "sagashop-payment",
    );
  });

  it("refuses a blank bearerToken at construction", () => {
    expect(() =>
      createProbeTracer({
        tracerName: "sagashop-payment",
        otlp: {
          sentinelBaseUrl: "http://127.0.0.1:9",
          sourceHandle: "sagashop-payment",
          bearerToken: " ",
        },
      }),
    ).toThrow("bearerToken must not be blank");
  });

  it("posts protobuf to /v1/traces with x-sentinel-source-handle", async () => {
    const captured: Captured[] = [];
    const server = await listen(captured);
    servers.push(server);
    const probe = createProbeTracer({
      tracerName: "sagashop-payment",
      otlp: {
        sentinelBaseUrl: baseUrl(server),
        sourceHandle: "sagashop-payment",
      },
    });
    try {
      const span = probe.tracer.startSpan("sagashop.payment.charge.completed", {
        attributes: {
          ...probeSpanAttributes(fields),
          "sagashop.payment.status": "success",
          "sagashop.order.id": "order-1001",
        },
      });
      span.end();
      await probe.flush();
      expect(probe.exportRefusals()).toEqual([]);
    } finally {
      await probe.shutdown();
    }

    expect(captured).toHaveLength(1);
    const request = captured[0];
    expect(request?.url).toBe("/v1/traces");
    expect(request?.headers.authorization).toBeUndefined();
    expect(request?.headers["x-sentinel-source-handle"]).toBe(
      "sagashop-payment",
    );
    expect(request?.headers["content-type"]).toContain(
      "application/x-protobuf",
    );
    expect(request?.url).not.toContain("SentinelDecisionService");
    const body = request?.body ?? Buffer.alloc(0);
    expect(body[0]).not.toBe(0x7b);
    expect(body.includes(Buffer.from(fields.eventId))).toBe(true);
    expect(
      body.includes(Buffer.from("sagashop.payment.charge.completed")),
    ).toBe(true);
    expect(body.includes(Buffer.from("SENSITIVITY_INTERNAL"))).toBe(true);
  });

  it("does not export a predecessor that would fall back to a span id", async () => {
    const seen: string[] = [];
    const extra: SpanProcessor = {
      onStart() {},
      onEnd(span) {
        seen.push(span.name);
      },
      forceFlush() {
        return Promise.resolve();
      },
      shutdown() {
        return Promise.resolve();
      },
    };
    const captured: Captured[] = [];
    const server = await listen(captured);
    servers.push(server);
    const probe = createProbeTracer({
      tracerName: "sagashop-order",
      otlp: {
        sentinelBaseUrl: baseUrl(server),
        sourceHandle: "sagashop-order",
      },
      spanProcessors: [extra],
    });
    try {
      const span = probe.tracer.startSpan("sagashop.order.ship.requested", {
        attributes: probeSpanAttributes(fields),
        links: [
          {
            context: {
              traceId: "ab".repeat(16),
              spanId: "11".repeat(8),
              traceFlags: 1,
            },
          },
        ],
      });
      expect(() => span.end()).not.toThrow();
      await probe.flush();
    } finally {
      await probe.shutdown();
    }
    expect(seen).toEqual(["sagashop.order.ship.requested"]);
    expect(captured).toEqual([]);
    expect(probe.exportRefusals()[0]).toBeInstanceOf(SpanIdPredecessorError);
  });
});

function listen(captured: Captured[]): Promise<Server> {
  const server = createServer((request, response) => {
    const chunks: Buffer[] = [];
    request.on("data", (chunk: Buffer) => {
      chunks.push(chunk);
    });
    request.on("end", () => {
      captured.push({
        url: request.url,
        headers: request.headers,
        body: Buffer.concat(chunks),
      });
      response.writeHead(200, {
        "content-type": "application/x-protobuf",
        "content-length": "0",
      });
      response.end();
    });
  });
  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => resolve(server));
  });
}

function baseUrl(server: Server): string {
  const address = server.address();
  if (address === null || typeof address === "string") {
    throw new Error("test collector did not bind");
  }
  return `http://127.0.0.1:${String(address.port)}`;
}

function close(server: Server): Promise<void> {
  return new Promise((resolve, reject) => {
    server.close((error) => {
      if (error !== undefined) reject(error);
      else resolve();
    });
  });
}
