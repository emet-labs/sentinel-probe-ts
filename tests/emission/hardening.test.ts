/* eslint-disable @typescript-eslint/no-unsafe-type-assertion -- test doubles */
import { request as httpRequest } from "node:http";
import { ROOT_CONTEXT, trace } from "@opentelemetry/api";
import { describe, expect, it } from "vitest";
import { createProbeTracer } from "../../src/emission/otel-bridge";
import {
  ProbeDeliveryError,
  type AsyncExportOptions,
} from "../../src/emission/async-exporter";
import {
  createSequenceAllocator,
  type SequenceAllocator,
} from "../../src/emission/sequence";
import {
  probeSpanAttributes,
  SpanIdPredecessorError,
} from "../../src/emission/span-to-event";
import { Sensitivity } from "../../src/generated";
import { createSentinelProbe } from "../../src/probe";
import { ProtoReader } from "../../src/otlp/protobuf";
import { startVerdictLogReceiver } from "../../src/otlp/log-receiver";
import {
  extractParentEventId,
  injectParentEventId,
} from "../../src/propagation";

const E = 1_794_000_000_000n;
const clock = { nowUnixNanos: () => E * 1_000_000n };

interface Call {
  body: Uint8Array;
}

/** A scripted fetch: each reply is a Response, a thrown error, or a gate. */
function scriptedFetch(
  script: (call: number) => Response | Error | Promise<Response>,
) {
  const calls: Call[] = [];
  const fn = ((_url: string, init: RequestInit) => {
    calls.push({ body: init.body as Uint8Array });
    const out = script(calls.length);
    if (out instanceof Error) return Promise.reject(out);
    return Promise.resolve(out);
  }) as unknown as typeof fetch;
  return { fn, calls };
}

/** `ExportTraceServiceResponse { partial_success { rejected_spans, error_message } }`. */
function partialSuccessBody(rejected: number, text: string): Uint8Array {
  const encoded = new TextEncoder().encode(text);
  const inner = Uint8Array.from([
    0x08,
    rejected,
    0x12,
    encoded.length,
    ...encoded,
  ]);
  return Uint8Array.from([0x0a, inner.length, ...inner]);
}

const ok = () => new Response(null, { status: 200 });
const noSleep = () => Promise.resolve();

function attrs(eventId: string, parentEventId?: string) {
  const a = probeSpanAttributes({
    eventId,
    sequenceEpoch: 0n,
    sequenceNumber: 0n,
    schemaVersion: "v1",
    acknowledgedFilterEpoch: 0n,
    claimedSensitivity: Sensitivity.INTERNAL,
    ...(parentEventId === undefined ? {} : { parentEventId }),
  });
  delete a["sentinel.sequence.epoch"];
  delete a["sentinel.sequence.number"];
  return a;
}

function setup(
  exportOptions: AsyncExportOptions,
  extra: Partial<Parameters<typeof createProbeTracer>[0]> = {},
) {
  const allocator: SequenceAllocator = createSequenceAllocator({ clock });
  const errors: Error[] = [];
  const probe = createProbeTracer({
    tracerName: "t",
    otlp: { sentinelBaseUrl: "http://127.0.0.1:1", sourceHandle: "svc" },
    sequence: allocator,
    onError: (e) => errors.push(e),
    logger: () => {},
    export: { sleep: noSleep, ...exportOptions },
    ...extra,
  });
  return { allocator, errors, probe };
}

const remote = (isRemote: boolean) =>
  trace.setSpanContext(ROOT_CONTEXT, {
    traceId: "ab".repeat(16),
    spanId: "cd".repeat(8),
    traceFlags: 1,
    isRemote,
  });

/** Does any Span in an ExportTraceServiceRequest carry parent_span_id (field 4)? */
function hasParentSpanId(body: Uint8Array): boolean {
  let found = false;
  const walk = (buf: Uint8Array, path: number[]): void => {
    const r = new ProtoReader(buf);
    while (!r.eof()) {
      const { field, wire } = r.tag();
      if (wire !== 2) {
        r.skip(wire);
        continue;
      }
      const inner = r.bytes();
      if (path.length === 3 && field === 4 && inner.length > 0) found = true;
      if (
        (path.length === 0 && field === 1) ||
        (path.length === 1 && field === 2) ||
        (path.length === 2 && field === 2)
      ) {
        walk(inner, [...path, field]);
      }
    }
  };
  walk(body, []);
  return found;
}

describe("span-end path never throws", () => {
  it("a refused span does not throw out of span.end(); its slot is FAILED", async () => {
    const f = scriptedFetch(ok);
    const { allocator, errors, probe } = setup({ fetch: f.fn });
    // Foreign traceparent, no parent event id: refused by default.
    const span = probe.tracer.startSpan(
      "k",
      { attributes: attrs("e1") },
      remote(true),
    );
    expect(() => span.end()).not.toThrow();
    await probe.flush();
    expect(errors[0]).toBeInstanceOf(SpanIdPredecessorError);
    expect(f.calls).toHaveLength(0);
    expect(allocator.declaration()).toMatchObject({
      lastEmitted: 1n,
      completeThrough: 0n,
    });
    await probe.shutdown();
  });

  it("a throwing onError and logger do not reach host code", async () => {
    const f = scriptedFetch(ok);
    const { probe } = setup(
      { fetch: f.fn },
      {
        onError: () => {
          throw new Error("callback bug");
        },
        logger: () => {
          throw new Error("logger bug");
        },
      },
    );
    const span = probe.tracer.startSpan(
      "k",
      { attributes: attrs("e1") },
      remote(true),
    );
    expect(() => span.end()).not.toThrow();
    await probe.shutdown();
  });

  it("an unexpected failure inside onEnd is contained and FAILs the slot", async () => {
    const f = scriptedFetch(ok);
    const { allocator, errors, probe } = setup({ fetch: f.fn });
    const span = probe.tracer.startSpan("k", { attributes: attrs("e1") });
    // Poison the span so the serializer throws.
    Object.defineProperty(span, "resource", {
      get() {
        throw new Error("boom");
      },
    });
    expect(() => span.end()).not.toThrow();
    await probe.flush();
    expect(errors).toHaveLength(1);
    expect(errors[0]?.message).toBe("boom");
    expect(allocator.declaration().completeThrough).toBe(0n);
  });
});

describe("allowUnattributedRemoteParent", () => {
  it("exports a root: no parent span id on the wire, host span untouched", async () => {
    const f = scriptedFetch(ok);
    const { allocator, errors, probe } = setup(
      { fetch: f.fn },
      { allowUnattributedRemoteParent: true },
    );
    const span = probe.tracer.startSpan(
      "k",
      { attributes: attrs("e1") },
      remote(true),
    );
    span.end();
    await probe.flush();
    expect(errors).toEqual([]);
    expect(f.calls).toHaveLength(1);
    expect(hasParentSpanId(f.calls[0]!.body)).toBe(false);
    expect(
      (span as unknown as { parentSpanContext?: unknown }).parentSpanContext,
    ).toBeDefined();
    expect(allocator.declaration().completeThrough).toBe(1n);
  });

  it("control: a parent span id is on the wire when the parent Event id is named", async () => {
    const f = scriptedFetch(ok);
    const { probe } = setup(
      { fetch: f.fn },
      { allowUnattributedRemoteParent: true },
    );
    probe.tracer
      .startSpan("k", { attributes: attrs("e2", "parent-event") }, remote(true))
      .end();
    await probe.flush();
    expect(hasParentSpanId(f.calls[0]!.body)).toBe(true);
  });

  it("still refuses a local parent without an Event id", async () => {
    const f = scriptedFetch(ok);
    const { errors, probe } = setup(
      { fetch: f.fn },
      { allowUnattributedRemoteParent: true },
    );
    probe.tracer
      .startSpan("k", { attributes: attrs("e1") }, remote(false))
      .end();
    await probe.flush();
    expect(errors[0]).toBeInstanceOf(SpanIdPredecessorError);
    expect(f.calls).toHaveLength(0);
  });
});

describe("bounded async exporter", () => {
  it("span.end() does not wait for the network", async () => {
    let release: (r: Response) => void = () => {};
    const f = scriptedFetch(
      () => new Promise<Response>((resolve) => (release = resolve)),
    );
    const { allocator, probe } = setup({ fetch: f.fn });
    probe.tracer.startSpan("k", { attributes: attrs("e1") }).end();
    expect(allocator.declaration().completeThrough).toBe(0n);
    const flushed = probe.flush();
    await new Promise((r) => setTimeout(r, 10));
    expect(allocator.declaration().completeThrough).toBe(0n);
    release(ok());
    await flushed;
    expect(allocator.declaration().completeThrough).toBe(1n);
  });

  it("overflow drops the newest Event and marks its slot FAILED", async () => {
    const f = scriptedFetch(ok);
    const { allocator, errors, probe } = setup({ fetch: f.fn, queueSize: 2 });
    for (const id of ["e1", "e2", "e3"]) {
      probe.tracer.startSpan("k", { attributes: attrs(id) }).end();
    }
    await probe.flush();
    expect(errors).toHaveLength(1);
    expect(errors[0]).toMatchObject({ kind: "queue-overflow" });
    expect(f.calls).toHaveLength(1);
    // Slots 1 and 2 exported, 3 failed: nothing falsely complete past 2.
    expect(allocator.declaration()).toMatchObject({
      lastEmitted: 3n,
      completeThrough: 2n,
    });
  });

  it("retries transport errors with backoff, then succeeds", async () => {
    const sleeps: number[] = [];
    const f = scriptedFetch((n) =>
      n < 3 ? new TypeError("fetch failed") : ok(),
    );
    const { allocator, errors, probe } = setup({
      fetch: f.fn,
      sleep: (ms) => {
        sleeps.push(ms);
        return Promise.resolve();
      },
    });
    probe.tracer.startSpan("k", { attributes: attrs("e1") }).end();
    await probe.flush();
    expect(f.calls).toHaveLength(3);
    expect(sleeps).toHaveLength(2);
    expect(sleeps[1]!).toBeGreaterThan(sleeps[0]! * 0.9);
    expect(errors).toEqual([]);
    expect(allocator.declaration().completeThrough).toBe(1n);
  });

  it.each([408, 425, 429, 500, 502, 503, 504])(
    "retries HTTP %i, then succeeds",
    async (status) => {
      const f = scriptedFetch((n) =>
        n < 3 ? new Response("later", { status }) : ok(),
      );
      const { allocator, errors, probe } = setup({
        fetch: f.fn,
        sleep: noSleep,
      });
      probe.tracer.startSpan("k", { attributes: attrs("e1") }).end();
      await probe.flush();
      expect(f.calls).toHaveLength(3);
      expect(errors).toEqual([]);
      expect(allocator.declaration().completeThrough).toBe(1n);
    },
  );

  it.each([400, 401, 403, 404, 409, 413, 422])(
    "treats HTTP %i as final",
    async (status) => {
      const f = scriptedFetch(() => new Response("no", { status }));
      const { allocator, errors, probe } = setup({
        fetch: f.fn,
        sleep: noSleep,
      });
      probe.tracer.startSpan("k", { attributes: attrs("e1") }).end();
      await probe.flush();
      expect(f.calls).toHaveLength(1);
      expect(errors[0]).toMatchObject({ kind: "http" });
      expect(allocator.declaration().completeThrough).toBe(0n);
    },
  );

  it("marks the slot FAILED when a retryable status outlasts the attempts", async () => {
    const f = scriptedFetch(() => new Response("busy", { status: 503 }));
    const { allocator, errors, probe } = setup({
      fetch: f.fn,
      sleep: noSleep,
      maxAttempts: 3,
    });
    probe.tracer.startSpan("k", { attributes: attrs("e1") }).end();
    probe.tracer.startSpan("k", { attributes: attrs("e2") }).end();
    await probe.flush();
    // One POST sequence for the batch, not a per-Event resend after exhaustion.
    expect(f.calls).toHaveLength(3);
    expect(errors[0]).toMatchObject({ kind: "http", details: { status: 503 } });
    expect(allocator.declaration().completeThrough).toBe(0n);
  });

  it("honors Retry-After on 429 and 503, capped at the backoff cap", async () => {
    const sleeps: number[] = [];
    const f = scriptedFetch((n) =>
      n === 1
        ? new Response("slow", { status: 429, headers: { "retry-after": "2" } })
        : n === 2
          ? new Response("slow", {
              status: 503,
              headers: { "retry-after": "3600" },
            })
          : ok(),
    );
    const { errors, probe } = setup({
      fetch: f.fn,
      maxBackoffMs: 5000,
      sleep: (ms) => {
        sleeps.push(ms);
        return Promise.resolve();
      },
    });
    probe.tracer.startSpan("k", { attributes: attrs("e1") }).end();
    await probe.flush();
    expect(errors).toEqual([]);
    expect(sleeps).toEqual([2000, 5000]);
  });

  it("ignores Retry-After on other statuses", async () => {
    const sleeps: number[] = [];
    const f = scriptedFetch((n) =>
      n === 1
        ? new Response("x", { status: 500, headers: { "retry-after": "4" } })
        : ok(),
    );
    const { probe } = setup({
      fetch: f.fn,
      sleep: (ms) => {
        sleeps.push(ms);
        return Promise.resolve();
      },
    });
    probe.tracer.startSpan("k", { attributes: attrs("e1") }).end();
    await probe.flush();
    expect(sleeps).toHaveLength(1);
    expect(sleeps[0]!).toBeLessThanOrEqual(100);
  });

  it("marks the slot FAILED after N transport attempts", async () => {
    const f = scriptedFetch(() => new TypeError("fetch failed"));
    const { allocator, errors, probe } = setup({ fetch: f.fn, maxAttempts: 3 });
    probe.tracer.startSpan("k", { attributes: attrs("e1") }).end();
    await probe.flush();
    expect(f.calls).toHaveLength(3);
    expect(errors[0]).toMatchObject({ kind: "transport" });
    expect(allocator.declaration().completeThrough).toBe(0n);
  });

  it("does not retry an HTTP refusal, and surfaces the response body", async () => {
    const f = scriptedFetch(
      () =>
        new Response("parent span id without parent event id", { status: 400 }),
    );
    const { allocator, errors, probe } = setup({ fetch: f.fn });
    probe.tracer.startSpan("k", { attributes: attrs("e1") }).end();
    await probe.flush();
    expect(f.calls).toHaveLength(1);
    const error = errors[0] as ProbeDeliveryError;
    expect(error.kind).toBe("http");
    expect(error.details.status).toBe(400);
    expect(error.message).toContain("parent span id without parent event id");
    expect(allocator.declaration().completeThrough).toBe(0n);
  });

  it.each(["evidence_conflict", "identity_conflict"])(
    "a refused duplicate Event id (%s) keeps the slot FAILED and is not retried",
    async (kind) => {
      const f = scriptedFetch((n) =>
        n === 2
          ? new Response(
              partialSuccessBody(1, `append_events conflicted: ${kind}`),
            )
          : ok(),
      );
      const { allocator, errors, probe } = setup({
        fetch: f.fn,
        maxBatchSize: 1,
      });
      probe.tracer.startSpan("k", { attributes: attrs("e1") }).end();
      await probe.flush();
      probe.tracer.startSpan("k", { attributes: attrs("e1") }).end(); // slot 2
      probe.tracer.startSpan("k", { attributes: attrs("e2") }).end(); // slot 3
      await probe.flush();
      expect(f.calls).toHaveLength(3); // no retry for the refusal
      expect(errors).toHaveLength(1);
      expect(errors[0]).toMatchObject({ kind: "duplicate-event-id" });
      // Slots 1 and 3 exported, slot 2 FAILED: complete_through stops at 1.
      expect(allocator.declaration()).toMatchObject({
        lastEmitted: 3n,
        completeThrough: 1n,
      });
      await probe.flush();
      expect(f.calls).toHaveLength(3);
    },
  );

  it("slot_conflict also stays FAILED, as a plain rejection", async () => {
    const f = scriptedFetch(
      () =>
        new Response(
          partialSuccessBody(1, "append_events conflicted: slot_conflict"),
        ),
    );
    const { allocator, errors, probe } = setup({ fetch: f.fn });
    probe.tracer.startSpan("k", { attributes: attrs("e1") }).end();
    await probe.flush();
    expect(f.calls).toHaveLength(1);
    expect(errors[0]).toMatchObject({ kind: "rejected" });
    expect(allocator.declaration().completeThrough).toBe(0n);
  });

  it("isolates one refused Event from its batch", async () => {
    // Batch POST is refused; the one-by-one resend refuses only the second.
    const f = scriptedFetch((n) =>
      n === 1 || n === 3 ? new Response("bad", { status: 400 }) : ok(),
    );
    const { allocator, probe } = setup({ fetch: f.fn });
    probe.tracer.startSpan("k", { attributes: attrs("e1") }).end();
    probe.tracer.startSpan("k", { attributes: attrs("e2") }).end();
    await probe.flush();
    expect(f.calls).toHaveLength(3);
    expect(allocator.declaration().completeThrough).toBe(1n);
  });

  it("flush timeout marks queued Events FAILED instead of hanging", async () => {
    const f = scriptedFetch(() => new Promise<Response>(() => {}));
    const { allocator, errors, probe } = setup({
      fetch: f.fn,
      flushTimeoutMs: 20,
      maxBatchSize: 1,
    });
    probe.tracer.startSpan("k", { attributes: attrs("e1") }).end();
    probe.tracer.startSpan("k", { attributes: attrs("e2") }).end();
    await probe.flush();
    expect(
      errors.some((e) => (e as ProbeDeliveryError).kind === "flush-timeout"),
    ).toBe(true);
    expect(allocator.declaration().completeThrough).toBe(0n);
  });

  it("shutdown flushes in-flight Events before the final heartbeat", async () => {
    const f = scriptedFetch(
      () =>
        new Promise<Response>((resolve) => setTimeout(() => resolve(ok()), 30)),
    );
    const signals: { completeThrough: bigint; lastEmitted: bigint }[] = [];
    const probe = await createSentinelProbe({
      sentinelBaseUrl: "http://127.0.0.1:1",
      sourceHandle: "svc",
      schemaVersion: "v1",
      heartbeatIntervalMs: 0,
      export: { fetch: f.fn },
      completenessExporter: {
        export(signal) {
          signals.push({
            completeThrough: signal.completeThrough,
            lastEmitted: signal.lastEmitted,
          });
          return Promise.resolve({ accepted: true, status: 200, body: "" });
        },
      },
    });
    probe.startEvent("k").span.end();
    await probe.shutdown();
    const last = signals.at(-1);
    expect(last?.lastEmitted).toBe(1n);
    expect(last?.completeThrough).toBe(1n);
  });
});

describe("parent Event id propagation", () => {
  it("round-trips through a plain header object, case-insensitively", () => {
    const carrier: Record<string, string> = {};
    injectParentEventId(carrier, "ev-1");
    expect(carrier).toEqual({ "x-sentinel-parent-event-id": "ev-1" });
    expect(extractParentEventId({ "X-Sentinel-Parent-Event-Id": "ev-1" })).toBe(
      "ev-1",
    );
    expect(
      extractParentEventId({ "x-sentinel-parent-event-id": ["a", "b"] }),
    ).toBe("a");
  });

  it("works with fetch Headers", () => {
    const headers = new Headers();
    injectParentEventId(headers, "ev-2");
    expect(extractParentEventId(headers)).toBe("ev-2");
  });

  it("falls back to the tracestate sentinel entry", () => {
    expect(
      extractParentEventId({ tracestate: "vendor=x,sentinel=ev-3,o=1" }),
    ).toBe("ev-3");
    expect(
      extractParentEventId({ tracestate: ["vendor=x", "sentinel=ev-4"] }),
    ).toBe("ev-4");
    expect(extractParentEventId({ tracestate: "vendor=x" })).toBeUndefined();
  });

  it("prefers the header and ignores blanks", () => {
    expect(
      extractParentEventId({
        "x-sentinel-parent-event-id": "hdr",
        tracestate: "sentinel=ts",
      }),
    ).toBe("hdr");
    expect(
      extractParentEventId({ "x-sentinel-parent-event-id": "  " }),
    ).toBeUndefined();
    const carrier: Record<string, string> = {};
    injectParentEventId(carrier, " ");
    expect(carrier).toEqual({});
  });
});

describe("log receiver bind address", () => {
  function get(port: number, host: string): Promise<number> {
    return new Promise((resolve, reject) => {
      const req = httpRequest(
        { host, port, path: "/v1/logs", method: "POST" },
        (res) => {
          res.resume();
          resolve(res.statusCode ?? 0);
        },
      );
      req.on("error", reject);
      req.end();
    });
  }

  it("defaults to loopback", async () => {
    const receiver = await startVerdictLogReceiver({});
    try {
      expect(receiver.url.startsWith("http://127.0.0.1:")).toBe(true);
    } finally {
      await receiver.close();
    }
  });

  it("binds a wildcard host when asked", async () => {
    const receiver = await startVerdictLogReceiver({
      host: "0.0.0.0",
      port: 0,
    });
    try {
      expect(await get(receiver.port, "127.0.0.1")).toBeGreaterThan(0);
      expect(receiver.url.startsWith("http://127.0.0.1:")).toBe(true);
    } finally {
      await receiver.close();
    }
  });
});
