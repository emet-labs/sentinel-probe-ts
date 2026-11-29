import { fromBinary } from "@bufbuild/protobuf";
import { describe, expect, it } from "vitest";
import { createSequenceAllocator } from "../../src/emission/sequence";
import {
  ProducerCompletenessSignalSchema,
  type ProducerCompletenessSignal,
} from "../../src/generated";
import {
  createCompletenessHeartbeat,
  type CompletenessHeartbeatError,
  type CompletenessHeartbeatOptions,
  type HeartbeatTimers,
} from "../../src/otlp/completeness";
import {
  createCompletenessExporter,
  type CompletenessExportOutcome,
} from "../../src/otlp/completeness-exporter";
import {
  COMPLETENESS_PAYLOAD_TYPE,
  decodeProbeLogExport,
} from "../../src/otlp/log-codec";
import { rejectedSpans } from "../../src/otlp/partial-success";

const E = 1_794_000_000_000n;

function manualClock(ms: bigint) {
  const clock = {
    ms,
    nowUnixNanos(): bigint {
      return clock.ms * 1_000_000n;
    },
  };
  return clock;
}

interface Deferred {
  promise: Promise<CompletenessExportOutcome>;
  resolve(outcome: CompletenessExportOutcome): void;
}

function deferred(): Deferred {
  let resolve: (outcome: CompletenessExportOutcome) => void = () => {};
  const promise = new Promise<CompletenessExportOutcome>((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

const OK: CompletenessExportOutcome = { accepted: true, status: 200, body: "" };

/** An exporter whose sends wait until the test releases them. */
function gatedExporter() {
  const sent: ProducerCompletenessSignal[] = [];
  const gates: Deferred[] = [];
  return {
    sent,
    gates,
    export(signal: ProducerCompletenessSignal) {
      sent.push(signal);
      const gate = deferred();
      gates.push(gate);
      return gate.promise;
    },
  };
}

function fakeTimers() {
  const timers = {
    callbacks: [] as { callback: () => void; ms: number }[],
    cleared: [] as unknown[],
    setInterval(callback: () => void, ms: number): unknown {
      timers.callbacks.push({ callback, ms });
      return timers.callbacks.length;
    },
    clearInterval(handle: unknown): void {
      timers.cleared.push(handle);
    },
  } satisfies HeartbeatTimers & Record<string, unknown>;
  return timers;
}

function heartbeat(overrides: Partial<CompletenessHeartbeatOptions> = {}) {
  const clock = manualClock(E);
  const allocator = createSequenceAllocator({ clock });
  const exporter = gatedExporter();
  const errors: CompletenessHeartbeatError[] = [];
  const beat = createCompletenessHeartbeat({
    source: allocator,
    exporter,
    clock,
    intervalMs: 0,
    onError: (error) => errors.push(error),
    ...overrides,
  });
  return { clock, allocator, exporter, errors, beat };
}

async function settle(): Promise<void> {
  for (let i = 0; i < 5; i += 1) {
    await Promise.resolve();
  }
}

describe("CompletenessHeartbeat", () => {
  it("coalesces reports made during a send into one follow-up built after it", async () => {
    const { allocator, exporter, beat } = heartbeat();
    const one = allocator.allocate();
    const first = beat.report();
    expect(exporter.sent).toHaveLength(1);
    allocator.markExported(one);
    const second = beat.report();
    const third = beat.report();
    expect(third).toBe(second);
    expect(exporter.sent).toHaveLength(1);
    exporter.gates[0]!.resolve(OK);
    expect(await first).toHaveLength(1);
    await settle();
    expect(exporter.sent).toHaveLength(2);
    exporter.gates[1]!.resolve(OK);
    const followUp = await second;
    expect(followUp.map((report) => report.completeThrough)).toEqual([1n]);
    expect(exporter.sent.map((signal) => signal.completeThrough)).toEqual([
      0n,
      1n,
    ]);
  });

  it("stop() sends nothing and a late tick is inert", async () => {
    const timers = fakeTimers();
    const { exporter, beat } = heartbeat({ intervalMs: 15_000, timers });
    beat.start();
    expect(timers.callbacks).toHaveLength(1);
    beat.stop();
    expect(timers.cleared).toEqual([1]);
    timers.callbacks[0]!.callback();
    expect(await beat.report()).toEqual([]);
    expect(await beat.shutdown()).toEqual([]);
    expect(exporter.sent).toHaveLength(0);
  });

  it("keeps one activity snapshot while restating the previous epoch", async () => {
    const { clock, allocator, exporter, beat } = heartbeat();
    const one = allocator.allocate();
    allocator.markExported(one);
    allocator.declare();
    allocator.allocate();
    const running = beat.report();
    expect(exporter.sent[0]!.sequenceEpoch).toBe(E);
    clock.ms += 1n;
    beat.declareIdle();
    exporter.gates[0]!.resolve(OK);
    await settle();
    expect(exporter.sent).toHaveLength(2);
    exporter.gates[1]!.resolve(OK);
    await running;
    // The activity transition belongs to the next report, not the older snapshot.
    expect(exporter.sent[1]!.activity).toBe(exporter.sent[0]!.activity);
    expect(exporter.sent[1]!.activitySince).toEqual(
      exporter.sent[0]!.activitySince,
    );
    const next = beat.report();
    exporter.gates[2]!.resolve(OK);
    await next;
    expect(exporter.sent[2]!.activity).not.toBe(exporter.sent[1]!.activity);
    expect(exporter.sent[2]!.activitySince).not.toEqual(
      exporter.sent[1]!.activitySince,
    );
  });

  it("stop during a previous-epoch restatement suppresses the current signal", async () => {
    const { allocator, exporter, beat } = heartbeat();
    const one = allocator.allocate();
    allocator.markExported(one);
    allocator.declare();
    allocator.allocate();
    const running = beat.report();
    expect(exporter.sent[0]!.sequenceEpoch).toBe(E);
    beat.stop();
    exporter.gates[0]!.resolve(OK);
    await settle();
    // Release a buggy second send so the assertion fails without leaving work pending.
    exporter.gates[1]?.resolve(OK);
    const reports = await running;
    expect(reports.map((report) => report.sequenceEpoch)).toEqual([E]);
    expect(exporter.sent).toHaveLength(1);
    expect(await beat.report()).toEqual([]);
  });

  it("shutdown() sends one final report after a running one, then stops", async () => {
    const { allocator, exporter, beat } = heartbeat();
    const one = allocator.allocate();
    const running = beat.report();
    allocator.markExported(one);
    const final = beat.shutdown();
    exporter.gates[0]!.resolve(OK);
    await running;
    await settle();
    expect(exporter.sent).toHaveLength(2);
    exporter.gates[1]!.resolve(OK);
    const reports = await final;
    // The final report was built after the running one finished: a close.
    expect(reports).toHaveLength(1);
    expect(reports[0]).toMatchObject({ lastEmitted: 1n, completeThrough: 1n });
    expect(await beat.report()).toEqual([]);
    expect(exporter.sent).toHaveLength(2);
  });

  it("calls report() once per scheduled tick and never after stop", async () => {
    const timers = fakeTimers();
    const clock = manualClock(E);
    const allocator = createSequenceAllocator({ clock });
    const sent: ProducerCompletenessSignal[] = [];
    const beat = createCompletenessHeartbeat({
      source: allocator,
      exporter: {
        export(signal) {
          sent.push(signal);
          return Promise.resolve(OK);
        },
      },
      clock,
      timers,
    });
    beat.start();
    beat.start();
    expect(timers.callbacks.map((entry) => entry.ms)).toEqual([15_000]);
    allocator.allocate();
    timers.callbacks[0]!.callback();
    await settle();
    timers.callbacks[0]!.callback();
    await settle();
    expect(sent).toHaveLength(2);
    beat.stop();
    timers.callbacks[0]!.callback();
    await settle();
    expect(sent).toHaveLength(2);
  });

  it("validates the interval", () => {
    const allocator = createSequenceAllocator({ clock: manualClock(E) });
    const exporter = { export: () => Promise.resolve(OK) };
    for (const intervalMs of [999, 60_000, 1_500.5, -1, Number.NaN]) {
      expect(() =>
        createCompletenessHeartbeat({
          source: allocator,
          exporter,
          intervalMs,
        }),
      ).toThrow(RangeError);
    }
    for (const intervalMs of [0, 1_000, 59_999]) {
      expect(() =>
        createCompletenessHeartbeat({
          source: allocator,
          exporter,
          intervalMs,
        }),
      ).not.toThrow();
    }
    const timers = fakeTimers();
    createCompletenessHeartbeat({
      source: allocator,
      exporter,
      intervalMs: 0,
      timers,
    }).start();
    expect(timers.callbacks).toHaveLength(0);
  });

  it("reports a refused or failed send through onError and changes nothing else", async () => {
    const clock = manualClock(E);
    const allocator = createSequenceAllocator({ clock });
    const errors: CompletenessHeartbeatError[] = [];
    let calls = 0;
    const beat = createCompletenessHeartbeat({
      source: allocator,
      exporter: {
        export() {
          calls += 1;
          return calls === 1
            ? Promise.resolve({ accepted: false, status: 409, body: "refused" })
            : Promise.reject(new Error("socket hang up"));
        },
      },
      clock,
      intervalMs: 0,
      onError: (error) => errors.push(error),
    });
    allocator.allocate();
    expect(await beat.report()).toMatchObject([
      { accepted: false, status: 409 },
    ]);
    expect(await beat.report()).toMatchObject([{ accepted: false, status: 0 }]);
    expect(errors.map((error) => error.code)).toEqual([
      "not-accepted",
      "not-accepted",
    ]);
  });
});

describe("createCompletenessExporter", () => {
  it("posts one completeness log to /v1/logs with the source handle", async () => {
    const requests: { url: string; init: RequestInit }[] = [];
    const exporter = createCompletenessExporter({
      sentinelBaseUrl: "http://127.0.0.1:9/base/",
      sourceHandle: " sagashop-order ",
      fetch: (url, init) => {
        requests.push({ url: String(url), init: init ?? {} });
        return Promise.resolve(new Response(null, { status: 200 }));
      },
    });
    const clock = manualClock(E);
    const allocator = createSequenceAllocator({ clock });
    const beat = createCompletenessHeartbeat({
      source: allocator,
      exporter,
      clock,
      intervalMs: 0,
    });
    const [report] = await beat.report();
    expect(report).toMatchObject({ accepted: true, status: 200 });
    expect(requests).toHaveLength(1);
    expect(requests[0]!.url).toBe("http://127.0.0.1:9/base/v1/logs");
    const headers = new Headers(requests[0]!.init.headers);
    expect(headers.get("x-sentinel-source-handle")).toBe("sagashop-order");
    expect(headers.get("content-type")).toBe("application/x-protobuf");
    const body = requests[0]!.init.body;
    if (!(body instanceof Uint8Array)) throw new Error("body is protobuf");
    const [record] = decodeProbeLogExport(body);
    expect(record?.payloadType).toBe(COMPLETENESS_PAYLOAD_TYPE);
    expect(record?.body.kind).toBe("bytes");
    if (record?.body.kind !== "bytes") throw new Error("unreachable");
    const signal = fromBinary(
      ProducerCompletenessSignalSchema,
      record.body.value,
    );
    expect(signal).toMatchObject({
      sequenceEpoch: E,
      lastEmitted: 0n,
      completeThrough: 0n,
      acknowledgedFilterEpoch: 0n,
    });
  });

  it("resolves a refusal and a transport failure without rejecting", async () => {
    const refused = createCompletenessExporter({
      sentinelBaseUrl: "http://127.0.0.1:9",
      sourceHandle: "sagashop-order",
      fetch: () =>
        Promise.resolve(new Response("ReopenedClosedEpoch", { status: 409 })),
    });
    const down = createCompletenessExporter({
      sentinelBaseUrl: "http://127.0.0.1:9",
      sourceHandle: "sagashop-order",
      fetch: () => Promise.reject(new TypeError("fetch failed")),
    });
    const signal = fromBinary(
      ProducerCompletenessSignalSchema,
      new Uint8Array(),
    );
    expect(await refused.export(signal)).toEqual({
      accepted: false,
      status: 409,
      body: "ReopenedClosedEpoch",
    });
    expect(await down.export(signal)).toEqual({
      accepted: false,
      status: 0,
      body: "fetch failed",
    });
    expect(() =>
      createCompletenessExporter({
        sentinelBaseUrl: "http://127.0.0.1:9",
        sourceHandle: " ",
      }),
    ).toThrow(TypeError);
  });
});

describe("createCompletenessExporter bearerToken (#457)", () => {
  function capture() {
    const requests: RequestInit[] = [];
    const fetch = (_url: RequestInfo | URL, init?: RequestInit) => {
      requests.push(init ?? {});
      return Promise.resolve(new Response(null, { status: 200 }));
    };
    return { requests, fetch };
  }

  it("sends Authorization: Bearer only when a token is configured", async () => {
    const signal = fromBinary(
      ProducerCompletenessSignalSchema,
      new Uint8Array(),
    );
    const without = capture();
    await createCompletenessExporter({
      sentinelBaseUrl: "http://127.0.0.1:9",
      sourceHandle: "sagashop-order",
      fetch: without.fetch,
    }).export(signal);
    expect(
      new Headers(without.requests[0]!.headers).get("authorization"),
    ).toBeNull();

    const withToken = capture();
    await createCompletenessExporter({
      sentinelBaseUrl: "http://127.0.0.1:9",
      sourceHandle: "sagashop-order",
      bearerToken: " probe-token ",
      fetch: withToken.fetch,
    }).export(signal);
    const headers = new Headers(withToken.requests[0]!.headers);
    expect(headers.get("authorization")).toBe("Bearer probe-token");
    expect(headers.get("x-sentinel-source-handle")).toBe("sagashop-order");
  });

  it("refuses a blank or malformed token at construction", () => {
    for (const bearerToken of ["", "  ", "two words", "a=b"]) {
      expect(() =>
        createCompletenessExporter({
          sentinelBaseUrl: "http://127.0.0.1:9",
          sourceHandle: "sagashop-order",
          bearerToken,
        }),
      ).toThrow(TypeError);
    }
  });
});

describe("rejectedSpans", () => {
  it("skips unknown fields and lets the last partial_success win", () => {
    // field 9 varint, partial_success{rejected 3}, partial_success{rejected 1, message}
    const body = Buffer.from("48070a0208030a0508011201", "hex");
    // The second message is truncated by one byte: undecodable.
    expect(() => rejectedSpans(body)).toThrow();
    const whole = Buffer.from("48070a0208030a050801120178", "hex");
    expect(rejectedSpans(whole)).toBe(1n);
  });

  it("refuses a negative rejected_spans", () => {
    const negative = Buffer.from("0a0b08ffffffffffffffffff01", "hex");
    expect(() => rejectedSpans(negative)).toThrow();
  });
});
