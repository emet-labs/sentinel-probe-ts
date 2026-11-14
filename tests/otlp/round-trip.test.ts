import { existsSync } from "node:fs";
import { spawn, type ChildProcess } from "node:child_process";
import { createServer } from "node:http";
import { fileURLToPath } from "node:url";
import { describe, it, expect, afterEach } from "vitest";
import { create, toBinary } from "@bufbuild/protobuf";
import {
  OccurrenceTimeSchema,
  ProducerCompletenessSignalSchema,
  Sensitivity,
  SourceActivityState,
  VerdictOutcome,
} from "../../src/generated";
import { evaluationSettled } from "../../demo/evaluation-queue";
import { createProbeTracer } from "../../src/emission/otel-bridge";
import { createSequenceAllocator } from "../../src/emission/sequence";
import {
  buildCompletenessSignal,
  createCompletenessHeartbeat,
} from "../../src/otlp/completeness";
import { createCompletenessExporter } from "../../src/otlp/completeness-exporter";
import {
  probeSpanAttributes,
  type ProbeSpanFields,
} from "../../src/emission/span-to-event";
import type { FilterStore } from "../../src/client/filter-store";
import {
  startVerdictLogReceiver,
  type VerdictLogReceiver,
} from "../../src/otlp/log-receiver";
import {
  COMPLETENESS_PAYLOAD_TYPE,
  encodeProbeLogExport,
} from "../../src/otlp/log-codec";
import { bigintToInt128 } from "../../src/util/int128";

const enabled = process.env.SENTINEL_OTLP_ROUND_TRIP === "1";
const peripheryBin = fileURLToPath(
  new URL("../../../../target/debug/sentinel-periphery", import.meta.url),
);

describe.skipIf(!enabled)("OTLP round trip", () => {
  const children: ChildProcess[] = [];
  const receivers: VerdictLogReceiver[] = [];

  afterEach(async () => {
    await Promise.all(children.splice(0).map((child) => stop(child)));
    await Promise.all(receivers.splice(0).map((receiver) => receiver.close()));
  });

  it("observes a Verdict for a charged ship and does not observe Satisfy without a charge", async () => {
    expect(
      existsSync(peripheryBin),
      `${peripheryBin} is missing; the harness builds sentinel-periphery first`,
    ).toBe(true);
    const receiver = await startVerdictLogReceiver();
    receivers.push(receiver);

    const charged = await runPair(receiver, children, {
      orderId: "order-1001",
      chargeId: "01f0c0ffee-charge",
      shipId: "01f0c0ffee-ship",
      chargeStatus: "success",
      parentEventId: "01f0c0ffee-charge",
    });
    expect(charged.verdicts.length, charged.logs).toBeGreaterThan(0);
    expect(
      charged.verdicts.some((verdict) =>
        verdict.id.includes("sagashop.p4.ship-requires-prior-charge"),
      ),
      charged.logs,
    ).toBe(true);

    const uncharged = await runPair(receiver, children, {
      orderId: "order-2002",
      chargeId: "01f0c0ffee-declin",
      shipId: "01f0c0ffee-noship",
      chargeStatus: "declined",
    });
    expect(uncharged.verdicts.length, uncharged.logs).toBeGreaterThan(0);
    expect(
      uncharged.verdicts.every(
        (verdict) => verdict.outcome !== VerdictOutcome.SATISFY,
      ),
      uncharged.logs,
    ).toBe(true);
  });

  it("accepts a restarted allocator's strictly greater Sequence Epoch and refuses the old one (#461)", async () => {
    expect(existsSync(peripheryBin), peripheryBin).toBe(true);
    const receiver = await startVerdictLogReceiver();
    receivers.push(receiver);
    const logs: string[] = [];
    const periphery = await startPeriphery(receiver.url, logs, children);
    try {
      // A pinned producer clock: the restart does not move it, so only the
      // persisted epoch makes the second one greater.
      const nanos = 1_794_000_000_000_000_000n;
      const clock = { nowUnixNanos: () => nanos };
      const exporter = createCompletenessExporter({
        sentinelBaseUrl: periphery.base,
        sourceHandle: "sagashop-order",
      });
      const first = createSequenceAllocator({ clock });
      const firstEpoch = first.epoch();
      const [declared] = await createCompletenessHeartbeat({
        source: first,
        exporter,
        clock,
        intervalMs: 0,
      }).report();
      expect(declared, logs.join("")).toMatchObject({
        sequenceEpoch: firstEpoch,
        lastEmitted: 0n,
        completeThrough: 0n,
        status: 200,
        accepted: true,
      });

      const restarted = createSequenceAllocator({
        clock,
        previousEpoch: firstEpoch,
      });
      const [after] = await createCompletenessHeartbeat({
        source: restarted,
        exporter,
        clock,
        intervalMs: 0,
      }).report();
      expect(after?.status, logs.join("")).toBe(200);
      expect((after?.sequenceEpoch ?? 0n) > firstEpoch).toBe(true);

      const stale = await exporter.export(
        buildCompletenessSignal({
          sequenceEpoch: firstEpoch,
          lastEmitted: 0n,
          completeThrough: 0n,
          acknowledgedFilterEpoch: 0n,
          activity: "active",
          reportedAtNanos: nanos,
          activitySinceNanos: nanos,
        }),
      );
      expect(stale.status, stale.body).toBe(409);
      expect(stale.body).toContain("RegressedEpoch");
    } finally {
      await stop(periphery.proc);
    }
  });
});

interface Pair {
  orderId: string;
  chargeId: string;
  shipId: string;
  chargeStatus: string;
  parentEventId?: string;
}

async function runPair(
  receiver: VerdictLogReceiver,
  children: ChildProcess[],
  pair: Pair,
): Promise<{
  verdicts: ReturnType<VerdictLogReceiver["verdicts"]>;
  logs: string;
}> {
  const before = receiver.verdicts().length;
  const logs: string[] = [];
  const periphery = await startPeriphery(receiver.url, logs, children);
  try {
    // Publish reads each required source's completeness row for its sequence
    // epoch, so the rows exist before bootstrap. The sample Filter epoch is 1.
    await completeness(periphery.base, "sagashop-payment", 1n);
    await completeness(periphery.base, "sagashop-order", 1n);
    const epoch = await bootstrap(periphery.base);
    expect(receiver.filterStore().get()?.epoch, logs.join("")).toBe(epoch);
    await exportSpan({
      base: periphery.base,
      sourceHandle: "sagashop-payment",
      name: "sagashop.payment.charge.completed",
      fields: contract(pair.chargeId, epoch),
      domain: {
        "sagashop.payment.status": pair.chargeStatus,
        "sagashop.order.id": pair.orderId,
      },
      filterStore: receiver.filterStore(),
    });
    // An OTLP ack means stored; periphery evaluates and pushes after it (#454).
    // A failed pass still completes its requests, so check none failed.
    const afterCharge = await evaluationSettled(periphery.base);
    expect(afterCharge.failed_passes, logs.join("")).toBe(0);
    expect(receiver.verdicts().length, logs.join("")).toBe(before);
    await exportSpan({
      base: periphery.base,
      sourceHandle: "sagashop-order",
      name: "sagashop.order.ship.requested",
      fields: contract(pair.shipId, epoch, pair.parentEventId),
      domain: { "sagashop.order.id": pair.orderId },
      filterStore: receiver.filterStore(),
    });
    const afterShip = await evaluationSettled(periphery.base);
    expect(afterShip.failed_passes, logs.join("")).toBe(0);
    return {
      verdicts: receiver.verdicts().slice(before),
      logs: logs.join(""),
    };
  } finally {
    await stop(periphery.proc);
  }
}

function contract(
  eventId: string,
  epoch: bigint,
  parentEventId?: string,
): ProbeSpanFields {
  return {
    eventId,
    sequenceEpoch: 7n,
    sequenceNumber: 1n,
    schemaVersion: "sagashop-contract-v1",
    acknowledgedFilterEpoch: epoch,
    claimedSensitivity: Sensitivity.INTERNAL,
    parentEventId,
  };
}

async function exportSpan(opts: {
  base: string;
  sourceHandle: string;
  name: string;
  fields: ProbeSpanFields;
  domain: Record<string, string>;
  filterStore: FilterStore;
}): Promise<void> {
  const probe = createProbeTracer({
    tracerName: opts.sourceHandle,
    otlp: { sentinelBaseUrl: opts.base, sourceHandle: opts.sourceHandle },
    filterStore: opts.filterStore,
  });
  try {
    const span = probe.tracer.startSpan(opts.name, {
      attributes: { ...probeSpanAttributes(opts.fields), ...opts.domain },
    });
    span.end();
    await probe.flush();
    expect(probe.exportRefusals()).toEqual([]);
  } finally {
    await probe.shutdown();
  }
}

async function completeness(
  base: string,
  service: string,
  epoch: bigint,
): Promise<void> {
  const when = create(OccurrenceTimeSchema, {
    clockDomainId: "unix",
    nanoseconds: bigintToInt128(1_700_000_000_000_000_000n),
    uncertaintyNanoseconds: 0n,
  });
  const signal = create(ProducerCompletenessSignalSchema, {
    sequenceEpoch: 7n,
    lastEmitted: 1n,
    completeThrough: 1n,
    producerReportedAt: when,
    acknowledgedFilterEpoch: epoch,
    activity: SourceActivityState.ACTIVE,
    activitySince: when,
  });
  const response = await fetch(`${base}/v1/logs`, {
    method: "POST",
    headers: {
      "content-type": "application/x-protobuf",
      "x-sentinel-source-handle": service,
    },
    body: Buffer.from(
      encodeProbeLogExport({
        payloadType: COMPLETENESS_PAYLOAD_TYPE,
        body: toBinary(ProducerCompletenessSignalSchema, signal),
        attributes: [{ key: "sentinel.source_handle", value: service }],
      }),
    ),
  });
  const text = await response.text();
  expect(response.status, text).toBe(200);
}

async function bootstrap(base: string): Promise<bigint> {
  const response = await fetch(`${base}/v1/filters/bootstrap-cat1`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: '{"observed_at":{"sentinel_clock_id":"sentinel","nanoseconds":1700000000000000000}}',
  });
  const text = await response.text();
  expect(response.status, text).toBe(200);
  const match = /"filter_epoch"\s*:\s*(\d+)/.exec(text);
  const digits = match?.[1];
  if (digits === undefined) {
    throw new Error(`bootstrap did not publish a filter epoch: ${text}`);
  }
  return BigInt(digits);
}

async function startPeriphery(
  probeLogUrl: string,
  logs: string[],
  children: ChildProcess[],
): Promise<{ proc: ChildProcess; base: string }> {
  const port = await freePort();
  const listen = `127.0.0.1:${String(port)}`;
  const proc = spawn(peripheryBin, [], {
    env: {
      ...process.env,
      SENTINEL_STORE: "memory",
      SENTINEL_LISTEN: listen,
      SENTINEL_PROBE_LOG_URL: probeLogUrl,
    },
    stdio: ["ignore", "pipe", "pipe"],
  });
  children.push(proc);
  let stdout = "";
  let stderr = "";
  proc.stdout?.setEncoding("utf8");
  proc.stderr?.setEncoding("utf8");
  proc.stdout?.on("data", (chunk: string) => {
    stdout += chunk;
    logs.push(chunk);
  });
  proc.stderr?.on("data", (chunk: string) => {
    stderr += chunk;
    logs.push(chunk);
  });
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => {
      reject(
        new Error(
          `sentinel-periphery did not listen on ${listen}\n${stdout}\n${stderr}`,
        ),
      );
    }, 15_000);
    proc.once("exit", (code) => {
      clearTimeout(timer);
      reject(
        new Error(
          `sentinel-periphery exited ${String(code)} before listening\n${stdout}\n${stderr}`,
        ),
      );
    });
    proc.stdout?.on("data", () => {
      if (stdout.includes("listening on")) {
        clearTimeout(timer);
        proc.removeAllListeners("exit");
        resolve();
      }
    });
  });
  return { proc, base: `http://${listen}` };
}

function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = createServer();
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      if (address === null || typeof address === "string") {
        reject(new Error("could not reserve a loopback port"));
        return;
      }
      const port = address.port;
      server.close((error) => {
        if (error !== undefined) reject(error);
        else resolve(port);
      });
    });
  });
}

function stop(proc: ChildProcess): Promise<void> {
  if (proc.exitCode !== null || proc.signalCode !== null) {
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    const timer = setTimeout(() => {
      proc.kill("SIGKILL");
      resolve();
    }, 2_000);
    proc.once("exit", () => {
      clearTimeout(timer);
      resolve();
    });
    proc.kill("SIGTERM");
  });
}
