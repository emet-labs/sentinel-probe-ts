/**
 * Reference TypeScript application for the detect-only CAT-1 path (#286).
 *
 * One process receives Event Filters and Verdicts as OTLP logs and emits
 * ended spans plus producer completeness through the reference Probe.
 * `SentinelDecisionService.Decide` is not called. Commands are JSON lines on
 * stdin; results are JSON lines on stdout. Observation Time is assigned by
 * Sentinel, not by this process.
 */

import { createInterface } from "node:readline";
import { create, toBinary } from "@bufbuild/protobuf";
import type { FilterStore } from "../src/client/filter-store";
import { createProbeTracer } from "../src/emission/otel-bridge";
import {
  probeSpanAttributes,
  type ProbeSpanFields,
} from "../src/emission/span-to-event";
import {
  OccurrenceTimeSchema,
  ProducerCompletenessSignalSchema,
  Sensitivity,
  SourceActivityState,
} from "../src/generated";
import {
  COMPLETENESS_PAYLOAD_TYPE,
  encodeProbeLogExport,
} from "../src/otlp/log-codec";
import { startVerdictLogReceiver } from "../src/otlp/log-receiver";
import { bigintToInt128 } from "../src/util/int128";

const ORDER = "sagashop-order";
const PAYMENT = "sagashop-payment";
const PRODUCER_NANOS = 1_700_000_000_000_000_000n;

interface Command {
  cmd: string;
  sequenceEpoch?: string;
  last?: string;
  complete?: string;
  filterEpoch?: string;
  sources?: string;
  mode?: string;
  orderId?: string;
  chargeId?: string;
  shipId?: string;
  chargeStatus?: string;
  parentEventId?: string;
  sequence?: string;
  base?: string;
}

function write(value: Record<string, unknown>): void {
  process.stdout.write(`${JSON.stringify(value)}\n`);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function optionalString(
  record: Record<string, unknown>,
  key: string,
): string | undefined {
  const value = record[key];
  if (value === undefined) {
    return undefined;
  }
  if (typeof value !== "string") {
    throw new Error(`${key} must be a string`);
  }
  return value;
}

function commandFrom(line: string): Command {
  const parsed: unknown = JSON.parse(line);
  if (!isRecord(parsed)) {
    throw new Error("command must be a JSON object");
  }
  const cmd = optionalString(parsed, "cmd");
  if (cmd === undefined) {
    throw new Error("command is missing cmd");
  }
  return {
    cmd,
    sequenceEpoch: optionalString(parsed, "sequenceEpoch"),
    last: optionalString(parsed, "last"),
    complete: optionalString(parsed, "complete"),
    filterEpoch: optionalString(parsed, "filterEpoch"),
    sources: optionalString(parsed, "sources"),
    mode: optionalString(parsed, "mode"),
    orderId: optionalString(parsed, "orderId"),
    chargeId: optionalString(parsed, "chargeId"),
    shipId: optionalString(parsed, "shipId"),
    chargeStatus: optionalString(parsed, "chargeStatus"),
    parentEventId: optionalString(parsed, "parentEventId"),
    sequence: optionalString(parsed, "sequence"),
    base: optionalString(parsed, "base"),
  };
}

function required(command: Command, key: keyof Command): string {
  const value = command[key];
  if (typeof value !== "string" || value.length === 0) {
    throw new Error(`${command.cmd} requires ${key}`);
  }
  return value;
}

function sourcesOf(command: Command): string[] {
  const named = command.sources;
  if (named === undefined || named.length === 0) {
    return [ORDER, PAYMENT];
  }
  return named.split(",");
}

async function postCompleteness(
  base: string,
  service: string,
  command: Command,
): Promise<{ status: number; body: string }> {
  const when = create(OccurrenceTimeSchema, {
    clockDomainId: "unix",
    nanoseconds: bigintToInt128(PRODUCER_NANOS),
    uncertaintyNanoseconds: 0n,
  });
  const last = command.last;
  const complete = command.complete;
  const signal = create(ProducerCompletenessSignalSchema, {
    sequenceEpoch: BigInt(required(command, "sequenceEpoch")),
    lastEmitted: last === undefined ? undefined : BigInt(last),
    completeThrough: complete === undefined ? undefined : BigInt(complete),
    producerReportedAt: when,
    acknowledgedFilterEpoch: BigInt(required(command, "filterEpoch")),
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
  return { status: response.status, body: await response.text() };
}

async function exportSpan(options: {
  base: string;
  sourceHandle: string;
  name: string;
  fields: ProbeSpanFields;
  domain: Record<string, string>;
  filterStore: FilterStore;
}): Promise<string[]> {
  const probe = createProbeTracer({
    tracerName: options.sourceHandle,
    otlp: {
      sentinelBaseUrl: options.base,
      sourceHandle: options.sourceHandle,
    },
    filterStore: options.filterStore,
  });
  try {
    const span = probe.tracer.startSpan(options.name, {
      attributes: {
        ...probeSpanAttributes(options.fields),
        ...options.domain,
      },
      // Pinned so a second export of the same command is the same evidence.
      // Sentinel assigns Observation Time; this is the producer Occurrence Time.
      startTime: [1_700_000_000, 0],
    });
    span.end([1_700_000_000, 5_000_000]);
    await probe.flush();
    return probe.exportRefusals().map((refusal) => refusal.message);
  } finally {
    await probe.shutdown();
  }
}

function spanFields(
  command: Command,
  eventId: string,
  parentEventId: string | undefined,
): ProbeSpanFields {
  return {
    eventId,
    sequenceEpoch: BigInt(required(command, "sequenceEpoch")),
    sequenceNumber: BigInt(command.sequence ?? "1"),
    schemaVersion: "sagashop-contract-v1",
    acknowledgedFilterEpoch: BigInt(required(command, "filterEpoch")),
    claimedSensitivity: Sensitivity.INTERNAL,
    parentEventId,
  };
}

async function emit(
  base: string,
  filterStore: FilterStore,
  command: Command,
): Promise<Record<string, unknown>> {
  const orderId = required(command, "orderId");
  const mode = required(command, "mode");
  const refusals: string[] = [];
  const charge = async (): Promise<void> => {
    refusals.push(
      ...(await exportSpan({
        base,
        sourceHandle: PAYMENT,
        name: "sagashop.payment.charge.completed",
        fields: spanFields(command, required(command, "chargeId"), undefined),
        domain: {
          "sagashop.payment.status": required(command, "chargeStatus"),
          "sagashop.order.id": orderId,
        },
        filterStore,
      })),
    );
  };
  const ship = async (): Promise<void> => {
    refusals.push(
      ...(await exportSpan({
        base,
        sourceHandle: ORDER,
        name: "sagashop.order.ship.requested",
        fields: spanFields(
          command,
          required(command, "shipId"),
          command.parentEventId,
        ),
        domain: { "sagashop.order.id": orderId },
        filterStore,
      })),
    );
  };
  if (mode === "charge" || mode === "pair" || mode === "charge-then-ship") {
    await charge();
  }
  if (mode === "ship" || mode === "pair" || mode === "charge-then-ship") {
    await ship();
  }
  if (mode === "ship-then-charge") {
    await ship();
    await charge();
  }
  if (
    mode !== "charge" &&
    mode !== "ship" &&
    mode !== "pair" &&
    mode !== "charge-then-ship" &&
    mode !== "ship-then-charge"
  ) {
    throw new Error(`unknown emit mode ${mode}`);
  }
  return { refusals };
}

async function dispatch(
  base: string,
  filterStore: FilterStore,
  command: Command,
): Promise<Record<string, unknown>> {
  if (command.cmd === "completeness") {
    const results: Array<{ service: string; status: number; body: string }> =
      [];
    for (const service of sourcesOf(command)) {
      const posted = await postCompleteness(base, service, command);
      results.push({ service, status: posted.status, body: posted.body });
    }
    return { results };
  }
  if (command.cmd === "filter") {
    const epoch = filterStore.getEpoch();
    return { epoch: epoch === undefined ? null : epoch.toString() };
  }
  if (command.cmd === "emit") {
    return emit(base, filterStore, command);
  }
  if (command.cmd === "quit") {
    return {};
  }
  throw new Error(`unknown command ${command.cmd}`);
}

async function main(): Promise<void> {
  const receiver = await startVerdictLogReceiver();
  write({ ready: true, probeLogUrl: receiver.url });
  let base = "";
  const lines = createInterface({ input: process.stdin });
  try {
    for await (const line of lines) {
      const trimmed = line.trim();
      if (trimmed.length === 0) {
        continue;
      }
      const command = commandFrom(trimmed);
      try {
        if (command.cmd === "connect") {
          base = required(command, "base");
          write({ ok: true, cmd: "connect" });
          continue;
        }
        if (base.length === 0) {
          throw new Error("connect before emitting");
        }
        const result = await dispatch(base, receiver.filterStore(), command);
        write({ ok: true, cmd: command.cmd, ...result });
      } catch (error) {
        const message =
          error instanceof Error ? error.message : "command failed";
        write({ ok: false, cmd: command.cmd, error: message });
      }
      if (command.cmd === "quit") {
        break;
      }
    }
  } finally {
    lines.close();
    await receiver.close();
  }
}

main().catch((error: unknown) => {
  const message = error instanceof Error ? error.message : "cat1 app failed";
  write({ ready: false, error: message });
  process.exitCode = 1;
});
