/**
 * Reference TypeScript application for the detect-only CAT-1 path (#286).
 *
 * One process receives Event Filters and Verdicts as OTLP logs and emits
 * ended spans plus producer completeness through the reference Probe.
 * `SentinelDecisionService.Decide` is not called. Commands are JSON lines on
 * stdin; results are JSON lines on stdout. Observation Time is assigned by
 * Sentinel, not by this process.
 *
 * Each source owns one SDK sequence allocator and one completeness heartbeat
 * (#461); this process never builds a completeness signal by hand. The
 * heartbeat's timer is off and the producer clock is pinned, so a run is
 * deterministic: the first Sequence Epoch is 1700000000000 and each later
 * one is the next integer.
 */

import { createInterface } from "node:readline";
import type { FilterStore } from "../src/client/filter-store";
import { createProbeTracer } from "../src/emission/otel-bridge";
import {
  createSequenceAllocator,
  type SequenceAllocator,
  type SequenceSlot,
  type UnixClock,
} from "../src/emission/sequence";
import {
  probeSpanAttributes,
  type ProbeSpanFields,
} from "../src/emission/span-to-event";
import { Sensitivity } from "../src/generated";
import {
  createCompletenessHeartbeat,
  type CompletenessHeartbeat,
} from "../src/otlp/completeness";
import { createCompletenessExporter } from "../src/otlp/completeness-exporter";
import { startVerdictLogReceiver } from "../src/otlp/log-receiver";

const ORDER = "sagashop-order";
const PAYMENT = "sagashop-payment";
/** The pinned producer clock: Occurrence Time and Sequence Epochs derive from it. */
const PINNED_CLOCK: UnixClock = {
  nowUnixNanos: () => 1_700_000_000_000_000_000n,
};

/** One source's allocator, heartbeat, and the slot held for its next Event. */
interface Source {
  allocator: SequenceAllocator;
  heartbeat: CompletenessHeartbeat | undefined;
  reserved: SequenceSlot | undefined;
}

interface Command {
  cmd: string;
  sequenceEpoch?: string;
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

function sourceOf(sources: Map<string, Source>, service: string): Source {
  const source = sources.get(service);
  if (source === undefined) {
    throw new Error(`unknown source ${service}`);
  }
  return source;
}

/** Hold one slot per source for its next Event (a slot open across a publication). */
function reserve(
  sources: Map<string, Source>,
  command: Command,
): Record<string, unknown> {
  const reserved: Array<{
    service: string;
    sequenceEpoch: string;
    sequence: string;
  }> = [];
  for (const service of sourcesOf(command)) {
    const source = sourceOf(sources, service);
    if (source.reserved !== undefined) {
      throw new Error(`${service} already holds a reserved slot`);
    }
    source.allocator.noteAttempt();
    const slot = source.allocator.allocate();
    source.reserved = slot;
    reserved.push({
      service,
      sequenceEpoch: slot.epoch.toString(),
      sequence: slot.number.toString(),
    });
  }
  return { reserved };
}

/** One heartbeat report per source. */
async function report(
  sources: Map<string, Source>,
  command: Command,
): Promise<Record<string, unknown>> {
  const results: Array<Record<string, unknown>> = [];
  for (const service of sourcesOf(command)) {
    const heartbeat = sourceOf(sources, service).heartbeat;
    if (heartbeat === undefined) {
      throw new Error("connect before reporting");
    }
    for (const sent of await heartbeat.report()) {
      results.push({
        service,
        status: sent.status,
        sequenceEpoch: sent.sequenceEpoch.toString(),
        lastEmitted: sent.lastEmitted.toString(),
        completeThrough: sent.completeThrough.toString(),
      });
    }
  }
  return { results };
}

async function exportSpan(options: {
  base: string;
  sourceHandle: string;
  name: string;
  fields: ProbeSpanFields;
  domain: Record<string, string>;
  filterStore: FilterStore;
  source: Source;
  /** The host chose the slot (an explicit override or a reserved slot). */
  slotChosen: boolean;
}): Promise<string[]> {
  const probe = createProbeTracer({
    tracerName: options.sourceHandle,
    otlp: {
      sentinelBaseUrl: options.base,
      sourceHandle: options.sourceHandle,
    },
    filterStore: options.filterStore,
    sequence: options.source.allocator,
  });
  try {
    const attributes = probeSpanAttributes(options.fields);
    if (!options.slotChosen) {
      // The SDK allocates the slot when the span starts.
      delete attributes["sentinel.sequence.epoch"];
      delete attributes["sentinel.sequence.number"];
    }
    const span = probe.tracer.startSpan(options.name, {
      attributes: {
        ...attributes,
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

/**
 * The slot an Event uses: the explicit override, else the source's reserved
 * slot, else none (the SDK allocates at span start).
 */
function slotFor(command: Command, source: Source): SequenceSlot | undefined {
  if (command.sequenceEpoch !== undefined) {
    return {
      epoch: BigInt(command.sequenceEpoch),
      number: BigInt(command.sequence ?? "1"),
    };
  }
  const reserved = source.reserved;
  source.reserved = undefined;
  return reserved;
}

function spanFields(
  command: Command,
  eventId: string,
  parentEventId: string | undefined,
  slot: SequenceSlot | undefined,
): ProbeSpanFields {
  return {
    eventId,
    sequenceEpoch: slot?.epoch ?? 0n,
    sequenceNumber: slot?.number ?? 0n,
    schemaVersion: "sagashop-contract-v1",
    acknowledgedFilterEpoch: BigInt(required(command, "filterEpoch")),
    claimedSensitivity: Sensitivity.INTERNAL,
    parentEventId,
  };
}

async function emit(
  base: string,
  filterStore: FilterStore,
  sources: Map<string, Source>,
  command: Command,
): Promise<Record<string, unknown>> {
  const orderId = required(command, "orderId");
  const mode = required(command, "mode");
  const refusals: string[] = [];
  const charge = async (): Promise<void> => {
    const source = sourceOf(sources, PAYMENT);
    const slot = slotFor(command, source);
    refusals.push(
      ...(await exportSpan({
        base,
        sourceHandle: PAYMENT,
        name: "sagashop.payment.charge.completed",
        fields: spanFields(
          command,
          required(command, "chargeId"),
          undefined,
          slot,
        ),
        domain: {
          "sagashop.payment.status": required(command, "chargeStatus"),
          "sagashop.order.id": orderId,
        },
        filterStore,
        source,
        slotChosen: slot !== undefined,
      })),
    );
  };
  const ship = async (): Promise<void> => {
    const source = sourceOf(sources, ORDER);
    const slot = slotFor(command, source);
    refusals.push(
      ...(await exportSpan({
        base,
        sourceHandle: ORDER,
        name: "sagashop.order.ship.requested",
        fields: spanFields(
          command,
          required(command, "shipId"),
          command.parentEventId,
          slot,
        ),
        domain: { "sagashop.order.id": orderId },
        filterStore,
        source,
        slotChosen: slot !== undefined,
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
  sources: Map<string, Source>,
  command: Command,
): Promise<Record<string, unknown>> {
  if (command.cmd === "reserve") {
    return reserve(sources, command);
  }
  if (command.cmd === "report") {
    return report(sources, command);
  }
  if (command.cmd === "filter") {
    const epoch = filterStore.getEpoch();
    return { epoch: epoch === undefined ? null : epoch.toString() };
  }
  if (command.cmd === "emit") {
    return emit(base, filterStore, sources, command);
  }
  if (command.cmd === "quit") {
    // Go silent: no final report.
    for (const source of sources.values()) {
      source.heartbeat?.stop();
    }
    return {};
  }
  throw new Error(`unknown command ${command.cmd}`);
}

async function main(): Promise<void> {
  const receiver = await startVerdictLogReceiver();
  const sources = new Map<string, Source>(
    [ORDER, PAYMENT].map((service) => [
      service,
      {
        allocator: createSequenceAllocator({ clock: PINNED_CLOCK }),
        heartbeat: undefined,
        reserved: undefined,
      },
    ]),
  );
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
          for (const [service, source] of sources) {
            source.heartbeat?.stop();
            source.heartbeat = createCompletenessHeartbeat({
              source: source.allocator,
              exporter: createCompletenessExporter({
                sentinelBaseUrl: base,
                sourceHandle: service,
              }),
              filterStore: receiver.filterStore(),
              clock: PINNED_CLOCK,
              intervalMs: 0,
            });
          }
          write({ ok: true, cmd: "connect" });
          continue;
        }
        if (base.length === 0) {
          throw new Error("connect before emitting");
        }
        const result = await dispatch(
          base,
          receiver.filterStore(),
          sources,
          command,
        );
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
