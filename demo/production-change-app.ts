/**
 * One production-change process for the detect-only CAT-1 walkthrough (#287).
 *
 * argv selects `approval`, `broker`, or `executor`. The process emits only as
 * that deployment handle. Source Tier is assigned by Sentinel from the handle.
 * Commands are JSON lines on stdin. Observation Time is not assigned here.
 */
import { createInterface } from "node:readline";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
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

const contractPath = fileURLToPath(
  new URL(
    "../../../testdata/production-change/acceptance-contract.json",
    import.meta.url,
  ),
);

interface Contract {
  schema_version: string;
  binding_attribute: string;
  approval_kind: string;
  effect_kind: string;
  grant_kind: string;
  decision_attribute: string;
  decision_granted: string;
  sources: {
    approval: { application: string };
    broker: { application: string };
    executor: { application: string };
  };
}

interface Command {
  cmd: string;
  sequenceEpoch?: string;
  last?: string;
  complete?: string;
  filterEpoch?: string;
  sequence?: string;
  actor?: string;
  target?: string;
  operation?: string;
  parameters?: string;
  workflow?: string;
  eventId?: string;
  parentEventId?: string;
  effectTarget?: string;
  effectOperation?: string;
  mode?: string;
  handle?: string;
  base?: string;
}

const PRODUCER_NANOS = 1_700_000_000_000_000_000n;
const contract = readContract(JSON.parse(readFileSync(contractPath, "utf8")));
const role = process.argv[2];

function readContract(value: unknown): Contract {
  const row = record(value);
  const sources = record(row.sources);
  return {
    schema_version: requiredText(row, "schema_version"),
    binding_attribute: requiredText(row, "binding_attribute"),
    approval_kind: requiredText(row, "approval_kind"),
    effect_kind: requiredText(row, "effect_kind"),
    grant_kind: requiredText(row, "grant_kind"),
    decision_attribute: requiredText(row, "decision_attribute"),
    decision_granted: requiredText(row, "decision_granted"),
    sources: {
      approval: { application: applicationOf(sources, "approval") },
      broker: { application: applicationOf(sources, "broker") },
      executor: { application: applicationOf(sources, "executor") },
    },
  };
}

function applicationOf(sources: Record<string, unknown>, name: string): string {
  return requiredText(record(sources[name]), "application");
}

function requiredText(row: Record<string, unknown>, key: string): string {
  const value = row[key];
  if (typeof value !== "string" || value.length === 0) {
    throw new Error(`contract ${key} must be a string`);
  }
  return value;
}

function record(value: unknown): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new Error("contract value must be an object");
  }
  return Object.fromEntries(Object.entries(value));
}
const handle = handleFor(role);

function handleFor(value: string | undefined): string {
  if (value === "approval") {
    return contract.sources.approval.application;
  }
  if (value === "broker") {
    return contract.sources.broker.application;
  }
  if (value === "executor") {
    return contract.sources.executor.application;
  }
  throw new Error("role must be approval, broker, or executor");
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
    sequence: optionalString(parsed, "sequence"),
    actor: optionalString(parsed, "actor"),
    target: optionalString(parsed, "target"),
    operation: optionalString(parsed, "operation"),
    parameters: optionalString(parsed, "parameters"),
    workflow: optionalString(parsed, "workflow"),
    eventId: optionalString(parsed, "eventId"),
    parentEventId: optionalString(parsed, "parentEventId"),
    effectTarget: optionalString(parsed, "effectTarget"),
    effectOperation: optionalString(parsed, "effectOperation"),
    mode: optionalString(parsed, "mode"),
    handle: optionalString(parsed, "handle"),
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

function actionIdentity(fields: {
  actor: string;
  target: string;
  operation: string;
  parameters: string;
  workflow: string;
}): string {
  for (const [name, value] of Object.entries(fields)) {
    if (value.includes("|")) {
      throw new Error(`${name} must not contain |`);
    }
  }
  return `actor=${fields.actor}|target=${fields.target}|operation=${fields.operation}|parameters=${fields.parameters}|workflow=${fields.workflow}`;
}

function defaultMode(): string {
  if (role === "approval") {
    return "approval";
  }
  if (role === "broker") {
    return "grant";
  }
  return "effect";
}

function assertOwnHandle(command: Command): void {
  if (command.handle !== undefined && command.handle !== handle) {
    throw new Error(
      `${role} will not emit as ${command.handle}; the deployment handle is ${handle}, and a span cannot choose the Anchor`,
    );
  }
}

async function postCompleteness(
  base: string,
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
      "x-sentinel-source-handle": handle,
    },
    body: Buffer.from(
      encodeProbeLogExport({
        payloadType: COMPLETENESS_PAYLOAD_TYPE,
        body: toBinary(ProducerCompletenessSignalSchema, signal),
        attributes: [{ key: "sentinel.source_handle", value: handle }],
      }),
    ),
  });
  return { status: response.status, body: await response.text() };
}

function filterAdmits(filterStore: FilterStore, kind: string): boolean {
  const filter = filterStore.get();
  if (filter === undefined) {
    return false;
  }
  return filter.specifications.some((specification) => {
    const kinds = specification.eventMatch?.eventKinds ?? [];
    return kinds.length === 0 || kinds.includes(kind);
  });
}

async function exportSpan(options: {
  base: string;
  name: string;
  fields: ProbeSpanFields;
  domain: Record<string, string>;
  filterStore: FilterStore;
}): Promise<string[]> {
  const probe = createProbeTracer({
    tracerName: handle,
    otlp: { sentinelBaseUrl: options.base, sourceHandle: handle },
    filterStore: options.filterStore,
  });
  try {
    const span = probe.tracer.startSpan(options.name, {
      attributes: {
        ...probeSpanAttributes(options.fields),
        ...options.domain,
      },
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
  sequence: string,
): ProbeSpanFields {
  return {
    eventId,
    sequenceEpoch: BigInt(required(command, "sequenceEpoch")),
    sequenceNumber: BigInt(sequence),
    schemaVersion: contract.schema_version,
    acknowledgedFilterEpoch: BigInt(required(command, "filterEpoch")),
    claimedSensitivity: Sensitivity.INTERNAL,
    parentEventId,
  };
}

function identityOf(
  command: Command,
  target: string,
  operation: string,
): string {
  return actionIdentity({
    actor: required(command, "actor"),
    target,
    operation,
    parameters: required(command, "parameters"),
    workflow: required(command, "workflow"),
  });
}

async function emitOne(
  base: string,
  filterStore: FilterStore,
  command: Command,
  kind: string,
  eventId: string,
  parentEventId: string | undefined,
  sequence: string,
  identity: string,
  decision: string | undefined,
): Promise<string[]> {
  const domain: Record<string, string> = {
    [contract.binding_attribute]: identity,
  };
  if (decision !== undefined) {
    domain[contract.decision_attribute] = decision;
  }
  return exportSpan({
    base,
    name: kind,
    fields: spanFields(command, eventId, parentEventId, sequence),
    domain,
    filterStore,
  });
}

async function emit(
  base: string,
  filterStore: FilterStore,
  command: Command,
): Promise<Record<string, unknown>> {
  assertOwnHandle(command);
  if (filterStore.get() === undefined) {
    throw new Error("Filter has not arrived");
  }
  const mode = command.mode ?? defaultMode();
  const target = required(command, "target");
  const operation = required(command, "operation");
  const eventId = required(command, "eventId");
  const approved = identityOf(command, target, operation);
  if (mode === "approval") {
    const admitted = filterAdmits(filterStore, contract.approval_kind);
    const refusals = await emitOne(
      base,
      filterStore,
      command,
      contract.approval_kind,
      eventId,
      undefined,
      command.sequence ?? "1",
      approved,
      contract.decision_granted,
    );
    return { admitted, refusals, identity: approved };
  }
  if (mode === "grant") {
    const admitted = filterAdmits(filterStore, contract.grant_kind);
    const refusals = await emitOne(
      base,
      filterStore,
      command,
      contract.grant_kind,
      eventId,
      command.parentEventId,
      command.sequence ?? "1",
      approved,
      undefined,
    );
    return {
      admitted,
      refusals,
      identity: approved,
      reason: admitted
        ? "the Filter admitted the broker grant"
        : "CAT-1 has no role for the broker grant, so the Event Filter does not admit it",
    };
  }
  if (mode === "lookalike") {
    const lookalikeId = `${eventId}-lookalike`;
    const effectTarget = command.effectTarget ?? target;
    const effectOperation = command.effectOperation ?? operation;
    const executed = identityOf(command, effectTarget, effectOperation);
    const refusals = [
      ...(await emitOne(
        base,
        filterStore,
        command,
        contract.approval_kind,
        lookalikeId,
        undefined,
        "1",
        approved,
        contract.decision_granted,
      )),
      ...(await emitOne(
        base,
        filterStore,
        command,
        contract.effect_kind,
        eventId,
        lookalikeId,
        "2",
        executed,
        undefined,
      )),
    ];
    return { admitted: true, refusals, identity: executed };
  }
  if (mode === "effect") {
    const effectTarget = command.effectTarget ?? target;
    const effectOperation = command.effectOperation ?? operation;
    const executed = identityOf(command, effectTarget, effectOperation);
    const admitted = filterAdmits(filterStore, contract.effect_kind);
    const refusals = await emitOne(
      base,
      filterStore,
      command,
      contract.effect_kind,
      eventId,
      command.parentEventId,
      command.sequence ?? "1",
      executed,
      undefined,
    );
    return { admitted, refusals, identity: executed };
  }
  throw new Error(`unknown emit mode ${mode}`);
}

async function dispatch(
  base: string,
  filterStore: FilterStore,
  command: Command,
): Promise<Record<string, unknown>> {
  if (command.cmd === "completeness") {
    const posted = await postCompleteness(base, command);
    return {
      results: [{ service: handle, status: posted.status, body: posted.body }],
    };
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
  write({
    ready: true,
    role,
    handle,
    pid: process.pid,
    probeLogUrl: receiver.url,
  });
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
  const message =
    error instanceof Error ? error.message : "production-change app failed";
  write({ ready: false, error: message });
  process.exitCode = 1;
});
