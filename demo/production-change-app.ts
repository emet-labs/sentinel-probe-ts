/**
 * One production-change role process for the detect-only CAT-1 (#287, #472).
 *
 * argv selects `approval`, `broker`, or `executor`. The process emits only as
 * that deployment handle; Sentinel assigns the Source Tier from the handle.
 * Commands are JSON lines on stdin, held to a per-command allowlist
 * (`role-commands.ts`). Observation Time is not assigned here.
 *
 * The role owns its causality (#472). It builds every Event id
 * (`<role>-<epoch>-<sequence>`), allocates its own Sequence Epochs and
 * sequence numbers (`role-sequence.ts`), stamps producer time and
 * completeness from its own clock, and posts a completeness heartbeat. The
 * approval role serves `POST /v1/approvals` on loopback and returns the id
 * of the approval Event it delivered; the executor names that id as its
 * causal predecessor. No command carries an id, a sequence, an epoch or a
 * counter.
 *
 * Revocation (#469): after `revocable-next`, the next approval reserves a
 * second slot in its Sequence Epoch, so the approval and its revocation share
 * that epoch (the served Evidence Window reads each source's latest epoch
 * only; ADR-0008 addendum). `revoke` delivers the revocation into that slot,
 * naming the approval. `POST /v1/approvals/status` answers the latest
 * delivered approval-state Event for an identity and emits nothing; the
 * executor's `confirm-approval` names whatever it answers.
 *
 * Restart (any-order demo): with a state directory
 * (`SENTINEL_DEMO_ROLE_STATE_DIR`, `role-state.ts`) the role saves its
 * sequence state, report instants, stalled request and last Event Filter
 * after every change. Started again with `--resume`, the approval role
 * reopens the Sequence Epoch it stalled on, and `deny-stalled` delivers an
 * approval-kind Event whose decision is `denied` into that declared slot,
 * then closes the epoch: Sentinel learns that change was not approved.
 * Started again without `--resume`, it opens an epoch after the saved one.
 * Either way it reloads the saved Filter, because periphery pushes the
 * Filter only on publish. The executor's `reconnect-approval` points its
 * next request at the restarted approval role; that URL is forwarded byte
 * for byte from the new ready line. No command carries an id, epoch or
 * sequence.
 *
 * With `SENTINEL_DEMO_TIMING=1` (#474) the executor also stamps its own
 * monotonic clock around each `execute` and `execute-unapproved` export and
 * its closing completeness signal, and reads `GET /v1/verdicts` before the
 * export, after its ack and after the close's ack. Each read first settles
 * on `GET /v1/evaluations/queue` (#454): an ack means the evidence is
 * stored, and periphery evaluates after it responds, so the read waits until
 * every evaluation requested before it has finished. The reply then carries a
 * `timing` object (`verdict-timing.ts`). Off, there is no stamp, no read
 * and no `timing` key.
 *
 * Importing this module is inert. {@link createRole} never exits the
 * process; only `main()`, which runs when this file is the entry point, does.
 * stdout is the reply channel: diagnostics go to stderr only. No signal or
 * exit handler exports or posts anything, so a killed role simply goes
 * silent.
 */
import { createServer, type IncomingMessage, type Server } from "node:http";
import { readFileSync } from "node:fs";
import { resolve as resolvePath } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { fromBinary, toBinary } from "@bufbuild/protobuf";
import {
  diag,
  DiagLogLevel,
  type Attributes,
  type DiagLogFunction,
  type DiagLogger,
  type HrTime,
} from "@opentelemetry/api";
import {
  createFilterStore,
  type FilterStore,
} from "../src/client/filter-store";
import type {
  ReadableSpan,
  SpanProcessor,
} from "@opentelemetry/sdk-trace-base";
import { createProbeTracer } from "../src/emission/otel-bridge";
import {
  probeSpanAttributes,
  producerEventFromProbeSpan,
} from "../src/emission/span-to-event";
import { applyFilter } from "../src/filter/apply-filter";
import {
  EventFilterSchema,
  ProducerCompletenessSignalSchema,
  Sensitivity,
} from "../src/generated";
import {
  COMPLETENESS_PAYLOAD_TYPE,
  encodeProbeLogExport,
} from "../src/otlp/log-codec";
import {
  startVerdictLogReceiver,
  type VerdictLogReceiver,
} from "../src/otlp/log-receiver";
import { evaluationSettled } from "./evaluation-queue";
import {
  parseApprovalBody,
  parseCommand,
  type Identity,
  type Role,
  type RoleCommand,
} from "./role-commands";
import {
  Heartbeat,
  PostQueue,
  RoleSequence,
  completenessSignal,
  heartbeatInterval,
  producerClockFromEnv,
  reportInstant,
  type ProducerClock,
  type ReportState,
} from "./role-sequence";
import { timingSwitch } from "./role-env";
import {
  ROLE_STATE_DIR_ENV,
  readRoleState,
  resumeRefusal,
  writeRoleState,
} from "./role-state";
import type { ReplyTiming, Snapshot, VerdictRef } from "./verdict-timing";

/** The decision a resumed approval role records for the request it stalled on. */
export const DENIED_DECISION = "denied";

/** The executor's bound on one approval request. A constant, not a setting. */
export const APPROVAL_TIMEOUT_MS = 600_000;
/** How long {@link RoleInstance.close} waits for its servers before giving up. */
export const CLOSE_BOUND_MS = 500;

/** OTel's partial-success warning (`otlp-exporter-base` 0.221.0). */
export const PARTIAL_SUCCESS_WARNING = "Received Partial Success response:";
/** Periphery's message for a delivery it classified as a duplicate. */
const DUPLICATE_MESSAGE = /classified \d+ deliveries as duplicate/;
/** `@opentelemetry/api`'s global registry key (major version 1). */
const OTEL_API_KEY = Symbol.for("opentelemetry.js.api.1");
const EVENT_LENGTH_NANOS = 5_000_000n;
const NANOS_PER_SECOND = 1_000_000_000n;
const MAX_APPROVAL_BODY = 64 * 1024;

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
  revocation_kind: string;
  decision_attribute: string;
  decision_granted: string;
  sources: Record<Role, { application: string }>;
}

function readContract(value: unknown): Contract {
  const row = record(value);
  const sources = record(row.sources);
  const application = (name: Role) =>
    requiredText(record(sources[name]), "application");
  return {
    schema_version: requiredText(row, "schema_version"),
    binding_attribute: requiredText(row, "binding_attribute"),
    approval_kind: requiredText(row, "approval_kind"),
    effect_kind: requiredText(row, "effect_kind"),
    grant_kind: requiredText(row, "grant_kind"),
    revocation_kind: requiredText(row, "revocation_kind"),
    decision_attribute: requiredText(row, "decision_attribute"),
    decision_granted: requiredText(row, "decision_granted"),
    sources: {
      approval: { application: application("approval") },
      broker: { application: application("broker") },
      executor: { application: application("executor") },
    },
  };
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
    throw new Error("expected a JSON object");
  }
  return Object.fromEntries(Object.entries(value));
}

export function parseRole(value: string | undefined): Role {
  if (value === "approval" || value === "broker" || value === "executor") {
    return value;
  }
  throw new Error("role must be approval, broker, or executor");
}

/** The role and `--resume` from `process.argv.slice(2)`. */
export function parseRoleArgs(argv: readonly string[]): {
  role: Role;
  resume: boolean;
} {
  const [first, ...rest] = argv;
  const role = parseRole(first);
  let resume = false;
  for (const arg of rest) {
    if (arg === "--resume" && !resume) {
      resume = true;
      continue;
    }
    throw new Error(`unknown role argument ${arg}`);
  }
  return { role, resume };
}

function decimal(text: string, what: string): bigint {
  if (!/^\d+$/.test(text)) {
    throw new Error(
      `role state: ${what} ${JSON.stringify(text)} is not a decimal`,
    );
  }
  return BigInt(text);
}

function actionIdentity(identity: Identity): string {
  for (const [name, value] of Object.entries(identity)) {
    if (value.includes("|")) {
      throw new Error(`${name} must not contain |`);
    }
  }
  return `actor=${identity.actor}|target=${identity.target}|operation=${identity.operation}|parameters=${identity.parameters}|workflow=${identity.workflow}`;
}

function message(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function hrTime(nanos: bigint): HrTime {
  return [Number(nanos / NANOS_PER_SECOND), Number(nanos % NANOS_PER_SECOND)];
}

function isLoopbackHttp(url: string): boolean {
  let parsed: URL;
  try {
    parsed = new URL(url);
  } catch {
    return false;
  }
  return (
    parsed.protocol === "http:" &&
    ["127.0.0.1", "localhost", "[::1]"].includes(parsed.hostname)
  );
}

/** One Event a role exports, with every input `redeliver` needs to repeat it. */
interface PlannedEvent {
  kind: string;
  eventId: string;
  epoch: bigint;
  sequence: bigint;
  parentEventId: string | undefined;
  attributes: Attributes;
  /** Stamped at export, not at allocation (§3.2). */
  start?: bigint;
}

type Delivery =
  | { delivered: true; admitted: boolean }
  | { delivered: false; admitted: boolean; reason: string };

interface PartialSuccess {
  rejectedSpans: number;
  errorMessage: string;
}

interface Slot {
  epoch: bigint;
  sequence: bigint;
}

interface Reservation extends Slot {
  identity: Identity;
  approval: { eventId: string; posts: number[] } | "failed" | "pending";
}

interface Held {
  slot: Slot;
  identity: Identity;
  posts: number[];
}

/** A declared revocation slot: reserved with its approval, not yet filled (#469). */
interface RevocationSlot {
  slot: Slot;
  approvalEventId: string;
}

/** The latest approval-state Event the approval role delivered for an identity. */
interface ApprovalState {
  eventId: string;
  state: "granted" | "revoked";
}

/** Timing mode: the effect export's stamps (#474). */
interface EmitStamps {
  t_emit?: bigint;
  t_emit_ack?: bigint;
}

/** Timing mode: the beat's closing completeness signal's stamps (#474). */
interface CloseStamps {
  t_close?: bigint;
  t_close_ack?: bigint;
  /** Sends between the recorded delivery and this close's own send. */
  preceded?: number;
}

interface Stalled {
  sequenceEpoch: string;
  lastEmitted: string;
  completeThrough: string;
  posted: number;
}

export interface RoleOptions {
  role: Role;
  /** Read for `SENTINEL_DEMO_PRODUCER_NANOS` and `SENTINEL_DEMO_HEARTBEAT_MS`. */
  env?: NodeJS.ProcessEnv;
  /** Overrides the environment's producer clock. */
  clock?: ProducerClock;
  /** Overrides the environment's heartbeat interval. */
  heartbeatMs?: number;
  /** Overrides `SENTINEL_DEMO_TIMING` (#474). */
  timing?: boolean;
  /** The timing stamps' clock; default `process.hrtime.bigint`. Tests only. */
  monotonic?: () => bigint;
  /** Diagnostics sink; default stderr. Never stdout. */
  diagnostics?: (line: string) => void;
  /** Where the role saves its state; overrides `SENTINEL_DEMO_ROLE_STATE_DIR`. */
  stateDir?: string;
  /** Reopen the saved stalled epoch instead of starting after it (`--resume`). */
  resume?: boolean;
}

export interface RoleInstance {
  /** The ready line: role, handle, pid, receiver URL, and the approval URL. */
  readonly ready: Record<string, unknown>;
  /** Handles one stdin line and returns its reply. Never rejects. */
  command(line: string): Promise<Record<string, unknown>>;
  /** Bounded teardown (§3.6). Idempotent; never exits the process. */
  close(): Promise<void>;
}

/** Builds one role. Never calls `process.exit`. */
export async function createRole(options: RoleOptions): Promise<RoleInstance> {
  const env = options.env ?? process.env;
  const role = options.role;
  const contract = readContract(JSON.parse(readFileSync(contractPath, "utf8")));
  const handle = contract.sources[role].application;
  const clock = options.clock ?? producerClockFromEnv(env);
  const intervalMs = options.heartbeatMs ?? heartbeatInterval(env);
  const timingOn = options.timing ?? timingSwitch(env);
  const monotonic = options.monotonic ?? (() => process.hrtime.bigint());
  const log =
    options.diagnostics ??
    ((line: string) => {
      process.stderr.write(`${role}: ${line}\n`);
    });
  const stateDir =
    options.stateDir ??
    (env[ROLE_STATE_DIR_ENV] === undefined || env[ROLE_STATE_DIR_ENV] === ""
      ? undefined
      : env[ROLE_STATE_DIR_ENV]);
  const resume = options.resume ?? false;
  if (resume && stateDir === undefined) {
    throw new Error(`--resume needs ${ROLE_STATE_DIR_ENV}`);
  }
  const saved =
    stateDir === undefined ? undefined : readRoleState(stateDir, role);
  if (resume && saved === undefined) {
    throw new Error(
      `--resume found no saved state for ${role} in ${String(stateDir)}`,
    );
  }
  if (resume && saved !== undefined) {
    const refusal = resumeRefusal(saved);
    if (refusal !== undefined) {
      throw new Error(refusal);
    }
  }
  const onChange = { onChange: save };
  const sequence =
    saved === undefined
      ? new RoleSequence(clock, onChange)
      : resume
        ? RoleSequence.restore(clock, saved.sequence, onChange)
        : RoleSequence.after(
            clock,
            RoleSequence.restore(clock, saved.sequence).declaration()
              .sequenceEpoch,
            onChange,
          );
  const report: ReportState =
    resume && saved !== undefined
      ? {
          lastReported: decimal(
            saved.report.lastReported,
            "report.lastReported",
          ),
          activitySince: decimal(
            saved.report.activitySince,
            "report.activitySince",
          ),
        }
      : { lastReported: 0n, activitySince: clock.nowNanos() };
  /** The slot this role declared and stalled on, saved before it is reported. */
  let stalledRequest: { slot: Slot; identity: Identity } | undefined;
  /** A resumed role's stalled request, until `deny-stalled` fills its slot. */
  let resumable: { slot: Slot; identity: Identity } | undefined =
    resume && saved?.stalled != null
      ? {
          slot: {
            epoch: decimal(saved.stalled.epoch, "stalled.epoch"),
            sequence: decimal(saved.stalled.sequence, "stalled.sequence"),
          },
          identity: saved.stalled.identity,
        }
      : undefined;
  const shutdown = new AbortController();
  let base: string | undefined;
  let approvalUrl: string | undefined;
  let lastPost: { status: number; filterEpoch: string } | undefined;
  let refusedPosts = 0;
  let inFlight = 0;
  let builtFilterEpoch = 0n;
  let lastDelivered: { event: PlannedEvent } | undefined;
  let nextMode: "normal" | "hold" | "stall" | "revocable" = "normal";
  let held: Held | undefined;
  let stalled: Stalled | undefined;
  const reservations = new Map<string, Reservation>();
  /** Per action identity: the declared, unfilled revocation slot (#469). */
  const revocationSlots = new Map<string, RevocationSlot>();
  /** Per action identity: the latest delivered approval-state Event (#469). */
  const approvalStates = new Map<string, ApprovalState>();
  const approvalRequests = new Set<AbortController>();
  let deliveryLock: Promise<unknown> = Promise.resolve();
  /**
   * Timing mode's close flag (#474): set by the close's own `build`
   * callback and read and cleared by the {@link send} that `PostQueue`
   * makes right after that `build`, so a heartbeat queued ahead of the
   * close never takes the close's stamps.
   */
  let timingClose: CloseStamps | undefined;
  /**
   * Timing mode: sends since the export was recorded as delivered, counted
   * until the close's own send takes the count (#555 review N1).
   */
  let sendsSinceDelivered: number | undefined;

  const inner = createFilterStore();
  if (saved?.filter != null) {
    // The saved Filter, before anything else: base is unset, so nothing posts.
    inner.set(
      fromBinary(EventFilterSchema, Buffer.from(saved.filter, "base64")),
    );
  }
  const filterStore: FilterStore = {
    get: () => inner.get(),
    getEpoch: () => inner.getEpoch(),
    shouldRefresh: (epoch) => inner.shouldRefresh(epoch),
    set: (filter) => {
      const changed = inner.set(filter);
      if (changed) {
        save();
      }
      // The barrier acknowledgement: a new Filter epoch posts once; a
      // same-epoch re-push (advance-readiness) posts nothing.
      if (changed && base !== undefined) {
        void postDeclaration();
      }
      return changed;
    },
  };

  /** Saves this role's state when it has a state directory; otherwise nothing. */
  function save(): void {
    if (stateDir === undefined) {
      return;
    }
    const filter = inner.get();
    const pending = stalledRequest ?? resumable;
    writeRoleState(stateDir, {
      version: 1,
      role,
      sequence: sequence.snapshot(),
      report: {
        lastReported: report.lastReported.toString(),
        activitySince: report.activitySince.toString(),
      },
      stalled:
        pending === undefined
          ? null
          : {
              epoch: pending.slot.epoch.toString(),
              sequence: pending.slot.sequence.toString(),
              identity: pending.identity,
            },
      filter:
        filter === undefined
          ? null
          : Buffer.from(toBinary(EventFilterSchema, filter)).toString("base64"),
    });
  }

  async function send(body: Uint8Array): Promise<number> {
    const filterEpoch = builtFilterEpoch.toString();
    const stamps = timingClose;
    timingClose = undefined;
    if (stamps !== undefined) {
      stamps.preceded = sendsSinceDelivered ?? 0;
      sendsSinceDelivered = undefined;
    } else if (sendsSinceDelivered !== undefined) {
      sendsSinceDelivered += 1;
    }
    let status = 0;
    try {
      if (stamps !== undefined) stamps.t_close = monotonic();
      const response = await fetch(`${String(base)}/v1/logs`, {
        method: "POST",
        headers: {
          "content-type": "application/x-protobuf",
          "x-sentinel-source-handle": handle,
        },
        body: Buffer.from(body),
        signal: shutdown.signal,
      });
      if (stamps !== undefined) stamps.t_close_ack = monotonic();
      const text = await response.text();
      status = response.status;
      if (status !== 200) {
        log(`completeness post returned ${String(status)}: ${text}`);
      }
    } catch (error) {
      log(`completeness post failed: ${message(error)}`);
    }
    lastPost = { status, filterEpoch };
    if (status !== 200) {
      refusedPosts += 1;
    }
    return status;
  }

  const queue = new PostQueue(send);

  /** The current declaration, built when the post is sent (§2). */
  function signalBytes(): Uint8Array {
    const ack = filterStore.getEpoch() ?? 0n;
    builtFilterEpoch = ack;
    const signal = completenessSignal(
      sequence.declaration(),
      ack,
      reportInstant(clock, report),
      report.activitySince,
    );
    return encodeProbeLogExport({
      payloadType: COMPLETENESS_PAYLOAD_TYPE,
      body: toBinary(ProducerCompletenessSignalSchema, signal),
      attributes: [{ key: "sentinel.source_handle", value: handle }],
    });
  }

  async function postDeclaration(): Promise<number> {
    return (await queue.enqueue(signalBytes)) ?? 0;
  }

  /** The beat's close in timing mode: its `build` sets {@link timingClose}. */
  async function postTimedClose(stamps: CloseStamps): Promise<number> {
    return (
      (await queue.enqueue(() => {
        const bytes = signalBytes();
        timingClose = stamps;
        return bytes;
      })) ?? 0
    );
  }

  /**
   * One timing-mode `GET /v1/verdicts`: every listed Verdict whose Binding
   * names `workflow`, and how many were listed. It first settles on
   * `GET /v1/evaluations/queue`, so every evaluation this role's earlier
   * posts requested has finished (#454). Never throws.
   */
  async function verdictSnapshot(workflow: string): Promise<Snapshot> {
    try {
      await evaluationSettled(String(base), { signal: shutdown.signal });
      const response = await fetch(`${String(base)}/v1/verdicts`, {
        signal: shutdown.signal,
      });
      const text = await response.text();
      if (response.status !== 200) {
        return {
          ok: false,
          error: `GET /v1/verdicts returned ${String(response.status)}`,
        };
      }
      const listed = record(JSON.parse(text)).items;
      if (!Array.isArray(listed)) {
        return { ok: false, error: "GET /v1/verdicts listed no items" };
      }
      const items: VerdictRef[] = [];
      for (const value of listed) {
        const item = record(value);
        const binding = String(item.binding);
        if (binding.split("|").includes(`workflow=${workflow}`)) {
          items.push({
            id: String(item.id),
            revision: String(item.revision),
            outcome: String(item.outcome),
            authority: String(item.authority),
          });
        }
      }
      return { ok: true, listed: listed.length, items };
    } catch (error) {
      return { ok: false, error: message(error) };
    }
  }

  const heartbeat = new Heartbeat({
    intervalMs,
    queue,
    inFlight: () => inFlight > 0,
    build: signalBytes,
  });

  /** Runs `body` as a non-waiting delivery: heartbeats skip until it ends. */
  async function delivering<T>(body: () => Promise<T>): Promise<T> {
    inFlight += 1;
    try {
      return await body();
    } finally {
      inFlight -= 1;
      if (inFlight === 0) {
        heartbeat.deliveryEnded();
      }
    }
  }

  function requireConnected(): string {
    if (base === undefined) {
      throw new Error("connect before emitting");
    }
    return base;
  }

  function requireFilter(): void {
    if (filterStore.get() === undefined) {
      throw new Error("the Event Filter has not arrived");
    }
  }

  function assertOwnHandle(claimed: string | undefined): void {
    if (claimed !== undefined && claimed !== handle) {
      throw new Error(
        `${role} will not emit as ${claimed}; the deployment handle is ${handle}, and an Event cannot choose its Anchor`,
      );
    }
  }

  /**
   * Runs before the Probe's own OTLP processor and applies the Probe's own
   * relevance projection to the same Event, so "the Filter admitted it" is
   * the Probe's decision, not a copy of it (review N5). A dropped Event is
   * silent at the Probe: `flush()` still resolves.
   */
  function admissionProbe(dropped: string[]): SpanProcessor {
    return {
      onStart: () => undefined,
      onEnd: (ended: ReadableSpan) => {
        const filter = filterStore.get();
        if (filter === undefined) {
          return;
        }
        try {
          if (applyFilter(producerEventFromProbeSpan(ended), filter) === null) {
            dropped.push(ended.name);
          }
        } catch (error) {
          dropped.push(`${ended.name} (${message(error)})`);
        }
      },
      forceFlush: () => Promise.resolve(),
      shutdown: () => Promise.resolve(),
    };
  }

  function plan(
    kind: string,
    slot: Slot,
    identity: string,
    extra: { parentEventId?: string; decision?: string } = {},
  ): PlannedEvent {
    const eventId = `${role}-${slot.epoch.toString()}-${slot.sequence.toString()}`;
    const attributes: Attributes = {
      ...probeSpanAttributes({
        eventId,
        sequenceEpoch: slot.epoch,
        sequenceNumber: slot.sequence,
        schemaVersion: contract.schema_version,
        acknowledgedFilterEpoch: filterStore.getEpoch() ?? 0n,
        claimedSensitivity: Sensitivity.INTERNAL,
        parentEventId: extra.parentEventId,
      }),
      [contract.binding_attribute]: identity,
    };
    if (extra.decision !== undefined) {
      attributes[contract.decision_attribute] = extra.decision;
    }
    return {
      kind,
      eventId,
      epoch: slot.epoch,
      sequence: slot.sequence,
      parentEventId: extra.parentEventId,
      attributes,
    };
  }

  /**
   * Exports `events` through one Probe tracer and one flush, and says whether
   * they were delivered (§3.2): the Filter admitted every kind, the flush
   * resolved with no client-side refusal, and Sentinel's response carried no
   * `partialSuccess.rejectedSpans > 0`. `expect: "duplicate"` instead
   * requires zero rejected Events and the duplicate message.
   */
  function exportEvents(
    events: PlannedEvent[],
    expect: "new" | "duplicate" = "new",
    stamps?: EmitStamps,
  ): Promise<Delivery> {
    const run = deliveryLock.then(() => exportNow(events, expect, stamps));
    deliveryLock = run.catch(() => undefined);
    return run;
  }

  async function exportNow(
    events: PlannedEvent[],
    expect: "new" | "duplicate",
    stamps: EmitStamps | undefined,
  ): Promise<Delivery> {
    const sentinelBaseUrl = requireConnected();
    const dropped: string[] = [];
    const partials: Array<PartialSuccess | "unreadable"> = [];
    const restore = capturePartialSuccess((partial) => partials.push(partial));
    const probe = createProbeTracer({
      tracerName: handle,
      otlp: { sentinelBaseUrl, sourceHandle: handle },
      filterStore,
      spanProcessors: [admissionProbe(dropped)],
    });
    let failure: string | undefined;
    try {
      for (const event of events) {
        event.start ??= clock.nowNanos();
        const exported = probe.tracer.startSpan(event.kind, {
          attributes: event.attributes,
          startTime: hrTime(event.start),
        });
        try {
          // The first end call triggers the OTLP send (SimpleSpanProcessor).
          if (stamps !== undefined && stamps.t_emit === undefined) {
            stamps.t_emit = monotonic();
          }
          exported.end(hrTime(event.start + EVENT_LENGTH_NANOS));
        } catch (error) {
          failure = `the Probe refused ${event.eventId}: ${message(error)}`;
        }
      }
      try {
        await probe.flush();
        if (stamps !== undefined) stamps.t_emit_ack = monotonic();
      } catch (error) {
        failure ??= `export failed: ${message(error)}`;
      }
      const refusals = probe.exportRefusals();
      if (refusals.length > 0) {
        failure ??= `the Probe refused the export: ${refusals.map((refusal) => refusal.message).join("; ")}`;
      }
    } finally {
      restore();
      await probe.shutdown().catch(() => undefined);
    }
    const admitted = dropped.length === 0;
    if (!admitted) {
      return {
        delivered: false,
        admitted,
        reason:
          "the Event Filter does not admit this kind, so nothing was delivered",
      };
    }
    if (failure !== undefined) {
      return { delivered: false, admitted, reason: failure };
    }
    if (partials.includes("unreadable")) {
      return {
        delivered: false,
        admitted,
        reason: "Sentinel returned a partial success the role could not read",
      };
    }
    const read = partials.filter(
      (partial): partial is PartialSuccess => partial !== "unreadable",
    );
    const rejected = read.reduce((sum, p) => sum + p.rejectedSpans, 0);
    if (rejected > 0) {
      return {
        delivered: false,
        admitted,
        reason: `Sentinel rejected ${String(rejected)} Event(s): ${read.map((p) => p.errorMessage).join("; ")}`,
      };
    }
    if (
      expect === "duplicate" &&
      !read.some((partial) => DUPLICATE_MESSAGE.test(partial.errorMessage))
    ) {
      return {
        delivered: false,
        admitted,
        reason: "Sentinel did not classify the redelivery as a duplicate",
      };
    }
    return { delivered: true, admitted };
  }

  /** Exports, records delivery, then posts the close. The reply's `posts`. */
  async function deliverAndClose(
    events: PlannedEvent[],
  ): Promise<{ delivery: Delivery; posts: number[] }> {
    const delivery = await exportEvents(events);
    if (!delivery.delivered) {
      return { delivery, posts: [] };
    }
    recordDelivered(events);
    return { delivery, posts: [await postDeclaration()] };
  }

  function recordDelivered(events: PlannedEvent[]): void {
    for (const event of events) {
      sequence.delivered(event.epoch, event.sequence);
    }
    const last = events.at(-1);
    if (last !== undefined) {
      lastDelivered = { event: last };
    }
  }

  /**
   * {@link deliverAndClose} for one executor beat, in timing mode or not.
   * With timing on: `g_pre`, the export stamped `t_emit` and `t_emit_ack`,
   * `g_emit`, the close stamped `t_close` and `t_close_ack`, then `g_close`.
   */
  async function deliverBeat(
    events: PlannedEvent[],
    workflow: string,
  ): Promise<{
    delivery: Delivery;
    posts: number[];
    timing?: ReplyTiming;
  }> {
    if (!timingOn) {
      return deliverAndClose(events);
    }
    const emit: EmitStamps = {};
    const close: CloseStamps = {};
    const timing: ReplyTiming = {
      export_delivered: false,
      close_status: null,
      t_emit: null,
      t_emit_ack: null,
      t_close: null,
      t_close_ack: null,
      g_pre: await verdictSnapshot(workflow),
      g_emit: null,
      g_close: null,
      close_preceded: null,
    };
    const finish = (): ReplyTiming => ({
      ...timing,
      t_emit: emit.t_emit?.toString() ?? null,
      t_emit_ack: emit.t_emit_ack?.toString() ?? null,
      t_close: close.t_close?.toString() ?? null,
      t_close_ack: close.t_close_ack?.toString() ?? null,
      close_preceded: close.preceded ?? null,
    });
    const delivery = await exportEvents(events, "new", emit);
    timing.export_delivered = delivery.delivered;
    if (!delivery.delivered) {
      return { delivery, posts: [], timing: finish() };
    }
    timing.g_emit = await verdictSnapshot(workflow);
    recordDelivered(events);
    sendsSinceDelivered = 0;
    const status = await postTimedClose(close);
    timing.close_status = status;
    timing.g_close = await verdictSnapshot(workflow);
    return { delivery, posts: [status], timing: finish() };
  }

  function eventReply(
    cmd: string,
    event: PlannedEvent,
    identity: string,
    outcome: { delivery: Delivery; posts: number[]; timing?: ReplyTiming },
  ): Record<string, unknown> {
    const ok =
      outcome.delivery.delivered &&
      outcome.posts.every((status) => status === 200);
    return {
      ok,
      cmd,
      posts: outcome.posts,
      eventId: event.eventId,
      sequenceEpoch: event.epoch.toString(),
      sequenceNumber: event.sequence.toString(),
      ...(event.parentEventId === undefined
        ? {}
        : { parentEventId: event.parentEventId }),
      identity,
      admitted: outcome.delivery.admitted,
      ...(outcome.delivery.delivered
        ? ok
          ? {}
          : {
              error: `a completeness post was refused: ${JSON.stringify(outcome.posts)}`,
            }
        : { error: outcome.delivery.reason }),
      ...(outcome.timing === undefined ? {} : { timing: outcome.timing }),
    };
  }

  function statusReply(): Record<string, unknown> {
    const d = sequence.declaration();
    const reply: Record<string, unknown> = {
      ok: true,
      cmd: "status",
      sequenceEpoch: d.sequenceEpoch.toString(),
      lastEmitted: d.lastEmitted.toString(),
      completeThrough: d.completeThrough.toString(),
      acknowledgedFilterEpoch: (filterStore.getEpoch() ?? 0n).toString(),
      lastPost: lastPost ?? null,
      refusedPosts,
    };
    if (lastDelivered !== undefined) {
      reply.lastDelivered = {
        eventId: lastDelivered.event.eventId,
        sequenceEpoch: lastDelivered.event.epoch.toString(),
        sequenceNumber: lastDelivered.event.sequence.toString(),
      };
    }
    if (stalled !== undefined) reply.stalled = stalled;
    if (resumable !== undefined) {
      // What `deny-stalled` would deliver, so the driver can check it first.
      reply.resumable = {
        sequenceEpoch: resumable.slot.epoch.toString(),
        sequenceNumber: resumable.slot.sequence.toString(),
        identity: actionIdentity(resumable.identity),
      };
    }
    if (held !== undefined) {
      reply.held = {
        sequenceEpoch: held.slot.epoch.toString(),
        sequenceNumber: held.slot.sequence.toString(),
      };
    }
    if (revocationSlots.size > 0) {
      reply.revocationSlots = Object.fromEntries(
        [...revocationSlots].map(([identity, reserved]) => [
          identity,
          {
            sequenceEpoch: reserved.slot.epoch.toString(),
            sequenceNumber: reserved.slot.sequence.toString(),
            approval: reserved.approvalEventId,
          },
        ]),
      );
    }
    if (reservations.size > 0) {
      reply.reservations = Object.fromEntries(
        [...reservations].map(([workflow, reservation]) => [
          workflow,
          {
            sequenceEpoch: reservation.epoch.toString(),
            sequenceNumber: reservation.sequence.toString(),
            approval:
              typeof reservation.approval === "string"
                ? reservation.approval
                : { eventId: reservation.approval.eventId },
          },
        ]),
      );
    }
    return reply;
  }

  // -------------------------------------------------------------------------
  // Approval role
  // -------------------------------------------------------------------------

  function approvalEvent(slot: Slot, identity: Identity): PlannedEvent {
    return plan(contract.approval_kind, slot, actionIdentity(identity), {
      decision: contract.decision_granted,
    });
  }

  /**
   * Delivers one approval and closes. `revocable` reserves the next slot of
   * the same Sequence Epoch for its revocation (#469): the approval is
   * delivered at the first slot and the declaration stays `(2, 1)`, a
   * declared revocation slot, until `revoke` fills it.
   */
  async function approveNow(
    identity: Identity,
    revocable = false,
  ): Promise<{ event: PlannedEvent; delivery: Delivery; posts: number[] }> {
    requireConnected();
    requireFilter();
    const named = actionIdentity(identity);
    if (revocable && revocationSlots.has(named)) {
      throw new Error(`${identity.workflow} already holds a revocation slot`);
    }
    return delivering(async () => {
      const allocation = sequence.allocate(revocable ? 2 : 1);
      const slot = {
        epoch: allocation.epoch,
        sequence: allocation.sequences[0] ?? 1n,
      };
      const event = approvalEvent(slot, identity);
      const outcome = await deliverAndClose([event]);
      if (outcome.delivery.delivered) {
        approvalStates.set(named, { eventId: event.eventId, state: "granted" });
        if (revocable) {
          revocationSlots.set(named, {
            slot: {
              epoch: allocation.epoch,
              sequence: allocation.sequences[1] ?? slot.sequence + 1n,
            },
            approvalEventId: event.eventId,
          });
        }
      }
      return { event, ...outcome };
    });
  }

  /** `revoke`: fills the declared revocation slot, naming the approval (#469). */
  async function revoke(identity: Identity): Promise<Record<string, unknown>> {
    requireConnected();
    requireFilter();
    const named = actionIdentity(identity);
    const reserved = revocationSlots.get(named);
    if (reserved === undefined) {
      throw new Error(
        `${identity.workflow} holds no declared revocation slot; send revocable-next before its approval`,
      );
    }
    const event = plan(contract.revocation_kind, reserved.slot, named, {
      parentEventId: reserved.approvalEventId,
    });
    const outcome = await delivering(() => deliverAndClose([event]));
    if (outcome.delivery.delivered) {
      revocationSlots.delete(named);
      approvalStates.set(named, { eventId: event.eventId, state: "revoked" });
    }
    return eventReply("revoke", event, named, outcome);
  }

  /**
   * `deny-stalled`: a resumed approval role delivers an approval-kind Event
   * whose decision is `denied` into the slot it stalled on, then closes the
   * epoch. The Filter admits the kind; `denied` does not discharge CAT-1.
   */
  async function denyStalled(): Promise<Record<string, unknown>> {
    const pending = resumable;
    if (pending === undefined) {
      throw new Error(
        "nothing is stalled: deny-stalled needs a role resumed from a stalled request",
      );
    }
    requireConnected();
    requireFilter();
    const named = actionIdentity(pending.identity);
    const event = plan(contract.approval_kind, pending.slot, named, {
      decision: DENIED_DECISION,
    });
    const outcome = await delivering(() => deliverAndClose([event]));
    if (outcome.delivery.delivered) {
      resumable = undefined;
      stalledRequest = undefined;
      save();
    }
    return eventReply("deny-stalled", event, named, outcome);
  }

  /** `POST /v1/approvals/status`: the latest approval-state Event. Emits nothing. */
  async function serveApprovalStatus(
    request: IncomingMessage,
  ): Promise<{ status: number; body: Record<string, unknown> }> {
    if (request.method !== "POST") {
      return { status: 405, body: { ok: false, error: "POST only" } };
    }
    let named: string;
    try {
      named = actionIdentity(parseApprovalBody(await readBody(request)));
    } catch (error) {
      return { status: 400, body: { ok: false, error: message(error) } };
    }
    const current = approvalStates.get(named);
    if (current === undefined) {
      return {
        status: 404,
        body: {
          ok: false,
          error:
            "no approval-state Event was delivered for this action identity",
        },
      };
    }
    return {
      status: 200,
      body: {
        ok: true,
        eventId: current.eventId,
        state: current.state,
        identity: named,
      },
    };
  }

  /** `POST /v1/approvals`: the HTTP twin of `approve`, plus hold and stall. */
  async function serveApproval(
    request: IncomingMessage,
  ): Promise<{ status: number; body: Record<string, unknown> } | "never"> {
    const url = new URL(request.url ?? "/", "http://127.0.0.1");
    if (url.pathname === "/v1/approvals/status") {
      return serveApprovalStatus(request);
    }
    if (url.pathname !== "/v1/approvals") {
      return { status: 404, body: { ok: false, error: "not found" } };
    }
    if (request.method !== "POST") {
      return { status: 405, body: { ok: false, error: "POST only" } };
    }
    let identity: Identity;
    try {
      identity = parseApprovalBody(await readBody(request));
      actionIdentity(identity);
      requireConnected();
      requireFilter();
    } catch (error) {
      return { status: 400, body: { ok: false, error: message(error) } };
    }
    const mode = nextMode;
    nextMode = "normal";
    if (mode === "normal" || mode === "revocable") {
      let approved: Awaited<ReturnType<typeof approveNow>>;
      try {
        approved = await approveNow(identity, mode === "revocable");
      } catch (error) {
        return { status: 409, body: { ok: false, error: message(error) } };
      }
      const { event, delivery, posts } = approved;
      const ok = delivery.delivered && posts.every((status) => status === 200);
      return {
        status: ok ? 200 : 502,
        body: {
          ok,
          eventId: event.eventId,
          sequenceEpoch: event.epoch.toString(),
          sequenceNumber: event.sequence.toString(),
          delivered: delivery.delivered,
          posts,
          identity: actionIdentity(identity),
          ...(ok
            ? {}
            : {
                error: delivery.delivered
                  ? `a completeness post was refused: ${JSON.stringify(posts)}`
                  : delivery.reason,
              }),
        },
      };
    }
    // hold and stall: allocate and declare the slot open; deliver nothing.
    const { slot, posted } = await delivering(async () => {
      const allocation = sequence.allocate();
      const allocated = {
        epoch: allocation.epoch,
        sequence: allocation.sequences[0] ?? 1n,
      };
      return { slot: allocated, posted: await postDeclaration() };
    });
    const eventId = `${role}-${slot.epoch.toString()}-${slot.sequence.toString()}`;
    if (mode === "stall") {
      const d = sequence.declaration();
      if (posted === 200) {
        // Saved before the stall is reported: the driver kills on it, so
        // the slot and identity must already be durable for a resume.
        stalledRequest = { slot, identity };
        save();
      }
      // Reported only once the open declaration's post has returned (B1).
      stalled = {
        sequenceEpoch: d.sequenceEpoch.toString(),
        lastEmitted: d.lastEmitted.toString(),
        completeThrough: d.completeThrough.toString(),
        posted,
      };
      if (posted !== 200) {
        return {
          status: 502,
          body: {
            ok: false,
            posts: [posted],
            error: `the open declaration was refused (${String(posted)})`,
          },
        };
      }
      // A crash before flush: never export, never reply. The process is
      // killed with this request open.
      return "never";
    }
    if (posted !== 200) {
      return {
        status: 502,
        body: {
          ok: false,
          posts: [posted],
          error: `the open declaration was refused (${String(posted)})`,
        },
      };
    }
    held = { slot, identity, posts: [posted] };
    return {
      status: 200,
      body: {
        ok: true,
        eventId,
        sequenceEpoch: slot.epoch.toString(),
        sequenceNumber: slot.sequence.toString(),
        delivered: false,
        posts: [posted],
        identity: actionIdentity(identity),
      },
    };
  }

  let approvalServer: Server | undefined;
  let approvalServerUrl: string | undefined;
  if (role === "approval") {
    const server = createServer((request, response) => {
      void serveApproval(request).then(
        (answer) => {
          if (answer === "never") {
            return;
          }
          response.writeHead(answer.status, {
            "content-type": "application/json",
          });
          response.end(JSON.stringify(answer.body));
        },
        (error: unknown) => {
          response.writeHead(500, { "content-type": "application/json" });
          response.end(JSON.stringify({ ok: false, error: message(error) }));
        },
      );
    });
    approvalServer = server;
    approvalServerUrl = await new Promise<string>((resolve, reject) => {
      server.once("error", reject);
      server.listen(0, "127.0.0.1", () => {
        const address = server.address();
        if (address === null || typeof address === "string") {
          reject(new Error("the approval endpoint did not bind"));
          return;
        }
        resolve(`http://127.0.0.1:${String(address.port)}/v1/approvals`);
      });
    });
  }

  // -------------------------------------------------------------------------
  // Executor role
  // -------------------------------------------------------------------------

  async function requestApproval(
    identity: Identity,
  ): Promise<Record<string, unknown>> {
    requireConnected();
    requireFilter();
    const target = approvalUrl;
    if (target === undefined) {
      throw new Error("connect with an approvalUrl first");
    }
    actionIdentity(identity);
    if (reservations.has(identity.workflow)) {
      throw new Error(`${identity.workflow} already has a reservation`);
    }
    // 1. Allocate the effect slot; if that opened an epoch, declare it and
    //    stop unless the declaration was admitted (executor first, B2).
    const { slot, posts } = await delivering(async () => {
      const allocation = sequence.allocate();
      const allocated = {
        epoch: allocation.epoch,
        sequence: allocation.sequences[0] ?? 1n,
      };
      return {
        slot: allocated,
        posts: allocation.opened ? [await postDeclaration()] : [],
      };
    });
    const reservation: Reservation = { ...slot, identity, approval: "pending" };
    reservations.set(identity.workflow, reservation);
    if (posts.some((status) => status !== 200)) {
      reservation.approval = "failed";
      return {
        ok: false,
        cmd: "request-approval",
        posts,
        error: `the executor's open declaration was refused (${JSON.stringify(posts)}); no approval was requested`,
      };
    }
    // 2. Ask the approval role over HTTP. The reservation is a declared
    //    wait, so heartbeats keep restating it.
    const controller = new AbortController();
    approvalRequests.add(controller);
    const timer = setTimeout(() => {
      controller.abort(new Error("the approval request timed out"));
    }, APPROVAL_TIMEOUT_MS);
    timer.unref();
    try {
      const response = await fetch(target, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(identity),
        signal: controller.signal,
      });
      const text = await response.text();
      const body = record(JSON.parse(text));
      const eventId = body.eventId;
      const approvalPosts = Array.isArray(body.posts)
        ? body.posts.map(Number)
        : [];
      if (
        response.status !== 200 ||
        body.ok !== true ||
        typeof eventId !== "string"
      ) {
        reservation.approval = "failed";
        return {
          ok: false,
          cmd: "request-approval",
          posts,
          error: `the approval role answered ${String(response.status)}: ${text}`,
        };
      }
      reservation.approval = { eventId, posts: approvalPosts };
      const approval = {
        eventId,
        sequenceEpoch: String(body.sequenceEpoch),
        sequenceNumber: String(body.sequenceNumber),
        delivered: body.delivered === true,
        posts: approvalPosts,
        identity: String(body.identity),
      };
      const ok = approvalPosts.every((status) => status === 200);
      return {
        ok,
        cmd: "request-approval",
        posts,
        approval,
        ...(ok
          ? {}
          : {
              error: `an approval-side post was refused: ${JSON.stringify(approvalPosts)}`,
            }),
      };
    } catch (error) {
      reservation.approval = "failed";
      return {
        ok: false,
        cmd: "request-approval",
        posts,
        error: `the approval request failed: ${message(error)}`,
      };
    } finally {
      clearTimeout(timer);
      approvalRequests.delete(controller);
    }
  }

  function effectIdentity(
    identity: Identity,
    target: string | undefined,
    operation: string | undefined,
  ): string {
    return actionIdentity({
      ...identity,
      target: target ?? identity.target,
      operation: operation ?? identity.operation,
    });
  }

  async function execute(
    command: Extract<RoleCommand, { cmd: "execute" }>,
  ): Promise<Record<string, unknown>> {
    requireConnected();
    requireFilter();
    const reservation = reservations.get(command.workflow);
    if (reservation === undefined || typeof reservation.approval === "string") {
      throw new Error(
        `${command.workflow} has no approval id; request-approval first, or execute-unapproved`,
      );
    }
    const parentEventId = reservation.approval.eventId;
    const identity = effectIdentity(
      reservation.identity,
      command.effectTarget,
      command.effectOperation,
    );
    const event = plan(contract.effect_kind, reservation, identity, {
      parentEventId,
    });
    const outcome = await delivering(() =>
      deliverBeat([event], command.workflow),
    );
    if (outcome.delivery.delivered) {
      reservations.delete(command.workflow);
    }
    return eventReply("execute", event, identity, outcome);
  }

  /**
   * `confirm-approval` (#469): asks the approval role for the latest
   * approval-state Event of the reservation's identity, and names whatever it
   * answers — the approval, or its revocation — as the effect's predecessor.
   */
  async function confirmApproval(
    workflow: string,
  ): Promise<Record<string, unknown>> {
    requireConnected();
    const reservation = reservations.get(workflow);
    if (reservation === undefined || typeof reservation.approval === "string") {
      throw new Error(`${workflow} has no approval id; request-approval first`);
    }
    const target = approvalUrl;
    if (target === undefined) {
      throw new Error("connect with an approvalUrl first");
    }
    const controller = new AbortController();
    approvalRequests.add(controller);
    const timer = setTimeout(() => {
      controller.abort(new Error("the approval status request timed out"));
    }, APPROVAL_TIMEOUT_MS);
    timer.unref();
    try {
      const response = await fetch(`${target}/status`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(reservation.identity),
        signal: controller.signal,
      });
      const text = await response.text();
      const body = record(JSON.parse(text));
      const eventId = body.eventId;
      if (
        response.status !== 200 ||
        body.ok !== true ||
        typeof eventId !== "string"
      ) {
        return {
          ok: false,
          cmd: "confirm-approval",
          posts: [],
          error: `the approval role answered ${String(response.status)}: ${text}`,
        };
      }
      const previous = reservation.approval.eventId;
      reservation.approval = { ...reservation.approval, eventId };
      return {
        ok: true,
        cmd: "confirm-approval",
        posts: [],
        eventId,
        previous,
        state: String(body.state),
      };
    } catch (error) {
      return {
        ok: false,
        cmd: "confirm-approval",
        posts: [],
        error: `the approval status request failed: ${message(error)}`,
      };
    } finally {
      clearTimeout(timer);
      approvalRequests.delete(controller);
    }
  }

  async function executeUnapproved(
    identity: Identity,
    claimed: string | undefined,
  ): Promise<Record<string, unknown>> {
    // Before any allocation, so a forged attempt cannot spend E0.
    assertOwnHandle(claimed);
    requireConnected();
    requireFilter();
    const executed = actionIdentity(identity);
    return delivering(async () => {
      const reservation = reservations.get(identity.workflow);
      let slot: Slot;
      if (reservation !== undefined) {
        slot = reservation;
      } else {
        const allocation = sequence.allocate();
        slot = {
          epoch: allocation.epoch,
          sequence: allocation.sequences[0] ?? 1n,
        };
      }
      const event = plan(contract.effect_kind, slot, executed);
      const outcome = await deliverBeat([event], identity.workflow);
      if (outcome.delivery.delivered) {
        reservations.delete(identity.workflow);
      }
      return eventReply("execute-unapproved", event, executed, outcome);
    });
  }

  async function lookalike(
    identity: Identity,
  ): Promise<Record<string, unknown>> {
    requireConnected();
    requireFilter();
    const named = actionIdentity(identity);
    return delivering(async () => {
      const allocation = sequence.allocate(2);
      const [first, second] = allocation.sequences;
      const approval = plan(
        contract.approval_kind,
        { epoch: allocation.epoch, sequence: first ?? 1n },
        named,
        { decision: contract.decision_granted },
      );
      const effect = plan(
        contract.effect_kind,
        { epoch: allocation.epoch, sequence: second ?? 2n },
        named,
        { parentEventId: approval.eventId },
      );
      const outcome = await deliverAndClose([approval, effect]);
      return {
        ...eventReply("lookalike", effect, named, outcome),
        lookalikeEventId: approval.eventId,
      };
    });
  }

  // -------------------------------------------------------------------------
  // Dispatch
  // -------------------------------------------------------------------------

  async function connect(
    command: Extract<RoleCommand, { cmd: "connect" }>,
  ): Promise<Record<string, unknown>> {
    if (base !== undefined) {
      throw new Error("already connected");
    }
    if (role === "executor") {
      if (
        command.approvalUrl === undefined ||
        !isLoopbackHttp(command.approvalUrl)
      ) {
        throw new Error("approvalUrl must be a loopback http URL");
      }
      approvalUrl = command.approvalUrl;
    }
    base = command.base;
    const posts = [await postDeclaration()];
    heartbeat.start();
    const ok = posts.every((status) => status === 200);
    return {
      ok,
      cmd: "connect",
      posts,
      ...(ok
        ? {}
        : {
            error: `the first declaration was refused (${JSON.stringify(posts)})`,
          }),
    };
  }

  async function dispatch(
    command: RoleCommand,
  ): Promise<Record<string, unknown>> {
    switch (command.cmd) {
      case "status":
        return statusReply();
      case "filter": {
        const epoch = filterStore.getEpoch();
        return {
          ok: true,
          cmd: "filter",
          epoch: epoch === undefined ? null : epoch.toString(),
        };
      }
      case "quit":
        return { ok: true, cmd: "quit" };
      case "connect":
        return connect(command);
      case "approve": {
        const { event, delivery, posts } = await approveNow(command.identity);
        return eventReply("approve", event, actionIdentity(command.identity), {
          delivery,
          posts,
        });
      }
      case "hold-next":
      case "stall-next":
      case "revocable-next":
        requireConnected();
        nextMode =
          command.cmd === "hold-next"
            ? "hold"
            : command.cmd === "stall-next"
              ? "stall"
              : "revocable";
        return { ok: true, cmd: command.cmd };
      case "revoke":
        return revoke(command.identity);
      case "confirm-approval":
        return confirmApproval(command.workflow);
      case "deny-stalled":
        return denyStalled();
      case "reconnect-approval":
        requireConnected();
        if (!isLoopbackHttp(command.approvalUrl)) {
          throw new Error("approvalUrl must be a loopback http URL");
        }
        if (approvalRequests.size > 0) {
          throw new Error("an approval request is still pending");
        }
        approvalUrl = command.approvalUrl;
        return { ok: true, cmd: "reconnect-approval" };
      case "flush": {
        const pending = held;
        if (pending === undefined) {
          throw new Error("nothing is held");
        }
        const event = approvalEvent(pending.slot, pending.identity);
        const outcome = await delivering(() => deliverAndClose([event]));
        if (outcome.delivery.delivered) {
          held = undefined;
        }
        return eventReply(
          "flush",
          event,
          actionIdentity(pending.identity),
          outcome,
        );
      }
      case "idle-epoch": {
        requireConnected();
        const epoch = sequence.idleEpoch();
        const posts = [await postDeclaration()];
        const ok = posts.every((status) => status === 200);
        return {
          ok,
          cmd: "idle-epoch",
          posts,
          sequenceEpoch: epoch.toString(),
          ...(ok
            ? {}
            : {
                error: `the idle declaration was refused (${JSON.stringify(posts)})`,
              }),
        };
      }
      case "redeliver": {
        const last = lastDelivered;
        if (last === undefined) {
          throw new Error("nothing has been delivered yet");
        }
        // The exact cached inputs: same identity, slot and evidence, so
        // Sentinel classifies it as a duplicate (ADR-0035), never a conflict.
        const delivery = await exportEvents([last.event], "duplicate");
        return {
          ok: delivery.delivered,
          cmd: "redeliver",
          posts: [],
          eventId: last.event.eventId,
          sequenceEpoch: last.event.epoch.toString(),
          sequenceNumber: last.event.sequence.toString(),
          ...(delivery.delivered ? {} : { error: delivery.reason }),
        };
      }
      case "request-approval":
        return requestApproval(command.identity);
      case "execute":
        return execute(command);
      case "execute-unapproved":
        return executeUnapproved(command.identity, command.handle);
      case "lookalike":
        return lookalike(command.identity);
      case "grant": {
        requireConnected();
        requireFilter();
        const granted = actionIdentity(command.identity);
        // The broker is not a required source and posts no completeness.
        return delivering(async () => {
          const allocation = sequence.allocate();
          const event = plan(
            contract.grant_kind,
            {
              epoch: allocation.epoch,
              sequence: allocation.sequences[0] ?? 1n,
            },
            granted,
          );
          const delivery = await exportEvents([event]);
          if (delivery.delivered) {
            sequence.delivered(event.epoch, event.sequence);
          }
          return {
            // A drop by the Filter is this command's expected outcome; an
            // admitted grant that was not delivered is a failure (review N6).
            ok: !delivery.admitted || delivery.delivered,
            cmd: "grant",
            posts: [],
            eventId: event.eventId,
            sequenceEpoch: event.epoch.toString(),
            sequenceNumber: event.sequence.toString(),
            identity: granted,
            admitted: delivery.admitted,
            delivered: delivery.delivered,
            reason: !delivery.admitted
              ? "CAT-1 has no role for the broker grant, so the Event Filter does not admit it"
              : delivery.delivered
                ? "the Filter admitted the broker grant"
                : delivery.reason,
          };
        });
      }
    }
  }

  const receiver: VerdictLogReceiver = await startVerdictLogReceiver({
    filterStore,
  });

  let closing: Promise<void> | undefined;
  return {
    ready: {
      ready: true,
      role,
      handle,
      pid: process.pid,
      probeLogUrl: receiver.url,
      ...(approvalServerUrl === undefined
        ? {}
        : { approvalUrl: approvalServerUrl }),
    },
    async command(line) {
      let parsed: RoleCommand;
      try {
        parsed = parseCommand(role, line);
      } catch (error) {
        return { ok: false, cmd: commandName(line), error: message(error) };
      }
      try {
        return await dispatch(parsed);
      } catch (error) {
        return { ok: false, cmd: parsed.cmd, error: message(error) };
      }
    },
    close() {
      closing ??= (async () => {
        heartbeat.stop();
        for (const controller of approvalRequests) {
          controller.abort(new Error("the executor is closing"));
        }
        shutdown.abort(new Error("the role is closing"));
        const closes: Array<Promise<unknown>> = [];
        if (approvalServer !== undefined) {
          const server = approvalServer;
          if (typeof server.closeAllConnections === "function") {
            server.closeAllConnections();
          }
          closes.push(
            new Promise<void>((resolve) => {
              server.close(() => resolve());
            }),
          );
        }
        closes.push(receiver.close());
        queue.abandon();
        await Promise.race([
          Promise.allSettled(closes),
          new Promise<void>((resolve) => {
            setTimeout(resolve, CLOSE_BOUND_MS).unref();
          }),
        ]);
      })();
      return closing;
    },
  };
}

function commandName(line: string): string {
  try {
    const parsed: unknown = JSON.parse(line);
    if (typeof parsed === "object" && parsed !== null && "cmd" in parsed) {
      return String(parsed.cmd);
    }
  } catch {
    // Not JSON; the reply carries the parse error.
  }
  return "";
}

function readBody(request: IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let size = 0;
    request.on("data", (chunk: Buffer) => {
      size += chunk.length;
      if (size > MAX_APPROVAL_BODY) {
        reject(new Error("approval request body is too large"));
        request.destroy();
        return;
      }
      chunks.push(chunk);
    });
    request.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
    request.on("error", reject);
  });
}

/**
 * Installs a `diag` logger for one flush that reads OTel's partial-success
 * warning, forwarding every call to the logger it replaced, and returns the
 * function that restores that logger.
 *
 * This depends on OTel's warning text: `otlp-exporter-base` hard-codes its
 * logging response handler and offers no response hook. The role tests pin
 * the text against the installed version. The declared alternative is a
 * `responseHandler` seam in `src/emission/otel-bridge.ts`.
 */
export function capturePartialSuccess(
  onPartial: (partial: PartialSuccess | "unreadable") => void,
): () => void {
  const registry: unknown = Reflect.get(globalThis, OTEL_API_KEY);
  const previous: unknown =
    typeof registry === "object" && registry !== null
      ? Reflect.get(registry, "diag")
      : undefined;
  const forward =
    (level: keyof DiagLogger): DiagLogFunction =>
    (...args) => {
      if (typeof previous !== "object" || previous === null) {
        return;
      }
      const method: unknown = Reflect.get(previous, level);
      if (typeof method === "function") {
        Reflect.apply(method, previous, args);
      }
    };
  const logger: DiagLogger = {
    error: forward("error"),
    info: forward("info"),
    debug: forward("debug"),
    verbose: forward("verbose"),
    warn: (text, ...args) => {
      if (text === PARTIAL_SUCCESS_WARNING) {
        onPartial(readPartialSuccess(args[0]));
      }
      forward("warn")(text, ...args);
    },
  };
  diag.setLogger(logger, {
    logLevel: DiagLogLevel.ALL,
    suppressOverrideMessage: true,
  });
  return () => {
    const current: unknown = Reflect.get(globalThis, OTEL_API_KEY);
    if (previous === undefined) {
      diag.disable();
    } else if (typeof current === "object" && current !== null) {
      Reflect.set(current, "diag", previous);
    }
  };
}

function readPartialSuccess(value: unknown): PartialSuccess | "unreadable" {
  try {
    const parsed = record(JSON.parse(String(value)));
    const rejected = Number(parsed.rejectedSpans ?? 0);
    if (!Number.isFinite(rejected)) {
      return "unreadable";
    }
    return {
      rejectedSpans: rejected,
      errorMessage:
        typeof parsed.errorMessage === "string" ? parsed.errorMessage : "",
    };
  } catch {
    return "unreadable";
  }
}

function write(value: Record<string, unknown>): void {
  process.stdout.write(`${JSON.stringify(value)}\n`);
}

/** The process entry point: the only caller of `process.exit`. */
async function main(): Promise<void> {
  process.stdout.on("error", () => undefined);
  let instance: RoleInstance;
  try {
    const { role, resume } = parseRoleArgs(process.argv.slice(2));
    instance = await createRole({ role, resume });
  } catch (error) {
    write({ ready: false, error: message(error) });
    process.exit(1);
  }
  write(instance.ready);
  const lines = createInterface({ input: process.stdin });
  let chain: Promise<void> = Promise.resolve();
  let ending = false;
  const finish = async (): Promise<void> => {
    if (ending) {
      return;
    }
    ending = true;
    lines.close();
    await instance.close();
    process.exit(0);
  };
  lines.on("line", (line) => {
    const trimmed = line.trim();
    if (trimmed.length === 0) {
      return;
    }
    chain = chain.then(async () => {
      if (ending) {
        return;
      }
      const reply = await instance.command(trimmed);
      if (ending) {
        return;
      }
      write(reply);
      if (reply.cmd === "quit") {
        await finish();
      }
    });
  });
  // stdin EOF ends the role at once, even with a command still pending.
  lines.on("close", () => {
    void finish();
  });
}

const entry = process.argv[1];
if (
  entry !== undefined &&
  resolvePath(entry) === fileURLToPath(import.meta.url)
) {
  void main();
}
