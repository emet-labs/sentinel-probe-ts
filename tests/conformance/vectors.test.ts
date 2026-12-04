import { readFileSync } from "node:fs";
import { resolve, sep } from "node:path";
import { fileURLToPath } from "node:url";
import { create, fromBinary } from "@bufbuild/protobuf";
import { describe, expect, it } from "vitest";
import { z } from "zod";
import {
  DeliveryMode,
  DecisionAction,
  DecideResponseSchema,
  EventMatchSchema,
  EventFilterSchema,
  EvaluationMode,
  FailMode,
  Int128Schema,
  ProducerCompletenessSignalSchema,
  ProducerEventSchema,
  Readiness,
  SourceActivityState,
  SpecificationFilterSchema,
  VerdictOutcome,
  VerdictSchema,
} from "../../src/generated";
import {
  ProbeSpanExportError,
  producerEventFromProbeSpan,
} from "../../src/emission/span-to-event";
import {
  COMPLETENESS_PAYLOAD_TYPE,
  decodeProbeLogExport,
} from "../../src/otlp/log-codec";
import { startVerdictLogReceiver } from "../../src/otlp/log-receiver";
import { makeSpan } from "../otlp/span-stub";
import { writeConformanceReport } from "./report";
import { specSelects } from "../../src/filter/apply-filter";
import { enforcementGate } from "../../src/enforcement/enforcement-gate";
import { bigintToInt128, int128ToBigint } from "../../src/util/int128";

const root = fileURLToPath(
  new URL("../../../../testdata/probe-sdk-conformance/", import.meta.url),
);
const decimal = z.string().regex(/^(0|-?[1-9][0-9]*)$/);
const header = { format_version: z.literal("1.0.0") };
const int128Case = z
  .object({
    id: z.string().min(1),
    value: decimal,
    high: decimal,
    low: decimal,
  })
  .strict();
const int128Suite = z
  .object({
    ...header,
    kind: z.literal("int128"),
    cases: z.array(int128Case),
  })
  .strict();
const eventMatch = z
  .object({
    event_kinds: z.array(z.string()),
    delivery_mode: z.enum(["ship_async", "ask_and_block"]),
    projected_attribute_keys: z.array(z.string()),
  })
  .strict();
const specSuite = z
  .object({
    ...header,
    kind: z.literal("spec_match"),
    cases: z.array(
      z
        .object({
          id: z.string().min(1),
          specification_filter: z
            .object({
              event_match: eventMatch.nullable(),
              fail_mode: z.enum(["open", "closed"]),
            })
            .strict(),
          producer_event: z.object({ kind: z.string() }).strict(),
          expected: z.boolean(),
        })
        .strict(),
    ),
  })
  .strict();
const gateSpec = z
  .object({
    id: z.string().min(1),
    event_kinds: z.array(z.string()),
    delivery_mode: z.enum(["ship_async", "ask_and_block"]),
    evaluation_mode: z.literal("enforce"),
    readiness: z.literal("active"),
    latency_budget_ns: decimal,
    fail_mode: z.enum(["open", "closed"]),
    accepted_fail_mode: z.enum(["open", "closed"]),
  })
  .strict();
const gateSuite = z
  .object({
    ...header,
    kind: z.literal("enforcement_gate"),
    cases: z.array(
      z
        .object({
          id: z.string().min(1),
          filter: z
            .object({ epoch: decimal, specifications: z.array(gateSpec) })
            .strict()
            .nullable(),
          event: z.object({ kind: z.string() }).strict(),
          local_deadline_ns: decimal.nullable(),
          clock_reads_ns: z.array(decimal),
          decider: z
            .object({
              result: z.enum([
                "permit",
                "deny",
                "defer",
                "unspecified",
                "transport_error",
              ]),
            })
            .strict(),
          expected: z
            .object({
              kind: z.enum([
                "no-filter",
                "permit",
                "deny",
                "defer",
                "fail-open-permit",
                "fail-closed-deny",
              ]),
              reason: z.string().nullable(),
              decide_calls: z.number().int().nonnegative(),
              remaining_transport_budget_ns: decimal.optional(),
            })
            .strict(),
        })
        .strict(),
    ),
  })
  .strict();

function parse(path: string): unknown {
  return JSON.parse(readFileSync(`${root}${path}`, "utf8"));
}

function uniqueIds(cases: { id: string }[]): void {
  expect(new Set(cases.map(({ id }) => id)).size).toBe(cases.length);
}

function malformedCategory(path: string): string | undefined {
  const raw = readFileSync(`${root}${path}`, "utf8");
  if (path.includes("duplicate-key") && raw.match(/"kind"\s*:/g)?.length !== 1)
    return "duplicate-key";
  const value: Record<string, unknown> = JSON.parse(raw);
  if (value.format_version !== "1.0.0") return "version";
  if (!Object.hasOwn(value, "cases")) return "missing-field";
  if (
    Object.keys(value).some(
      (key) => !["format_version", "kind", "cases"].includes(key),
    )
  )
    return "unknown-field";
  if (
    !["spec_match", "int128", "enforcement_gate"].includes(String(value.kind))
  )
    return "unknown-token";
  if (value.kind === "int128") {
    const cases = z
      .array(
        z
          .object({
            id: z.string(),
            value: z.string(),
            high: z.string(),
            low: z.string(),
          })
          .passthrough(),
      )
      .safeParse(value.cases);
    if (!cases.success) return undefined;
    if (new Set(cases.data.map(({ id }) => id)).size !== cases.data.length)
      return "duplicate-id";
    if (
      cases.data.some((item) =>
        [item.value, item.high, item.low].some(
          (word) => !/^(0|-?[1-9][0-9]*)$/.test(word),
        ),
      )
    )
      return "integer-lexeme";
    if (
      cases.data.some(
        (item) =>
          BigInt(item.value) < -(2n ** 127n) ||
          BigInt(item.value) >= 2n ** 127n,
      )
    )
      return "integer-range";
  }
  return undefined;
}

const uint = z.string().regex(/^(0|[1-9][0-9]*)$/);
const otlpEvent = z
  .object({
    id: z.string().min(1),
    kind: z.string().min(1),
    sequence_epoch: uint,
    sequence_number: uint,
    predecessors: z.array(z.string().min(1)),
  })
  .strict();
const otlpSuite = z
  .object({
    format_version: z.literal("1.6.0"),
    kind: z.literal("otlp_signal"),
    cases: z.array(
      z
        .object({
          id: z.string().min(1),
          signal: z.enum([
            "trace",
            "completeness",
            "verdict",
            "event_filter",
            "decide_response",
          ]),
          path: z.string().min(1),
          reject: z.literal(true).optional(),
          events: z.array(otlpEvent).optional(),
          completeness: z
            .object({
              source_handle: z.string(),
              sequence_epoch: uint,
              last_emitted: uint,
              complete_through: uint,
              acknowledged_filter_epoch: uint,
              clock_domain_id: z.string(),
              occurrence_ns: uint,
              uncertainty_nanoseconds: uint,
              activity: z.enum(["active", "idle"]),
              predecessor_epoch: uint.optional(),
              sealed_at_ns: uint.optional(),
              superseded: z.boolean().optional(),
              attempted: uint.optional(),
            })
            .strict()
            .optional(),
          verdict: z
            .object({
              id: z.string(),
              outcome: z.enum(["satisfy", "violate", "inconclusive"]),
            })
            .strict()
            .optional(),
          event_filter: z
            .object({
              epoch: uint,
              specification_ids: z.array(z.string()),
            })
            .strict()
            .optional(),
          decide_response: z
            .object({
              request_id: z.string(),
              action: z.enum(["permit", "deny", "defer", "unspecified"]),
              specifications: z.array(
                z
                  .object({
                    id: z.string(),
                    action: z.enum(["permit", "deny", "defer", "unspecified"]),
                  })
                  .strict(),
              ),
            })
            .strict()
            .optional(),
        })
        .strict(),
    ),
  })
  .strict();
const activities = {
  active: SourceActivityState.ACTIVE,
  idle: SourceActivityState.INTENTIONALLY_IDLE,
} as const;
const outcomes = {
  satisfy: VerdictOutcome.SATISFY,
  violate: VerdictOutcome.VIOLATE,
  inconclusive: VerdictOutcome.INCONCLUSIVE,
} as const;
const actions = {
  permit: DecisionAction.PERMIT,
  deny: DecisionAction.DENY,
  defer: DecisionAction.DEFER,
  unspecified: DecisionAction.UNSPECIFIED,
} as const;

// The TypeScript SDK exports no pure inbound decoder, so a rejected DecideResponse golden is
// POSTed to a loopback production log receiver, which must refuse it with 400.
async function receiverStatus(bytes: Uint8Array): Promise<number> {
  const receiver = await startVerdictLogReceiver();
  try {
    const response = await fetch(receiver.url, {
      method: "POST",
      headers: { "content-type": "application/x-protobuf" },
      body: Buffer.from(bytes),
    });
    await response.arrayBuffer();
    return response.status;
  } finally {
    await receiver.close();
  }
}

function otlpBytes(relative: string): Uint8Array {
  const path = resolve(root, relative);
  if (!path.includes(`${sep}testdata${sep}otlp${sep}`)) {
    throw new Error(`otlp path escapes the golden directory: ${relative}`);
  }
  return readFileSync(path);
}

function traceEvents(bytes: Uint8Array) {
  return readSpans(bytes).map((span) =>
    producerEventFromProbeSpan(
      makeSpan({
        name: span.name,
        attributes: span.attributes,
        startTime: [
          Number(span.start / 1_000_000_000n),
          Number(span.start % 1_000_000_000n),
        ],
        parentSpanContext: span.parentSpanId.some((byte) => byte !== 0)
          ? {
              traceId: hex(span.traceId),
              spanId: hex(span.parentSpanId),
              traceFlags: 1,
            }
          : undefined,
      }),
    ),
  );
}

function oneLog(bytes: Uint8Array) {
  const records = decodeProbeLogExport(bytes);
  expect(records).toHaveLength(1);
  const record = records[0];
  if (record === undefined || record.body.kind !== "bytes") {
    throw new Error("log golden body is not protobuf bytes");
  }
  return { record, body: record.body.value };
}

function logAttribute(
  record: { attributes: { key: string; value: string }[] },
  key: string,
): string | undefined {
  return record.attributes.find((attribute) => attribute.key === key)?.value;
}

describe("shared Probe SDK conformance vectors", () => {
  it("fails closed when the manifest suite registry changes", () => {
    const manifest = z
      .object({
        format_version: z.literal("1.6.0"),
        suites: z.array(
          z.object({ kind: z.string(), path: z.string() }).strict(),
        ),
        malformed: z.array(z.unknown()),
      })
      .strict()
      .parse(parse("manifest-v1.json"));
    expect(manifest.suites).toEqual([
      { kind: "spec_match", path: "spec-match-v1.json" },
      { kind: "int128", path: "int128-v1.json" },
      { kind: "enforcement_gate", path: "enforcement-gate-v1.json" },
      { kind: "otlp_signal", path: "otlp-signal-v1.json" },
      {
        kind: "sequence_completeness",
        path: "sequence-completeness-v1.json",
      },
      { kind: "decision_wait", path: "decision-wait-v1.json" },
      { kind: "filter_store", path: "filter-store-v1.json" },
    ]);
  });

  it("rejects the shared malformed corpus by category", () => {
    const manifest = z
      .object({
        format_version: z.literal("1.6.0"),
        suites: z.array(
          z.object({ kind: z.string(), path: z.string() }).strict(),
        ),
        malformed: z.array(
          z
            .object({ path: z.string(), rejection_category: z.string() })
            .strict(),
        ),
      })
      .strict()
      .parse(parse("manifest-v1.json"));
    for (const fixture of manifest.malformed) {
      expect(malformedCategory(fixture.path), fixture.path).toBe(
        fixture.rejection_category,
      );
    }
  });

  it("runs every SpecMatch case", () => {
    const suite = specSuite.parse(parse("spec-match-v1.json"));
    const executed: string[] = [];
    uniqueIds(suite.cases);
    for (const vector of suite.cases) {
      const match = vector.specification_filter.event_match;
      const spec = create(SpecificationFilterSchema, {
        failMode:
          vector.specification_filter.fail_mode === "closed"
            ? FailMode.CLOSED
            : FailMode.OPEN,
        eventMatch:
          match === null
            ? undefined
            : create(EventMatchSchema, {
                eventKinds: match.event_kinds,
                deliveryMode:
                  match.delivery_mode === "ask_and_block"
                    ? DeliveryMode.ASK_AND_BLOCK
                    : DeliveryMode.SHIP_ASYNC,
                projectedAttributeKeys: match.projected_attribute_keys,
              }),
      });
      const event = create(ProducerEventSchema, {
        kind: vector.producer_event.kind,
      });
      expect(specSelects(spec, event), vector.id).toBe(vector.expected);
      executed.push(vector.id);
    }
    writeConformanceReport(
      "spec_match",
      "vectors",
      suite.format_version,
      executed,
    );
  });

  it("asserts exact Int128 encodings and independent decodings", () => {
    const suite = int128Suite.parse(parse("int128-v1.json"));
    const executed: string[] = [];
    uniqueIds(suite.cases);
    for (const vector of suite.cases) {
      const value = BigInt(vector.value);
      const encoded = bigintToInt128(value);
      expect(encoded.high, `${vector.id} high`).toBe(BigInt(vector.high));
      expect(encoded.low, `${vector.id} low`).toBe(BigInt(vector.low));
      expect(
        int128ToBigint(
          create(Int128Schema, {
            high: BigInt(vector.high),
            low: BigInt(vector.low),
          }),
        ),
        `${vector.id} decode`,
      ).toBe(value);
      executed.push(vector.id);
    }
    writeConformanceReport("int128", "vectors", suite.format_version, executed);
  });

  it("runs deterministic enforcement gate scenarios", async () => {
    const suite = gateSuite.parse(parse("enforcement-gate-v1.json"));
    const executed: string[] = [];
    uniqueIds(suite.cases);
    const action = {
      permit: DecisionAction.PERMIT,
      deny: DecisionAction.DENY,
      defer: DecisionAction.DEFER,
      unspecified: DecisionAction.UNSPECIFIED,
      transport_error: DecisionAction.UNSPECIFIED,
    } as const;
    for (const vector of suite.cases) {
      const accepted = new Map<string, FailMode>();
      const filter =
        vector.filter === null
          ? undefined
          : create(EventFilterSchema, {
              epoch: BigInt(vector.filter.epoch),
              specifications: vector.filter.specifications.map((fixture) => {
                accepted.set(
                  fixture.id,
                  fixture.accepted_fail_mode === "closed"
                    ? FailMode.CLOSED
                    : FailMode.OPEN,
                );
                return create(SpecificationFilterSchema, {
                  specificationId: fixture.id,
                  failMode:
                    fixture.fail_mode === "closed"
                      ? FailMode.CLOSED
                      : FailMode.OPEN,
                  evaluationMode: EvaluationMode.ENFORCE,
                  readiness: Readiness.ACTIVE,
                  latencyBudgetNanoseconds: BigInt(fixture.latency_budget_ns),
                  eventMatch: create(EventMatchSchema, {
                    eventKinds: fixture.event_kinds,
                    deliveryMode:
                      fixture.delivery_mode === "ask_and_block"
                        ? DeliveryMode.ASK_AND_BLOCK
                        : DeliveryMode.SHIP_ASYNC,
                  }),
                });
              }),
            });
      const event = create(ProducerEventSchema, {
        id: "fixture-event",
        kind: vector.event.kind,
      });
      const reads = vector.clock_reads_ns.map(BigInt);
      let readIndex = 0;
      const requests: unknown[] = [];
      const result = await enforcementGate(
        event,
        filter,
        vector.local_deadline_ns === null
          ? undefined
          : BigInt(vector.local_deadline_ns),
        {
          nowMonotonicNs: () => {
            const value = reads[readIndex++];
            if (value === undefined)
              throw new Error(`${vector.id}: exhausted clock script`);
            return value;
          },
          acceptedFailModeFor: (spec) =>
            accepted.get(spec.specificationId) ?? FailMode.OPEN,
          decide: async (request) => {
            requests.push(request);
            if (vector.decider.result === "transport_error")
              throw new Error("fixture-transport-error");
            return create(DecideResponseSchema, {
              action: action[vector.decider.result],
            });
          },
        },
        {
          sourceHandle: "fixture-source",
          requestId: "fixture-request",
          idempotencyKey: "fixture-idempotency",
        },
      );
      expect(result.kind, vector.id).toBe(vector.expected.kind);
      expect(requests.length, vector.id).toBe(vector.expected.decide_calls);
      expect(readIndex, vector.id).toBe(reads.length);
      executed.push(vector.id);
    }
    writeConformanceReport(
      "enforcement_gate",
      "vectors",
      suite.format_version,
      executed,
    );
  });

  it("decodes otlp_signal goldens into Events and return messages", async () => {
    const suite = otlpSuite.parse(parse("otlp-signal-v1.json"));
    const executed: string[] = [];
    uniqueIds(suite.cases);
    for (const vector of suite.cases) {
      const bytes = otlpBytes(vector.path);
      if (vector.signal === "trace") {
        if (vector.reject === true) {
          expect(() => traceEvents(bytes), vector.id).toThrow(
            ProbeSpanExportError,
          );
          executed.push(vector.id);
          continue;
        }
        const events = traceEvents(bytes);
        expect(events, vector.id).toHaveLength(vector.events?.length ?? 0);
        events.forEach((event, index) => {
          const want = vector.events?.[index];
          if (want === undefined) throw new Error(vector.id);
          expect(event.id, vector.id).toBe(want.id);
          expect(event.kind, vector.id).toBe(want.kind);
          expect(event.sequence?.epoch, vector.id).toBe(
            BigInt(want.sequence_epoch),
          );
          expect(event.sequence?.sequence, vector.id).toBe(
            BigInt(want.sequence_number),
          );
          expect(event.causalPredecessorIds, vector.id).toEqual(
            want.predecessors,
          );
        });
        executed.push(vector.id);
        continue;
      }
      if (vector.reject === true) {
        expect(vector.signal, vector.id).toBe("decide_response");
        expect(await receiverStatus(bytes), vector.id).toBe(400);
        executed.push(vector.id);
        continue;
      }
      const decoded = oneLog(bytes);
      if (vector.signal === "completeness") {
        const want = vector.completeness;
        if (want === undefined) throw new Error(vector.id);
        expect(decoded.record.payloadType, vector.id).toBe(
          COMPLETENESS_PAYLOAD_TYPE,
        );
        expect(
          logAttribute(decoded.record, "sentinel.source_handle"),
          vector.id,
        ).toBe(want.source_handle);
        const signal = fromBinary(
          ProducerCompletenessSignalSchema,
          decoded.body,
        );
        const when = signal.producerReportedAt;
        expect(signal.sequenceEpoch, vector.id).toBe(
          BigInt(want.sequence_epoch),
        );
        expect(signal.lastEmitted, vector.id).toBe(BigInt(want.last_emitted));
        expect(signal.completeThrough, vector.id).toBe(
          BigInt(want.complete_through),
        );
        expect(signal.acknowledgedFilterEpoch, vector.id).toBe(
          BigInt(want.acknowledged_filter_epoch),
        );
        expect(when?.clockDomainId, vector.id).toBe(want.clock_domain_id);
        expect(
          when === undefined ? undefined : int128ToBigint(when.nanoseconds),
          vector.id,
        ).toBe(BigInt(want.occurrence_ns));
        expect(when?.uncertaintyNanoseconds ?? 0n, vector.id).toBe(
          BigInt(want.uncertainty_nanoseconds),
        );
        // A key the case omits must be absent from the wire (the legacy encoding).
        expect(signal.predecessorEpoch, vector.id).toBe(
          want.predecessor_epoch === undefined
            ? undefined
            : BigInt(want.predecessor_epoch),
        );
        expect(signal.attempted, vector.id).toBe(
          want.attempted === undefined ? undefined : BigInt(want.attempted),
        );
        expect(signal.superseded, vector.id).toBe(want.superseded);
        expect(
          signal.sealedAt === undefined
            ? undefined
            : int128ToBigint(signal.sealedAt.nanoseconds),
          vector.id,
        ).toBe(
          want.sealed_at_ns === undefined
            ? undefined
            : BigInt(want.sealed_at_ns),
        );
        expect(signal.activity, vector.id).toBe(activities[want.activity]);
        executed.push(vector.id);
        continue;
      }
      if (vector.signal === "verdict") {
        const want = vector.verdict;
        if (want === undefined) throw new Error(vector.id);
        const verdict = fromBinary(VerdictSchema, decoded.body);
        expect(decoded.record.payloadType, vector.id).toBe(
          "sentinel.model.v1.Verdict",
        );
        expect(verdict.id, vector.id).toBe(want.id);
        expect(verdict.outcome, vector.id).toBe(outcomes[want.outcome]);
        executed.push(vector.id);
        continue;
      }
      if (vector.signal === "event_filter") {
        const want = vector.event_filter;
        if (want === undefined) throw new Error(vector.id);
        const filter = fromBinary(EventFilterSchema, decoded.body);
        expect(decoded.record.payloadType, vector.id).toBe(
          "sentinel.model.v1.EventFilter",
        );
        expect(filter.epoch, vector.id).toBe(BigInt(want.epoch));
        expect(
          filter.specifications.map((spec) => spec.specificationId),
          vector.id,
        ).toEqual(want.specification_ids);
        executed.push(vector.id);
        continue;
      }
      const want = vector.decide_response;
      if (want === undefined) throw new Error(vector.id);
      const decision = fromBinary(DecideResponseSchema, decoded.body);
      expect(decoded.record.payloadType, vector.id).toBe(
        "sentinel.probe.v1.DecideResponse",
      );
      expect(
        logAttribute(decoded.record, "sentinel.request_id"),
        vector.id,
      ).toBe(want.request_id);
      expect(decision.requestId, vector.id).toBe(want.request_id);
      expect(decision.action, vector.id).toBe(actions[want.action]);
      expect(
        decision.specifications.map((spec) => ({
          id: spec.specificationId,
          action: spec.action,
        })),
        vector.id,
      ).toEqual(
        want.specifications.map((spec) => ({
          id: spec.id,
          action: actions[spec.action],
        })),
      );
      executed.push(vector.id);
    }
    writeConformanceReport(
      "otlp_signal",
      "vectors",
      suite.format_version,
      executed,
    );
  });
});

interface WireSpan {
  name: string;
  start: bigint;
  parentSpanId: Uint8Array;
  traceId: Uint8Array;
  attributes: Record<string, string | number>;
}

function readSpans(bytes: Uint8Array): WireSpan[] {
  const spans: WireSpan[] = [];
  for (const resource of lengthDelimited(bytes, 1)) {
    for (const scope of lengthDelimited(resource, 2)) {
      for (const span of lengthDelimited(scope, 2)) {
        spans.push(readSpan(span));
      }
    }
  }
  return spans;
}

function readSpan(bytes: Uint8Array): WireSpan {
  const reader = new Buf(bytes);
  let name = "";
  let start = 0n;
  let parentSpanId = new Uint8Array();
  let traceId = new Uint8Array();
  const attributes: Record<string, string | number> = {};
  while (!reader.eof()) {
    const { field, wire } = reader.tag();
    if (field === 1 && wire === 2) traceId = reader.chunk();
    else if (field === 4 && wire === 2) parentSpanId = reader.chunk();
    else if (field === 5 && wire === 2) name = utf8(reader.chunk());
    else if (field === 7 && wire === 1) start = reader.fixed64();
    else if (field === 9 && wire === 2) {
      const attribute = readAttribute(reader.chunk());
      if (attribute !== undefined) attributes[attribute.key] = attribute.value;
    } else reader.skip(wire);
  }
  return { name, start, parentSpanId, traceId, attributes };
}

function readAttribute(
  bytes: Uint8Array,
): { key: string; value: string | number } | undefined {
  const reader = new Buf(bytes);
  let key = "";
  let value: string | number | undefined;
  while (!reader.eof()) {
    const { field, wire } = reader.tag();
    if (field === 1 && wire === 2) key = utf8(reader.chunk());
    else if (field === 2 && wire === 2) value = readAny(reader.chunk());
    else reader.skip(wire);
  }
  if (key === "" || value === undefined) return undefined;
  return { key, value };
}

function readAny(bytes: Uint8Array): string | number | undefined {
  const reader = new Buf(bytes);
  let value: string | number | undefined;
  while (!reader.eof()) {
    const { field, wire } = reader.tag();
    if (field === 1 && wire === 2) value = utf8(reader.chunk());
    else if (field === 3 && wire === 0) {
      const number = reader.varint();
      if (number > BigInt(Number.MAX_SAFE_INTEGER)) {
        throw new Error("int attribute is not a safe integer");
      }
      value = Number(number);
    } else reader.skip(wire);
  }
  return value;
}

function lengthDelimited(bytes: Uint8Array, field: number): Uint8Array[] {
  const reader = new Buf(bytes);
  const found: Uint8Array[] = [];
  while (!reader.eof()) {
    const tag = reader.tag();
    if (tag.field === field && tag.wire === 2) found.push(reader.chunk());
    else reader.skip(tag.wire);
  }
  return found;
}

function hex(bytes: Uint8Array): string {
  return Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join(
    "",
  );
}

function utf8(bytes: Uint8Array): string {
  return new TextDecoder("utf-8", { fatal: true }).decode(bytes);
}

class Buf {
  private pos = 0;

  constructor(private readonly buf: Uint8Array) {}

  eof(): boolean {
    return this.pos >= this.buf.length;
  }

  tag(): { field: number; wire: number } {
    const value = this.varint();
    if (value > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new Error("protobuf tag does not fit a field number");
    }
    const tag = Number(value);
    return { field: tag >>> 3, wire: tag & 7 };
  }

  varint(): bigint {
    let result = 0n;
    let shift = 0n;
    for (;;) {
      const byte = this.byte();
      result |= BigInt(byte & 0x7f) << shift;
      if ((byte & 0x80) === 0) return result;
      shift += 7n;
      if (shift > 70n) throw new Error("protobuf varint is too long");
    }
  }

  chunk(): Uint8Array {
    const length = this.length();
    const end = this.pos + length;
    const slice = this.buf.subarray(this.pos, end);
    this.pos = end;
    return slice;
  }

  fixed64(): bigint {
    let value = 0n;
    for (let index = 0; index < 8; index += 1) {
      value |= BigInt(this.byte()) << BigInt(8 * index);
    }
    return value;
  }

  skip(wire: number): void {
    if (wire === 0) {
      this.varint();
      return;
    }
    if (wire === 1) {
      this.advance(8);
      return;
    }
    if (wire === 2) {
      this.advance(this.length());
      return;
    }
    if (wire === 5) {
      this.advance(4);
      return;
    }
    throw new Error(`unsupported protobuf wire type ${String(wire)}`);
  }

  private length(): number {
    const value = this.varint();
    if (value > BigInt(this.buf.length - this.pos)) {
      throw new Error("protobuf length exceeds the buffer");
    }
    return Number(value);
  }

  private byte(): number {
    const value = this.buf[this.pos];
    if (value === undefined) throw new Error("truncated protobuf");
    this.pos += 1;
    return value;
  }

  private advance(count: number): void {
    if (this.pos + count > this.buf.length)
      throw new Error("truncated protobuf");
    this.pos += count;
  }
}
