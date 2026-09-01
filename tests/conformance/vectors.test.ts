import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { create } from "@bufbuild/protobuf";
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
  ProducerEventSchema,
  Readiness,
  SpecificationFilterSchema,
} from "../../src/generated";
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

describe("shared Probe SDK conformance vectors", () => {
  it("fails closed when the manifest suite registry changes", () => {
    const manifest = z
      .object({
        format_version: z.literal("1.0.0"),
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
    ]);
  });

  it("rejects the shared malformed corpus by category", () => {
    const manifest = z
      .object({
        format_version: z.literal("1.0.0"),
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
    }
  });

  it("asserts exact Int128 encodings and independent decodings", () => {
    const suite = int128Suite.parse(parse("int128-v1.json"));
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
    }
  });

  it("runs deterministic enforcement gate scenarios", async () => {
    const suite = gateSuite.parse(parse("enforcement-gate-v1.json"));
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
    }
  });
});
