import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { create } from "@bufbuild/protobuf";
import { describe, expect, it } from "vitest";
import { z } from "zod";
import {
  DeliveryMode,
  EventMatchSchema,
  FailMode,
  Int128Schema,
  ProducerEventSchema,
  SpecificationFilterSchema,
} from "../../src/generated";
import { specSelects } from "../../src/filter/apply-filter";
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

function parse(path: string): unknown {
  return JSON.parse(readFileSync(`${root}${path}`, "utf8"));
}

function uniqueIds(cases: { id: string }[]): void {
  expect(new Set(cases.map(({ id }) => id)).size).toBe(cases.length);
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
});
