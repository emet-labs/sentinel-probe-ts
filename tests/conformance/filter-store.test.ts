import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { create } from "@bufbuild/protobuf";
import { describe, expect, it } from "vitest";
import { z } from "zod";
import {
  EventFilterSchema,
  SpecificationFilterSchema,
  type EventFilter,
} from "../../src/generated";
import { createFilterStore } from "../../src/client/filter-store";
import { writeConformanceReport } from "./report";

// Runs the filter_store suite (manifest-v1.json, 1.6.0) through the production FilterStore.
// Epochs are decimal strings parsed with BigInt, so values at and above 2^53 stay exact.

const root = fileURLToPath(
  new URL("../../../../testdata/probe-sdk-conformance/", import.meta.url),
);
const uint = z.string().regex(/^(0|[1-9][0-9]*)$/);
const fixtureFilter = z
  .object({ label: z.string().min(1), epoch: uint.nullable() })
  .strict();
const step = z.union([
  z
    .object({
      op: z.literal("set"),
      filter: fixtureFilter,
      expected: z
        .object({ applied: z.boolean().optional(), held: fixtureFilter })
        .strict(),
    })
    .strict(),
  z
    .object({
      op: z.literal("should_refresh"),
      epoch: uint.nullable(),
      expected: z.boolean(),
    })
    .strict(),
]);
const suiteSchema = z
  .object({
    format_version: z.literal("1.2.0"),
    kind: z.literal("filter_store"),
    cases: z
      .array(
        z
          .object({
            id: z.string().min(1),
            initial: fixtureFilter.nullable(),
            steps: z.array(step).min(1),
          })
          .strict(),
      )
      .min(1),
  })
  .strict();

function parse(path: string): unknown {
  return JSON.parse(readFileSync(`${root}${path}`, "utf8"));
}

function epochOf(value: string | null): bigint | undefined {
  return value === null ? undefined : BigInt(value);
}

function build(fixture: z.infer<typeof fixtureFilter>): EventFilter {
  return create(EventFilterSchema, {
    epoch: epochOf(fixture.epoch),
    specifications: [
      create(SpecificationFilterSchema, { specificationId: fixture.label }),
    ],
  });
}

describe("filter_store conformance vectors", () => {
  it("replays every case through the production FilterStore", () => {
    const manifest = z
      .object({
        format_version: z.literal("1.6.0"),
        suites: z.array(z.object({ kind: z.string(), path: z.string() })),
        malformed: z.array(z.unknown()),
      })
      .strict()
      .parse(parse("manifest-v1.json"));
    const entries = manifest.suites.filter(
      (entry) => entry.kind === "filter_store",
    );
    expect(entries).toHaveLength(1);
    const entry = entries[0];
    if (entry === undefined) throw new Error("no filter_store suite");
    const suite = suiteSchema.parse(parse(entry.path));
    const executed: string[] = [];
    for (const vector of suite.cases) {
      let applied = vector.initial === null ? undefined : build(vector.initial);
      const store = createFilterStore(applied);
      // The held reference is asserted until an equal-epoch set, which pins only content.
      let trackReference = true;
      vector.steps.forEach((current, index) => {
        const at = `${vector.id} step ${String(index)}`;
        if (current.op === "should_refresh") {
          expect(store.shouldRefresh(epochOf(current.epoch)), at).toBe(
            current.expected,
          );
          return;
        }
        const offered = build(current.filter);
        const replaced = store.set(offered);
        if (current.expected.applied === undefined) {
          trackReference = false;
        } else {
          expect(replaced, at).toBe(current.expected.applied);
          if (replaced) applied = offered;
        }
        const held = store.get();
        if (trackReference) expect(held, at).toBe(applied);
        expect(
          held?.specifications.map((s) => s.specificationId),
          at,
        ).toEqual([current.expected.held.label]);
        expect(held?.epoch, at).toBe(epochOf(current.expected.held.epoch));
        expect(store.getEpoch(), at).toBe(epochOf(current.expected.held.epoch));
      });
      executed.push(vector.id);
    }
    writeConformanceReport(
      "filter_store",
      "vectors",
      suite.format_version,
      executed,
    );
  });
});
