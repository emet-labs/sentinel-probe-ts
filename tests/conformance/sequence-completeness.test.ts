import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { clone, create, fromBinary, toBinary } from "@bufbuild/protobuf";
import { describe, expect, it } from "vitest";
import { z } from "zod";
import {
  createSequenceAllocator,
  SequenceError,
  type SequenceAllocator,
} from "../../src/emission/sequence";
import {
  ProducerCompletenessSignalSchema,
  SourceActivityState,
  type ProducerCompletenessSignal,
} from "../../src/generated";
import {
  createCompletenessHeartbeat,
  type CompletenessHeartbeat,
  type CompletenessHeartbeatError,
} from "../../src/otlp/completeness";
import { rejectedSpans } from "../../src/otlp/partial-success";
import { int128ToBigint } from "../../src/util/int128";
import { writeConformanceReport } from "./report";

// Executes the shared sequence_completeness suite (#461) through the real
// allocator, heartbeat and partial-success decoder. The suite is found
// through manifest-v1.json, never by a hard-coded path.
const root = fileURLToPath(
  new URL("../../../../testdata/probe-sdk-conformance/", import.meta.url),
);
const uint = z.string().regex(/^(0|[1-9][0-9]*)$/);
const optionalUint = uint.nullable();

const signalSchema = z
  .object({
    sequence_epoch: uint,
    last_emitted: uint,
    complete_through: uint,
    acknowledged_filter_epoch: uint,
    activity: z.enum(["active", "idle"]),
    reported_at_ns: uint,
    activity_since_ns: uint,
    restates_previous: z.boolean(),
    // Epoch-chain fields 8-11: asserted only when a vector lists them.
    attempted: uint.optional(),
    predecessor_epoch: optionalUint.optional(),
    sealed_at_ns: optionalUint.optional(),
    superseded: z.boolean().optional(),
  })
  .strict();
const rangeSchema = z
  .object({ first: uint, last: uint, filter_epoch: uint })
  .strict();
const errorSchema = z.enum([
  "epoch-not-greater",
  "sequence-overflow",
  "filter-epoch-regressed",
]);
const reportStep = z
  .object({
    op: z.enum(["tick", "shutdown"]),
    send: z.array(z.enum(["accepted", "not_accepted"])),
    filtered: z.array(rangeSchema),
    expect_error: errorSchema.optional(),
    expect: z.array(signalSchema),
  })
  .strict();
const stepSchema = z.union([
  z
    .object({
      op: z.enum(["allocate", "allocate_pending"]),
      expect: z.object({ epoch: uint, number: uint }).strict(),
    })
    .strict(),
  z.object({ op: z.literal("allocate"), expect_error: errorSchema }).strict(),
  z
    .object({
      op: z.enum(["export_ok", "export_fail"]),
      epoch: uint,
      number: uint,
    })
    .strict(),
  z
    .object({
      op: z.literal("filter_drop"),
      epoch: uint,
      number: uint,
      filter_epoch: uint,
    })
    .strict(),
  z.object({ op: z.literal("set_filter_epoch"), epoch: optionalUint }).strict(),
  z.object({ op: z.literal("clock"), unix_ms: uint }).strict(),
  z.object({ op: z.enum(["idle", "active", "attempt"]) }).strict(),
  reportStep,
  z
    .object({
      op: z.literal("restart"),
      clock_unix_ms: uint,
      epoch: optionalUint,
      previous_epoch: z.union([z.literal("inherit"), optionalUint]),
      expect_error: errorSchema.optional(),
    })
    .strict(),
]);
const scenarioSchema = z
  .object({
    id: z.string().min(1),
    start: z
      .object({
        clock_unix_ms: uint,
        epoch: optionalUint,
        previous_epoch: optionalUint,
      })
      .strict(),
    steps: z.array(stepSchema).min(1),
  })
  .strict();
const partialSchema = z.union([
  z
    .object({
      id: z.string().min(1),
      response_hex: z.string().regex(/^([0-9a-f]{2})*$/),
      rejected_spans: uint,
    })
    .strict(),
  z
    .object({
      id: z.string().min(1),
      response_hex: z.string().regex(/^([0-9a-f]{2})*$/),
      undecodable: z.literal(true),
    })
    .strict(),
]);
const suiteSchema = z
  .object({
    format_version: z.literal("1.3.0"),
    kind: z.literal("sequence_completeness"),
    cases: z.array(z.union([scenarioSchema, partialSchema])),
  })
  .strict();

type Scenario = z.infer<typeof scenarioSchema>;
type Step = z.infer<typeof stepSchema>;
type ExpectedSignal = z.infer<typeof signalSchema>;

function parse(path: string): unknown {
  return JSON.parse(readFileSync(`${root}${path}`, "utf8"));
}

function loadSuite(): z.infer<typeof suiteSchema> {
  const manifest = z
    .object({
      format_version: z.literal("1.6.0"),
      suites: z.array(z.object({ kind: z.string(), path: z.string() })),
      malformed: z.array(z.unknown()),
    })
    .strict()
    .parse(parse("manifest-v1.json"));
  const entries = manifest.suites.filter(
    (entry) => entry.kind === "sequence_completeness",
  );
  expect(entries).toHaveLength(1);
  return suiteSchema.parse(parse(entries[0]!.path));
}

function expectSignal(
  sent: ProducerCompletenessSignal,
  expected: ExpectedSignal,
  label: string,
): void {
  // Presence must survive the wire, including zero.
  const decoded = fromBinary(
    ProducerCompletenessSignalSchema,
    toBinary(ProducerCompletenessSignalSchema, sent),
  );
  expect(decoded.lastEmitted, `${label} last_emitted`).toBe(
    BigInt(expected.last_emitted),
  );
  expect(decoded.completeThrough, `${label} complete_through`).toBe(
    BigInt(expected.complete_through),
  );
  expect(
    decoded.acknowledgedFilterEpoch,
    `${label} acknowledged_filter_epoch`,
  ).toBe(BigInt(expected.acknowledged_filter_epoch));
  expect(decoded.sequenceEpoch, `${label} sequence_epoch`).toBe(
    BigInt(expected.sequence_epoch),
  );
  expect(decoded.activity, `${label} activity`).toBe(
    expected.activity === "idle"
      ? SourceActivityState.INTENTIONALLY_IDLE
      : SourceActivityState.ACTIVE,
  );
  for (const [time, nanos] of [
    [decoded.producerReportedAt, expected.reported_at_ns],
    [decoded.activitySince, expected.activity_since_ns],
  ] as const) {
    expect(time?.clockDomainId, `${label} clock domain`).toBe("unix");
    expect(time?.uncertaintyNanoseconds, `${label} uncertainty`).toBe(0n);
    expect(
      time?.nanoseconds === undefined
        ? undefined
        : int128ToBigint(time.nanoseconds),
      `${label} nanoseconds`,
    ).toBe(BigInt(nanos));
  }
  if (expected.attempted !== undefined) {
    expect(decoded.attempted, `${label} attempted`).toBe(
      BigInt(expected.attempted),
    );
  }
  if (expected.predecessor_epoch !== undefined) {
    expect(decoded.predecessorEpoch, `${label} predecessor_epoch`).toBe(
      expected.predecessor_epoch === null
        ? undefined
        : BigInt(expected.predecessor_epoch),
    );
  }
  if (expected.sealed_at_ns !== undefined) {
    const sealed = decoded.sealedAt;
    expect(
      sealed?.nanoseconds === undefined
        ? undefined
        : int128ToBigint(sealed.nanoseconds),
      `${label} sealed_at`,
    ).toBe(
      expected.sealed_at_ns === null
        ? undefined
        : BigInt(expected.sealed_at_ns),
    );
    if (sealed !== undefined) {
      expect(sealed.clockDomainId, `${label} sealed_at clock`).toBe("unix");
      expect(sealed.uncertaintyNanoseconds, `${label} sealed_at u`).toBe(0n);
    }
  }
  if (expected.superseded !== undefined) {
    // `false` means absent: the SDK never sends an explicit false.
    expect(decoded.superseded, `${label} superseded`).toBe(
      expected.superseded ? true : undefined,
    );
  }
}

/** Re-encoded with the earlier signal's report instant, is it the same bytes? */
function restates(
  signal: ProducerCompletenessSignal,
  earlier: ProducerCompletenessSignal | undefined,
): boolean {
  if (earlier === undefined) {
    return false;
  }
  const normalized = clone(ProducerCompletenessSignalSchema, signal);
  if (normalized.producerReportedAt && earlier.producerReportedAt) {
    normalized.producerReportedAt.nanoseconds =
      earlier.producerReportedAt.nanoseconds;
  }
  return (
    Buffer.compare(
      toBinary(ProducerCompletenessSignalSchema, normalized),
      toBinary(ProducerCompletenessSignalSchema, earlier),
    ) === 0
  );
}

function optional(value: string | null): bigint | undefined {
  return value === null ? undefined : BigInt(value);
}

async function runScenario(scenario: Scenario): Promise<void> {
  const clock = {
    ms: BigInt(scenario.start.clock_unix_ms),
    nowUnixNanos(): bigint {
      return clock.ms * 1_000_000n;
    },
  };
  let filterEpoch: bigint | undefined;
  const filterStore = { getEpoch: () => filterEpoch };
  let outcomes: ("accepted" | "not_accepted")[] = [];
  let sent: ProducerCompletenessSignal[] = [];
  let errors: CompletenessHeartbeatError[] = [];
  const exporter = {
    export(signal: ProducerCompletenessSignal) {
      sent.push(signal);
      const outcome = outcomes.shift();
      if (outcome === undefined) {
        throw new Error(`${scenario.id}: an unexpected signal was sent`);
      }
      const accepted = outcome === "accepted";
      return Promise.resolve({
        accepted,
        status: accepted ? 200 : 409,
        body: "",
      });
    },
  };
  const pair = (
    epoch: bigint | undefined,
    previousEpoch: bigint | undefined,
  ): [SequenceAllocator, CompletenessHeartbeat] => {
    const allocator = createSequenceAllocator({ clock, epoch, previousEpoch });
    const heartbeat = createCompletenessHeartbeat({
      source: allocator,
      exporter,
      filterStore,
      clock,
      intervalMs: 0,
      onError: (error) => errors.push(error),
    });
    return [allocator, heartbeat];
  };
  let [allocator, heartbeat] = pair(
    optional(scenario.start.epoch),
    optional(scenario.start.previous_epoch),
  );
  let previous: ProducerCompletenessSignal | undefined;

  for (const [index, step] of scenario.steps.entries()) {
    const label = `${scenario.id} step ${index} (${step.op})`;
    await runStep(step, label);
  }

  /** One hook entry: the attempt is counted first (C1), then the slot. */
  function hookEntry(): { epoch: bigint; number: bigint } {
    allocator.noteAttempt();
    return allocator.allocate();
  }

  async function runStep(step: Step, label: string): Promise<void> {
    switch (step.op) {
      case "allocate_pending":
        // The Allocate half of a hook entry whose `attempt` already counted it.
        if (!("expect" in step)) throw new Error(`${label}: needs expect`);
        expect(allocator.allocate(), label).toEqual({
          epoch: BigInt(step.expect.epoch),
          number: BigInt(step.expect.number),
        });
        return;
      case "allocate":
        if ("expect" in step) {
          expect(hookEntry(), label).toEqual({
            epoch: BigInt(step.expect.epoch),
            number: BigInt(step.expect.number),
          });
        } else {
          expect(() => hookEntry(), label).toThrow(SequenceError);
        }
        return;
      case "export_ok":
      case "export_fail": {
        const slot = { epoch: BigInt(step.epoch), number: BigInt(step.number) };
        if (step.op === "export_ok") allocator.markExported(slot);
        else allocator.markFailed(slot);
        return;
      }
      case "filter_drop":
        allocator.markFiltered(
          { epoch: BigInt(step.epoch), number: BigInt(step.number) },
          BigInt(step.filter_epoch),
        );
        return;
      case "set_filter_epoch":
        filterEpoch = optional(step.epoch);
        return;
      case "clock":
        clock.ms = BigInt(step.unix_ms);
        return;
      case "attempt":
        // A hook entry that fails before allocation: counted, no slot.
        allocator.noteAttempt();
        return;
      case "idle":
        heartbeat.declareIdle();
        return;
      case "active":
        heartbeat.declareActive();
        return;
      case "tick":
      case "shutdown": {
        outcomes = [...step.send];
        sent = [];
        errors = [];
        const reports =
          step.op === "tick"
            ? await heartbeat.report()
            : await heartbeat.shutdown();
        expect(sent, `${label} signal count`).toHaveLength(step.expect.length);
        expect(reports.map((report) => report.signal)).toEqual(sent);
        expect(
          reports.map((report) => report.accepted),
          label,
        ).toEqual(step.send.map((outcome) => outcome === "accepted"));
        for (const [position, expected] of step.expect.entries()) {
          const signal = sent[position]!;
          const signalLabel = `${label} signal ${position}`;
          expectSignal(signal, expected, signalLabel);
          expect(restates(signal, previous), `${signalLabel} restates`).toBe(
            expected.restates_previous,
          );
          previous = signal;
        }
        expect(allocator.declaration().filtered, `${label} filtered`).toEqual(
          step.filtered.map((range) => ({
            first: BigInt(range.first),
            last: BigInt(range.last),
            filterEpoch: BigInt(range.filter_epoch),
          })),
        );
        const codes = errors.map((error) => error.code);
        if (step.expect_error === undefined) {
          expect(codes, label).not.toContain("filter-epoch-regressed");
        } else {
          expect(codes, label).toContain(step.expect_error);
        }
        return;
      }
      case "restart": {
        clock.ms = BigInt(step.clock_unix_ms);
        const previousEpoch =
          step.previous_epoch === "inherit"
            ? allocator.epoch()
            : optional(step.previous_epoch);
        try {
          [allocator, heartbeat] = pair(optional(step.epoch), previousEpoch);
          expect(step.expect_error, label).toBeUndefined();
        } catch (error) {
          expect(error, label).toBeInstanceOf(SequenceError);
          expect(error, label).toMatchObject({ code: step.expect_error });
        }
        return;
      }
    }
  }
}

describe("sequence_completeness conformance vectors", () => {
  const suite = loadSuite();
  const ids = suite.cases.map((testCase) => testCase.id);

  it("has unique case ids", () => {
    expect(new Set(ids).size).toBe(ids.length);
  });

  for (const testCase of suite.cases) {
    if ("steps" in testCase) {
      it(`scenario ${testCase.id}`, async () => {
        await runScenario(testCase);
        writeConformanceReport(
          "sequence_completeness",
          testCase.id,
          suite.format_version,
          [testCase.id],
        );
      });
    } else {
      it(`partial success ${testCase.id}`, () => {
        const body = Buffer.from(testCase.response_hex, "hex");
        if ("undecodable" in testCase) {
          expect(() => rejectedSpans(body)).toThrow();
        } else {
          expect(rejectedSpans(body)).toBe(BigInt(testCase.rejected_spans));
        }
        writeConformanceReport(
          "sequence_completeness",
          testCase.id,
          suite.format_version,
          [testCase.id],
        );
      });
    }
  }

  it("executes every case in the suite", () => {
    expect(suite.cases.filter((c) => "steps" in c).length).toBeGreaterThan(0);
    expect(ids).toEqual(expect.arrayContaining(["rejected-two", "truncated"]));
  });
});

// The encoded signal sets presence on a zero last_emitted, complete_through
// and acknowledged_filter_epoch (risk 2 of the plan).
describe("completeness signal presence", () => {
  it("encodes explicit zeros", () => {
    const signal = create(ProducerCompletenessSignalSchema, {
      sequenceEpoch: 1n,
      lastEmitted: 0n,
      completeThrough: 0n,
      acknowledgedFilterEpoch: 0n,
    });
    const bytes = toBinary(ProducerCompletenessSignalSchema, signal);
    // Field 2, 3 and 5 varints with value 0.
    expect(Buffer.from(bytes).toString("hex")).toBe("0801100018002800");
  });
});
