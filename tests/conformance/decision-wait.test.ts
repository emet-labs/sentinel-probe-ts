import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { create } from "@bufbuild/protobuf";
import { afterEach, describe, expect, it } from "vitest";
import { z } from "zod";
import {
  DecisionAction,
  DecideRequestSchema,
  DeliveryMode,
  EvaluationMode,
  EventFilterSchema,
  EventMatchSchema,
  FailMode,
  ProducerEventSchema,
  Readiness,
  SpecificationFilterSchema,
  type DecideRequest,
  type DecideResponse,
} from "../../src/generated";
import { enforcementGate } from "../../src/enforcement/enforcement-gate";
import { ProbeClient } from "../../src/client/probe-client";
import {
  startVerdictLogReceiver,
  type VerdictLogReceiver,
} from "../../src/otlp/log-receiver";
import { writeConformanceReport } from "./report";

// Runs the decision_wait suite (manifest-v1.json, 1.6.0) through the production log receiver
// and ProbeClient.decideFunc. Only the receiver's decisionTimer is injected: `deliver` POSTs
// the answer golden to the receiver, `expire` calls the timer's expire callback, and `close`
// closes the receiver (which afterEach then leaves alone). An adapter case with `asks` asks
// that many times, and only the first may arm. `expected.delivery` is the receiver's answer
// to every delivery: 200 when accepted, 400 when refused (an unspecified action), none when no
// step delivers. No test reads a wall clock.

const root = fileURLToPath(
  new URL("../../../../testdata/probe-sdk-conformance/", import.meta.url),
);
const uint = z.string().regex(/^(0|[1-9][0-9]*)$/);
const beforeAsk = z.union([z.tuple([]), z.tuple([z.literal("deliver")])]);
const onWait = z.union([
  z.tuple([]),
  z.tuple([z.literal("deliver")]),
  z.tuple([z.literal("expire")]),
  z.tuple([z.literal("deliver"), z.literal("expire")]),
  z.tuple([z.literal("close")]),
]);
const delivery = z.enum(["accepted", "refused"]).nullable();
const gateSpec = z
  .object({
    id: z.string().min(1),
    event_kinds: z.array(z.string()),
    delivery_mode: z.enum(["ship_async", "ask_and_block"]),
    evaluation_mode: z.literal("enforce"),
    readiness: z.literal("active"),
    latency_budget_ns: uint,
    fail_mode: z.enum(["open", "closed"]),
    accepted_fail_mode: z.enum(["open", "closed"]),
  })
  .strict();
const gateCase = z
  .object({
    id: z.string().min(1),
    via: z.literal("gate"),
    request_id: z.string().min(1),
    filter: z
      .object({ epoch: uint, specifications: z.array(gateSpec).min(1) })
      .strict(),
    event: z.object({ kind: z.string() }).strict(),
    local_deadline_ns: uint.nullable(),
    clock_reads_ns: z.array(uint).length(2),
    answer: z.string(),
    before_ask: beforeAsk,
    on_wait: onWait,
    expected: z
      .object({
        kind: z.enum([
          "permit",
          "deny",
          "fail-open-permit",
          "fail-closed-deny",
        ]),
        decide_calls: z.literal(1),
        remaining_transport_budget_ns: uint,
        armed_wait_ns: uint.nullable(),
        delivery: delivery,
      })
      .strict(),
  })
  .strict();
const adapterCase = z
  .object({
    id: z.string().min(1),
    via: z.literal("adapter"),
    request_id: z.string().min(1),
    remaining_transport_budget_ns: uint.nullable(),
    answer: z.string(),
    before_ask: beforeAsk,
    on_wait: onWait,
    asks: z
      .string()
      .regex(/^([2-9]|[1-9][0-9]+)$/)
      .optional(),
    expected: z
      .object({
        result: z.enum(["permit", "deny", "error"]),
        armed_wait_ns: uint.nullable(),
        delivery: delivery,
      })
      .strict(),
  })
  .strict();
const suiteSchema = z
  .object({
    format_version: z.literal("1.6.0"),
    kind: z.literal("decision_wait"),
    cases: z.array(z.union([gateCase, adapterCase])).min(1),
  })
  .strict();
type Case = z.infer<typeof gateCase> | z.infer<typeof adapterCase>;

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
    (entry) => entry.kind === "decision_wait",
  );
  expect(entries).toHaveLength(1);
  const entry = entries[0];
  if (entry === undefined) throw new Error("no decision_wait suite");
  return suiteSchema.parse(parse(entry.path));
}

const receivers: VerdictLogReceiver[] = [];

afterEach(async () => {
  await Promise.all(receivers.splice(0).map((receiver) => receiver.close()));
});

interface Harness {
  receiver: VerdictLogReceiver;
  decide: (request: DecideRequest) => Promise<DecideResponse>;
  armed: bigint[];
  steps: Promise<void>[];
  statuses: number[];
}

async function harness(vector: Case): Promise<Harness> {
  const answer = readFileSync(`${root}${vector.answer}`);
  const armed: bigint[] = [];
  const steps: Promise<void>[] = [];
  const statuses: number[] = [];
  const receiver = await startVerdictLogReceiver({
    decisionTimer: (budgetNs, expire) => {
      armed.push(budgetNs);
      steps.push(
        (async () => {
          for (const step of vector.on_wait) {
            if (step === "deliver")
              statuses.push(await deliver(receiver, answer));
            else if (step === "expire") expire();
            else await close(receiver);
          }
        })(),
      );
      return () => undefined;
    },
  });
  receivers.push(receiver);
  for (const step of vector.before_ask) {
    if (step === "deliver") statuses.push(await deliver(receiver, answer));
  }
  const probe = new ProbeClient(
    { sourceHandle: "fixture-source", sentinelBaseUrl: receiver.url },
    receiver,
  );
  return { receiver, decide: probe.decideFunc(), armed, steps, statuses };
}

// Closes a receiver this test owns, so afterEach does not close it a second time.
async function close(receiver: VerdictLogReceiver): Promise<void> {
  receivers.splice(receivers.indexOf(receiver), 1);
  await receiver.close();
}

async function deliver(
  receiver: VerdictLogReceiver,
  answer: Uint8Array,
): Promise<number> {
  const response = await fetch(receiver.url, {
    method: "POST",
    headers: { "content-type": "application/x-protobuf" },
    body: Buffer.from(answer),
  });
  await response.arrayBuffer();
  return response.status;
}

function expectDelivery(vector: Case, statuses: number[]): void {
  const want = vector.expected.delivery;
  if (want === null) expect(statuses, vector.id).toEqual([]);
  else {
    expect(statuses.length, vector.id).toBeGreaterThan(0);
    for (const status of statuses)
      expect(status, vector.id).toBe(want === "accepted" ? 200 : 400);
  }
}

function expectArmed(vector: Case, armed: bigint[]): void {
  const want = vector.expected.armed_wait_ns;
  expect(armed, vector.id).toEqual(want === null ? [] : [BigInt(want)]);
}

const actions: Partial<Record<DecisionAction, string>> = {
  [DecisionAction.PERMIT]: "permit",
  [DecisionAction.DENY]: "deny",
};

describe("decision_wait conformance vectors", () => {
  it("runs every gate case through the receiver-backed adapter", async () => {
    const suite = loadSuite();
    const gateCases = suite.cases.filter((vector) => vector.via === "gate");
    expect(gateCases.length).toBeGreaterThan(0);
    const executed: string[] = [];
    for (const vector of gateCases) {
      const { decide, armed, steps, statuses } = await harness(vector);
      const accepted = new Map<string, FailMode>();
      const filter = create(EventFilterSchema, {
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
              fixture.fail_mode === "closed" ? FailMode.CLOSED : FailMode.OPEN,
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
      const reads = vector.clock_reads_ns.map(BigInt);
      let readIndex = 0;
      const requests: DecideRequest[] = [];
      const outcome = await enforcementGate(
        create(ProducerEventSchema, {
          id: "fixture-event",
          kind: vector.event.kind,
        }),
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
          decide: (request) => {
            requests.push(request);
            return decide(request);
          },
        },
        {
          sourceHandle: "fixture-source",
          requestId: vector.request_id,
          idempotencyKey: "fixture-idempotency",
        },
      );
      await Promise.all(steps);
      expect(outcome.kind, vector.id).toBe(vector.expected.kind);
      expect(requests.length, vector.id).toBe(vector.expected.decide_calls);
      expect(requests[0]?.remainingTransportBudgetNanoseconds, vector.id).toBe(
        BigInt(vector.expected.remaining_transport_budget_ns),
      );
      expect(readIndex, vector.id).toBe(reads.length);
      expectArmed(vector, armed);
      expectDelivery(vector, statuses);
      executed.push(vector.id);
    }
    writeConformanceReport(
      "decision_wait",
      "gate",
      suite.format_version,
      executed,
    );
  });

  it("runs every adapter case against the receiver", async () => {
    const suite = loadSuite();
    const adapterCases = suite.cases.filter(
      (vector) => vector.via === "adapter",
    );
    expect(adapterCases.length).toBeGreaterThan(0);
    const executed: string[] = [];
    for (const vector of adapterCases) {
      const { decide, armed, steps, statuses } = await harness(vector);
      const request = create(DecideRequestSchema, {
        requestId: vector.request_id,
      });
      if (vector.remaining_transport_budget_ns !== null) {
        request.remainingTransportBudgetNanoseconds = BigInt(
          vector.remaining_transport_budget_ns,
        );
      }
      for (let ask = 0; ask < Number(vector.asks ?? "1"); ask++) {
        let result: string;
        try {
          const response = await decide(request);
          result = actions[response.action] ?? "unexpected";
        } catch {
          result = "error";
        }
        await Promise.all(steps);
        expect(result, vector.id).toBe(vector.expected.result);
      }
      expectArmed(vector, armed);
      expectDelivery(vector, statuses);
      executed.push(vector.id);
    }
    writeConformanceReport(
      "decision_wait",
      "adapter",
      suite.format_version,
      executed,
    );
  });
});
