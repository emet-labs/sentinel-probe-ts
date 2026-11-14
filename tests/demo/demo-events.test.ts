// demo-events-v1 (#491 PR B): ids, URLs and PIDs only, every value checked
// before it is written. dashboard/e2e/support/demo-events.test.ts runs the
// same fixtures through the browser harness's independent parser.
import { describe, expect, it, vi } from "vitest";
import {
  DEMO_EVENTS_SCHEMA,
  DemoEventRefused,
  createDemoEventEncoder,
  demoEventSink,
  validateDemoEventText,
  type DemoEvent,
} from "../../demo/demo-events";

const base = "http://127.0.0.1:18493";
const validId =
  "production.change.executor-requires-prior-approval:v1:actor=agent.remediation|target=service/payments|operation=deploy|parameters=image=payments:2|workflow=change-valid";

function url(id: string): string {
  return `${base}/verdicts/${encodeURIComponent(id)}`;
}

const ready: DemoEvent = {
  event: "ready",
  base,
  verdicts_url: `${base}/verdicts`,
  sources_url: `${base}/sources`,
  pids: [
    { name: "approval", pid: 101 },
    { name: "broker", pid: 102 },
    { name: "executor", pid: 103 },
    { name: "sentinel-periphery", pid: 104 },
    { name: "driver", pid: 100 },
  ],
  store: "postgres",
  clock: "pinned",
};

function encodeAll(events: DemoEvent[]): string[] {
  const encoder = createDemoEventEncoder();
  return events.map((event) => encoder.encode(event));
}

describe("createDemoEventEncoder", () => {
  it("numbers lines from 1 and writes the schema first", () => {
    const [first, second] = encodeAll([ready, { event: "prompt", beat: 1 }]);
    expect(first).toMatch(/\n$/);
    expect(JSON.parse(first ?? "")).toMatchObject({
      schema: DEMO_EVENTS_SCHEMA,
      seq: 1,
      event: "ready",
    });
    expect(Object.keys(JSON.parse(first ?? ""))[0]).toBe("schema");
    expect(JSON.parse(second ?? "")).toEqual({
      schema: DEMO_EVENTS_SCHEMA,
      seq: 2,
      event: "prompt",
      beat: 1,
    });
  });

  it("encodes a whole run", () => {
    const wrongId = validId
      .replace("service/payments", "service/billing")
      .replace("change-valid", "change-wrong-target");
    const revokedId = validId
      .replace(
        "executor-requires-prior-approval",
        "no-revocation-before-execution",
      )
      .replace("change-valid", "change-revoked");
    const stopId = validId.replace("change-valid", "change-approval-silent");
    expect(
      encodeAll([
        ready,
        { event: "prompt", beat: 1 },
        {
          event: "beat",
          beat: 1,
          verdict_id: validId,
          url: url(validId),
          approval_event_id: "approval-1700000000000-1",
        },
        { event: "prompt", beat: 2 },
        {
          event: "beat",
          beat: 2,
          verdict_id: wrongId,
          url: url(wrongId),
          approval_event_id: "approval-1700000000001-1",
        },
        { event: "prompt", beat: 3 },
        {
          event: "beat",
          beat: 3,
          verdict_id: revokedId,
          url: url(revokedId),
          approval_event_id: "approval-1700000000002-1",
        },
        { event: "prompt", beat: 4 },
        { event: "approval-declared", pid: 101 },
        { event: "approval-exited", pid: 101 },
        { event: "beat", beat: 4, verdict_id: stopId, url: url(stopId) },
        { event: "done" },
      ]),
    ).toHaveLength(12);
  });

  it("refuses done before beat 4", () => {
    expect(() =>
      encodeAll([ready, { event: "prompt", beat: 1 }, { event: "done" }]),
    ).toThrow(/done before beat 4/);
  });

  it("refuses the approval role's exit outside beat 4 (#469)", () => {
    expect(() =>
      encodeAll([
        ready,
        { event: "prompt", beat: 1 },
        { event: "approval-declared", pid: 101 },
      ]),
    ).toThrow(/outside beat 4/);
  });

  it.each<[string, Record<string, unknown>[]]>([
    ["a first event other than ready", [{ event: "prompt", beat: 1 }]],
    ["an unknown key", [{ ...ready, revision_hint: "2" }]],
    ["a wrong type", [{ ...ready, store: 1 }]],
    ["an outcome in a value", [{ ...ready, store: "Satisfy" }]],
    ["a non-loopback base", [{ ...ready, base: "http://192.0.2.1:18493" }]],
    [
      "an unknown pid name",
      [
        {
          ...ready,
          pids: [...ready.pids.slice(0, 4), { name: "fanout", pid: 100 }],
        },
      ],
    ],
    [
      "a duplicate pid name",
      [
        {
          ...ready,
          pids: [...ready.pids.slice(0, 4), { name: "broker", pid: 100 }],
        },
      ],
    ],
    [
      "a mismatched url",
      [
        ready,
        { event: "prompt", beat: 1 },
        {
          event: "beat",
          beat: 1,
          verdict_id: validId,
          url: `${url(validId)}?o=Violate`,
          approval_event_id: "approval-1700000000000-1",
        },
      ],
    ],
    [
      "a beat that skips its prompt",
      [
        ready,
        {
          event: "beat",
          beat: 1,
          verdict_id: validId,
          url: url(validId),
          approval_event_id: "approval-1700000000000-1",
        },
      ],
    ],
  ])("refuses %s", (_name, events) => {
    const text = events
      .map((event, index) =>
        JSON.stringify({
          schema: DEMO_EVENTS_SCHEMA,
          seq: index + 1,
          ...event,
        }),
      )
      .join("\n");
    expect(() => {
      validateDemoEventText(text);
    }).toThrow(DemoEventRefused);
  });

  it("refuses a seq gap", () => {
    const text = [
      JSON.stringify({ schema: DEMO_EVENTS_SCHEMA, seq: 1, ...ready }),
      JSON.stringify({
        schema: DEMO_EVENTS_SCHEMA,
        seq: 3,
        event: "prompt",
        beat: 1,
      }),
    ].join("\n");
    expect(() => {
      validateDemoEventText(text);
    }).toThrow(/seq 3 does not follow 1/);
  });
});

describe("demoEventSink", () => {
  it("never calls its writer when the hook is unset", () => {
    const append = vi.fn();
    const sink = demoEventSink(null, append);
    sink.emit(ready);
    sink.emit({ event: "prompt", beat: 1 });
    expect(append).not.toHaveBeenCalled();
  });

  it("appends one encoded line per event to the named file", () => {
    const append = vi.fn();
    const sink = demoEventSink("/tmp/e.jsonl", append);
    sink.emit(ready);
    expect(append).toHaveBeenCalledTimes(1);
    expect(append.mock.calls[0]?.[0]).toBe("/tmp/e.jsonl");
    expect(String(append.mock.calls[0]?.[1])).toMatch(/^\{"schema":/);
  });

  it("writes nothing for an event its schema refuses", () => {
    const append = vi.fn();
    const sink = demoEventSink("/tmp/e.jsonl", append);
    expect(() => sink.emit({ event: "done" })).toThrow(DemoEventRefused);
    expect(append).not.toHaveBeenCalled();
  });
});
