// The opt-in demo hooks (#491 PR B): with every hook unset, `just demo`'s
// clock, checks and narration are exactly today's.
import { describe, expect, it } from "vitest";
import {
  DemoHookRefused,
  WALL_ONLY_CHECKS,
  stopApprovalNarration,
  clockBanner,
  demoHooksFromEnv,
  heartbeatLine,
  pinnedSkipLine,
  wallOnlyChecks,
  type HookProbe,
} from "../../demo/demo-hooks";
import { HARNESS_PINNED_CLOCK } from "../../demo/production-change-driver";

/** A probe where nothing exists and every directory is writable. */
const freshProbe: HookProbe = {
  exists: () => false,
  writableDir: () => true,
};

const WALL = { clock: { kind: "wall" }, events: null } as const;

describe("demoHooksFromEnv", () => {
  it("is the wall clock with no events file when every hook is unset", () => {
    expect(demoHooksFromEnv({}, freshProbe)).toEqual(WALL);
  });

  it("treats an empty string as unset, like the launcher's ${VAR:-}", () => {
    expect(
      demoHooksFromEnv(
        { SENTINEL_DEMO_CLOCK: "", SENTINEL_DEMO_EVENTS_OUT: "" },
        freshProbe,
      ),
    ).toEqual(WALL);
  });

  it("ignores unrelated variables, including the heartbeat and timing ones", () => {
    expect(
      demoHooksFromEnv(
        { SENTINEL_DEMO_HEARTBEAT_MS: "15000", SENTINEL_DEMO_TIMING: "1" },
        freshProbe,
      ),
    ).toEqual(WALL);
  });

  it("pins the harness clock under SENTINEL_DEMO_CLOCK=pinned", () => {
    const hooks = demoHooksFromEnv(
      {
        SENTINEL_DEMO_CLOCK: "pinned",
        SENTINEL_DEMO_HEARTBEAT_MS: "0",
        SENTINEL_DEMO_EVENTS_OUT: "/tmp/sntl-e2e.x/demo-events.jsonl",
      },
      freshProbe,
    );
    expect(hooks).toEqual({
      clock: HARNESS_PINNED_CLOCK,
      events: "/tmp/sntl-e2e.x/demo-events.jsonl",
    });
  });

  it("carries the harness's own pinned values", () => {
    expect(HARNESS_PINNED_CLOCK).toEqual({
      kind: "pinned",
      observationNanos: 1_700_000_001_000_000_000n,
      reviewNanos: 1_700_000_000_000_000_000n,
      producerNanos: 1_700_000_000_000_000_000n,
    });
  });

  it.each([
    [{ SENTINEL_DEMO_CLOCK: "Pinned" }, /SENTINEL_DEMO_CLOCK/],
    [{ SENTINEL_DEMO_CLOCK: "1" }, /SENTINEL_DEMO_CLOCK/],
    [
      { SENTINEL_DEMO_CLOCK: "pinned", SENTINEL_DEMO_TIMING: "1" },
      /SENTINEL_DEMO_TIMING/,
    ],
    [
      { SENTINEL_DEMO_CLOCK: "pinned", SENTINEL_DEMO_HEARTBEAT_MS: "15000" },
      /SENTINEL_DEMO_HEARTBEAT_MS/,
    ],
    [
      { SENTINEL_DEMO_CLOCK: "pinned", SENTINEL_DEMO_HEARTBEAT_MS: "1000" },
      /SENTINEL_DEMO_HEARTBEAT_MS/,
    ],
    [{ SENTINEL_DEMO_EVENTS_OUT: "demo-events.jsonl" }, /absolute/],
    [{ SENTINEL_DEMO_EVENTS_OUT: "./x/demo-events.jsonl" }, /absolute/],
  ])("refuses %j", (env, message) => {
    expect(() => demoHooksFromEnv(env, freshProbe)).toThrow(DemoHookRefused);
    expect(() => demoHooksFromEnv(env, freshProbe)).toThrow(message);
  });

  it("refuses an events file that already exists", () => {
    const probe: HookProbe = { exists: () => true, writableDir: () => true };
    expect(() =>
      demoHooksFromEnv({ SENTINEL_DEMO_EVENTS_OUT: "/tmp/a/e.jsonl" }, probe),
    ).toThrow(/already exists/);
  });

  it("refuses an events file whose parent is not writable", () => {
    const probe: HookProbe = { exists: () => false, writableDir: () => false };
    expect(() =>
      demoHooksFromEnv({ SENTINEL_DEMO_EVENTS_OUT: "/tmp/a/e.jsonl" }, probe),
    ).toThrow(/not writable/);
  });
});

describe("wallOnlyChecks", () => {
  it("runs all three wall-clock-only checks on the wall clock", () => {
    expect(wallOnlyChecks(WALL)).toEqual(WALL_ONLY_CHECKS);
    expect(WALL_ONLY_CHECKS).toEqual([
      "after-bootstrap-liveness",
      "producer-time",
      "heartbeat-interval",
    ]);
  });

  it("runs none of them on the pinned clock", () => {
    expect(wallOnlyChecks({ clock: HARNESS_PINNED_CLOCK })).toEqual([]);
  });

  it("names each skipped check on the pinned clock", () => {
    for (const check of WALL_ONLY_CHECKS) {
      expect(pinnedSkipLine(check)).toMatch(/skipped on the pinned clock: /);
    }
  });
});

describe("narration builders", () => {
  const pinned = { clock: HARNESS_PINNED_CLOCK, events: null };

  it("keeps today's clock banner on the wall clock", () => {
    expect(clockBanner(WALL, "postgres")).toBe(
      "  Store: postgres; Observation Time: periphery's own clock.",
    );
    expect(clockBanner(WALL, "memory")).toBe(
      "  Store: memory; Observation Time: periphery's own clock.",
    );
  });

  it("names the pinned clock only under the hook", () => {
    expect(clockBanner(pinned, "postgres")).toBe(
      "  Store: postgres; Observation Time: pinned (harness hook).",
    );
  });

  it("keeps today's heartbeat lines on the wall clock", () => {
    expect(heartbeatLine(WALL, 15_000)).toBe(
      "  Each role posts a completeness heartbeat every 15 s, so running roles stay within-bound on the Sources page.",
    );
    expect(heartbeatLine(WALL, 0)).toBe(
      "  Heartbeats are off (SENTINEL_DEMO_HEARTBEAT_MS=0): sources show silent once a minute passes without completeness.",
    );
  });

  it("says sources read silent at once on the pinned clock", () => {
    expect(heartbeatLine(pinned, 0)).toBe(
      "  Heartbeats are off (SENTINEL_DEMO_HEARTBEAT_MS=0): sources show silent at once (the pinned clock).",
    );
  });

  it("keeps today's stop-approval narration on the wall clock", () => {
    expect(stopApprovalNarration(WALL)).toBe(
      "  The executor asks the approval role over HTTP. The approval role declares sequence 1 on a new epoch and is killed before it delivers the Event or replies. The executor's request fails, and it proceeds with no approval reference. This is a crash before flush, not silence detection: the killed role going silent on the Sources page a minute later moves no Verdict here, because the approval source never delivered on that epoch (#455; `just demo --unannounced` shows a death that does). The Verdict page names the open Watermark under Uncertainty, and the Sources page marks it open.",
    );
  });

  it("drops 'a minute later' from the stop-approval beat on the pinned clock only", () => {
    const text = stopApprovalNarration(pinned);
    expect(text).not.toContain("a minute later");
    expect(text).toContain(
      "the killed role going silent on the Sources page moves no Verdict here",
    );
  });
});
