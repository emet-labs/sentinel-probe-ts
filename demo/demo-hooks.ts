/**
 * The presenter CLI's opt-in hooks (#491 PR B), for the browser specs only.
 *
 * Unset, `just demo` is exactly today's: the wall clock, no events file, all
 * three wall-clock-only checks, and today's narration. An empty string means
 * unset, as the launcher's `${VAR:-}` does.
 *
 * - `SENTINEL_DEMO_CLOCK=pinned` runs on {@link HARNESS_PINNED_CLOCK}. On it,
 *   `GET /v1/sources` reads liveness against periphery's own process clock,
 *   so every source reads silent, and the three wall-clock-only checks are
 *   skipped with a line saying so. It refuses `SENTINEL_DEMO_TIMING=1` and a
 *   non-zero `SENTINEL_DEMO_HEARTBEAT_MS`.
 * - `SENTINEL_DEMO_EVENTS_OUT` names a new file, by absolute path, that the
 *   CLI appends `demo-events-v1` lines to (`demo-events.ts`).
 *
 * `SENTINEL_DEMO_STATE_DIR` is parsed by `tools/production-change-demo.sh`
 * alone; this CLI keeps reading only `SENTINEL_DASHBOARD_DIR`.
 */
import { accessSync, constants, existsSync } from "node:fs";
import { dirname, isAbsolute } from "node:path";
import { HARNESS_PINNED_CLOCK, type Clock } from "./production-change-driver";

/** A hook value the CLI refuses; the CLI exits 2 before anything starts. */
export class DemoHookRefused extends Error {
  constructor(message: string) {
    super(message);
    this.name = "DemoHookRefused";
  }
}

export interface DemoHooks {
  readonly clock: Clock;
  /** The `demo-events-v1` file, or null when the hook is unset. */
  readonly events: string | null;
}

/** The filesystem facts the events hook depends on; injectable for tests. */
export interface HookProbe {
  exists(path: string): boolean;
  writableDir(path: string): boolean;
}

const nodeProbe: HookProbe = {
  exists: (path) => existsSync(path),
  writableDir: (path) => {
    try {
      accessSync(path, constants.W_OK);
      return true;
    } catch {
      return false;
    }
  },
};

function hookValue(env: NodeJS.ProcessEnv, name: string): string | undefined {
  const value = env[name];
  return value === undefined || value === "" ? undefined : value;
}

export function demoHooksFromEnv(
  env: NodeJS.ProcessEnv,
  probe: HookProbe = nodeProbe,
): DemoHooks {
  const clockName = hookValue(env, "SENTINEL_DEMO_CLOCK");
  let clock: Clock = { kind: "wall" };
  if (clockName === "pinned") {
    if (hookValue(env, "SENTINEL_DEMO_TIMING") === "1") {
      throw new DemoHookRefused(
        "SENTINEL_DEMO_CLOCK=pinned refuses SENTINEL_DEMO_TIMING=1: timing lines come from wall-clock runs only",
      );
    }
    const heartbeat = hookValue(env, "SENTINEL_DEMO_HEARTBEAT_MS");
    if (heartbeat !== undefined && heartbeat !== "0") {
      throw new DemoHookRefused(
        `SENTINEL_DEMO_CLOCK=pinned needs heartbeats off (SENTINEL_DEMO_HEARTBEAT_MS unset or 0), got ${JSON.stringify(heartbeat)}`,
      );
    }
    clock = HARNESS_PINNED_CLOCK;
  } else if (clockName !== undefined && clockName !== "wall") {
    throw new DemoHookRefused(
      `SENTINEL_DEMO_CLOCK must be unset, wall or pinned, got ${JSON.stringify(clockName)}`,
    );
  }

  const events = hookValue(env, "SENTINEL_DEMO_EVENTS_OUT") ?? null;
  if (events !== null) {
    if (!isAbsolute(events)) {
      throw new DemoHookRefused(
        `SENTINEL_DEMO_EVENTS_OUT must be an absolute path, got ${JSON.stringify(events)}`,
      );
    }
    if (probe.exists(events)) {
      throw new DemoHookRefused(
        `SENTINEL_DEMO_EVENTS_OUT ${events} already exists; each run writes a new file`,
      );
    }
    if (!probe.writableDir(dirname(events))) {
      throw new DemoHookRefused(
        `SENTINEL_DEMO_EVENTS_OUT ${events}: its directory is missing or not writable`,
      );
    }
  }
  return { clock, events };
}

/** The checks that read the wall clock, in the order `run()` meets them. */
export type WallOnlyCheck =
  "after-bootstrap-liveness" | "producer-time" | "heartbeat-interval";

export const WALL_ONLY_CHECKS: readonly WallOnlyCheck[] = [
  "after-bootstrap-liveness",
  "producer-time",
  "heartbeat-interval",
];

/** All three on the wall clock; none on the pinned clock. `run()` iterates this. */
export function wallOnlyChecks(
  hooks: Pick<DemoHooks, "clock">,
): readonly WallOnlyCheck[] {
  return hooks.clock.kind === "wall" ? WALL_ONLY_CHECKS : [];
}

const SKIP_REASONS: Record<WallOnlyCheck, string> = {
  "after-bootstrap-liveness":
    "After-bootstrap liveness check skipped on the pinned clock: periphery reads liveness against its own clock, so every source reads silent.",
  "producer-time":
    "Producer time check skipped on the pinned clock: the roles' producer time is pinned, not the wall clock.",
  "heartbeat-interval":
    "Heartbeat check skipped on the pinned clock: heartbeats are off and liveness is read against periphery's own clock.",
};

/** The line printed in place of a check the pinned clock cannot run. */
export function pinnedSkipLine(check: WallOnlyCheck): string {
  return SKIP_REASONS[check];
}

export function clockBanner(
  hooks: Pick<DemoHooks, "clock">,
  store: string,
): string {
  return hooks.clock.kind === "pinned"
    ? `  Store: ${store}; Observation Time: pinned (harness hook).`
    : `  Store: ${store}; Observation Time: periphery's own clock.`;
}

export function heartbeatLine(
  hooks: Pick<DemoHooks, "clock">,
  heartbeatMs: number,
): string {
  if (heartbeatMs > 0) {
    return `  Each role posts a completeness heartbeat every ${String(heartbeatMs / 1_000)} s, so running roles stay within-bound on the Sources page.`;
  }
  return hooks.clock.kind === "pinned"
    ? "  Heartbeats are off (SENTINEL_DEMO_HEARTBEAT_MS=0): sources show silent at once (the pinned clock)."
    : "  Heartbeats are off (SENTINEL_DEMO_HEARTBEAT_MS=0): sources show silent once a minute passes without completeness.";
}

export function stopApprovalNarration(hooks: Pick<DemoHooks, "clock">): string {
  const silence =
    hooks.clock.kind === "pinned"
      ? "the killed role going silent on the Sources page moves no Verdict here"
      : "the killed role going silent on the Sources page a minute later moves no Verdict here";
  return `  The executor asks the approval role over HTTP. The approval role declares sequence 1 on a new epoch and is killed before it delivers the Event or replies. The executor's request fails, and it proceeds with no approval reference. This is a crash before flush, not silence detection: ${silence}, because the approval source never delivered on that epoch (#455; \`just demo --unannounced\` shows a death that does). The Verdict page names the open Watermark under Uncertainty, and the Sources page marks it open.`;
}

/**
 * Beat 4's narration under `--unannounced` (#455): an unannounced death, with
 * the configured Liveness Floor named so the presenter says it on screen.
 */
export function unannouncedNarration(
  floorMs: number,
  heartbeatMs: number,
): string {
  return `  The approval role is alive: its last epoch is delivered and closed, and it heartbeats every ${String(heartbeatMs / 1_000)} s. It is killed with no declaration, so nothing announces the death. Sentinel notices only by silence: once it has heard nothing for its ${String(floorMs / 1_000)} s Liveness Floor (configured short for the demo; the default is 60 s), the Sources page reads it silent. Then the executor proceeds with no approval reference. The approval's closed Watermark no longer covers that effect, so the Verdict is Inconclusive and names the silent source. Without #455 the same evidence was a Violate.`;
}
