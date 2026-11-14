/**
 * `demo-events-v1` (#491 PR B): what the presenter CLI tells the browser
 * specs, under `SENTINEL_DEMO_EVENTS_OUT` only. One JSON object per line,
 * appended synchronously.
 *
 * It carries ids, URLs and PIDs, never an outcome, an authority or a
 * revision: the specs take every expected value from their own constants.
 * Each value is schema-checked here before it is written, and again,
 * independently, by `dashboard/e2e/support/demo-events.ts` when it is read.
 * A deny-list of outcome, authority and revision tokens applies to every
 * string value as well, so nothing can travel inside an id or a URL.
 *
 * No imports: the dashboard's vitest compiles this file too, to check that
 * both validators agree on the same fixtures.
 */

export const DEMO_EVENTS_SCHEMA = "demo-events-v1";

export const DEMO_PID_NAMES = [
  "approval",
  "broker",
  "executor",
  "sentinel-periphery",
  "driver",
] as const;
export type DemoPidName = (typeof DEMO_PID_NAMES)[number];

/** No string value may contain one of these, in any letter case. */
export const DEMO_EVENT_DENY_TOKENS = [
  "Satisfy",
  "Violate",
  "Inconclusive",
  "Provisional",
  "Authoritative",
  "PrefixUncertainty",
  "revision",
  "sequence_epoch",
] as const;

/**
 * The production-change Verdict id grammar, recorded in step 0: the CAT-1
 * Specification, or its CAT-2 revocation companion (beat 3, #469).
 */
export const DEMO_VERDICT_ID =
  /^production\.change\.(executor-requires-prior-approval|no-revocation-before-execution):v1:actor=[^|]+\|target=[^|]+\|operation=[^|]+\|parameters=[^|]+\|workflow=[a-z][a-z-]*$/;

/** The beats, in order. Beat 4, stop approval, kills the approval role, so it is last. */
const BEATS = [1, 2, 3, 4] as const;
/** The stop-approval beat: no approval Event, and the approval role exits first. */
const STOP_BEAT = 4;

/** The approval role's own `<role>-<epoch>-<sequence>` Event id. */
export const DEMO_APPROVAL_EVENT_ID = /^approval-[0-9]+-[0-9]+$/;

const LOOPBACK_ORIGIN =
  /^http:\/\/(127\.0\.0\.1|\[::1\]|localhost):([1-9][0-9]{0,4})$/;

export type DemoEvent =
  | {
      event: "ready";
      base: string;
      verdicts_url: string;
      sources_url: string;
      pids: Array<{ name: DemoPidName; pid: number }>;
      store: "postgres" | "memory";
      clock: "wall" | "pinned";
    }
  | { event: "prompt"; beat: 1 | 2 | 3 | 4 }
  | {
      event: "beat";
      beat: 1 | 2 | 3 | 4;
      verdict_id: string;
      url: string;
      /** Beats 1 to 3 only: the approval Event the beat is about. */
      approval_event_id?: string;
    }
  | { event: "approval-declared"; pid: number }
  | { event: "approval-exited"; pid: number }
  | { event: "done" };

export class DemoEventRefused extends Error {
  constructor(message: string) {
    super(`demo-events-v1: ${message}`);
    this.name = "DemoEventRefused";
  }
}

/** Where a stream is: what each later line is checked against. */
interface StreamState {
  seq: number;
  base?: string;
  approvalPid?: number;
  prompt: number;
  beats: number;
  declared: boolean;
  exited: boolean;
  done: boolean;
}

function refuse(message: string): never {
  throw new DemoEventRefused(message);
}

function exactKeys(line: Record<string, unknown>, keys: readonly string[]) {
  const allowed = new Set(["schema", "seq", "event", ...keys]);
  for (const key of Object.keys(line)) {
    if (!allowed.has(key)) refuse(`unknown key ${JSON.stringify(key)}`);
  }
  for (const key of keys) {
    if (!(key in line)) refuse(`missing key ${JSON.stringify(key)}`);
  }
}

function str(value: unknown, key: string): string {
  if (typeof value !== "string") refuse(`${key} must be a string`);
  return value;
}

function positiveInt(value: unknown, key: string): number {
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 1) {
    refuse(`${key} must be a positive integer`);
  }
  return value;
}

function oneOf<T extends string | number>(
  value: unknown,
  allowed: readonly T[],
  key: string,
): T {
  const found = allowed.find((candidate) => candidate === value);
  if (found === undefined) {
    refuse(`${key} must be one of ${JSON.stringify(allowed)}`);
  }
  return found;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function denyTokens(value: unknown, path: string): void {
  if (typeof value === "string") {
    const lower = value.toLowerCase();
    for (const token of DEMO_EVENT_DENY_TOKENS) {
      if (lower.includes(token.toLowerCase())) {
        refuse(`${path} carries the denied token ${token}`);
      }
    }
  } else if (Array.isArray(value)) {
    value.forEach((item, index) => {
      denyTokens(item, `${path}[${String(index)}]`);
    });
  } else if (typeof value === "object" && value !== null) {
    for (const [key, item] of Object.entries(value)) {
      denyTokens(key, `${path} key`);
      denyTokens(item, `${path}.${key}`);
    }
  }
}

/**
 * The validator table, applied to one parsed line against the stream so far.
 * Throws {@link DemoEventRefused}; on success, advances `state`.
 */
function checkLine(line: Record<string, unknown>, state: StreamState): void {
  if (line.schema !== DEMO_EVENTS_SCHEMA)
    refuse("schema is not demo-events-v1");
  if (line.seq !== state.seq + 1) {
    refuse(`seq ${String(line.seq)} does not follow ${String(state.seq)}`);
  }
  denyTokens(line, "line");
  if (state.done) refuse("a line after done");
  const event = line.event;
  if (event !== "ready" && state.base === undefined) {
    refuse("the first event must be ready");
  }
  switch (event) {
    case "ready": {
      if (state.base !== undefined) refuse("a second ready");
      exactKeys(line, [
        "base",
        "verdicts_url",
        "sources_url",
        "pids",
        "store",
        "clock",
      ]);
      const base = str(line.base, "base");
      if (
        !LOOPBACK_ORIGIN.test(base) ||
        Number(LOOPBACK_ORIGIN.exec(base)?.[2]) > 65_535
      ) {
        refuse("base must be a loopback http:// origin with a port");
      }
      if (str(line.verdicts_url, "verdicts_url") !== `${base}/verdicts`) {
        refuse("verdicts_url is not base + /verdicts");
      }
      if (str(line.sources_url, "sources_url") !== `${base}/sources`) {
        refuse("sources_url is not base + /sources");
      }
      const pids = line.pids;
      if (!Array.isArray(pids) || pids.length !== DEMO_PID_NAMES.length) {
        refuse(`pids must list exactly ${DEMO_PID_NAMES.join(", ")}`);
      }
      const seen = new Set<string>();
      let approvalPid: number | undefined;
      const entries: unknown[] = pids;
      for (const item of entries) {
        if (!isRecord(item)) {
          refuse("each pids entry must be an object");
        }
        if (Object.keys(item).sort().join(",") !== "name,pid") {
          refuse("each pids entry has exactly name and pid");
        }
        const name = oneOf(item.name, DEMO_PID_NAMES, "pids[].name");
        if (seen.has(name)) refuse(`pid name ${name} appears twice`);
        seen.add(name);
        const pid = positiveInt(item.pid, "pids[].pid");
        if (name === "approval") approvalPid = pid;
      }
      oneOf(line.store, ["postgres", "memory"] as const, "store");
      oneOf(line.clock, ["wall", "pinned"] as const, "clock");
      state.base = base;
      state.approvalPid = approvalPid;
      break;
    }
    case "prompt": {
      exactKeys(line, ["beat"]);
      const beat = oneOf(line.beat, BEATS, "beat");
      if (beat !== state.prompt + 1 || state.beats !== state.prompt) {
        refuse(`prompt ${String(beat)} out of order`);
      }
      state.prompt = beat;
      break;
    }
    case "beat": {
      const beat = oneOf(line.beat, BEATS, "beat");
      exactKeys(
        line,
        beat === STOP_BEAT
          ? ["beat", "verdict_id", "url"]
          : ["beat", "verdict_id", "url", "approval_event_id"],
      );
      if (beat !== state.prompt || state.beats !== beat - 1) {
        refuse(`beat ${String(beat)} does not follow its prompt`);
      }
      if (beat === STOP_BEAT && !state.exited) {
        refuse("beat 4 before approval-exited");
      }
      const id = str(line.verdict_id, "verdict_id");
      if (!DEMO_VERDICT_ID.test(id))
        refuse("verdict_id does not match the grammar");
      if (
        str(line.url, "url") !==
        `${state.base ?? ""}/verdicts/${encodeURIComponent(id)}`
      ) {
        refuse("url is not base + /verdicts/ + the encoded verdict_id");
      }
      if (
        beat !== STOP_BEAT &&
        !DEMO_APPROVAL_EVENT_ID.test(
          str(line.approval_event_id, "approval_event_id"),
        )
      ) {
        refuse("approval_event_id does not match approval-<epoch>-<sequence>");
      }
      state.beats = beat;
      break;
    }
    case "approval-declared":
    case "approval-exited": {
      exactKeys(line, ["pid"]);
      if (positiveInt(line.pid, "pid") !== state.approvalPid) {
        refuse(`${event} pid is not ready.pids.approval`);
      }
      if (state.prompt !== STOP_BEAT || state.beats !== STOP_BEAT - 1) {
        refuse(`${event} outside beat 4`);
      }
      if (event === "approval-declared") {
        if (state.declared) refuse("a second approval-declared");
        state.declared = true;
      } else {
        if (!state.declared || state.exited)
          refuse("approval-exited out of order");
        state.exited = true;
      }
      break;
    }
    case "done": {
      exactKeys(line, []);
      if (state.beats !== STOP_BEAT) refuse("done before beat 4");
      state.done = true;
      break;
    }
    default:
      refuse(`unknown event ${JSON.stringify(event)}`);
  }
  state.seq += 1;
}

function freshState(): StreamState {
  return {
    seq: 0,
    prompt: 0,
    beats: 0,
    declared: false,
    exited: false,
    done: false,
  };
}

function checkText(text: string, state: StreamState): void {
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    refuse(`line ${String(state.seq + 1)} is not JSON`);
  }
  if (!isRecord(parsed)) refuse("a line must be a JSON object");
  checkLine(parsed, state);
}

/**
 * Checks a whole `demo-events-v1` text, one JSON object per line, against
 * the validator table. Throws {@link DemoEventRefused} at the first bad line.
 */
export function validateDemoEventText(text: string): void {
  const state = freshState();
  for (const line of text.split("\n")) {
    if (line !== "") checkText(line, state);
  }
}

/** Numbers, checks and serialises a stream of events, one line each. */
export function createDemoEventEncoder(): { encode(event: DemoEvent): string } {
  const state = freshState();
  return {
    encode(event) {
      const line: Record<string, unknown> = {
        schema: DEMO_EVENTS_SCHEMA,
        seq: state.seq + 1,
        ...event,
      };
      // Round-trip, so what is checked is exactly what is written.
      const text = JSON.stringify(line);
      checkText(text, state);
      return `${text}\n`;
    },
  };
}

export interface DemoEventSink {
  emit(event: DemoEvent): void;
}

/**
 * The hook's sink. `out` null (the hook unset) never calls `append`. A line
 * the schema refuses is never written.
 */
export function demoEventSink(
  out: string | null,
  append: (path: string, text: string) => void,
): DemoEventSink {
  if (out === null) {
    return { emit: () => undefined };
  }
  const encoder = createDemoEventEncoder();
  return {
    emit(event) {
      append(out, encoder.encode(event));
    },
  };
}
