/**
 * The role state file for restarting a production-change role (any-order
 * demo).
 *
 * A role started with a state directory (`SENTINEL_DEMO_ROLE_STATE_DIR`)
 * saves its sequence state, report instants, stalled request and last Event
 * Filter to `<dir>/<role>.json` after every change. A restarted approval role
 * reads it back: with `--resume` it reopens the Sequence Epoch it stalled on;
 * without, it starts on an epoch after the saved one. Either way it reloads
 * the saved Filter, because periphery pushes the Filter only on publish.
 *
 * Writes are atomic (a temporary file, then a rename), so a role killed
 * mid-write leaves the previous state, never a torn file. Every refusal's
 * message starts with `role state`.
 */
import {
  existsSync,
  mkdirSync,
  readFileSync,
  renameSync,
  writeFileSync,
} from "node:fs";
import { join } from "node:path";
import type { Identity, Role } from "./role-commands";
import type { SequenceState } from "./role-sequence";

/** The environment variable that names a role's state directory. */
export const ROLE_STATE_DIR_ENV = "SENTINEL_DEMO_ROLE_STATE_DIR";

/** One role's saved state. */
export interface RoleState {
  version: 1;
  role: Role;
  sequence: SequenceState;
  /** The report instants, in decimal nanoseconds. */
  report: { lastReported: string; activitySince: string };
  /** The request the approval role stalled on: its declared slot and identity. */
  stalled: { epoch: string; sequence: string; identity: Identity } | null;
  /** Base64 of `toBinary(EventFilterSchema, filter)`, or null before any Filter. */
  filter: string | null;
}

/**
 * Why a saved state cannot be resumed, or undefined when it can: it must hold
 * a stalled request whose slot is on the saved Sequence Epoch, allocated and
 * not yet delivered. Checked before the role is ready, so a torn or stale
 * pair is refused before anything posts.
 */
export function resumeRefusal(state: RoleState): string | undefined {
  const stalled = state.stalled;
  if (stalled === null) {
    return `--resume found no stalled request in the saved state for ${state.role}`;
  }
  const slot = `${stalled.epoch}/${stalled.sequence}`;
  if (stalled.epoch !== state.sequence.epoch) {
    return `--resume refused: the saved stalled slot ${slot} is not on the saved Sequence Epoch ${state.sequence.epoch}`;
  }
  const sequence = /^\d+$/.test(stalled.sequence)
    ? BigInt(stalled.sequence)
    : 0n;
  const allocated = /^\d+$/.test(state.sequence.allocatedThrough)
    ? BigInt(state.sequence.allocatedThrough)
    : 0n;
  if (sequence < 1n || sequence > allocated) {
    return `--resume refused: the saved stalled slot ${slot} was never allocated on Sequence Epoch ${state.sequence.epoch}`;
  }
  if (state.sequence.delivered.includes(stalled.sequence)) {
    return `--resume refused: the saved stalled slot ${slot} was already delivered`;
  }
  return undefined;
}

/** `<dir>/<role>.json`. */
export function roleStatePath(dir: string, role: Role): string {
  return join(dir, `${role}.json`);
}

/** Saves `state` atomically, creating `dir` if needed. */
export function writeRoleState(dir: string, state: RoleState): void {
  mkdirSync(dir, { recursive: true });
  const path = roleStatePath(dir, state.role);
  const temporary = `${path}.tmp`;
  writeFileSync(temporary, `${JSON.stringify(state)}\n`);
  renameSync(temporary, path);
}

/** The saved state for `role` in `dir`, or undefined when none was saved. */
export function readRoleState(dir: string, role: Role): RoleState | undefined {
  const path = roleStatePath(dir, role);
  if (!existsSync(path)) {
    return undefined;
  }
  return parseRoleState(readFileSync(path, "utf8"), role);
}

/** Parses and checks a saved state for `role`. Throws `role state …`. */
export function parseRoleState(text: string, role: Role): RoleState {
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch (error) {
    throw new Error(
      `role state is not JSON: ${error instanceof Error ? error.message : String(error)}`,
      { cause: error },
    );
  }
  const top = objectAt(parsed, "the file");
  if (top.version !== 1) {
    throw new Error(`role state version ${String(top.version)} is not 1`);
  }
  const saved = top.role;
  if (saved !== "approval" && saved !== "broker" && saved !== "executor") {
    throw new Error(`role state names no role: ${JSON.stringify(saved)}`);
  }
  if (saved !== role) {
    throw new Error(`role state was saved for ${saved}, not ${role}`);
  }
  const sequence = objectAt(top.sequence, "sequence");
  const delivered = sequence.delivered;
  if (!Array.isArray(delivered)) {
    throw new Error("role state: sequence.delivered is not a list");
  }
  const report = objectAt(top.report, "report");
  return {
    version: 1,
    role: saved,
    sequence: {
      epoch: stringAt(sequence, "epoch", "sequence"),
      lastEmitted: stringAt(sequence, "lastEmitted", "sequence"),
      completeThrough: stringAt(sequence, "completeThrough", "sequence"),
      allocatedThrough: stringAt(sequence, "allocatedThrough", "sequence"),
      delivered: delivered.map((slot, index) => {
        if (typeof slot !== "string") {
          throw new Error(
            `role state: sequence.delivered[${String(index)}] is not a string`,
          );
        }
        return slot;
      }),
    },
    report: {
      lastReported: stringAt(report, "lastReported", "report"),
      activitySince: stringAt(report, "activitySince", "report"),
    },
    stalled: top.stalled === null ? null : stalledAt(top.stalled),
    filter: top.filter === null ? null : stringAt(top, "filter", "the file"),
  };
}

function stalledAt(value: unknown): NonNullable<RoleState["stalled"]> {
  const stalled = objectAt(value, "stalled");
  const identity = objectAt(stalled.identity, "stalled.identity");
  return {
    epoch: stringAt(stalled, "epoch", "stalled"),
    sequence: stringAt(stalled, "sequence", "stalled"),
    identity: {
      actor: stringAt(identity, "actor", "stalled.identity"),
      target: stringAt(identity, "target", "stalled.identity"),
      operation: stringAt(identity, "operation", "stalled.identity"),
      parameters: stringAt(identity, "parameters", "stalled.identity"),
      workflow: stringAt(identity, "workflow", "stalled.identity"),
    },
  };
}

function objectAt(value: unknown, where: string): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new Error(`role state: ${where} is not an object`);
  }
  return Object.fromEntries(Object.entries(value));
}

function stringAt(
  fields: Record<string, unknown>,
  key: string,
  where: string,
): string {
  const value = fields[key];
  if (typeof value !== "string") {
    throw new Error(`role state: ${where}.${key} is not a string`);
  }
  return value;
}
