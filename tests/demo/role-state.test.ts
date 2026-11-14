import { mkdtempSync, readdirSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import {
  parseRoleState,
  readRoleState,
  writeRoleState,
  type RoleState,
} from "../../demo/role-state";

const STATE: RoleState = {
  version: 1,
  role: "approval",
  sequence: {
    epoch: "1700000000001",
    lastEmitted: "1",
    completeThrough: "0",
    allocatedThrough: "1",
    delivered: [],
  },
  report: {
    lastReported: "1700000000000000000",
    activitySince: "1700000000000000000",
  },
  stalled: {
    epoch: "1700000000001",
    sequence: "1",
    identity: {
      actor: "agent.remediation",
      target: "service/payments",
      operation: "deploy",
      parameters: "image=payments:2",
      workflow: "change-approval-silent-1",
    },
  },
  filter: "CAI=",
};

const made: string[] = [];
/** A temp dir this file removes after each test. */
function tempDir(): string {
  const dir = mkdtempSync(join(tmpdir(), "sntl-state-"));
  made.push(dir);
  return dir;
}

afterEach(() => {
  for (const dir of made.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

describe("role state file", () => {
  it("writes atomically, creating the directory, and reads back exactly", () => {
    const dir = join(tempDir(), "roles");
    writeRoleState(dir, STATE);
    expect(readdirSync(dir)).toEqual(["approval.json"]);
    expect(readRoleState(dir, "approval")).toEqual(STATE);
  });

  it("reads nothing when no state was saved", () => {
    expect(readRoleState(tempDir(), "approval")).toBeUndefined();
  });

  it("refuses another version, another role, or a malformed file", () => {
    expect(() =>
      parseRoleState(JSON.stringify({ ...STATE, version: 2 }), "approval"),
    ).toThrow("role state version 2 is not 1");
    expect(() => parseRoleState(JSON.stringify(STATE), "executor")).toThrow(
      "role state was saved for approval, not executor",
    );
    expect(() => parseRoleState("{", "approval")).toThrow(/role state/);
    expect(() =>
      parseRoleState(
        JSON.stringify({ ...STATE, stalled: { epoch: "1" } }),
        "approval",
      ),
    ).toThrow(/role state/);
  });
});
