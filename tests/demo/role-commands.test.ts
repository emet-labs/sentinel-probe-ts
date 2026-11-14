import { describe, expect, it } from "vitest";
import {
  COMMAND_KEYS,
  parseApprovalBody,
  parseCommand,
  type Role,
} from "../../demo/role-commands";

const IDENTITY = {
  actor: "agent.remediation",
  target: "service/payments",
  operation: "deploy",
  parameters: "image=payments:2",
  workflow: "change-valid",
};

/** A full, valid argument set for every command of every role. */
const VALID: Record<Role, Record<string, Record<string, string>>> = {
  approval: {
    status: {},
    filter: {},
    quit: {},
    connect: { base: "http://127.0.0.1:8080" },
    approve: IDENTITY,
    "hold-next": {},
    "stall-next": {},
    flush: {},
    "idle-epoch": {},
    redeliver: {},
    "revocable-next": {},
    revoke: IDENTITY,
    "deny-stalled": {},
  },
  broker: {
    status: {},
    filter: {},
    quit: {},
    connect: { base: "http://127.0.0.1:8080" },
    grant: IDENTITY,
  },
  executor: {
    status: {},
    filter: {},
    quit: {},
    connect: {
      base: "http://127.0.0.1:8080",
      approvalUrl: "http://127.0.0.1:9/v1/approvals",
    },
    "request-approval": IDENTITY,
    lookalike: IDENTITY,
    execute: {
      workflow: "change-valid",
      effectTarget: "service/billing",
      effectOperation: "rollback",
    },
    "execute-unapproved": { ...IDENTITY, handle: "approval-service" },
    "confirm-approval": { workflow: "change-revoked" },
    "reconnect-approval": { approvalUrl: "http://127.0.0.1:9/v1/approvals" },
  },
};

const FORBIDDEN = [
  "eventId",
  "parentEventId",
  "sequence",
  "sequenceEpoch",
  "last",
  "complete",
  "filterEpoch",
  "event_id",
  "id",
  "parent",
];

const ROLES: Role[] = ["approval", "broker", "executor"];

describe("parseCommand", () => {
  it("defines exactly the commands and keys of the plan's allowlist", () => {
    for (const role of ROLES) {
      expect(Object.keys(COMMAND_KEYS[role]).sort()).toEqual(
        Object.keys(VALID[role]).sort(),
      );
      for (const [cmd, args] of Object.entries(VALID[role])) {
        expect([...(COMMAND_KEYS[role][cmd] ?? [])].sort()).toEqual(
          Object.keys(args).sort(),
        );
      }
    }
  });

  it("parses every command with exactly its keys", () => {
    for (const role of ROLES) {
      for (const [cmd, args] of Object.entries(VALID[role])) {
        const parsed = parseCommand(role, JSON.stringify({ cmd, ...args }));
        expect(parsed.cmd).toBe(cmd);
      }
    }
    const request = parseCommand(
      "executor",
      JSON.stringify({ cmd: "request-approval", ...IDENTITY }),
    );
    expect(request).toEqual({ cmd: "request-approval", identity: IDENTITY });
    const execute = parseCommand(
      "executor",
      JSON.stringify({ cmd: "execute", workflow: "w" }),
    );
    expect(execute).toEqual({
      cmd: "execute",
      workflow: "w",
      effectTarget: undefined,
      effectOperation: undefined,
    });
  });

  it("refuses every id, sequence, epoch and counter key on every command", () => {
    for (const role of ROLES) {
      for (const [cmd, args] of Object.entries(VALID[role])) {
        for (const key of FORBIDDEN) {
          expect(
            () =>
              parseCommand(role, JSON.stringify({ cmd, ...args, [key]: "1" })),
            `${role} ${cmd} ${key}`,
          ).toThrow(`${cmd} does not take ${key}`);
        }
      }
    }
  });

  it("refuses a key another command of the same role takes", () => {
    expect(() =>
      parseCommand(
        "executor",
        JSON.stringify({ cmd: "execute", workflow: "w", handle: "x" }),
      ),
    ).toThrow("execute does not take handle");
    expect(() =>
      parseCommand(
        "approval",
        JSON.stringify({ cmd: "connect", base: "b", approvalUrl: "u" }),
      ),
    ).toThrow("connect does not take approvalUrl");
  });

  it("knows no completeness or emit command, nor another role's commands", () => {
    for (const role of ROLES) {
      for (const cmd of ["completeness", "emit"]) {
        expect(() => parseCommand(role, JSON.stringify({ cmd }))).toThrow(
          /unknown command/,
        );
      }
    }
    expect(() =>
      parseCommand(
        "approval",
        JSON.stringify({ cmd: "execute", workflow: "w" }),
      ),
    ).toThrow(/unknown command/);
    expect(() =>
      parseCommand("broker", JSON.stringify({ cmd: "approve", ...IDENTITY })),
    ).toThrow(/unknown command/);
    for (const cmd of [
      "toString",
      "__proto__",
      "constructor",
      "hasOwnProperty",
    ]) {
      for (const role of ROLES) {
        expect(() => parseCommand(role, JSON.stringify({ cmd })), cmd).toThrow(
          `unknown command ${cmd} for the ${role} role`,
        );
      }
    }
  });

  it("requires the identity, the base and the approval URL, as strings", () => {
    expect(() =>
      parseCommand(
        "executor",
        JSON.stringify({ cmd: "request-approval", ...IDENTITY, workflow: "" }),
      ),
    ).toThrow(/requires workflow/);
    expect(() =>
      parseCommand("executor", JSON.stringify({ cmd: "connect", base: "b" })),
    ).toThrow(/requires approvalUrl/);
    expect(() =>
      parseCommand(
        "broker",
        JSON.stringify({ cmd: "grant", ...IDENTITY, actor: 1 }),
      ),
    ).toThrow(/actor must be a string/);
    expect(() => parseCommand("broker", "[]")).toThrow(/JSON object/);
    expect(() => parseCommand("broker", "{}")).toThrow(/cmd/);
  });
});

describe("parseApprovalBody", () => {
  it("takes the identity only, with the approve command's discipline", () => {
    expect(parseApprovalBody(JSON.stringify(IDENTITY))).toEqual(IDENTITY);
    for (const key of [...FORBIDDEN, "cmd", "handle"]) {
      expect(() =>
        parseApprovalBody(JSON.stringify({ ...IDENTITY, [key]: "1" })),
      ).toThrow(`approve does not take ${key}`);
    }
    expect(() =>
      parseApprovalBody(JSON.stringify({ ...IDENTITY, target: undefined })),
    ).toThrow(/requires target/);
  });
});

describe("revocation commands (#469)", () => {
  it("parses revoke as an identity and confirm-approval as a workflow", () => {
    expect(
      parseCommand("approval", JSON.stringify({ cmd: "revoke", ...IDENTITY })),
    ).toEqual({ cmd: "revoke", identity: IDENTITY });
    expect(
      parseCommand("approval", JSON.stringify({ cmd: "revocable-next" })),
    ).toEqual({ cmd: "revocable-next" });
    expect(
      parseCommand(
        "executor",
        JSON.stringify({ cmd: "confirm-approval", workflow: "change-revoked" }),
      ),
    ).toEqual({ cmd: "confirm-approval", workflow: "change-revoked" });
  });

  it("gives no role an id, epoch or sequence for a revocation", () => {
    for (const key of FORBIDDEN) {
      expect(() =>
        parseCommand(
          "approval",
          JSON.stringify({ cmd: "revoke", ...IDENTITY, [key]: "x" }),
        ),
      ).toThrow(`revoke does not take ${key}`);
      expect(() =>
        parseCommand(
          "executor",
          JSON.stringify({
            cmd: "confirm-approval",
            workflow: "change-revoked",
            [key]: "x",
          }),
        ),
      ).toThrow(`confirm-approval does not take ${key}`);
    }
  });

  it("keeps revocation commands on the approval role and confirmation on the executor", () => {
    expect(() =>
      parseCommand("executor", JSON.stringify({ cmd: "revoke", ...IDENTITY })),
    ).toThrow("unknown command revoke for the executor role");
    expect(() =>
      parseCommand(
        "approval",
        JSON.stringify({ cmd: "confirm-approval", workflow: "w" }),
      ),
    ).toThrow("unknown command confirm-approval for the approval role");
  });
});
