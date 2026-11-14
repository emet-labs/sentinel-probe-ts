/**
 * The per-command allowlist for the production-change demo roles (#472).
 *
 * The roles own every Event id, causal predecessor, sequence number,
 * Sequence Epoch and completeness counter. So no command takes any of them:
 * {@link parseCommand} rejects any key a command does not define, and role
 * code reads command keys only through it. The approval role's HTTP body is
 * held to the `approve` command's list by {@link parseApprovalBody}.
 *
 * The one wiring value, the executor's `approvalUrl`, is forwarded byte for
 * byte from the approval role's own ready line, at `connect` and, after the
 * approval role restarts (any-order demo), at `reconnect-approval`.
 * `deny-stalled` takes nothing: a resumed approval role fills the slot it
 * saved.
 */

export type Role = "approval" | "broker" | "executor";

/** The action identity an approval names and an effect performs. */
export interface Identity {
  actor: string;
  target: string;
  operation: string;
  parameters: string;
  workflow: string;
}

const IDENTITY_KEYS = [
  "actor",
  "target",
  "operation",
  "parameters",
  "workflow",
] as const;

const NONE: readonly string[] = [];

/** Every role's commands and the keys each takes, besides `cmd`. */
export const COMMAND_KEYS: Readonly<
  Record<Role, Readonly<Record<string, readonly string[]>>>
> = {
  approval: {
    status: NONE,
    filter: NONE,
    quit: NONE,
    connect: ["base"],
    approve: IDENTITY_KEYS,
    "hold-next": NONE,
    "stall-next": NONE,
    flush: NONE,
    "idle-epoch": NONE,
    redeliver: NONE,
    "revocable-next": NONE,
    revoke: IDENTITY_KEYS,
    "deny-stalled": NONE,
  },
  broker: {
    status: NONE,
    filter: NONE,
    quit: NONE,
    connect: ["base"],
    grant: IDENTITY_KEYS,
  },
  executor: {
    status: NONE,
    filter: NONE,
    quit: NONE,
    connect: ["base", "approvalUrl"],
    "request-approval": IDENTITY_KEYS,
    lookalike: IDENTITY_KEYS,
    execute: ["workflow", "effectTarget", "effectOperation"],
    "execute-unapproved": [...IDENTITY_KEYS, "handle"],
    "confirm-approval": ["workflow"],
    "reconnect-approval": ["approvalUrl"],
  },
};

export type RoleCommand =
  | { cmd: "status" | "filter" | "quit" }
  | { cmd: "connect"; base: string; approvalUrl: string | undefined }
  | {
      cmd:
        | "hold-next"
        | "stall-next"
        | "flush"
        | "idle-epoch"
        | "redeliver"
        | "revocable-next"
        | "deny-stalled";
    }
  | {
      cmd: "approve" | "grant" | "request-approval" | "lookalike" | "revoke";
      identity: Identity;
    }
  | { cmd: "confirm-approval"; workflow: string }
  | { cmd: "reconnect-approval"; approvalUrl: string }
  | {
      cmd: "execute";
      workflow: string;
      effectTarget: string | undefined;
      effectOperation: string | undefined;
    }
  | {
      cmd: "execute-unapproved";
      identity: Identity;
      handle: string | undefined;
    };

/** One stdin line for `role`. Throws on an unknown command or key. */
export function parseCommand(role: Role, line: string): RoleCommand {
  const fields = objectOf(line, "command");
  const cmd = fields.cmd;
  if (typeof cmd !== "string" || cmd.length === 0) {
    throw new Error("command is missing cmd");
  }
  const commands = COMMAND_KEYS[role];
  const keys = Object.hasOwn(commands, cmd) ? commands[cmd] : undefined;
  if (keys === undefined) {
    throw new Error(`unknown command ${cmd} for the ${role} role`);
  }
  const args = allowed(cmd, fields, keys, ["cmd"]);
  switch (cmd) {
    case "status":
    case "filter":
    case "quit":
    case "hold-next":
    case "stall-next":
    case "flush":
    case "idle-epoch":
    case "redeliver":
    case "revocable-next":
    case "deny-stalled":
      return { cmd };
    case "connect":
      return {
        cmd,
        base: required(cmd, args, "base"),
        approvalUrl:
          role === "executor" ? required(cmd, args, "approvalUrl") : undefined,
      };
    case "approve":
    case "grant":
    case "request-approval":
    case "lookalike":
    case "revoke":
      return { cmd, identity: identityOf(cmd, args) };
    case "confirm-approval":
      return { cmd, workflow: required(cmd, args, "workflow") };
    case "reconnect-approval":
      return { cmd, approvalUrl: required(cmd, args, "approvalUrl") };
    case "execute":
      return {
        cmd,
        workflow: required(cmd, args, "workflow"),
        effectTarget: optional(cmd, args, "effectTarget"),
        effectOperation: optional(cmd, args, "effectOperation"),
      };
    case "execute-unapproved":
      return {
        cmd,
        identity: identityOf(cmd, args),
        handle: optional(cmd, args, "handle"),
      };
    default:
      throw new Error(`unknown command ${cmd} for the ${role} role`);
  }
}

/**
 * The approval role's `POST /v1/approvals` and `POST /v1/approvals/status`
 * body: the identity only.
 */
export function parseApprovalBody(text: string): Identity {
  const fields = objectOf(text, "approval request");
  return identityOf(
    "approve",
    allowed("approve", fields, COMMAND_KEYS.approval.approve ?? NONE, []),
  );
}

function objectOf(text: string, what: string): Record<string, unknown> {
  const parsed: unknown = JSON.parse(text);
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
    throw new Error(`${what} must be a JSON object`);
  }
  return Object.fromEntries(Object.entries(parsed));
}

function allowed(
  cmd: string,
  fields: Record<string, unknown>,
  keys: readonly string[],
  extra: readonly string[],
): Record<string, unknown> {
  for (const key of Object.keys(fields)) {
    if (!keys.includes(key) && !extra.includes(key)) {
      throw new Error(`${cmd} does not take ${key}`);
    }
  }
  return fields;
}

function optional(
  cmd: string,
  fields: Record<string, unknown>,
  key: string,
): string | undefined {
  const value = fields[key];
  if (value === undefined) {
    return undefined;
  }
  if (typeof value !== "string") {
    throw new Error(`${cmd}: ${key} must be a string`);
  }
  return value;
}

function required(
  cmd: string,
  fields: Record<string, unknown>,
  key: string,
): string {
  const value = optional(cmd, fields, key);
  if (value === undefined || value.length === 0) {
    throw new Error(`${cmd} requires ${key}`);
  }
  return value;
}

function identityOf(cmd: string, fields: Record<string, unknown>): Identity {
  return {
    actor: required(cmd, fields, "actor"),
    target: required(cmd, fields, "target"),
    operation: required(cmd, fields, "operation"),
    parameters: required(cmd, fields, "parameters"),
    workflow: required(cmd, fields, "workflow"),
  };
}
