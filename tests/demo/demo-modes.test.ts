import { spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { PassThrough } from "node:stream";
import { describe, expect, it } from "vitest";
import {
  controlListen,
  controlRoomUrl,
  createMenuInput,
  modeRefusal,
  parseOptions,
  roleStateDirFor,
  signalExitCode,
  signalsUnattended,
} from "../../demo/production-change-demo";
import { AUTHORITY_NOTE } from "../../demo/any-order";
import {
  DriverError,
  HARNESS_PINNED_CLOCK,
  REPO_ROOT,
  SDK_ROOT,
} from "../../demo/production-change-driver";

const hasBun = spawnSync("bun", ["--version"]).status === 0;

const parse = (argv: string[]) => {
  const options = parseOptions(argv);
  if (options === "help") throw new Error("help");
  return options;
};

describe("any-order modes: options", () => {
  it("parses the modes", () => {
    expect(parse([])).toEqual({
      store: "postgres",
      unattended: false,
      unannounced: false,
      mode: { kind: "beats" },
    });
    expect(parse(["--free"]).mode).toEqual({
      kind: "free",
      withUnannounced: false,
    });
    expect(parse(["--shuffle"]).mode).toEqual({
      kind: "shuffle",
      orders: 5,
      seed: undefined,
      withUnannounced: false,
    });
    expect(
      parse(["--shuffle", "3", "--seed", "71", "--with-unannounced"]).mode,
    ).toEqual({ kind: "shuffle", orders: 3, seed: 71, withUnannounced: true });
    expect(parse(["--shuffle", "--seed", "0"]).mode).toEqual({
      kind: "shuffle",
      orders: 5,
      seed: 0,
      withUnannounced: false,
    });
    expect(
      parse(["--store", "memory", "--free", "--with-unannounced"]).mode,
    ).toEqual({ kind: "free", withUnannounced: true });
  });

  it("refuses combinations that cannot run", () => {
    const exclusive =
      "--free, --shuffle and --unattended are mutually exclusive";
    for (const argv of [
      ["--free", "--shuffle"],
      ["--free", "--unattended"],
      ["--shuffle", "--unattended"],
    ]) {
      expect(() => parse(argv)).toThrow(exclusive);
    }
    expect(() => parse(["--free", "--unannounced"])).toThrow(
      "--unannounced is the four-beat demo's beat 4; use --with-unannounced with --free or --shuffle",
    );
    expect(() => parse(["--with-unannounced"])).toThrow(
      "--with-unannounced needs --free or --shuffle",
    );
    expect(() => parse(["--seed", "3"])).toThrow("--seed needs --shuffle");
    expect(() => parse(["--shuffle", "0"])).toThrow(
      "--shuffle takes 1 to 40 orders, got 0",
    );
    expect(() => parse(["--shuffle", "41"])).toThrow(
      "--shuffle takes 1 to 40 orders, got 41",
    );
    expect(parse(["--shuffle", "40"]).mode).toMatchObject({ orders: 40 });
    expect(() => parse(["--shuffle", "--seed", "-1"])).toThrow(
      "--seed takes a whole number from 0 to 4294967295, got -1",
    );
    expect(() => parse(["--shuffle", "--seed", "4294967296"])).toThrow(
      "--seed takes a whole number from 0 to 4294967295, got 4294967296",
    );
    expect(() => parse(["--shuffle", "--seed"])).toThrow(
      "--seed takes a whole number from 0 to 4294967295, got (nothing)",
    );
  });

  it("refuses modes the hooks cannot serve", () => {
    const wall = { clock: { kind: "wall" as const }, events: null };
    const pinned = { clock: HARNESS_PINNED_CLOCK, events: null };
    expect(modeRefusal(parse(["--free"]), pinned)).toBe(
      "--free needs periphery's own clock; unset SENTINEL_DEMO_CLOCK",
    );
    expect(
      modeRefusal(parse(["--shuffle", "--with-unannounced"]), pinned),
    ).toBe(
      "--with-unannounced needs periphery's own clock; unset SENTINEL_DEMO_CLOCK",
    );
    expect(modeRefusal(parse(["--shuffle"]), pinned)).toBeUndefined();
    expect(
      modeRefusal(parse(["--free"]), { ...wall, events: "/tmp/e.jsonl" }),
    ).toBe(
      "SENTINEL_DEMO_EVENTS_OUT is for the four-beat demo's browser specs; unset it for --free and --shuffle",
    );
    expect(
      modeRefusal(parse([]), { ...wall, events: "/tmp/e.jsonl" }),
    ).toBeUndefined();
  });

  it("a signal cuts a shuffle short with 128 + n; it ends --free normally", () => {
    expect(
      signalExitCode("SIGINT", signalsUnattended(parse(["--shuffle"]))),
    ).toBe(130);
    expect(signalExitCode("SIGINT", signalsUnattended(parse(["--free"])))).toBe(
      0,
    );
  });

  it("keeps role state in the launcher's run dir, else in a temp dir the CLI owns", () => {
    expect(
      roleStateDirFor({ SENTINEL_DEMO_PID_FILE: "/tmp/sntl-demo.abc/pids" }),
    ).toEqual({ dir: "/tmp/sntl-demo.abc/roles", owned: false });
    expect(roleStateDirFor({}, () => "/tmp/sntl-roles-x")).toEqual({
      dir: "/tmp/sntl-roles-x",
      owned: true,
    });
  });
});

describe("the presenter CLI process", () => {
  it.skipIf(!hasBun)(
    "refuses a flag it cannot run with exit 2 and the reason, starting nothing",
    () => {
      const run = spawnSync(
        "bun",
        ["demo/production-change-demo.ts", "--shuffle", "0"],
        { cwd: SDK_ROOT, encoding: "utf8", timeout: 15_000 },
      );
      expect(run.status).toBe(2);
      expect(run.stdout).toContain(
        "demo: --shuffle takes 1 to 40 orders, got 0",
      );
    },
    20_000,
  );
});

describe("--free menu input", () => {
  it("menu input drops lines typed while a unit runs, then returns the next line", async () => {
    const input = new PassThrough();
    const menu = createMenuInput(input);
    input.write("1\n4\n");
    await new Promise((resolve) => setImmediate(resolve));
    const next = menu.next();
    input.write(" 5 \n");
    await expect(next).resolves.toBe(" 5 ");
    menu.close();
  });

  it("menu input rejects a pending choice when input closes", async () => {
    const input = new PassThrough();
    const pending = createMenuInput(input).next();
    input.end();
    await expect(pending).rejects.toThrow(
      "input closed; press q or Ctrl-C to stop",
    );
  });
});

describe("--free control port", () => {
  it("listens on 127.0.0.1:8090 unless SENTINEL_DEMO_CONTROL_LISTEN says otherwise", () => {
    expect(controlListen({})).toEqual({
      host: "127.0.0.1",
      port: 8090,
      listen: "127.0.0.1:8090",
    });
    expect(
      controlListen({ SENTINEL_DEMO_CONTROL_LISTEN: "127.0.0.1:9001" }),
    ).toEqual({ host: "127.0.0.1", port: 9001, listen: "127.0.0.1:9001" });
  });

  it("refuses a malformed SENTINEL_DEMO_CONTROL_LISTEN", () => {
    for (const listen of ["nope", "127.0.0.1:0", "127.0.0.1:70000", ""]) {
      expect(() =>
        controlListen({ SENTINEL_DEMO_CONTROL_LISTEN: listen }),
      ).toThrow(DriverError);
    }
    expect(() =>
      controlListen({ SENTINEL_DEMO_CONTROL_LISTEN: "nope" }),
    ).toThrow("SENTINEL_DEMO_CONTROL_LISTEN must be host:port, got nope");
  });

  it("names a non-default control channel in the control room's address", () => {
    expect(
      controlRoomUrl("http://127.0.0.1:8080", "http://127.0.0.1:8090"),
    ).toBe("http://127.0.0.1:8080/demo");
    expect(
      controlRoomUrl("http://127.0.0.1:18620", "http://127.0.0.1:9001"),
    ).toBe(
      "http://127.0.0.1:18620/demo?control=http%3A%2F%2F127.0.0.1%3A9001%2F",
    );
  });
});

describe("any-order documentation", () => {
  it("documents both any-order modes and their test steps", () => {
    const doc = readFileSync(
      `${REPO_ROOT}/docs/demo/production-change.md`,
      "utf8",
    );
    for (const needle of [
      "### Any order: just demo --free and --shuffle",
      "just demo --shuffle 3 --seed 71",
      "just demo --free",
      "not convicted",
      "Restart approval",
      AUTHORITY_NOTE,
      "/demo",
      "SENTINEL_DEMO_CONTROL_LISTEN",
    ]) {
      expect(doc).toContain(needle);
    }
    expect(doc).not.toMatch(/\b(span|result|rule|policy)\b[^\n]*any order/i);
  });
});
