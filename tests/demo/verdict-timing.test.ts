import {
  chmodSync,
  mkdirSync,
  mkdtempSync,
  realpathSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import { execFileSync } from "node:child_process";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { timingSwitch } from "../../demo/role-env";
import {
  REPORTABLE_RUNS,
  TIMING_SCHEMA,
  assertWritable,
  beatTiming,
  classify,
  classifyFirst,
  encodeLine,
  nearestRank,
  parseLine,
  readReplyTiming,
  summarize,
  timingFromEnv,
  timingRecorder,
  type BeatName,
  type BeatObservation,
  type BeatRevision,
  type ReplyTiming,
  type RunFacts,
  type Snapshot,
  type TimingLine,
} from "../../demo/verdict-timing";

// Every value below is injected. Nothing here reads a clock or measures a
// duration: these cases check ordering, presence and arithmetic only.

const META: RunFacts["meta"] = {
  sha: "0123456789abcdef0123456789abcdef01234567",
  dirty: false,
  store: "postgres",
  postgres: "postgres (PostgreSQL) 18.4",
  heartbeat_ms: 15_000,
  observation: "unpinned",
  bun: "1.3.13",
  os: "darwin 25.5.0",
  cpu: "test cpu x 8",
  memory_bytes: 17_179_869_184,
};

const REVISION: BeatRevision = {
  id: "verdict-valid",
  revision: "2",
  outcome: "Satisfy",
  authority: "Authoritative",
};

function snapshot(...items: Array<Partial<BeatRevision>>): Snapshot {
  return {
    ok: true,
    listed: items.length + 1,
    items: items.map((item) => ({ ...REVISION, ...item })),
  };
}

const EMPTY: Snapshot = { ok: true, listed: 0, items: [] };

function timing(overrides: Partial<ReplyTiming> = {}): ReplyTiming {
  return {
    export_delivered: true,
    close_status: 200,
    t_emit: "1000",
    t_emit_ack: "1700",
    t_close: "2000",
    t_close_ack: "2900",
    g_pre: EMPTY,
    g_emit: EMPTY,
    g_close: snapshot({}),
    close_preceded: 0,
    ...overrides,
  };
}

function observe(
  reply: ReplyTiming | undefined,
  revision: BeatRevision = REVISION,
  beat: BeatName = "valid",
): BeatObservation {
  return {
    beat,
    revision,
    timing: reply,
    trigger: reply === undefined ? undefined : classify(revision, reply),
  };
}

function facts(overrides: Partial<RunFacts> = {}): RunFacts {
  return {
    checksPassed: true,
    reread: { revision: REVISION.revision, unchanged: true },
    meta: META,
    ...overrides,
  };
}

describe("timing switches (T1)", () => {
  it("the role switch takes unset, 0 and 1, and refuses anything else", () => {
    expect(timingSwitch({})).toBe(false);
    expect(timingSwitch({ SENTINEL_DEMO_TIMING: "0" })).toBe(false);
    expect(timingSwitch({ SENTINEL_DEMO_TIMING: "1" })).toBe(true);
    for (const bad of ["", "true", "yes", "2", " 1", "on"]) {
      expect(() => timingSwitch({ SENTINEL_DEMO_TIMING: bad })).toThrow(
        /SENTINEL_DEMO_TIMING/,
      );
    }
  });

  it("the role switch is allowed on the pinned clock", () => {
    expect(
      timingSwitch({
        SENTINEL_DEMO_TIMING: "1",
        SENTINEL_DEMO_PRODUCER_NANOS: "1700000000000000000",
      }),
    ).toBe(true);
  });

  const on = {
    SENTINEL_DEMO_TIMING: "1",
    SENTINEL_DEMO_TIMING_OUT: "/tmp/timing.jsonl",
  };
  const run = {
    unattended: true,
    pinned: false,
    listenHost: "127.0.0.1",
    repoRoot: "/repo",
    cwd: "/repo/sdk/typescript",
  };

  it("the driver switch is off when the role switch is off", () => {
    expect(timingFromEnv({}, run)).toBeUndefined();
    expect(
      timingFromEnv(
        { SENTINEL_DEMO_TIMING: "0", SENTINEL_DEMO_TIMING_OUT: "/x" },
        run,
      ),
    ).toBeUndefined();
  });

  it("the driver switch takes every loopback listen host", () => {
    for (const listenHost of ["127.0.0.1", "::1", "localhost"]) {
      expect(timingFromEnv(on, { ...run, listenHost })).toEqual({
        out: "/tmp/timing.jsonl",
      });
    }
  });

  it("the driver switch refuses an interactive run", () => {
    expect(() => timingFromEnv(on, { ...run, unattended: false })).toThrow(
      /--unattended/,
    );
  });

  it("the driver switch refuses the pinned clock", () => {
    expect(() => timingFromEnv(on, { ...run, pinned: true })).toThrow(/pinned/);
  });

  it("the driver switch refuses a listen address that is not loopback", () => {
    for (const listenHost of ["0.0.0.0", "192.168.1.4", "example.test"]) {
      expect(() => timingFromEnv(on, { ...run, listenHost })).toThrow(
        /loopback/,
      );
    }
  });

  it("the driver switch refuses a missing SENTINEL_DEMO_TIMING_OUT", () => {
    expect(() => timingFromEnv({ SENTINEL_DEMO_TIMING: "1" }, run)).toThrow(
      /SENTINEL_DEMO_TIMING_OUT/,
    );
    expect(() =>
      timingFromEnv({ ...on, SENTINEL_DEMO_TIMING_OUT: "" }, run),
    ).toThrow(/SENTINEL_DEMO_TIMING_OUT/);
  });

  it("the driver switch refuses an output file inside the repository, and resolves it absolute (#555 review N4)", () => {
    for (const out of ["timing.jsonl", "../../docs/t.jsonl", "/repo/x.jsonl"]) {
      expect(() =>
        timingFromEnv({ ...on, SENTINEL_DEMO_TIMING_OUT: out }, run),
      ).toThrow(/inside the repository/);
    }
    expect(
      timingFromEnv(
        { ...on, SENTINEL_DEMO_TIMING_OUT: "../../../out/t.jsonl" },
        run,
      ),
    ).toEqual({ out: "/out/t.jsonl" });
    expect(
      timingFromEnv(
        { ...on, SENTINEL_DEMO_TIMING_OUT: "/repository-sibling/t.jsonl" },
        run,
      ),
    ).toEqual({ out: "/repository-sibling/t.jsonl" });
  });

  describe("output-path guard beyond the lexical check (#555 review R1)", () => {
    function scratch(): { dir: string; done: () => void } {
      const dir = realpathSync(mkdtempSync(join(tmpdir(), "sntl-guard-")));
      return { dir, done: () => rmSync(dir, { recursive: true, force: true }) };
    }
    const at = (repoRoot: string, out: string) =>
      timingFromEnv(
        { ...on, SENTINEL_DEMO_TIMING_OUT: out },
        { ...run, repoRoot, cwd: repoRoot },
      );

    it("a top-level entry whose name starts with two dots is inside the repository", () => {
      const { dir, done } = scratch();
      try {
        const repo = join(dir, "repo");
        mkdirSync(join(repo, "..timing"), { recursive: true });
        expect(() => at(repo, join(repo, "..timing", "x.jsonl"))).toThrow(
          /inside the repository/,
        );
      } finally {
        done();
      }
    });

    it("a symlink that points into the repository is refused", () => {
      const { dir, done } = scratch();
      try {
        const repo = join(dir, "repo");
        const outside = join(dir, "outside");
        mkdirSync(repo);
        mkdirSync(outside);
        symlinkSync(repo, join(outside, "link"));
        expect(() => at(repo, join(outside, "link", "x.jsonl"))).toThrow(
          /inside the repository/,
        );
        expect(() => at(repo, join(outside, "link", "new", "x.jsonl"))).toThrow(
          /inside the repository/,
        );
      } finally {
        done();
      }
    });

    it("any git work tree is refused, and a missing git is not a work tree", () => {
      const { dir, done } = scratch();
      const savedPath = process.env.PATH;
      try {
        const repo = join(dir, "repo");
        const other = join(dir, "other-tree");
        mkdirSync(repo);
        mkdirSync(join(other, "docs"), { recursive: true });
        execFileSync("git", ["init", "--quiet", other]);
        expect(() => at(repo, join(other, "docs", "x.jsonl"))).toThrow(
          /git work tree/,
        );
        const plain = join(dir, "plain");
        mkdirSync(plain);
        expect(at(repo, join(plain, "x.jsonl"))).toEqual({
          out: join(plain, "x.jsonl"),
        });
        process.env.PATH = join(dir, "no-git-here");
        expect(at(repo, join(other, "docs", "x.jsonl"))).toEqual({
          out: join(other, "docs", "x.jsonl"),
        });
      } finally {
        process.env.PATH = savedPath;
        done();
      }
    });
  });

  it("assertWritable takes a new or writable file and refuses anything else", () => {
    const dir = mkdtempSync(join(tmpdir(), "sntl-timing-"));
    try {
      expect(() => assertWritable(join(dir, "new.jsonl"))).not.toThrow();
      const existing = join(dir, "old.jsonl");
      writeFileSync(existing, "");
      expect(() => assertWritable(existing)).not.toThrow();
      expect(() => assertWritable(join(dir, "missing", "t.jsonl"))).toThrow(
        /SENTINEL_DEMO_TIMING_OUT/,
      );
      expect(() => assertWritable(dir)).toThrow(/SENTINEL_DEMO_TIMING_OUT/);
      chmodSync(existing, 0o444);
      expect(() => assertWritable(existing)).toThrow(
        /SENTINEL_DEMO_TIMING_OUT/,
      );
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("the driver switch refuses a garbage role switch", () => {
    expect(() =>
      timingFromEnv({ ...on, SENTINEL_DEMO_TIMING: "yes" }, run),
    ).toThrow(/SENTINEL_DEMO_TIMING/);
  });
});

describe("beatTiming arithmetic and discards (T2)", () => {
  it("is t_close_ack - t_close for the close trigger, with the close read's listed count", () => {
    const line = beatTiming(observe(timing()), facts());
    expect(line).toMatchObject({
      schema: TIMING_SCHEMA,
      beat: "valid",
      kept: true,
      discard: null,
      trigger: "close",
      l_pipeline_ns: "900",
      listed: 2,
      close_from_emit_ns: "1900",
    });
  });

  it("is t_emit_ack - t_emit for the event-export trigger, with no close supplement", () => {
    const reply = timing({
      g_emit: { ok: true, listed: 3, items: [REVISION] },
      g_close: snapshot({}),
    });
    const line = beatTiming(observe(reply), facts());
    expect(line).toMatchObject({
      kept: true,
      trigger: "event-export",
      l_pipeline_ns: "700",
      listed: 3,
      close_from_emit_ns: null,
    });
  });

  it("discards a negative interval", () => {
    const line = beatTiming(
      observe(timing({ t_close: "3000", t_close_ack: "2999" })),
      facts(),
    );
    expect(line).toMatchObject({
      kept: false,
      discard: "negative-interval",
      l_pipeline_ns: null,
    });
  });

  it("discards a run whose unattended checks failed", () => {
    expect(
      beatTiming(observe(timing()), facts({ checksPassed: false })),
    ).toMatchObject({ kept: false, discard: "check-failed" });
  });

  it("discards a non-200 export and a non-200 close", () => {
    expect(
      beatTiming(observe(timing({ export_delivered: false })), facts()),
    ).toMatchObject({ kept: false, discard: "export-refused" });
    expect(
      beatTiming(observe(timing({ close_status: 409 })), facts()),
    ).toMatchObject({ kept: false, discard: "close-refused" });
  });

  it("discards a failed or missing snapshot", () => {
    const failed: Snapshot = { ok: false, error: "GET returned 500" };
    for (const key of ["g_pre", "g_emit", "g_close"] as const) {
      expect(
        beatTiming(observe(timing({ [key]: failed })), facts()),
      ).toMatchObject({ kept: false, discard: "snapshot-failed" });
      expect(
        beatTiming(observe(timing({ [key]: null })), facts()),
      ).toMatchObject({ kept: false, discard: "snapshot-failed" });
    }
  });

  it("discards a close that another post sent after delivery preceded", () => {
    expect(
      beatTiming(observe(timing({ close_preceded: 1 })), facts()),
    ).toMatchObject({ kept: false, discard: "close-preceded" });
    expect(
      beatTiming(observe(timing({ close_preceded: null })), facts()),
    ).toMatchObject({ kept: false, discard: "close-preceded" });
  });

  it("keeps an event-export run whatever the close was preceded by (#555 review R2)", () => {
    const exported = {
      g_emit: snapshot({}),
      g_close: snapshot({}),
    };
    for (const preceded of [1, null]) {
      expect(
        beatTiming(
          observe(timing({ ...exported, close_preceded: preceded })),
          facts(),
        ),
      ).toMatchObject({ kept: true, trigger: "event-export" });
    }
  });

  it("discards a reply with no timing, and a missing stamp", () => {
    expect(beatTiming(observe(undefined), facts())).toMatchObject({
      kept: false,
      discard: "no-timing",
    });
    expect(
      beatTiming(observe(timing({ t_close_ack: null })), facts()),
    ).toMatchObject({ kept: false, discard: "missing-stamp" });
  });

  it("records the end-of-run re-read on every line", () => {
    const line = beatTiming(
      observe(timing()),
      facts({ reread: { revision: "3", unchanged: false } }),
    );
    expect(line.reread).toEqual({ revision: "3", unchanged: false });
    expect(line.meta).toEqual(META);
  });
});

describe("classifier (T3)", () => {
  it("classifies each trigger by the beat revision's id and revision", () => {
    expect(classify(REVISION, timing({ g_emit: snapshot({}) }))).toBe(
      "event-export",
    );
    expect(classify(REVISION, timing())).toBe("close");
    expect(classify(REVISION, timing({ g_close: EMPTY }))).toBe("formed-later");
    expect(classify(REVISION, timing({ g_pre: snapshot({}) }))).toBe(
      "pre-existing",
    );
  });

  it("a later revision in a snapshot does not hold the beat revision", () => {
    expect(
      classify(REVISION, timing({ g_close: snapshot({ revision: "3" }) })),
    ).toBe("formed-later");
  });

  it("discards formed-later and pre-existing", () => {
    expect(
      beatTiming(observe(timing({ g_close: EMPTY })), facts()),
    ).toMatchObject({
      kept: false,
      discard: "formed-later",
      trigger: "formed-later",
    });
    expect(
      beatTiming(observe(timing({ g_pre: snapshot({}) })), facts()),
    ).toMatchObject({ kept: false, discard: "pre-existing" });
  });

  it("a same-outcome earlier revision: the headline is close, first is event-export", () => {
    const revision: BeatRevision = {
      id: "verdict-stop",
      revision: "2",
      outcome: "Inconclusive",
      authority: "Provisional",
      inconclusive_reason: "PrefixUncertainty",
    };
    const reply = timing({
      g_emit: snapshot({ ...revision, revision: "1" }),
      g_close: snapshot(revision),
    });
    expect(classify(revision, reply)).toBe("close");
    expect(classifyFirst(revision, reply)).toEqual({
      revision: "1",
      trigger: "event-export",
    });
    const line = beatTiming(observe(reply, revision, "stop approval"), facts());
    expect(line).toMatchObject({
      kept: true,
      trigger: "close",
      l_pipeline_ns: "900",
      first: { revision: "1", trigger: "event-export", l_pipeline_ns: "700" },
    });
    expect(line.revision.inconclusive_reason).toBe("PrefixUncertainty");
  });

  it("first equals the headline when no earlier revision had the outcome", () => {
    const reply = timing({
      g_emit: snapshot({ revision: "1", outcome: "Inconclusive" }),
    });
    expect(classifyFirst(REVISION, reply)).toEqual({
      revision: "2",
      trigger: "close",
    });
  });

  it("in wrong target, two Bindings in one workflow: only the beat revision's id counts", () => {
    const executor: BeatRevision = {
      id: "verdict-executor-binding",
      revision: "2",
      outcome: "Violate",
      authority: "Provisional",
    };
    const approval = {
      id: "verdict-approval-binding",
      revision: "2",
      outcome: "Violate",
      authority: "Provisional",
    };
    const reply = timing({
      g_emit: { ok: true, listed: 2, items: [approval] },
      g_close: { ok: true, listed: 2, items: [approval, executor] },
    });
    expect(classify(executor, reply)).toBe("close");
    expect(classifyFirst(executor, reply)?.trigger).toBe("close");
  });

  it("reads a role's reply timing, and refuses a malformed one", () => {
    const reply = timing();
    expect(readReplyTiming(JSON.parse(JSON.stringify(reply)))).toEqual(reply);
    expect(readReplyTiming(undefined)).toBeUndefined();
    expect(readReplyTiming({ ...reply, t_emit: 5 })).toBeUndefined();
    expect(readReplyTiming({ ...reply, g_emit: { ok: true } })).toBeUndefined();
  });
});

describe("summary (T3)", () => {
  function kept(beat: BeatName, nanos: number): TimingLine {
    const ack = 2000 + nanos;
    return beatTiming(
      observe(timing({ t_close_ack: String(ack) }), REVISION, beat),
      facts(),
    );
  }

  it("uses nearest rank: N = 20 makes p95 the 19th value and the median the 10th", () => {
    const values = Array.from({ length: 20 }, (_, index) => BigInt(index + 1));
    expect(nearestRank(values, 95)).toBe(19n);
    expect(nearestRank(values, 50)).toBe(10n);
    expect(nearestRank(values, 100)).toBe(20n);
    expect(nearestRank([7n], 95)).toBe(7n);
  });

  it("reports median, p95 and max per beat from 20 kept runs", () => {
    const lines = Array.from({ length: REPORTABLE_RUNS }, (_, index) =>
      kept("valid", (index + 1) * 1_000_000),
    );
    const text = summarize(lines).join("\n");
    expect(text).toContain("valid: 20 runs, 20 kept");
    expect(text).toContain(
      "L_pipeline (beat revision): median 10.000 ms, p95 19.000 ms, max 20.000 ms (N = 20)",
    );
    expect(text).toContain("triggers: close 20");
  });

  it("marks fewer than 20 kept runs not reportable, and counts discards per beat", () => {
    const lines = [
      ...Array.from({ length: 19 }, () => kept("wrong target", 1_000_000)),
      beatTiming(
        observe(timing({ close_status: 409 }), REVISION, "wrong target"),
        facts(),
      ),
      beatTiming(
        observe(timing(), REVISION, "wrong target"),
        facts({ checksPassed: false }),
      ),
    ];
    const text = summarize(lines).join("\n");
    expect(text).toContain("wrong target: 21 runs, 19 kept");
    expect(text).toContain("close-refused 1");
    expect(text).toContain("check-failed 1");
    expect(text).toContain("N = 19, below 20, not reportable");
    expect(text).not.toMatch(/median \d/);
  });

  it("labels a beat whose runs are mostly formed-later, bounded by the heartbeat interval", () => {
    const later = beatTiming(
      observe(timing({ g_close: EMPTY }), REVISION, "stop approval"),
      facts(),
    );
    const lines = [
      ...Array.from({ length: 3 }, () => later),
      kept("stop approval", 1_000_000),
    ];
    const text = summarize(lines).join("\n");
    expect(text).toContain(
      "not measurable: formed-later in 3 of 4 runs; the delay a presenter would see is then bounded by the heartbeat interval (15 s), the next post that evaluates",
    );
  });

  it("never pools runs with different metadata, and takes each group's heartbeat (#555 review N5)", () => {
    const later = (meta: RunFacts["meta"]) =>
      beatTiming(
        observe(timing({ g_close: EMPTY }), REVISION, "stop approval"),
        facts({ meta }),
      );
    const other = { ...META, sha: "f".repeat(40), heartbeat_ms: 2_000 };
    const off = { ...META, sha: "e".repeat(40), heartbeat_ms: 0 };
    const lines = [
      later(META),
      later(META),
      later(other),
      later(off),
      later({ ...META, dirty: true }),
      later({ ...META, store: "memory", postgres: null }),
      later({ ...META, cpu: "another cpu x 4" }),
      later({ ...META, postgres: "postgres (PostgreSQL) 16.4" }),
      later({ ...META, bun: "1.3.14" }),
    ];
    const text = summarize(lines);
    const groups = text.filter((line) => line.startsWith("group "));
    expect(groups).toHaveLength(8);
    expect(groups[0]).toBe(
      `group 1: commit ${META.sha.slice(0, 12)}, clean, store postgres, postgres (PostgreSQL) 18.4, bun 1.3.13, heartbeat 15 s, machine darwin 25.5.0 / test cpu x 8 / 17179869184 bytes`,
    );
    expect(text).toContain(
      "stop approval: 2 runs, 0 kept; discarded formed-later 2",
    );
    const joined = text.join("\n");
    expect(joined).toContain("bounded by the heartbeat interval (2 s)");
    expect(joined).toContain(
      "not measurable: formed-later in 1 of 1 runs; heartbeats were off in these runs, so no later post bounds the delay a presenter would see",
    );
    expect(joined).not.toContain("(0 s)");
    expect(joined).toContain(", dirty, ");
  });

  it("round-trips lines through verdict-timing-v1", () => {
    const line = beatTiming(
      observe(
        timing({ g_emit: snapshot({ revision: "1" }) }),
        { ...REVISION, inconclusive_reason: "PrefixUncertainty" },
        "stop approval",
      ),
      facts(),
    );
    const text = encodeLine(line);
    expect(text).not.toContain("\n");
    expect(JSON.parse(text)).toMatchObject({ schema: "verdict-timing-v1" });
    expect(parseLine(text)).toEqual(line);
    expect(() =>
      parseLine(text.replace(TIMING_SCHEMA, "verdict-timing-v0")),
    ).toThrow(/verdict-timing-v1/);
  });
});

describe("timing recorder (#555 review N6)", () => {
  it("a run that stopped writes each observed beat once, as a failed check", () => {
    const written: string[] = [];
    const recorder = timingRecorder((text) => written.push(text));
    recorder.hook(observe(timing(), REVISION, "valid"));
    recorder.reread("valid", { revision: "2", unchanged: true });
    recorder.hook(
      observe(timing(), { ...REVISION, id: "verdict-wrong" }, "wrong target"),
    );
    expect(recorder.finish(false, META)).toBe(2);
    expect(recorder.finish(true, META)).toBeUndefined();
    expect(written).toHaveLength(1);
    const lines = (written[0] ?? "")
      .split("\n")
      .filter((line) => line.length > 0)
      .map(parseLine);
    expect(lines.map((line) => [line.beat, line.kept, line.discard])).toEqual([
      ["valid", false, "check-failed"],
      ["wrong target", false, "check-failed"],
    ]);
    expect(lines[0]?.reread).toEqual({ revision: "2", unchanged: true });
    // A beat stopped before its re-read never counts as unchanged.
    expect(lines[1]?.reread).toEqual({ revision: "2", unchanged: false });
  });

  it("a run that matched keeps its lines, and nothing observed writes nothing", () => {
    const written: string[] = [];
    const recorder = timingRecorder((text) => written.push(text));
    recorder.hook(observe(timing(), REVISION, "valid"));
    recorder.reread("valid", { revision: "2", unchanged: true });
    expect(recorder.finish(true, META)).toBe(1);
    expect(parseLine((written[0] ?? "").trim()).kept).toBe(true);
    const empty: string[] = [];
    expect(timingRecorder((text) => empty.push(text)).finish(true, META)).toBe(
      0,
    );
    expect(empty).toEqual([]);
  });
});
