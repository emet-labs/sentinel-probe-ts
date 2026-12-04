import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";

import {
  captureLineCount,
  countLog,
  failureCounts,
  observationBounds,
  recordedOnDate,
  sourceEpochs,
  writeCaptureManifest,
} from "../../demo/production-change-capture";
import { DriverError, REPO_ROOT } from "../../demo/production-change-driver";
import { parseOptions } from "../../demo/production-change-demo";

describe("production-change capture", () => {
  it("counts jsonl lines and failure phrases", () => {
    expect(captureLineCount("")).toBe(0);
    expect(captureLineCount("\n")).toBe(0);
    expect(captureLineCount('{"a":1}\n{"a":2}\n')).toBe(2);
    expect(
      countLog(
        "produced no Verdict\nproduced no Verdict",
        "produced no Verdict",
      ),
    ).toBe(2);
    expect(failureCounts("non_monotonic_refused once")).toEqual({
      produced_no_verdict: 0,
      non_monotonic_refused: 1,
      delivery_conflict_refused: 0,
    });
  });

  it("keeps Observation Time as strings and dates the first one", () => {
    const text = [
      JSON.stringify({ path: "/v1/candidates", observed_at_ns: null }),
      JSON.stringify({
        path: "/v1/traces",
        observed_at_ns: "1700000001000000000",
        observed_at_clock: "sentinel",
      }),
      "",
    ].join("\n");
    expect(observationBounds(text)).toEqual({
      firstNs: "1700000001000000000",
      lastNs: "1700000001000000000",
      clock: "sentinel",
    });
    expect(recordedOnDate("1700000001000000000")).toBe("2023-11-14");
  });

  it("reads source epochs from a sources body", () => {
    expect(
      sourceEpochs({
        items: [
          {
            status: "recorded",
            source: {
              monitored_application_id: "approval",
              source_id: "demo",
            },
            completeness: { sequence_epoch: 2 },
          },
          { status: "not-recorded" },
        ],
      }),
    ).toEqual({ "approval/demo": "2" });
  });

  it("refuses --capture without --unattended", () => {
    expect(() => parseOptions(["--capture", "/tmp/cap"])).toThrow(DriverError);
    const parsed = parseOptions([
      "--unattended",
      "--capture",
      "/tmp/cap",
      "--store",
      "memory",
    ]);
    if (parsed === "help") {
      throw new Error("help");
    }
    expect(parsed.captureDir).toBe("/tmp/cap");
    expect(parsed.unattended).toBe(true);
    expect(parsed.store).toBe("memory");
  });

  it("writes checks_passed false when a completeness row was refused", () => {
    const dir = mkdtempSync(join(tmpdir(), "sentinel-capture-"));
    try {
      writeFileSync(
        join(dir, "capture.jsonl"),
        `${JSON.stringify({
          observed_at_ns: "1700000001000000000",
          observed_at_clock: "sentinel",
        })}\n`,
      );
      const beat = {
        lineCount: 2,
        workflowId: "change-valid",
        verdictId: "v",
        binding: "b",
        outcome: "Satisfy",
        authority: "Authoritative",
        reason: null,
        wireProtobufHex: "ab",
        sourceEpochs: {},
        approvalWatermark: null,
      };
      const written = writeCaptureManifest({
        repoRoot: REPO_ROOT,
        captureDir: dir,
        store: "memory",
        postgresVersion: null,
        clock: "pinned",
        failures: [],
        peripheryLog: "sentinel-periphery: non_monotonic_refused\n",
        bootstrapLines: 1,
        valid: { ...beat, lineCount: 2 },
        wrongTarget: {
          ...beat,
          lineCount: 3,
          workflowId: "change-wrong-target",
          outcome: "Violate",
          authority: "Provisional",
        },
        stopApproval: {
          ...beat,
          lineCount: 4,
          workflowId: "change-approval-silent",
          outcome: "Inconclusive",
          authority: "Provisional",
          reason: "PrefixUncertainty",
          approvalWatermark: {
            sequence_epoch: "1",
            last_emitted: "1",
            complete_through: "0",
          },
        },
      });
      expect(written.checksPassed).toBe(false);
      const parsed: unknown = JSON.parse(readFileSync(written.path, "utf8"));
      if (typeof parsed !== "object" || parsed === null) {
        throw new Error("manifest is not an object");
      }
      const counts = Reflect.get(parsed, "failure_counts");
      if (typeof counts !== "object" || counts === null) {
        throw new Error("manifest has no failure_counts");
      }
      expect(Reflect.get(parsed, "checks_passed")).toBe(false);
      expect(Reflect.get(parsed, "data_class")).toBe("tenant");
      expect(Reflect.get(parsed, "recorded_on_ns")).toBe("1700000001000000000");
      expect(Reflect.get(counts, "non_monotonic_refused")).toBe(1);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
