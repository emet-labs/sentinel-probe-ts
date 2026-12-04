/**
 * Capture manifest for one unattended production-change demo (#473).
 *
 * The listener writes `capture.jsonl`. This module writes `manifest.json`
 * beside it from the driver's own Verdict re-reads. Nanoseconds stay strings.
 * A dirty worktree, a failed check, or a missing Observation Time sets
 * `checks_passed` false; the replay decoder refuses that manifest.
 */
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";

import { DriverError } from "./production-change-driver";

export const CAPTURE_ARTIFACT = "production-change-capture-v1";

export interface CaptureWatermark {
  sequence_epoch: string;
  last_emitted: string;
  complete_through: string;
}

export interface CaptureBeatInput {
  lineCount: number;
  workflowId: string;
  verdictId: string;
  binding: string;
  outcome: string;
  authority: string;
  reason: string | null;
  wireProtobufHex: string;
  sourceEpochs: Record<string, string>;
  approvalWatermark: CaptureWatermark | null;
}

export interface CaptureProvenance {
  pr: number | null;
  headSha: string;
  tree: string;
  dirty: boolean;
}

/** Lines in a JSONL file. A trailing newline does not add an empty record. */
export function captureLineCount(text: string): number {
  if (text.length === 0) {
    return 0;
  }
  const trimmed = text.endsWith("\n") ? text.slice(0, -1) : text;
  if (trimmed.length === 0) {
    return 0;
  }
  return trimmed.split("\n").length;
}

/** How many times `needle` occurs in `log`. */
export function countLog(log: string, needle: string): number {
  if (needle.length === 0) {
    return 0;
  }
  let count = 0;
  let from = 0;
  for (;;) {
    const at = log.indexOf(needle, from);
    if (at < 0) {
      return count;
    }
    count += 1;
    from = at + needle.length;
  }
}

export interface FailureCounts {
  produced_no_verdict: number;
  non_monotonic_refused: number;
  delivery_conflict_refused: number;
}

export function failureCounts(log: string): FailureCounts {
  return {
    produced_no_verdict: countLog(log, "produced no Verdict"),
    non_monotonic_refused: countLog(log, "non_monotonic_refused"),
    delivery_conflict_refused: countLog(log, "delivery_conflict_refused"),
  };
}

/** `HEAD` and its tree. `dirty` is true when `git status --porcelain` is non-empty. */
export function gitProvenance(repoRoot: string): CaptureProvenance {
  const headSha = git(repoRoot, ["rev-parse", "HEAD"]);
  const tree = git(repoRoot, ["rev-parse", "HEAD^{tree}"]);
  const status = git(repoRoot, ["status", "--porcelain"]);
  return { pr: null, headSha, tree, dirty: status.length > 0 };
}

export function sha256File(path: string): string {
  return createHash("sha256").update(readFileSync(path)).digest("hex");
}

/** First and last Observation Time a capture JSONL recorded. */
export function observationBounds(text: string): {
  firstNs: string | null;
  lastNs: string | null;
  clock: string | null;
} {
  let firstNs: string | null = null;
  let lastNs: string | null = null;
  let clock: string | null = null;
  for (const line of text.split("\n")) {
    if (line.length === 0) {
      continue;
    }
    const parsed: unknown = JSON.parse(line);
    if (typeof parsed !== "object" || parsed === null) {
      continue;
    }
    const observedAt = Reflect.get(parsed, "observed_at_ns");
    if (typeof observedAt !== "string") {
      continue;
    }
    const observedClock = Reflect.get(parsed, "observed_at_clock");
    if (firstNs === null) {
      firstNs = observedAt;
      clock = typeof observedClock === "string" ? observedClock : null;
    }
    lastNs = observedAt;
  }
  return { firstNs, lastNs, clock };
}

/** UTC calendar date of a nanosecond instant, for the replay provenance line. */
export function recordedOnDate(nanoseconds: string): string {
  const millis = Number(BigInt(nanoseconds) / 1_000_000n);
  return new Date(millis).toISOString().slice(0, 10);
}

/** Sequence epochs from a `GET /v1/sources` body, keyed `application/source`. */
export function sourceEpochs(body: unknown): Record<string, string> {
  if (typeof body !== "object" || body === null) {
    return {};
  }
  const items = Reflect.get(body, "items");
  if (!Array.isArray(items)) {
    return {};
  }
  const epochs: Record<string, string> = {};
  for (const item of items) {
    if (typeof item !== "object" || item === null) {
      continue;
    }
    if (Reflect.get(item, "status") !== "recorded") {
      continue;
    }
    const source = Reflect.get(item, "source");
    const completeness = Reflect.get(item, "completeness");
    if (typeof source !== "object" || source === null) {
      continue;
    }
    if (typeof completeness !== "object" || completeness === null) {
      continue;
    }
    const application = Reflect.get(source, "monitored_application_id");
    const sourceId = Reflect.get(source, "source_id");
    const epoch = Reflect.get(completeness, "sequence_epoch");
    if (typeof application !== "string" || typeof sourceId !== "string") {
      continue;
    }
    epochs[`${application}/${sourceId}`] = String(epoch);
  }
  return epochs;
}

function beatJson(beat: CaptureBeatInput): Record<string, unknown> {
  return {
    line_count: beat.lineCount,
    workflow_id: beat.workflowId,
    verdict_id: beat.verdictId,
    binding: beat.binding,
    outcome: beat.outcome,
    authority: beat.authority,
    reason: beat.reason,
    wire_protobuf_hex: beat.wireProtobufHex,
    source_epochs: beat.sourceEpochs,
    approval_watermark: beat.approvalWatermark,
  };
}

export interface CaptureManifestInput {
  repoRoot: string;
  captureDir: string;
  store: "postgres" | "memory";
  postgresVersion: string | null;
  clock: "pinned" | "wall";
  failures: readonly string[];
  peripheryLog: string;
  bootstrapLines: number;
  valid: CaptureBeatInput;
  wrongTarget: CaptureBeatInput;
  stopApproval: CaptureBeatInput;
}

/**
 * Writes `manifest.json`. Returns whether the replay decoder will accept it.
 */
export function writeCaptureManifest(input: CaptureManifestInput): {
  path: string;
  checksPassed: boolean;
} {
  const jsonl = readFileSync(join(input.captureDir, "capture.jsonl"), "utf8");
  const bounds = observationBounds(jsonl);
  const counts = failureCounts(input.peripheryLog);
  const provenance = gitProvenance(input.repoRoot);
  const boundaries = [
    input.bootstrapLines,
    input.valid.lineCount,
    input.wrongTarget.lineCount,
    input.stopApproval.lineCount,
  ];
  const monotone = boundaries.every(
    (count, index) => index === 0 || count > (boundaries[index - 1] ?? -1),
  );
  // `produced no Verdict` is counted, not failed: one pass can log it and a
  // later pass still record the Verdict the driver's checks accepted.
  // A refused completeness row or a delivery conflict is a failed recording.
  const checksPassed =
    input.failures.length === 0 &&
    counts.non_monotonic_refused === 0 &&
    counts.delivery_conflict_refused === 0 &&
    !provenance.dirty &&
    bounds.firstNs !== null &&
    bounds.lastNs !== null &&
    monotone &&
    input.valid.wireProtobufHex.length > 0 &&
    input.wrongTarget.wireProtobufHex.length > 0 &&
    input.stopApproval.wireProtobufHex.length > 0;
  if (bounds.firstNs === null || bounds.lastNs === null) {
    throw new DriverError(
      "demo capture recorded no Observation Time; the replay cannot be pinned",
    );
  }
  const manifest = {
    artifact: CAPTURE_ARTIFACT,
    data_class: "tenant",
    checks_passed: checksPassed,
    listener: "serialized",
    unattended: true,
    store: input.store,
    postgres_version: input.postgresVersion,
    clock: input.clock,
    acceptance_contract_sha256: sha256File(
      join(
        input.repoRoot,
        "testdata/production-change/acceptance-contract.json",
      ),
    ),
    provenance: {
      pr: provenance.pr,
      head_sha: provenance.headSha,
      tree: provenance.tree,
      dirty: provenance.dirty,
    },
    recorded_on: recordedOnDate(bounds.firstNs),
    recorded_on_ns: bounds.firstNs,
    as_of_ns: bounds.lastNs,
    as_of_clock: bounds.clock,
    failure_counts: counts,
    beats: {
      bootstrap: { line_count: input.bootstrapLines },
      valid: beatJson(input.valid),
      wrong_target: beatJson(input.wrongTarget),
      stop_approval: beatJson(input.stopApproval),
    },
  };
  const path = join(input.captureDir, "manifest.json");
  writeFileSync(path, `${JSON.stringify(manifest, null, 2)}\n`);
  return { path, checksPassed };
}

function git(repoRoot: string, args: string[]): string {
  try {
    return execFileSync("git", args, {
      cwd: repoRoot,
      encoding: "utf8",
    }).trim();
  } catch (error) {
    const detail = error instanceof Error ? error.message : String(error);
    throw new DriverError(`git ${args.join(" ")} failed: ${detail}`);
  }
}
