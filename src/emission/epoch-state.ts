// Carries a sealed Sequence Epoch across a restart (ADR-0035 addendum, EME-490).
//
// A restarted source that names the epoch it followed keeps its epoch chain, so Sentinel needs
// no re-arm and still judges a workflow that spans the restart. The claim is only safe for an
// epoch Sentinel accepted as sealed, so the file is written after such a close and consumed on
// the next start. A run that crashes leaves no file, and the run after it claims nothing.

import { readFileSync, renameSync, unlinkSync, writeFileSync } from "node:fs";

/** Reads and removes the sealed epoch at `path`. `undefined` when there is nothing to claim. */
export function takeSealedEpoch(
  path: string,
  logger: (message: string) => void,
): bigint | undefined {
  try {
    const text = readFileSync(path, "utf8").trim();
    // Removed before use: a claim that cannot be consumed is not made.
    unlinkSync(path);
    if (/^[1-9][0-9]{0,18}$/.test(text)) {
      return BigInt(text);
    }
    logger(`sentinel: ignored an unreadable epoch state file at ${path}`);
  } catch (error) {
    const absent =
      error instanceof Error && "code" in error && error.code === "ENOENT";
    if (!absent) {
      logger(`sentinel: could not take the epoch state file: ${String(error)}`);
    }
  }
  return undefined;
}

/** Records `epoch` as sealed. A failure is logged: the next run then claims nothing. */
export function saveSealedEpoch(
  path: string,
  epoch: bigint,
  logger: (message: string) => void,
): void {
  try {
    const temporary = `${path}.tmp`;
    writeFileSync(temporary, `${epoch}\n`, { mode: 0o600 });
    renameSync(temporary, path);
  } catch (error) {
    logger(`sentinel: could not write the epoch state file: ${String(error)}`);
  }
}
