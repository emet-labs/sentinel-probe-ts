import { mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

// The executed-vector report (#489). With SENTINEL_CONFORMANCE_REPORT_DIR set, a conformance
// test writes <dir>/typescript/<suite kind>/<part>.json once every case it lists has passed;
// tools/check-probe-sdk-conformance.py --executed counts the ids. Unset, nothing is written.

const manifestPath = fileURLToPath(
  new URL(
    "../../../../testdata/probe-sdk-conformance/manifest-v1.json",
    import.meta.url,
  ),
);

export function writeConformanceReport(
  suiteKind: string,
  part: string,
  formatVersion: string,
  executed: readonly string[],
): void {
  const root = process.env["SENTINEL_CONFORMANCE_REPORT_DIR"];
  if (root === undefined || root === "") return;
  if (!/^[A-Za-z0-9._-]+$/.test(part)) throw new Error(`bad part ${part}`);
  const manifest: unknown = JSON.parse(readFileSync(manifestPath, "utf8"));
  const manifestVersion =
    typeof manifest === "object" &&
    manifest !== null &&
    "format_version" in manifest
      ? manifest.format_version
      : undefined;
  if (typeof manifestVersion !== "string")
    throw new Error("manifest has no format_version");
  const dir = join(root, "typescript", suiteKind);
  mkdirSync(dir, { recursive: true });
  const body = JSON.stringify({
    manifest_version: manifestVersion,
    format_version: formatVersion,
    executed,
  });
  const temporary = join(dir, `.${part}.${String(process.pid)}.tmp`);
  writeFileSync(temporary, body);
  renameSync(temporary, join(dir, `${part}.json`));
}
