/**
 * Where `sentinel-periphery` lives, shared by the production-change driver and
 * the cat1-live harness (#552). Side-effect free; imports only `node:path`.
 */
import { isAbsolute, resolve as resolvePath } from "node:path";

/**
 * `SENTINEL_PERIPHERY_BIN`, else `$CARGO_TARGET_DIR/debug/sentinel-periphery`,
 * else `<repo>/target/debug/sentinel-periphery`. Relative paths resolve
 * against the repository root, as Cargo resolves `CARGO_TARGET_DIR` there.
 */
export function resolvePeripheryBin(
  env: NodeJS.ProcessEnv,
  repoRoot: string,
): string {
  const explicit = env.SENTINEL_PERIPHERY_BIN;
  if (explicit !== undefined && explicit.length > 0) {
    return absoluteFrom(repoRoot, explicit);
  }
  const targetDir = env.CARGO_TARGET_DIR;
  const base =
    targetDir !== undefined && targetDir.length > 0
      ? absoluteFrom(repoRoot, targetDir)
      : resolvePath(repoRoot, "target");
  return resolvePath(base, "debug", "sentinel-periphery");
}

function absoluteFrom(root: string, path: string): string {
  return isAbsolute(path) ? path : resolvePath(root, path);
}
