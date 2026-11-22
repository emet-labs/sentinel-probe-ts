import { existsSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import { generatedTreeBunArgs } from "../../demo/generated-resolver";
import { resolvePeripheryBin } from "../../demo/periphery-bin";

describe("generatedTreeBunArgs", () => {
  it("never auto-installs and preloads the resolver", () => {
    const resolver = fileURLToPath(
      new URL("../../demo/generated-resolver.ts", import.meta.url),
    );
    expect(existsSync(resolver)).toBe(true);
    expect(generatedTreeBunArgs("x.ts", "a")).toEqual([
      "--no-install",
      "--preload",
      resolver,
      "x.ts",
      "a",
    ]);
  });
});

describe("resolvePeripheryBin", () => {
  it("honours CARGO_TARGET_DIR and falls back to <repo>/target", () => {
    expect(resolvePeripheryBin({ CARGO_TARGET_DIR: "/t" }, "/r")).toBe(
      "/t/debug/sentinel-periphery",
    );
    expect(resolvePeripheryBin({}, "/r")).toBe(
      "/r/target/debug/sentinel-periphery",
    );
  });
});
