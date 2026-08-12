import { describe, it, expect } from "vitest";
import { SourceTier } from "../../src/generated";
import {
  loadSourceTierConfig,
  tierForHandle,
} from "../../src/config/source-tier";

describe("source-tier config", () => {
  it("valid config parses", () => {
    const config = loadSourceTierConfig({
      "gateway.tool-calls": { tier: "ANCHOR" },
      "agent.runtime": { tier: "CONTRIBUTING" },
    });
    expect(Object.keys(config)).toHaveLength(2);
  });

  it("tierForHandle returns SourceTier.ANCHOR for anchor", () => {
    const config = loadSourceTierConfig({
      "gateway.tool-calls": { tier: "ANCHOR" },
    });
    expect(tierForHandle(config, "gateway.tool-calls")).toBe(SourceTier.ANCHOR);
  });

  it("tierForHandle returns SourceTier.CONTRIBUTING for contributing", () => {
    const config = loadSourceTierConfig({
      "agent.runtime": { tier: "CONTRIBUTING" },
    });
    expect(tierForHandle(config, "agent.runtime")).toBe(
      SourceTier.CONTRIBUTING,
    );
  });

  it("missing source_handle throws", () => {
    const config = loadSourceTierConfig({
      "gateway.tool-calls": { tier: "ANCHOR" },
    });
    expect(() => tierForHandle(config, "unknown.handle")).toThrow(
      'source-tier: no entry for source_handle "unknown.handle"',
    );
  });

  it("invalid tier value throws (zod)", () => {
    expect(() =>
      loadSourceTierConfig({
        "bad.source": { tier: "PRIMARY" },
      }),
    ).toThrow();
  });

  it("empty config → tierForHandle always throws (no silent default)", () => {
    const config = loadSourceTierConfig({});
    expect(() => tierForHandle(config, "any.handle")).toThrow();
  });

  it("extra keys in entry are preserved (passthrough)", () => {
    const config = loadSourceTierConfig({
      "gateway.tool-calls": { tier: "ANCHOR", extra: "metadata" },
    });
    expect(config["gateway.tool-calls"]?.extra).toBe("metadata");
  });

  it("non-object config throws", () => {
    expect(() => loadSourceTierConfig("not-an-object")).toThrow();
  });

  it("non-string tier value throws", () => {
    expect(() =>
      loadSourceTierConfig({
        "bad.source": { tier: 123 },
      }),
    ).toThrow();
  });

  it("handles with dots are valid keys", () => {
    const config = loadSourceTierConfig({
      "gateway.tool-calls": { tier: "ANCHOR" },
      "agent.runtime.v2": { tier: "CONTRIBUTING" },
    });
    expect(tierForHandle(config, "gateway.tool-calls")).toBe(SourceTier.ANCHOR);
    expect(tierForHandle(config, "agent.runtime.v2")).toBe(
      SourceTier.CONTRIBUTING,
    );
  });
});
