import { type SourceTierConfig, sourceTierConfigSchema } from "./schema";
import { SourceTier } from "../generated";

export function loadSourceTierConfig(raw: unknown): SourceTierConfig {
  return sourceTierConfigSchema.parse(raw); // throws on invalid
}

/** Resolve the proto SourceTier enum for a source_handle; throws if undeclared. */
export function tierForHandle(
  config: SourceTierConfig,
  sourceHandle: string,
): SourceTier {
  const entry = config[sourceHandle];
  if (!entry) {
    throw new Error(
      `source-tier: no entry for source_handle "${sourceHandle}"`,
    );
  }
  return entry.tier === "ANCHOR" ? SourceTier.ANCHOR : SourceTier.CONTRIBUTING;
}
