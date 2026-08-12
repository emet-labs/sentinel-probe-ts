import { z } from "zod";

export const SourceTierEnum = z.enum(["ANCHOR", "CONTRIBUTING"]);

export const sourceTierConfigSchema = z.record(
  z.string(), // source_handle
  z
    .object({
      tier: SourceTierEnum,
    })
    .passthrough(),
);

export type SourceTierConfig = z.infer<typeof sourceTierConfigSchema>;
