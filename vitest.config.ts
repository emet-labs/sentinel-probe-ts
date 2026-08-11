import { defineConfig } from "vitest/config";

export default defineConfig({
  test: { environment: "node", globals: true, restoreMocks: true },
  resolve: {
    alias: {
      "@sentinel-proto-gen": new URL(
        "../../.generated/typescript",
        import.meta.url,
      ).pathname,
    },
  },
});
