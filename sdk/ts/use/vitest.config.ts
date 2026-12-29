import { defineConfig } from "vitest/config";

export default defineConfig({
  test: { root: import.meta.dirname, globalSetup: "setup.ts", include: ["*.test.ts"], testTimeout: 120_000, hookTimeout: 120_000, maxConcurrency: 4 },
});
