import { fileURLToPath } from "node:url";
import { defineConfig } from "vitest/config";

// Live integration test against a deployed gateway. Skipped unless
// LDM_API_URL and LDM_ADMIN_KEY are set (see test/live/echo.live.test.ts).
export default defineConfig({
  resolve: {
    alias: { "@local-docker-to-mcp/worker-sdk": fileURLToPath(new URL("./src/index.ts", import.meta.url)) },
  },
  test: {
    include: ["test/live/**/*.test.ts"],
    testTimeout: 180_000,
    hookTimeout: 60_000,
  },
});
