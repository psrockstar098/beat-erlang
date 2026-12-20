import { defineConfig } from "vitest/config";

// One file, sequential: every suite shares one spawned beat-zig
// server, and namespace-less clear() is only meaningful when
// tests do not run concurrently against it.
export default defineConfig({
  test: {
    include: ["test/**/*.test.mjs"],
    testTimeout: 15_000,
    hookTimeout: 15_000,
    fileParallelism: false,
  },
});
