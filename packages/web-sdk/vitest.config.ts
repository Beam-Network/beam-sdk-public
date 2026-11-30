import { defineConfig } from "vitest/config";

export default defineConfig({
  plugins: [
    {
      // The SFrame worker is inlined by the build (tsup.config.ts); tests never start it.
      name: "beam-sframe-worker-stub",
      resolveId: (id) => (id === "virtual:beam-sframe-worker" ? "\0virtual:beam-sframe-worker" : undefined),
      load: (id) => (id === "\0virtual:beam-sframe-worker" ? "export default '';" : undefined),
    },
  ],
  test: {
    globals: true,
    environment: "happy-dom",
    include: ["test/**/*.test.ts"],
    coverage: {
      provider: "v8",
      include: ["src/**/*.ts"],
      exclude: ["src/**/index.ts", "src/global.ts", "src/media/contracts/**"],
    },
  },
});
