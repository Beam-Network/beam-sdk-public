import { defineConfig } from "tsup";
import type { Options } from "tsup";

type Plugin = NonNullable<Options["esbuildPlugins"]>[number];

const entry = {
  index: "src/index.ts",
  "media/index": "src/media/index.ts",
  "player/index": "src/player/index.ts",
  "web-agent/index": "src/web-agent/index.ts",
  "transfers/index": "src/transfers/index.ts",
};

const WORKER_ENTRY = "src/media/e2ee/worker.ts";
const WORKER_MODULE = "virtual:beam-sframe-worker";

/**
 * Inlines the SFrame worker: `import source from "virtual:beam-sframe-worker"`
 * becomes the worker bundle as a string, which the SDK starts from a blob URL.
 * The same bundle is also emitted as `dist/media/sframe-worker.js` for apps
 * whose Content Security Policy refuses `blob:` workers (`e2ee.workerUrl`).
 */
function inlineSframeWorker(): Plugin {
  return {
    name: "beam-sframe-worker",
    setup(pluginBuild) {
      pluginBuild.onResolve({ filter: /^virtual:beam-sframe-worker$/ }, () => ({
        path: WORKER_MODULE,
        namespace: "beam-sframe-worker",
      }));
      pluginBuild.onLoad({ filter: /.*/, namespace: "beam-sframe-worker" }, async () => {
        // The esbuild instance tsup runs, so the worker is built by the same version.
        const result = await pluginBuild.esbuild.build({
          entryPoints: [WORKER_ENTRY],
          bundle: true,
          format: "iife",
          target: "es2020",
          platform: "browser",
          minify: true,
          write: false,
        });
        const code = result.outputFiles[0]?.text ?? "";
        return { contents: `export default ${JSON.stringify(code)};`, loader: "js" };
      });
    },
  };
}

export default defineConfig([
  // Package builds: ESM + CJS with declarations, per subpath entry.
  {
    entry,
    format: ["esm", "cjs"],
    target: "es2022",
    platform: "browser",
    dts: true,
    sourcemap: true,
    clean: true,
    splitting: true,
    treeshake: true,
    // zod (used by the vendored media contracts) is bundled: the package keeps zero runtime dependencies.
    noExternal: ["zod"],
    esbuildPlugins: [inlineSframeWorker()],
    outExtension: ({ format }) => ({ js: format === "cjs" ? ".cjs" : ".js" }),
  },
  // The SFrame worker as a file, for `e2ee: { workerUrl }`.
  {
    entry: { "media/sframe-worker": WORKER_ENTRY },
    format: ["iife"],
    target: "es2020",
    platform: "browser",
    dts: false,
    sourcemap: false,
    minify: true,
    clean: false,
    outExtension: () => ({ js: ".js" }),
  },
  // Script-tag build. This is what the console's embed snippet loads, so the
  // global name and file path are part of the public contract: changing either
  // breaks every page that pasted the snippet.
  {
    entry: { beam: "src/global.ts" },
    format: ["iife"],
    globalName: "Beam",
    target: "es2020",
    platform: "browser",
    dts: false,
    sourcemap: true,
    minify: true,
    clean: false,
    noExternal: ["zod"],
    esbuildPlugins: [inlineSframeWorker()],
    outExtension: () => ({ js: ".min.js" }),
    footer: { js: "" },
  },
]);
