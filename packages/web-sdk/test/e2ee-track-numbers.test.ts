import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { silentLogger } from "../src/core/logger/index.js";
import { E2eeController } from "../src/media/e2ee/controller.js";

// SFrame track numbers (docs/media-delivery.md 7.3, S64): camera 0, microphone 1, screen 2,
// screen_audio 3; custom and music take the next unused number from 4 upward.
describe("E2EE sender track numbers", () => {
  const transforms: { trackNumber: number; key: string }[] = [];

  beforeEach(() => {
    transforms.length = 0;
    vi.stubGlobal(
      "Worker",
      class {
        onmessage: unknown = null;
        onerror: unknown = null;
        postMessage(): void {}
        terminate(): void {}
      },
    );
    vi.stubGlobal(
      "RTCRtpScriptTransform",
      class {
        constructor(_worker: unknown, options: { trackNumber: number; key: string }) {
          transforms.push(options);
        }
      },
    );
  });

  afterEach(() => vi.unstubAllGlobals());

  it("numbers music like custom tracks", () => {
    const controller = new E2eeController({
      options: {
        keyProvider: {
          getKeys: async () => {
            throw new Error("unused");
          },
        } as never,
        workerUrl: "worker.js",
      },
      sessionId: "msn_test0000000000000000000000",
      tokens: (async () => "t") as never,
      logger: silentLogger,
      onErrors: () => {},
    });
    for (const source of ["microphone", "music", "custom", "music"])
      controller.attachSender({} as RTCRtpSender, source, "audio");
    expect(transforms.map((options) => options.trackNumber)).toEqual([1, 4, 5, 6]);
    expect(transforms.map((options) => options.key)).toEqual(["microphone", "music-4", "custom-5", "music-6"]);
  });
});
