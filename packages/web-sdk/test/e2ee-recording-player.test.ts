import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { silentLogger } from "../src/core/logger/index.js";
import { b64url, decodeB64url, fromHex } from "../src/media/contracts/encoding.js";
import { sealRecordingKey } from "../src/media/contracts/record.js";
import { mintToken } from "../src/media/contracts/token.js";
import type { JoinResponse } from "../src/media/contracts/wire.js";
import { connect } from "../src/media/connect.js";
import { createMediaContext } from "../src/media/context.js";
import { Player } from "../src/player/player.js";
import type { PlayerState } from "../src/player/player.js";
import { E2eeRecordingPlayer } from "../src/player/record/player.js";
import {
  edges,
  fakeCdn,
  fixedTokens,
  GenerationFixture,
  LIVE_SESSION,
  newSender,
  nodeKey,
  opusPacket,
  protectFrames,
  RECORDING_ID,
  RECORDING_KEY,
  T0,
  vp8Delta,
  vp8Key,
} from "./record-world.js";

const BASE_KEY = fromHex("000102030405060708090a0b0c0d0e0f");
const STARTED_MS = Number(T0 / 1000n);

interface Decoded {
  type: string;
  timestamp: number;
  data: Uint8Array;
}

/** WebCodecs, WebAudio and a 2D canvas, faked: what reaches each decoder is recorded. */
class Fakes {
  readonly video: Decoded[][] = [];
  readonly audio: Decoded[][] = [];
  readonly drawn: string[] = [];
  readonly scheduled: number[] = [];

  install(): void {
    const { video, audio, scheduled } = this;
    class Chunk {
      readonly type: string;
      readonly timestamp: number;
      readonly data: Uint8Array;
      constructor(init: { type: string; timestamp: number; data: Uint8Array }) {
        this.type = init.type;
        this.timestamp = init.timestamp;
        this.data = Uint8Array.from(init.data);
      }
    }
    const decoder = (log: Decoded[][], output: (chunk: Chunk) => unknown) =>
      class {
        state = "unconfigured";
        decodeQueueSize = 0;
        readonly #log: Decoded[] = [];
        readonly #output: (value: unknown) => void;
        constructor(init: { output: (value: unknown) => void }) {
          this.#output = init.output;
          log.push(this.#log);
        }
        configure(): void {
          this.state = "configured";
        }
        decode(chunk: Chunk): void {
          this.#log.push({ type: chunk.type, timestamp: chunk.timestamp, data: chunk.data });
          // As WebCodecs: a chunk counts in decodeQueueSize until its output.
          this.decodeQueueSize += 1;
          queueMicrotask(() => {
            this.decodeQueueSize -= 1;
            if (this.state !== "closed") this.#output(output(chunk));
          });
        }
        async flush(): Promise<void> {}
        close(): void {
          this.state = "closed";
        }
      };
    vi.stubGlobal("EncodedVideoChunk", Chunk);
    vi.stubGlobal("EncodedAudioChunk", Chunk);
    vi.stubGlobal(
      "VideoDecoder",
      decoder(video, (chunk) => ({ timestamp: chunk.timestamp, displayWidth: 640, displayHeight: 360, close() {} })),
    );
    vi.stubGlobal(
      "AudioDecoder",
      decoder(audio, (chunk) => ({
        timestamp: chunk.timestamp,
        numberOfChannels: 2,
        numberOfFrames: 960,
        sampleRate: 48_000,
        copyTo() {},
        close() {},
      })),
    );
    const node = () => ({ connect() {}, disconnect() {}, gain: { value: 1 } });
    vi.stubGlobal(
      "AudioContext",
      class {
        state = "running";
        currentTime = 0;
        destination = node();
        createGain = node;
        createBuffer = (_channels: number, length: number, rate: number) => ({
          duration: length / rate,
          copyToChannel() {},
        });
        createBufferSource = () => ({
          ...node(),
          buffer: null,
          onended: null,
          start: (at: number) => scheduled.push(at),
          stop() {},
        });
        async resume(): Promise<void> {}
        async suspend(): Promise<void> {}
        async close(): Promise<void> {}
      },
    );
    vi.stubGlobal("requestAnimationFrame", (callback: () => void) => setTimeout(callback, 16) as unknown as number);
    vi.stubGlobal("cancelAnimationFrame", (handle: number) => clearTimeout(handle));
  }

  canvas(): HTMLCanvasElement {
    const { drawn } = this;
    const context = {
      fillStyle: "",
      font: "",
      textAlign: "",
      textBaseline: "",
      fillRect() {},
      fillText: (text: string) => drawn.push(`text:${text}`),
      measureText: (text: string) => ({ width: text.length * 8 }),
      drawImage: (frame: { timestamp: number }) => drawn.push(`frame:${frame.timestamp}`),
    };
    return { width: 0, height: 0, getContext: () => context } as unknown as HTMLCanvasElement;
  }
}

async function until(condition: () => boolean, timeoutMs = 3_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!condition()) {
    if (Date.now() > deadline) throw new Error("timed out");
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

/** One second of a call: a camera (30 fps, a key frame every 10) and a microphone (20 ms). */
async function recording(): Promise<{ join: JoinResponse; fetch: typeof fetch }> {
  const fixture = new GenerationFixture(1, "record-1", await nodeKey(1));
  const video = await protectFrames(
    newSender("vp8", 1),
    1,
    BASE_KEY,
    Array.from({ length: 30 }, (_, index) => ({
      atUs: T0 + BigInt(index) * 33_333n,
      rtp: index * 3_000,
      plain: index % 10 === 0 ? vp8Key(index) : vp8Delta(index),
      key: index % 10 === 0,
    })),
  );
  const audio = await protectFrames(
    newSender("opus", 1, 0x0a0b0d),
    1,
    BASE_KEY,
    Array.from({ length: 50 }, (_, index) => ({
      atUs: T0 + BigInt(index) * 20_000n,
      rtp: index * 960,
      plain: opusPacket(),
    })),
  );
  fixture.addChunk("t_cam", video.slice(0, 15));
  fixture.addChunk("t_cam", video.slice(15));
  fixture.addChunk("t_mic", audio);
  fixture.addTimeline([
    {
      type: "state",
      at_ms: STARTED_MS,
      participants: [{ participant_id: "p_a", identity: "user-a", kind: "human", role: "publish" }],
      tracks: [
        { track_id: "t_cam", participant_id: "p_a", kind: "video", source: "camera", codec: "vp8", muted: false },
        { track_id: "t_mic", participant_id: "p_a", kind: "audio", source: "microphone", codec: "opus", muted: false },
      ],
    },
  ]);
  await fixture.finish({ startedAtMs: STARTED_MS, durationMs: 1_000 });
  const sealed = await sealRecordingKey(decodeB64url(RECORDING_KEY.publicKey) as Uint8Array, LIVE_SESSION, 1, BASE_KEY);
  const join: JoinResponse = {
    schema_version: "media-join/v1",
    session_id: RECORDING_ID,
    project_id: "mprj_test0000000000000000000000",
    delivery_profile: "vod",
    role: "subscribe",
    identity: "viewer",
    topology_epoch: 1,
    expires_at_ms: STARTED_MS + 3_600_000,
    protection: { mode: "e2ee", frame_scheme: "beam-sframe-v1", key_provider: "customer", segment_encryption: null },
    rtc: null,
    hls: null,
    beacon: { url: "https://api.example/v1/media/beacons", interval_ms: 10_000 },
    record: {
      edges: edges("edge-a.example"),
      manifest_keys: [fixture.manifestKey()],
      generations: 1,
      recording_key_id: RECORDING_KEY.keyId,
      sealed_keys: [
        // A faulty publisher's entry first: it opens nothing.
        { epoch: 1, enc: b64url(new Uint8Array(32).fill(9)), ciphertext: b64url(new Uint8Array(32).fill(9)) },
        { epoch: 1, enc: b64url(sealed.enc), ciphertext: b64url(sealed.ciphertext) },
      ],
    },
  };
  return { join, fetch: fakeCdn([fixture]).fetch };
}

describe("E2eeRecordingPlayer", () => {
  const fakes = new Fakes();
  beforeEach(() => {
    fakes.video.length = 0;
    fakes.audio.length = 0;
    fakes.drawn.length = 0;
    fakes.scheduled.length = 0;
    fakes.install();
  });
  afterEach(() => vi.unstubAllGlobals());

  async function open(options: { autoplay?: boolean } = {}): Promise<E2eeRecordingPlayer> {
    const { join, fetch } = await recording();
    const context = { fetch, tokens: fixedTokens(), logger: silentLogger } as never;
    return E2eeRecordingPlayer.fromJoin(context, join, {
      directoryUrl: "https://directory.example",
      canvas: fakes.canvas(),
      privateKey: RECORDING_KEY.privateKey,
      nameOf: (identity) => (identity === "user-a" ? "Ada Lovelace" : null),
      autoplay: options.autoplay ?? false,
    });
  }

  it("decrypts each track and hands its frames to the decoders, in order, from the start", async () => {
    const player = await open();
    expect(player.state).toBe("paused");
    expect(player.duration).toBe(1);
    expect(player.recordingId).toBe(RECORDING_ID);
    // Paused at 0: video holds the frame on screen and 6 more, audio reads the whole 1.5 s it may.
    await until(() => (fakes.video[0]?.length ?? 0) >= 6 && (fakes.audio[0]?.length ?? 0) >= 50);
    const video = fakes.video[0] ?? [];
    expect(video.length).toBeLessThanOrEqual(7);
    expect(video[0]).toEqual({ type: "key", timestamp: 0, data: vp8Key(0) });
    expect(video[1]).toEqual({ type: "delta", timestamp: 33_333, data: vp8Delta(1) });
    expect(fakes.audio[0]?.map((chunk) => chunk.timestamp)).toEqual(
      Array.from({ length: 50 }, (_, index) => index * 20_000),
    );
    expect(player.decryptFailures).toEqual({});
    expect(player.tracks.map((track) => [track.trackId, track.identity, track.kind])).toEqual([
      ["t_cam", "user-a", "video"],
      ["t_mic", "user-a", "audio"],
    ]);
    // The camera's picture is drawn in its tile, with the participant's name tag.
    await until(
      () => fakes.drawn.some((entry) => entry.startsWith("frame:")) && fakes.drawn.includes("text:Ada Lovelace"),
    );
    player.destroy();
    expect(player.state).toBe("closed");
  });

  it("seeks video to the key frame before the moment, audio to the moment", async () => {
    const player = await open();
    await until(() => (fakes.video[0]?.length ?? 0) > 0);
    await player.seekTo(0.5);
    await until(() => (fakes.video[1]?.length ?? 0) > 0 && (fakes.audio[1]?.length ?? 0) > 0);
    // 0.5 s is frame 15; its key frame is frame 10.
    expect(fakes.video[1]?.[0]).toEqual({ type: "key", timestamp: 333_330, data: vp8Key(10) });
    expect(fakes.audio[1]?.[0]?.timestamp).toBe(500_000);
    expect(player.currentTime).toBe(0.5);
    player.destroy();
  });

  it("plays, pauses and ends", async () => {
    const states: PlayerState[] = [];
    const player = await open();
    player.on("state.changed", ({ state }) => states.push(state));
    await player.play();
    await until(() => player.state === "playing");
    player.pause();
    expect(player.state).toBe("paused");
    await player.play();
    await until(() => player.state === "ended", 4_000);
    expect(states).toContain("playing");
    expect(states.at(-1)).toBe("ended");
    expect(player.currentTime).toBe(1);
    expect(fakes.scheduled.length).toBeGreaterThan(0);
    player.destroy();
  });

  it("exports a track as WebM, frames decrypted as recorded", async () => {
    const player = await open();
    const blob = await player.exportTrack("t_mic");
    expect(blob.type).toBe("audio/webm");
    const bytes = new Uint8Array(await blob.arrayBuffer());
    expect([...bytes.subarray(0, 4)]).toEqual([0x1a, 0x45, 0xdf, 0xa3]);
    // The Opus packets are in the file as they were before encryption.
    const packet = opusPacket();
    const hits = bytes.reduce(
      (count, _, index) => (packet.every((byte, offset) => bytes[index + offset] === byte) ? count + 1 : count),
      0,
    );
    expect(hits).toBe(50);
    await expect(player.exportTrack("t_none")).rejects.toMatchObject({ mediaCode: "invalid_request" });
    player.destroy();
  });

  it("refuses a join that is not an end-to-end encrypted recording, and a key that is not its own", async () => {
    const { join, fetch } = await recording();
    const context = { fetch, tokens: fixedTokens(), logger: silentLogger } as never;
    const options = {
      directoryUrl: "https://directory.example",
      canvas: fakes.canvas(),
      privateKey: RECORDING_KEY.privateKey,
    };
    await expect(E2eeRecordingPlayer.fromJoin(context, { ...join, record: undefined }, options)).rejects.toMatchObject({
      mediaCode: "invalid_request",
    });
    await expect(
      E2eeRecordingPlayer.fromJoin(context, join, { ...options, privateKey: new Uint8Array(32).fill(1) }),
    ).rejects.toMatchObject({ mediaCode: "invalid_request" });
  });

  it("is what connect() returns for an end-to-end encrypted recording; Player refuses one", async () => {
    const { join, fetch: cdn } = await recording();
    const fetchImpl = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      if (url === "https://directory.example/v1/media/join") {
        const body = JSON.parse(String(init?.body)) as { transport: string };
        expect(body.transport).toBe("auto");
        return new Response(JSON.stringify(join), { status: 200, headers: { "Content-Type": "application/json" } });
      }
      return cdn(input, init);
    }) as typeof fetch;
    const signing = ((await crypto.subtle.generateKey({ name: "Ed25519" }, false, ["sign", "verify"])) as CryptoKeyPair)
      .privateKey;
    const now = Math.floor(Date.now() / 1000);
    const token = await mintToken(
      {
        aud: "beam-media",
        kid: "test-k1",
        project: "mprj_test0000000000000000000000",
        session: RECORDING_ID,
        role: "subscribe",
        identity: "viewer",
        iat: now,
        exp: now + 3_600,
        nonce: "n0nce-e2ee-recording-000001",
      },
      signing,
    );
    const common = { directoryUrl: "https://directory.example", fetch: fetchImpl, autoplay: false };
    await expect(connect(token, common)).rejects.toMatchObject({ mediaCode: "invalid_request" });
    const session = await connect(token, { ...common, canvas: fakes.canvas(), privateKey: RECORDING_KEY.privateKey });
    expect(session).toBeInstanceOf(E2eeRecordingPlayer);
    (session as E2eeRecordingPlayer).destroy();
    const options = { ...common, video: {} as HTMLVideoElement };
    await expect(Player.fromJoin(createMediaContext(token, options, "player"), join, options)).rejects.toMatchObject({
      mediaCode: "invalid_request",
    });
  });
});
