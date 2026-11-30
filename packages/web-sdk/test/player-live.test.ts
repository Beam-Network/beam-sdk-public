import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { mintToken } from "../src/media/contracts/token.js";
import type { JoinResponse } from "../src/media/contracts/wire.js";
import { createMediaContext } from "../src/media/context.js";
import { anchorAt, followThresholdS, liveWindowOf, positionOf } from "../src/player/live.js";
import type { PlayerLiveState } from "../src/player/live.js";
import { CATCH_UP_RATE, Player } from "../src/player/player.js";
import type { PlayerOptions } from "../src/player/player.js";

/** The slice of hls.js the player drives, with the live values a test sets. */
class FakeHls {
  static instances: FakeHls[] = [];
  static isSupported(): boolean {
    return true;
  }
  static readonly Events = {
    ERROR: "hlsError",
    LEVEL_UPDATED: "hlsLevelUpdated",
    LEVEL_SWITCHED: "hlsLevelSwitched",
    MANIFEST_PARSED: "hlsManifestParsed",
  };
  static readonly ErrorTypes = { MEDIA_ERROR: "mediaError", NETWORK_ERROR: "networkError" };

  readonly config: Record<string, unknown>;
  readonly #listeners = new Map<string, ((event: string, data: Record<string, unknown>) => void)[]>();
  readonly levels = [];
  currentLevel = -1;
  nextLevel = -1;
  readonly autoLevelEnabled = true;
  latency = 1.5;
  targetLatency: number | null = 1.5;
  liveSyncPosition: number | null = null;
  latestLevelDetails: {
    live: boolean;
    fragmentStart: number;
    edge: number;
    age: number;
    fragments: { sn: number; start: number }[];
  } | null = null;

  constructor(config: Record<string, unknown> = {}) {
    this.config = { liveMaxLatencyDuration: undefined, ...config };
    FakeHls.instances.push(this);
  }
  on(event: string, listener: (event: string, data: Record<string, unknown>) => void): void {
    this.#listeners.set(event, [...(this.#listeners.get(event) ?? []), listener]);
  }
  trigger(event: string, data: Record<string, unknown>): void {
    for (const listener of this.#listeners.get(event) ?? []) listener(event, data);
  }
  /**
   * A playlist update: the DVR window is [start, edge] in 1 s segments numbered from `firstSn`,
   * `age` seconds old; hls.js aims at edge − target latency.
   */
  playlist(start: number, edge: number, { targetDuration = 1, firstSn = 1, age = 0 } = {}): void {
    const fragments = Array.from({ length: Math.floor(edge - start) }, (_, index) => ({
      sn: firstSn + index,
      start: start + index,
    }));
    this.latestLevelDetails = { live: true, fragmentStart: start, edge, age, fragments };
    this.liveSyncPosition = edge - (this.targetLatency ?? 0);
    this.trigger(FakeHls.Events.LEVEL_UPDATED, { details: { targetduration: targetDuration } });
  }
  loadSource(): void {}
  attachMedia(media: HTMLMediaElement): void {
    (media as unknown as FakeVideo).reload();
  }
  startLoad(): void {}
  stopLoad(): void {}
  recoverMediaError(): void {}
  destroy(): void {}
}

function ranges(list: [number, number][]): TimeRanges {
  return {
    length: list.length,
    start: (index: number) => list[index]![0],
    end: (index: number) => list[index]![1],
  };
}

/** A media element whose clock, buffer and seeks the test controls; events fire synchronously. */
class FakeVideo extends EventTarget {
  autoplay = false;
  paused = true;
  ended = false;
  seeking = false;
  readyState = 4;
  playbackRate = 1;
  duration = Number.NaN;
  buffered = ranges([]);
  seekable = ranges([]);
  #time = 0;

  get currentTime(): number {
    return this.#time;
  }
  set currentTime(value: number) {
    this.#time = value;
    this.seeking = true;
    this.fire("seeking");
    this.seeking = false;
    this.fire("seeked");
  }
  play(): Promise<void> {
    if (this.paused) {
      this.paused = false;
      this.fire("play");
      this.fire("playing");
    }
    return Promise.resolve();
  }
  pause(): void {
    if (this.paused) return;
    this.paused = true;
    this.fire("pause");
  }
  /** Playback advances to `time` with `forward` seconds buffered ahead. */
  advance(time: number, forward = 1): void {
    this.#time = time;
    this.buffered = ranges([[Math.max(0, time - 5), time + forward]]);
    this.fire("timeupdate");
  }
  fire(type: string): void {
    this.dispatchEvent(new Event(type));
  }
  /**
   * A new MediaSource (hls.js attachMedia): the clock restarts and the element pauses; some
   * browsers report the pause, Chrome does not (`silentReload`).
   */
  static silentReload = false;
  reload(): void {
    this.#time = 0;
    this.readyState = 0;
    if (this.paused) return;
    this.paused = true;
    if (!FakeVideo.silentReload) this.fire("pause");
  }
}

const SESSION = "msn_test0000000000000000000000";
/** The `broadcast-live` join response of the media-wire vectors, with a fresh expiry. */
const JOIN = {
  schema_version: "media-join/v1",
  session_id: SESSION,
  project_id: "mprj_test0000000000000000000000",
  delivery_profile: "broadcast",
  role: "subscribe",
  identity: "user-42",
  topology_epoch: 2,
  expires_at_ms: Date.now() + 3_600_000,
  protection: { mode: "public", frame_scheme: null, key_provider: null, segment_encryption: null },
  rtc: null,
  hls: {
    edges: [
      {
        node_id: "edge-weur-1",
        role: "edge",
        region: "weur",
        url: `https://edge-1.example/v1/hls/${SESSION}/master.m3u8`,
        rank: 1,
      },
    ],
    manifest_keys: [
      { node_id: "package-1", session_id: SESSION, public_key: "MMsOZpF_QBdgLnDCnHGnbtxKTDypdnpXyHLrOulBiTM" },
    ],
    content_key_url: null,
  },
  beacon: { url: "https://directory.example/v1/media/beacons", interval_ms: 10_000 },
} as unknown as JoinResponse;

let signingKey: CryptoKey | undefined;
let nonce = 0;

/** A viewer token for SESSION (the player only reads its claims). */
async function viewerToken(): Promise<string> {
  signingKey ??= ((await crypto.subtle.generateKey({ name: "Ed25519" }, false, ["sign", "verify"])) as CryptoKeyPair)
    .privateKey;
  const now = Math.floor(Date.now() / 1000);
  nonce += 1;
  return mintToken(
    {
      aud: "beam-media",
      kid: "test-k1",
      project: "mprj_test0000000000000000000000",
      session: SESSION,
      role: "subscribe",
      identity: "user-42",
      iat: now,
      exp: now + 3_600,
      nonce: `n0nce-live-player-${String(nonce).padStart(6, "0")}`,
    },
    signingKey,
  );
}

let clock = 0;

async function startPlayer(
  options: Partial<PlayerOptions> = {},
  join: JoinResponse = JOIN,
  token?: string,
): Promise<{
  player: Player;
  hls: FakeHls;
  video: FakeVideo;
  events: PlayerLiveState[];
  fetch: ReturnType<typeof vi.fn>;
}> {
  const video = new FakeVideo();
  const fetch = vi.fn(async (input: RequestInfo | URL) => {
    const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
    if (url.endsWith("/v1/media/join")) {
      const join = { ...JOIN, expires_at_ms: Date.now() + 3_600_000 };
      return new Response(JSON.stringify(join), { status: 200, headers: { "Content-Type": "application/json" } });
    }
    return new Response(null, { status: 204 });
  });
  const playerOptions: PlayerOptions = {
    directoryUrl: "https://directory.example",
    fetch: fetch as unknown as typeof globalThis.fetch,
    video: video as unknown as HTMLVideoElement,
    hls: FakeHls,
    ...options,
  };
  const context = createMediaContext(token ?? viewerToken, playerOptions, "player");
  const player = await Player.fromJoin(context, join, playerOptions);
  const events: PlayerLiveState[] = [];
  player.on("live.changed", (state) => events.push(state));
  const hls = FakeHls.instances.at(-1)!;
  return { player, hls, video, events, fetch };
}

/** A live player at the live edge: window [0, 60] (segments 101…160), playing 1.5 s behind. */
async function livePlayer(options: Partial<PlayerOptions> = {}, token?: string) {
  const started = await startPlayer(options, JOIN, token);
  const { hls, video } = started;
  hls.playlist(0, 60, { firstSn: 101 });
  video.currentTime = 58.5;
  video.advance(58.5);
  clock += 1_000;
  return started;
}

beforeEach(() => {
  FakeHls.instances = [];
  clock = 10_000;
  vi.spyOn(performance, "now").mockImplementation(() => clock);
});

afterEach(() => {
  vi.restoreAllMocks();
  FakeVideo.silentReload = false;
  delete (navigator as { userActivation?: unknown }).userActivation;
  delete (document as { visibilityState?: unknown }).visibilityState;
});

/** `navigator.userActivation.isActive`: whether the browser sees a user gesture now. */
function gesture(isActive: boolean): void {
  Object.defineProperty(navigator, "userActivation", { value: { isActive }, configurable: true });
}

function pageHidden(): void {
  Object.defineProperty(document, "visibilityState", { value: "hidden", configurable: true });
}

describe("followThresholdS", () => {
  it("is max(3 s, 2 × target latency)", () => {
    expect(followThresholdS(1)).toBe(3);
    expect(followThresholdS(2.5)).toBe(5);
    expect(followThresholdS(null)).toBe(3);
    expect(followThresholdS(Number.NaN)).toBe(3);
  });

  it("stays within hls.js's latency limit", () => {
    expect(followThresholdS(2.5, 4)).toBe(4);
    expect(followThresholdS(1, 3.5)).toBe(3);
    expect(followThresholdS(1.5, Number.POSITIVE_INFINITY)).toBe(3);
  });
});

describe("media anchors", () => {
  it("find the same frame in another instance's timeline by segment number", () => {
    const old = { fragments: [100, 101, 102].map((sn, index) => ({ sn, start: 40 + index })) };
    const fresh = { fragments: [101, 102, 103].map((sn, index) => ({ sn, start: index })) };
    const anchor = anchorAt(old, 41.4);
    expect(anchor?.sn).toBe(101);
    expect(anchor?.offsetS).toBeCloseTo(0.4);
    expect(positionOf(fresh, anchor!)).toBeCloseTo(0.4);
    expect(positionOf(fresh, { sn: 99, offsetS: 0 })).toBeNull();
    expect(anchorAt(old, 10)).toBeNull();
  });
});

describe("liveWindowOf", () => {
  it("takes the playlist range first, the seekable range otherwise", () => {
    expect(liveWindowOf({ fragmentStart: 10, edge: 70 }, ranges([[0, 80]]))).toEqual({ startS: 10, endS: 70 });
    expect(
      liveWindowOf(
        null,
        ranges([
          [0, 5],
          [20, 80],
        ]),
      ),
    ).toEqual({ startS: 20, endS: 80 });
    expect(liveWindowOf(null, ranges([]))).toBeNull();
  });
});

describe("Player live state", () => {
  it("follows live at start and reports the window once known", async () => {
    const { player, hls, video, events } = await startPlayer();
    expect(player.live).toEqual({ following: true, behindS: 0, window: null });
    video.currentTime = 58.5;
    expect(events).toHaveLength(0);
    hls.playlist(0, 60);
    expect(player.live).toEqual({ following: true, behindS: 1.5, window: { startS: 0, endS: 60 } });
    expect(events).toHaveLength(1);
    expect(events[0]).toEqual({ following: true, behindS: 1.5, window: { startS: 0, endS: 60 } });
    player.destroy();
  });

  it("stops following on a viewer's pause and lifts hls.js's jump to live", async () => {
    const { player, hls, video, events } = await livePlayer();
    await player.play();
    expect(hls.config["liveMaxLatencyDuration"]).toBeTypeOf("number");
    expect(hls.config["liveMaxLatencyDuration"]).not.toBe(Number.POSITIVE_INFINITY);
    video.pause();
    expect(player.live?.following).toBe(false);
    expect(events.at(-1)?.following).toBe(false);
    expect(hls.config["liveMaxLatencyDuration"]).toBe(Number.POSITIVE_INFINITY);
    // Playlist updates keep the limit lifted while not following.
    hls.playlist(0, 61);
    expect(hls.config["liveMaxLatencyDuration"]).toBe(Number.POSITIVE_INFINITY);
    // Resuming plays at the paused frame, still not following.
    await player.play();
    expect(player.live?.following).toBe(false);
    player.destroy();
  });

  it("stops following on a seek back beyond the threshold, follows again on a seek near the edge", async () => {
    const { player, hls, video } = await livePlayer();
    await player.play();
    // Threshold: max(3 s, 2 × 1.5 s) = 3 s. Landing 4 s behind stops following.
    video.currentTime = 56;
    expect(player.live?.following).toBe(false);
    video.advance(56.25);
    video.currentTime = 30;
    expect(player.live).toMatchObject({ following: false, behindS: 30 });
    // A seek landing within 3 s of the edge follows again; a small seek back within it keeps following.
    video.currentTime = 57.5;
    expect(player.live?.following).toBe(true);
    expect(hls.config["liveMaxLatencyDuration"]).not.toBe(Number.POSITIVE_INFINITY);
    video.advance(57.75);
    video.currentTime = 57;
    expect(player.live).toMatchObject({ following: true, behindS: 3 });
    player.destroy();
  });

  it("keeps following on forward seeks (hls.js gap skips) even beyond the threshold", async () => {
    const { player, video } = await livePlayer();
    await player.play();
    // A stall left the player 6 s behind while following; hls.js skips a small gap forward.
    video.advance(54);
    video.currentTime = 54.1;
    expect(player.live).toMatchObject({ following: true, behindS: 5.9 });
    player.destroy();
  });

  it("goLive seeks to the live sync position, follows again and resumes playback", async () => {
    const { player, hls, video, events } = await livePlayer();
    await player.play();
    video.currentTime = 20;
    video.pause();
    expect(player.live?.following).toBe(false);
    await player.goLive();
    expect(video.currentTime).toBe(hls.liveSyncPosition);
    expect(video.paused).toBe(false);
    expect(player.live).toMatchObject({ following: true, behindS: 1.5 });
    expect(events.at(-1)?.following).toBe(true);
    expect(hls.config["liveMaxLatencyDuration"]).not.toBe(Number.POSITIVE_INFINITY);
    player.destroy();
  });

  it("seekTo clamps into the DVR window", async () => {
    const { player, video } = await livePlayer();
    player.seekTo(-50);
    expect(video.currentTime).toBe(0);
    expect(player.live?.following).toBe(false);
    // The top is the live sync position, not the edge itself.
    player.seekTo(500);
    expect(video.currentTime).toBe(58.5);
    expect(player.live?.following).toBe(true);
    player.destroy();
  });

  it("seekTo is a no-op before the window is known", async () => {
    const { player, video } = await startPlayer();
    player.seekTo(10);
    expect(video.currentTime).toBe(0);
    player.destroy();
  });

  it("keeps hls.js's jump to live lifted across playlist updates after a seek back", async () => {
    const { hls, video, player } = await livePlayer();
    video.currentTime = 20;
    expect(player.live?.following).toBe(false);
    expect(hls.config["liveMaxLatencyDuration"]).toBe(Number.POSITIVE_INFINITY);
    hls.playlist(1, 61, { firstSn: 102 });
    expect(hls.config["liveMaxLatencyDuration"]).toBe(Number.POSITIVE_INFINITY);
    player.destroy();
  });

  it("is not following while paused, even after a seek near the edge; the next play follows", async () => {
    const { player } = await livePlayer();
    player.pause();
    expect(player.live?.following).toBe(false);
    player.seekTo(58);
    expect(player.live?.following).toBe(false);
    await player.play();
    expect(player.live?.following).toBe(true);
    player.destroy();
  });

  it("a pause on a hidden page is not the viewer's: the next play follows live again", async () => {
    const { player, video, hls } = await livePlayer();
    pageHidden();
    video.pause();
    expect(player.live?.following).toBe(false);
    // Back in the foreground 20 s later.
    delete (document as { visibilityState?: unknown }).visibilityState;
    hls.playlist(20, 80, { firstSn: 121 });
    await video.play();
    expect(player.live).toMatchObject({ following: true, behindS: 1.5 });
    player.destroy();
  });

  it("a pause without a user gesture is the browser's; Player.pause() and native controls are the viewer's", async () => {
    const { player, video } = await livePlayer();
    gesture(false);
    video.pause(); // muted autoplay paused offscreen
    await video.play();
    expect(player.live?.following).toBe(true);
    player.pause(); // the application's pause button
    await video.play();
    expect(player.live?.following).toBe(false);
    await player.goLive();
    gesture(true);
    video.pause(); // native controls
    await video.play();
    expect(player.live?.following).toBe(false);
    player.destroy();
  });

  it("reports no QoE latency while watching behind live", async () => {
    const token = await viewerToken();
    const following = await livePlayer({}, token);
    following.player.destroy();
    const behind = await livePlayer({}, token);
    behind.player.pause();
    behind.player.destroy();
    const latencyOf = async (fetch: ReturnType<typeof vi.fn>): Promise<unknown> => {
      await vi.waitFor(() => expect(fetch.mock.calls.some(([url]) => String(url).endsWith("/beacons"))).toBe(true));
      const call = fetch.mock.calls.find(([url]) => String(url).endsWith("/beacons"))!;
      return (JSON.parse(String((call[1] as RequestInit).body)) as { latency_ms: unknown }).latency_ms;
    };
    expect(await latencyOf(following.fetch)).toBe(1500);
    expect(await latencyOf(behind.fetch)).toBeNull();
  });

  it("reports behindS changes at most once a second, from 0.5 s", async () => {
    const { player, hls, video, events } = await livePlayer();
    await player.play();
    video.pause();
    const count = events.length;
    // Paused: the edge moves on with every playlist update.
    hls.playlist(0, 60.3);
    expect(events).toHaveLength(count);
    hls.playlist(0, 61);
    expect(events).toHaveLength(count); // moved 1 s, but the pause was reported less than a second ago
    clock += 1_000;
    hls.playlist(0, 61.2);
    expect(events).toHaveLength(count + 1);
    expect(events.at(-1)).toMatchObject({ following: false, behindS: 2.7 });
    clock += 1_000;
    hls.playlist(0, 61.4);
    expect(events).toHaveLength(count + 1); // 0.2 s: below the step
    player.destroy();
  });

  it("catches up after a stall only while following", async () => {
    const { player, video } = await livePlayer();
    await player.play();
    const hls = FakeHls.instances.at(-1)!;
    // Following: 3 s behind with a buffer → catch up.
    hls.latency = 3.2;
    video.advance(58.6);
    expect(video.playbackRate).toBe(CATCH_UP_RATE);
    // A pause stops following and the catch-up rate goes back to 1.
    video.pause();
    expect(video.playbackRate).toBe(1);
    await player.play();
    clock += 1_000;
    hls.latency = 4;
    video.advance(58.8);
    expect(video.playbackRate).toBe(1);
    // goLive follows again: the next stall is caught up.
    await player.goLive();
    clock += 1_000;
    hls.latency = 3.2;
    video.advance(58.7);
    expect(video.playbackRate).toBe(CATCH_UP_RATE);
    player.destroy();
  });

  it('never touches the playback rate with liveCatchUp "off"', async () => {
    const { player, hls, video } = await livePlayer({ liveCatchUp: "off" });
    await player.play();
    const rates: number[] = [];
    hls.latency = 4;
    for (const time of [58.6, 58.7, 58.8, 58.9]) {
      clock += 300;
      video.advance(time, 2);
      rates.push(video.playbackRate);
    }
    expect(rates).toEqual([1, 1, 1, 1]);
    // The follow state still works.
    video.pause();
    expect(player.live?.following).toBe(false);
    await player.goLive();
    expect(player.live?.following).toBe(true);
    expect(video.playbackRate).toBe(1);
    player.destroy();
  });

  it("is null for recordings, where goLive is a no-op", async () => {
    const vod = { ...JOIN, delivery_profile: "vod" } as unknown as JoinResponse;
    const { player, video } = await startPlayer({}, vod);
    video.duration = 120;
    expect(player.live).toBeNull();
    await player.goLive();
    expect(video.currentTime).toBe(0);
    player.seekTo(300);
    expect(video.currentTime).toBe(120);
    player.destroy();
  });

  describe("after a fatal network error (re-join, new hls.js instance)", () => {
    beforeEach(() => {
      vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "setInterval", "clearInterval"] });
    });
    afterEach(() => {
      vi.useRealTimers();
    });

    async function failOver(hls: FakeHls): Promise<FakeHls> {
      hls.trigger(FakeHls.Events.ERROR, { fatal: true, type: FakeHls.ErrorTypes.NETWORK_ERROR, details: "x" });
      // Re-joins are paced 2 s apart; the join that created the player counts.
      await vi.advanceTimersByTimeAsync(2_500);
      // The token is minted with WebCrypto, outside the fake clock.
      await vi.waitFor(() => expect(FakeHls.instances.at(-1)).not.toBe(hls));
      return FakeHls.instances.at(-1)!;
    }

    it("keeps following: the media reload's pause is not the viewer's", async () => {
      const { player, hls, video } = await livePlayer();
      const next = await failOver(hls);
      expect(video.paused).toBe(false);
      expect(player.live?.following).toBe(true);
      // The new instance starts at the live sync position.
      next.playlist(0, 62);
      video.currentTime = 60.5;
      video.readyState = 4;
      expect(player.live).toMatchObject({ following: true, behindS: 1.5 });
      player.destroy();
    });

    it("keeps following through Chrome's silent media reload; a later pause is the viewer's", async () => {
      FakeVideo.silentReload = true;
      const { player, hls, video } = await livePlayer();
      const next = await failOver(hls);
      expect(video.paused).toBe(false);
      next.playlist(0, 62);
      video.currentTime = 60.5;
      expect(player.live?.following).toBe(true);
      video.pause();
      await video.play();
      expect(player.live?.following).toBe(false);
      player.destroy();
    });

    it("brings a paused viewer back to the paused frame", async () => {
      const { player, hls, video } = await livePlayer();
      video.currentTime = 30.4; // segment 131, 0.4 s in
      video.pause();
      const next = await failOver(hls);
      // The new instance's timeline: segment 131 starts at 28; time passed while paused.
      next.playlist(0, 62, { firstSn: 103, age: 0.3 });
      video.currentTime = 60.5;
      clock += 5_000;
      video.readyState = 4;
      video.fire("canplay");
      expect(video.currentTime).toBeCloseTo(28.4);
      expect(video.paused).toBe(true);
      expect(player.live?.following).toBe(false);
      player.destroy();
    });

    it("a seek under a user gesture cancels the restore", async () => {
      const { player, hls, video } = await livePlayer();
      video.currentTime = 30;
      const next = await failOver(hls);
      next.playlist(0, 62);
      gesture(true);
      video.currentTime = 40; // native controls
      video.readyState = 4;
      video.fire("canplay");
      expect(video.currentTime).toBe(40);
      expect(player.live?.following).toBe(false);
      player.destroy();
    });

    it("brings a viewer watching behind live back to their delay", async () => {
      const { player, hls, video } = await livePlayer();
      video.currentTime = 30;
      expect(player.live?.following).toBe(false);
      const next = await failOver(hls);
      // hls.js's own start seek to the live sync position is not the viewer's. The new playlist no
      // longer lists the viewer's segment: the delay is measured from the estimated live edge.
      next.playlist(0, 62, { firstSn: 200, age: 0.5 });
      video.currentTime = 60.5;
      expect(player.live?.following).toBe(false);
      expect(next.config["liveMaxLatencyDuration"]).toBe(Number.POSITIVE_INFINITY);
      // Once the new instance can play, the player seeks back 30 s behind the estimated live edge
      // (edge 62 + age 0.5).
      video.readyState = 4;
      video.fire("canplay");
      expect(video.currentTime).toBe(32.5);
      expect(player.live).toMatchObject({ following: false, behindS: 29.5 });
      player.destroy();
    });
  });
});
