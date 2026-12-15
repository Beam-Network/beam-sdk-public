import { afterEach, describe, expect, it } from "vitest";

import { b64url, hex, utf8 } from "../src/media/contracts/encoding.js";
import { SEGMENT_MANIFEST_SCHEMA, signEnvelope } from "../src/media/contracts/signed.js";
import { mintToken } from "../src/media/contracts/token.js";
import type { JoinResponse } from "../src/media/contracts/wire.js";
import { createMediaContext } from "../src/media/context.js";
import { BeamMediaError } from "../src/media/errors.js";
import { audioRenditions, ClipTimeline, loadClip, parseClipPlaylist } from "../src/player/clips.js";
import type { PlayerClip } from "../src/player/clips.js";
import type { HlsLoader, HlsLoaderContext } from "../src/player/hls.js";
import { Player } from "../src/player/player.js";

const APP = "https://app.example/clips";
const RECORDING = "mrec_test0000000000000000000000";
const LIVE_SESSION = "msn_test0000000000000000000000";

/** A clip track the way an app's packager (ffmpeg's hls muxer) writes it. */
function clipPlaylist(name: string, durations: number[], extra = ""): string {
  return [
    "#EXTM3U",
    "#EXT-X-VERSION:7",
    "#EXT-X-TARGETDURATION:4",
    "#EXT-X-MEDIA-SEQUENCE:0",
    "#EXT-X-PLAYLIST-TYPE:VOD",
    "#EXT-X-INDEPENDENT-SEGMENTS",
    `#EXT-X-MAP:URI="${name}_init.mp4"`,
    ...durations.flatMap((duration, index) => [`#EXTINF:${duration},`, `${name}_${index}.m4s`]),
    extra,
    "#EXT-X-ENDLIST",
    "",
  ].join("\n");
}

/** A recording's media playlist as the vod packager writes it (one generation). */
function beamPlaylist(init: string, segments = 2): string {
  return [
    "#EXTM3U",
    "#EXT-X-VERSION:7",
    "#EXT-X-INDEPENDENT-SEGMENTS",
    "#EXT-X-TARGETDURATION:2",
    "#EXT-X-MEDIA-SEQUENCE:0",
    "#EXT-X-PLAYLIST-TYPE:VOD",
    `#EXT-X-MAP:URI="g1/${init}"`,
    ...Array.from({ length: segments }, (_, index) => ["#EXTINF:2.00000,", `g1/seg_${index}.m4s`]).flat(),
    "#EXT-X-ENDLIST",
    "",
  ].join("\n");
}

const MASTER = [
  "#EXTM3U",
  "#EXT-X-VERSION:9",
  "#EXT-X-INDEPENDENT-SEGMENTS",
  '#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID="audio",NAME="a128",DEFAULT=YES,AUTOSELECT=YES,CHANNELS="2",URI="a128/playlist.m3u8?pc=bpc1.AAAA.BBBB"',
  '#EXT-X-STREAM-INF:BANDWIDTH=3080000,AVERAGE-BANDWIDTH=2800000,CODECS="avc1.64002a,opus",RESOLUTION=1280x720,FRAME-RATE=30.000,AUDIO="audio"',
  "720p/playlist.m3u8?pc=bpc1.AAAA.BBBB",
  "",
].join("\n");

function track(name: string, durations: number[]): ReturnType<typeof parseClipPlaylist> {
  return parseClipPlaylist(name, `${APP}/${name}.m3u8`, clipPlaylist(name, durations));
}

describe("clip playlists", () => {
  it("keep the init, the segments and their durations, with absolute object URLs", () => {
    const parsed = track("intro_video", [2, 1.5]);
    expect(parsed.lines).toEqual([
      `#EXT-X-MAP:URI="${APP}/intro_video_init.mp4"`,
      "#EXTINF:2,",
      `${APP}/intro_video_0.m4s`,
      "#EXTINF:1.5,",
      `${APP}/intro_video_1.m4s`,
    ]);
    expect(parsed.objects).toEqual([
      `${APP}/intro_video_init.mp4`,
      `${APP}/intro_video_0.m4s`,
      `${APP}/intro_video_1.m4s`,
    ]);
    expect(parsed.durationS).toBe(3.5);
    expect(parsed.longestS).toBe(2);
    expect(parsed.discontinuities).toBe(0);
  });

  it("keep discontinuities between segments only", () => {
    const text = [
      "#EXTM3U",
      '#EXT-X-MAP:URI="a.mp4"',
      "#EXT-X-DISCONTINUITY",
      "#EXTINF:1,",
      "a0.m4s",
      "#EXT-X-DISCONTINUITY",
      '#EXT-X-MAP:URI="b.mp4"',
      "#EXTINF:1,",
      "b0.m4s",
      "#EXT-X-DISCONTINUITY",
      "#EXT-X-ENDLIST",
    ].join("\n");
    const parsed = parseClipPlaylist("intro", `${APP}/x.m3u8`, text);
    expect(parsed.discontinuities).toBe(1);
    expect(parsed.lines.filter((line) => line === "#EXT-X-DISCONTINUITY")).toHaveLength(1);
    expect(parsed.lines.at(-1)).toBe(`${APP}/b0.m4s`);
  });

  it.each([
    ["a multivariant playlist", "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1\nv.m3u8\n"],
    ["an encrypted clip", clipPlaylist("v", [1], '#EXT-X-KEY:METHOD=AES-128,URI="k"')],
    ["byte ranges", clipPlaylist("v", [1]).replace("#EXTINF:1,", "#EXTINF:1,\n#EXT-X-BYTERANGE:100@0")],
    ["a live playlist", clipPlaylist("v", [1]).replace("#EXT-X-ENDLIST\n", "")],
    ["segments before EXT-X-MAP", clipPlaylist("v", [1]).replace(/#EXT-X-MAP:[^\n]*\n/, "")],
    ["no segment", clipPlaylist("v", [])],
    ["a zero duration", clipPlaylist("v", [0])],
    ["not a playlist", "<html></html>"],
  ])("refuse %s", (_name, text) => {
    expect(() => parseClipPlaylist("intro's video", `${APP}/v.m3u8`, text)).toThrow(BeamMediaError);
  });

  it("of one clip must line up: the same discontinuities and the same duration", async () => {
    const serve = (bodies: Record<string, string>) =>
      (async (input: RequestInfo | URL) => {
        const body = bodies[String(input)];
        return body === undefined ? new Response("missing", { status: 404 }) : new Response(body);
      }) as typeof fetch;
    const clip: PlayerClip = { video: `${APP}/v.m3u8`, audio: `${APP}/a.m3u8` };
    const signal = new AbortController().signal;
    const loaded = await loadClip(
      "intro",
      clip,
      serve({ [clip.video]: clipPlaylist("v", [2, 2]), [clip.audio]: clipPlaylist("a", [2.01, 2.01]) }),
      signal,
    );
    expect(loaded.video.durationS).toBe(4);
    await expect(
      loadClip(
        "intro",
        clip,
        serve({ [clip.video]: clipPlaylist("v", [2, 2]), [clip.audio]: clipPlaylist("a", [2]) }),
        signal,
      ),
    ).rejects.toMatchObject({ mediaCode: "invalid_request" });
    await expect(
      loadClip("intro", clip, serve({ [clip.video]: clipPlaylist("v", [2]) }), signal),
    ).rejects.toMatchObject({ mediaCode: "invalid_request", status: 404 });
  });
});

describe("a recording composed with its clips", () => {
  const intro = { video: track("intro_video", [2, 1]), audio: track("intro_audio", [2, 1]) };
  const outro = { video: track("outro_video", [5]), audio: track("outro_audio", [5]) };

  it("reads which renditions are audio from the multivariant playlist", () => {
    expect([...audioRenditions(MASTER)]).toEqual(["a128"]);
    const audioOnly = '#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=140800,CODECS="opus"\na128/playlist.m3u8\n';
    expect([...audioRenditions(audioOnly)]).toEqual(["a128"]);
  });

  it("plays intro, discontinuity, the recording unchanged, discontinuity, outro", () => {
    const timeline = new ClipTimeline(intro, outro);
    timeline.noteMaster(MASTER);
    const beam = beamPlaylist("init_0123456789abcdef.mp4");
    expect(timeline.compose("720p", beam)).toBe(
      [
        "#EXTM3U",
        "#EXT-X-VERSION:7",
        "#EXT-X-INDEPENDENT-SEGMENTS",
        "#EXT-X-TARGETDURATION:5",
        "#EXT-X-MEDIA-SEQUENCE:0",
        "#EXT-X-PLAYLIST-TYPE:VOD",
        ...intro.video.lines,
        "#EXT-X-DISCONTINUITY",
        '#EXT-X-MAP:URI="g1/init_0123456789abcdef.mp4"',
        "#EXTINF:2.00000,",
        "g1/seg_0.m4s",
        "#EXTINF:2.00000,",
        "g1/seg_1.m4s",
        "#EXT-X-DISCONTINUITY",
        ...outro.video.lines,
        "#EXT-X-ENDLIST",
        "",
      ].join("\n"),
    );
    const audio = timeline.compose("a128", beam);
    expect(audio).toContain(intro.audio.lines[0]);
    expect(audio).toContain(outro.audio.lines[0]);
    expect(audio).not.toContain("intro_video");
  });

  it("composes only the clips it has, and clears a recording's key before the outro", () => {
    const beam = beamPlaylist("init_0123456789abcdef.mp4").replace(
      '#EXT-X-MAP:URI="g1/',
      '#EXT-X-KEY:METHOD=SAMPLE-AES,URI="data:text/plain;base64,AAAA",KEYFORMAT="org.w3.clearkey"\n#EXT-X-MAP:URI="g1/',
    );
    const introOnly = new ClipTimeline(intro, null).compose("720p", beam);
    expect(introOnly).not.toContain("outro");
    expect(introOnly).not.toContain("METHOD=NONE");
    expect(introOnly.trimEnd().split("\n").at(-2)).toBe("g1/seg_1.m4s");
    const outroOnly = new ClipTimeline(null, outro).compose("720p", beam);
    expect(outroOnly.indexOf("#EXT-X-KEY:METHOD=SAMPLE-AES")).toBeLessThan(outroOnly.indexOf("g1/seg_0.m4s"));
    expect(outroOnly).toContain(`#EXT-X-DISCONTINUITY\n#EXT-X-KEY:METHOD=NONE\n${outro.video.lines[0]}`);
    expect(outroOnly).toContain("#EXT-X-TARGETDURATION:5");
  });

  it("owns the clips' objects only", () => {
    const timeline = new ClipTimeline(intro, outro);
    expect(timeline.owns(`${APP}/intro_video_0.m4s`)).toBe(true);
    expect(timeline.owns(`${APP}/./intro_audio_init.mp4`)).toBe(true);
    expect(timeline.owns(`${APP}/intro_video_9.m4s`)).toBe(false);
    expect(timeline.owns(`https://edge-a.example/v1/hls/${RECORDING}/720p/g1/seg_0.m4s`)).toBe(false);
  });
});

describe("the loader of a recording with clips", () => {
  /** hls.js, as far as the player needs it: the test drives the loader it was given. */
  class FakeHls {
    static last: FakeHls | undefined;
    static isSupported(): boolean {
      return true;
    }
    static readonly Events = {};
    static readonly ErrorTypes = {};
    readonly levels = [];
    currentLevel = -1;
    nextLevel = -1;
    readonly autoLevelEnabled = true;
    readonly latency = 1;
    constructor(readonly config: Record<string, unknown> = {}) {
      FakeHls.last = this;
    }
    on(): void {}
    loadSource(): void {}
    attachMedia(): void {}
    startLoad(): void {}
    stopLoad(): void {}
    recoverMediaError(): void {}
    destroy(): void {}
  }

  const players: Player[] = [];
  afterEach(() => {
    for (const player of players.splice(0)) player.destroy();
  });

  const encode = (text: string): Uint8Array<ArrayBuffer> => new TextEncoder().encode(text);
  const sha256 = async (bytes: Uint8Array<ArrayBuffer>): Promise<string> =>
    hex(new Uint8Array(await crypto.subtle.digest("SHA-256", bytes)));

  async function recording(): Promise<{
    init: Uint8Array<ArrayBuffer>;
    initName: string;
    segments: Uint8Array<ArrayBuffer>[];
    manifest: string;
    publicKey: string;
  }> {
    const pair = (await crypto.subtle.generateKey({ name: "Ed25519" }, true, ["sign", "verify"])) as CryptoKeyPair;
    const publicKey = b64url(new Uint8Array(await crypto.subtle.exportKey("raw", pair.publicKey)));
    const init = encode("recording init segment");
    const initHash = await sha256(init);
    const initName = `init_${initHash.slice(0, 16)}.mp4`;
    const segments = [encode("recording segment 0"), encode("recording segment 1")];
    const payload = {
      schema_version: SEGMENT_MANIFEST_SCHEMA,
      session_id: LIVE_SESSION,
      node_id: "package-1",
      rendition_id: "720p",
      topology_epoch: 1,
      sequence: 1,
      issued_at_ms: Date.now(),
      ended: true,
      window: { first_msn: 0, last_msn: 1 },
      page: { index: 0, count: 1 },
      init: { uri: initName, sha256: initHash },
      entries: await Promise.all(
        segments.map(async (body, msn) => ({
          uri: `seg_${msn}.m4s`,
          msn,
          part: null,
          sha256: await sha256(body),
          bytes: body.byteLength,
        })),
      ),
    };
    const envelope = await signEnvelope(SEGMENT_MANIFEST_SCHEMA, utf8(JSON.stringify(payload)), pair.privateKey);
    return { init, initName, segments, manifest: JSON.stringify(envelope), publicKey };
  }

  function join(publicKey: string, profile: "vod" | "broadcast" = "vod"): JoinResponse {
    const edge = (name: string, rank: number) => ({
      node_id: name,
      role: "edge",
      region: "weur",
      url: `https://${name}.example/v1/hls/${RECORDING}/master.m3u8`,
      rank,
    });
    return {
      schema_version: "media-join/v1",
      session_id: RECORDING,
      project_id: "mprj_test0000000000000000000000",
      delivery_profile: profile,
      role: "subscribe",
      identity: "user-42",
      topology_epoch: 1,
      expires_at_ms: Date.now() + 3_600_000,
      protection: { mode: "public", frame_scheme: null, key_provider: null, segment_encryption: null },
      rtc: null,
      hls: {
        edges: [edge("edge-a", 1), edge("edge-b", 2)],
        manifest_keys: [{ node_id: "package-1", session_id: LIVE_SESSION, public_key: publicKey, generation: 1 }],
        content_key_url: null,
      },
      beacon: { url: "https://directory.example/v1/media/beacons", interval_ms: 600_000 },
    } as unknown as JoinResponse;
  }

  async function play(options: { clips: boolean; profile?: "vod" | "broadcast" }) {
    const media = await recording();
    const requests: string[] = [];
    const appBodies: Record<string, string> = {
      [`${APP}/intro_video.m3u8`]: clipPlaylist("intro_video", [2, 1]),
      [`${APP}/intro_audio.m3u8`]: clipPlaylist("intro_audio", [2, 1]),
      [`${APP}/outro_video.m3u8`]: clipPlaylist("outro_video", [4]),
      [`${APP}/outro_audio.m3u8`]: clipPlaylist("outro_audio", [4]),
      // Not what any manifest lists: an app's object is never checked.
      [`${APP}/intro_video_0.m4s`]: "app bytes",
    };
    const fetchImpl = (async (input: RequestInfo | URL) => {
      const url = new URL(String(input));
      requests.push(url.toString());
      if (url.origin === "https://app.example") {
        const body = appBodies[`${url.origin}${url.pathname}`];
        return body === undefined ? new Response("missing", { status: 404 }) : new Response(body);
      }
      const path = url.pathname;
      if (path.endsWith("/master.m3u8")) return new Response(MASTER);
      if (path.endsWith("/720p/playlist.m3u8")) return new Response(beamPlaylist(media.initName));
      if (path.endsWith("/720p/g1/manifest.json")) return new Response(media.manifest);
      if (path.endsWith(`/720p/g1/${media.initName}`)) return new Response(media.init);
      if (path.endsWith("/720p/g1/seg_0.m4s")) {
        // edge-a serves tampered bytes; edge-b the recording's.
        return new Response(url.hostname === "edge-a.example" ? encode("tampered") : media.segments[0]!);
      }
      return new Response("missing", { status: 404 });
    }) as typeof fetch;
    const now = Math.floor(Date.now() / 1000);
    const signing = (await crypto.subtle.generateKey({ name: "Ed25519" }, false, ["sign", "verify"])) as CryptoKeyPair;
    const token = await mintToken(
      {
        aud: "beam-media",
        kid: "test-k1",
        project: "mprj_test0000000000000000000000",
        session: RECORDING,
        role: "subscribe",
        identity: "user-42",
        iat: now,
        exp: now + 3_600,
        nonce: "n0nce-clips-000001",
      },
      signing.privateKey,
    );
    const video = Object.assign(new EventTarget(), {
      play: async () => undefined,
      pause: () => undefined,
      paused: true,
    });
    const playerOptions = {
      directoryUrl: "https://directory.example",
      fetch: fetchImpl,
      video: video as unknown as HTMLVideoElement,
      hls: FakeHls as never,
      logLevel: "silent" as const,
      ...(options.clips
        ? {
            intro: { video: `${APP}/intro_video.m3u8`, audio: `${APP}/intro_audio.m3u8` },
            outro: { video: `${APP}/outro_video.m3u8`, audio: `${APP}/outro_audio.m3u8` },
          }
        : {}),
    };
    const context = createMediaContext(token, playerOptions, "player");
    const player = await Player.fromJoin(context, join(media.publicKey, options.profile), playerOptions);
    players.push(player);
    const failures: { code: string; uri: string }[] = [];
    player.on("integrity.failed", (failure) => failures.push(failure));
    const Loader = FakeHls.last!.config.loader as new (config: unknown) => HlsLoader;
    const request = (context: HlsLoaderContext) =>
      new Promise<{ url: string; code: number; data: string | ArrayBuffer | undefined }>((done) => {
        new Loader({}).load(
          context,
          { timeout: 2_000 },
          {
            onSuccess: (response) => done({ url: response.url, code: response.code ?? 0, data: response.data }),
            onError: (error) => done({ url: "", code: error.code, data: undefined }),
            onTimeout: () => done({ url: "", code: -1, data: undefined }),
          },
        );
      });
    const base = `https://edge-a.example/v1/hls/${RECORDING}`;
    await request({ url: `${base}/master.m3u8`, type: "manifest", responseType: "text" });
    const playlist = await request({ url: `${base}/720p/playlist.m3u8`, type: "level", responseType: "text" });
    return { media, requests, failures, request, playlist, base, player };
  }

  const fragment = (url: string, sn: number | "initSegment"): HlsLoaderContext => ({
    url,
    responseType: "arraybuffer",
    rangeStart: 0,
    rangeEnd: 0,
    frag: { sn },
  });

  it("serves hls.js the composed playlist and keeps every Beam object verified", async () => {
    const { media, requests, failures, request, playlist, base } = await play({ clips: true });
    expect(playlist.code).toBe(200);
    const text = String(playlist.data);
    expect(text.indexOf(`${APP}/intro_video_0.m4s`)).toBeLessThan(text.indexOf("g1/seg_0.m4s"));
    expect(text.indexOf("g1/seg_1.m4s")).toBeLessThan(text.indexOf(`${APP}/outro_video_0.m4s`));

    // The recording's init verifies against page 0 of generation 1's signed manifest.
    const init = await request(fragment(`${base}/720p/g1/${media.initName}`, "initSegment"));
    expect(init.code).toBe(200);
    expect(new Uint8Array(init.data as ArrayBuffer)).toEqual(media.init);

    // A tampered Beam segment is reported and fetched again from the next edge.
    const segment = await request(fragment(`${base}/720p/g1/seg_0.m4s`, 1));
    expect(segment.code).toBe(200);
    expect(segment.url).toContain("edge-b.example");
    expect(new Uint8Array(segment.data as ArrayBuffer)).toEqual(media.segments[0]);
    expect(failures).toEqual([{ code: "segment_hash_mismatch", uri: "g1/seg_0.m4s" }]);
    expect(requests.filter((url) => url.includes("/g1/manifest.json?page=0")).length).toBeGreaterThan(0);
  });

  it("fetches the app's objects straight from the app, once, unchecked and untouched", async () => {
    const { requests, failures, request } = await play({ clips: true });
    const before = requests.length;
    const object = `${APP}/intro_video_0.m4s`;
    const answer = await request(fragment(object, 0));
    expect(answer).toMatchObject({ code: 200, url: object });
    expect(new TextDecoder().decode(answer.data as ArrayBuffer)).toBe("app bytes");
    // A missing app object fails as it is: no other edge, no re-join.
    const missing = await request(fragment(`${APP}/outro_video_0.m4s`, 4));
    expect(missing.code).toBe(404);
    expect(requests.slice(before)).toEqual([object, `${APP}/outro_video_0.m4s`]);
    expect(failures).toEqual([]);
  });

  it("without clips, serves Beam's playlist as it came", async () => {
    const { media, playlist, requests } = await play({ clips: false });
    expect(playlist.data).toBe(beamPlaylist(media.initName));
    expect(requests.some((url) => url.startsWith("https://app.example"))).toBe(false);
  });

  it("refuses clips around a live session", async () => {
    await expect(play({ clips: true, profile: "broadcast" })).rejects.toMatchObject({ mediaCode: "invalid_request" });
  });
});
