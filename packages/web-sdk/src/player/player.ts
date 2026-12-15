/**
 * `Player`: broadcasts and recordings over the Beam CDN
 * (docs/media-delivery.md sections 8.2, 11.3, 12).
 *
 * hls.js plays CMAF LL-HLS; the Beam loader steers it between edges, verifies
 * every object against the packager's signed manifests and keeps the playback
 * credential fresh. Protected sessions get their ClearKey content keys with the
 * media token through EME. A recording can play between the app's own intro and
 * outro clips, on one timeline (`clips.ts`).
 *
 * @example
 * ```ts
 * import Hls from "hls.js";
 * const player = await Player.load(() => api.viewerToken(channelId), {
 *   directoryUrl,
 *   video: document.querySelector("video")!,
 *   hls: Hls,
 * });
 * player.on("error", (error) => console.warn(error.mediaCode));
 * ```
 */

import { EventEmitter } from "../core/events/index.js";
import { BeaconReporter } from "../media/beacons.js";
import type { BeaconSample } from "../media/beacons.js";
import { PLAYBACK_TAG_QUERY_PARAMETER } from "../media/contracts/signed.js";
import {
  clearKeyResponseSchema,
  HLS_TOKEN_QUERY_PARAMETER,
  RECEIPT_GRANT_QUERY_PARAMETER,
} from "../media/contracts/wire.js";
import type { JoinResponse } from "../media/contracts/wire.js";
import { createMediaContext } from "../media/context.js";
import type { BaseMediaOptions, MediaContext } from "../media/context.js";
import { BeamMediaError, isMediaError } from "../media/errors.js";
import { mediaFetch, mediaFetchBody } from "../media/http.js";
import type { TokenSource } from "../media/token.js";
import { EdgeSet } from "./edges.js";
import { loadClipTimeline } from "./clips.js";
import type { ClipTimeline, PlayerClip } from "./clips.js";
import { resolveHls } from "./hls.js";
import type { HlsConstructor, HlsInstance } from "./hls.js";
import { SegmentVerifier } from "./integrity.js";
import { createBeamLoader, credentialOf, renditionOf as renditionOfUrl } from "./loader.js";
import type { LoaderRuntime } from "./loader.js";
import {
  anchorAt,
  followThresholdS,
  liveWindowOf,
  LIVE_BEHIND_STEP_S,
  LIVE_EVENT_INTERVAL_MS,
  positionOf,
  roundSeconds,
} from "./live.js";
import type { LiveCatchUpMode, LiveWindow, MediaAnchor, PlayerLiveState } from "./live.js";
import { HlsReceipts } from "./receipts.js";
import { HoldLimits, RejoinPacing, isBlockingRequest } from "./timeouts.js";

export type PlayerState = "loading" | "playing" | "paused" | "buffering" | "ended" | "error" | "closed";

export interface PlayerOptions extends BaseMediaOptions {
  /** The element to play into. */
  video: HTMLVideoElement;
  /** The hls.js constructor (`import Hls from "hls.js"`); defaults to `window.Hls`. */
  hls?: HlsConstructor;
  /** Extra hls.js configuration, merged over the player's (the loader and EME settings always win). */
  hlsConfig?: Record<string, unknown>;
  /**
   * Where protected sessions get content keys. Default: `hls.content_key_url`
   * of the join response (Core, or your backend if the session names it).
   */
  contentKeyUrl?: string;
  /** Start playing as soon as possible. Default true (muted autoplay rules still apply). */
  autoplay?: boolean;
  /**
   * Live latency control while the player follows live (`Player.live`). `"auto"` (default):
   * after a stall, play at 1.1× until back at the target latency. `"off"`: nothing changes the
   * playback rate (hls.js's `maxLiveSyncPlaybackRate` is forced to 1). Either way a viewer's pause
   * or a seek back stops following and keeps the chosen delay (DVR); `goLive()` follows again.
   */
  liveCatchUp?: LiveCatchUpMode;
  /**
   * Recordings: the app's own opening clip, played before the recording on the same timeline
   * (seek bar, `currentTime` and `seekTo` cover the clips too). Its objects are fetched straight
   * from their URLs, with no Beam token and no manifest check: they are trusted as the app's content.
   */
  intro?: PlayerClip;
  /** Recordings: the app's own closing clip, played after the recording (as `intro`). */
  outro?: PlayerClip;
  signal?: AbortSignal;
}

export type PlayerEvents = {
  "state.changed": { state: PlayerState };
  /**
   * The edge serving playback: once when the first edge served the multivariant playlist, then on
   * every move to another edge (failover or a better ranking). `Player.edge` holds the current one.
   */
  "edge.changed": { region: string; rank: number };
  "rendition.changed": { renditionId: string | null; bitrateBps: number | null; height: number | null };
  /** An object or manifest failed its integrity check; it is fetched again from another edge. */
  "integrity.failed": { code: string; uri: string };
  /**
   * Live broadcasts: when `following` flips, when the DVR `window` becomes known, and at most once
   * a second while `behindS` moves by 0.5 s or more. Same object as `Player.live`.
   */
  "live.changed": PlayerLiveState;
  error: BeamMediaError;
  closed: { reason: string };
};

export interface Rendition {
  index: number;
  id: string | null;
  bitrateBps: number;
  width: number;
  height: number;
}

/** Largest segment manifest accepted (2,048 entries at most, section 11.3). */
const MANIFEST_MAX_BYTES = 1 << 20;
/** hls.js configuration keys that set the live sync position or the latency limit; the player leaves them to the caller. */
const LIVE_SYNC_KEYS = [
  "liveSyncDuration",
  "liveSyncDurationCount",
  "liveMaxLatencyDuration",
  "liveMaxLatencyDurationCount",
];
/**
 * Live latency limit for hls.js (`liveMaxLatencyDuration`), from its target
 * latency `T` and the target duration `td`: above the limit hls.js jumps to the
 * live sync position, below it the player catches up by playback rate
 * (liveCatchUpRate). A limit of T + 2·td leaves a dead band for LL-HLS;
 * min(T + 2·td, 2T + td) keeps the jump close to the range the rate catch-up
 * covers.
 */
export function liveLatencyLimit(targetLatency: number, targetDuration: number): number {
  return Math.min(targetLatency + 2 * targetDuration, 2 * targetLatency + targetDuration);
}

/** Live catch-up rate of the player's own latency control (hls.js's rate control is off). */
export const CATCH_UP_RATE = 1.1;
/** Start catching up this far behind the target latency (seconds)… */
export const CATCH_UP_START_S = 1;
/** …and stop once back within this distance of it. */
export const CATCH_UP_STOP_S = 0.25;
/** Forward buffer needed to start catching up (seconds); catching up stops below half of it. */
export const CATCH_UP_MIN_BUFFER_S = 0.5;

/**
 * The playback rate for live latency control, with hysteresis. hls.js 1.7's own
 * control (maxLiveSyncPlaybackRate) speeds up whenever latency is above target
 * and the forward buffer is above 1 s, and goes back to 1 otherwise: with LL-HLS
 * parts of 0.5 s the buffer hovers around 1 s, so the rate would flip between 1
 * and 1.05 several times a second and the audio stutter on every change. Here a
 * catch-up starts 1 s behind the target with 0.5 s of buffer
 * and runs until 0.25 s from the target or 0.25 s of buffer, so steady playback
 * never changes rate. Further behind than the latency limit hls.js jumps instead.
 */
export function liveCatchUpRate(
  currentRate: number,
  latency: number,
  targetLatency: number,
  forwardBuffer: number,
): number {
  if (![latency, targetLatency, forwardBuffer].every(Number.isFinite)) return 1;
  const behind = latency - targetLatency;
  if (currentRate > 1) {
    return behind > CATCH_UP_STOP_S && forwardBuffer > CATCH_UP_MIN_BUFFER_S / 2 ? currentRate : 1;
  }
  return behind > CATCH_UP_START_S && forwardBuffer > CATCH_UP_MIN_BUFFER_S ? CATCH_UP_RATE : 1;
}

/**
 * An AbortSignal that fires when either of `a` or `b` fires, and the function
 * that removes the listeners it added (call it when the operation ends).
 */
function eitherSignal(a: AbortSignal, b: AbortSignal | undefined): { signal: AbortSignal; dispose: () => void } {
  if (!b) return { signal: a, dispose: () => undefined };
  if (a.aborted || b.aborted) return { signal: a.aborted ? a : b, dispose: () => undefined };
  const controller = new AbortController();
  const dispose = (): void => {
    a.removeEventListener("abort", abort);
    b.removeEventListener("abort", abort);
  };
  const abort = (): void => {
    dispose();
    controller.abort();
  };
  a.addEventListener("abort", abort, { once: true });
  b.addEventListener("abort", abort, { once: true });
  return { signal: controller.signal, dispose };
}

/**
 * A re-join that excludes failed nodes does not wait out `topology_pending`/`no_capacity`
 * (the topology lacks only the excluded nodes): one try, then the full ranking.
 */
const EXCLUDED_JOIN_WAIT_MS = 0;
/** How long a replaced hls.js instance may take to play before the viewer's delay is not restored. */
const RESTORE_TIMEOUT_MS = 15_000;
/** Target latency assumed by `goLive` before hls.js knows its own (seconds). */
const FALLBACK_TARGET_LATENCY_S = 3;

const RENDITION_PATH = /\/v1\/hls\/[A-Za-z0-9_-]{1,64}\/([a-z0-9_-]{1,32})\//;

/** Whether this browser can play `protected` (CMAF cbcs, EME ClearKey) sessions. */
export async function protectedPlaybackSupported(): Promise<boolean> {
  const request = globalThis.navigator?.requestMediaKeySystemAccess?.bind(globalThis.navigator);
  if (!request) return false;
  try {
    await request("org.w3.clearkey", [
      {
        initDataTypes: ["cenc", "keyids"],
        videoCapabilities: [
          { contentType: 'video/mp4; codecs="avc1.640028"', encryptionScheme: "cbcs" } as MediaKeySystemMediaCapability,
        ],
        audioCapabilities: [
          { contentType: 'audio/mp4; codecs="mp4a.40.2"', encryptionScheme: "cbcs" } as MediaKeySystemMediaCapability,
        ],
      },
    ]);
    return true;
  } catch {
    return false;
  }
}

function renditionOf(level: { uri?: string; url?: string | string[] } | undefined): string | null {
  const uri = level?.uri ?? (Array.isArray(level?.url) ? level?.url[0] : level?.url);
  if (!uri) return null;
  return RENDITION_PATH.exec(uri)?.[1] ?? null;
}

/** Whether the page is visible (no document: treated as visible). */
function pageVisible(): boolean {
  const state = (globalThis as { document?: { visibilityState?: string } }).document?.visibilityState;
  return state === undefined || state === "visible";
}

/**
 * Whether a user gesture is active now (`navigator.userActivation`: a click or key press, native
 * media controls included, within the last few seconds); null where the browser does not tell.
 */
function userGestureActive(): boolean | null {
  const activation = (globalThis as { navigator?: { userActivation?: { isActive?: boolean } } }).navigator
    ?.userActivation;
  return typeof activation?.isActive === "boolean" ? activation.isActive : null;
}

export class Player extends EventEmitter<PlayerEvents> {
  readonly kind = "player" as const;
  readonly video: HTMLVideoElement;
  readonly #context: MediaContext;
  readonly #options: PlayerOptions;
  readonly #Hls: HlsConstructor;
  #join: JoinResponse;
  #hls: HlsInstance | undefined;
  readonly #edges: EdgeSet;
  readonly #verifier: SegmentVerifier;
  readonly #beacons: BeaconReporter;
  readonly #credential: { value: string | null } = { value: null };
  readonly #tag: { value: string | null } = { value: null };
  readonly #receipts: HlsReceipts;
  readonly #holds = new HoldLimits();
  readonly #pacing = new RejoinPacing();
  #pacingTimer: { timer: ReturnType<typeof setTimeout>; resolve: () => void } | undefined;
  /** Aborted when the player closes: directory joins and manifest fetches in flight stop with it. */
  readonly #lifetime = new AbortController();
  #state: PlayerState = "loading";
  #closed = false;
  #rejoining: Promise<boolean> | undefined;
  #rejoinTimer: ReturnType<typeof setTimeout> | undefined;
  readonly #counters = {
    bytes: 0,
    stalls: 0,
    stallMs: 0,
    stallStart: 0,
    mediaMs: 0,
    lastTime: 0,
    decoded: 0,
    dropped: 0,
    /** Frames counted by a MediaSource replaced since the last beacon. */
    pendingDecoded: 0,
    pendingDropped: 0,
  };
  /** The rendition pinned with `setRendition` (null: automatic), re-applied to a new hls.js instance. */
  #pinnedRendition: string | number | null = null;
  #lastSwitches = 0;
  #edgeAnnounced = false;
  #loaderRuntime: LoaderRuntime | undefined;
  /** The app's intro and outro, loaded before the first hls.js instance. */
  #clips: ClipTimeline | null = null;
  #mediaRecoveries = 0;
  /** The rate the live catch-up set (null when it is not catching up). */
  #catchUpRate: number | null = null;
  /** When the element last finished a seek: hls.js's latency lags one timeupdate behind it. */
  #seekedAt = 0;
  readonly #liveCatchUp: LiveCatchUpMode;
  /**
   * Live: whether the player follows the live edge (catch-up and hls.js's jump to live are on).
   * Never while paused, except right after `goLive()`.
   */
  #following: boolean;
  /**
   * Follow live again on the next `play`: the pause was not the viewer's (a hidden page, no user
   * gesture), the player has not played yet, or the viewer seeked near the edge while paused.
   */
  #followOnPlay: boolean;
  /** `Player.pause()` was called: the next pause is the viewer's. */
  #pauseRequested = false;
  /** Inside `goLive()`: its seek may follow live while the element is still paused. */
  #inGoLive = false;
  /** The playback position before the current seek: a seek is backward or forward from it. */
  #lastPosition = 0;
  /** What the last `live.changed` reported, to rate-limit the next one. */
  #liveReported: { following: boolean; behindS: number; windowKnown: boolean; at: number };
  /**
   * The live latency limit hls.js gets while following: the one computed from the playlist
   * (liveLatencyLimit), or the configured one when the caller sets hls.js's live sync keys.
   */
  #latencyLimit: number | undefined;
  /**
   * Set by `#replaceHls` while not following: where to bring the viewer back once the new hls.js
   * instance plays (it starts at the live sync position, on a media timeline of its own). Its own
   * seeks until then are not the viewer's. `anchor`: the segment and offset playing (exact across
   * instances); `behindS`: the delay from hls.js's estimated live edge (`edge + age`), used when the
   * new playlist no longer lists the anchor's segment.
   */
  #restore: {
    anchor: MediaAnchor | null;
    behindS: number;
    paused: boolean;
    at: number;
    until: number;
  } | null = null;
  /** A replaced instance's media reload may pause the element: that pause is not the viewer's. */
  #ignorePause = false;
  readonly #listeners: [string, EventListener][] = [];

  /** @internal Use `Player.load` or `connect`. */
  constructor(context: MediaContext, join: JoinResponse, options: PlayerOptions, Hls: HlsConstructor) {
    super((error, event) => context.logger.warn(`a "${event}" listener threw`, error));
    this.#context = context;
    this.#options = options;
    this.#Hls = Hls;
    this.#join = join;
    this.video = options.video;
    this.#liveCatchUp = options.liveCatchUp === "off" ? "off" : "auto";
    // A player that does not autoplay is paused: it follows live from its first play.
    const autoplay = options.autoplay ?? true;
    this.#following = autoplay;
    this.#followOnPlay = !autoplay;
    this.#liveReported = { following: autoplay, behindS: 0, windowKnown: false, at: Number.NEGATIVE_INFINITY };
    const hls = join.hls;
    if (!hls) throw new BeamMediaError("invalid_response", "The join response carries no HLS endpoints.");
    this.#edges = new EdgeSet(hls.edges);
    this.#verifier = new SegmentVerifier({
      keys: hls.manifest_keys,
      vod: join.delivery_profile === "vod",
      fetchManifest: (url, signal) => this.#fetchJson(url, signal),
      logger: context.logger,
    });
    this.#receipts = new HlsReceipts({
      identity: context.receipts,
      fetch: context.fetch,
      logger: context.logger,
    });
    this.#receipts.setGrant(context.receipts.grantOf(join));
    this.#beacons = new BeaconReporter({
      fetch: context.fetch,
      logger: context.logger,
      tokens: context.tokens,
      sample: () => Promise.resolve(this.#sample()),
    });
    options.signal?.addEventListener("abort", () => this.destroy(), { once: true });
  }

  /** Joins a broadcast (or a recording, with a token whose session is the `mrec_…` id) and starts playing. */
  static async load(token: TokenSource, options: PlayerOptions): Promise<Player> {
    const context = createMediaContext(token, options, "player");
    const join = await context.directory.join(context.tokens, {
      transport: "hls",
      reason: "join",
      ...(options.signal ? { signal: options.signal } : {}),
    });
    return Player.fromJoin(context, join, options);
  }

  /** @internal */
  static async fromJoin(context: MediaContext, join: JoinResponse, options: PlayerOptions): Promise<Player> {
    if (join.delivery_profile === "interactive" || (join.hls === null && join.delivery_profile === "stage")) {
      throw new BeamMediaError(
        "invalid_request",
        `This token is for a \`${join.delivery_profile}\` session; use Call or Stage.`,
      );
    }
    if (join.record) {
      throw new BeamMediaError(
        "invalid_request",
        "This token is for an end-to-end encrypted recording; play it with E2eeRecordingPlayer.",
      );
    }
    if ((options.intro || options.outro) && join.delivery_profile !== "vod") {
      throw new BeamMediaError(
        "invalid_request",
        "`intro` and `outro` play around a recording; this token is for a live session.",
      );
    }
    const Hls = resolveHls(options.hls);
    if (!Hls || !Hls.isSupported()) {
      throw new BeamMediaError(
        "hls_unsupported",
        "Player needs hls.js with Media Source Extensions: pass `hls: Hls` (import Hls from 'hls.js') on a browser hls.js supports.",
      );
    }
    const player = new Player(context, join, options, Hls);
    try {
      await player.#start();
    } catch (error) {
      await player.#closeWith("closed");
      throw error;
    }
    return player;
  }

  get state(): PlayerState {
    return this.#state;
  }

  get sessionId(): string {
    return this.#join.session_id;
  }

  get protection(): JoinResponse["protection"]["mode"] {
    return this.#join.protection.mode;
  }

  /** The edge serving playback now (region and rank of the directory's ranking), or null before the first. */
  get edge(): { region: string; rank: number } | null {
    const edge = this.#edges.current;
    return edge ? { region: edge.region, rank: edge.rank } : null;
  }

  /** Live latency in milliseconds (null for recordings). */
  get latencyMs(): number | null {
    const latency = this.#hls?.latency;
    return this.#join.delivery_profile === "vod" || latency === undefined || !Number.isFinite(latency)
      ? null
      : latency * 1000;
  }

  get renditions(): Rendition[] {
    return (this.#hls?.levels ?? []).map((level, index) => ({
      index,
      id: renditionOf(level),
      bitrateBps: level.bitrate,
      width: level.width,
      height: level.height,
    }));
  }

  /** The rendition playing now, or null before the first. */
  get rendition(): Rendition | null {
    const hls = this.#hls;
    if (!hls || hls.currentLevel < 0) return null;
    return this.renditions[hls.currentLevel] ?? null;
  }

  /** Pins a rendition by id or index; `"auto"` lets the bandwidth estimate choose. */
  setRendition(rendition: string | number | "auto"): void {
    this.#pinnedRendition = rendition === "auto" ? null : rendition;
    this.#applyRendition();
  }

  #applyRendition(): void {
    const hls = this.#hls;
    const rendition = this.#pinnedRendition ?? "auto";
    if (!hls) return;
    if (rendition === "auto") {
      hls.currentLevel = -1;
      return;
    }
    const index =
      typeof rendition === "number" ? rendition : this.renditions.findIndex((item) => item.id === rendition);
    if (index >= 0) hls.currentLevel = index;
  }

  /**
   * Live broadcasts: whether the player follows the live edge, how far behind it plays and the
   * seekable DVR window. Null for recordings (VOD).
   */
  get live(): PlayerLiveState | null {
    if (this.#join.delivery_profile === "vod") return null;
    const window = this.#liveWindow();
    const behindS = window ? roundSeconds(Math.max(0, window.endS - this.video.currentTime)) : 0;
    return { following: this.#following, behindS, window };
  }

  /**
   * Live broadcasts: seeks to the live edge (the target latency), follows live again and resumes
   * playback when paused (the promise is `play()`'s then). A no-op for recordings.
   */
  goLive(): Promise<void> {
    if (this.#closed || this.#join.delivery_profile === "vod") return Promise.resolve();
    this.#restore = null;
    this.#followOnPlay = false;
    this.#inGoLive = true;
    try {
      this.#followLive();
    } finally {
      this.#inGoLive = false;
    }
    return this.video.paused ? this.video.play() : Promise.resolve();
  }

  /**
   * Seeks to `positionS` (media time), clamped into the live DVR window (`live.window`), its top
   * at the live sync position, or into the recording. A no-op before the window is known. A live
   * seek landing more than `max(3 s, 2 × target latency)` behind the live edge stops following
   * live; one landing closer follows again (on the next play when paused).
   */
  seekTo(positionS: number): void {
    if (this.#closed || !Number.isFinite(positionS)) return;
    const range = this.#join.delivery_profile === "vod" ? this.#vodRange() : this.#seekRange();
    if (!range) return;
    this.#restore = null;
    this.video.currentTime = Math.min(range.endS, Math.max(range.startS, positionS));
  }

  play(): Promise<void> {
    return this.video.play();
  }

  /** Pauses; live, the player stops following and resumes at the paused frame (DVR). */
  pause(): void {
    if (!this.video.paused) this.#pauseRequested = true;
    this.video.pause();
  }

  /** Stops playback and releases hls.js, timers and listeners. */
  destroy(): void {
    void this.#closeWith("closed");
  }

  async #start(): Promise<void> {
    const clips = loadClipTimeline(this.#options, this.#context.fetch, this.#lifetime.signal);
    // Awaited below; a protected check that throws first must not leave it unhandled.
    clips.catch(() => undefined);
    if (this.#join.protection.mode === "protected" && !(await protectedPlaybackSupported())) {
      const error = new BeamMediaError(
        "protected_unsupported",
        "This browser cannot play protected broadcasts: it has no EME ClearKey support for CMAF cbcs.",
      );
      this.#beacons.start(this.#beaconTarget());
      this.#beacons.countError("protected_unsupported");
      await this.#beacons.flush();
      this.#beacons.stop();
      throw error;
    }
    this.#clips = await clips;
    if (this.#closed) return;
    this.#beacons.start(this.#beaconTarget());
    // The join that created this player counts for the re-join pacing.
    this.#pacing.started(false);
    this.#createHls();
    this.#watchVideo();
    this.#scheduleRejoin();
  }

  /** The loader's view of this player, shared by every hls.js instance it creates. */
  #runtime(): LoaderRuntime {
    return {
      edges: this.#edges,
      tokens: this.#context.tokens,
      verifier: this.#verifier,
      holds: this.#holds,
      fetch: this.#context.fetch,
      logger: this.#context.logger,
      credential: this.#credential,
      tag: this.#tag,
      receipts: this.#receipts,
      clips: this.#clips,
      rejoin: (reason) => this.#rejoin(reason),
      refreshCredential: () => this.#refreshCredential(),
      onBytes: (bytes) => {
        this.#counters.bytes += bytes;
      },
      onMedia: () => this.#pacing.healthy(),
      onIntegrityFailure: (code, uri) => {
        this.#beacons.countError(code);
        this.emit("integrity.failed", { code, uri });
      },
      onEdgeFailover: () => this.#emitEdge(),
      onMasterLoaded: () => {
        // The first edge is a selection too: announce it once it served (listeners are attached by then).
        if (this.#edgeAnnounced) return;
        this.#edgeAnnounced = true;
        this.#emitEdge();
      },
      onFatal: (error) => void this.#closeWith("error", error),
    };
  }

  /**
   * Creates the hls.js instance and attaches it to the video element. After a
   * fatal network error and a re-join the player calls it again: a new
   * instance (new MediaSource, every stream controller fresh, starting at the
   * live sync position) rather than `startLoad()` on the old one, whose audio
   * stream controller can stay stopped after the error (video resumes, audio
   * never does, playback freezes).
   */
  #createHls(startPosition?: number, resume?: { playing: boolean; playbackRate: number }): void {
    this.#loaderRuntime ??= this.#runtime();
    const runtime = this.#loaderRuntime;
    const protectedMode = this.#join.protection.mode === "protected";
    const licenseUrl = this.#options.contentKeyUrl ?? this.#join.hls?.content_key_url ?? null;
    if (protectedMode && !licenseUrl) {
      throw new BeamMediaError("invalid_response", "This protected session names no content key URL.");
    }
    const tokens = this.#context.tokens;
    const logger = this.#context.logger;
    const config: Record<string, unknown> = {
      lowLatencyMode: this.#join.delivery_profile !== "vod",
      // hls.js's own rate control flips the rate around its 1 s buffer threshold and the audio
      // stutters: the player catches up itself with hysteresis (liveCatchUpRate, #watchVideo).
      ...(this.#join.delivery_profile !== "vod" ? { maxLiveSyncPlaybackRate: 1 } : {}),
      enableWorker: true,
      ...(this.#options.hlsConfig ?? {}),
      // `liveCatchUp: "off"`: nothing changes the rate, hls.js's control included.
      ...(this.#join.delivery_profile !== "vod" && this.#liveCatchUp === "off" ? { maxLiveSyncPlaybackRate: 1 } : {}),
      loader: createBeamLoader(runtime),
      pLoader: undefined,
      fLoader: undefined,
      ...(startPosition !== undefined ? { startPosition } : {}),
      ...(protectedMode
        ? {
            emeEnabled: true,
            drmSystems: { "org.w3.clearkey": { licenseUrl } },
            // ClearKey license exchange (section 12.2): the media token authorises it.
            licenseXhrSetup: async (xhr: XMLHttpRequest, url: string) => {
              const { token } = await tokens.get("refresh");
              xhr.open("POST", url, true);
              xhr.setRequestHeader("Authorization", `Bearer ${token}`);
              xhr.setRequestHeader("Content-Type", "application/json");
            },
            licenseResponseCallback: (xhr: XMLHttpRequest) => {
              const body = xhr.response as ArrayBuffer;
              let json: unknown;
              try {
                json = JSON.parse(new TextDecoder().decode(body));
              } catch {
                json = undefined;
              }
              if (!clearKeyResponseSchema.safeParse(json).success) {
                logger.warn("content key response refused");
                throw new BeamMediaError("invalid_response", "The content key response is not a ClearKey license.");
              }
              return body;
            },
          }
        : {}),
    };
    const hls = new this.#Hls(config);
    this.#hls = hls;
    const events = this.#Hls.Events;
    // Live: jump back to live after a long stall instead of playing far behind for the rest of the
    // session: the latency limit follows hls.js's own target latency (PART-HOLD-BACK plus its stall
    // allowance) on every playlist update. Set on the instance: hls.js only accepts a latency limit in
    // its constructor together with a live sync duration, which would replace the LL-HLS target latency.
    // Not following live (paused, or watching behind in the DVR window): no jump at all
    // (#applyLiveConfig), the viewer keeps the delay they chose.
    const userConfig = this.#options.hlsConfig ?? {};
    if (this.#join.delivery_profile !== "vod") {
      const managed = !LIVE_SYNC_KEYS.some((key) => userConfig[key] !== undefined);
      const configured = hls.config?.["liveMaxLatencyDuration"];
      this.#latencyLimit = !managed && typeof configured === "number" ? configured : undefined;
      hls.on(events.LEVEL_UPDATED ?? "hlsLevelUpdated", (_event, data) => {
        if (this.#hls !== hls) return;
        const details = data.details as { targetduration?: unknown } | undefined;
        const targetDuration = typeof details?.targetduration === "number" ? details.targetduration : null;
        const targetLatency = hls.targetLatency;
        if (
          managed &&
          targetDuration !== null &&
          Number.isFinite(targetDuration) &&
          targetDuration > 0 &&
          typeof targetLatency === "number" &&
          Number.isFinite(targetLatency)
        ) {
          this.#latencyLimit = liveLatencyLimit(targetLatency, targetDuration);
        }
        this.#applyLiveConfig();
        this.#tryRestore();
        this.#reportLive();
      });
    }
    const errorTypes = this.#Hls.ErrorTypes;
    hls.on(events.ERROR ?? "hlsError", (_event, data) => {
      // A replaced instance's late errors are not this player's any more.
      if (data.fatal !== true || this.#closed || this.#hls !== hls) return;
      const type = data.type;
      if (type === errorTypes.MEDIA_ERROR && this.#mediaRecoveries < 3) {
        this.#mediaRecoveries += 1;
        hls.recoverMediaError();
        return;
      }
      if (type === errorTypes.NETWORK_ERROR) {
        this.#beacons.countError("playlist_timeout");
        void this.#rejoin("hls network error").then((ok) => {
          if (this.#closed || this.#hls !== hls) return;
          if (ok) this.#replaceHls();
          else
            void this.#closeWith("error", new BeamMediaError("playback_failed", "No edge can serve this broadcast."));
        });
        return;
      }
      void this.#closeWith(
        "error",
        new BeamMediaError("playback_failed", `Playback failed: ${String(data.details ?? "unknown")}.`),
      );
    });
    hls.on(events.LEVEL_SWITCHED ?? "hlsLevelSwitched", () => {
      const rendition = this.rendition;
      this.emit("rendition.changed", {
        renditionId: rendition?.id ?? null,
        bitrateBps: rendition?.bitrateBps ?? null,
        height: rendition?.height ?? null,
      });
    });
    if (this.#pinnedRendition !== null) {
      // A replacement instance plays the rendition the viewer pinned, once it knows the levels.
      hls.on(events.MANIFEST_PARSED ?? "hlsManifestParsed", () => {
        if (this.#hls === hls) this.#applyRendition();
      });
    }
    const master = this.#edges.current?.url;
    if (!master) throw new BeamMediaError("no_capacity", "The directory returned no edge.");
    hls.attachMedia(this.video);
    hls.loadSource(master);
    const play = resume ? resume.playing : (this.#options.autoplay ?? true);
    this.video.autoplay = play;
    if (resume) this.video.playbackRate = resume.playbackRate;
    if (play) void this.video.play().catch(() => undefined);
  }

  /**
   * Destroys the hls.js instance that stopped on a fatal error and creates a
   * new one on the same video element: a live session starts again at the
   * live sync position, a recording where it was.
   */
  #replaceHls(): void {
    const previous = this.#hls;
    const video = this.video;
    const resumeAt = this.#join.delivery_profile === "vod" ? video.currentTime : undefined;
    // The element's state survives the new instance: paused or playing, and its playback rate.
    // A catch-up rate does not carry over: the new instance starts at the live sync position.
    const resume = {
      playing: !video.paused,
      playbackRate: this.#catchUpRate !== null && video.playbackRate === this.#catchUpRate ? 1 : video.playbackRate,
    };
    this.#catchUpRate = null;
    // Live, not following: the new instance starts at the live sync position; bring the viewer back
    // to the delay they chose (a paused viewer to the frame they paused on) once it plays.
    const live = this.live;
    if (live && !this.#following && live.window) {
      const details = previous?.latestLevelDetails;
      const edge = typeof details?.edge === "number" ? details.edge + (details.age ?? 0) : Number.NaN;
      const now = performance.now();
      this.#restore = {
        anchor: anchorAt(details, video.currentTime),
        behindS: Number.isFinite(edge) ? Math.max(0, edge - video.currentTime) : live.behindS,
        paused: video.paused,
        at: now,
        until: now + RESTORE_TIMEOUT_MS,
      };
    } else {
      this.#restore = null;
    }
    if (!video.paused) this.#ignorePause = true;
    // A new MediaSource restarts the element's playback quality counters: keep what the old one
    // counted since the last beacon.
    const quality = video.getVideoPlaybackQuality?.();
    if (quality) {
      this.#counters.pendingDecoded += Math.max(0, quality.totalVideoFrames - this.#counters.decoded);
      this.#counters.pendingDropped += Math.max(0, quality.droppedVideoFrames - this.#counters.dropped);
    }
    this.#hls = undefined;
    previous?.destroy();
    this.#mediaRecoveries = 0;
    this.#context.logger.info("hls.js recreated after a fatal network error", { resumeAt: resumeAt ?? "live" });
    try {
      this.#createHls(
        resumeAt !== undefined && Number.isFinite(resumeAt) && resumeAt > 0 ? resumeAt : undefined,
        resume,
      );
      const fresh = video.getVideoPlaybackQuality?.();
      this.#counters.decoded = fresh?.totalVideoFrames ?? 0;
      this.#counters.dropped = fresh?.droppedVideoFrames ?? 0;
    } catch (error) {
      void this.#closeWith(
        "error",
        isMediaError(error) ? error : new BeamMediaError("playback_failed", "The player could not restart playback."),
      );
    }
  }

  #watchVideo(): void {
    const video = this.video;
    const on = (event: string, listener: () => void): void => {
      video.addEventListener(event, listener);
      this.#listeners.push([event, listener]);
    };
    on("playing", () => {
      if (this.#counters.stallStart > 0) {
        this.#counters.stallMs += performance.now() - this.#counters.stallStart;
        this.#counters.stallStart = 0;
      }
      this.#setState("playing");
    });
    on("waiting", () => {
      if (this.#state === "playing") {
        this.#counters.stalls += 1;
        this.#counters.stallStart = performance.now();
      }
      this.#setState("buffering");
    });
    on("pause", () => {
      this.#setState("paused");
      const requested = this.#pauseRequested;
      this.#pauseRequested = false;
      if (this.#ignorePause || video.ended || this.#join.delivery_profile === "vod") return;
      if (this.#hls?.latestLevelDetails?.live === false) return;
      // Never following while paused. A viewer's pause (`pause()`, or native controls: a user
      // gesture is active) keeps the paused frame on play (DVR); a pause the browser made (hidden
      // page, muted autoplay offscreen) follows live again on the next play.
      const viewer = pageVisible() && (requested || userGestureActive() !== false);
      this.#followOnPlay = !viewer;
      this.#setFollowing(false);
    });
    on("play", () => {
      this.#ignorePause = false;
      if (!this.#followOnPlay || this.#join.delivery_profile === "vod") return;
      this.#followOnPlay = false;
      this.#restore = null;
      this.#followLive();
    });
    on("seeking", () => this.#onSeeking());
    on("seeked", () => {
      this.#seekedAt = performance.now();
      this.#lastPosition = video.currentTime;
      this.#tryRestore();
      this.#reportLive();
    });
    on("canplay", () => this.#tryRestore());
    on("ended", () => this.#setState("ended"));
    on("timeupdate", () => {
      const now = video.currentTime;
      const delta = now - this.#counters.lastTime;
      if (!video.paused && delta > 0 && delta < 5) this.#counters.mediaMs += delta * 1000;
      this.#counters.lastTime = now;
      if (!video.seeking) this.#lastPosition = now;
      this.#catchUp();
      this.#reportLive();
    });
  }

  /**
   * A seek, whoever made it (the viewer, `seekTo`, `goLive`, hls.js's own jumps and gap skips):
   * a backward seek landing beyond the follow threshold stops following live; any seek landing
   * within it follows again. A forward seek never stops following (hls.js only moves forward, a
   * stall can leave a following player beyond the threshold and it must keep catching up).
   */
  #onSeeking(): void {
    if (this.#closed || this.#join.delivery_profile === "vod") return;
    const video = this.video;
    const from = this.#lastPosition;
    this.#lastPosition = video.currentTime;
    if (this.#restore) {
      // The replacement instance's start seek: the player restores the viewer's delay after it.
      // A seek under a user gesture (native controls) is the viewer's and cancels the restore.
      if (userGestureActive() !== true) return;
      this.#restore = null;
    }
    const live = this.live;
    if (!live?.window) return;
    const within = live.behindS <= this.#followThreshold();
    if (video.paused && !this.#inGoLive) {
      // Not following while paused: the next play follows if this seek landed near the edge.
      if (within) this.#followOnPlay = true;
      else if (video.currentTime < from) this.#followOnPlay = false;
    } else if (within) this.#setFollowing(true);
    else if (video.currentTime < from) this.#setFollowing(false);
    this.#reportLive();
  }

  /** Seeks to the live sync position when more than a second behind it, then follows live. */
  #followLive(): void {
    const video = this.video;
    const target = this.#liveSyncPosition();
    // Within a second of the sync position the catch-up (or the stall allowance) is enough: no seek.
    if (target !== null && target - video.currentTime > 1) {
      this.#lastPosition = video.currentTime;
      video.currentTime = target;
    }
    // After the seek, so `live.changed` carries the new `behindS`.
    this.#setFollowing(true);
  }

  #followThreshold(): number {
    return followThresholdS(this.#hls?.targetLatency, this.#latencyLimit);
  }

  #setFollowing(following: boolean): void {
    if (this.#following === following) return;
    this.#following = following;
    if (!following) {
      // Leave a catch-up rate the player set; a rate the application set is its own.
      const video = this.video;
      if (this.#catchUpRate !== null && video.playbackRate === this.#catchUpRate) video.playbackRate = 1;
      this.#catchUpRate = null;
      // hls.js's own rate control (the caller's `maxLiveSyncPlaybackRate`) stops with following.
      const syncRate = this.#options.hlsConfig?.["maxLiveSyncPlaybackRate"];
      if (typeof syncRate === "number" && video.playbackRate > 1 && video.playbackRate <= syncRate) {
        video.playbackRate = 1;
      }
    }
    this.#applyLiveConfig();
    this.#reportLive();
  }

  /**
   * hls.js jumps to the live sync position when playback falls further behind than its
   * `liveMaxLatencyDuration`: right while following live, wrong after a pause or a seek back.
   * A caller's `maxLiveSyncPlaybackRate` (hls.js's rate control) applies only while following.
   */
  #applyLiveConfig(): void {
    const config = this.#hls?.config;
    if (!config || this.#join.delivery_profile === "vod") return;
    if (!this.#following) config["liveMaxLatencyDuration"] = Number.POSITIVE_INFINITY;
    else if (this.#latencyLimit !== undefined) config["liveMaxLatencyDuration"] = this.#latencyLimit;
    else config["liveMaxLatencyDuration"] = undefined;
    const syncRate = this.#options.hlsConfig?.["maxLiveSyncPlaybackRate"];
    if (typeof syncRate === "number" && this.#liveCatchUp === "auto") {
      config["maxLiveSyncPlaybackRate"] = this.#following ? syncRate : 1;
    }
  }

  /** Where a live seek may go: the DVR window, its top at the live sync position. */
  #seekRange(): LiveWindow | null {
    const window = this.#liveWindow();
    if (!window) return null;
    const sync = this.#liveSyncPosition();
    const top = sync === null ? window.endS : Math.max(window.startS, Math.min(window.endS, sync));
    return { startS: window.startS, endS: top };
  }

  /** The DVR window: the playing playlist's range, else the element's seekable range. */
  #liveWindow(): LiveWindow | null {
    let seekable: TimeRanges | undefined;
    try {
      seekable = this.video.seekable;
    } catch {
      seekable = undefined;
    }
    return liveWindowOf(this.#hls?.latestLevelDetails, seekable);
  }

  /** A recording's seekable range. */
  #vodRange(): LiveWindow | null {
    const window = this.#liveWindow();
    if (window) return window;
    const duration = this.video.duration;
    return Number.isFinite(duration) && duration > 0 ? { startS: 0, endS: duration } : null;
  }

  /** Where playing at the target latency puts the playhead (hls.js's live sync position). */
  #liveSyncPosition(): number | null {
    const hls = this.#hls;
    const window = this.#liveWindow();
    const sync = hls?.liveSyncPosition;
    if (typeof sync === "number" && Number.isFinite(sync)) {
      return window ? Math.min(window.endS, Math.max(window.startS, sync)) : sync;
    }
    if (!window) return null;
    const target = hls?.targetLatency;
    const latency =
      typeof target === "number" && Number.isFinite(target) && target > 0 ? target : FALLBACK_TARGET_LATENCY_S;
    return Math.max(window.startS, window.endS - latency);
  }

  /** After `#replaceHls`: seeks the new instance back to the viewer's delay once it can play. */
  #tryRestore(): void {
    const restore = this.#restore;
    if (!restore) return;
    const now = performance.now();
    const video = this.video;
    if (now > restore.until) {
      // Not restored in time: the new instance plays where it started, follow it if that is live.
      this.#restore = null;
      const live = this.live;
      if (live?.window && live.behindS <= this.#followThreshold()) {
        if (video.paused) this.#followOnPlay = true;
        else this.#setFollowing(true);
      }
      return;
    }
    const range = this.#seekRange();
    if (!range || video.seeking || video.readyState < 2) return;
    this.#restore = null;
    // A paused viewer lands on the paused frame; a playing one at the same delay (the stream moved
    // on while the new instance loaded).
    const elapsed = (now - restore.at) / 1000;
    const details = this.#hls?.latestLevelDetails;
    const anchored = restore.anchor ? positionOf(details, restore.anchor) : null;
    let target: number;
    if (anchored !== null) {
      target = anchored + (restore.paused ? 0 : elapsed);
    } else {
      const edge =
        typeof details?.edge === "number"
          ? details.edge + (details.age ?? 0)
          : (this.#liveWindow()?.endS ?? range.endS);
      target = edge - restore.behindS - (restore.paused ? elapsed : 0);
    }
    this.#lastPosition = video.currentTime;
    video.currentTime = Math.min(range.endS, Math.max(range.startS, target));
  }

  /** Emits `live.changed` (see PlayerEvents) when there is something to report. */
  #reportLive(): void {
    if (this.#closed) return;
    const live = this.live;
    if (!live) return;
    const last = this.#liveReported;
    const now = performance.now();
    const known = live.window !== null;
    const flipped = live.following !== last.following;
    const firstWindow = known && !last.windowKnown;
    const moved =
      known && Math.abs(live.behindS - last.behindS) >= LIVE_BEHIND_STEP_S && now - last.at >= LIVE_EVENT_INTERVAL_MS;
    if (!flipped && !firstWindow && !moved) {
      // The window was lost (a replaced hls.js instance): its return is reported again.
      if (!known) last.windowKnown = false;
      return;
    }
    this.#liveReported = { following: live.following, behindS: live.behindS, windowKnown: known, at: now };
    this.emit("live.changed", live);
  }

  /**
   * Live: after a stall (a failover, a re-join) play slightly faster until back
   * at the target latency, with hysteresis so steady playback keeps rate 1. Only
   * while following live with `liveCatchUp: "auto"`; off for recordings and when
   * the caller sets hls.js's own rate control, and it never overrides a rate the
   * application set.
   */
  #catchUp(): void {
    const hls = this.#hls;
    const video = this.video;
    if (!hls || video.paused || this.#join.delivery_profile === "vod" || this.#liveCatchUp === "off") return;
    // Watching behind live (after a pause or a seek back): stay at the chosen delay.
    if (!this.#following) return;
    if (this.#options.hlsConfig?.["maxLiveSyncPlaybackRate"] !== undefined) return;
    // An ended broadcast (ENDLIST): hls.js stops updating its latency.
    if (hls.latestLevelDetails?.live === false) {
      if (this.#catchUpRate !== null && video.playbackRate === this.#catchUpRate) video.playbackRate = 1;
      this.#catchUpRate = null;
      return;
    }
    // hls.js updates its latency on its own timeupdate listener, registered after this one: right
    // after a seek (the application's "go live") it still holds the old, large value.
    if (video.seeking || performance.now() - this.#seekedAt < 500) return;
    const rate = video.playbackRate;
    if (rate === 0 || (rate !== 1 && rate !== this.#catchUpRate)) return;
    let forward = 0;
    const ranges = video.buffered;
    for (let index = 0; index < ranges.length; index++) {
      if (ranges.start(index) <= video.currentTime + 0.1 && ranges.end(index) > video.currentTime) {
        forward = ranges.end(index) - video.currentTime;
        break;
      }
    }
    const next = liveCatchUpRate(rate === 1 ? 1 : rate, hls.latency, hls.targetLatency ?? Number.NaN, forward);
    if (next === rate) return;
    this.#catchUpRate = next === 1 ? null : next;
    video.playbackRate = next;
  }

  #beaconTarget(): { url: string; interval_ms: number; session_id: string } {
    return {
      url: this.#join.beacon.url,
      interval_ms: this.#join.beacon.interval_ms,
      session_id: this.#join.session_id,
    };
  }

  #sample(): BeaconSample | null {
    const edge = this.#edges.current;
    if (!edge) return null;
    const quality = this.video.getVideoPlaybackQuality?.();
    const decoded = quality?.totalVideoFrames ?? null;
    const dropped = quality?.droppedVideoFrames ?? null;
    const counters = this.#counters;
    const stallMs = counters.stallMs + (counters.stallStart > 0 ? performance.now() - counters.stallStart : 0);
    const sample: BeaconSample = {
      node_id: edge.node_id,
      transport: "hls",
      bytes_received: counters.bytes,
      media_ms: counters.mediaMs,
      stalls: counters.stalls,
      stall_ms: stallMs,
      rtt_ms: null,
      jitter_ms: null,
      packet_loss_ppm: null,
      // Watching behind live (DVR) is the viewer's choice, not delivery latency.
      latency_ms: this.#following ? this.latencyMs : null,
      frames_decoded: decoded === null ? null : Math.max(0, decoded - counters.decoded) + counters.pendingDecoded,
      frames_dropped: dropped === null ? null : Math.max(0, dropped - counters.dropped) + counters.pendingDropped,
      bitrate_bps: this.rendition?.bitrateBps ?? null,
      rendition_id: this.rendition?.id ?? null,
      edge_switches: this.#edges.switches - this.#lastSwitches,
    };
    counters.bytes = 0;
    counters.mediaMs = 0;
    counters.stalls = 0;
    counters.stallMs = 0;
    if (counters.stallStart > 0) counters.stallStart = performance.now();
    if (decoded !== null) counters.decoded = decoded;
    if (dropped !== null) counters.dropped = dropped;
    counters.pendingDecoded = 0;
    counters.pendingDropped = 0;
    this.#lastSwitches = this.#edges.switches;
    return sample;
  }

  async #fetchJson(url: string, callerSignal?: AbortSignal): Promise<unknown> {
    const { signal, dispose } = eitherSignal(this.#lifetime.signal, callerSignal);
    try {
      return await this.#fetchJsonWith(url, signal);
    } finally {
      dispose();
    }
  }

  async #fetchJsonWith(url: string, signal: AbortSignal): Promise<unknown> {
    let lastError: unknown;
    for (let attempt = 0; attempt < Math.max(2, this.#edges.size + 1); attempt += 1) {
      if (signal.aborted || this.#closed) throw new BeamMediaError("closed", "The player closed.");
      const target = this.#tagged(this.#edges.rewrite(url));
      const edge = this.#edges.current;
      // A live manifest asked at a blocking point (`_HLS_msn`) is held like its playlist (section 12):
      // the same deadline, hold limit plus margin, for headers and body.
      const timeoutMs = isBlockingRequest(target) ? this.#holds.blockingTimeoutMs(renditionOfUrl(target)) : 10_000;
      const meter = this.#receipts.request(target);
      try {
        const response = await mediaFetchBody(this.#context.fetch, target, {
          method: "GET",
          cache: "no-store",
          timeoutMs,
          maxBytes: MANIFEST_MAX_BYTES,
          signal,
        });
        meter?.received(response.body.byteLength);
        if (response.ok) {
          try {
            return JSON.parse(new TextDecoder().decode(response.body)) as unknown;
          } catch (error) {
            throw new BeamMediaError("envelope_invalid", "The segment manifest is not JSON.", { cause: error });
          }
        }
        lastError = new BeamMediaError("not_found", `Manifest request answered ${response.status}.`, {
          status: response.status,
        });
        if (response.status === 404) break;
      } catch (error) {
        if (signal.aborted || this.#closed) throw error;
        lastError = error;
      } finally {
        meter?.end();
      }
      if (!this.#edges.fail(edge?.node_id)) {
        if (!(await this.#rejoin("manifest fetch"))) break;
      } else {
        this.#emitEdge();
      }
    }
    throw lastError instanceof Error
      ? lastError
      : new BeamMediaError("envelope_invalid", "No edge served the manifest.");
  }

  /**
   * Re-joins the directory (single flight): fresh edges, manifest keys and
   * beacon target. Paced (`RejoinPacing`): failure-driven re-joins back off
   * with jitter and follow the directory's `retry_after_ms`, so a player that
   * keeps failing never runs into the directory's per-token rate limit.
   */
  #rejoin(reason: string): Promise<boolean> {
    if (this.#closed) return Promise.resolve(false);
    if (!this.#rejoining) {
      const failure = reason !== "expiry";
      this.#rejoining = (async () => {
        try {
          if (!this.#context.tokens.usable() && !this.#context.tokens.refreshable) return false;
          const wait = this.#pacing.delayMs(failure);
          if (wait > 0) {
            this.#context.logger.debug("re-join paced", { reason, waitMs: wait, failures: this.#pacing.failures });
            await this.#pace(wait);
          }
          if (this.#closed) return false;
          this.#pacing.started(failure);
          const directory = this.#context.directory;
          const excluded = [...this.#edges.failed];
          const signal = this.#lifetime.signal;
          let join: JoinResponse;
          try {
            join = await directory.join(this.#context.tokens, {
              transport: "hls",
              excludeNodeIds: excluded,
              reason: "reconnect",
              signal,
              // With exclusions, do not wait out a topology that only lacks the excluded nodes.
              ...(excluded.length > 0 ? { maxWaitMs: EXCLUDED_JOIN_WAIT_MS } : {}),
            });
          } catch (error) {
            if (this.#closed) return false;
            if (excluded.length === 0 || !isMediaError(error, "topology_pending", "no_capacity")) throw error;
            // The directory has no node besides the ones this player excluded, and they may have
            // failed only for a moment (a lagging manifest, a TLS hiccup): forgive them and ask for the
            // full ranking rather than excluding them forever.
            this.#context.logger.info("re-join without exclusions", { excluded: excluded.length });
            this.#edges.clearFailures();
            join = await directory.join(this.#context.tokens, { transport: "hls", reason: "reconnect", signal });
          }
          if (this.#closed) return false;
          if (!join.hls || join.hls.edges.length === 0) return false;
          const keysChanged =
            JSON.stringify(join.hls.manifest_keys) !== JSON.stringify(this.#join.hls?.manifest_keys ?? null);
          this.#join = join;
          this.#receipts.setGrant(this.#context.receipts.grantOf(join));
          this.#edges.clearFailures();
          if (this.#edges.update(join.hls.edges)) this.#emitEdge();
          if (keysChanged || reason === "manifest keys") this.#verifier.setKeys(join.hls.manifest_keys);
          this.#beacons.start(this.#beaconTarget());
          this.#context.logger.info("re-joined", { reason, edges: join.hls.edges.length });
          return true;
        } catch (error) {
          if (this.#closed) return false;
          this.#context.logger.warn("re-join failed", { reason, error });
          if (isMediaError(error)) this.#pacing.retryAfter(error.retryAfterMs);
          if (isMediaError(error, "token_revoked", "session_ended", "session_not_found", "protected_unsupported")) {
            void this.#closeWith("error", error);
          }
          return false;
        } finally {
          this.#pacing.finished();
          this.#rejoining = undefined;
          this.#scheduleRejoin();
        }
      })();
    }
    return this.#rejoining;
  }

  /** Waits `ms` before a re-join; closing the player ends the wait early. */
  #pace(ms: number): Promise<void> {
    return new Promise((resolve) => {
      const done = (): void => {
        this.#pacingTimer = undefined;
        resolve();
      };
      this.#pacingTimer = { timer: setTimeout(done, ms), resolve: done };
    });
  }

  /** Renews the playback credential with a fresh token on the multivariant playlist. */
  async #refreshCredential(): Promise<boolean> {
    const edge = this.#edges.current;
    if (!edge) return false;
    try {
      const { token } = await this.#context.tokens.get("refresh");
      const url = new URL(edge.url);
      url.searchParams.set(HLS_TOKEN_QUERY_PARAMETER, token);
      const grant = this.#receipts.grantFor(token);
      if (grant) url.searchParams.set(RECEIPT_GRANT_QUERY_PARAMETER, grant.value);
      const meter = this.#receipts.request(url.toString(), grant);
      try {
        const response = await mediaFetch(this.#context.fetch, url.toString(), {
          method: "GET",
          cache: "no-store",
          signal: this.#lifetime.signal,
        });
        if (!response.ok) return false;
        const body = new Uint8Array(await response.arrayBuffer());
        meter?.received(body.byteLength);
        const credential = credentialOf(new TextDecoder().decode(body));
        if (!credential) return false;
        meter?.opened();
        this.#credential.value = credential;
        return true;
      } finally {
        meter?.end();
      }
    } catch (error) {
      this.#context.logger.info("credential refresh failed", error);
      return false;
    }
  }

  /** A manifest URL with the playlist's tag (section 12.4): untagged, its bytes would belong to no viewer. */
  #tagged(url: string): string {
    if (this.#tag.value === null) return url;
    try {
      const tagged = new URL(url);
      tagged.searchParams.set(PLAYBACK_TAG_QUERY_PARAMETER, this.#tag.value);
      return tagged.toString();
    } catch {
      return url;
    }
  }

  /** Re-joins at the join response's expiry to follow the directory's ranking (never interrupts playback). */
  #scheduleRejoin(): void {
    if (this.#closed) return;
    if (this.#rejoinTimer !== undefined) clearTimeout(this.#rejoinTimer);
    // A non-finite delay would fire at once and re-join in a loop.
    const left = this.#join.expires_at_ms - Date.now();
    const wait = Math.min(2_147_483_647, Math.max(30_000, Number.isFinite(left) ? left : 0));
    this.#rejoinTimer = setTimeout(() => {
      this.#rejoinTimer = undefined;
      if (this.#context.tokens.refreshable || this.#context.tokens.usable()) void this.#rejoin("expiry");
    }, wait);
  }

  #emitEdge(): void {
    const edge = this.#edges.current;
    if (!edge) return;
    this.#edgeAnnounced = true;
    this.emit("edge.changed", { region: edge.region, rank: edge.rank });
  }

  #setState(state: PlayerState): void {
    if (this.#state === state || this.#closed) return;
    this.#state = state;
    this.emit("state.changed", { state });
  }

  async #closeWith(reason: "closed" | "error", error?: BeamMediaError): Promise<void> {
    if (this.#closed) return;
    if (error) {
      this.#beacons.countError(error.mediaCode);
      this.#setState("error");
      this.emit("error", error);
    }
    this.#closed = true;
    this.#receipts.stop();
    this.#lifetime.abort();
    if (this.#rejoinTimer !== undefined) clearTimeout(this.#rejoinTimer);
    if (this.#pacingTimer) {
      clearTimeout(this.#pacingTimer.timer);
      this.#pacingTimer.resolve();
    }
    // Stop playback and loading first; the last beacon can take its time.
    const sample = this.#sample();
    for (const [event, listener] of this.#listeners) this.video.removeEventListener(event, listener);
    this.#hls?.destroy();
    this.#hls = undefined;
    await this.#beacons.flush(sample);
    this.#beacons.stop();
    this.#state = reason === "error" ? "error" : "closed";
    this.emit("closed", { reason: error?.mediaCode ?? reason });
  }
}
