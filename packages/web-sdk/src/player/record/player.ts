/**
 * `E2eeRecordingPlayer`: plays an end-to-end encrypted recording (docs/media-delivery.md 9.14, S85) in the browser.
 *
 * Such a recording keeps its publishers' SFrame frames and a timeline of who was there; nothing on the network can
 * decrypt either. The player joins with `transport: "record"`, reads and verifies every generation's objects from the
 * ranked edges, unseals each epoch's key with the app's private key (or `unseal` function), decrypts the frames with
 * one SFrame receiver per codec, decodes them with WebCodecs, mixes the audio with WebAudio and draws the speakers on a
 * canvas as the composition does: a grid of up to nine 16:9 tiles in join order, a screen share beside a strip of up
 * to four, the initials and name of a participant whose camera is off, and a name tag on each tile. The recording
 * holds no names: `nameOf` gives them from identities.
 */

import { EventEmitter } from "../../core/events/index.js";
import type { SFrameCodec } from "../../media/contracts/sframe.js";
import type { JoinResponse } from "../../media/contracts/wire.js";
import { createMediaContext } from "../../media/context.js";
import type { BaseMediaOptions, MediaContext } from "../../media/context.js";
import { BeamMediaError, isMediaError } from "../../media/errors.js";
import type { TokenSource } from "../../media/token.js";
import type { PlayerClip } from "../clips.js";
import { resolveHls } from "../hls.js";
import type { HlsConstructor } from "../hls.js";
import type { PlayerState } from "../player.js";
import { ClipPlayback } from "./clip.js";
import { FrameTiming, TrackFrames } from "./frames.js";
import type { GenerationSpan } from "./frames.js";
import { RecordDecryptor, RecordingKeyRing, recordingKeyOpener } from "./keys.js";
import type { RecordingKeyOptions } from "./keys.js";
import {
  initials,
  initialsBox,
  insideBorder,
  layoutPlaces,
  layoutVideos,
  nameTagBox,
  nameTagMaxWidth,
  RECORD_LOOK,
  recordLayout,
  scaled,
  speakerColors,
} from "./layout.js";
import type { Rect } from "./layout.js";
import { AudioPipeline, VideoPipeline } from "./pipelines.js";
import type { Pipeline, PipelineHost } from "./pipelines.js";
import { RecordSource } from "./source.js";
import type { RecordGeneration } from "./source.js";
import { RecordTimeline } from "./timeline.js";
import type { RecordTimelineState, RecordTrackSummary, TimelineCursor } from "./timeline.js";
import { muxWebM, opusStereo, vp8KeyFrameSize } from "./webm.js";
import type { WebmFrame, WebmTrack } from "./webm.js";

export interface E2eeRecordingPlayerOptions extends BaseMediaOptions, RecordingKeyOptions {
  /** The canvas the player draws on; it sets its size (`width` × `height`). */
  canvas: HTMLCanvasElement;
  /** A participant's name from its identity; none (or empty) shows `Guest`. The recording holds no names. */
  nameOf?: (identity: string) => string | null | undefined;
  /** The picture's size in pixels. Default 1280 × 720. */
  width?: number;
  height?: number;
  /** Start playing once loaded. Default true (the page may need a gesture before it plays sound: call `play()`). */
  autoplay?: boolean;
  /**
   * The app's opening clip, played before the recording on the same timeline (`currentTime`, `duration` and `seekTo`
   * cover it), drawn on the canvas. Its playlists are those `Player` takes; it needs hls.js.
   */
  intro?: PlayerClip;
  /** The app's closing clip, played after the recording (as `intro`). */
  outro?: PlayerClip;
  /** The hls.js constructor for `intro` and `outro`; defaults to `window.Hls`. */
  hls?: HlsConstructor;
  signal?: AbortSignal;
}

export type E2eeRecordingPlayerEvents = {
  "state.changed": { state: PlayerState };
  /** The playback position, at most four times a second while it moves, and after a seek. */
  "time.changed": { positionS: number };
  /** The edge serving the recording changed (failover); `edge` holds the current one. */
  "edge.changed": { region: string; rank: number };
  /** An object failed its check; it is fetched again from another edge. */
  "integrity.failed": { code: string; uri: string };
  error: BeamMediaError;
  closed: { reason: string };
};

/** A track of the recording, for `exportTrack`. */
export interface RecordedTrack {
  trackId: string;
  /** The identity of the participant who published it, or null when the timeline does not say. */
  identity: string | null;
  kind: "audio" | "video";
  source: RecordTrackSummary["source"];
  codec: RecordTrackSummary["codec"];
  /** When the track was first and last published, on the player's timeline (seconds, intro included). */
  startS: number;
  endS: number;
}

/** Whether this browser can play end-to-end encrypted recordings: WebCodecs, Web Crypto and a 2D canvas. */
export function e2eeRecordingSupport(): boolean {
  return (
    typeof VideoDecoder === "function" &&
    typeof AudioDecoder === "function" &&
    typeof EncodedVideoChunk === "function" &&
    typeof EncodedAudioChunk === "function" &&
    typeof globalThis.crypto?.subtle === "object"
  );
}

type Segment = "intro" | "recording" | "outro";

/** How long a seek waits for a camera's picture before playing on without it. */
const SEEK_VIDEO_WAIT_MS = 5_000;
const SEEK_AUDIO_WAIT_MS = 60_000;
const TICK_MS = 30;
const TIME_EVENT_MS = 250;

/** Playback time of the recording (µs from its first moment), driven by `performance.now()`. */
class PlaybackClock {
  #running = false;
  #baseUs = 0;
  #baseAt = 0;

  get running(): boolean {
    return this.#running;
  }

  now(): number {
    return this.#running ? this.#baseUs + (performance.now() - this.#baseAt) * 1000 : this.#baseUs;
  }

  set(us: number): void {
    this.#baseUs = us;
    this.#baseAt = performance.now();
  }

  start(): void {
    if (this.#running) return;
    this.#baseAt = performance.now();
    this.#running = true;
  }

  stop(): void {
    if (!this.#running) return;
    this.#baseUs = this.now();
    this.#running = false;
  }
}

function sframeCodec(codec: string): SFrameCodec | null {
  return codec === "opus" || codec === "vp8" ? codec : null;
}

export class E2eeRecordingPlayer extends EventEmitter<E2eeRecordingPlayerEvents> {
  readonly #context: MediaContext;
  readonly #join: JoinResponse;
  readonly #options: E2eeRecordingPlayerOptions;
  readonly #source: RecordSource;
  readonly #spans: GenerationSpan[];
  readonly #timeline: RecordTimeline;
  readonly #ring: RecordingKeyRing;
  readonly #decryptor: RecordDecryptor;
  readonly #canvas: HTMLCanvasElement;
  readonly #draw: CanvasRenderingContext2D;
  readonly #width: number;
  readonly #height: number;
  readonly #originUs: bigint;
  readonly #recordingUs: number;
  readonly #abort = new AbortController();
  readonly #clock = new PlaybackClock();
  readonly #pipelines = new Map<string, Pipeline>();
  #audio: { context: AudioContext; destination: GainNode } | null = null;
  #intro: ClipPlayback | null = null;
  #outro: ClipPlayback | null = null;
  #segment: Segment = "recording";
  #cursor: TimelineCursor;
  #state: PlayerState = "loading";
  #timelineState: RecordTimelineState;
  /** The viewer wants playback to run (play, not pause). */
  #wanted = false;
  #volume = 1;
  #muted = false;
  #tick: ReturnType<typeof setInterval> | undefined;
  #frame: number | undefined;
  #lastTimeEvent = 0;
  #lastPosition = Number.NaN;

  private constructor(
    context: MediaContext,
    join: JoinResponse,
    options: E2eeRecordingPlayerOptions,
    loaded: {
      source: RecordSource;
      generations: RecordGeneration[];
      ring: RecordingKeyRing;
    },
  ) {
    super();
    this.#context = context;
    this.#join = join;
    this.#options = options;
    this.#source = loaded.source;
    this.#spans = loaded.generations.map((generation) => ({
      generation: generation.generation,
      startUs: generation.startUs,
      endUs: generation.endUs,
      tracks: generation.tracks,
    }));
    this.#timeline = new RecordTimeline(loaded.generations.flatMap((generation) => generation.timeline));
    this.#ring = loaded.ring;
    this.#decryptor = new RecordDecryptor(loaded.ring);
    this.#originUs = loaded.generations.reduce(
      (first, generation) => (generation.startUs < first ? generation.startUs : first),
      loaded.generations[0]?.startUs ?? 0n,
    );
    const endUs = loaded.generations.reduce(
      (last, generation) => (generation.endUs > last ? generation.endUs : last),
      this.#originUs,
    );
    this.#recordingUs = Number(endUs - this.#originUs);
    this.#canvas = options.canvas;
    this.#width = options.width ?? 1280;
    this.#height = options.height ?? 720;
    this.#canvas.width = this.#width;
    this.#canvas.height = this.#height;
    const draw = this.#canvas.getContext("2d");
    if (!draw) throw new BeamMediaError("playback_failed", "The canvas has no 2D context.");
    this.#draw = draw;
    this.#cursor = this.#timeline.cursor();
    this.#timelineState = this.#cursor.state;
    options.signal?.addEventListener("abort", () => this.destroy(), { once: true });
  }

  /** Joins the recording named by the token (`session` = its `mrec_…` id) and loads it. */
  static async load(token: TokenSource, options: E2eeRecordingPlayerOptions): Promise<E2eeRecordingPlayer> {
    const context = createMediaContext(token, options, "e2ee-recording-player");
    const join = await context.directory.join(context.tokens, {
      transport: "record",
      reason: "join",
      ...(options.signal ? { signal: options.signal } : {}),
    });
    return E2eeRecordingPlayer.fromJoin(context, join, options);
  }

  /** @internal */
  static async fromJoin(
    context: MediaContext,
    join: JoinResponse,
    options: E2eeRecordingPlayerOptions,
  ): Promise<E2eeRecordingPlayer> {
    const record = join.record;
    if (!record) {
      throw new BeamMediaError(
        "invalid_request",
        "This token is not for an end-to-end encrypted recording; play other recordings with `Player`.",
      );
    }
    if (!e2eeRecordingSupport()) {
      throw new BeamMediaError(
        "e2ee_unsupported",
        "This browser cannot play end-to-end encrypted recordings: it needs WebCodecs (VideoDecoder, AudioDecoder).",
      );
    }
    // The live session the recording was made of: the sealed keys' AAD names it, as each generation's key does.
    const sessionId = record.manifest_keys[0]?.session_id;
    if (!sessionId || record.manifest_keys.some((key) => key.session_id !== sessionId)) {
      throw new BeamMediaError("invalid_response", "The join names no single live session for this recording.");
    }
    const open = await recordingKeyOpener(options, sessionId, record.recording_key_id, context.logger);
    if (record.sealed_keys.length === 0) {
      context.logger.warn("the recording holds no sealed key: no publisher posted one, so no frame can be decrypted");
    }
    const signal = options.signal;
    // Events of the loading source reach the player once it exists; it reports the edge that served the load then.
    const target: { player?: E2eeRecordingPlayer } = {};
    const source = new RecordSource({
      recordingId: join.session_id,
      record,
      fetch: context.fetch,
      tokens: context.tokens,
      logger: context.logger.child("record"),
      onEdge: (edge) => target.player?.emit("edge.changed", edge),
      onIntegrityFailed: (failure) => target.player?.emit("integrity.failed", failure),
    });
    const generations = await source.load(signal);
    const ring = new RecordingKeyRing(record.sealed_keys, open);
    const player = new E2eeRecordingPlayer(context, join, options, { source, generations, ring });
    target.player = player;
    try {
      await player.#start();
    } catch (error) {
      player.destroy();
      throw error;
    }
    return player;
  }

  get state(): PlayerState {
    return this.#state;
  }

  /** The recording's id (`mrec_…`). */
  get recordingId(): string {
    return this.#join.session_id;
  }

  /** The edge serving the recording now (region and rank of the directory's ranking), or null before the first. */
  get edge(): { region: string; rank: number } | null {
    return this.#source.edge;
  }

  /** The whole timeline in seconds: intro, recording and outro. */
  get duration(): number {
    return (this.#introUs() + this.#recordingUs + this.#outroUs()) / 1_000_000;
  }

  /** The playback position in seconds, on the same timeline as `duration`. */
  get currentTime(): number {
    return this.#positionUs() / 1_000_000;
  }

  get volume(): number {
    return this.#volume;
  }

  set volume(value: number) {
    this.#volume = Math.min(1, Math.max(0, Number.isFinite(value) ? value : 1));
    this.#applyVolume();
  }

  get muted(): boolean {
    return this.#muted;
  }

  set muted(value: boolean) {
    this.#muted = value;
    this.#applyVolume();
  }

  /** Every track the recording holds a timeline entry for. */
  get tracks(): RecordedTrack[] {
    const originMs = Number(this.#originUs / 1000n);
    const introS = this.#introUs() / 1_000_000;
    return this.#timeline.tracks().map((track) => ({
      trackId: track.trackId,
      identity: track.identity,
      kind: track.kind,
      source: track.source,
      codec: track.codec,
      startS: introS + Math.max(0, track.firstAtMs - originMs) / 1000,
      endS: introS + Math.max(0, track.lastAtMs - originMs) / 1000,
    }));
  }

  /** Frames the player could not decrypt, by reason (`no_key`, `authentication_failed`, `frame_invalid`). */
  get decryptFailures(): Record<string, number> {
    return Object.fromEntries(this.#decryptor.failures);
  }

  async play(): Promise<void> {
    if (this.#state === "closed" || this.#state === "error") return;
    if (this.#state === "ended") await this.seekTo(0);
    this.#wanted = true;
    await this.#audio?.context.resume().catch(() => undefined);
    if (this.#segment === "intro") await this.#intro?.play();
    else if (this.#segment === "outro") await this.#outro?.play();
    this.#update();
  }

  pause(): void {
    if (this.#state === "closed" || this.#state === "error") return;
    this.#wanted = false;
    this.#intro?.pause();
    this.#outro?.pause();
    this.#halt();
    this.#setState("paused");
  }

  /**
   * Moves to `positionS` seconds (intro included). In the recording, video decodes from the last key frame before
   * that moment, and playback goes on once every track has what it needs from there.
   */
  async seekTo(positionS: number): Promise<void> {
    if (this.#state === "closed" || this.#state === "error") return;
    const introUs = this.#introUs();
    const target = Math.min(Math.max(0, positionS * 1_000_000), introUs + this.#recordingUs + this.#outroUs());
    this.#halt();
    this.#intro?.pause();
    this.#outro?.pause();
    if (this.#intro && target < introUs) {
      this.#segment = "intro";
      this.#intro.seek(target / 1_000_000);
      // The recording is made ready to follow the intro at once.
      this.#restartRecording(0);
      if (this.#wanted) await this.#intro.play();
    } else if (target < introUs + this.#recordingUs || !this.#outro) {
      this.#segment = "recording";
      this.#restartRecording(Math.min(target - introUs, this.#recordingUs));
    } else {
      this.#segment = "outro";
      this.#stopPipelines();
      this.#outro.seek((target - introUs - this.#recordingUs) / 1_000_000);
      if (this.#wanted) await this.#outro.play();
    }
    if (!this.#wanted && this.#state === "ended") this.#setState("paused");
    this.#emitTime(true);
    this.#update();
  }

  /**
   * A track's frames, decrypted, as a WebM file: VP8 or Opus as recorded, never re-encoded. The whole track is read
   * from the CDN and held in memory until the file is built.
   */
  async exportTrack(trackId: string, options: { signal?: AbortSignal } = {}): Promise<Blob> {
    const summary = this.#timeline.tracks().find((track) => track.trackId === trackId);
    if (!summary) throw new BeamMediaError("invalid_request", `The recording has no track ${trackId}.`);
    const codec = sframeCodec(summary.codec);
    if (!codec) throw new BeamMediaError("invalid_request", `Track ${trackId} is ${summary.codec}, not VP8 or Opus.`);
    // Stops with the caller's signal or with the player.
    const abort = new AbortController();
    const stop = (): void => abort.abort();
    for (const signal of [options.signal, this.#abort.signal]) {
      if (signal?.aborted) abort.abort();
      else signal?.addEventListener("abort", stop, { once: true });
    }
    try {
      return await this.#export(trackId, codec, abort.signal);
    } finally {
      options.signal?.removeEventListener("abort", stop);
      this.#abort.signal.removeEventListener("abort", stop);
    }
  }

  async #export(trackId: string, codec: SFrameCodec, signal: AbortSignal): Promise<Blob> {
    // A decryptor of its own: the export reads the track from its start while playback goes on elsewhere.
    const decryptor = new RecordDecryptor(this.#ring);
    const frames = await TrackFrames.open(this.#source, this.#spans, { trackId, codec }, 0n, "time", signal);
    const timing = new FrameTiming(codec);
    const out: WebmFrame[] = [];
    let first: bigint | null = null;
    let track: WebmTrack | null = null;
    let awaitingKey = true;
    for (let frame = await frames.next(signal); frame; frame = await frames.next(signal)) {
      const plain = await decryptor.decrypt(codec, frame.data, frame.kid);
      if (!plain) continue;
      const pts = timing.ptsUs(frame);
      let key = true;
      if (codec === "vp8") {
        key = ((plain[0] ?? 1) & 0x01) === 0;
        if (frame.discontinuity && !key) awaitingKey = true;
        if (awaitingKey && !key) continue;
        awaitingKey = false;
        if (!track) {
          const size = vp8KeyFrameSize(plain);
          if (!size) continue;
          track = { kind: "video", codec: "vp8", ...size };
        }
      } else {
        track ??= { kind: "audio", codec: "opus", channels: opusStereo(plain) ? 2 : 1, sampleRate: 48_000 };
      }
      first ??= pts;
      out.push({ timestampUs: Number(pts - first), key, data: plain });
    }
    if (!track) throw new BeamMediaError("not_found", `No frame of track ${trackId} could be decrypted.`);
    const parts = muxWebM(track, out);
    return new Blob(parts as BlobPart[], { type: track.kind === "video" ? "video/webm" : "audio/webm" });
  }

  destroy(): void {
    if (this.#state === "closed") return;
    this.#abort.abort();
    if (this.#tick !== undefined) clearInterval(this.#tick);
    if (this.#frame !== undefined) cancelAnimationFrame(this.#frame);
    this.#stopPipelines();
    this.#intro?.destroy();
    this.#outro?.destroy();
    void this.#audio?.context.close().catch(() => undefined);
    this.#audio = null;
    this.#setState("closed");
    this.emit("closed", { reason: "destroyed" });
    this.removeAllListeners();
  }

  async #start(): Promise<void> {
    const options = this.#options;
    if (options.intro || options.outro) {
      const Hls = resolveHls(options.hls);
      if (!Hls || !Hls.isSupported()) {
        throw new BeamMediaError(
          "hls_unsupported",
          "`intro` and `outro` play with hls.js: pass `hls: Hls` (import Hls from 'hls.js') on a browser hls.js supports.",
        );
      }
      const [intro, outro] = await Promise.all([
        options.intro ? ClipPlayback.load("intro", options.intro, Hls, this.#context.fetch, this.#abort.signal) : null,
        options.outro ? ClipPlayback.load("outro", options.outro, Hls, this.#context.fetch, this.#abort.signal) : null,
      ]);
      this.#intro = intro;
      this.#outro = outro;
    }
    if (typeof AudioContext === "function") {
      const context = new AudioContext({ sampleRate: 48_000, latencyHint: "playback" });
      const destination = context.createGain();
      destination.connect(context.destination);
      this.#audio = { context, destination };
    } else {
      this.#context.logger.warn("no AudioContext: the recording plays without sound");
    }
    this.#applyVolume();
    this.#tick = setInterval(() => this.#update(), TICK_MS);
    const render = (): void => {
      if (this.#abort.signal.aborted) return;
      this.#render();
      this.#frame = requestAnimationFrame(render);
    };
    this.#frame = requestAnimationFrame(render);
    await this.seekTo(0);
    this.#setState("paused");
    if (options.autoplay ?? true) await this.play();
  }

  #introUs(): number {
    return (this.#intro?.durationS ?? 0) * 1_000_000;
  }

  #outroUs(): number {
    return (this.#outro?.durationS ?? 0) * 1_000_000;
  }

  #positionUs(): number {
    switch (this.#segment) {
      case "intro":
        return (this.#intro?.currentTimeS ?? 0) * 1_000_000;
      case "recording":
        return this.#introUs() + Math.min(this.#clock.now(), this.#recordingUs);
      case "outro":
        return this.#introUs() + this.#recordingUs + (this.#outro?.currentTimeS ?? 0) * 1_000_000;
    }
  }

  #applyVolume(): void {
    const gain = this.#muted ? 0 : this.#volume;
    if (this.#audio) this.#audio.destination.gain.value = gain;
    this.#intro?.setVolume(this.#volume, this.#muted);
    this.#outro?.setVolume(this.#volume, this.#muted);
  }

  /** Stops the recording's clock and sound where they are. */
  #halt(): void {
    this.#clock.stop();
    void this.#audio?.context.suspend().catch(() => undefined);
  }

  #host(): PipelineHost {
    return {
      source: this.#source,
      spans: this.#spans,
      decryptor: this.#decryptor,
      logger: this.#context.logger.child("record"),
      originUs: this.#originUs,
      now: () => this.#clock.now(),
      running: () => this.#clock.running,
      audio: this.#audio,
      fail: (error) => this.#fail(error),
    };
  }

  /** Starts the recording over at `atUs`: the timeline replayed to there, every track it needs read from there. */
  #restartRecording(atUs: number): void {
    this.#stopPipelines();
    this.#decryptor.reset();
    this.#clock.stop();
    this.#clock.set(atUs);
    this.#cursor = this.#timeline.cursor();
    this.#cursor.advance(this.#atMs(atUs));
    this.#timelineState = this.#cursor.state;
    this.#syncPipelines(true);
  }

  #atMs(us: number): number {
    return Number(this.#originUs / 1000n) + us / 1000;
  }

  #stopPipelines(): void {
    for (const pipeline of this.#pipelines.values()) pipeline.stop();
    this.#pipelines.clear();
  }

  /**
   * Runs a pipeline for every audio track published now and every video the layout shows, and stops the others. A
   * seek's pipelines hold playback until they have what they need; later ones start without stopping it.
   */
  #syncPipelines(seek: boolean): void {
    const state = this.#timelineState;
    const wanted = new Map<string, { kind: "audio" | "video"; codec: SFrameCodec }>();
    for (const track of state.tracks.values()) {
      const codec = sframeCodec(track.codec);
      if (track.kind === "audio" && codec === "opus") wanted.set(track.trackId, { kind: "audio", codec });
    }
    for (const trackId of layoutVideos(state)) wanted.set(trackId, { kind: "video", codec: "vp8" });
    for (const [trackId, pipeline] of this.#pipelines) {
      if (!wanted.has(trackId)) {
        pipeline.stop();
        this.#pipelines.delete(trackId);
      }
    }
    const host = this.#host();
    const now = this.#clock.now();
    for (const [trackId, track] of wanted) {
      if (this.#pipelines.has(trackId)) continue;
      const pipeline =
        track.kind === "video"
          ? new VideoPipeline(host, { trackId, codec: track.codec }, now, {
              required: seek,
              timeoutMs: SEEK_VIDEO_WAIT_MS,
            })
          : new AudioPipeline(host, { trackId, codec: track.codec }, now, {
              required: seek,
              timeoutMs: SEEK_AUDIO_WAIT_MS,
            });
      this.#pipelines.set(trackId, pipeline);
    }
  }

  /** Every tick: the timeline, the pipelines, buffering, the end of each part of the timeline. */
  #update(): void {
    if (this.#abort.signal.aborted || this.#state === "error") return;
    if (this.#segment === "intro") {
      if (this.#intro?.ended) {
        this.#segment = "recording";
      } else {
        if (this.#wanted) this.#setState("playing");
        this.#emitTime(false);
        return;
      }
    }
    if (this.#segment === "outro") {
      if (this.#outro?.ended) this.#end();
      else if (this.#wanted) this.#setState("playing");
      this.#emitTime(false);
      return;
    }
    const now = this.#clock.now();
    if (this.#cursor.advance(this.#atMs(now))) {
      this.#timelineState = this.#cursor.state;
      this.#syncPipelines(false);
    }
    for (const pipeline of this.#pipelines.values()) pipeline.wake();
    if (now >= this.#recordingUs) {
      if (this.#outro) {
        this.#halt();
        this.#segment = "outro";
        this.#stopPipelines();
        this.#outro.seek(0);
        if (this.#wanted) void this.#outro.play();
      } else {
        this.#end();
      }
      this.#emitTime(false);
      return;
    }
    if (this.#wanted) {
      const waiting = [...this.#pipelines.values()].some((pipeline) => pipeline.blocks(now));
      if (waiting) {
        if (this.#clock.running || this.#state !== "buffering") {
          this.#halt();
          this.#setState("buffering");
        }
      } else if (!this.#clock.running) {
        this.#clock.start();
        void this.#audio?.context.resume().catch(() => undefined);
        this.#setState("playing");
      }
    }
    this.#emitTime(false);
  }

  #end(): void {
    this.#wanted = false;
    this.#halt();
    this.#outro?.pause();
    if (this.#state !== "ended") this.#setState("ended");
  }

  #emitTime(force: boolean): void {
    const positionS = this.currentTime;
    const at = performance.now();
    if (!force && (positionS === this.#lastPosition || at - this.#lastTimeEvent < TIME_EVENT_MS)) return;
    this.#lastPosition = positionS;
    this.#lastTimeEvent = at;
    this.emit("time.changed", { positionS });
  }

  #setState(state: PlayerState): void {
    if (this.#state === state || this.#state === "closed") return;
    this.#state = state;
    this.emit("state.changed", { state });
  }

  #fail(error: unknown): void {
    if (this.#state === "closed" || this.#state === "error" || this.#abort.signal.aborted) return;
    const failure = isMediaError(error)
      ? error
      : new BeamMediaError("playback_failed", "The recording could not be played.", { cause: error });
    this.#context.logger.error("recording playback failed", { code: failure.mediaCode });
    this.#halt();
    this.#stopPipelines();
    this.#setState("error");
    this.emit("error", failure);
  }

  #render(): void {
    const draw = this.#draw;
    const width = this.#width;
    const height = this.#height;
    if (this.#segment === "intro" && this.#intro) {
      this.#intro.draw(draw, width, height);
      return;
    }
    if (this.#segment === "outro" && this.#outro) {
      this.#outro.draw(draw, width, height);
      return;
    }
    const now = this.#clock.now();
    const video = (trackId: string): VideoPipeline | null => {
      const pipeline = this.#pipelines.get(trackId);
      return pipeline instanceof VideoPipeline ? pipeline : null;
    };
    const layout = recordLayout(
      this.#timelineState,
      (identity) => this.#options.nameOf?.(identity),
      (trackId) => video(trackId)?.ready(now) ?? false,
    );
    const places = layoutPlaces(layout, width, height);
    draw.fillStyle = RECORD_LOOK.stage;
    draw.fillRect(0, 0, width, height);
    if (layout.screen !== null && places.screen) {
      draw.fillStyle = RECORD_LOOK.screen;
      fill(draw, places.screen);
      const frame = video(layout.screen)?.present(now);
      if (frame) drawContained(draw, frame, places.screen);
    }
    layout.tiles.forEach((tile, index) => {
      const place = places.tiles[index];
      if (!place) return;
      draw.fillStyle = RECORD_LOOK.border;
      fill(draw, place);
      const inside = insideBorder(place, width, height);
      draw.fillStyle = RECORD_LOOK.tile;
      fill(draw, inside);
      const frame = tile.camera === null ? null : video(tile.camera)?.present(now);
      if (frame) {
        drawContained(draw, frame, inside);
      } else {
        const { box, textSize } = initialsBox(place);
        const colors = speakerColors(tile.participantId);
        draw.fillStyle = colors.fill;
        fill(draw, box);
        draw.fillStyle = colors.text;
        draw.font = `700 ${textSize}px ${RECORD_LOOK.initialsFont}`;
        draw.textAlign = "center";
        draw.textBaseline = "middle";
        draw.fillText(initials(tile.name), box.x + box.w / 2, box.y + box.h / 2);
      }
      this.#drawNameTag(tile.name, place);
    });
  }

  #drawNameTag(name: string, place: Rect): void {
    const draw = this.#draw;
    const height = this.#height;
    draw.font = `800 ${scaled(RECORD_LOOK.tagTextSize, height)}px ${RECORD_LOOK.nameFont}`;
    const text = fitText(draw, name, nameTagMaxWidth(place, height));
    const box = nameTagBox(place, draw.measureText(text).width, height);
    draw.fillStyle = RECORD_LOOK.stage;
    fill(draw, box);
    draw.fillStyle = RECORD_LOOK.name;
    draw.textAlign = "center";
    draw.textBaseline = "middle";
    draw.fillText(text, box.x + box.w / 2, box.y + box.h / 2);
  }
}

function fill(draw: CanvasRenderingContext2D, rect: Rect): void {
  draw.fillRect(rect.x, rect.y, rect.w, rect.h);
}

/** A video frame scaled to fit `rect`, centred (the composition's `force_original_aspect_ratio=decrease`). */
function drawContained(draw: CanvasRenderingContext2D, frame: VideoFrame, rect: Rect): void {
  const sourceWidth = frame.displayWidth;
  const sourceHeight = frame.displayHeight;
  if (sourceWidth === 0 || sourceHeight === 0) return;
  const scale = Math.min(rect.w / sourceWidth, rect.h / sourceHeight);
  const w = sourceWidth * scale;
  const h = sourceHeight * scale;
  draw.drawImage(frame, rect.x + (rect.w - w) / 2, rect.y + (rect.h - h) / 2, w, h);
}

/** `text`, cut with an ellipsis to fit `maxWidth` pixels in the context's font. */
function fitText(draw: CanvasRenderingContext2D, text: string, maxWidth: number): string {
  if (draw.measureText(text).width <= maxWidth) return text;
  const characters = [...text];
  while (characters.length > 0 && draw.measureText(`${characters.join("")}…`).width > maxWidth) characters.pop();
  return characters.length === 0 ? "" : `${characters.join("")}…`;
}
