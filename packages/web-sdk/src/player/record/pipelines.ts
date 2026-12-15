/**
 * Decoding one track of an end-to-end encrypted recording while it plays: its frames read from the CDN, decrypted,
 * and decoded with WebCodecs. A video track keeps a few decoded frames and shows the latest one due; an audio track
 * schedules its decoded audio on the player's AudioContext, which mixes every track.
 */

import type { Logger } from "../../core/logger/index.js";
import type { SFrameCodec } from "../../media/contracts/sframe.js";
import { isMediaError } from "../../media/errors.js";
import { sleep } from "../../media/http.js";
import type { RecordDecryptor } from "./keys.js";
import { FrameTiming, TrackFrames } from "./frames.js";
import type { ChunkReader, GenerationSpan, RecordFrame } from "./frames.js";

/** What a track's pipeline needs from its player. */
export interface PipelineHost {
  source: ChunkReader;
  spans: readonly GenerationSpan[];
  decryptor: RecordDecryptor;
  logger: Logger;
  /** The recording's first moment (unix µs): pipeline times are microseconds from it. */
  originUs: bigint;
  /** Where playback is now (µs from the origin). */
  now(): number;
  /** Whether playback time runs (not paused, buffering or seeking). */
  running(): boolean;
  audio: { context: AudioContext; destination: AudioNode } | null;
  /** A pipeline that cannot go on (its frames are not readable): the player stops with this error. */
  fail(error: unknown): void;
}

/** How far ahead of playback each kind is decoded. */
const VIDEO_AHEAD_US = 500_000;
const AUDIO_AHEAD_US = 1_500_000;
/** Decoded frames a video track keeps, and audio frames waiting in its decoder. */
const VIDEO_MAX_QUEUED = 6;
const AUDIO_MAX_QUEUED = 32;
/** A camera that sent nothing for this long shows the participant's panel. */
const VIDEO_STALL_US = 2_000_000;
/** Audio decoded this far ahead counts as enough to play. */
const AUDIO_MARGIN_US = 100_000;
/** A read of a track's frames is tried this many times before the player stops. */
const READ_ATTEMPTS = 4;
/** Buffers scheduled closer than this to where the previous one ends are played back to back. */
const AUDIO_JOIN_S = 0.04;

export abstract class Pipeline {
  readonly trackId: string;
  readonly codec: SFrameCodec;
  protected readonly host: PipelineHost;
  protected readonly abort = new AbortController();
  /** Presentation time of the last frame given to the decoder (µs from the origin). */
  protected fedUs = Number.NEGATIVE_INFINITY;
  #ended = false;
  #opened = false;
  #loading = true;
  #settled = false;
  #wake: (() => void) | null = null;
  readonly #mustSettle: boolean;
  readonly #settleBy: number;

  constructor(
    host: PipelineHost,
    track: { trackId: string; codec: SFrameCodec },
    startUs: number,
    mode: "time" | "key",
    settle: { required: boolean; timeoutMs: number },
  ) {
    this.host = host;
    this.trackId = track.trackId;
    this.codec = track.codec;
    this.#mustSettle = settle.required;
    this.#settleBy = performance.now() + settle.timeoutMs;
    void this.#run(startUs, mode).catch((error: unknown) => {
      if (!this.abort.signal.aborted) host.fail(error);
    });
  }

  get ended(): boolean {
    return this.#ended;
  }

  /**
   * Whether playback must wait for this track now. A track started by a seek holds playback until it has what it
   * needs to play from there (video: decoded up to the moment, or `timeoutMs`); after that, only an audio track waiting
   * on the network with nothing left to play does.
   */
  blocks(nowUs: number): boolean {
    if (this.#ended) return false;
    const margin = this.kind === "audio" ? AUDIO_MARGIN_US : 0;
    if (!this.#settled) {
      if ((this.#opened && !this.#loading) || this.fedUs >= nowUs + margin) {
        this.#settled = true;
        return false;
      }
      return this.#mustSettle && performance.now() < this.#settleBy;
    }
    return this.kind === "audio" && this.#loading && this.fedUs < nowUs + margin;
  }

  /** Lets the pipeline read on (playback moved). */
  wake(): void {
    const wake = this.#wake;
    this.#wake = null;
    wake?.();
  }

  stop(): void {
    this.abort.abort();
    this.wake();
    this.close();
  }

  abstract readonly kind: "audio" | "video";
  /** Whether the decoder should get another frame now. */
  protected abstract wantsMore(nowUs: number): boolean;
  protected abstract feed(frame: RecordFrame, plain: Uint8Array, ptsUs: number): void;
  /** The track's last frame was given to the decoder. */
  protected abstract finish(): Promise<void>;
  protected abstract close(): void;

  async #run(startUs: number, mode: "time" | "key"): Promise<void> {
    const { host } = this;
    const signal = this.abort.signal;
    const frames = await this.#read(() =>
      TrackFrames.open(
        host.source,
        host.spans,
        { trackId: this.trackId, codec: this.codec },
        host.originUs + BigInt(Math.round(startUs)),
        mode,
        signal,
      ),
    );
    if (!frames) return;
    this.#opened = true;
    const timing = new FrameTiming(this.codec);
    while (!signal.aborted) {
      if (!this.wantsMore(host.now())) {
        this.#loading = false;
        await new Promise<void>((resolve) => {
          this.#wake = resolve;
        });
        continue;
      }
      this.#loading = true;
      const frame = await this.#read(() => frames.next(signal));
      if (signal.aborted) return;
      if (!frame) {
        this.#ended = true;
        this.#loading = false;
        await this.finish();
        return;
      }
      const plain = await host.decryptor.decrypt(this.codec, frame.data, frame.kid);
      if (!plain || signal.aborted) continue;
      const ptsUs = Number(timing.ptsUs(frame) - host.originUs);
      this.fedUs = ptsUs;
      this.feed(frame, plain, ptsUs);
    }
  }

  /** `read`, tried again after a network failure (every edge failed); null once the pipeline stopped. */
  async #read<T>(read: () => Promise<T>): Promise<T | null> {
    for (let attempt = 1; ; attempt += 1) {
      try {
        return await read();
      } catch (error) {
        if (this.abort.signal.aborted) return null;
        if (attempt >= READ_ATTEMPTS || !isMediaError(error, "network", "timeout", "unavailable", "rate_limited")) {
          throw error;
        }
        this.host.logger.debug("recording read failed; retrying", { trackId: this.trackId, attempt });
        await sleep(1_000 * 2 ** (attempt - 1), this.abort.signal).catch(() => undefined);
      }
    }
  }
}

interface QueuedFrame {
  ts: number;
  frame: VideoFrame;
}

export class VideoPipeline extends Pipeline {
  readonly kind = "video";
  #decoder: VideoDecoder;
  #queue: QueuedFrame[] = [];
  #current: QueuedFrame | null = null;
  #awaitingKey = true;

  constructor(
    host: PipelineHost,
    track: { trackId: string; codec: SFrameCodec },
    startUs: number,
    settle: { required: boolean; timeoutMs: number },
  ) {
    super(host, track, startUs, "key", settle);
    this.#decoder = this.#newDecoder();
  }

  #newDecoder(): VideoDecoder {
    const decoder = new VideoDecoder({
      output: (frame) => this.#output(frame),
      error: (error) => {
        if (this.abort.signal.aborted) return;
        this.host.logger.warn("video decoder failed; waiting for the next key frame", {
          trackId: this.trackId,
          error: String(error),
        });
        this.#decoder = this.#newDecoder();
        this.#awaitingKey = true;
      },
    });
    decoder.configure({ codec: "vp8", optimizeForLatency: true });
    return decoder;
  }

  #output(frame: VideoFrame): void {
    if (this.abort.signal.aborted) {
      frame.close();
      return;
    }
    this.#queue.push({ ts: frame.timestamp, frame });
    // Frames already past (decoding forward from a key frame after a seek) are dropped as they come.
    const now = this.host.now();
    for (let second = this.#queue[1]; second && second.ts <= now; second = this.#queue[1]) {
      this.#queue.shift()?.frame.close();
    }
  }

  protected wantsMore(nowUs: number): boolean {
    return (
      this.#decoder.state === "configured" &&
      this.#queue.length + this.#decoder.decodeQueueSize < VIDEO_MAX_QUEUED &&
      this.fedUs < nowUs + VIDEO_AHEAD_US
    );
  }

  protected feed(frame: RecordFrame, plain: Uint8Array, ptsUs: number): void {
    // VP8's frame tag (RFC 6386 9.1): bit 0 clear on a key frame.
    const key = ((plain[0] ?? 1) & 0x01) === 0;
    if (frame.discontinuity && !key) this.#awaitingKey = true;
    if (this.#awaitingKey && !key) return;
    this.#awaitingKey = false;
    this.#decoder.decode(
      new EncodedVideoChunk({ type: key ? "key" : "delta", timestamp: Math.round(ptsUs), data: plain }),
    );
  }

  protected async finish(): Promise<void> {
    if (this.#decoder.state === "configured") await this.#decoder.flush().catch(() => undefined);
  }

  /** The latest decoded frame due at `nowUs`, or null. */
  present(nowUs: number): VideoFrame | null {
    for (let next = this.#queue[0]; next && next.ts <= nowUs; next = this.#queue[0]) {
      this.#current?.frame.close();
      this.#current = this.#queue.shift() ?? null;
    }
    return this.#current?.frame ?? null;
  }

  /** Whether the track is sending: it has a picture from the last 2 s. */
  ready(nowUs: number): boolean {
    this.present(nowUs);
    return this.#current !== null && nowUs - this.#current.ts <= VIDEO_STALL_US;
  }

  protected close(): void {
    if (this.#decoder.state !== "closed") this.#decoder.close();
    for (const queued of this.#queue) queued.frame.close();
    this.#queue = [];
    this.#current?.frame.close();
    this.#current = null;
  }
}

export class AudioPipeline extends Pipeline {
  readonly kind = "audio";
  readonly #decoder: AudioDecoder;
  readonly #gain: GainNode | null;
  readonly #sources = new Set<AudioBufferSourceNode>();
  /** Where the last scheduled buffer ends on the AudioContext's clock. */
  #endsAt: number | null = null;

  constructor(
    host: PipelineHost,
    track: { trackId: string; codec: SFrameCodec },
    startUs: number,
    settle: { required: boolean; timeoutMs: number },
  ) {
    super(host, track, startUs, "time", settle);
    const audio = host.audio;
    this.#gain = audio ? audio.context.createGain() : null;
    if (audio && this.#gain) this.#gain.connect(audio.destination);
    this.#decoder = new AudioDecoder({
      output: (data) => this.#output(data),
      error: (error) => {
        if (!this.abort.signal.aborted)
          host.logger.warn("audio decoder failed", { trackId: this.trackId, error: String(error) });
      },
    });
    this.#decoder.configure({ codec: "opus", sampleRate: 48_000, numberOfChannels: 2 });
  }

  protected wantsMore(nowUs: number): boolean {
    return (
      this.#decoder.state === "configured" &&
      this.#decoder.decodeQueueSize < AUDIO_MAX_QUEUED &&
      this.fedUs < nowUs + AUDIO_AHEAD_US
    );
  }

  protected feed(_frame: RecordFrame, plain: Uint8Array, ptsUs: number): void {
    this.#decoder.decode(new EncodedAudioChunk({ type: "key", timestamp: Math.round(ptsUs), data: plain }));
  }

  protected async finish(): Promise<void> {
    if (this.#decoder.state === "configured") await this.#decoder.flush().catch(() => undefined);
  }

  #output(data: AudioData): void {
    const audio = this.host.audio;
    try {
      if (this.abort.signal.aborted || !audio || !this.#gain) return;
      const { context } = audio;
      // While the page may not play sound yet, playback runs silent: audio scheduled on a stopped clock would all
      // play at once when it starts. (Paused, both clocks stand still and the audio waits.)
      if (context.state !== "running" && this.host.running()) return;
      const channels = data.numberOfChannels;
      const length = data.numberOfFrames;
      const buffer = context.createBuffer(channels, length, data.sampleRate);
      for (let channel = 0; channel < channels; channel += 1) {
        const plane = new Float32Array(length);
        data.copyTo(plane, { planeIndex: channel, format: "f32-planar" });
        buffer.copyToChannel(plane, channel);
      }
      let at = context.currentTime + (data.timestamp - this.host.now()) / 1_000_000;
      if (this.#endsAt !== null && Math.abs(at - this.#endsAt) < AUDIO_JOIN_S) at = this.#endsAt;
      let offset = 0;
      if (at < context.currentTime) {
        offset = context.currentTime - at;
        if (offset >= buffer.duration) return;
        at = context.currentTime;
      }
      const source = context.createBufferSource();
      source.buffer = buffer;
      source.connect(this.#gain);
      source.onended = () => {
        this.#sources.delete(source);
        source.disconnect();
      };
      source.start(at, offset);
      this.#sources.add(source);
      this.#endsAt = at + buffer.duration - offset;
    } finally {
      data.close();
    }
  }

  protected close(): void {
    if (this.#decoder.state !== "closed") this.#decoder.close();
    for (const source of this.#sources) {
      try {
        source.stop();
      } catch {
        // Not started yet.
      }
      source.disconnect();
    }
    this.#sources.clear();
    this.#gain?.disconnect();
  }
}
