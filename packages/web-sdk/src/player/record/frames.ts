/**
 * A track's frames across a recording's generations (docs/media-delivery.md 9.14).
 *
 * Generations overlap by up to the handover, so a frame can be stored twice, by two record nodes. A track's reader
 * merges its generations' chunks in order of `at_us` and keeps a frame only when its SFrame counter is above the last
 * one kept for its KID: the second copy of a frame (same KID and counter) is dropped, and so is a frame that arrives
 * after a later one of the same sender, which a decoder could not use. That stitches generations without gaps.
 *
 * Seeking finds the chunk holding a moment by its frames' times (each chunk holds up to 10 s), and for video goes back
 * to the last key frame at or before it, so decoding starts there and runs forward.
 */

import { SFRAME_CHUNK_FLAG_DISCONTINUITY, SFRAME_CHUNK_FLAG_KEY_FRAME } from "../../media/contracts/record.js";
import type { SFrameChunkRecord } from "../../media/contracts/record.js";
import { decodeSFrameHeader, sframeClearPrefixLength } from "../../media/contracts/sframe.js";
import type { SFrameCodec } from "../../media/contracts/sframe.js";

/** One frame as stored: still SFrame-protected. */
export interface RecordFrame {
  /** When the record node received it (unix µs). */
  atUs: bigint;
  rtpTimestamp: number;
  layer: number;
  key: boolean;
  /** The first frame after a gap in the track or a layer switch. */
  discontinuity: boolean;
  kid: bigint;
  ctr: bigint;
  /** The protected frame: clear prefix, SFrame header, ciphertext and tag. */
  data: Uint8Array;
}

/** Reads a generation's chunks; the player's is the CDN's (RecordSource), tests give their own. */
export interface ChunkReader {
  chunk(generation: number, trackId: string, chunk: number, signal?: AbortSignal): Promise<SFrameChunkRecord[]>;
}

/** What a track reader needs to know of a generation. */
export interface GenerationSpan {
  generation: number;
  startUs: bigint;
  endUs: bigint;
  /** Chunk counts by track id. */
  tracks: ReadonlyMap<string, number>;
}

/** How far a generation's frames may fall outside its `recording.json` times (clocks, handover). */
export const GENERATION_SLACK_US = 5_000_000n;
/** Chunks before the one holding a moment that a seek searches for a key frame. */
const KEY_FRAME_SEARCH_CHUNKS = 3;
/** The usual span of a chunk, for a first guess at the one holding a moment. */
const CHUNK_SPAN_US = 10_000_000n;

/** Where a generation's reader stands: the next record is `chunk`'s `index`th. */
interface Position {
  chunk: number;
  index: number;
}

/** One generation's chunks of a track, read forward. */
class GenerationReader {
  readonly #source: ChunkReader;
  readonly generation: number;
  readonly #trackId: string;
  readonly #chunks: number;
  #position: Position;

  constructor(source: ChunkReader, generation: number, trackId: string, chunks: number, position: Position) {
    this.#source = source;
    this.generation = generation;
    this.#trackId = trackId;
    this.#chunks = chunks;
    this.#position = position;
  }

  async peek(signal?: AbortSignal): Promise<SFrameChunkRecord | null> {
    while (this.#position.chunk < this.#chunks) {
      const records = await this.#source.chunk(this.generation, this.#trackId, this.#position.chunk, signal);
      if (this.#position.index === 0 && this.#position.chunk + 1 < this.#chunks) {
        // Read ahead: the next chunk is fetched while this one is decoded.
        this.#source.chunk(this.generation, this.#trackId, this.#position.chunk + 1, signal).catch(() => undefined);
      }
      const record = records[this.#position.index];
      if (record) return record;
      this.#position = { chunk: this.#position.chunk + 1, index: 0 };
    }
    return null;
  }

  advance(): void {
    this.#position = { chunk: this.#position.chunk, index: this.#position.index + 1 };
  }
}

/** The largest chunk whose first frame is at or before `atUs` (0 when none is). */
async function chunkHolding(
  source: ChunkReader,
  span: GenerationSpan,
  trackId: string,
  chunks: number,
  atUs: bigint,
  signal?: AbortSignal,
): Promise<number> {
  const first = async (chunk: number): Promise<bigint | null> =>
    (await source.chunk(span.generation, trackId, chunk, signal))[0]?.at_us ?? null;
  let low = 0;
  let high = chunks - 1;
  // A first guess from the generation's start and the usual chunk span, then halving.
  let guess = atUs > span.startUs ? Number((atUs - span.startUs) / CHUNK_SPAN_US) : 0;
  while (low < high) {
    const middle = Math.min(high, Math.max(low + 1, guess));
    const at = await first(middle);
    if (at !== null && at <= atUs) {
      low = middle;
      const records = await source.chunk(span.generation, trackId, middle, signal);
      const last = records.at(-1)?.at_us;
      // The chunk holds the moment: the next one starts after it.
      if (last !== undefined && last >= atUs) break;
    } else {
      high = middle - 1;
    }
    guess = Math.ceil((low + high) / 2);
  }
  return low;
}

/** The first record at or after `atUs` in a generation. */
async function positionAt(
  source: ChunkReader,
  span: GenerationSpan,
  trackId: string,
  chunks: number,
  atUs: bigint,
  signal?: AbortSignal,
): Promise<Position> {
  const chunk = await chunkHolding(source, span, trackId, chunks, atUs, signal);
  const records = await source.chunk(span.generation, trackId, chunk, signal);
  const index = records.findIndex((record) => record.at_us >= atUs);
  return index < 0 ? { chunk: chunk + 1, index: 0 } : { chunk, index };
}

/** The last key frame at or before `atUs` in a generation (searching a few chunks back), or null. */
async function keyFrameBefore(
  source: ChunkReader,
  span: GenerationSpan,
  trackId: string,
  chunks: number,
  atUs: bigint,
  signal?: AbortSignal,
): Promise<{ position: Position; atUs: bigint } | null> {
  const holding = await chunkHolding(source, span, trackId, chunks, atUs, signal);
  for (let chunk = holding; chunk >= 0 && chunk > holding - KEY_FRAME_SEARCH_CHUNKS; chunk -= 1) {
    const records = await source.chunk(span.generation, trackId, chunk, signal);
    for (let index = records.length - 1; index >= 0; index -= 1) {
      const record = records[index];
      if (record && record.at_us <= atUs && (record.flags & SFRAME_CHUNK_FLAG_KEY_FRAME) !== 0) {
        return { position: { chunk, index }, atUs: record.at_us };
      }
    }
  }
  return null;
}

/** A generation not opened yet: it starts after what has been read so far. */
interface LaterGeneration {
  span: GenerationSpan;
  chunks: number;
}

/**
 * A track's frames from a moment on, every generation merged: in order of `at_us`, each frame once, each sender's
 * counters increasing.
 */
export class TrackFrames {
  readonly #source: ChunkReader;
  readonly #trackId: string;
  readonly #codec: SFrameCodec;
  readonly #readers: GenerationReader[];
  readonly #later: LaterGeneration[];
  readonly #lastCounter = new Map<bigint, bigint>();
  /** Frames dropped as repeats or out of order. */
  repeats = 0;

  private constructor(
    source: ChunkReader,
    trackId: string,
    codec: SFrameCodec,
    readers: GenerationReader[],
    later: LaterGeneration[],
  ) {
    this.#source = source;
    this.#trackId = trackId;
    this.#codec = codec;
    this.#readers = readers;
    this.#later = later;
  }

  /**
   * Opens a track's frames at `atUs`: from the first frame at or after it (`"time"`, audio), or from the last key
   * frame at or before it (`"key"`, video; the first frame at or after it when none is found).
   */
  static async open(
    source: ChunkReader,
    spans: readonly GenerationSpan[],
    track: { trackId: string; codec: SFrameCodec },
    atUs: bigint,
    mode: "time" | "key",
    signal?: AbortSignal,
  ): Promise<TrackFrames> {
    const holding = spans
      .filter((span) => span.tracks.has(track.trackId))
      .sort((left, right) => left.generation - right.generation)
      .map((span) => ({ span, chunks: span.tracks.get(track.trackId) ?? 0 }))
      .filter((entry) => entry.chunks > 0);
    // Video starts at the latest key frame at or before the moment that any generation holding it stored.
    let key: { generation: number; position: Position; atUs: bigint } | null = null;
    if (mode === "key") {
      for (const { span, chunks } of holding) {
        if (span.startUs - GENERATION_SLACK_US > atUs || span.endUs + GENERATION_SLACK_US < atUs) continue;
        const found = await keyFrameBefore(source, span, track.trackId, chunks, atUs, signal);
        if (found && (!key || found.atUs > key.atUs)) key = { generation: span.generation, ...found };
      }
    }
    const start = key?.atUs ?? atUs;
    const readers: GenerationReader[] = [];
    const later: LaterGeneration[] = [];
    for (const { span, chunks } of holding) {
      if (span.endUs + GENERATION_SLACK_US < start) continue;
      if (span.startUs - GENERATION_SLACK_US > start) {
        later.push({ span, chunks });
        continue;
      }
      const position =
        key && key.generation === span.generation
          ? key.position
          : await positionAt(source, span, track.trackId, chunks, start, signal);
      readers.push(new GenerationReader(source, span.generation, track.trackId, chunks, position));
    }
    return new TrackFrames(source, track.trackId, track.codec, readers, later);
  }

  /** The next frame, or null at the end of the track. */
  async next(signal?: AbortSignal): Promise<RecordFrame | null> {
    for (;;) {
      let best: { reader: GenerationReader; record: SFrameChunkRecord } | null = null;
      for (const reader of this.#readers) {
        const record = await reader.peek(signal);
        if (record && (!best || record.at_us < best.record.at_us)) best = { reader, record };
      }
      // A later generation joins once the merge reaches its start.
      const next = this.#later[0];
      if (next && (!best || next.span.startUs - GENERATION_SLACK_US <= best.record.at_us)) {
        this.#later.shift();
        this.#readers.push(
          new GenerationReader(this.#source, next.span.generation, this.#trackId, next.chunks, { chunk: 0, index: 0 }),
        );
        continue;
      }
      if (!best) return null;
      best.reader.advance();
      const frame = this.#frameOf(best.record);
      if (!frame) continue;
      const last = this.#lastCounter.get(frame.kid);
      if (last !== undefined && frame.ctr <= last) {
        this.repeats += 1;
        continue;
      }
      this.#lastCounter.set(frame.kid, frame.ctr);
      return frame;
    }
  }

  /** The stored record with its SFrame KID and counter, or null when its header does not parse. */
  #frameOf(record: SFrameChunkRecord): RecordFrame | null {
    try {
      const prefix = sframeClearPrefixLength(this.#codec, record.frame);
      const { kid, ctr } = decodeSFrameHeader(record.frame.subarray(prefix));
      return {
        atUs: record.at_us,
        rtpTimestamp: record.rtp_timestamp,
        layer: record.layer,
        key: (record.flags & SFRAME_CHUNK_FLAG_KEY_FRAME) !== 0,
        discontinuity: (record.flags & SFRAME_CHUNK_FLAG_DISCONTINUITY) !== 0,
        kid,
        ctr,
        data: record.frame,
      };
    } catch {
      return null;
    }
  }
}

/** RTP clock rates of the two codecs of an e2ee session. */
export const RTP_CLOCK_RATE: Record<SFrameCodec, number> = { opus: 48_000, vp8: 90_000 };
/** How far RTP time may drift from the record node's receive time before the timing starts over from the latter. */
const RTP_DRIFT_LIMIT_US = 250_000n;

/**
 * Presentation times of a track's frames: RTP time (exact spacing) anchored on the record node's receive time, and
 * anchored again after a gap, a layer switch, a generation's handover or a drift past 250 ms.
 */
export class FrameTiming {
  readonly #rate: number;
  #anchor: { atUs: bigint; rtp: number } | null = null;
  #last: bigint | null = null;

  constructor(codec: SFrameCodec) {
    this.#rate = RTP_CLOCK_RATE[codec];
  }

  ptsUs(frame: Pick<RecordFrame, "atUs" | "rtpTimestamp" | "discontinuity">): bigint {
    let pts: bigint | null = null;
    if (this.#anchor && !frame.discontinuity) {
      let ticks = (frame.rtpTimestamp - this.#anchor.rtp) >>> 0;
      if (ticks >= 2 ** 31) ticks -= 2 ** 32;
      pts = this.#anchor.atUs + BigInt(Math.round((ticks * 1_000_000) / this.#rate));
      const drift = pts > frame.atUs ? pts - frame.atUs : frame.atUs - pts;
      if (drift > RTP_DRIFT_LIMIT_US) pts = null;
    }
    if (pts === null) {
      this.#anchor = { atUs: frame.atUs, rtp: frame.rtpTimestamp };
      pts = frame.atUs;
    }
    if (this.#last !== null && pts < this.#last) pts = this.#last;
    this.#last = pts;
    return pts;
  }
}
