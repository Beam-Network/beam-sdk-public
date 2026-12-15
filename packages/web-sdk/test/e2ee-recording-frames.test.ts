import { describe, expect, it } from "vitest";

import { fromHex, hex } from "../src/media/contracts/encoding.js";
import { encodeSFrameChunk, parseSFrameChunk } from "../src/media/contracts/record.js";
import type { SFrameChunkRecord } from "../src/media/contracts/record.js";
import { FrameTiming, TrackFrames } from "../src/player/record/frames.js";
import type { ChunkReader, GenerationSpan, RecordFrame } from "../src/player/record/frames.js";
import { newSender, opusPacket, protectFrames, recordVectors, T0, vp8Delta, vp8Key } from "./record-world.js";

const KEY = fromHex("000102030405060708090a0b0c0d0e0f");
const MS = 1_000n;

/** Chunks by generation and track, counting reads. */
class MemoryChunks implements ChunkReader {
  readonly chunks = new Map<string, SFrameChunkRecord[]>();
  readonly read = new Set<string>();

  set(generation: number, trackId: string, chunk: number, records: SFrameChunkRecord[]): void {
    // Through the wire format, as a player gets them.
    const parsed = parseSFrameChunk(encodeSFrameChunk(records));
    if (!parsed) throw new Error("fixture chunk does not parse");
    this.chunks.set(`${generation}/${trackId}/${chunk}`, parsed);
  }

  async chunk(generation: number, trackId: string, chunk: number): Promise<SFrameChunkRecord[]> {
    this.read.add(`${generation}/${trackId}/${chunk}`);
    const records = this.chunks.get(`${generation}/${trackId}/${chunk}`);
    if (!records) throw new Error(`no chunk ${generation}/${trackId}/${chunk}`);
    return records;
  }
}

async function readAll(frames: TrackFrames): Promise<RecordFrame[]> {
  const out: RecordFrame[] = [];
  for (let frame = await frames.next(); frame; frame = await frames.next()) out.push(frame);
  return out;
}

describe("SFrame chunks", () => {
  it("parse as the vectors say", () => {
    for (const vector of recordVectors.chunks.valid) {
      const records = parseSFrameChunk(fromHex(vector.chunk));
      expect(records, vector.name).not.toBeNull();
      expect(hex(encodeSFrameChunk(records ?? [])), vector.name).toBe(vector.chunk);
    }
    for (const vector of recordVectors.chunks.invalid) {
      expect(parseSFrameChunk(fromHex(vector.chunk)), vector.name).toBeNull();
    }
  });
});

describe("a track's frames across generations", () => {
  /** 30 fps video, a key frame every 10 frames, from `from` (frame number). */
  async function video(sender = newSender("vp8"), from = 0, count = 30, skewUs = 0n) {
    return protectFrames(
      sender,
      1,
      KEY,
      Array.from({ length: count }, (_, offset) => {
        const index = from + offset;
        return {
          atUs: T0 + BigInt(index) * 33_333n + skewUs,
          rtp: index * 3_000,
          plain: index % 10 === 0 ? vp8Key() : vp8Delta(),
          key: index % 10 === 0,
        };
      }),
    );
  }

  it("stitches overlapping generations: each frame once, in order", async () => {
    // One sender: generation 2 stored frames 20-49 too (its clock 3 ms ahead); generation 1 stored 0-29.
    const sender = newSender("vp8");
    const all = await video(sender, 0, 50);
    const chunks = new MemoryChunks();
    chunks.set(1, "t_cam", 0, all.slice(0, 15));
    chunks.set(1, "t_cam", 1, all.slice(15, 30));
    chunks.set(
      2,
      "t_cam",
      0,
      all.slice(20, 50).map((record) => ({ ...record, at_us: record.at_us + 3n * MS })),
    );
    const spans: GenerationSpan[] = [
      { generation: 1, startUs: T0, endUs: T0 + 1_000n * MS, tracks: new Map([["t_cam", 2]]) },
      { generation: 2, startUs: T0 + 666n * MS, endUs: T0 + 1_700n * MS, tracks: new Map([["t_cam", 1]]) },
    ];
    const frames = await TrackFrames.open(chunks, spans, { trackId: "t_cam", codec: "vp8" }, T0, "time");
    const read = await readAll(frames);
    expect(read.map((frame) => Number(frame.ctr))).toEqual(Array.from({ length: 50 }, (_, index) => index));
    expect(frames.repeats).toBe(10);
    // Frames are as stored: still protected.
    expect(read[0]?.data).toEqual(all[0]?.frame);
  });

  it("drops a sender's frame that comes after a later one", async () => {
    const sender = newSender("opus");
    const records = await protectFrames(
      sender,
      1,
      KEY,
      [0, 1, 2, 3].map((index) => ({ atUs: T0 + BigInt(index) * 20n * MS, rtp: index * 960, plain: opusPacket() })),
    );
    const chunks = new MemoryChunks();
    // Generation 2's copy of frame 1 arrives (by its clock) after frame 2 of generation 1.
    chunks.set(1, "t_mic", 0, [records[0], records[2], records[3]] as SFrameChunkRecord[]);
    chunks.set(2, "t_mic", 0, [{ ...(records[1] as SFrameChunkRecord), at_us: T0 + 50n * MS }]);
    const spans: GenerationSpan[] = [
      { generation: 1, startUs: T0, endUs: T0 + 100n * MS, tracks: new Map([["t_mic", 1]]) },
      { generation: 2, startUs: T0, endUs: T0 + 100n * MS, tracks: new Map([["t_mic", 1]]) },
    ];
    const read = await readAll(await TrackFrames.open(chunks, spans, { trackId: "t_mic", codec: "opus" }, T0, "time"));
    expect(read.map((frame) => Number(frame.ctr))).toEqual([0, 2, 3]);
  });

  it("seeks video to the last key frame before the moment, and audio to the moment", async () => {
    const chunks = new MemoryChunks();
    const frames = await video(newSender("vp8"), 0, 60);
    chunks.set(1, "t_cam", 0, frames.slice(0, 20));
    chunks.set(1, "t_cam", 1, frames.slice(20, 40));
    chunks.set(1, "t_cam", 2, frames.slice(40, 60));
    const spans: GenerationSpan[] = [
      { generation: 1, startUs: T0, endUs: T0 + 2_000n * MS, tracks: new Map([["t_cam", 3]]) },
    ];
    // Frame 47 is at 1.567 s: its key frame is 40, the first of chunk 2.
    const at = T0 + 47n * 33_333n;
    const keyed = await TrackFrames.open(chunks, spans, { trackId: "t_cam", codec: "vp8" }, at, "key");
    const first = await keyed.next();
    expect(Number(first?.ctr)).toBe(40);
    expect(first?.key).toBe(true);
    const timed = await TrackFrames.open(chunks, spans, { trackId: "t_cam", codec: "vp8" }, at, "time");
    expect(Number((await timed.next())?.ctr)).toBe(47);
    // A key frame in an earlier chunk: frame 25's is 20, the first of chunk 1; 9's is in chunk 0.
    const back = await TrackFrames.open(chunks, spans, { trackId: "t_cam", codec: "vp8" }, T0 + 9n * 33_333n, "key");
    expect(Number((await back.next())?.ctr)).toBe(0);
  });

  it("opens a later generation only once the merge reaches it", async () => {
    const sender = newSender("opus");
    const records = await protectFrames(
      sender,
      1,
      KEY,
      Array.from({ length: 4 }, (_, index) => ({
        atUs: T0 + BigInt(index) * 20_000n * MS,
        rtp: index * 960,
        plain: opusPacket(),
      })),
    );
    const chunks = new MemoryChunks();
    chunks.set(1, "t_mic", 0, records.slice(0, 2));
    chunks.set(2, "t_mic", 0, records.slice(2));
    const spans: GenerationSpan[] = [
      { generation: 1, startUs: T0, endUs: T0 + 30_000n * MS, tracks: new Map([["t_mic", 1]]) },
      { generation: 2, startUs: T0 + 35_000n * MS, endUs: T0 + 70_000n * MS, tracks: new Map([["t_mic", 1]]) },
    ];
    const frames = await TrackFrames.open(chunks, spans, { trackId: "t_mic", codec: "opus" }, T0, "time");
    await frames.next();
    expect(chunks.read.has("2/t_mic/0")).toBe(false);
    expect((await readAll(frames)).map((frame) => Number(frame.ctr))).toEqual([1, 2, 3]);
  });
});

describe("frame timing", () => {
  const frame = (atMs: number, rtp: number, discontinuity = false) => ({
    atUs: T0 + BigInt(atMs) * MS,
    rtpTimestamp: rtp,
    discontinuity,
  });

  it("spaces frames by RTP time from the first receive time", () => {
    const timing = new FrameTiming("opus");
    expect(timing.ptsUs(frame(0, 1_000))).toBe(T0);
    // Received with 7 ms of jitter: played exactly 20 ms after.
    expect(timing.ptsUs(frame(27, 1_960))).toBe(T0 + 20n * MS);
    expect(timing.ptsUs(frame(40, 2_920))).toBe(T0 + 40n * MS);
  });

  it("follows RTP across its 32-bit wrap", () => {
    const timing = new FrameTiming("vp8");
    timing.ptsUs(frame(0, 0xffff_f800));
    expect(timing.ptsUs(frame(33, 0x0000_03b8))).toBe(T0 + 33_333n);
  });

  it("starts over from the receive time after a gap, a switch or a drift past 250 ms", () => {
    const timing = new FrameTiming("opus");
    timing.ptsUs(frame(0, 0));
    expect(timing.ptsUs(frame(5_000, 960, true))).toBe(T0 + 5_000n * MS);
    // RTP says 20 ms later, the node received it 400 ms later (a new rtp base): the receive time wins.
    expect(timing.ptsUs(frame(5_400, 1_920))).toBe(T0 + 5_400n * MS);
    // Never backwards.
    expect(timing.ptsUs(frame(5_390, 1_920 - 960))).toBe(T0 + 5_400n * MS);
  });
});
