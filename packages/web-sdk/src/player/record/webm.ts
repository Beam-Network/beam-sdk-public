/**
 * A small WebM (Matroska) muxer for one track of a recording: VP8 or Opus frames as recorded, never re-encoded.
 *
 * The file is EBML header, then one Segment: SeekHead (Info, Tracks, Cues), Info, Tracks, the Clusters and Cues.
 * Timestamps are in milliseconds. A video cluster opens at each key frame, an audio cluster every 5 s, and any cluster
 * before its blocks' 16-bit relative time would overflow. Every cluster that opens with a key frame has a cue, so
 * players can seek. The output is a list of byte arrays (headers and the frames themselves), so building a `Blob`
 * from it copies no frame.
 */

export type WebmTrack =
  | { kind: "video"; codec: "vp8"; width: number; height: number }
  | { kind: "audio"; codec: "opus"; channels: number; sampleRate: number };

export interface WebmFrame {
  /** Presentation time in microseconds from the track's start; never decreasing. */
  timestampUs: number;
  key: boolean;
  data: Uint8Array;
}

const ID = {
  EBML: 0x1a45dfa3,
  EBMLVersion: 0x4286,
  EBMLReadVersion: 0x42f7,
  EBMLMaxIDLength: 0x42f2,
  EBMLMaxSizeLength: 0x42f3,
  DocType: 0x4282,
  DocTypeVersion: 0x4287,
  DocTypeReadVersion: 0x4285,
  Segment: 0x18538067,
  SeekHead: 0x114d9b74,
  Seek: 0x4dbb,
  SeekID: 0x53ab,
  SeekPosition: 0x53ac,
  Info: 0x1549a966,
  TimestampScale: 0x2ad7b1,
  Duration: 0x4489,
  MuxingApp: 0x4d80,
  WritingApp: 0x5741,
  Tracks: 0x1654ae6b,
  TrackEntry: 0xae,
  TrackNumber: 0xd7,
  TrackUID: 0x73c5,
  TrackType: 0x83,
  FlagLacing: 0x9c,
  CodecID: 0x86,
  CodecPrivate: 0x63a2,
  SeekPreRoll: 0x56bb,
  Video: 0xe0,
  PixelWidth: 0xb0,
  PixelHeight: 0xba,
  Audio: 0xe1,
  SamplingFrequency: 0xb5,
  Channels: 0x9f,
  Cluster: 0x1f43b675,
  Timestamp: 0xe7,
  SimpleBlock: 0xa3,
  Cues: 0x1c53bb6b,
  CuePoint: 0xbb,
  CueTime: 0xb3,
  CueTrackPositions: 0xb7,
  CueTrack: 0xf7,
  CueClusterPosition: 0xf1,
} as const;

/** One millisecond per timestamp unit. */
const TIMESTAMP_SCALE_NS = 1_000_000;
const AUDIO_CLUSTER_MS = 5_000;
/** SimpleBlock times are a signed 16-bit offset from their cluster's. */
const CLUSTER_MAX_SPAN_MS = 32_000;
const OPUS_SEEK_PRE_ROLL_NS = 80_000_000;
const TRACK_NUMBER = 1;

type Parts = Uint8Array[];

function bytesOfId(id: number): Uint8Array {
  const length = id >= 0x1000000 ? 4 : id >= 0x10000 ? 3 : id >= 0x100 ? 2 : 1;
  return unsigned(id, length);
}

/** Big-endian unsigned integer in `length` bytes (minimal when omitted). */
function unsigned(value: number, length?: number): Uint8Array {
  let size = length ?? 1;
  if (length === undefined) while (size < 8 && value >= 2 ** (8 * size)) size += 1;
  const out = new Uint8Array(size);
  let rest = value;
  for (let index = size - 1; index >= 0; index -= 1) {
    out[index] = rest % 256;
    rest = Math.floor(rest / 256);
  }
  return out;
}

/** An EBML variable-size integer (element sizes), minimal unless `length` is given. */
export function vint(value: number, length?: number): Uint8Array {
  let size = length ?? 1;
  if (length === undefined) while (size < 8 && value >= 2 ** (7 * size) - 1) size += 1;
  if (value >= 2 ** (7 * size) - 1) throw new RangeError("webm: element too large");
  const out = unsigned(value, size);
  out[0] = (out[0] ?? 0) | (0x80 >> (size - 1));
  return out;
}

function lengthOf(parts: Parts): number {
  return parts.reduce((total, part) => total + part.length, 0);
}

function element(id: number, parts: Parts, sizeLength?: number): Parts {
  return [bytesOfId(id), vint(lengthOf(parts), sizeLength), ...parts];
}

function uintElement(id: number, value: number, length?: number): Parts {
  return element(id, [unsigned(value, length)]);
}

function floatElement(id: number, value: number): Parts {
  const out = new Uint8Array(8);
  new DataView(out.buffer).setFloat64(0, value);
  return element(id, [out]);
}

function stringElement(id: number, value: string): Parts {
  return element(id, [new TextEncoder().encode(value)]);
}

/** The Opus identification header (RFC 7845 5.1), the track's CodecPrivate: no pre-skip, mapping family 0. */
function opusHead(channels: number, sampleRate: number): Uint8Array {
  const out = new Uint8Array(19);
  out.set(new TextEncoder().encode("OpusHead"));
  const view = new DataView(out.buffer);
  view.setUint8(8, 1);
  view.setUint8(9, channels);
  view.setUint16(10, 0, true);
  view.setUint32(12, sampleRate, true);
  view.setInt16(16, 0, true);
  view.setUint8(18, 0);
  return out;
}

function trackEntry(track: WebmTrack): Parts {
  const common = [
    ...uintElement(ID.TrackNumber, TRACK_NUMBER),
    ...uintElement(ID.TrackUID, TRACK_NUMBER),
    ...uintElement(ID.FlagLacing, 0),
  ];
  if (track.kind === "video") {
    return element(ID.TrackEntry, [
      ...common,
      ...uintElement(ID.TrackType, 1),
      ...stringElement(ID.CodecID, "V_VP8"),
      ...element(ID.Video, [...uintElement(ID.PixelWidth, track.width), ...uintElement(ID.PixelHeight, track.height)]),
    ]);
  }
  return element(ID.TrackEntry, [
    ...common,
    ...uintElement(ID.TrackType, 2),
    ...stringElement(ID.CodecID, "A_OPUS"),
    ...element(ID.CodecPrivate, [opusHead(track.channels, track.sampleRate)]),
    ...uintElement(ID.SeekPreRoll, OPUS_SEEK_PRE_ROLL_NS),
    ...element(ID.Audio, [
      ...floatElement(ID.SamplingFrequency, track.sampleRate),
      ...uintElement(ID.Channels, track.channels),
    ]),
  ]);
}

interface Cluster {
  timeMs: number;
  parts: Parts;
  /** Whether the cluster opens with a key frame (it gets a cue). */
  cue: boolean;
}

function clusters(track: WebmTrack, frames: readonly WebmFrame[]): { clusters: Cluster[]; durationMs: number } {
  const out: Cluster[] = [];
  let current: { timeMs: number; blocks: Parts; cue: boolean } | null = null;
  let lastMs = 0;
  const close = (): void => {
    if (!current) return;
    const parts = element(ID.Cluster, [...uintElement(ID.Timestamp, current.timeMs), ...current.blocks]);
    out.push({ timeMs: current.timeMs, parts, cue: current.cue });
  };
  for (const frame of frames) {
    const timeMs = Math.max(lastMs, Math.round(frame.timestampUs / 1000));
    lastMs = timeMs;
    if (
      !current ||
      timeMs - current.timeMs >= CLUSTER_MAX_SPAN_MS ||
      (track.kind === "video" ? frame.key : timeMs - current.timeMs >= AUDIO_CLUSTER_MS)
    ) {
      close();
      current = { timeMs, blocks: [], cue: track.kind === "audio" || frame.key };
    }
    const header = new Uint8Array(4);
    const view = new DataView(header.buffer);
    view.setUint8(0, 0x80 | TRACK_NUMBER);
    view.setInt16(1, timeMs - current.timeMs);
    view.setUint8(3, frame.key ? 0x80 : 0x00);
    current.blocks.push(...element(ID.SimpleBlock, [header, frame.data]));
  }
  close();
  const step = track.kind === "audio" ? 20 : 33;
  return { clusters: out, durationMs: frames.length === 0 ? 0 : lastMs + step };
}

/** A WebM file of one track, as the byte arrays to concatenate (`new Blob(parts)`). */
export function muxWebM(track: WebmTrack, frames: readonly WebmFrame[], writingApp = "beam-web-sdk"): Uint8Array[] {
  const header = element(ID.EBML, [
    ...uintElement(ID.EBMLVersion, 1),
    ...uintElement(ID.EBMLReadVersion, 1),
    ...uintElement(ID.EBMLMaxIDLength, 4),
    ...uintElement(ID.EBMLMaxSizeLength, 8),
    ...stringElement(ID.DocType, "webm"),
    ...uintElement(ID.DocTypeVersion, 4),
    ...uintElement(ID.DocTypeReadVersion, 2),
  ]);
  const built = clusters(track, frames);
  const info = element(ID.Info, [
    ...uintElement(ID.TimestampScale, TIMESTAMP_SCALE_NS),
    ...floatElement(ID.Duration, built.durationMs),
    ...stringElement(ID.MuxingApp, writingApp),
    ...stringElement(ID.WritingApp, writingApp),
  ]);
  const tracks = element(ID.Tracks, trackEntry(track));
  // SeekPositions are written on 8 bytes, so the SeekHead's size does not depend on them.
  const seekHead = (positions: { id: number; position: number }[]): Parts =>
    element(
      ID.SeekHead,
      positions.flatMap(({ id, position }) =>
        element(ID.Seek, [...element(ID.SeekID, [bytesOfId(id)]), ...uintElement(ID.SeekPosition, position, 8)]),
      ),
    );
  const seekHeadLength = lengthOf(seekHead([ID.Info, ID.Tracks, ID.Cues].map((id) => ({ id, position: 0 }))));
  const infoAt = seekHeadLength;
  const tracksAt = infoAt + lengthOf(info);
  let offset = tracksAt + lengthOf(tracks);
  const cuePoints: Parts = [];
  for (const cluster of built.clusters) {
    if (cluster.cue) {
      cuePoints.push(
        ...element(ID.CuePoint, [
          ...uintElement(ID.CueTime, cluster.timeMs),
          ...element(ID.CueTrackPositions, [
            ...uintElement(ID.CueTrack, TRACK_NUMBER),
            ...uintElement(ID.CueClusterPosition, offset),
          ]),
        ]),
      );
    }
    offset += lengthOf(cluster.parts);
  }
  const cuesAt = offset;
  const cues = element(ID.Cues, cuePoints);
  const body: Parts = [
    ...seekHead([
      { id: ID.Info, position: infoAt },
      { id: ID.Tracks, position: tracksAt },
      { id: ID.Cues, position: cuesAt },
    ]),
    ...info,
    ...tracks,
    ...built.clusters.flatMap((cluster) => cluster.parts),
    ...cues,
  ];
  return [...header, ...element(ID.Segment, body, 8)];
}

/** Width and height of a VP8 key frame (RFC 6386 9.1), or null for another frame. */
export function vp8KeyFrameSize(frame: Uint8Array): { width: number; height: number } | null {
  if (frame.length < 10 || ((frame[0] ?? 1) & 0x01) !== 0) return null;
  if (frame[3] !== 0x9d || frame[4] !== 0x01 || frame[5] !== 0x2a) return null;
  const width = ((frame[6] ?? 0) | ((frame[7] ?? 0) << 8)) & 0x3fff;
  const height = ((frame[8] ?? 0) | ((frame[9] ?? 0) << 8)) & 0x3fff;
  return width > 0 && height > 0 ? { width, height } : null;
}

/** Whether an Opus packet's TOC byte (RFC 6716 3.1) says stereo. */
export function opusStereo(packet: Uint8Array): boolean {
  return (((packet[0] ?? 0) >> 2) & 0x01) === 1;
}
