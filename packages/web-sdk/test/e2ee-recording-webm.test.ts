import { describe, expect, it } from "vitest";

import { muxWebM, opusStereo, vint, vp8KeyFrameSize } from "../src/player/record/webm.js";
import type { WebmFrame } from "../src/player/record/webm.js";
import { opusPacket, vp8Delta, vp8Key } from "./record-world.js";

interface Element {
  id: number;
  /** Offset of the element's first byte, and of its data. */
  at: number;
  dataAt: number;
  size: number;
  children: Element[];
}

const MASTERS = new Set([
  0x1a45dfa3, 0x18538067, 0x114d9b74, 0x4dbb, 0x1549a966, 0x1654ae6b, 0xae, 0xe0, 0xe1, 0x1f43b675, 0x1c53bb6b, 0xbb,
  0xb7,
]);

function readVint(bytes: Uint8Array, at: number, keepMarker: boolean): { value: number; length: number } {
  const first = bytes[at] ?? 0;
  let length = 1;
  while (length <= 8 && (first & (0x80 >> (length - 1))) === 0) length += 1;
  let value = keepMarker ? first : first & (0xff >> length);
  for (let index = 1; index < length; index += 1) value = value * 256 + (bytes[at + index] ?? 0);
  return { value, length };
}

/** A minimal EBML reader: every element, masters read into children. */
function parse(bytes: Uint8Array, from = 0, to = bytes.length): Element[] {
  const out: Element[] = [];
  for (let at = from; at < to;) {
    const id = readVint(bytes, at, true);
    const size = readVint(bytes, at + id.length, false);
    const dataAt = at + id.length + size.length;
    const element: Element = { id: id.value, at, dataAt, size: size.value, children: [] };
    if (MASTERS.has(id.value)) element.children = parse(bytes, dataAt, dataAt + size.value);
    out.push(element);
    at = dataAt + size.value;
  }
  expect(out.at(-1) ? (out.at(-1) as Element).dataAt + (out.at(-1) as Element).size : to).toBe(to);
  return out;
}

const child = (element: Element | undefined, id: number): Element | undefined =>
  element?.children.find((candidate) => candidate.id === id);
const all = (element: Element | undefined, id: number): Element[] =>
  element?.children.filter((candidate) => candidate.id === id) ?? [];
const uint = (bytes: Uint8Array, element: Element | undefined): number =>
  element
    ? [...bytes.subarray(element.dataAt, element.dataAt + element.size)].reduce((value, byte) => value * 256 + byte, 0)
    : NaN;
const text = (bytes: Uint8Array, element: Element | undefined): string =>
  element ? new TextDecoder().decode(bytes.subarray(element.dataAt, element.dataAt + element.size)) : "";

function concat(parts: Uint8Array[]): Uint8Array {
  const out = new Uint8Array(parts.reduce((total, part) => total + part.length, 0));
  let offset = 0;
  for (const part of parts) {
    out.set(part, offset);
    offset += part.length;
  }
  return out;
}

describe("WebM export", () => {
  it("writes a seekable VP8 track: clusters at key frames, cues pointing at them, frames as recorded", () => {
    const frames: WebmFrame[] = Array.from({ length: 90 }, (_, index) => ({
      timestampUs: index * 33_333,
      key: index % 30 === 0,
      data: index % 30 === 0 ? vp8Key(4 + index) : vp8Delta(4 + index),
    }));
    const bytes = concat(muxWebM({ kind: "video", codec: "vp8", width: 640, height: 360 }, frames));
    const [ebml, segment] = parse(bytes);
    expect(text(bytes, child(ebml, 0x4282))).toBe("webm");
    expect(segment?.id).toBe(0x18538067);
    const segmentData = segment?.dataAt ?? 0;
    const entry = child(child(segment, 0x1654ae6b), 0xae);
    expect(text(bytes, child(entry, 0x86))).toBe("V_VP8");
    expect(uint(bytes, child(child(entry, 0xe0), 0xb0))).toBe(640);
    expect(uint(bytes, child(child(entry, 0xe0), 0xba))).toBe(360);
    expect(uint(bytes, child(child(segment, 0x1549a966), 0x2ad7b1))).toBe(1_000_000);

    const clusters = all(segment, 0x1f43b675);
    expect(clusters.map((cluster) => uint(bytes, child(cluster, 0xe7)))).toEqual([0, 1000, 2000]);
    const blocks = clusters.flatMap((cluster) => all(cluster, 0xa3).map((block) => ({ cluster, block })));
    expect(blocks).toHaveLength(90);
    blocks.forEach(({ cluster, block }, index) => {
      const view = new DataView(bytes.buffer, block.dataAt, 4);
      expect(view.getUint8(0)).toBe(0x81);
      expect(uint(bytes, child(cluster, 0xe7)) + view.getInt16(1)).toBe(Math.round((index * 33_333) / 1000));
      expect(view.getUint8(3) === 0x80).toBe(index % 30 === 0);
      expect(bytes.subarray(block.dataAt + 4, block.dataAt + block.size)).toEqual(frames[index]?.data);
    });

    // The SeekHead and the cues point at their elements, from the segment's data.
    const seeks = all(child(segment, 0x114d9b74), 0x4dbb).map((seek) => ({
      id: uint(bytes, child(seek, 0x53ab)),
      position: uint(bytes, child(seek, 0x53ac)),
    }));
    for (const seek of seeks) expect(readVint(bytes, segmentData + seek.position, true).value).toBe(seek.id);
    expect(seeks.map((seek) => seek.id)).toEqual([0x1549a966, 0x1654ae6b, 0x1c53bb6b]);
    const cues = all(child(segment, 0x1c53bb6b), 0xbb);
    expect(cues.map((cue) => uint(bytes, child(cue, 0xb3)))).toEqual([0, 1000, 2000]);
    for (const cue of cues) {
      const position = uint(bytes, child(child(cue, 0xb7), 0xf1));
      expect(readVint(bytes, segmentData + position, true).value).toBe(0x1f43b675);
    }
  });

  it("writes an Opus track with its OpusHead and 5 s clusters", () => {
    const frames: WebmFrame[] = Array.from({ length: 600 }, (_, index) => ({
      timestampUs: index * 20_000,
      key: true,
      data: opusPacket(),
    }));
    const bytes = concat(muxWebM({ kind: "audio", codec: "opus", channels: 2, sampleRate: 48_000 }, frames));
    const [, segment] = parse(bytes);
    const entry = child(child(segment, 0x1654ae6b), 0xae);
    expect(text(bytes, child(entry, 0x86))).toBe("A_OPUS");
    const head = child(entry, 0x63a2);
    expect(text(bytes, head).slice(0, 8)).toBe("OpusHead");
    expect(bytes[(head?.dataAt ?? 0) + 9]).toBe(2);
    expect(uint(bytes, child(child(entry, 0xe1), 0x9f))).toBe(2);
    expect(all(segment, 0x1f43b675).map((cluster) => uint(bytes, child(cluster, 0xe7)))).toEqual([0, 5000, 10_000]);
  });

  it("encodes sizes and reads frame headers", () => {
    expect([...vint(0)]).toEqual([0x80]);
    expect([...vint(126)]).toEqual([0xfe]);
    expect([...vint(127)]).toEqual([0x40, 0x7f]);
    expect([...vint(5, 8)]).toEqual([0x01, 0, 0, 0, 0, 0, 0, 5]);
    expect(vp8KeyFrameSize(vp8Key(4, 1280, 720))).toEqual({ width: 1280, height: 720 });
    expect(vp8KeyFrameSize(vp8Delta())).toBeNull();
    expect(opusStereo(opusPacket(true))).toBe(true);
    expect(opusStereo(opusPacket(false))).toBe(false);
  });
});
