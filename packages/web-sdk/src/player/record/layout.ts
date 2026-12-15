/**
 * The composition's layout and look (docs/media-delivery.md 8.7, S76), applied to a recording's timeline: the same
 * picture a composed program shows, drawn by the player. Pure: geometry and choices, no drawing.
 *
 * Every speaker (a participant with a published track other than `music`) has a 16:9 tile, in join order: its
 * camera's video while it is unmuted and sending, else its initials and name on a panel. One tile fills the frame,
 * two sit side by side, three or four make 2×2, five or six 3×2, seven to nine 3×3, the last row centred; past nine,
 * the nine who spoke last keep a tile. A screen share (the last speaker's to share, by join order) fills the frame
 * beside a strip of at most four tiles on its right, chosen the same way. Each tile has a name tag at its bottom left.
 */

import type { RecordTimelineState } from "./timeline.js";

/** Tiles of the grid, and of the strip beside a screen share. */
export const RECORD_MAX_TILES = 9;
export const RECORD_STRIP_TILES = 4;
/** The name of a tile whose participant the app gives no name. */
export const GUEST_NAME = "Guest";

/** The composition's look: colours, and sizes in pixels at 720p, scaled with the frame's height. */
export const RECORD_LOOK = {
  stage: "#0a040e",
  tile: "#1e0c25",
  border: "#3a1640",
  name: "#f8dfe6",
  screen: "#000000",
  /** The fills of the initials' squares and the colours of their letters; a participant keeps one pair. */
  initials: [
    { fill: "#3a1640", text: "#efc2d0" },
    { fill: "#5a2450", text: "#fff0f4" },
    { fill: "#2a1030", text: "#ca6885" },
  ],
  tileGap: 6,
  tileBorder: 1,
  /** The initials' square is 116 px wide in a 351 px high tile, its letters 42/116 of its side. */
  initialsSide: 116,
  initialsTileHeight: 351,
  initialsTextSize: 42,
  tagTextSize: 16,
  tagLineHeight: 22,
  tagPaddingX: 9,
  tagPaddingY: 3,
  tagInset: 10,
  nameFont: '"JetBrains Mono", ui-monospace, SFMono-Regular, Menlo, Consolas, monospace',
  initialsFont: '"Space Grotesk", system-ui, -apple-system, "Segoe UI", sans-serif',
} as const;

export interface Rect {
  x: number;
  y: number;
  w: number;
  h: number;
}

export interface RecordTile {
  participantId: string;
  identity: string;
  name: string;
  /** The video track the tile shows, or null for the participant's initials and name. */
  camera: string | null;
}

export interface RecordLayout {
  /** The screen share beside the strip, or null for a grid. */
  screen: string | null;
  tiles: RecordTile[];
}

/** A size in pixels at 720p, on a frame `height` pixels high. */
export function scaled(size: number, height: number): number {
  return Math.round((size * height) / 720);
}

function even(value: number): number {
  return value - (value % 2);
}

function evenUp(value: number): number {
  return even(value + 1);
}

/** Whether the player can show a track's video: video, not muted, VP8 (the only video codec of an e2ee session). */
function showable(track: { kind: string; muted: boolean; codec: string }): boolean {
  return track.kind === "video" && !track.muted && track.codec === "vp8";
}

/**
 * The layout of a moment. `nameOf` names a participant by identity (the recording holds no names); `ready` says
 * whether a video is sending now: a camera that is not shows the panel, a screen share that is not leaves the frame
 * to the tiles.
 */
export function recordLayout(
  state: RecordTimelineState,
  nameOf: (identity: string) => string | null | undefined,
  ready: (trackId: string) => boolean = () => true,
): RecordLayout {
  const speakers = new Set<string>();
  const cameras = new Map<string, { trackId: string; camera: boolean }>();
  const screens: { trackId: string; participantId: string }[] = [];
  for (const track of state.tracks.values()) {
    if (!state.participants.has(track.participantId)) continue;
    if (track.source !== "music") speakers.add(track.participantId);
    if (!showable(track)) continue;
    if (track.source === "screen") {
      screens.push({ trackId: track.trackId, participantId: track.participantId });
    } else if (track.source === "camera" || track.source === "custom") {
      // A participant's camera, else its first custom video.
      const camera = track.source === "camera";
      const current = cameras.get(track.participantId);
      if (
        !current ||
        (camera && (!current.camera || track.trackId < current.trackId)) ||
        (!camera && !current.camera && track.trackId < current.trackId)
      ) {
        cameras.set(track.participantId, { trackId: track.trackId, camera });
      }
    }
  }
  const orderOf = (participantId: string): number =>
    state.participants.get(participantId)?.order ?? Number.MAX_SAFE_INTEGER;
  const joinedBefore = (left: string, right: string): number =>
    orderOf(left) - orderOf(right) || (left < right ? -1 : left > right ? 1 : 0);

  screens.sort((left, right) => joinedBefore(left.participantId, right.participantId));
  const screen = screens.at(-1)?.trackId ?? null;
  let ids = [...speakers];
  const limit = screen === null ? RECORD_MAX_TILES : RECORD_STRIP_TILES;
  if (ids.length > limit) {
    const spoke = (id: string): number => state.participants.get(id)?.spokeAtMs ?? -1;
    ids.sort((left, right) => spoke(right) - spoke(left) || joinedBefore(left, right));
    ids = ids.slice(0, limit);
  }
  ids.sort(joinedBefore);
  const tiles = ids.map((participantId): RecordTile => {
    const identity = state.participants.get(participantId)?.identity ?? "";
    const camera = cameras.get(participantId)?.trackId ?? null;
    return {
      participantId,
      identity,
      name: nameOf(identity)?.trim() || GUEST_NAME,
      camera: camera !== null && ready(camera) ? camera : null,
    };
  });
  return { screen: screen !== null && ready(screen) ? screen : null, tiles };
}

/** The video tracks a layout wants to show, ready or not: the screen first, then the cameras in tile order. */
export function layoutVideos(state: RecordTimelineState): string[] {
  const layout = recordLayout(state, () => null);
  return [...(layout.screen === null ? [] : [layout.screen]), ...layout.tiles.flatMap((tile) => tile.camera ?? [])];
}

/** The columns and rows of a grid of `count` tiles. */
export function gridShape(count: number): [columns: number, rows: number] {
  if (count <= 1) return [1, 1];
  if (count === 2) return [2, 1];
  if (count <= 4) return [2, 2];
  if (count <= 6) return [3, 2];
  return [3, 3];
}

/** `count` 16:9 tiles on a width×height frame, `gap` pixels around them, centred, the last row centred too. */
export function gridPlaces(count: number, width: number, height: number, gap: number): Rect[] {
  if (count === 0) return [];
  if (count === 1) return [{ x: 0, y: 0, w: width, h: height }];
  const [columns, rows] = gridShape(count);
  let w = Math.trunc((width - (columns + 1) * gap) / columns);
  let h = Math.trunc((height - (rows + 1) * gap) / rows);
  if (w * 9 > h * 16) w = Math.trunc((h * 16) / 9);
  else h = Math.trunc((w * 9) / 16);
  w = even(w);
  h = even(h);
  const top = Math.trunc((height - rows * h - (rows - 1) * gap) / 2);
  const out: Rect[] = [];
  for (let row = 0; row < rows; row += 1) {
    const inRow = Math.min(columns, count - row * columns);
    const left = Math.trunc((width - inRow * w - (inRow - 1) * gap) / 2);
    for (let column = 0; column < inRow; column += 1) {
      out.push({ x: left + column * (w + gap), y: top + row * (h + gap), w, h });
    }
  }
  return out;
}

/** Where a layout's screen share (null without one) and tiles go on a width×height frame. */
export function layoutPlaces(
  layout: RecordLayout,
  width: number,
  height: number,
): { screen: Rect | null; tiles: Rect[] } {
  const gap = scaled(RECORD_LOOK.tileGap, height);
  if (layout.screen === null) return { screen: null, tiles: gridPlaces(layout.tiles.length, width, height, gap) };
  if (layout.tiles.length === 0) return { screen: { x: 0, y: 0, w: width, h: height }, tiles: [] };
  const strip = even(Math.trunc(width / 5));
  const w = even(strip - 2 * gap);
  const h = even(Math.trunc((w * 9) / 16));
  const total = layout.tiles.length * h + (layout.tiles.length - 1) * gap;
  const y = Math.trunc((height - total) / 2);
  return {
    screen: { x: 0, y: 0, w: width - strip, h: height },
    tiles: layout.tiles.map((_, index) => ({ x: width - strip + gap, y: y + index * (h + gap), w, h })),
  };
}

/** The inside of a tile's border, which its panel fills and a camera covers; a tile that fills the frame has none. */
export function insideBorder(place: Rect, width: number, height: number): Rect {
  if (place.w >= width && place.h >= height) return place;
  const border = Math.max(1, scaled(RECORD_LOOK.tileBorder, height));
  return { x: place.x + border, y: place.y + border, w: place.w - 2 * border, h: place.h - 2 * border };
}

/** The initials' square of a tile and the size of its letters. */
export function initialsBox(place: Rect): { box: Rect; textSize: number } {
  const size = Math.max(24, Math.trunc((place.h * RECORD_LOOK.initialsSide) / RECORD_LOOK.initialsTileHeight));
  return {
    box: {
      x: place.x + Math.trunc((place.w - size) / 2),
      y: place.y + Math.trunc((place.h - size) / 2),
      w: size,
      h: size,
    },
    textSize: (size * RECORD_LOOK.initialsTextSize) / RECORD_LOOK.initialsSide,
  };
}

/** The widest a tile's name may be, in pixels, before it is cut. */
export function nameTagMaxWidth(place: Rect, height: number): number {
  const inset = scaled(RECORD_LOOK.tileBorder + RECORD_LOOK.tagInset, height);
  return place.w - 2 * inset - 2 * scaled(RECORD_LOOK.tagPaddingX, height);
}

/** A tile's name tag, at the bottom left of the inside of its border, for a name `textWidth` pixels wide. */
export function nameTagBox(place: Rect, textWidth: number, height: number): Rect {
  const inset = scaled(RECORD_LOOK.tileBorder + RECORD_LOOK.tagInset, height);
  const w = evenUp(Math.ceil(textWidth) + 2 * scaled(RECORD_LOOK.tagPaddingX, height));
  const h = evenUp(scaled(RECORD_LOOK.tagLineHeight, height) + 2 * scaled(RECORD_LOOK.tagPaddingY, height));
  return { x: evenUp(place.x + inset), y: even(place.y + place.h - inset - h), w, h };
}

/** The first letters of a name's first and last words, upper case. */
export function initials(name: string): string {
  const words = name
    .trim()
    .split(/\s+/u)
    .filter((word) => word !== "");
  const first = (word: string | undefined): string => (word ? ([...word][0] ?? "").toUpperCase() : "");
  if (words.length === 0) return "";
  return words.length === 1 ? first(words[0]) : first(words[0]) + first(words.at(-1));
}

/** A participant's initials colours, the same in every frame and every player (FNV-1a of its id). */
export function speakerColors(participantId: string): (typeof RECORD_LOOK.initials)[number] {
  let hash = 0x811c9dc5;
  for (const byte of new TextEncoder().encode(participantId)) {
    hash ^= byte;
    hash = Math.imul(hash, 0x01000193) >>> 0;
  }
  const colors = RECORD_LOOK.initials;
  return colors[hash % colors.length] ?? colors[0];
}
