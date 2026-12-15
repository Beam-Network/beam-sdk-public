import { describe, expect, it } from "vitest";

import type { RecordTimelineEvent, RecordTimelinePage } from "../src/media/contracts/record.js";
import { recordTimelinePageSchema } from "../src/media/contracts/record.js";
import {
  gridPlaces,
  initials,
  insideBorder,
  layoutPlaces,
  layoutVideos,
  nameTagBox,
  recordLayout,
  speakerColors,
} from "../src/player/record/layout.js";
import type { RecordLayout } from "../src/player/record/layout.js";
import { RecordTimeline } from "../src/player/record/timeline.js";
import { RECORDING_ID } from "./record-world.js";

const T = 1_798_761_600_000;

type Source = "microphone" | "camera" | "screen" | "screen_audio" | "custom" | "music";

const participant = (id: string, identity = `user-${id}`) => ({
  participant_id: `p_${id}`,
  identity,
  kind: "human" as const,
  role: "publish" as const,
});
const track = (id: string, owner: string, source: Source, muted = false) => ({
  track_id: `t_${id}`,
  participant_id: `p_${owner}`,
  kind:
    source === "microphone" || source === "screen_audio" || source === "music"
      ? ("audio" as const)
      : ("video" as const),
  source,
  codec:
    source === "microphone" || source === "screen_audio" || source === "music" ? ("opus" as const) : ("vp8" as const),
  muted,
});

function page(generation: number, index: number, events: RecordTimelineEvent[]): RecordTimelinePage {
  // Through the contract's schema: the fixtures are pages a record node may write.
  return recordTimelinePageSchema.parse({
    schema_version: "beam-media-record-timeline/v1",
    recording_id: RECORDING_ID,
    generation,
    page: index,
    events,
  });
}

const NAMES: Record<string, string> = { "user-a": "Ada Lovelace", "user-b": "Grace Hopper", "user-c": "  " };
const nameOf = (identity: string) => NAMES[identity];

function layoutAt(timeline: RecordTimeline, atMs: number, ready?: (trackId: string) => boolean): RecordLayout {
  return recordLayout(timeline.stateAt(atMs), nameOf, ready);
}

const summary = (layout: RecordLayout) => ({
  screen: layout.screen,
  tiles: layout.tiles.map((tile) => `${tile.name}:${tile.camera ?? "panel"}`),
});

describe("timeline to layout", () => {
  const timeline = new RecordTimeline([
    page(1, 0, [
      {
        type: "state",
        at_ms: T,
        participants: [participant("a"), participant("b")],
        tracks: [track("a_cam", "a", "camera"), track("a_mic", "a", "microphone"), track("b_mic", "b", "microphone")],
      },
      { type: "participant_joined", at_ms: T + 1_000, participant: participant("c") },
      { type: "track_published", at_ms: T + 1_500, track: track("c_cam", "c", "camera") },
      { type: "participant_joined", at_ms: T + 2_000, participant: participant("dj") },
      { type: "track_published", at_ms: T + 2_100, track: track("dj_music", "dj", "music") },
      { type: "track_published", at_ms: T + 3_000, track: track("b_screen", "b", "screen") },
    ]),
    page(1, 1, [
      { type: "track_muted", at_ms: T + 4_000, track_id: "t_a_cam", participant_id: "p_a" },
      { type: "track_unpublished", at_ms: T + 5_000, track_id: "t_b_screen", participant_id: "p_b" },
      { type: "track_unmuted", at_ms: T + 6_000, track_id: "t_a_cam", participant_id: "p_a" },
      { type: "participant_left", at_ms: T + 7_000, participant_id: "p_b" },
    ]),
  ]);

  it("tiles speakers in join order, named by the app, Guest without a name", () => {
    expect(summary(layoutAt(timeline, T))).toEqual({
      screen: null,
      tiles: ["Ada Lovelace:t_a_cam", "Grace Hopper:panel"],
    });
    // c joins, then publishes a camera; a music-only participant is no speaker.
    expect(summary(layoutAt(timeline, T + 2_500))).toEqual({
      screen: null,
      tiles: ["Ada Lovelace:t_a_cam", "Grace Hopper:panel", "Guest:t_c_cam"],
    });
  });

  it("puts a screen share beside the strip", () => {
    expect(summary(layoutAt(timeline, T + 3_000))).toEqual({
      screen: "t_b_screen",
      tiles: ["Ada Lovelace:t_a_cam", "Grace Hopper:panel", "Guest:t_c_cam"],
    });
    expect(summary(layoutAt(timeline, T + 5_000)).screen).toBeNull();
  });

  it("shows initials while a camera is muted or not sending", () => {
    expect(summary(layoutAt(timeline, T + 4_000)).tiles[0]).toBe("Ada Lovelace:panel");
    expect(summary(layoutAt(timeline, T + 6_000)).tiles[0]).toBe("Ada Lovelace:t_a_cam");
    // A camera that sends nothing shows the panel; a screen that sends nothing leaves the grid.
    const stalled = layoutAt(timeline, T + 3_000, (trackId) => trackId !== "t_a_cam" && trackId !== "t_b_screen");
    expect(summary(stalled)).toEqual({
      screen: null,
      tiles: ["Ada Lovelace:panel", "Grace Hopper:panel", "Guest:t_c_cam"],
    });
    expect(initials("Ada Lovelace")).toBe("AL");
    expect(initials("grace")).toBe("G");
    expect(initials("Jean de la Fontaine")).toBe("JF");
    expect(initials("Guest")).toBe("G");
  });

  it("drops a participant who left, and its tracks", () => {
    expect(summary(layoutAt(timeline, T + 7_000))).toEqual({
      screen: null,
      tiles: ["Ada Lovelace:t_a_cam", "Guest:t_c_cam"],
    });
    expect(layoutVideos(timeline.stateAt(T + 7_000))).toEqual(["t_a_cam", "t_c_cam"]);
  });

  it("lists every track with its participant and when it was published", () => {
    expect(
      timeline.tracks().map((entry) => [entry.trackId, entry.identity, entry.firstAtMs - T, entry.lastAtMs - T]),
    ).toEqual([
      ["t_a_cam", "user-a", 0, 7_000],
      ["t_a_mic", "user-a", 0, 7_000],
      ["t_b_mic", "user-b", 0, 7_000],
      ["t_c_cam", "user-c", 1_500, 7_000],
      ["t_dj_music", "user-dj", 2_100, 7_000],
      ["t_b_screen", "user-b", 3_000, 5_000],
    ]);
  });

  it("keeps the nine who spoke last past nine speakers, four beside a screen", () => {
    const ids = "abcdefghijk".split("");
    const pages = [
      page(1, 0, [
        {
          type: "state",
          at_ms: T,
          participants: ids.map((id) => participant(id)),
          tracks: ids.map((id) => track(`${id}_mic`, id, "microphone")),
        },
        {
          type: "active_speakers",
          at_ms: T + 1_000,
          speakers: [
            { participant_id: "p_k", track_id: "t_k_mic" },
            { participant_id: "p_j", track_id: "t_j_mic" },
          ],
          dominant_id: "p_k",
        },
        { type: "track_published", at_ms: T + 2_000, track: track("e_screen", "e", "screen") },
      ]),
    ];
    const many = new RecordTimeline(pages);
    const tiles = (atMs: number) => layoutAt(many, atMs).tiles.map((tile) => tile.participantId.slice(2));
    // Nobody spoke yet: the first nine to join.
    expect(tiles(T)).toEqual("abcdefghi".split(""));
    // k and j spoke: they take the places of the last joiners who did not; join order stays.
    expect(tiles(T + 1_000)).toEqual("abcdefgjk".split(""));
    expect(tiles(T + 2_000)).toEqual(["a", "b", "j", "k"]);
    expect(layoutAt(many, T + 2_000).screen).toBe("t_e_screen");
  });

  it("follows a later generation's state, keeping join order", () => {
    const handover = new RecordTimeline([
      page(1, 0, [
        {
          type: "state",
          at_ms: T,
          participants: [participant("a"), participant("b")],
          tracks: [track("a_mic", "a", "microphone"), track("b_mic", "b", "microphone")],
        },
      ]),
      page(2, 0, [
        // Generation 2 starts after b left and c joined; it lists c before a.
        {
          type: "state",
          at_ms: T + 60_000,
          participants: [participant("c"), participant("a")],
          tracks: [track("c_mic", "c", "microphone"), track("a_mic", "a", "microphone")],
        },
      ]),
      // Generation 1 also saw b leave, a little after generation 2 began: nothing changes twice.
      page(1, 1, [{ type: "participant_left", at_ms: T + 60_100, participant_id: "p_b" }]),
    ]);
    expect(layoutAt(handover, T + 61_000).tiles.map((tile) => tile.participantId)).toEqual(["p_a", "p_c"]);
  });
});

describe("composition geometry", () => {
  it("lays out grids as the composition does", () => {
    expect(gridPlaces(1, 1280, 720, 6)).toEqual([{ x: 0, y: 0, w: 1280, h: 720 }]);
    expect(gridPlaces(2, 1280, 720, 6)).toEqual([
      { x: 7, y: 183, w: 630, h: 354 },
      { x: 643, y: 183, w: 630, h: 354 },
    ]);
    // Three make 2×2 with the last row centred.
    const three = gridPlaces(3, 1280, 720, 6);
    expect(three.map((place) => [place.x, place.y])).toEqual([
      [13, 7],
      [643, 7],
      [328, 363],
    ]);
    expect(three[0]).toMatchObject({ w: 624, h: 350 });
    expect(gridPlaces(5, 1280, 720, 6).map((place) => place.y)).toEqual([123, 123, 123, 363, 363]);
    // As the composition's own test: even 16:9 tiles inside the frame, never overlapping, in gridShape's rows.
    for (let count = 2; count <= 9; count += 1) {
      const places = gridPlaces(count, 1920, 1080, 12);
      expect(places).toHaveLength(count);
      for (const [index, place] of places.entries()) {
        expect(place.w % 2 === 0 && place.h % 2 === 0).toBe(true);
        expect(Math.abs(place.w / place.h - 16 / 9)).toBeLessThan(0.02);
        expect(place.x >= 0 && place.y >= 0 && place.x + place.w <= 1920 && place.y + place.h <= 1080).toBe(true);
        for (const other of places.slice(0, index)) {
          const apart =
            place.x >= other.x + other.w ||
            other.x >= place.x + place.w ||
            place.y >= other.y + other.h ||
            other.y >= place.y + place.h;
          expect(apart).toBe(true);
        }
      }
      expect(new Set(places.map((place) => place.y)).size).toBe(count <= 2 ? 1 : count <= 6 ? 2 : 3);
    }
  });

  it("puts a screen beside a strip of tiles on the right", () => {
    const places = layoutPlaces(
      {
        screen: "t_screen",
        tiles: [1, 2].map((index) => ({ participantId: `p_${index}`, identity: "x", name: "x", camera: null })),
      },
      1280,
      720,
    );
    expect(places.screen).toEqual({ x: 0, y: 0, w: 1024, h: 720 });
    expect(places.tiles).toEqual([
      { x: 1030, y: 221, w: 244, h: 136 },
      { x: 1030, y: 363, w: 244, h: 136 },
    ]);
  });

  it("insets panels and name tags, and colours each participant the same way every time", () => {
    const place = { x: 9, y: 6, w: 624, h: 351 };
    expect(insideBorder(place, 1280, 720)).toEqual({ x: 10, y: 7, w: 622, h: 349 });
    expect(insideBorder({ x: 0, y: 0, w: 1280, h: 720 }, 1280, 720)).toEqual({ x: 0, y: 0, w: 1280, h: 720 });
    expect(nameTagBox(place, 100, 720)).toEqual({ x: 20, y: 318, w: 118, h: 28 });
    expect(speakerColors("p_a")).toBe(speakerColors("p_a"));
  });
});
