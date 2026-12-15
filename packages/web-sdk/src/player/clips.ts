/**
 * App-owned clips around a recording (`PlayerOptions.intro` and `outro`).
 *
 * An app plays its own opening and closing clips (branded slides, for example) and the recording
 * as one timeline: intro, discontinuity, the recording, discontinuity, outro. Each Beam media
 * playlist is composed with the clip track of its kind (video or audio) before hls.js reads it.
 *
 * Clip objects are the app's own content: the loader fetches them straight from their URLs, with no
 * edge steering, no Beam token or credential and no manifest check. Beam's objects keep every check
 * (the verifier indexes Beam's own playlist, never the composed one).
 */

import { BeamMediaError } from "../media/errors.js";
import { mediaFetchBody } from "../media/http.js";

export interface PlayerClip {
  /** The clip's video media playlist: VOD fMP4 HLS (`EXT-X-MAP`, segments, `EXT-X-ENDLIST`). */
  video: string;
  /** The clip's audio media playlist: the same duration and discontinuities as `video`. */
  audio: string;
}

type TrackKind = "video" | "audio";

/** One media playlist of a clip, ready to splice into a Beam playlist. */
export interface ClipTrack {
  /** `EXT-X-MAP`, `EXTINF` and `EXT-X-DISCONTINUITY` lines and absolute object URLs, in order. */
  lines: string[];
  /** Absolute URLs of the clip's init segments and segments (`URL.href`). */
  objects: string[];
  durationS: number;
  /** The longest segment (seconds), for the composed `EXT-X-TARGETDURATION`. */
  longestS: number;
  discontinuities: number;
}

interface Clip {
  video: ClipTrack;
  audio: ClipTrack;
}

/** Largest clip playlist accepted. */
const CLIP_PLAYLIST_MAX_BYTES = 1 << 20;
const CLIP_PLAYLIST_TIMEOUT_MS = 10_000;
/** How far a clip's audio and video durations may differ (seconds). */
const CLIP_DURATION_TOLERANCE_S = 0.25;
/** Tags that change how a clip's objects are read: a clip playlist never carries them. */
const REFUSED_TAGS = [
  "#EXT-X-STREAM-INF",
  "#EXT-X-MEDIA:",
  "#EXT-X-KEY",
  "#EXT-X-BYTERANGE",
  "#EXT-X-PART",
  "#EXT-X-GAP",
  "#EXT-X-PRELOAD-HINT",
];
/** Media playlist tags of the whole playlist: Beam's stay in the composed header, a clip's are dropped. */
const PLAYLIST_TAGS = [
  "#EXTM3U",
  "#EXT-X-VERSION",
  "#EXT-X-TARGETDURATION",
  "#EXT-X-MEDIA-SEQUENCE",
  "#EXT-X-DISCONTINUITY-SEQUENCE",
  "#EXT-X-PLAYLIST-TYPE",
  "#EXT-X-INDEPENDENT-SEGMENTS",
  "#EXT-X-START",
  "#EXT-X-ENDLIST",
];
const MAP_URI = /URI="([^"]+)"/;
const VIDEO_CODEC = /\b(avc1|avc3|hvc1|hev1|av01|vp09|vp9|dvh1|dvhe)\b/i;

function tagOf(line: string): string {
  return line.split(":", 1)[0] ?? line;
}

function isPlaylistTag(line: string): boolean {
  return PLAYLIST_TAGS.includes(tagOf(line));
}

function absolute(uri: string, base: string | undefined): string | null {
  try {
    return new URL(uri, base).href;
  } catch {
    return null;
  }
}

/**
 * Reads a clip's media playlist (fetched from `url`): its objects become absolute URLs. Refuses a
 * multivariant playlist, a live one (no `EXT-X-ENDLIST`), encrypted or byte-range objects and a
 * segment before the first `EXT-X-MAP` (clips are fMP4).
 */
export function parseClipPlaylist(name: string, url: string, text: string): ClipTrack {
  const refuse = (reason: string): BeamMediaError =>
    new BeamMediaError("invalid_request", `The ${name} playlist (${url}) ${reason}.`);
  const lines = text.split(/\r?\n/).map((line) => line.trim());
  if (lines[0] !== "#EXTM3U") throw refuse("is not an HLS playlist");
  const track: ClipTrack = { lines: [], objects: [], durationS: 0, longestS: 0, discontinuities: 0 };
  let mapped = false;
  let segments = 0;
  let duration: number | null = null;
  let ended = false;
  for (const line of lines.slice(1)) {
    if (line === "") continue;
    if (line.startsWith("#")) {
      if (!line.startsWith("#EXT")) continue;
      if (REFUSED_TAGS.some((tag) => line.startsWith(tag))) throw refuse(`carries ${tagOf(line)}`);
      if (line.startsWith("#EXT-X-MAP:")) {
        const uri = MAP_URI.exec(line)?.[1];
        if (!uri || /BYTERANGE=/.test(line)) throw refuse("needs EXT-X-MAP with a URI and no BYTERANGE");
        const object = absolute(uri, url);
        if (!object) throw refuse(`names an invalid init URI ${uri}`);
        track.lines.push(`#EXT-X-MAP:URI="${object}"`);
        track.objects.push(object);
        mapped = true;
      } else if (line.startsWith("#EXTINF:")) {
        const value = Number(line.slice("#EXTINF:".length).split(",", 1)[0]);
        if (!Number.isFinite(value) || value <= 0) throw refuse(`has an invalid ${line}`);
        duration = value;
      } else if (line === "#EXT-X-DISCONTINUITY") {
        // Only between segments: one before the first ends nothing.
        if (segments > 0 && track.lines.at(-1) !== line) {
          track.lines.push(line);
          track.discontinuities += 1;
        }
      } else if (line === "#EXT-X-ENDLIST") {
        ended = true;
      }
      // Other tags (EXT-X-TARGETDURATION, EXT-X-PROGRAM-DATE-TIME, ...) describe the clip's own
      // playlist: the composed playlist has its own.
      continue;
    }
    if (duration === null) throw refuse(`lists ${line} without EXTINF`);
    if (!mapped) throw refuse("needs EXT-X-MAP before its first segment (fMP4)");
    const object = absolute(line, url);
    if (!object) throw refuse(`names an invalid segment URI ${line}`);
    track.lines.push(`#EXTINF:${duration},`, object);
    track.objects.push(object);
    track.durationS += duration;
    track.longestS = Math.max(track.longestS, duration);
    segments += 1;
    duration = null;
  }
  if (segments === 0) throw refuse("lists no segment");
  if (!ended) throw refuse("is not VOD: it has no EXT-X-ENDLIST");
  // A discontinuity after the last segment ends nothing.
  if (track.lines.at(-1) === "#EXT-X-DISCONTINUITY") {
    track.lines.pop();
    track.discontinuities -= 1;
  }
  return track;
}

/** Fetches and reads a clip's two playlists, which must line up: same discontinuities, same duration. */
export async function loadClip(
  name: "intro" | "outro",
  clip: PlayerClip,
  fetchImpl: typeof fetch,
  signal: AbortSignal,
): Promise<Clip> {
  const base = typeof location === "undefined" ? undefined : location.href;
  const track = async (kind: TrackKind): Promise<ClipTrack> => {
    const label = `${name}'s ${kind}`;
    const url = absolute(clip[kind], base);
    if (!url) throw new BeamMediaError("invalid_request", `The ${label} playlist URL is invalid.`);
    const response = await mediaFetchBody(fetchImpl, url, {
      method: "GET",
      timeoutMs: CLIP_PLAYLIST_TIMEOUT_MS,
      maxBytes: CLIP_PLAYLIST_MAX_BYTES,
      signal,
    });
    if (!response.ok) {
      throw new BeamMediaError("invalid_request", `The ${label} playlist (${url}) answered ${response.status}.`, {
        status: response.status,
      });
    }
    return parseClipPlaylist(label, url, new TextDecoder().decode(response.body));
  };
  const [video, audio] = await Promise.all([track("video"), track("audio")]);
  if (video.discontinuities !== audio.discontinuities) {
    throw new BeamMediaError(
      "invalid_request",
      `The ${name}'s audio and video playlists have ${audio.discontinuities} and ${video.discontinuities} discontinuities; they must line up.`,
    );
  }
  if (Math.abs(video.durationS - audio.durationS) > CLIP_DURATION_TOLERANCE_S) {
    throw new BeamMediaError(
      "invalid_request",
      `The ${name}'s audio and video playlists last ${audio.durationS.toFixed(2)} s and ${video.durationS.toFixed(2)} s; they must last the same.`,
    );
  }
  return { video, audio };
}

/** The rendition directory of a variant or rendition URI (`<rendition>/playlist.m3u8`). */
function renditionOfUri(uri: string): string | null {
  return (
    uri
      .replace(/[?#].*$/, "")
      .split("/")
      .at(-2) ?? null
  );
}

/**
 * The renditions of a multivariant playlist that carry audio only: `EXT-X-MEDIA` audio renditions,
 * and variants whose `CODECS` name no video codec (an audio-only ladder).
 */
export function audioRenditions(master: string): Set<string> {
  const audio = new Set<string>();
  let variantAudio: boolean | null = null;
  for (const raw of master.split(/\r?\n/)) {
    const line = raw.trim();
    if (line === "") continue;
    if (line.startsWith("#EXT-X-MEDIA:") && /TYPE=AUDIO/.test(line)) {
      const uri = MAP_URI.exec(line)?.[1];
      const rendition = uri ? renditionOfUri(uri) : null;
      if (rendition) audio.add(rendition);
    } else if (line.startsWith("#EXT-X-STREAM-INF:")) {
      const codecs = /CODECS="([^"]*)"/.exec(line)?.[1];
      variantAudio = codecs !== undefined && !VIDEO_CODEC.test(codecs);
    } else if (!line.startsWith("#") && variantAudio !== null) {
      const rendition = renditionOfUri(line);
      if (variantAudio && rendition) audio.add(rendition);
      variantAudio = null;
    }
  }
  return audio;
}

/** The intro and outro of a player, composed around every Beam media playlist of its recording. */
export class ClipTimeline {
  readonly #intro: Clip | null;
  readonly #outro: Clip | null;
  readonly #objects: Set<string>;
  #audio = new Set<string>();

  constructor(intro: Clip | null, outro: Clip | null) {
    this.#intro = intro;
    this.#outro = outro;
    this.#objects = new Set(
      [intro, outro].flatMap((clip) => (clip ? [...clip.video.objects, ...clip.audio.objects] : [])),
    );
  }

  /** Learns which renditions are audio from the recording's multivariant playlist. */
  noteMaster(text: string): void {
    this.#audio = audioRenditions(text);
  }

  /** Whether `url` (as hls.js asks for it) is an object of a clip: fetched straight, never checked. */
  owns(url: string): boolean {
    const href = absolute(url, undefined);
    return href !== null && this.#objects.has(href);
  }

  /**
   * Beam's media playlist of `rendition` with the clips around it: Beam's header and segments are
   * unchanged (its relative URIs still resolve against the edge), the clip tracks of the rendition's
   * kind come before and after, each behind an `EXT-X-DISCONTINUITY`. `EXT-X-TARGETDURATION` covers
   * the clips' segments too.
   */
  compose(rendition: string, text: string): string {
    const kind: TrackKind = this.#audio.has(rendition) ? "audio" : "video";
    const intro = this.#intro?.[kind];
    const outro = this.#outro?.[kind];
    if (!intro && !outro) return text;
    const header: string[] = [];
    const body: string[] = [];
    let ended = false;
    for (const raw of text.split(/\r?\n/)) {
      const line = raw.trim();
      if (line === "") continue;
      if (line === "#EXT-X-ENDLIST") ended = true;
      else if (body.length === 0 && isPlaylistTag(line)) header.push(line);
      else body.push(line);
    }
    const longest = Math.max(intro?.longestS ?? 0, outro?.longestS ?? 0);
    const out = header.map((line) => {
      if (!line.startsWith("#EXT-X-TARGETDURATION:")) return line;
      const target = Number(line.slice("#EXT-X-TARGETDURATION:".length));
      return `#EXT-X-TARGETDURATION:${Math.max(Number.isFinite(target) ? target : 0, Math.ceil(longest))}`;
    });
    if (intro) {
      out.push(...intro.lines);
      if (body[0] !== "#EXT-X-DISCONTINUITY") out.push("#EXT-X-DISCONTINUITY");
    }
    out.push(...body);
    if (outro) {
      if (body.at(-1) !== "#EXT-X-DISCONTINUITY") out.push("#EXT-X-DISCONTINUITY");
      // A recording's key ends with it: the outro is the app's clear media.
      const keys = body.filter((line) => line.startsWith("#EXT-X-KEY:"));
      const key = keys[keys.length - 1];
      if (key && !/METHOD=NONE/.test(key)) out.push("#EXT-X-KEY:METHOD=NONE");
      out.push(...outro.lines);
    }
    if (ended) out.push("#EXT-X-ENDLIST");
    return `${out.join("\n")}\n`;
  }
}

/** Loads the intro and outro (in parallel); null when the player has neither. */
export async function loadClipTimeline(
  options: { intro?: PlayerClip | undefined; outro?: PlayerClip | undefined },
  fetchImpl: typeof fetch,
  signal: AbortSignal,
): Promise<ClipTimeline | null> {
  if (!options.intro && !options.outro) return null;
  const [intro, outro] = await Promise.all([
    options.intro ? loadClip("intro", options.intro, fetchImpl, signal) : null,
    options.outro ? loadClip("outro", options.outro, fetchImpl, signal) : null,
  ]);
  return new ClipTimeline(intro, outro);
}
