/**
 * The app's intro and outro around an end-to-end encrypted recording (`intro`, `outro`): the same `PlayerClip`
 * playlists as `Player`'s (clips.ts reads and checks them), played by hls.js in a video element of the player's own
 * and drawn on its canvas, letterboxed. Clip objects are the app's content: fetched straight from their URLs, with no
 * Beam token and no check. The clip's sound plays from its element.
 */

import { BeamMediaError } from "../../media/errors.js";
import { loadClip } from "../clips.js";
import type { ClipTrack, PlayerClip } from "../clips.js";
import type { HlsConstructor, HlsInstance } from "../hls.js";

const CLIP_READY_TIMEOUT_MS = 15_000;

/** A media playlist of a clip track, its objects already absolute. */
function mediaPlaylist(track: ClipTrack): string {
  return [
    "#EXTM3U",
    "#EXT-X-VERSION:7",
    `#EXT-X-TARGETDURATION:${Math.max(1, Math.ceil(track.longestS))}`,
    "#EXT-X-PLAYLIST-TYPE:VOD",
    "#EXT-X-MEDIA-SEQUENCE:0",
    ...track.lines,
    "#EXT-X-ENDLIST",
    "",
  ].join("\n");
}

export class ClipPlayback {
  readonly durationS: number;
  readonly #video: HTMLVideoElement;
  readonly #hls: HlsInstance;
  readonly #urls: string[];

  private constructor(durationS: number, video: HTMLVideoElement, hls: HlsInstance, urls: string[]) {
    this.durationS = durationS;
    this.#video = video;
    this.#hls = hls;
    this.#urls = urls;
  }

  /** Reads the clip's playlists and loads it until its first picture. */
  static async load(
    name: "intro" | "outro",
    clip: PlayerClip,
    Hls: HlsConstructor,
    fetchImpl: typeof fetch,
    signal: AbortSignal,
  ): Promise<ClipPlayback> {
    const loaded = await loadClip(name, clip, fetchImpl, signal);
    const blob = (text: string): string =>
      URL.createObjectURL(new Blob([text], { type: "application/vnd.apple.mpegurl" }));
    const video = blob(mediaPlaylist(loaded.video));
    const audio = blob(mediaPlaylist(loaded.audio));
    const master = blob(
      [
        "#EXTM3U",
        "#EXT-X-VERSION:7",
        `#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID="clip",NAME="clip",DEFAULT=YES,AUTOSELECT=YES,URI="${audio}"`,
        '#EXT-X-STREAM-INF:BANDWIDTH=2000000,AUDIO="clip"',
        video,
        "",
      ].join("\n"),
    );
    const element = document.createElement("video");
    element.playsInline = true;
    element.preload = "auto";
    element.crossOrigin = "anonymous";
    const hls = new Hls({ enableWorker: true });
    const playback = new ClipPlayback(loaded.video.durationS, element, hls, [master, video, audio]);
    try {
      await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(
          () =>
            reject(new BeamMediaError("timeout", `The ${name} did not load within ${CLIP_READY_TIMEOUT_MS / 1000} s.`)),
          CLIP_READY_TIMEOUT_MS,
        );
        const done = (error?: BeamMediaError): void => {
          clearTimeout(timer);
          signal.removeEventListener("abort", aborted);
          if (error) reject(error);
          else resolve();
        };
        const aborted = (): void => done(new BeamMediaError("closed", "The player was closed."));
        signal.addEventListener("abort", aborted, { once: true });
        element.addEventListener("loadeddata", () => done(), { once: true });
        hls.on(Hls.Events.ERROR ?? "hlsError", (_event, data) => {
          if (data.fatal === true)
            done(new BeamMediaError("playback_failed", `The ${name} failed to load (${String(data.details)}).`));
        });
        hls.attachMedia(element);
        hls.loadSource(master);
      });
    } catch (error) {
      playback.destroy();
      throw error;
    }
    return playback;
  }

  get currentTimeS(): number {
    return Math.min(this.#video.currentTime, this.durationS);
  }

  get ended(): boolean {
    return this.#video.ended || this.#video.currentTime >= this.durationS - 0.05;
  }

  seek(positionS: number): void {
    this.#video.currentTime = Math.max(0, Math.min(positionS, this.durationS));
  }

  /** Plays; when the page may not play sound yet, plays muted. */
  async play(): Promise<void> {
    try {
      await this.#video.play();
    } catch {
      this.#video.muted = true;
      await this.#video.play().catch(() => undefined);
    }
  }

  pause(): void {
    this.#video.pause();
  }

  setVolume(volume: number, muted: boolean): void {
    this.#video.volume = volume;
    this.#video.muted = muted;
  }

  /** Draws the clip's current picture on a width×height canvas, letterboxed on black. */
  draw(context: CanvasRenderingContext2D, width: number, height: number): void {
    context.fillStyle = "#000000";
    context.fillRect(0, 0, width, height);
    const { videoWidth, videoHeight } = this.#video;
    if (this.#video.readyState < 2 || videoWidth === 0 || videoHeight === 0) return;
    const scale = Math.min(width / videoWidth, height / videoHeight);
    const w = videoWidth * scale;
    const h = videoHeight * scale;
    context.drawImage(this.#video, (width - w) / 2, (height - h) / 2, w, h);
  }

  destroy(): void {
    this.#video.pause();
    this.#hls.destroy();
    this.#video.removeAttribute("src");
    for (const url of this.#urls) URL.revokeObjectURL(url);
  }
}
