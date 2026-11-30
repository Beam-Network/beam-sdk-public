/**
 * A subscribed remote track.
 *
 * `attach(element)` is the way to render it: the SDK watches the element's
 * rendered size and visibility and asks the node for the simulcast layer that
 * fits the tile, and for nothing while the tile is hidden.
 */

import type { SubscribeOptions, TrackInfo, VideoSize } from "../types.js";

/** What a RemoteTrack needs from its session. */
export interface RemoteTrackHost {
  resize(trackId: string, options: SubscribeOptions): void;
  setVisible(trackId: string, visible: boolean): void;
}

const RESIZE_DEBOUNCE_MS = 250;

export class RemoteTrack {
  #info: TrackInfo;
  readonly mediaStreamTrack: MediaStreamTrack;
  /** A stream holding only this track, ready for `srcObject`. */
  readonly stream: MediaStream;
  readonly #host: RemoteTrackHost;
  readonly #elements = new Set<HTMLMediaElement>();
  #resizeObserver: ResizeObserver | undefined;
  #intersectionObserver: IntersectionObserver | undefined;
  #resizeTimer: ReturnType<typeof setTimeout> | undefined;
  #visible = new Map<Element, boolean>();

  constructor(info: TrackInfo, mediaStreamTrack: MediaStreamTrack, host: RemoteTrackHost) {
    this.#info = info;
    this.mediaStreamTrack = mediaStreamTrack;
    this.stream = new MediaStream([mediaStreamTrack]);
    this.#host = host;
  }

  get id(): string {
    return this.#info.id;
  }
  get participantId(): string {
    return this.#info.participantId;
  }
  get kind(): TrackInfo["kind"] {
    return this.#info.kind;
  }
  get source(): TrackInfo["source"] {
    return this.#info.source;
  }
  get muted(): boolean {
    return this.#info.muted;
  }
  get info(): TrackInfo {
    return this.#info;
  }

  /** @internal */
  update(info: TrackInfo): void {
    this.#info = info;
  }

  /**
   * Plays the track in `element` (created when omitted) and, for video, sizes
   * the subscription to the element. Returns the element.
   */
  attach<E extends HTMLMediaElement>(element?: E): E {
    const target = (element ?? document.createElement(this.kind === "video" ? "video" : "audio")) as E;
    target.autoplay = true;
    if (target instanceof HTMLVideoElement) target.playsInline = true;
    if (target.srcObject !== this.stream) target.srcObject = this.stream;
    this.#elements.add(target);
    if (this.kind === "video") this.#observe(target);
    void target.play?.().catch(() => undefined);
    return target;
  }

  /** Stops playing in `element` (every element when omitted). */
  detach(element?: HTMLMediaElement): void {
    const targets = element ? [element] : [...this.#elements];
    for (const target of targets) {
      if (target.srcObject === this.stream) target.srcObject = null;
      this.#elements.delete(target);
      this.#resizeObserver?.unobserve(target);
      this.#intersectionObserver?.unobserve(target);
      this.#visible.delete(target);
    }
    if (this.#elements.size === 0) this.#disconnectObservers();
  }

  /** Asks for the layer that fits `size` (when you render without `attach`). */
  setSize(size: VideoSize): void {
    this.#host.resize(this.id, { size });
  }

  /** Caps the layers received for this track. */
  setLayer(options: { maxSpatial?: number; maxTemporal?: number }): void {
    this.#host.resize(this.id, options);
  }

  /** @internal Called when the subscription ends. */
  dispose(): void {
    this.detach();
  }

  #observe(element: HTMLMediaElement): void {
    if (typeof ResizeObserver === "function") {
      this.#resizeObserver ??= new ResizeObserver(() => this.#scheduleResize());
      this.#resizeObserver.observe(element);
    }
    if (typeof IntersectionObserver === "function") {
      this.#intersectionObserver ??= new IntersectionObserver((entries) => {
        for (const entry of entries) this.#visible.set(entry.target, entry.isIntersecting);
        this.#host.setVisible(this.id, [...this.#visible.values()].some(Boolean) || this.#visible.size === 0);
      });
      this.#intersectionObserver.observe(element);
    }
    this.#scheduleResize();
  }

  #scheduleResize(): void {
    if (this.#resizeTimer !== undefined) clearTimeout(this.#resizeTimer);
    this.#resizeTimer = setTimeout(() => {
      this.#resizeTimer = undefined;
      let width = 0;
      let height = 0;
      for (const element of this.#elements) {
        width = Math.max(width, element.clientWidth);
        height = Math.max(height, element.clientHeight);
      }
      if (width > 0 && height > 0) this.#host.resize(this.id, { size: { width, height } });
    }, RESIZE_DEBOUNCE_MS);
  }

  #disconnectObservers(): void {
    this.#resizeObserver?.disconnect();
    this.#intersectionObserver?.disconnect();
    this.#resizeObserver = undefined;
    this.#intersectionObserver = undefined;
    if (this.#resizeTimer !== undefined) clearTimeout(this.#resizeTimer);
    this.#resizeTimer = undefined;
  }
}
