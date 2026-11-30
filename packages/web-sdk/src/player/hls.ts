/**
 * The slice of hls.js the player uses, typed structurally so the SDK's public
 * types do not depend on hls.js being installed (it is an optional peer
 * dependency, needed only by `Player`).
 */

export interface HlsLoaderContext {
  url: string;
  type?: string;
  responseType: string;
  rangeStart?: number;
  rangeEnd?: number;
  headers?: Record<string, string>;
  frag?: { sn: number | "initSegment" };
  part?: { index: number } | null;
}

export interface HlsLoaderStats {
  aborted: boolean;
  loaded: number;
  retry: number;
  total: number;
  chunkCount: number;
  bwEstimate: number;
  loading: { start: number; first: number; end: number };
  parsing: { start: number; end: number };
  buffering: { start: number; first: number; end: number };
}

export interface HlsLoaderConfiguration {
  loadPolicy?: { maxTimeToFirstByteMs: number; maxLoadTimeMs: number };
  timeout?: number;
}

export interface HlsLoaderCallbacks {
  onSuccess(
    response: { url: string; data?: string | ArrayBuffer; code?: number },
    stats: HlsLoaderStats,
    context: HlsLoaderContext,
    networkDetails: unknown,
  ): void;
  onError(
    error: { code: number; text: string },
    context: HlsLoaderContext,
    networkDetails: unknown,
    stats: HlsLoaderStats,
  ): void;
  onTimeout(stats: HlsLoaderStats, context: HlsLoaderContext, networkDetails: unknown): void;
  onAbort?(stats: HlsLoaderStats, context: HlsLoaderContext, networkDetails: unknown): void;
}

export interface HlsLoader {
  context: HlsLoaderContext | null;
  stats: HlsLoaderStats;
  load(context: HlsLoaderContext, config: HlsLoaderConfiguration, callbacks: HlsLoaderCallbacks): void;
  abort(): void;
  destroy(): void;
  getResponseHeader?(name: string): string | null;
}

export interface HlsLevel {
  bitrate: number;
  width: number;
  height: number;
  uri?: string;
  url?: string | string[];
}

export interface HlsInstance {
  loadSource(url: string): void;
  attachMedia(media: HTMLMediaElement): void;
  on(event: string, listener: (event: string, data: Record<string, unknown>) => void): void;
  startLoad(position?: number): void;
  stopLoad(): void;
  recoverMediaError(): void;
  destroy(): void;
  readonly levels: HlsLevel[];
  currentLevel: number;
  nextLevel: number;
  readonly autoLevelEnabled: boolean;
  readonly latency: number;
  /** Live: the latency hls.js aims for (null before the first playlist). */
  readonly targetLatency?: number | null;
  /** Live: where hls.js would play to be at its target latency (null before the first playlist). */
  readonly liveSyncPosition?: number | null;
  /**
   * The last playlist of the playing level: `live` turns false once the playlist ends;
   * `fragmentStart` and `edge` bound the DVR window in media time.
   */
  readonly latestLevelDetails?: {
    readonly live?: boolean;
    readonly fragmentStart?: number;
    readonly edge?: number;
    /** Seconds since the playlist last advanced: `edge + age` estimates the live edge now. */
    readonly age?: number;
    readonly fragments?: readonly { readonly sn: number | string; readonly start: number }[];
  } | null;
  /** The instance's resolved configuration (mutable at runtime). */
  readonly config?: Record<string, unknown>;
}

/** The hls.js default export (`import Hls from "hls.js"`), or `window.Hls` from its script tag. */
export interface HlsConstructor {
  new (config?: Record<string, unknown>): HlsInstance;
  isSupported(): boolean;
  readonly Events: Record<string, string>;
  readonly ErrorTypes: Record<string, string>;
}

export function resolveHls(explicit: HlsConstructor | undefined): HlsConstructor | undefined {
  if (explicit) return explicit;
  const global = (globalThis as { Hls?: HlsConstructor }).Hls;
  return typeof global === "function" ? global : undefined;
}

export function newStats(): HlsLoaderStats {
  return {
    aborted: false,
    loaded: 0,
    retry: 0,
    total: 0,
    chunkCount: 0,
    bwEstimate: 0,
    loading: { start: 0, first: 0, end: 0 },
    parsing: { start: 0, end: 0 },
    buffering: { start: 0, first: 0, end: 0 },
  };
}
