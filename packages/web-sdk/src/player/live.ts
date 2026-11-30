/**
 * Live position of a broadcast player: whether it follows the live edge, how
 * far behind it plays and the DVR window it can seek in (`Player.live`).
 */

/**
 * How the player keeps a live broadcast's latency (`PlayerOptions.liveCatchUp`).
 * `"auto"`: while following live, play slightly faster after a stall until back
 * at the target latency. `"off"`: the player never changes the playback rate.
 */
export type LiveCatchUpMode = "auto" | "off";

/** The seekable DVR range of a live broadcast, in media time (seconds). */
export interface LiveWindow {
  startS: number;
  endS: number;
}

/** `Player.live` and the `live.changed` payload. */
export interface PlayerLiveState {
  /**
   * Whether the player follows the live edge. A pause, or a seek that leaves
   * the position more than `max(3 s, 2 × target latency)` behind the edge,
   * stops following; `goLive()`, or a seek back within that distance, follows again.
   */
  following: boolean;
  /** Seconds behind the live edge (the end of `window`); 0 while the window is unknown. */
  behindS: number;
  /** The seekable DVR range in media time, or null when not known yet. */
  window: LiveWindow | null;
}

/** The smallest distance from the live edge at which a seek stops following (seconds). */
export const FOLLOW_MIN_THRESHOLD_S = 3;
/** `live.changed` reports a change of `behindS` from this much… */
export const LIVE_BEHIND_STEP_S = 0.5;
/** …at most once per this interval (milliseconds). */
export const LIVE_EVENT_INTERVAL_MS = 1_000;

/**
 * How far behind the live edge a seek may land and still follow live:
 * `max(3 s, 2 × target latency)`, 3 s when the target latency is unknown, and
 * never beyond hls.js's latency limit (`latencyLimitS`, its
 * `liveMaxLatencyDuration` while following): a position the player calls
 * "following" must not be one hls.js jumps away from.
 */
export function followThresholdS(targetLatencyS: number | null | undefined, latencyLimitS?: number | null): number {
  const target =
    typeof targetLatencyS === "number" && Number.isFinite(targetLatencyS) && targetLatencyS > 0 ? targetLatencyS : 0;
  const threshold = Math.max(FOLLOW_MIN_THRESHOLD_S, 2 * target);
  return typeof latencyLimitS === "number" && Number.isFinite(latencyLimitS) && latencyLimitS > 0
    ? Math.min(threshold, latencyLimitS)
    : threshold;
}

interface Ranges {
  readonly length: number;
  start(index: number): number;
  end(index: number): number;
}

/**
 * The DVR window: the playing playlist's range (first fragment to the live
 * edge) when hls.js has one, else the element's last seekable range.
 */
export function liveWindowOf(
  details: { readonly fragmentStart?: number; readonly edge?: number } | null | undefined,
  seekable: Ranges | null | undefined,
): LiveWindow | null {
  const start = details?.fragmentStart;
  const end = details?.edge;
  if (typeof start === "number" && typeof end === "number" && Number.isFinite(start) && Number.isFinite(end)) {
    if (end > start) return { startS: Math.max(0, start), endS: end };
  }
  try {
    if (!seekable || seekable.length === 0) return null;
    const last = seekable.length - 1;
    const rangeStart = seekable.start(last);
    const rangeEnd = seekable.end(last);
    if (!Number.isFinite(rangeStart) || !Number.isFinite(rangeEnd) || rangeEnd <= rangeStart) return null;
    return { startS: Math.max(0, rangeStart), endS: rangeEnd };
  } catch {
    return null;
  }
}

/** The fragments of a playlist, as hls.js lists them (media sequence number, start in media time). */
export interface PlaylistFragments {
  readonly fragments?: readonly { readonly sn: number | string; readonly start: number }[];
}

/**
 * A playback position that survives a new hls.js instance (whose media timeline
 * starts elsewhere): the media sequence number of the segment playing and the
 * offset into it. Beam playlists carry no PROGRAM-DATE-TIME; sequence numbers
 * are the same in every instance.
 */
export interface MediaAnchor {
  sn: number;
  offsetS: number;
}

/** The anchor of `positionS`: the last listed segment starting at or before it. */
export function anchorAt(details: PlaylistFragments | null | undefined, positionS: number): MediaAnchor | null {
  const fragments = details?.fragments;
  if (!fragments || !Number.isFinite(positionS)) return null;
  for (let index = fragments.length - 1; index >= 0; index -= 1) {
    const fragment = fragments[index];
    if (!fragment || typeof fragment.sn !== "number" || !Number.isFinite(fragment.start)) continue;
    if (fragment.start <= positionS) return { sn: fragment.sn, offsetS: positionS - fragment.start };
  }
  return null;
}

/** Where `anchor` is in this playlist's media time, or null when its segment is not listed. */
export function positionOf(details: PlaylistFragments | null | undefined, anchor: MediaAnchor): number | null {
  const fragment = details?.fragments?.find((item) => item.sn === anchor.sn);
  return fragment && Number.isFinite(fragment.start) ? fragment.start + anchor.offsetS : null;
}

/** Rounds seconds to the millisecond (stable values for listeners and UIs). */
export function roundSeconds(value: number): number {
  return Math.round(value * 1000) / 1000;
}
