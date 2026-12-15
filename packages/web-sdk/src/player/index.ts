/**
 * `@beam-network/web-sdk/player`: broadcasts and recordings over the Beam CDN.
 * Needs hls.js (optional peer dependency).
 */

export { Player, protectedPlaybackSupported } from "./player.js";
export type { PlayerEvents, PlayerOptions, PlayerState, Rendition } from "./player.js";
export type { PlayerClip } from "./clips.js";
export type { HlsConstructor, HlsInstance } from "./hls.js";
export type { LiveCatchUpMode, LiveWindow, PlayerLiveState } from "./live.js";
export { E2eeRecordingPlayer, e2eeRecordingSupport } from "./record/player.js";
export type { E2eeRecordingPlayerEvents, E2eeRecordingPlayerOptions, RecordedTrack } from "./record/player.js";
export type { RecordingUnseal, SealedRecordingKey } from "./record/keys.js";
