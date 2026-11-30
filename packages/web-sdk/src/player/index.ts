/**
 * `@beam-network/web-sdk/player`: broadcasts and recordings over the Beam CDN.
 * Needs hls.js (optional peer dependency).
 */

export { Player, protectedPlaybackSupported } from "./player.js";
export type { PlayerEvents, PlayerOptions, PlayerState, Rendition } from "./player.js";
export type { HlsConstructor, HlsInstance } from "./hls.js";
export type { LiveCatchUpMode, LiveWindow, PlayerLiveState } from "./live.js";
