/**
 * Public types of the real-time media client (`connect`, `Call`, `Stage`).
 *
 * Names follow docs/media-delivery.md section 8.4 in camelCase. The mobile and
 * server SDKs mirror them (see docs/web-sdk/media.md, "API names").
 */

import type { LogLevel, LogSink } from "../core/logger/index.js";
import type { E2eeOptions } from "./e2ee/controller.js";
import type { RecordingKeyRefused } from "./e2ee/recording-keys.js";
import type { BeamMediaError } from "./errors.js";
import type { ParticipantActivity, ParticipantKind } from "./rtc/bots.js";
import type { RemoteTrack } from "./rtc/remote-track.js";

export type { ParticipantActivity, ParticipantKind } from "./rtc/bots.js";

export type ParticipantRole = "subscribe" | "publish" | "admin";
/** `music` (S64): published in stereo without DTX, never an active speaker. */
export type TrackSource = "microphone" | "camera" | "screen" | "screen_audio" | "custom" | "music";
export type TrackKind = "audio" | "video";
export type TrackCodec = "opus" | "vp8" | "vp9" | "h264" | "h265" | "av1";
export type DeliveryProfile = "interactive" | "stage" | "broadcast" | "vod";
export type ProtectionMode = "e2ee" | "public" | "protected";

export interface Participant {
  /** `p_…`, drawn by the node that accepted the participant. Your own id may change after a reconnect. */
  readonly id: string;
  /** The `identity` claim of the participant's token: your user id. Stable for the session. */
  readonly identity: string;
  readonly name: string | null;
  readonly role: ParticipantRole;
  /** The `meta` claim of the participant's token, echoed as is. */
  readonly meta: string | null;
  readonly joinedAtMs: number;
  readonly isLocal: boolean;
  /** `bot` for a server-side participant (token claim `kind`), else `human` (S63). */
  readonly kind: ParticipantKind;
  /**
   * What the participant does with the media (S65): `recording`, `transcribing` (bots only),
   * `translating`, `assisting`. Show them, for consent. Empty by default.
   */
  readonly activities: readonly ParticipantActivity[];
}

export interface TrackLayer {
  rid: string;
  spatial: number;
  width: number;
  height: number;
  maxBitrateBps: number;
}

/** A track published in the session, subscribed or not. */
export interface TrackInfo {
  /** `t_…` */
  readonly id: string;
  readonly participantId: string;
  readonly kind: TrackKind;
  readonly source: TrackSource;
  readonly codec: TrackCodec;
  readonly muted: boolean;
  readonly layers: readonly TrackLayer[];
}

export interface ActiveSpeaker {
  participantId: string;
  trackId: string;
  /** RFC 6464 level in -dBov: 0 is loudest, 127 is silence. */
  levelDbov: number;
}

export type SessionState = "connecting" | "connected" | "reconnecting" | "closed";

/**
 * Why a session ended. `page_hidden`: the page went into the back/forward cache (`pagehide` with
 * `persisted`); the session left the node and the app joins again on `pageshow`.
 */
export type CloseReason =
  | "left"
  | "kicked"
  | "replaced"
  | "token_revoked"
  | "token_expired"
  | "session_ended"
  | "connection_failed"
  | "page_hidden"
  | "error";

export type ParticipantLeftReason = "left" | "kicked" | "timeout" | "token_revoked" | "token_expired" | "moved";

export interface VideoSize {
  /** Rendered width in CSS pixels; the SDK multiplies by `devicePixelRatio`. */
  width: number;
  height: number;
}

export interface SubscribeOptions {
  /** The rendered tile size: the node picks the layer that fits it. */
  size?: VideoSize;
  /** Caps the simulcast layer (0 = lowest). */
  maxSpatial?: number;
  /** Caps the temporal layer (frame rate). */
  maxTemporal?: number;
}

export interface PublishCameraOptions {
  /** A camera track you captured, or constraints for `getUserMedia`. */
  track?: MediaStreamTrack;
  constraints?: MediaTrackConstraints | boolean;
  /** Three simulcast layers `q`, `h`, `f`. Default true. */
  simulcast?: boolean;
  /** Bitrate of the full layer. Default 1.7 Mbit/s. */
  maxBitrateBps?: number;
}

export interface PublishMicrophoneOptions {
  track?: MediaStreamTrack;
  constraints?: MediaTrackConstraints | boolean;
}

export interface PublishMusicOptions {
  /** Opus bitrate of the stereo music track. Default 128 kbit/s. */
  maxBitrateBps?: number;
}

export interface PublishScreenOptions {
  /** A screen stream you captured, or options for `getDisplayMedia`. */
  stream?: MediaStream;
  displayMedia?: DisplayMediaStreamOptions;
  /** Publish the screen's audio when the browser gives one. Default true. */
  audio?: boolean;
  /** Simulcast layers for the screen. Default true. */
  simulcast?: boolean;
  maxBitrateBps?: number;
}

export interface RealtimeOptions {
  /** Media directory base URL of your Beam environment (`BEAM_MEDIA_DIRECTORY_URL`). */
  directoryUrl: string;
  /**
   * Keys for end-to-end encrypted sessions. Required when the session's
   * protection is `e2ee`; ignored otherwise.
   */
  e2ee?: E2eeOptions;
  /**
   * What to receive without asking: `all` (default) subscribes to every audio
   * and video track, `audio` to audio only, `none` to nothing.
   */
  autoSubscribe?: "all" | "audio" | "none";
  /** Size requested for auto-subscribed video before it is attached to an element. Default 320×180. */
  defaultVideoSize?: VideoSize;
  /** Receive slots opened up front. Default 3 video, 8 audio; more are added on demand. */
  videoSlots?: number;
  audioSlots?: number;
  /** Video codec for `public` sessions. E2EE sessions always use VP8. Default `vp8`. */
  videoCodec?: "vp8" | "vp9" | "h264" | "av1";
  /** Give up reconnecting after this long. Default 60 s. */
  reconnectTimeoutMs?: number;
  /** Extra ICE servers (your own TURN, for example), added to the node's. */
  iceServers?: RTCIceServer[];
  /** Force relay-only ICE (TURN). */
  iceTransportPolicy?: RTCIceTransportPolicy;
  fetch?: typeof fetch;
  logLevel?: LogLevel;
  logSink?: LogSink;
  debug?: boolean;
  signal?: AbortSignal;
}

export type RealtimeEvents = {
  "state.changed": { state: SessionState };
  /** Reconnecting after a network change, an ICE failure or a node migration. */
  reconnecting: { reason: string };
  reconnected: { migrated: boolean };
  closed: { reason: CloseReason; error?: BeamMediaError };
  "participant.joined": Participant;
  "participant.left": { participant: Participant; reason: ParticipantLeftReason };
  "participant.updated": Participant;
  /** A participant's activities changed (S65); also on join when it already has some. Show a consent badge. */
  "activities.changed": {
    participant: Participant;
    activities: readonly ParticipantActivity[];
    previous: readonly ParticipantActivity[];
  };
  "track.published": TrackInfo;
  "track.unpublished": TrackInfo;
  "track.muted": TrackInfo;
  /** A remote track is now playing in a receive slot. */
  "track.subscribed": RemoteTrack;
  "track.unsubscribed": RemoteTrack;
  "layer.changed": {
    trackId: string;
    spatial: number;
    temporal: number;
    reason: "bandwidth" | "request" | "publisher";
  };
  "speakers.changed": { speakers: readonly ActiveSpeaker[]; dominantId: string | null };
  /** Subscribe-only participants of the session (they are counted, not announced). */
  "listeners.changed": { count: number };
  "local.published": { source: TrackSource; track: MediaStreamTrack };
  "local.unpublished": { source: TrackSource };
  /** SFrame frames dropped since the previous report, by reason. */
  "e2ee.errors": Record<string, number>;
  /**
   * A recorded `e2ee` session's join offered a recording key the app did not pin or approve (`e2ee.recording`): no key
   * epoch is sealed to it, so this publisher's media cannot be played from the recording (S85). Once per key.
   */
  "e2ee.recording_key_refused": RecordingKeyRefused;
  error: BeamMediaError;
};
