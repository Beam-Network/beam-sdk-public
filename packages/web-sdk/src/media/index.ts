/**
 * `@beam-network/web-sdk/media`: calls, stages and broadcasts with media tokens
 * from your backend (docs/web-sdk/media.md).
 *
 * Public names, mirrored by the mobile and server SDKs: `connect`, `Call`,
 * `Stage`, `Player`, `E2eeRecordingPlayer`, `customerKeyProvider`,
 * `gatewayKeyProvider`, `mlsKeyProvider`, `BeamMediaError`.
 */

export { connect } from "./connect.js";
export type { ConnectOptions, MediaSession } from "./connect.js";
export { Call } from "./call.js";
export type { CallOptions } from "./call.js";
export { Stage } from "./stage.js";
export type { StageOptions } from "./stage.js";
export { Player, protectedPlaybackSupported } from "../player/player.js";
export type { PlayerEvents, PlayerOptions, PlayerState, Rendition } from "../player/player.js";
export type { HlsConstructor } from "../player/hls.js";
export type { LiveCatchUpMode, LiveWindow, PlayerLiveState } from "../player/live.js";
export { E2eeRecordingPlayer, e2eeRecordingSupport } from "../player/record/player.js";
export type { E2eeRecordingPlayerEvents, E2eeRecordingPlayerOptions, RecordedTrack } from "../player/record/player.js";
export type { RecordingUnseal, SealedRecordingKey } from "../player/record/keys.js";
export { RealtimeSession } from "./rtc/session.js";
export { RemoteTrack } from "./rtc/remote-track.js";

export { customerKeyProvider, gatewayKeyProvider, mlsKeyProvider } from "./e2ee/keys.js";
export type { KeyProvider, KeyRequest, MediaKeys, MlsGroupKeySource, MlsKeyProviderOptions } from "./e2ee/keys.js";
export { memberMediaAccess } from "./member.js";
export type { MemberMediaAccess } from "./member.js";
export { e2eeSupport } from "./e2ee/controller.js";
export type { E2eeMode, E2eeOptions } from "./e2ee/controller.js";
export type {
  E2eeRecordingOptions,
  OfferedRecordingKey,
  RecordingKeyRefusalReason,
  RecordingKeyRefused,
} from "./e2ee/recording-keys.js";

export { BeamMediaError, isMediaError } from "./errors.js";
export type { KnownMediaErrorCode, MediaErrorCode } from "./errors.js";
export type { TokenRequestReason, TokenSource } from "./token.js";
export { SDK_VERSION } from "./version.js";

export type {
  ActiveSpeaker,
  CloseReason,
  DeliveryProfile,
  Participant,
  ParticipantActivity,
  ParticipantKind,
  ParticipantLeftReason,
  ParticipantRole,
  ProtectionMode,
  PublishCameraOptions,
  PublishMicrophoneOptions,
  PublishMusicOptions,
  PublishScreenOptions,
  RealtimeEvents,
  RealtimeOptions,
  SessionState,
  SubscribeOptions,
  TrackCodec,
  TrackInfo,
  TrackKind,
  TrackLayer,
  TrackSource,
  VideoSize,
} from "./types.js";

export { PARTICIPANT_ACTIVITIES_MAX, PARTICIPANT_ACTIVITIES, PARTICIPANT_KINDS } from "./rtc/bots.js";

export { camera, media, microphone, screen, stopStream } from "./capture.js";
