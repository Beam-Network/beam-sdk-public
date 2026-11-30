/**
 * Beam media for customer backends (`@beam-network/web-sdk-server/media`), after
 * the Beam media specification (https://docs.b1m.ai/docs/media):
 *
 * - `MediaTokenSigner`: mint `beam-media-token/v1` tokens with the project's Ed25519 key.
 * - `MediaApiClient`: every Media API route (projects, keys, sessions, broadcast channels,
 *   stream keys, recordings, usage, webhooks, content keys) plus the directory join and QoE beacons.
 * - `verifyMediaWebhook`: Standard Webhooks verification with typed events.
 * - `MediaKeyIssuer` / `createMediaKeyEndpoint`: the customer key provider of `e2ee` sessions
 *   (`beam-media-keys/v1`, one unique sender pair per document).
 *
 * @example
 * ```ts
 * import { MediaApiClient, MediaTokenSigner } from "@beam-network/web-sdk-server/media";
 *
 * const api = new MediaApiClient({ apiKey: process.env.BEAM_API_KEY! });
 * const session = await api.createSession({ project_id: projectId, delivery_profile: "interactive" });
 * // A broadcast without a GPU: the publisher's H.264 is copied as one rendition (spec 12.3).
 * const live = await api.createSession({ project_id: projectId, delivery_profile: "broadcast", ladder: "source" });
 * const signer = await MediaTokenSigner.create({ projectId, keyId: "k-2026-11", privateKey: process.env.BEAM_MEDIA_KEY! });
 * const { token } = await signer.mint({ session: session.id, role: "publish", identity: user.id, name: user.name });
 * ```
 */

export { MediaApiClient } from "./api.js";
export type {
  ClearKeyLicense,
  CreateManagedTokenRequest,
  CreateMediaChannelRequest,
  CreateMediaSessionRequest,
  JoinOptions,
  JoinResponse,
  MediaApiClientOptions,
  MediaChannel,
  MediaChannelErrorCode,
  MediaChannelStandbyError,
  MediaChannelTemplateRequest,
  MediaContentKey,
  MediaLiveView,
  MediaProject,
  MediaRecording,
  MediaSession,
  MediaSessionParticipant,
  MediaSigningKey,
  MediaStreamKey,
  MediaTopology,
  MediaUsageRow,
  MediaWebhookEndpoint,
  MediaWebhookEventType,
  MemberTokenRequest,
  MemberTokenResponse,
  Page,
  PlaybackTokenRequest,
  PlaybackTokenResponse,
  QoEBeacon,
  RoomChannelMediaSettings,
  UpdateMediaChannelRequest,
} from "./api.js";

export { MediaApiError, MediaIngestInactiveError, MediaKeyError, MediaWebhookError } from "./errors.js";
export type { MediaIngestInactiveReason, MediaWebhookErrorCode } from "./errors.js";

export {
  DEFAULT_MEDIA_TOKEN_TTL_SECONDS,
  MediaTokenSigner,
  ed25519SeedFrom,
  generateMediaSigningKey,
  mediaPublicKeyOf,
  randomTokenNonce,
} from "./signer.js";
export type {
  GeneratedMediaSigningKey,
  MediaSigningKeyInput,
  MediaTokenSignerOptions,
  MintMediaTokenOptions,
  MintedMediaToken,
} from "./signer.js";

export { createMediaWebhookHandler, verifyMediaWebhook, verifyMediaWebhookRequest } from "./webhooks.js";
export type { MediaWebhookEvent, VerifyMediaWebhookOptions, WebhookHeaders } from "./webhooks.js";

export {
  MEDIA_KEY_COUNTER_MAX,
  MediaKeyIssuer,
  createMediaKeyEndpoint,
  memoryEpochStore,
  memorySenderCounterStore,
} from "./keys.js";
export type {
  EpochStore,
  MasterSecretSource,
  MediaKeyEndpointOptions,
  MediaKeyIssuerOptions,
  MediaKeys,
  SenderCounterStore,
} from "./keys.js";

export { MEDIA_SDK_CLIENT, MEDIA_SDK_VERSION } from "./version.js";

// The frozen contract primitives, for backends that need them directly.
export {
  DEFAULT_TOKEN_AUDIENCE,
  TOKEN_ROLES,
  TRACK_SOURCES,
  TokenError,
  TokenVerifier,
  E2EE_MEMBERS_ONLY,
  authorizeToken,
  membersOnlyRefused,
  parseTokenUnverified,
  roleIncludes,
  verifyToken,
} from "../contracts/token.js";
export type {
  BroadRegion,
  TokenClaims,
  TokenDenyList,
  TokenErrorCode,
  TokenKey,
  TokenRole,
  TokenVerifyContext,
  TrackSource,
} from "../contracts/token.js";
export {
  CHANNEL_ERROR_CODES,
  CHANNEL_STREAM_KEYS_MAX,
  MEMBER_CLIENT_PATTERN,
  SESSION_STREAM_KEYS_MAX,
  SESSION_IDLE_END_MAX_S,
  SESSION_IDLE_END_MIN_S,
  SESSION_START_GRACE_DEFAULT_S,
  SESSION_START_GRACE_MAX_S,
  SESSION_START_GRACE_MIN_S,
  WEBHOOK_EVENT_TYPES,
  webhookBodySchema,
  webhookEventDataSchemas,
} from "../contracts/wire.js";
export { deriveCustomerBaseKey } from "../contracts/sframe.js";
// Broadcast channels (spec 9.4, S60): a channel's stable RTMP/SRT name and URLs for an edge domain.
export { channelIngestHostname, channelIngestUrls } from "../contracts/signed.js";
// Source ladders (spec 6.1, 9.3, 12.3, S52): `createSession({ ..., ladder: "source" })` asks a
// broadcast for the publisher's H.264 copied as one rendition (no GPU); resources show the object.
export {
  SOURCE_LADDER_KEYWORD,
  SOURCE_RENDITION_ID,
  encodedRenditionCount,
  isSourceLadder,
  ladderNeedsEncoder,
  sourceLadder,
} from "../contracts/topology.js";
export type { TranscodeLadder } from "../contracts/topology.js";
export { INGEST_DISCONNECT_REASONS, resolveLadderRequest } from "../contracts/wire.js";
export type { LadderRequest } from "../contracts/wire.js";
