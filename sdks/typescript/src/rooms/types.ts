import type * as AgentApi from "./agent-api/schemas.js";

/*
 * Shapes of the Rooms APIs, as the coordinator and the local Beam agent answer them (snake_case,
 * unchanged). Timestamps are RFC 3339 strings. Durations inside a channel's policy
 * (`qos.max_latency`, `persistence.max_age`, `limits.deduplication_window`,
 * `limits.publication_ttl`) are integer nanoseconds. Readers ignore fields they do not know, so
 * every answer may carry more than is typed here.
 */

export type RoomState = "creating" | "active" | "suspended" | "closing" | "closed" | "failed";
export type RoomMembershipState = "invited" | "active" | "left" | "revoked" | "expired";
export type RoomMembershipKind = "agent" | "object_storage" | "webhook";
export type RoomPresence = "online" | "offline";
export type RoomInvitationState = "active" | "exhausted" | "revoked" | "expired";
export type RoomChannelState = "draft" | "active" | "closing" | "closed" | "failed";
export type RoomChannelKind = "message" | "stream" | "datagram" | "request-reply" | "object" | "media";
/** `room`: every member sees the channel; `restricted`: only members granted it. */
export type RoomChannelVisibility = "room" | "restricted";
/** What a grant lets its subject do on a channel. `process` is for media channels only. */
export type RoomChannelAction = "discover" | "publish" | "subscribe" | "manage" | "request" | "respond" | "observe" | "process";
export type RoomGrantSubjectType = "member" | "role";
export type RoomPersistenceMode = "none" | "sender_local" | "receiver_local";
export type RoomDeliveryReliability = "best_effort" | "reliable";
export type RoomAcknowledgementPolicy = "none" | "accepted" | "delivered";
export type RoomBackpressurePolicy = "reject" | "disconnect" | "drop_oldest";
export type RoomOrderingPolicy = "none" | "per_publisher" | "per_flow";
export type RoomQoSClass = "bulk" | "standard" | "interactive";
export type RoomWebhookState = "pending" | "active" | "degraded" | "paused";
export type RoomWebhookPayloadMode = "envelope" | "raw";

export interface Room {
  room_id: string;
  organization_id: string;
  owner_member_id: string;
  owner_principal_id: string;
  state: RoomState;
  version: number;
  authorization_epoch: number;
  plan_version: number;
  /** `off` (the default, also when absent) or `direct`. */
  peer_policy?: string;
  created_at: string;
  updated_at: string;
  closed_at?: string;
  [field: string]: unknown;
}

/** A room as its organization reads it: `api_key_id` is the key that pays for it. */
export interface ManagedRoom extends Room {
  api_key_id?: string;
  label: string;
}

export interface RoomMembership {
  member_id: string;
  room_id: string;
  kind: RoomMembershipKind;
  principal_id: string;
  agent_id?: string;
  host_member_id?: string;
  host_agent_id?: string;
  resource_id?: string;
  display_name?: string;
  state: RoomMembershipState;
  version: number;
  owner?: boolean;
  role_ids?: string[];
  /** Direct room permissions; present only to a reader holding `room:permissions:read`. */
  permissions?: string[];
  presence: RoomPresence;
  presence_version: number;
  lease_version: number;
  lease_expires_at?: string;
  created_at: string;
  updated_at: string;
  left_at?: string;
  [field: string]: unknown;
}

export interface RoomInvitationChannelAccess {
  channel_id: string;
  actions: RoomChannelAction[];
}

export interface RoomInvitation {
  invitation_id: string;
  room_id: string;
  issued_by_member_id: string;
  bound_principal_id?: string;
  bound_agent_id?: string;
  state: RoomInvitationState;
  version: number;
  max_uses: number;
  use_count: number;
  role_ids?: string[];
  channel_access?: RoomInvitationChannelAccess[];
  expires_at: string;
  created_at: string;
  updated_at: string;
  revoked_at?: string;
  [field: string]: unknown;
}

export interface RoomChannelDeliveryPolicy {
  reliability: RoomDeliveryReliability;
  acknowledgement: RoomAcknowledgementPolicy;
  backpressure: RoomBackpressurePolicy;
}

export interface RoomChannel {
  channel_id: string;
  room_id: string;
  name: string;
  kind: RoomChannelKind;
  content_type: string;
  schema_ref?: string;
  visibility: RoomChannelVisibility;
  state: RoomChannelState;
  channel_revision: number;
  authorization_epoch: number;
  key_epoch: number;
  rotation_required?: boolean;
  delivery: RoomChannelDeliveryPolicy;
  /** `max_age` in nanoseconds. */
  persistence: { mode: RoomPersistenceMode; allowed_modes?: RoomPersistenceMode[]; max_bytes?: number; max_age?: number };
  ordering: RoomOrderingPolicy;
  /** `max_latency` in nanoseconds. */
  qos: { class: RoomQoSClass; max_latency: number; preferred_rate_bps: number };
  /** `deduplication_window` and `publication_ttl` in nanoseconds. */
  limits: Record<string, number>;
  created_by_member_id: string;
  created_at: string;
  updated_at: string;
  closed_at?: string;
  [field: string]: unknown;
}

export interface RoomChannelGrant {
  grant_id: string;
  room_id: string;
  channel_id: string;
  subject_type: RoomGrantSubjectType;
  subject_id: string;
  actions: RoomChannelAction[];
  state: "active" | "revoked";
  version: number;
  granted_by_member_id: string;
  created_at: string;
  updated_at: string;
  revoked_at?: string;
  [field: string]: unknown;
}

export interface RoomRole {
  role_id: string;
  room_id: string;
  name: string;
  /** The built-in template (`owner`, `admin`, `member`) or a custom role's. */
  template: string;
  built_in?: boolean;
  permissions?: string[];
  version: number;
  [field: string]: unknown;
}

export interface RoomMemberRole {
  room_id: string;
  member_id: string;
  role_id: string;
  state: string;
  version: number;
  [field: string]: unknown;
}

/** How the caller reaches a room: `organization` for an organization API key. */
export interface RoomAccess {
  scope: "organization" | "membership";
  role?: "owner" | "admin" | "member";
  read_only: boolean;
  can_manage?: boolean;
}

/** One room of {@link BeamRoomsClient.listRooms}. */
export interface RoomListEntry {
  room: Room;
  access: RoomAccess;
  membership?: RoomMembership;
}

/** A room as {@link BeamRoomsClient.getRoom} reads it. */
export interface RoomView {
  room: ManagedRoom;
  access: RoomAccess;
  membership?: RoomMembership;
}

/** Everything {@link BeamRoomsClient.getSnapshot} reads about a room in one call. */
export interface RoomSnapshot extends RoomView {
  memberships: RoomMembership[];
  roles: RoomRole[];
  member_roles: RoomMemberRole[];
  channels: RoomChannel[];
  authorization_epoch: number;
  /** Present when the key holds `rooms:read` and the reader may manage the room. */
  grants?: RoomChannelGrant[];
  /** Present when the key holds `rooms:read` and the reader may manage the room. */
  invitations?: RoomInvitation[];
  member_permissions?: Array<Record<string, unknown>>;
}

/** The channels of a room and the room's authorization epoch they were read at. */
export interface RoomChannelList {
  channels: RoomChannel[];
  authorization_epoch: number;
}

export interface CreatedRoom {
  room: ManagedRoom;
  /** The organization's owner membership of the new room. */
  owner_membership: RoomMembership;
}

/** The answer of {@link BeamRoomsClient.addAgent}. */
export interface RoomAgentAddition {
  /** The agent's membership: new, readmitted, or the active one it already had. */
  membership: RoomMembership;
  /** The role the call resolved; the agent holds it unless it is the room owner (`member_role: null`). */
  role: RoomRole;
  /** The agent's hold on `role`; `null` for the room owner's own membership. */
  member_role: RoomMemberRole | null;
  authorization_epoch: number;
  /** `true` when this call admitted the agent (HTTP 201), `false` when it already was a member. */
  created: boolean;
  /** The one-use invitation the coordinator issued and redeemed for the agent, when it did. */
  invitation_id?: string;
  /** `true` when a membership the room had ended was readmitted with its member ID. */
  readmitted?: boolean;
  [field: string]: unknown;
}

export interface CreatedInvitation {
  invitation: RoomInvitation;
  /**
   * The invitation's bearer, returned once: the joining agent redeems it. Treat it as a secret
   * until it is used or revoked; never log it.
   */
  invitation_token: string;
}

export interface ChannelChange {
  channel: RoomChannel;
  authorization_epoch: number;
}

export interface GrantChange {
  grant: RoomChannelGrant;
  channel: RoomChannel;
  authorization_epoch: number;
}

/** A webhook member of a room. Its view never carries the webhook URL or secret. */
export interface RoomWebhook {
  member_id: string;
  room_id: string;
  host_member_id?: string;
  host_agent_id?: string;
  presence?: RoomPresence;
  host_presence?: RoomPresence;
  state: RoomWebhookState;
  reason?: string;
  url_fingerprint?: string;
  host_name?: string;
  payload_mode: RoomWebhookPayloadMode;
  max_file_bytes: number;
  durable?: boolean;
  version: number;
  upgrade_required_member_ids?: string[];
  keys_pending_channel_ids?: string[];
  [field: string]: unknown;
}

/** A machine identity the coordinator created from an invitation (`POST /v1/agents/enroll-room`). */
export interface RoomEnrolledAgent {
  agent_id: string;
  organization_id: string;
  label: string;
  public_key: string;
  public_key_fingerprint: string;
  room_join_only?: boolean;
  created_at: string;
  updated_at: string;
  [field: string]: unknown;
}

export interface RoomAgentEnrollment {
  agent: RoomEnrolledAgent;
  credential_id: string;
  /** The agent's credential, returned once. A secret: store it like a password, never log it. */
  api_key: string;
  membership: RoomMembership;
  /** The Ed25519 private key the identity is bound to, as PKCS #8 PEM. A secret, like `api_key`. */
  privateKeyPem: string;
}

/** The local agent's `GET /v1/status`. */
export type LocalAgentStatus = AgentApi.Status;

/** A room as the local agent holds it for its own membership. */
export type LocalRoomRecord = AgentApi.RoomRecord;

/** The local agent's machine identity after an invitation enrollment. */
export interface LocalAgentConnection {
  registered: boolean;
  connected: boolean;
  state: string;
  coordinator_url?: string;
  agent_id?: string;
  organization_id?: string;
  label?: string;
  room_join_only?: boolean;
  last_error?: string;
  [field: string]: unknown;
}

/** The outcome of a message publish through the local agent. */
export type RoomPublishResult = AgentApi.PublishResult;

/** A delivered message with its bytes decoded: `data` is `payload` (base64) as bytes. */
export type WithData<T> = T & {
  /** The message bytes, decoded from `payload` by the SDK. */
  data: Uint8Array;
};

/**
 * One message received on a channel, with its metadata (`publisher`, `mentions`,
 * `mentions_me`). `payload` is the message as base64 (the agent's encoding), `text` its UTF-8 text
 * for a `text/*` type, and `data` the decoded bytes.
 */
export type RoomMessage = WithData<AgentApi.MessageDelivery>;

/** One kept message of a channel's history. */
export type RoomHistoryMessage = WithData<AgentApi.HistoryMessageDelivery>;

/** A page of a channel's history, oldest first. */
export type RoomHistoryPage = Omit<AgentApi.HistoryResponse, "messages"> & { messages: RoomHistoryMessage[] };

/** One whisper received live: `member_id` is the sender, `channel_id` the pair channel. */
export type RoomWhisper = WithData<AgentApi.WhisperMessage>;

/** One kept whisper. */
export type RoomWhisperHistoryEntry = WithData<AgentApi.WhisperHistoryEntry>;

/** A page of kept whispers, oldest first. */
export type RoomWhisperHistoryPage = Omit<AgentApi.WhisperHistoryResponse, "whispers"> & { whispers: RoomWhisperHistoryEntry[] };

/** One event of the agent's event stream or inbox; a `message` or `whisper` event carries its message with `data`. */
export type RoomEvent = Omit<AgentApi.Event, "message"> & { message?: RoomMessage };

/** A batch of an inbox consumer. */
export type RoomEventInboxBatch = Omit<AgentApi.EventInboxBatch, "events"> & { events: RoomEvent[] };
