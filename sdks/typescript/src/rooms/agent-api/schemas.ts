// Generated from specs/agent-api/openapi.json by scripts/agent-api-codegen.mjs. Do not edit:
// run `npm run generate:agent-api` after the contract changes.

/*
 * The schemas of the Beam Agent API 1.0.0 (local API 14): every
 * request body, answer and stream line, with the contract's JSON field names. Answers may carry
 * fields added after this contract; requests are strict (the agent refuses an unknown field).
 */

export interface AcceptHostedMemberRequest {
  roles?: string[];
  /** Each role's own settings, by role name. */
  role_config?: Record<string, unknown>;
  /** Makes the member a replica of this group: the host enrolls it and runs its bundle only while it holds the group's lease. */
  replica_group?: string;
}

/** Accept a pending webhook. Give `url` and `secret` for an HTTPS target, or `exec` for a local command (a local bot). The target stays on this agent. */
export interface AcceptWebhookRequest {
  url?: string;
  secret?: string;
  allow_private?: boolean;
  /** Known values: `envelope`, `raw`. */
  payload_mode?: string;
  max_file_bytes?: number;
  durable?: boolean;
  /** How long the host polls for an asynchronous reply (60 to 86400). */
  async_reply_window_seconds?: number;
  /** `all` (default) or `mentions`. */
  delivery?: string;
  exec?: ExecTarget;
}

export interface AppMemberCancelCallResponse {
  room_id: string;
  request_id: string;
  cancel_sent: boolean;
}

export interface AppMemberListMethodsResponse {
  room_id: string;
  methods: RPCMethod[];
}

export interface AppMemberListenEvent {
  type: "ready" | "message" | "ended";
  publication_id?: string;
  publisher_member_id?: string;
  content_type?: string;
  text?: string;
  payload_base64?: string;
  channel_seq?: number;
  reply_to_publication_id?: string;
  mentions?: string[];
  received_at?: string;
}

export interface AppMemberPublishRequest {
  content_type?: string;
  literal?: string;
  payload_base64?: string;
}

export interface AppMemberPublishResult {
  publication_id: string;
  member_id: string;
}

export interface AppMemberRemoveMethodResponse {
  room_id: string;
  method: string;
  removed: boolean;
}

/** An app token's record. The token itself is shown once, at creation. */
export interface AppToken {
  token_id: string;
  name: string;
  scopes: Array<"status:read" | "rooms:read" | "rooms:manage" | "messages:read" | "messages:write" | "whispers:read" | "whispers:write" | "webhooks:manage" | "objects:read" | "objects:write" | "rpc:call" | "rpc:serve" | "streams:open" | "db:read" | "db:write" | "state:read" | "state:write" | "leases:hold" | "keep:manage" | "history:read" | "drive:read" | "drive:write">;
  /** The rooms the token is restricted to; absent means every room. */
  rooms?: string[];
  created_at: string;
  expires_at?: string;
  last_used_at?: string;
  /** The member the token is bound to (RP6). */
  member_id?: string;
}

export interface AppTokenCreated {
  app_token: AppToken;
  /** The token. This answer is the only time it is shown. */
  token: string;
}

export interface AppTokenList {
  app_tokens: AppToken[];
}

export interface AppTokenRequest {
  name: string;
  scopes: Array<"status:read" | "rooms:read" | "rooms:manage" | "messages:read" | "messages:write" | "whispers:read" | "whispers:write" | "webhooks:manage" | "objects:read" | "objects:write" | "rpc:call" | "rpc:serve" | "streams:open" | "db:read" | "db:write" | "app-members:act" | "state:read" | "state:write" | "leases:hold" | "keep:manage" | "history:read" | "drive:read" | "drive:write">;
  rooms?: string[];
  /** Zero or absent means the default, 90 days. */
  expires_in_seconds?: number;
  /** Binds the token to an app or hosted member this agent runs (RP6). Requires exactly the `app-members:act` scope, and that scope requires it. `rooms`, when given, should name the member's room: the member routes are refused for any other. */
  member_id?: string;
}

export interface AppTokenRevoked {
  revoked: boolean;
  app_token: AppToken;
}

/** Turns the automatic catch-up on or off: a pass when the agent starts and when this membership becomes active again. */
export interface AutoCatchUpRequest {
  auto: boolean;
}

/** Starts a backfill. All optional: `after_seq` (default: the start this member may receive), `keeper_member_id` (default: every keeper, in turn), `max_messages` (1 to 1000000, default 10000). */
export interface BackfillRequest {
  after_seq?: number;
  keeper_member_id?: string;
  max_messages?: number;
}

/** A backfill job (RP5b). It accepts a served entry only when the coordinator's log names it identically (sequence, publication id, publisher): `rejected` counts the others, `missing` the entries the log names that no keeper served, `unverifiable` the sequences below the log's floor. A log entry that carries its MLS record is opened here: `authenticated` counts those of `imported`. The other imported messages are the keeper's word: they read back with `content_verified: false` and `source` the keeper, until an authenticated delivery of the same publication replaces them. */
export interface BackfillStatus {
  backfill_id: string;
  channel_id: string;
  duplicates: number;
  ended_at?: string;
  error?: string;
  first_seq: number;
  head_seq: number;
  imported: number;
  keeper_member_ids: string[];
  missing: number;
  next_seq: number;
  rejected: number;
  room_id: string;
  started_at: string;
  state: "running" | "completed" | "failed";
  unverifiable: number;
  authenticated: number;
}

export interface CallEvent {
  type: "accepted" | "part" | "final" | "error";
  request_id: string;
  target_member_id?: string;
  method?: string;
  deadline?: string;
  seq?: number;
  parts?: number;
  error?: RPCError;
  replayed?: boolean;
  parts_truncated?: boolean;
  content_type?: string;
  /** A JSON value (exclusive with payload_base64). */
  payload?: unknown;
  payload_base64?: string;
}

export interface CallInput {
  target_member_id?: string;
  method: string;
  request_id?: string;
  timeout_ms?: number;
  stream?: boolean;
  content_type?: string;
  /** A JSON value (exclusive with payload_base64). */
  payload?: unknown;
  payload_base64?: string;
  /** A replica group's id or name, instead of `target_member_id`: the call goes to the group's active replica with its fencing token, and is sent again (at most twice) to the replica resolved next when the one called refuses it before running it (`replica_not_active`, `stale_fencing_token`), with the same request id and within the call's timeout. A request that ran is answered from the replica's journal, never refused; the request-id dedupe is each replica's own. */
  group?: string;
}

export interface CallResult {
  request_id: string;
  target_member_id: string;
  method: string;
  parts: CallEvent[];
  final?: CallEvent;
  error?: RPCError;
  replayed?: boolean;
}

export interface CancelCallResponse {
  room_id: string;
  request_id: string;
  cancel_sent: boolean;
}

export interface Capabilities {
  room_id: string;
  channel_id?: string;
  ads: CapabilityAdView[];
  rejected?: CapabilityAdRejection[];
  rejections?: Record<string, number>;
}

export interface CapabilityAdRejection {
  member_id: string;
  reason: "invalid" | "signature" | "member_mismatch" | "room_mismatch" | "agent_mismatch" | "key_changed" | "expired" | "issued_in_future";
  at: string;
}

/** One member's valid capability ad. `sections` is an open map: `methods` (CapabilityMethod list), `models`, `load` ({inflight, max_concurrency, methods}); `replicas` (ReplicaAdEntry list, RP7b: the replica groups the member serves, and for the active replica its fencing token and lease deadline, a routing hint callers verify against the group's signed binding; the fencing token stays authoritative); `ports` and `databases` are reserved. */
export interface CapabilityAdView {
  member_id: string;
  agent_id: string;
  self?: boolean;
  sequence: number;
  issued_at: string;
  expires_at: string;
  received_at: string;
  public_key: string;
  /** Named sections, each a JSON value. */
  sections: Record<string, unknown>;
}

export interface CapabilityLoad {
  inflight: number;
  max_concurrency?: number;
  methods: number;
}

export interface CapabilityMethod {
  name: string;
  schema_ref?: string;
  response_schema_ref?: string;
  description?: string;
  streaming?: boolean;
  max_concurrency?: number;
}

/** Asks depots now for the objects this member missed, on `channel_id` or every object channel. */
export interface CatchUpRequest {
  channel_id?: string;
}

/** One re-send asked: the depot and the resent publication, or `error` when no depot re-sent it. */
export interface CatchUpRequested {
  channel_id: string;
  depot_member_id?: string;
  error?: string;
  publication_id: string;
  resent_publication_id?: string;
  sha256?: string;
  size_bytes?: number;
  /** The member who published the original object. */
  publisher_member_id?: string;
}

/** A catch-up: the depots of the room and the re-sends asked. `auto` reports the automatic catch-up (on start and on return). */
export interface CatchUpResult {
  auto: boolean;
  depot_member_ids: string[];
  requested: CatchUpRequested[];
  room_id: string;
}

/** A typed channel of a Room. */
export interface Channel {
  channel_id: string;
  room_id: string;
  name: string;
  /** Known values: `message`, `stream`, `datagram`, `request-reply`, `object`, `media`. */
  kind: string;
  content_type: string;
  schema_ref?: string;
  /** Known values: `room` (every member can discover it), `restricted` (only grant holders). */
  visibility: string;
  /** Known values: `draft` (created, keys not active yet), `active`, `closing`, `closed`, `failed`. A channel carries traffic only once `active`. */
  state: string;
  /** Revision of the channel policy; pass it as `expected_channel_revision`. */
  channel_revision: number;
  authorization_epoch: number;
  key_epoch: number;
  rotation_required?: boolean;
  delivery: DeliveryPolicy;
  persistence: PersistencePolicy;
  /** Known values: `none`, `per_publisher`, `per_flow`, `total`. `total` makes the coordinator assign every message a channel sequence (`channel_seq`), the same order for every member. */
  ordering: string;
  log?: ChannelLogPolicy;
  qos: QoSIntent;
  limits: ResourceLimits;
  created_by_member_id: string;
  created_at: string;
  updated_at: string;
  closed_at?: string;
  rotation_revision?: number;
}

/** One channel, with the MLS automation's view of it when this agent runs one. */
export interface ChannelDetail {
  channel: Channel;
  provisioning?: ChannelProvisioning;
}

/** An additive channel grant to a role or a member. */
export interface ChannelGrant {
  grant_id: string;
  room_id: string;
  channel_id: string;
  /** Known values: `role`, `member`. */
  subject_type: string;
  subject_id: string;
  /** Known values: `discover`, `publish`, `subscribe`, `manage`, `request`, `respond`, `observe`, `process`. */
  actions: string[];
  /** Known values: `active`, `revoked`. */
  state: string;
  version: number;
  granted_by_member_id: string;
  created_at: string;
  updated_at: string;
  revoked_at?: string;
  /** When subscribe last became effective through this grant (set when an active grant gains `subscribe`, kept while it holds it, absent when it does not). The channel log dates a reader's admission from it. */
  subscribe_since?: string;
}

/** Requested resource limits of a channel. */
export interface ChannelLimitsInput {
  max_payload_bytes?: number;
  max_rate_bps?: number;
  max_inflight?: number;
  max_queue_messages?: number;
  max_queue_bytes?: number;
  max_subscribers?: number;
  max_fanout_degree?: number;
  max_tree_depth?: number;
  deduplication_window_seconds?: number;
  publication_ttl_seconds?: number;
}

/** The channels this member can see. */
export interface ChannelList {
  channels: Channel[];
  /** Room authorization epoch after the call. */
  authorization_epoch: number;
}

/** The coordinator log of a `total` ordering channel (channel-log/v1): how long and how much MLS ciphertext the coordinator retains so that a member that was offline replays what it missed. Both zero (or the object absent) keeps only the sequence index. Accepted only with `ordering: total`. */
export interface ChannelLogPolicy {
  /** Retention window, 0 to 2592000 (30 days). */
  retain_seconds: number;
  /** Retained ciphertext cap, 0 to 1073741824 (1 GiB); the oldest records are dropped first. */
  max_bytes: number;
  /** How long the sequence index (ids, no ciphertext) lives, 0 to 31536000 (one year); an index row lives max(retain_seconds, index_retain_seconds, 24 h). A requester verifies keeper-served history only while the log indexes it (RP5b). */
  index_retain_seconds?: number;
}

/** Requested retention policy of a channel. */
export interface ChannelPersistenceInput {
  /** `none`, `sender_local` or `receiver_local`. */
  mode?: string;
  /** Known values: `none`, `sender_local`, `receiver_local`. */
  allowed_modes?: string[];
  max_bytes?: number;
  max_age_seconds?: number;
}

/** What the MLS automation is doing for a channel. */
export interface ChannelProvisioning {
  /** Known values: `bootstrapping`, `awaiting_ack`, `joining`, `rekeying`, `active`. */
  phase: string;
  /** Passes in the current phase. */
  attempts: number;
  /** When the current phase began. */
  since: string;
  last_change: string;
  last_error?: string;
  key_epoch?: number;
  /** The coordinator's reason that no MLS delivery controller is elected. */
  controller_unavailable?: MLSControllerUnavailable;
}

/** Requested QoS intent of a channel. */
export interface ChannelQoSInput {
  /** `bulk`, `standard` or `interactive`. */
  class?: string;
  max_latency_millis?: number;
  preferred_rate_bps?: number;
}

/** One channel. */
export interface ChannelResult {
  channel: Channel;
  /** Room authorization epoch after the call. */
  authorization_epoch: number;
}

/** One attestation of a checkpoint. */
export interface CheckpointAttestation {
  attester_member_id: string;
  /** base64url SHA-256 of the state or drive before the marker (`btr.CheckpointHasher`). */
  digest: string;
  /** The attestation's own sequence. */
  channel_seq: number;
  /** Whether the attester holds `history.checkpoint` in this member's snapshot now: only a holder's attestation counts. */
  holder: boolean;
}

/** Body of a channel close. Send `{}` when no field applies: the body is required. */
export interface CloseChannelRequest {
  expected_authorization_epoch?: number;
  expected_channel_revision?: number;
}

/** The coordinator's view of an app or hosted member. */
export interface CoordinatorHostedMember {
  room_id: string;
  member_id: string;
  kind: "app" | "hosted";
  state: "proposed" | "hosted" | "ended";
  host_agent_id?: string;
  proposed_host_agent_id?: string;
  membership: Membership;
  delegation?: MemberDelegationSigned;
}

export interface CoordinatorHostedMemberEnvelope {
  hosted_member: CoordinatorHostedMember;
}

export interface CoordinatorHostedMemberList {
  hosted_members: CoordinatorHostedMember[];
}

export interface CreateAppMemberRequest {
  invitation_token: string;
  /** 1 to 64 of [a-z0-9._-], starting and ending with a letter or digit. */
  app_id: string;
  display_name?: string;
  handle?: string;
  roles?: string[];
  /** Each role's own settings, by role name. */
  role_config?: Record<string, unknown>;
  /** Makes the member a replica of this group: the host enrolls it and runs its bundle only while it holds the group's lease. */
  replica_group?: string;
}

/** Typed channel metadata. The coordinator validates the policy. */
export interface CreateChannelRequest {
  name?: string;
  /** Known values: `message`, `stream`, `datagram`, `request-reply`, `object`, `media`. */
  kind?: string;
  content_type?: string;
  schema_ref?: string;
  /** `room` or `restricted`. */
  visibility?: string;
  delivery?: DeliveryPolicy;
  persistence?: ChannelPersistenceInput;
  /** Known values: `none`, `per_publisher`, `per_flow`, `total`. `total` makes the coordinator assign every message a channel sequence (`channel_seq`), the same order for every member. */
  ordering?: string;
  log?: ChannelLogPolicy;
  qos?: ChannelQoSInput;
  limits?: ChannelLimitsInput;
  /** Compare-and-set; 0 skips the check. */
  expected_authorization_epoch?: number;
  /** When set, the channel's only grants: it is created with these member grants instead of the built-in role grants. The channel must be `restricted`, and the caller's own grant must hold `discover` and `manage`. */
  initial_grants?: InitialChannelGrant[];
}

/** A bounded invitation. */
export interface CreateInvitationRequest {
  /** Only this principal may redeem it. */
  bound_principal_id?: string;
  /** Only this agent may redeem it. */
  bound_agent_id?: string;
  /** Uses before it is exhausted. */
  max_uses?: number;
  /** Lifetime. */
  ttl_seconds?: number;
  /** Roles the new member gets. */
  role_ids?: string[];
  /** Channel actions the new member gets. */
  channel_access?: InvitationChannelAccess[];
  /** Lets the invitation admit app members (RP6): one app per redeeming principal. The issuer must hold `members.apps`. A plain invitation never admits an app. Experimental. */
  admits_apps?: boolean;
}

/** A custom role. */
export interface CreateRoleRequest {
  name: string;
  /** Compare-and-set: the mutation is refused (409) when the room moved past it. 0 or absent skips the check. */
  expected_authorization_epoch?: number;
}

/** Create a room, charged to a Beam API key. */
export interface CreateRoomRequest {
  /** Membership lease; 0 or absent uses the daemon default. */
  lease_ttl_seconds?: number;
  /** Beam API key the room is charged to. Never persisted, logged or echoed. Missing: `400 api_key_required`. */
  api_key: string;
}

/** A webhook member, hosted by another member's agent. */
export interface CreateWebhookRequest {
  display_name: string;
  host_member_id: string;
  grants: WebhookGrant[];
  /** `envelope` (default) or `raw`. */
  payload_mode?: string;
  max_file_bytes?: number;
}

export interface DatabaseColumn {
  name?: string;
  /** The type family, which decides the JSON encoding of the column's values (docs/room-platform/rp5c-db-role.md, Values): numeric and money as strings, json as {"$json": value}, bytes as {"$base64": ...}. */
  type?: "null" | "boolean" | "integer" | "float" | "numeric" | "money" | "text" | "uuid" | "bytes" | "timestamp" | "date" | "time" | "json" | "other" | "any";
  db_type?: string;
}

export interface DatabaseConsentEntry {
  name?: string;
  engine: "sqlite" | "postgres";
  path?: string;
  url?: string;
  url_env?: string;
  access?: "read-only" | "read-write";
  rooms: string[];
  max_rows?: number;
  statement_timeout_ms?: number;
  /** Connections of each pool (a read pool, and a write pool for a read-write entry): default 4, at most 32. */
  max_connections?: number;
  /** A replica group id (letters, digits, '_', '.', '-'): members serving one name under one group are interchangeable for callers, so every member in a group is trusted with the group's calls. Published in the ad. */
  group?: string;
  /** PostgreSQL: serve through an account with server-level powers (a superuser, a member of one, or of pg_execute_server_program, pg_read_server_files or pg_write_server_files). The room's db.read holders then get those powers on the database host (run programs, read and write its files). Without it such an account is refused. Recommended: a dedicated role with only the grants the room should have, SELECT-only for a read-only entry. */
  allow_server_access?: boolean;
  description?: string;
  /** The app or hosted member of this agent that serves the entry (RP7b): only that member's `db` role serves it, and the agent's own member never does. Without it, the agent's own member serves the entry and no hosted member does: consent is never inherited. A name is unique per member. */
  member_id?: string;
}

/** A consent entry as saved (secrets redacted), with the database check. */
export interface DatabaseConsentSaved {
  name?: string;
  engine: "sqlite" | "postgres";
  path?: string;
  url?: string;
  url_env?: string;
  access?: "read-only" | "read-write";
  rooms: string[];
  max_rows?: number;
  statement_timeout_ms?: number;
  /** Connections of each pool (a read pool, and a write pool for a read-write entry): default 4, at most 32. */
  max_connections?: number;
  /** A replica group id (letters, digits, '_', '.', '-'): members serving one name under one group are interchangeable for callers, so every member in a group is trusted with the group's calls. Published in the ad. */
  group?: string;
  /** PostgreSQL: serve through an account with server-level powers (a superuser, a member of one, or of pg_execute_server_program, pg_read_server_files or pg_write_server_files). The room's db.read holders then get those powers on the database host (run programs, read and write its files). Without it such an account is refused. Recommended: a dedicated role with only the grants the room should have, SELECT-only for a read-only entry. */
  allow_server_access?: boolean;
  description?: string;
  /** The app or hosted member of this agent that serves the entry (RP7b): only that member's `db` role serves it, and the agent's own member never does. Without it, the agent's own member serves the entry and no hosted member does: consent is never inherited. A name is unique per member. */
  member_id?: string;
  /** The database check of a PostgreSQL entry: `passed`, or `not checked: <reason>` when the database did not answer (the pools check every connection anyway). */
  database_check?: string;
}

export interface DatabaseConsentView {
  path?: string;
  databases?: DatabaseConsentEntry[];
}

export interface DatabaseExecInput {
  sql?: string;
  params?: unknown[];
  statements?: DatabaseStatement[];
  member_id?: string;
  timeout_ms?: number;
  request_id?: string;
}

export interface DatabaseExecResult {
  request_id?: string;
  member_id?: string;
  database?: string;
  results?: DatabaseStatementResult[];
  replayed?: boolean;
}

export interface DatabaseList {
  room_id?: string;
  databases?: DatabaseOffer[];
}

export interface DatabaseOffer {
  name?: string;
  /** The replica group every provider a call may choose declares (with one engine): the bound group's providers when the offer has `group_id`, else every provider; absent otherwise. */
  group?: string;
  /** The primary: the active replica of a bound group, else the one read-write provider of a single provider or of a group. */
  primary_member_id?: string;
  /** Why a call must name its member with member_id: `ungrouped` (several members serve the name without declaring one replica group: each is its own database), `several_primaries` (the group has several read-write members: exec names one). A bound replica group wins the name: providers outside it stay listed, reachable with member_id, and never make it ambiguous. */
  conflict?: "ungrouped" | "several_primaries";
  providers?: DatabaseProvider[];
  /** The bound replica group's id (RP7): every exec and primary read to one of its replicas carries the active replica's fencing token, so only the active replica runs it; without member_id it is a group call, retried on the next active replica after a refusal before running. */
  group_id?: string;
  active?: ReplicaActive;
  /** RP7: the name resolves to a replica group whose binding lists none of the providers that carry its label (no bound replica's ad is present yet): writes and primary reads without `member_id` answer `503 replica_not_active` until a bound replica advertises, rather than reaching a member that only copied the label. */
  group_pending?: string;
}

export interface DatabaseProvider {
  member_id?: string;
  agent_id?: string;
  self?: boolean;
  engine?: string;
  access?: "read-only" | "read-write";
  /** The replica group this member's copy belongs to, as its consent declares it; kept only when a signed replica group of that name serves this database and lists and enrolls the member. */
  group?: string;
  description?: string;
  load?: CapabilityLoad;
  /** The consent declares a group that does not bind this member (no signed replica group of that name serves the database with it as an enrolled replica): the member is its own database. */
  group_unbound?: boolean;
}

/** The final answer of a query page. */
export interface DatabaseQueryEnd {
  database?: string;
  engine?: "sqlite" | "postgres";
  columns?: DatabaseColumn[];
  offset?: number;
  row_count?: number;
  truncated?: "rows" | "bytes";
  /** Set when the page stopped at a cap and more rows follow, unless the next offset passes 1 000 000 rows (page by key past it). */
  next_cursor?: string;
}

export interface DatabaseQueryEvent {
  type?: "accepted" | "rows" | "end" | "error";
  request_id?: string;
  member_id?: string;
  database?: string;
  columns?: DatabaseColumn[];
  rows?: unknown[][];
  result?: DatabaseQueryEnd;
  error?: RPCError;
  replayed?: boolean;
}

export interface DatabaseQueryInput {
  sql: string;
  params?: unknown[];
  member_id?: string;
  consistency?: "any" | "primary";
  max_rows?: number;
  max_bytes?: number;
  /** The previous page's next_cursor. A cursor is served by the member that gave it: without member_id the call goes to that member. */
  cursor?: string;
  timeout_ms?: number;
  request_id?: string;
  stream?: boolean;
}

export interface DatabaseQueryResult {
  request_id?: string;
  member_id?: string;
  database?: string;
  engine?: string;
  columns?: DatabaseColumn[];
  rows?: unknown[][];
  offset?: number;
  row_count?: number;
  truncated?: "rows" | "bytes";
  next_cursor?: string;
  replayed?: boolean;
}

export interface DatabaseStatement {
  sql: string;
  params?: unknown[];
}

export interface DatabaseStatementResult {
  rows_affected?: number;
  last_insert_id?: number;
}

export interface DelegateHostedMemberRequest {
  host_agent_id: string;
  display_name?: string;
  handle?: string;
  app_id?: string;
  role_ids?: string[];
  permissions?: string[];
  expires_in_seconds: number;
}

export interface DeleteDatabaseConsentResponse {
  name?: string;
  removed?: boolean;
}

export interface DeleteReplicaGroupResponse {
  deleted?: boolean;
}

/** One message delivered to this agent: one NDJSON line of a channel listen. */
export interface Delivery {
  /** Carrier. `local-history` marks a message written from this agent's kept history before the live ones. */
  transport?: string;
  transport_evidence?: TransportEvidence;
  publication_id: string;
  publisher_member_id: string;
  publisher_sequence: number;
  content_type: string;
  /** The message bytes, base64. */
  payload: string;
  /** The payload as text, for a `text/*` content type. */
  text?: string;
  relay_id: string;
  plan_version: number;
  /** When this agent received (or stored) it. */
  received_at: string;
  /** Set when the message is kept under `receiver_local`. */
  inbox_record_id?: string;
  /** MLS-authenticated hop count (bridges and webhook replies). */
  hop?: number;
  /** The publication this message replies to: a webhook reply's trigger (authenticated lineage) or an envelope v2 `reply_to`. */
  reply_to_publication_id?: string;
  /** 2 for a message envelope v2 (`btr.message.envelope.v2`); absent for v1. `content_type` and `payload` are then the envelope's inner ones. */
  envelope_version?: number;
  /** Envelope v2: the application's message kind, for example `acme.task.take/v1`. */
  kind?: string;
  /** Envelope v2: the schema the body follows. */
  schema_ref?: string;
  /** Envelope v2: the first message of the thread. */
  thread_root_publication_id?: string;
  /** Envelope v2: the sender's correlation ID. */
  correlation_id?: string;
  relates_to?: RelatesTo;
  /** The coordinator's sequence of the message on a `total` ordering channel (channel-log/v1): one order for every member. Absent on other channels. */
  channel_seq?: number;
  /** On a `total` ordering channel: this message is delivered after later sequences, because the listen gave its sequence up (a `channel.log_gap` event in state `unrecoverable`) before it arrived. Absent when the message is in order. */
  late?: boolean;
  /**
   * Experimental (RP5b). False when a keeper served the content and this agent could not open it from an authenticated MLS delivery or log record: the bytes are the keeper's word. A later authenticated delivery of the same publication replaces it and turns this true.
   *
   * Optional when read: agents before the Room platform's keeper (RP5b) do not send it; absent means not said.
   */
  content_verified?: boolean;
  source?: MessageSource;
}

/** A channel's delivery policy. */
export interface DeliveryPolicy {
  /** Known values: `best_effort`, `reliable`. */
  reliability: string;
  /** Known values: `none`, `accepted`, `delivered`. */
  acknowledgement: string;
  /** Known values: `reject`, `disconnect`, `drop_oldest`. */
  backpressure: string;
}

/** Per-recipient delivery evidence of a publication. */
export interface DeliveryReceipt {
  delivery_id: string;
  publication_id: string;
  recipient_member_id: string;
  /** Known values: `pending`, `accepted`, `delivered`, `failed`, `expired`, `skipped_online_only`. */
  state: string;
  attempt_id?: string;
  occurred_at: string;
  /** Known values: `relay`, `agent`. */
  source: string;
  relay_id: string;
  plan_version: number;
  error_code?: string;
  duplicate?: boolean;
  /** Nanoseconds. */
  latency?: number;
}

/** The depot role of this member in a room (RP5b): the objects it keeps (`bytes` counts each content once), the objects refused past the quota, the re-sends it made. `total_bytes` and `total_quota_bytes` are the depot's use and quota across every room (setting `room_depot_max_gib`, default 50 GiB). The depot keeps only untargeted objects, and each member gets a re-send only of what its history visibility shows. */
export interface DepotStatus {
  all_channels?: boolean;
  bytes: number;
  channel_ids?: string[];
  enabled: boolean;
  objects: number;
  permission: boolean;
  quota_bytes: number;
  refused: number;
  resends: number;
  room_id: string;
  serving: boolean;
  updated_at?: string;
  total_quota_bytes: number;
  total_bytes: number;
}

export interface Discovery {
  room_id: string;
  method: string;
  providers: MethodProvider[];
}

/** One attestation of a drive checkpoint. */
export interface DriveAttestation {
  attester_member_id: string;
  /** base64url SHA-256 of the state or drive before the marker (`btr.CheckpointHasher`). */
  digest: string;
  /** The attestation's own sequence. */
  channel_seq: number;
  /** Whether the attester holds `history.checkpoint` in this member's snapshot now: only a holder's attestation counts. */
  holder: boolean;
}

/** A checkpoint this member read (RP8). */
export interface DriveCheckpoint {
  /** The marker's sequence. */
  checkpoint_seq: number;
  /** The checkpoint covers the records through this sequence (the marker's minus 1). */
  through_seq: number;
  publisher_member_id: string;
  /** This member's digest, once its view was verified there. */
  own_digest?: string;
  attestations: DriveAttestation[];
  status: "pending" | "attested" | "disputed";
  /** The attested digest, when `attested`. */
  digest?: string;
  /** Whether this member restores from it now. */
  usable: boolean;
}

/** A drive checkpoint marker published. */
export interface DriveCheckpointPublished {
  room_id: string;
  channel_id: string;
  publication_id: string;
  /** The marker's sequence, once sequenced. */
  channel_seq?: number;
}

/** A drive's checkpoints, newest first. */
export interface DriveCheckpoints {
  room_id: string;
  channel_id: string;
  verified_through: number;
  indexed_through: number;
  /** The checkpoint the drive was restored from. */
  checkpoint_seq?: number;
  checkpoints: DriveCheckpoint[];
}

/** A fetch: `ready` with `local_path` (bytes checked against the drive operation's size and SHA-256, and the operation's state verified), `unverified` with `local_path` when the bytes match an operation whose state is not verified (`state_verified` false: the operation only a keeper restored, its size and SHA-256 the keeper's word, or a sequence before it a keeper restored or the log could not give, which could hide an operation on the same path that decides whether this one is current), or `requested` when a depot was asked to re-send it (fetch again once it arrived). */
export interface DriveFetch {
  content_type?: string;
  depot_member_id?: string;
  local_path?: string;
  path: string;
  resent_publication_id?: string;
  sha256: string;
  size_bytes: number;
  state: "ready" | "requested" | "unverified";
  version: number;
  verified: boolean;
  /** The operation's `state_verified`: `state` is `ready` only when it is true. */
  state_verified: boolean;
}

/** Fetches a drive file: the current one, or `version`. */
export interface DriveFetchRequest {
  path: string;
  version?: number;
}

/** A room drive's current files (RP5b): paths whose last applied operation is a put. `indexed_through` is the contiguous watermark: every sequence up to it was indexed or resolved as no drive operation (void, private, or below the log's floor); `unresolved` counts the sequences up to it this agent could not read (below the floor or retired), which can hide operations. `indexing` whether a listen indexes the drive now. `verified_through` is the verified frontier; a file listed with `state_verified` false may not be the path's current file. */
export interface DriveFiles {
  channel_id: string;
  files: DriveOp[];
  indexed_through: number;
  indexing: boolean;
  room_id: string;
  unresolved: number;
  /** The verified frontier: every sequence up to it was read from an authenticated copy (a delivery, a log record or an own publication). It stays below the first sequence the log could not give and the first operation a keeper restored that no authenticated copy replaced. */
  verified_through: number;
  /** The checkpoint the drive was restored from (RP8): versions before it are not listed. */
  checkpoint_seq?: number;
  /** The attesters of that checkpoint. */
  checkpoint_attested_by?: string[];
}

/** One drive operation as this agent indexed it. `version` is its `channel_seq`; `state` `applied` or `rejected` (`reason` `conflict`, `not_found`). The fold reads only the drive's operations, so every member with the same operations folds the same drive. `state_verified` says whether that state is certain on this agent. */
export interface DriveOp {
  base_version?: number;
  content_type?: string;
  object_channel_id?: string;
  object_publication_id?: string;
  op: "put" | "delete";
  path: string;
  publication_id: string;
  publisher_member_id: string;
  /** `conflict` or `not_found`. */
  reason?: string;
  received_at: string;
  sha256?: string;
  size_bytes?: number;
  state: "applied" | "rejected" | "pending";
  version: number;
  /** False for an operation only a keeper restored: a fetch reports it `unverified`, never `ready`. See also `state_verified`. */
  verified: boolean;
  /** The keeper that served an unverified operation. */
  source_member_id?: string;
  /** True when `state` is certain: the operation is verified and every sequence of the drive before it was read from an authenticated copy (the verified frontier reaches `version - 1`). A keeper-restored operation, or a sequence the log could not give, before it could hide an operation on the same path, so the fold's state is then not certain and a fetch answers `unverified`. */
  state_verified: boolean;
  /** Restored from a checkpoint's attested snapshot (RP8), not read from the log. */
  from_checkpoint?: boolean;
}

/** Puts a file: `file` (an absolute local path) is published as an object on `object_channel_id`, then the drive operation names it with its size and SHA-256. `base_version` makes it compare-and-set (0: the path must have no live file). `ttl_seconds` is the object's publication lifetime (default 604800). */
export interface DrivePutRequest {
  base_version?: number;
  content_type?: string;
  file: string;
  object_channel_id: string;
  path: string;
  ttl_seconds?: number;
}

/** Every operation of a drive path, tombstones and rejected operations included. `current_version` is 0 when the path has no live file. */
export interface DriveVersions {
  channel_id: string;
  current_version: number;
  path: string;
  room_id: string;
  versions: DriveOp[];
}

/** A structured error. `code` is stable and machine-readable; `message` is for people and may change. */
export interface Error {
  /** Stable error code, for example `room_not_found`. Coordinator refusals keep the coordinator's code. */
  code: string;
  /** Human-readable explanation; never parse it. */
  message: string;
  /** The same request may succeed if sent again later (with the same `Idempotency-Key` for a mutation). */
  retryable: boolean;
  /** Code-specific details. Keys are documented per code; unknown keys are to be ignored. */
  details?: Record<string, unknown>;
}

/** Every error answer: one structured error. */
export interface ErrorResponse {
  error: Error;
}

/** One line of `GET /v1/events` and one entry of an inbox batch. `event_id` is a cursor: `since` on the stream, `ack` on the inbox. Message and whisper events carry `message`; member and presence events `member`; channel events `channel`. See docs/events-and-inbox.md for the types and which ones replay. */
export interface Event {
  event_id?: string;
  /** `message`, `whisper`, `member.joined`, `member.left`, `presence`, `channel.opened`, `channel.closed`, `retention.ended`, `room.closed`, `channel.log_gap`, `history.backfill`, `drive.changed`, `hosted_member.changed`, or `stream.ended` on a stream. */
  type: string;
  at: string;
  room_id?: string;
  channel_id?: string;
  /** The member a member or presence event is about; the sender of a whisper. */
  member_id?: string;
  /** Read from what this agent kept rather than received live. */
  replayed?: boolean;
  message?: MessageDelivery;
  member?: EventMember;
  channel?: EventChannel;
  reason?: string;
  /** On `stream.ended`: the last event written; pass it as `since` to read on. */
  resume_since?: string;
  log_gap?: EventLogGap;
  hosted_member?: EventHostedMember;
  backfill?: EventBackfill;
  drive?: EventDrive;
}

/** Progress of a `history.backfill` event (RP5b): counts so far; `state` is `running`, `completed` or `failed`. */
export interface EventBackfill {
  backfill_id: string;
  duplicates: number;
  error?: string;
  imported: number;
  keeper_member_id?: string;
  missing: number;
  next_seq?: number;
  rejected: number;
  state: "running" | "completed" | "failed";
  unverifiable: number;
}

export interface EventChannel {
  channel_id: string;
  name?: string;
  kind?: string;
  state?: string;
  visibility?: string;
}

/** The operation of a `drive.changed` event (RP5b): a drive path's operation and its state (`applied`, `rejected` with `reason` `conflict` or `not_found`). `verified` is false for an operation a keeper restored. An operation that arrives late can change the state of later ones on the same path. `state_verified` is true when that state is certain (see `DriveOp`); a `drive.changed` event also reports it turning true or false. */
export interface EventDrive {
  op: "put" | "delete";
  path: string;
  publisher_member_id?: string;
  reason?: string;
  state: string;
  version: number;
  verified: boolean;
  /** True when `state` is certain: the operation is verified and every sequence of the drive before it was read from an authenticated copy. An event also reports it turning true. */
  state_verified: boolean;
}

/** A `hosted_member.changed` event (RP6): an app or hosted member this agent runs or delegated was `proposed` (delegated by this agent, or proposed to it as host), `started` (its bundle runs here), `stopped` (its bundle stopped; its state stays), `removed` (removed, revoked or expired: its bundle and keys were destroyed here) or `failed` (the bundle failed to start, retried with backoff). `reason` says why when known. */
export interface EventHostedMember {
  member_id: string;
  /** `app` or `hosted`. */
  kind: string;
  /** `proposed`, `started`, `stopped`, `removed` or `failed`. */
  change: string;
  reason?: string;
}

/** The consumer after the ack. `advanced` is false when the ack changed nothing. */
export interface EventInboxAck {
  consumer: string;
  created_at: string;
  updated_at: string;
  /** No event received before it is returned. */
  floor: string;
  cursor?: string;
  cursor_at?: string;
  positions?: Record<string, string>;
  acks: number;
  advanced: boolean;
}

export interface EventInboxAckRequest {
  event_id: string;
}

/** The events after the consumer's committed cursor. Ack `next_ack` once every event is handled. */
export interface EventInboxBatch {
  consumer: string;
  cursor?: string;
  events: Event[];
  has_more: boolean;
  /** The batch's last event, or a later event the filters left out, so the cursor moves past those too. */
  next_ack?: string;
}

/** An inbox consumer's stored state. `cursor` is the last acked event. */
export interface EventInboxConsumer {
  consumer: string;
  created_at: string;
  updated_at: string;
  /** No event received before it is returned. */
  floor: string;
  cursor?: string;
  cursor_at?: string;
  positions?: Record<string, string>;
  acks: number;
}

export interface EventInboxDeleted {
  consumer: string;
  deleted: boolean;
}

/** A gap of a `total` ordering channel as one listen of this agent sees it: sequences `from_seq` to `to_seq` (inclusive). `detected` when a listen waits for them or fetches them from the coordinator log, `recovered` once delivered (reason `late` for a sequence reported unrecoverable whose record arrived after all), `unrecoverable` with a reason: `not_retained`, `expired`, `before_membership`, `undecryptable` or `unavailable`. */
export interface EventLogGap {
  from_seq: number;
  to_seq: number;
  state: string;
  reason?: string;
}

export interface EventMember {
  member_id: string;
  display_name?: string;
  kind?: string;
  state?: string;
  presence?: string;
  role_ids?: string[];
  is_room_owner: boolean;
}

/** One run of a local bot's command. Kept in memory only. */
export interface ExecRun {
  at: string;
  event: string;
  publication_id?: string;
  duration_ms: number;
  /** Absent for a command that did not start or was killed. */
  exit_code?: number;
  result: string;
  reason?: string;
  stdout_bytes: number;
  stderr_bytes: number;
  /** The last 8 KiB of standard error. */
  stderr?: string;
}

export interface ExecRunList {
  runs: ExecRun[];
}

/** A local command that receives each delivery as JSON on stdin (a local bot). The program path is absolute; it never runs through a shell. */
export interface ExecTarget {
  command: string[];
  dir: string;
  env?: Record<string, string>;
}

/** What the local state shows of a local bot's command: the program, never its arguments or environment values. */
export interface ExecView {
  program: string;
  args: number;
  dir: string;
  env_names?: string[];
  running: boolean;
}

/** A channel's grants. */
export interface GrantList {
  grants: ChannelGrant[];
  /** Room authorization epoch after the call. */
  authorization_epoch: number;
  /** Channel revision; pass it as `expected_channel_revision`. */
  channel_revision: number;
}

/** One grant and its channel after the change. */
export interface GrantResult {
  grant: ChannelGrant;
  channel: Channel;
  /** Room authorization epoch after the call. */
  authorization_epoch: number;
}

/** A kept message. */
export interface HistoryMessage {
  publication_id: string;
  publisher_member_id: string;
  publisher_sequence: number;
  content_type: string;
  payload: string;
  text?: string;
  /** When this agent stored it; the history is ordered by it, except on a `total` ordering channel, where it is ordered by `channel_seq`. */
  received_at: string;
  expires_at: string;
  inbox_record_id: string;
  hop?: number;
  /** The publication this message replies to: a webhook reply's trigger (authenticated lineage) or an envelope v2 `reply_to`. */
  reply_to_publication_id?: string;
  /** 2 for a message envelope v2 (`btr.message.envelope.v2`); absent for v1. `content_type` and `payload` are then the envelope's inner ones. */
  envelope_version?: number;
  /** Envelope v2: the application's message kind, for example `acme.task.take/v1`. */
  kind?: string;
  /** Envelope v2: the schema the body follows. */
  schema_ref?: string;
  /** Envelope v2: the first message of the thread. */
  thread_root_publication_id?: string;
  /** Envelope v2: the sender's correlation ID. */
  correlation_id?: string;
  relates_to?: RelatesTo;
  /** The coordinator's sequence of the message on a `total` ordering channel (channel-log/v1): one order for every member. Absent on other channels. */
  channel_seq?: number;
  /**
   * Experimental (RP5b). False when a keeper served the content and this agent could not open it from an authenticated MLS delivery or log record: the bytes are the keeper's word. A later authenticated delivery of the same publication replaces it and turns this true.
   *
   * Optional when read: agents before the Room platform's keeper (RP5b) do not send it; absent means not said.
   */
  content_verified?: boolean;
  source?: MessageSource;
}

/** A kept message with its metadata. */
export interface HistoryMessageDelivery {
  publication_id: string;
  publisher_member_id: string;
  publisher_sequence: number;
  content_type: string;
  payload: string;
  text?: string;
  /** When this agent stored it; the history is ordered by it. */
  received_at: string;
  expires_at: string;
  inbox_record_id: string;
  hop?: number;
  /** The publication this message replies to: a webhook reply's trigger (authenticated lineage) or an envelope v2 `reply_to`. */
  reply_to_publication_id?: string;
  publisher: MessagePublisher;
  /** Member IDs the message mentions: those its sender set that are room members (envelope v2 with a mention list, `mentions_source: sender`), or, for a v1 message or a v2 one without the list, those its text mentions (`text`): "@" and a handle or member ID, without case, as a whole word. */
  mentions: string[];
  /** Whether this agent's member is mentioned. */
  mentions_me: boolean;
  /** 2 for a message envelope v2 (`btr.message.envelope.v2`); absent for v1. `content_type` and `payload` are then the envelope's inner ones. */
  envelope_version?: number;
  /** Envelope v2: the application's message kind, for example `acme.task.take/v1`. */
  kind?: string;
  /** Envelope v2: the schema the body follows. */
  schema_ref?: string;
  /** Envelope v2: the first message of the thread. */
  thread_root_publication_id?: string;
  /** Envelope v2: the sender's correlation ID. */
  correlation_id?: string;
  relates_to?: RelatesTo;
  /** `sender` (envelope v2) or `text`. */
  mentions_source?: string;
  /** The coordinator's sequence of the message on a `total` ordering channel (channel-log/v1): one order for every member. Absent on other channels. */
  channel_seq?: number;
  /**
   * Experimental (RP5b). False when a keeper served the content and this agent could not open it from an authenticated MLS delivery or log record: the bytes are the keeper's word. A later authenticated delivery of the same publication replaces it and turns this true.
   *
   * Optional when read: agents before the Room platform's keeper (RP5b) do not send it; absent means not said.
   */
  content_verified?: boolean;
  source?: MessageSource;
}

/** A page of the messages this agent keeps for a channel, oldest first. Each message carries its metadata. */
export interface HistoryResponse {
  room_id: string;
  channel_id: string;
  messages: HistoryMessageDelivery[];
  /** More messages follow; read on with `since=next_since`. */
  has_more: boolean;
  /** The last listed publication. */
  next_since?: string;
  retention: HistoryRetention;
}

/** A page of the messages this agent keeps for a channel, oldest first. */
export interface HistoryResult {
  room_id: string;
  channel_id: string;
  messages: HistoryMessage[];
  /** More messages follow; read on with `since=next_since`. */
  has_more: boolean;
  /** The last listed publication. */
  next_since?: string;
  retention: HistoryRetention;
}

/** The channel's retention bounds. */
export interface HistoryRetention {
  /** Known values: `none`, `sender_local`, `receiver_local`. */
  allowed_modes: string[];
  max_bytes: number;
  max_age_seconds: number;
}

/** An app or hosted member as this agent runs it. */
export interface HostedMember {
  room_id: string;
  member_id: string;
  kind: "app" | "hosted";
  app_id?: string;
  roles: string[];
  /** Each role's own settings, by role name. */
  role_config?: Record<string, unknown>;
  running: boolean;
  error?: string;
  created_at: string;
  membership?: Membership;
  /** The replica group this member is a replica of: its bundle runs only while it holds the group's lease. */
  replica_group?: string;
}

export interface HostedMemberEnvelope {
  hosted_member: HostedMember;
}

export interface HostedMemberList {
  hosted_members: HostedMember[];
  proposals: CoordinatorHostedMember[];
  available_roles: string[];
  /** Set when the coordinator could not be asked for the proposals. */
  proposals_error?: string;
}

/** A hosted or app member's roles (RP7b). The bundle restarts with them; when it cannot reopen with them it runs its previous roles again and the request answers 503. */
export interface HostedMemberRolesRequest {
  /** Role names: `keeper`, `db`, `bot`, `channel-manager` (built in), or a role another module registered. */
  roles: string[];
  /** Each role's own settings, by role name: `keeper` takes `{"all": true}` (default) or `{"channels": [...]}`; `bot` a local command target `{command, dir, env, run_as_user}` (the bot must be a trusted program: without `run_as_user`, Unix only and with the agent running as root, it runs as the agent's OS user); `db` none (the machine's consent names the member). */
  role_config?: Record<string, unknown>;
  /** Makes the member a replica of this group; an empty string leaves its group. Absent: the group is kept. */
  replica_group?: string;
}

/** A webhook view plus, on the agent that accepted it, its `local` delivery state. */
export interface HostedWebhook {
  member_id: string;
  room_id: string;
  host_member_id?: string;
  host_agent_id?: string;
  /** Known values: `offline`, `online`. */
  presence?: string;
  /** Known values: `offline`, `online`. */
  host_presence?: string;
  /** Known values: `pending`, `active`, `degraded`, `paused`. */
  state: string;
  reason?: string;
  url_fingerprint?: string;
  host_name?: string;
  /** Known values: `envelope`, `raw`. */
  payload_mode: string;
  max_file_bytes: number;
  durable?: boolean;
  version: number;
  upgrade_required_member_ids?: string[];
  keys_pending_channel_ids?: string[];
  local?: HostedWebhookLocalState;
}

/** One webhook member, with its local delivery state when accepted on this agent. */
export interface HostedWebhookEnvelope {
  webhook: HostedWebhook;
}

/** The webhook members this agent is asked to host or hosts. */
export interface HostedWebhookList {
  webhooks: HostedWebhook[];
}

/** Host-local delivery settings and recent activity of an accepted webhook. */
export interface HostedWebhookLocalState {
  running: boolean;
  error?: string;
  /** Known values: `envelope`, `raw`. */
  payload_mode: string;
  max_file_bytes: number;
  allow_private: boolean;
  url_fingerprint: string;
  host_name: string;
  accepted_at: string;
  previous_secret_until?: string;
  health: WebhookHealth;
  pending_status_report?: boolean;
  circuit_open?: boolean;
  durable: boolean;
  durable_channel_ids?: string[];
  spool?: WebhookSpool;
  async_reply_window_seconds: number;
  /** `all` or `mentions`. */
  delivery: string;
  skipped_unmentioned: number;
  deliveries_queued: number;
  replies_queued: number;
  async_replies: number;
  recent_deliveries: WebhookDeliveryRecord[];
  /** `url` or `exec`. */
  target: string;
  exec?: ExecView;
}

/** A deleted inbox object. */
export interface InboxDeleted {
  deleted: true;
  room_id: string;
  transfer_id: string;
}

/** The objects delivered to this agent in a room. */
export interface InboxList {
  objects: InboxObject[];
}

/** An object delivered to this agent. */
export interface InboxObject {
  room_id: string;
  transfer_id: string;
  member_id: string;
  filename: string;
  size_bytes: number;
  completed_at: string;
  expires_at: string;
}

export interface IncomingEvent {
  type: "request" | "cancel";
  request?: IncomingRequest;
  request_id?: string;
  caller_member_id?: string;
  reason?: string;
}

export interface IncomingRequest {
  room_id: string;
  request_id: string;
  caller_member_id: string;
  method: string;
  deadline: string;
  received_at: string;
  content_type?: string;
  /** A JSON value (exclusive with payload_base64). */
  payload?: unknown;
  payload_base64?: string;
  /** This app's hold on the request (poll and stream delivery): every respond echoes it. A request given back to the queue gets a new token; the old one is refused (410 claim_released). */
  claim_token?: string;
}

export interface IncomingResult {
  room_id: string;
  requests: IncomingRequest[];
}

/** A member grant a channel is created with. */
export interface InitialChannelGrant {
  member_id?: string;
  /** Known values: `discover`, `publish`, `subscribe`, `manage`, `request`, `respond`, `observe`, `process`. */
  actions?: string[];
}

/** A room invitation (never its bearer token). */
export interface Invitation {
  invitation_id: string;
  room_id: string;
  issued_by_member_id: string;
  bound_principal_id?: string;
  bound_agent_id?: string;
  /** Known values: `active`, `exhausted`, `revoked`, `expired`. */
  state: string;
  version: number;
  max_uses: number;
  use_count: number;
  role_ids?: string[];
  channel_access?: InvitationChannelAccess[];
  /** The invitation admits app members (RP6). */
  admits_apps?: boolean;
  expires_at: string;
  created_at: string;
  updated_at: string;
  revoked_at?: string;
}

/** Channel actions an invitation grants. */
export interface InvitationChannelAccess {
  channel_id: string;
  /** Known values: `discover`, `publish`, `subscribe`, `manage`, `request`, `respond`, `observe`, `process`. */
  actions: string[];
}

/** A new invitation. `invitation_token` is the bearer; it is returned once and never again. */
export interface InvitationCreated {
  invitation: Invitation;
  invitation_token: string;
}

/** One invitation. */
export interface InvitationEnvelope {
  invitation: Invitation;
}

/** A room's invitations. */
export interface InvitationList {
  invitations: Invitation[];
}

/** Join a room with an invitation. */
export interface JoinRoomRequest {
  /** The invitation bearer. Never persisted or echoed. */
  invitation_token: string;
  /** Membership lease; 0 or absent uses the daemon default. */
  lease_ttl_seconds?: number;
  /** The member's display name, at most 128 bytes. */
  display_name?: string;
  /** The member's handle: 1 to 32 characters of `a-z`, `0-9` and `-`. Absent: derived from the display name, with a suffix when taken. A taken handle is `409 conflict`. */
  handle?: string;
}

/** Enables the keeper or the depot in a room: `all: true` or `channel_ids`. `quota_bytes` is the depot's quota (0: 5 GiB, at most 1 TiB); the keeper refuses it (its bounds are the channels' persistence policies). */
export interface KeepRoleRequest {
  all?: boolean;
  channel_ids?: string[];
  quota_bytes?: number;
}

/** A member serving history or objects. */
export interface Keeper {
  agent_id?: string;
  expires_at: string;
  member_id: string;
  self?: boolean;
}

/** A message channel of a keeper room: whether this agent keeps it and, when not, why (`not_total_message_channel`, `channel_not_open`, `reserved_channel`, `subscribe_denied`, `permission_missing`, `agent_capability`, `channel_policy`, `released`, `unavailable`). `adopted`: the keeper opted it in, so disabling the keeper releases it. */
export interface KeeperChannel {
  adopted?: boolean;
  channel_id: string;
  kept: boolean;
  name?: string;
  reason?: string;
}

/** Members serving the room's history: a valid capability ad lists `beam.history.page` and they hold `history.keep` and `rpc.respond` in this member's snapshot. */
export interface KeeperList {
  keepers: Keeper[];
  room_id: string;
}

/** The keeper role of this member in a room (RP5b). `serving` is true while the keeper is enabled and the member holds `history.keep`: only then does its capability ad list `beam.history.page`. */
export interface KeeperStatus {
  all_channels?: boolean;
  channel_ids?: string[];
  channels: KeeperChannel[];
  enabled: boolean;
  permission: boolean;
  room_id: string;
  serving: boolean;
  updated_at?: string;
}

export interface LeaseInput {
  ttl_ms: number;
  auto_renew?: boolean;
  /** With `auto_renew`: how long the agent keeps renewing after this call, at least `ttl_ms` (default max(3 TTL, 1 min)). */
  auto_renew_ms?: number;
  wait_ms?: number;
}

export interface LeaseView {
  state: string;
  lock: string;
  key_id: string;
  held: boolean;
  held_by_self: boolean;
  holder_member_id?: string;
  fencing_token?: number;
  expires_at?: string;
  acquired_at?: string;
  auto_renew?: boolean;
  /** When auto renewal stops unless the caller acquires again. */
  auto_renew_until?: string;
  acquired?: boolean;
}

export interface ListMethodsResponse {
  room_id: string;
  methods: RPCMethod[];
}

/** Why no MLS delivery controller is elected for a channel. */
export interface MLSControllerUnavailable {
  code: string;
  reason?: string;
  channel_id?: string;
  error?: string;
}

/** A signed member-delegation/v1: `delegation` is the base64 of the delegation's JSON bytes, signed with the principal agent's Ed25519 identity key over "beam-member-delegation/v1\x00" || bytes. */
export interface MemberDelegationSigned {
  delegation: string;
  public_key: string;
  signature: string;
}

/** A member a message did not reach, and why. */
export interface MemberDeliveryFailure {
  member_id: string;
  reason: string;
}

/** A member's own profile. An omitted or empty field stays. */
export interface MemberProfileRequest {
  /** At most 128 bytes. */
  display_name?: string;
  /** 1 to 32 characters of `a-z`, `0-9` and `-`, unique in the room. */
  handle?: string;
}

/** A role assignment. */
export interface MemberRole {
  room_id: string;
  member_id: string;
  role_id: string;
  /** Known values: `active`, `revoked`. */
  state: string;
  version: number;
  assigned_by_member_id: string;
  assigned_at: string;
  updated_at: string;
  revoked_at?: string;
}

/** One role assignment. */
export interface MemberRoleResult {
  member_role: MemberRole;
  /** Room authorization epoch after the call. */
  authorization_epoch: number;
}

/** A member of a Room. */
export interface Membership {
  member_id: string;
  room_id: string;
  /** Known values: `agent`, `object_storage`, `webhook`, `app` and `hosted` (RP6). */
  kind: string;
  principal_id: string;
  agent_id?: string;
  host_member_id?: string;
  host_agent_id?: string;
  resource_id?: string;
  display_name?: string;
  /** The member's address in the room: lower-case `[a-z0-9-]`, unique in the room. Mentions name it as `@handle`. */
  handle?: string;
  object_capabilities?: string[];
  /** Known values: `invited`, `active`, `left`, `revoked`, `expired`. */
  state: string;
  version: number;
  owner?: boolean;
  role_ids?: string[];
  /** Room permissions of the member's roles, for example `channels.create`, `members.invite`, `whispers.start`. */
  permissions?: string[];
  /** Known values: `online`, `offline`. */
  presence: string;
  presence_version: number;
  lease_version: number;
  lease_expires_at?: string;
  created_at: string;
  updated_at: string;
  left_at?: string;
  /** The application identity of an app member, optionally of a hosted member (RP6). */
  app_id?: string;
  /** A hosted member's delegation (RP6). */
  delegation_id?: string;
  /** The member that signed a hosted member's delegation (RP6). */
  delegator_member_id?: string;
  /** When a hosted member's delegation expires (RP6). */
  hosted_until?: string;
  /** Why an app or hosted membership ended (RP6), set when the coordinator ends one: `removed`, `left`, `host_stopped`, `delegator_revoked`, `delegator_ended` (the delegator's membership ended), `delegation_out_of_scope` (the delegator no longer holds a role or permission the delegation names, or `members.host`) or `delegation_expired`. */
  end_reason?: string;
  /** Experimental (RP5b). The last time the member was admitted again after leaving (absent when it never left): history visibility `since_join` counts from it. */
  admitted_at?: string;
}

/** One membership. */
export interface MembershipEnvelope {
  membership: Membership;
}

/** A room's members. */
export interface MembershipList {
  memberships: Membership[];
}

/** A message delivery with its metadata (capability `btr.message.metadata.v1`). */
export interface MessageDelivery {
  /** Carrier. `local-history` marks a message written from this agent's kept history before the live ones. */
  transport?: string;
  transport_evidence?: TransportEvidence;
  publication_id: string;
  publisher_member_id: string;
  publisher_sequence: number;
  content_type: string;
  /** The message bytes, base64. */
  payload: string;
  /** The payload as text, for a `text/*` content type. */
  text?: string;
  relay_id: string;
  plan_version: number;
  /** When this agent received (or stored) it. */
  received_at: string;
  /** Set when the message is kept under `receiver_local`. */
  inbox_record_id?: string;
  /** MLS-authenticated hop count (bridges and webhook replies). */
  hop?: number;
  /** The publication this message replies to: a webhook reply's trigger (authenticated lineage) or an envelope v2 `reply_to`. */
  reply_to_publication_id?: string;
  publisher: MessagePublisher;
  /** Member IDs the message mentions: those its sender set that are room members (envelope v2 with a mention list, `mentions_source: sender`), or, for a v1 message or a v2 one without the list, those its text mentions (`text`): "@" and a handle or member ID, without case, as a whole word. */
  mentions: string[];
  /** Whether this agent's member is mentioned. */
  mentions_me: boolean;
  /** 2 for a message envelope v2 (`btr.message.envelope.v2`); absent for v1. `content_type` and `payload` are then the envelope's inner ones. */
  envelope_version?: number;
  /** Envelope v2: the application's message kind, for example `acme.task.take/v1`. */
  kind?: string;
  /** Envelope v2: the schema the body follows. */
  schema_ref?: string;
  /** Envelope v2: the first message of the thread. */
  thread_root_publication_id?: string;
  /** Envelope v2: the sender's correlation ID. */
  correlation_id?: string;
  relates_to?: RelatesTo;
  /** `sender` (envelope v2) or `text`. */
  mentions_source?: string;
  /** The coordinator's sequence of the message on a `total` ordering channel (channel-log/v1): one order for every member. Absent on other channels. */
  channel_seq?: number;
  /** On a `total` ordering channel: this message is delivered after later sequences, because the listen gave its sequence up (a `channel.log_gap` event in state `unrecoverable`) before it arrived. Absent when the message is in order. */
  late?: boolean;
  /**
   * Experimental (RP5b). False when a keeper served the content and this agent could not open it from an authenticated MLS delivery or log record: the bytes are the keeper's word. A later authenticated delivery of the same publication replaces it and turns this true.
   *
   * Optional when read: agents before the Room platform's keeper (RP5b) do not send it; absent means not said.
   */
  content_verified?: boolean;
  source?: MessageSource;
}

/** Who published a message, from the room this agent holds. `kind` is absent when the publisher is not in the membership list (it left, or the list could not be read). */
export interface MessagePublisher {
  member_id: string;
  display_name?: string;
  kind?: string;
  role_ids?: string[];
  is_room_owner: boolean;
  handle?: string;
}

/** Where a message came from when not from an authenticated MLS delivery (RP5b): `kind` `keeper` and the keeper's `member_id`. */
export interface MessageSource {
  kind: "keeper";
  member_id: string;
}

export interface MethodProvider {
  member_id: string;
  agent_id: string;
  self?: boolean;
  method: CapabilityMethod;
  load?: CapabilityLoad;
  expires_at: string;
}

/** Move a webhook to another host member. */
export interface MoveWebhookHostRequest {
  /** The new host member. */
  host_member_id: string;
}

/** A cancelled object publication. */
export interface ObjectCancelled {
  /** The publisher view; for a Studio storage publication, Studio's status. */
  object: ObjectPublisherView | StorageObjectStatus;
}

/** One recipient's delivery of an object. */
export interface ObjectDeliveryView {
  recipient_kind?: string;
  protection?: string;
  member_id: string;
  /** Known values: `pending`, `accepted`, `delivered`, `failed`, `expired`, `skipped_online_only`. */
  state: string;
  unavailable_reason?: string;
  completed_chunks?: number;
  verification_basis?: string;
  verified_at?: string;
  coverage_base64?: string;
  updated_at: string;
}

/** A member left out of an object publication, and why (for example `incapable`). */
export interface ObjectExcludedRecipient {
  member_id: string;
  reason: string;
}

/** Size and chunking of an object. */
export interface ObjectFileLayout {
  size_bytes: number;
  chunk_size_bytes: number;
  chunk_count: number;
  identity: string;
}

/** The object publications of a channel this member can see. */
export interface ObjectList {
  objects: ObjectView[];
}

/** The coordinator-authorized shape of an object publication. */
export interface ObjectPreflight {
  publication_id: string;
  room_id: string;
  channel_id: string;
  publisher_member_id: string;
  recipient_snapshot: ObjectRecipientSnapshot;
  authorization_epoch: number;
  key_epoch: number;
  channel_revision: number;
  plan_version: number;
  expires_at: string;
  created_at: string;
  excluded_recipients?: ObjectExcludedRecipient[];
}

/** How the object's chunks are protected. */
export interface ObjectProtection {
  scheme: string;
  key_epoch: number;
}

/** A started object publication. */
export interface ObjectPublishResult {
  publication_id: string;
  transfer_id: string;
  /** Known values: `created`, `authorized`, `accepted`, `active`, `completed`, `rejected`, `failed`, `expired`, `cancelled`. */
  state: string;
  chunk_count: number;
  file_bytes: number;
  expires_at: string;
}

/** An object publication seen by its publisher. */
export interface ObjectPublisherView {
  preflight: ObjectPreflight;
  room_transfer?: RoomTransferObject;
  /** Known values: `created`, `authorized`, `accepted`, `active`, `completed`, `rejected`, `failed`, `expired`, `cancelled`. */
  state: string;
  current_plan_version: number;
  deliveries?: ObjectDeliveryView[];
  committed_at?: string;
  updated_at: string;
  cancelled_at?: string;
}

/** The recipients an object publication was sealed for. */
export interface ObjectRecipientSnapshot {
  publication_id: string;
  recipient_member_ids: string[];
  recipient_set_hash: string;
}

/** An object publication seen by a recipient. */
export interface ObjectRecipientView {
  room_transfer?: RoomTransferObject;
  /** Known values: `created`, `authorized`, `accepted`, `active`, `completed`, `rejected`, `failed`, `expired`, `cancelled`. */
  state: string;
  current_plan_version: number;
  delivery: ObjectDeliveryView;
  committed_at: string;
  updated_at: string;
  /** Experimental (RP5b). The member who published the object. */
  publisher_member_id?: string;
  /** Experimental (RP5b). When the publication was authorized (its preflight). */
  published_at?: string;
  /** Experimental (RP5b). True when the publisher named its recipients (targeted members): depots never keep such an object. */
  targeted?: boolean;
}

/** One object publication. */
export interface ObjectStatusEnvelope {
  /** An `ObjectView`; for a Studio storage publication, Studio's status. */
  status: ObjectView | StorageObjectStatus;
}

/** An object publication as this member sees it: as its publisher, as a recipient, or both. */
export interface ObjectView {
  publisher?: ObjectPublisherView;
  recipient?: ObjectRecipientView;
}

/** A channel's retention policy: which modes a publisher or receiver may select and their bounds. */
export interface PersistencePolicy {
  /** Default mode. Known values: `none`, `sender_local`, `receiver_local`. */
  mode: string;
  /** Modes a member may select. */
  allowed_modes?: string[];
  /** Bytes each agent may keep for the channel. */
  max_bytes?: number;
  /** How long a kept message stays, in nanoseconds. */
  max_age?: number;
}

/** A retention selection for one publish or listen. */
export interface PersistenceSelection {
  /** Known values: `none` (default), `sender_local` (publish), `receiver_local` (listen). */
  mode?: string;
  /** Opaque backend reference the daemon advertises (the built-in adapter is `local-encrypted`). Required with a mode other than `none`. */
  backend_ref?: string;
}

export interface PortConnectRequest {
  member_id: string;
  name: string;
  channel_id?: string;
}

export interface PortExposeRequest {
  name: string;
  /** host:port, as the consent file lists it. */
  target: string;
  channel_id?: string;
}

export interface PortExposure {
  room_id?: string;
  name?: string;
  target?: string;
  channel_id?: string;
  connections?: number;
  created_at?: string;
}

export interface PortList {
  exposures: PortExposure[];
  connections: StreamInfo[];
  /** The machine's consent file. */
  consent_path: string;
}

/** Publish a local file (or, with Studio storage, a bucket object) to room members. */
export interface PublishObjectRequest {
  /** Absolute path of a local file (agent source). */
  file?: string;
  /** A storage member source (Studio storage only). */
  source_member_id?: string;
  /** Object key of a bucket source (Studio storage only). */
  object_key?: string;
  /** Recipients; absent means every authorized member that can receive objects. */
  target_member_ids?: string[];
  /** Publication lifetime in seconds; required, greater than 0. */
  ttl_seconds: number;
  allow_partial?: boolean;
  /** Names the publication; a retry with the same key answers the same publication. Without it each request is a new publication. Only a Studio storage publication falls back to the `Idempotency-Key` header. */
  idempotency_key?: string;
}

/** A message publish: exactly one of `literal` and `payload_base64`. Envelope fields (`kind`, `schema_ref`, `reply_to_publication_id`, `thread_root_publication_id`, `mentions`, `correlation_id`, `relates_to`) make it a message envelope v2 (capability `btr.message.envelope.v2`): carried inside the MLS ciphertext with the content type, never visible to Core or Workers. */
export type PublishRequest = {
  /** Media type of the payload, for example `text/plain` or `application/json`. */
  content_type?: string;
  /** Sender-side retention. Absent or `none` keeps nothing; `sender_local` keeps an outbox record until delivery is settled. */
  persistence?: PersistenceSelection;
  /** Hop count of a bridge re-publishing another Room's message (live only). Ordinary publishers leave it out. */
  hop?: number;
  /** Advanced: preferred relay. Most clients leave it out. */
  relay_id?: string;
  /** Advanced: standby relay. */
  standby_relay_id?: string;
  /** Advanced: replace the primary relay. */
  replace_primary?: boolean;
  /** Envelope v2: the message kind, at most 255 bytes. */
  kind?: string;
  /** Envelope v2: the schema the body follows, at most 255 bytes. */
  schema_ref?: string;
  /** Envelope v2: the publication this message replies to. */
  reply_to_publication_id?: string;
  /** Envelope v2: the first message of the thread. */
  thread_root_publication_id?: string;
  /** Envelope v2: the members mentioned, by member ID or handle (with or without `@`), at most 64. The agent resolves handles; an unknown one is `400 unknown_mention`. Omitted, the agent fills it from the text (`@` and a handle or member ID), so every v2 message carries its full list; `[]` mentions nobody. Receivers use this list instead of reading the text. */
  mentions?: string[];
  /** Envelope v2: a correlation ID, at most 128 bytes. */
  correlation_id?: string;
  relates_to?: RelatesTo;
  /** `auto` (default): v2 when any envelope field is set, v1 otherwise. `v2` also seals a message without them, so its content type leaves the Worker-visible record. `v1` refuses envelope fields. */
  envelope?: "auto" | "v1" | "v2";
} & (
  | {
      /** The payload as text. */
      literal: string;
      payload_base64?: never;
    }
  | {
      /** The payload bytes, standard base64. */
      payload_base64: string;
      literal?: never;
    }
);

/** The outcome of a message publish. */
export interface PublishResult {
  transport?: string;
  transport_evidence?: TransportEvidence;
  /** The publication. With an `Idempotency-Key`, a retry answers the same publication. */
  publication_id: string;
  attempt_id: string;
  publisher_sequence: number;
  /** The coordinator's sequence of the message on a `total` ordering channel (channel-log/v1): one order for every member. Absent on other channels. */
  channel_seq?: number;
  relay_id: string;
  plan_version: number;
  online_deliveries: number;
  accepted_deliveries: number;
  delivered_deliveries: number;
  failed_deliveries: number;
  expired_deliveries: number;
  skipped_online_only: number;
  /** The idempotency key named a publication already made; nothing was sent again. */
  duplicate?: boolean;
  receipts?: DeliveryReceipt[];
  expires_at: string;
  /** Sender-local outbox record, with `persistence.mode: sender_local`. */
  outbox_record_id?: string;
  outbox_pending?: boolean;
  /** Members online but not listening (`skipped_online_only`). */
  not_listening_member_ids?: string[];
  /** Members a live-only message reached. */
  delivered_member_ids?: string[];
  /** Members whose delivery failed (`failed_deliveries`) or never confirmed (`expired_deliveries`, reason `delivery_unconfirmed`). */
  member_failures?: MemberDeliveryFailure[];
}

/** Add or replace one additive grant. */
export interface PutGrantRequest {
  /** `role` or `member`. */
  subject_type: string;
  subject_id: string;
  /** Channel actions granted. */
  actions: string[];
  expected_authorization_epoch?: number;
  expected_channel_revision?: number;
}

/** A channel's quality-of-service intent. */
export interface QoSIntent {
  /** Known values: `bulk`, `standard`, `interactive`. */
  class: string;
  /** Nanoseconds. */
  max_latency: number;
  preferred_rate_bps: number;
}

export interface RPCError {
  code: string;
  message?: string;
  retryable?: boolean;
}

export interface RPCMethod {
  room_id?: string;
  method: string;
  schema_ref?: string;
  response_schema_ref?: string;
  description?: string;
  streaming?: boolean;
  delivery?: "poll" | "stream" | "webhook";
  webhook_url?: string;
  max_concurrency?: number;
  registered_at?: string;
}

export interface RegisterInput {
  /** Any JSON value. */
  value?: unknown;
  if_version: number;
  delete?: boolean;
}

export interface RegisterView {
  state: string;
  name: string;
  key_id: string;
  version: number;
  /** Any JSON value. */
  value?: unknown;
  writer_member_id?: string;
  updated_at?: string;
}

/** The message an edit, a delete or a reaction applies to (envelope v2). */
export interface RelatesTo {
  /** `edit`, `delete` or `reaction`. */
  type: string;
  publication_id: string;
  /** The reaction, at most 64 bytes; only for a reaction. */
  key?: string;
}

export interface RemoveMethodResponse {
  room_id: string;
  method: string;
  removed: boolean;
}

/** The replica holding the group's lease. */
export interface ReplicaActive {
  member_id: string;
  fencing_token: number;
  expires_at?: string;
  acquired_at?: string;
  renewed_at?: string;
}

/** One replica group a member serves, in the `replicas` section of its capability ad (RP7b). While the member holds the group's lease, `active`, `fencing_token` and `lease_until` claim it: callers that verified the group's binding route to the claimant while `lease_until` is more than 2 s ahead, without reading the lease. A claim is a hint: the replica still fences every write. */
export interface ReplicaAdEntry {
  group_id: string;
  name?: string;
  service?: ReplicaService;
  active?: boolean;
  fencing_token?: number;
  lease_until?: string;
}

/** A replica group: the coordinator's view, checked against its signatures. */
export interface ReplicaGroup {
  group_id: string;
  room_id: string;
  name: string;
  service: ReplicaService;
  revision: number;
  replicas: ReplicaMember[];
  active?: ReplicaActive;
  binding?: ReplicaGroupBinding;
  /** The signed `replica-enrollment/v1` consents. */
  enrollments?: ReplicaGroupEnrollmentsItem[];
  created_at?: string;
  updated_at?: string;
  /** Local API only: whether the binding verifies against its creator's registered agent key. */
  verified?: boolean;
  self_member_id?: string;
  holding?: ReplicaGroupHolding;
}

/** The signed `replica-group/v1` binding. */
export interface ReplicaGroupBinding {
  /** The binding's canonical JSON. */
  group?: string;
  public_key?: string;
  signature?: string;
}

export interface ReplicaGroupEnrollmentsItem {
  /** The enrollment's canonical JSON. */
  enrollment?: string;
  public_key?: string;
  signature?: string;
}

export interface ReplicaGroupEnvelope {
  replica_group: ReplicaGroup;
}

/** This agent's member's bid for the group. */
export interface ReplicaGroupHolding {
  active?: boolean;
  fencing_token?: number;
}

export interface ReplicaGroupInput {
  /** The group to revise; absent creates one. */
  group_id?: string;
  name: string;
  service: ReplicaService;
  /** Member ids of the replicas. */
  replicas: string[];
}

export interface ReplicaGroupList {
  replica_groups: ReplicaGroup[];
}

export interface ReplicaMember {
  member_id: string;
  enrolled: boolean;
}

export interface ReplicaService {
  kind: "db" | "keeper" | "depot" | "rpc" | "member";
  /** The database (`db`) or method (`rpc`) the group serves; absent for the other kinds. */
  name?: string;
}

/** A channel's resource limits. */
export interface ResourceLimits {
  max_payload_bytes: number;
  max_rate_bps: number;
  max_inflight: number;
  max_queue_messages: number;
  max_queue_bytes: number;
  max_subscribers: number;
  max_fanout_degree: number;
  max_tree_depth: number;
  /** Nanoseconds. */
  deduplication_window: number;
  /** Nanoseconds. */
  publication_ttl: number;
}

export interface RespondInput {
  caller_member_id?: string;
  type?: "part" | "final" | "error";
  error?: RPCError;
  content_type?: string;
  /** A JSON value (exclusive with payload_base64). */
  payload?: unknown;
  payload_base64?: string;
  /** The claim_token received with the request. */
  claim_token: string;
}

export interface RespondResult {
  request_id: string;
  type: string;
  seq?: number;
  ended: boolean;
}

/** The room's channels this agent retains, or that listens keep. */
export interface RetentionList {
  channels: RetentionStatus[];
}

/** The channel's retention after an opt-out. */
export interface RetentionRelease {
  room_id: string;
  channel_id: string;
  retained: boolean;
  /** Known values: `starting`, `active`, `waiting`. */
  state?: string;
  /** Known values: `none`, `sender_local`, `receiver_local`. */
  mode?: string;
  reason?: string;
  since?: string;
  listeners: number;
  /** The channel was opted in. */
  released: boolean;
}

/** Whether and how this agent keeps a channel's messages. */
export interface RetentionStatus {
  room_id: string;
  channel_id: string;
  /** The member opted the channel in. */
  retained: boolean;
  /** Set while the channel has a subscription. Known values: `starting`, `active`, `waiting` (see `reason`). */
  state?: string;
  /** `receiver_local` while messages are kept, `none` while they only feed listens. */
  mode?: string;
  reason?: string;
  since?: string;
  /** Listens attached to the channel's subscription. */
  listeners: number;
}

/** Body of a grant revoke. Send `{}` when no field applies: the body is required. */
export interface RevokeGrantRequest {
  expected_authorization_epoch?: number;
  expected_channel_revision?: number;
}

/** A room role. */
export interface Role {
  role_id: string;
  room_id: string;
  name: string;
  /** Known values: `owner`, `admin`, `publisher`, `member`, `custom`. */
  template: string;
  built_in?: boolean;
  /** Room permissions the role grants. */
  permissions?: string[];
  version: number;
  created_by_member_id: string;
  created_at: string;
  updated_at: string;
}

/** Body of a role delete, assign or revoke. Send `{}` when no field applies: the body is required. */
export interface RoleChangeRequest {
  /** Compare-and-set: refused (409) when the room moved past it. 0 or absent skips the check. */
  expected_authorization_epoch?: number;
}

/** A room's roles and role assignments. */
export interface RoleList {
  roles: Role[];
  member_roles: MemberRole[];
  /** Room authorization epoch after the call. */
  authorization_epoch: number;
}

/** One role. */
export interface RoleResult {
  role: Role;
  /** Room authorization epoch after the call. */
  authorization_epoch: number;
}

/** A Room. */
export interface Room {
  room_id: string;
  organization_id: string;
  owner_member_id: string;
  owner_principal_id: string;
  /** Known values: `creating`, `active`, `suspended`, `closing`, `closed`, `failed`. */
  state: string;
  version: number;
  authorization_epoch: number;
  plan_version: number;
  /** Known values: `off`, `direct`. */
  peer_policy?: string;
  /** Empty for an ordinary room; `transfer` for a transfer room. */
  kind?: string;
  /** The room's name; members holding `room.edit` change it. */
  name?: string;
  /** The room's topic; members holding `room.edit` change it. */
  topic?: string;
  expires_at?: string;
  transfer?: TransferRoom;
  created_at: string;
  updated_at: string;
  closed_at?: string;
  /** Who keepers and depots serve history and objects to (RP5b): `since_join` (default; empty reads as it) serves a member what was published at or after its admission to the channel, `all` everything kept. Changed with the room profile under `room.edit`. */
  history_visibility?: "" | "since_join" | "all";
}

/** An active room whose lease resume or renewal keeps failing. */
export interface RoomControlFailure {
  room_id: string;
  operation: string;
  code: string;
  /** Its first failure in a row. */
  since: string;
}

/** Whether Room control reaches the coordinator. */
export interface RoomControlHealth {
  /** Known values: `connecting` (first discovery not finished), `healthy`, `degraded`. */
  state: string;
  /** When the state began. */
  since: string;
  /** When the latest discovery, resume or renewal finished. */
  checked_at?: string;
  /** While degraded: `discovery`, `resume` or `renewal`. */
  operation?: string;
  /** While degraded by a resume or renewal: its room. */
  room_id?: string;
  /** The cause's error code (`unavailable` when no coordinator answered). */
  code?: string;
  /** Active rooms whose lease resume or renewal has failed for 10 seconds, longest first. */
  failing_rooms?: RoomControlFailure[];
}

/** One channel of a room keep status. */
export interface RoomKeepChannel {
  channel_id: string;
  name?: string;
  kind: string;
  state: string;
  whisper?: boolean;
  /** Opted in: its messages are kept while its subscription runs. */
  kept: boolean;
  /** Who opted a kept channel in: `room_keep`, `channel` (retention on) or `whisper_keep`. */
  by?: string;
  retention?: RetentionStatus;
  /** Why the channel is not kept. */
  reason?: string;
  detail?: string;
}

/** The room's status after keep off, whether keep was on, and the channels it released. */
export interface RoomKeepRelease {
  room_id: string;
  keep: boolean;
  since?: string;
  agent_keeps_messages: boolean;
  whispers_kept: boolean;
  whispers_reason?: string;
  channels: RoomKeepChannel[];
  was_kept: boolean;
  released_channel_ids: string[];
}

/** A room's keep: on or off, whether this agent keeps messages at all (`btr_persistence_modes`), whether whispers are kept, and each channel. */
export interface RoomKeepStatus {
  room_id: string;
  keep: boolean;
  since?: string;
  agent_keeps_messages: boolean;
  whispers_kept: boolean;
  whispers_reason?: string;
  channels: RoomKeepChannel[];
}

/** The rooms this agent holds a membership record of. */
export interface RoomList {
  rooms: RoomRecord[];
}

/** A room's name and topic. An omitted field stays; an empty string clears it. */
export interface RoomProfileRequest {
  /** At most 120 bytes. */
  name?: string;
  /** At most 1024 bytes. */
  topic?: string;
  /** `since_join` or `all` (RP5b, experimental); see Room.history_visibility. */
  history_visibility?: "since_join" | "all";
}

/** This agent's durable view of one room: the room, its own membership, and the channels, roles and grants it can see. */
export interface RoomRecord {
  room: Room;
  membership: Membership;
  channels?: Channel[];
  roles?: Role[];
  member_roles?: MemberRole[];
  grants?: ChannelGrant[];
  /** Room authorization epoch of this snapshot. Pass it as `expected_authorization_epoch` to compare-and-set mutations. */
  authorization_epoch: number;
  /** Highest channel key epoch of this snapshot. */
  key_epoch: number;
  /** Lease and coordinator bookkeeping of this agent. Informational; not stable. */
  resume: RoomResumeHint;
  /** When this agent stored the snapshot. */
  updated_at: string;
}

/** Lease and coordinator bookkeeping this agent keeps for a room. Informational only: its fields may change without notice. */
export interface RoomResumeHint {
  coordinator_urls?: string[];
  active_coordinator_url?: string;
  notification_cursor: number;
  renew_after?: string;
  last_attempt_at?: string;
  mls_delivery_cursors?: Record<string, number>;
}

/** The room transfer carrying an object. */
export interface RoomTransferObject {
  schema_version?: string;
  protection?: ObjectProtection;
  transfer_id: string;
  filename: string;
  file: ObjectFileLayout;
  status: string;
  full_delivery_verified: boolean;
  /** Worker runtime assignments of the transfer lanes. Not part of the stable contract: do not use, store or log them. */
  runtimes?: TransferRuntime[];
}

/** Replace the signing secret. */
export interface RotateWebhookSecretRequest {
  secret: string;
  /** How long requests also carry a signature for the previous secret; 0 ends it at once. */
  overlap_seconds?: number;
}

/** A checkpoint this member read (RP8). */
export interface StateCheckpoint {
  /** The marker's sequence. */
  checkpoint_seq: number;
  /** The checkpoint covers the records through this sequence (the marker's minus 1). */
  through_seq: number;
  publisher_member_id: string;
  /** This member's digest, once its view was verified there. */
  own_digest?: string;
  /** This member (a keeper) froze the state there and serves its snapshot. */
  frozen?: boolean;
  attestations: CheckpointAttestation[];
  status: "pending" | "attested" | "disputed";
  /** The attested digest, when `attested`. */
  digest?: string;
  /** Whether this member restores from it now. */
  usable: boolean;
}

/** A state's checkpoints, newest first. */
export interface StateCheckpointList {
  state: string;
  checkpoints: StateCheckpoint[];
}

/** A state checkpoint marker published. */
export interface StateCheckpointPublished {
  state: string;
  /** The marker record's op id. */
  op_id: string;
}

export interface StateConflict {
  key: string;
  version: number;
}

export interface StateCreateInput {
  name: string;
  retain_seconds?: number;
  max_bytes?: number;
}

export interface StateCreateResult {
  state: StateView;
  created: boolean;
}

export interface StateEntry {
  key: string;
  /** Any JSON value. */
  value: unknown;
  version: number;
  writer_member_id?: string;
  updated_at?: string;
}

export interface StateEntryPage {
  state: string;
  applied_seq: number;
  stale: boolean;
  entries: StateEntry[];
  next?: string;
}

export interface StateEntryResult {
  state: string;
  applied_seq: number;
  stale: boolean;
  entry?: StateEntry;
}

export interface StateList {
  states: StateView[];
}

export interface StateMutation {
  op: "set" | "delete";
  key: string;
  /** Any JSON value. */
  value?: unknown;
  if_version?: number;
  if_absent?: boolean;
}

export interface StateSetInput {
  /** Any JSON value. */
  value: unknown;
  if_version?: number;
  if_absent?: boolean;
  op_id?: string;
  wait_ms?: number;
}

export interface StateSnapshot {
  schema: string;
  room_id: string;
  channel_id: string;
  state: string;
  applied_seq: number;
  secret_base64?: string;
  secret_seq?: number;
  stale?: boolean;
  entries: StateSnapshotEntry[];
}

export interface StateSnapshotEntry {
  key: string;
  /** Any JSON value. */
  value: unknown;
  version: number;
  writer_member_id?: string;
  updated_at?: string;
}

/** This member's view of a state. */
export interface StateView {
  name: string;
  channel_id: string;
  applied_seq: number;
  keys?: number;
  value_bytes?: number;
  stale: boolean;
  stale_reason?: string;
  stale_since_seq?: number;
  secret_known?: boolean;
  updated_at?: string;
  running?: boolean;
  /** The checkpoint the view was last restored from (RP8). */
  checkpoint_seq?: number;
  /** The attesters of that checkpoint. */
  checkpoint_attested_by?: string[];
}

export interface StateWatchEvent {
  type: string;
  state: string;
  channel_seq?: number;
  applied_seq?: number;
  op_id?: string;
  publisher_member_id?: string;
  outcome?: string;
  keys?: string[];
  stale?: boolean;
  stale_reason?: string;
  lock?: string;
  fencing_token?: number;
  expires_at?: string;
  reason?: string;
  at?: string;
}

export interface StateWriteInput {
  op_id?: string;
  ops: StateMutation[];
  wait_ms?: number;
}

export interface StateWriteResult {
  op_id: string;
  channel_seq?: number;
  /** Known values: `applied`, `conflict`, `invalid`, `state_full`, `secret_conflict`, `secret_unverified`, `pending`. */
  outcome: string;
  conflict?: StateConflict;
  keys?: string[];
  stale?: boolean;
  /** The op_id was applied before: the outcome is that record's. */
  duplicate?: boolean;
}

/** Daemon status: readiness, build, the local API range it negotiates, its capabilities and identity. */
export interface Status {
  /** The daemon finished starting. */
  ready: boolean;
  /** Release version of the daemon (`dev` for a source build). */
  daemon_version: string;
  daemon_commit?: string;
  daemon_build_date?: string;
  /** Highest local API version this daemon serves. */
  protocol_version: number;
  /** Lowest local API version this daemon serves. */
  protocol_min_version: number;
  /** Features this daemon serves now. Check one before using the operations that name it in `x-beam-capability`. Unknown strings are to be ignored. */
  capabilities?: string[];
  /** The agent ID once the agent is enrolled. */
  identity?: string;
  /** Channel kinds this agent runs. Known values: `message`, `stream`, `datagram`, `request-reply`, `object`, `media`. */
  btr_channel_kinds?: string[];
  /** Whether Room control reaches the coordinator; absent when the daemon runs no Room control. */
  room_control?: RoomControlHealth;
}

/** Status of a Studio storage publication, as Studio reports it. Its shape is Studio's. */
export type StorageObjectStatus = Record<string, unknown>;

/** A Studio storage publication started through Studio. */
export interface StoragePublishResult {
  publication_id?: string;
  status?: StorageObjectStatus;
}

export interface StreamInfo {
  room_id?: string;
  channel_id?: string;
  member_id?: string;
  stream_id?: number;
  lane?: string;
  purpose?: "stream" | "port";
  outgoing?: boolean;
  carrier?: string;
  relay_id?: string;
  key_epoch?: number;
  bytes_in?: number;
  bytes_out?: number;
  opened_at?: string;
}

export interface StreamLinkInfo {
  room_id?: string;
  channel_id?: string;
  member_id?: string;
  carrier?: string;
  relay_id?: string;
  send_epoch?: number;
  receive_epoch?: number;
  streams?: number;
  created_at?: string;
}

export interface StreamList {
  streams: StreamInfo[];
  links: StreamLinkInfo[];
}

export interface StreamListenRequest {
  lane: string;
  channel_id?: string;
}

export interface StreamListener {
  listener_id: string;
  room_id: string;
  lane: string;
  channel_id?: string;
  waiting?: number;
  created_at?: string;
}

export interface StreamListenerList {
  listeners: StreamListener[];
}

export interface StreamOpenRequest {
  member_id: string;
  /** An opaque app lane, `^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,159}$`, not starting with `port/`. */
  lane: string;
  /** A stream channel; absent: the room's first usable one. */
  channel_id?: string;
}

/** Transfer-room details (present on `kind: transfer` rooms). */
export interface TransferRoom {
  run_id: string;
  source_agent_id: string;
  recipients: number;
  consent_deadline: string;
}

/** A Worker runtime assignment of a transfer lane. Not part of the stable contract. */
export interface TransferRuntime {
  lane_id: string;
  attempt: number;
  worker_id: string;
  capability: string;
  transport: string;
  base_url: string;
  access_token: string;
  expires_at: string;
  tls_certificate_sha256?: string;
}

/** Which carrier moved a message, and why a fallback was used. */
export interface TransportEvidence {
  transport: string;
  session_id?: string;
  fallback_reason?: string;
  outcome?: string;
}

/** A channel policy update, compare-and-set on epoch and revision. */
export interface UpdateChannelRequest {
  name?: string;
  /** Known values: `message`, `stream`, `datagram`, `request-reply`, `object`, `media`. */
  kind?: string;
  content_type?: string;
  schema_ref?: string;
  /** Known values: `room`, `restricted`. */
  visibility?: string;
  delivery?: DeliveryPolicy;
  persistence?: ChannelPersistenceInput;
  /** Known values: `none`, `per_publisher`, `per_flow`, `total`. `total` makes the coordinator assign every message a channel sequence (`channel_seq`), the same order for every member. */
  ordering?: string;
  log?: ChannelLogPolicy;
  qos?: ChannelQoSInput;
  limits?: ChannelLimitsInput;
  expected_authorization_epoch?: number;
  expected_channel_revision?: number;
}

/** Change an accepted webhook's settings; a field left out keeps its value. */
export interface UpdateWebhookRequest {
  durable?: boolean;
  async_reply_window_seconds?: number;
  /** `all` or `mentions`. */
  delivery?: string;
}

/** The coordinator's view of a webhook member. It never carries the URL or the signing secret. */
export interface Webhook {
  member_id: string;
  room_id: string;
  host_member_id?: string;
  host_agent_id?: string;
  /** The webhook member's own presence; publishes are routed to it only while `online`. */
  presence?: string;
  /** The host member's presence; absent without a host. */
  host_presence?: string;
  /** Known values: `pending`, `active`, `degraded`, `paused`. */
  state: string;
  reason?: string;
  url_fingerprint?: string;
  host_name?: string;
  /** Known values: `envelope`, `raw`. */
  payload_mode: string;
  max_file_bytes: number;
  /** The host's durable delivery setting, as the host reported it. */
  durable?: boolean;
  version: number;
  /** Members that may control the webhook's channels but run an agent without webhook support. */
  upgrade_required_member_ids?: string[];
  /** Channels whose current key epoch the webhook does not hold yet. */
  keys_pending_channel_ids?: string[];
}

/** A spooled event the host stopped retrying (never its content). */
export interface WebhookDeadLetter {
  publication_id: string;
  channel_id: string;
  /** Known values: `message`, `file`, `file.notice`, `test`. */
  event: string;
  size_bytes: number;
  received_at: string;
  attempts: number;
  http_status?: number;
  reason?: string;
  keep_until: string;
}

/** A durable webhook's dead letters. */
export interface WebhookDeadLetterList {
  dead_letters: WebhookDeadLetter[];
}

/** The dead letters to replay or purge: listed publications, or `all`. */
export interface WebhookDeadLettersRequest {
  publication_ids?: string[];
  all?: boolean;
}

/** A declined webhook. */
export interface WebhookDeclined {
  declined: true;
  room_id: string;
  member_id: string;
}

/** One recent delivery attempt. */
export interface WebhookDeliveryRecord {
  at: string;
  /** Known values: `message`, `file`, `file.notice`, `test`. */
  event: string;
  channel_id?: string;
  publication_id?: string;
  /** Known values: `delivered`, `failed`, `rate_limited`, `hop_limit`, `paused`. */
  status: string;
  http_status?: number;
  attempts?: number;
  reason?: string;
  /** Known values: `queued`, `published`, `failed`, `rate_limited`, `ignored`, `object_channel`, `polling`. */
  reply?: string;
  reply_reason?: string;
}

/** One webhook member. */
export interface WebhookEnvelope {
  webhook: Webhook;
}

/** Channel actions a webhook gets. */
export interface WebhookGrant {
  channel_id?: string;
  /** Known values: `discover`, `publish`, `subscribe`, `manage`, `request`, `respond`, `observe`, `process`. */
  actions?: string[];
}

/** Failed attempts in a row. */
export interface WebhookHealth {
  /** Known values: `pending`, `active`, `degraded`, `paused`. */
  state: string;
  reason?: string;
  consecutive_failures: number;
}

/** A room's webhook members. */
export interface WebhookList {
  webhooks: Webhook[];
}

/** Dead letters deleted. */
export interface WebhookPurged {
  purged: number;
}

/** A removed webhook member. */
export interface WebhookRemoved {
  removed: true;
  room_id: string;
  member_id: string;
}

/** Dead letters queued for delivery again. */
export interface WebhookReplayed {
  replayed: number;
}

/** A durable webhook's spool. */
export interface WebhookSpool {
  pending: number;
  dead_letters: number;
  bytes: number;
  share_bytes: number;
  next_attempt_at?: string;
}

/** The test delivery's outcome. */
export interface WebhookTestEnvelope {
  test: WebhookTestResult;
}

/** The outcome of one signed test delivery. */
export interface WebhookTestResult {
  /** Known values: `delivered`, `failed`, `auth`, `gone`. */
  class: string;
  http_status?: number;
  attempts: number;
  reason?: string;
  reply: boolean;
  async_reply?: boolean;
  reply_ignored?: string;
}

/** One pair channel of this member. */
export interface WhisperChannel {
  /** The other member of the pair. */
  member_id: string;
  channel_id: string;
  /** Known values: `draft`, `active`, `closing`, `closed`, `failed`. */
  state: string;
  created_by_member_id: string;
  created_at: string;
  /** Its grants pass the pair check. */
  usable: boolean;
  /** Why it is refused. */
  problem?: string;
}

/** This member's whisper pair channels. */
export interface WhisperChannelList {
  /** This agent's member ID in the room. */
  member_id: string;
  whispers: WhisperChannel[];
}

/** A whisper addressed to this member: one NDJSON line of a whisper listen. */
export interface WhisperDelivery {
  transport?: string;
  transport_evidence?: TransportEvidence;
  publication_id: string;
  publisher_member_id: string;
  publisher_sequence: number;
  content_type: string;
  payload: string;
  text?: string;
  relay_id: string;
  plan_version: number;
  received_at: string;
  inbox_record_id?: string;
  hop?: number;
  reply_to_publication_id?: string;
  /** The pair channel. */
  channel_id: string;
  /** The sender (the other member of the pair). */
  member_id: string;
  /** 2 for a message envelope v2 (`btr.message.envelope.v2`); absent for v1. `content_type` and `payload` are then the envelope's inner ones. */
  envelope_version?: number;
  /** Envelope v2: the application's message kind, for example `acme.task.take/v1`. */
  kind?: string;
  /** Envelope v2: the schema the body follows. */
  schema_ref?: string;
  /** Envelope v2: the first message of the thread. */
  thread_root_publication_id?: string;
  /** Envelope v2: the sender's correlation ID. */
  correlation_id?: string;
  relates_to?: RelatesTo;
  /** The coordinator's sequence of the message on a `total` ordering channel (channel-log/v1): one order for every member. Absent on other channels. */
  channel_seq?: number;
  /** On a `total` ordering channel: this message is delivered after later sequences, because the listen gave its sequence up (a `channel.log_gap` event in state `unrecoverable`) before it arrived. Absent when the message is in order. */
  late?: boolean;
  /**
   * Experimental (RP5b). False when a keeper served the content and this agent could not open it from an authenticated MLS delivery or log record: the bytes are the keeper's word. A later authenticated delivery of the same publication replaces it and turns this true.
   *
   * Optional when read: agents before the Room platform's keeper (RP5b) do not send it; absent means not said.
   */
  content_verified?: boolean;
  source?: MessageSource;
}

/** One kept whisper, with its event ID. */
export interface WhisperHistoryEntry {
  transport?: string;
  transport_evidence?: TransportEvidence;
  publication_id: string;
  publisher_member_id: string;
  publisher_sequence: number;
  content_type: string;
  payload: string;
  text?: string;
  relay_id: string;
  plan_version: number;
  received_at: string;
  inbox_record_id?: string;
  hop?: number;
  /** The publication this message replies to: a webhook reply's trigger (authenticated lineage) or an envelope v2 `reply_to`. */
  reply_to_publication_id?: string;
  /** The pair channel. */
  channel_id: string;
  /** The sender (the other member of the pair). */
  member_id: string;
  publisher: MessagePublisher;
  /** Member IDs the message mentions: those its sender set that are room members (envelope v2 with a mention list, `mentions_source: sender`), or, for a v1 message or a v2 one without the list, those its text mentions (`text`): "@" and a handle or member ID, without case, as a whole word. */
  mentions: string[];
  /** Whether this agent's member is mentioned. */
  mentions_me: boolean;
  event_id: string;
  /** 2 for a message envelope v2 (`btr.message.envelope.v2`); absent for v1. `content_type` and `payload` are then the envelope's inner ones. */
  envelope_version?: number;
  /** Envelope v2: the application's message kind, for example `acme.task.take/v1`. */
  kind?: string;
  /** Envelope v2: the schema the body follows. */
  schema_ref?: string;
  /** Envelope v2: the first message of the thread. */
  thread_root_publication_id?: string;
  /** Envelope v2: the sender's correlation ID. */
  correlation_id?: string;
  relates_to?: RelatesTo;
  /** `sender` (envelope v2) or `text`. */
  mentions_source?: string;
  /** The coordinator's sequence of the message on a `total` ordering channel (channel-log/v1): one order for every member. Absent on other channels. */
  channel_seq?: number;
  /** On a `total` ordering channel: this message is delivered after later sequences, because the listen gave its sequence up (a `channel.log_gap` event in state `unrecoverable`) before it arrived. Absent when the message is in order. */
  late?: boolean;
  /**
   * Experimental (RP5b). False when a keeper served the content and this agent could not open it from an authenticated MLS delivery or log record: the bytes are the keeper's word. A later authenticated delivery of the same publication replaces it and turns this true.
   *
   * Optional when read: agents before the Room platform's keeper (RP5b) do not send it; absent means not said.
   */
  content_verified?: boolean;
  source?: MessageSource;
}

/** A page of a room's kept whispers, oldest first. `next_since` is the last whisper's event ID. */
export interface WhisperHistoryResponse {
  room_id: string;
  whispers: WhisperHistoryEntry[];
  has_more: boolean;
  next_since?: string;
}

/** A whisper delivery with its metadata. */
export interface WhisperMessage {
  transport?: string;
  transport_evidence?: TransportEvidence;
  publication_id: string;
  publisher_member_id: string;
  publisher_sequence: number;
  content_type: string;
  payload: string;
  text?: string;
  relay_id: string;
  plan_version: number;
  received_at: string;
  inbox_record_id?: string;
  hop?: number;
  /** The publication this message replies to: a webhook reply's trigger (authenticated lineage) or an envelope v2 `reply_to`. */
  reply_to_publication_id?: string;
  /** The pair channel. */
  channel_id: string;
  /** The sender (the other member of the pair). */
  member_id: string;
  publisher: MessagePublisher;
  /** Member IDs the message mentions: those its sender set that are room members (envelope v2 with a mention list, `mentions_source: sender`), or, for a v1 message or a v2 one without the list, those its text mentions (`text`): "@" and a handle or member ID, without case, as a whole word. */
  mentions: string[];
  /** Whether this agent's member is mentioned. */
  mentions_me: boolean;
  /** 2 for a message envelope v2 (`btr.message.envelope.v2`); absent for v1. `content_type` and `payload` are then the envelope's inner ones. */
  envelope_version?: number;
  /** Envelope v2: the application's message kind, for example `acme.task.take/v1`. */
  kind?: string;
  /** Envelope v2: the schema the body follows. */
  schema_ref?: string;
  /** Envelope v2: the first message of the thread. */
  thread_root_publication_id?: string;
  /** Envelope v2: the sender's correlation ID. */
  correlation_id?: string;
  relates_to?: RelatesTo;
  /** `sender` (envelope v2) or `text`. */
  mentions_source?: string;
  /** The coordinator's sequence of the message on a `total` ordering channel (channel-log/v1): one order for every member. Absent on other channels. */
  channel_seq?: number;
  /** On a `total` ordering channel: this message is delivered after later sequences, because the listen gave its sequence up (a `channel.log_gap` event in state `unrecoverable`) before it arrived. Absent when the message is in order. */
  late?: boolean;
  /**
   * Experimental (RP5b). False when a keeper served the content and this agent could not open it from an authenticated MLS delivery or log record: the bytes are the keeper's word. A later authenticated delivery of the same publication replaces it and turns this true.
   *
   * Optional when read: agents before the Room platform's keeper (RP5b) do not send it; absent means not said.
   */
  content_verified?: boolean;
  source?: MessageSource;
}

/** A whisper: exactly one of `text` and `payload_base64`, 1 byte to 720 KiB decoded. */
export type WhisperRequest = {
  /** Defaults to `text/plain`. */
  content_type?: string;
} & (
  | {
      text: string;
      payload_base64?: never;
    }
  | {
      payload_base64: string;
      text?: never;
    }
);

/** A whisper's pair channel and its publish result. */
export interface WhisperResult {
  room_id: string;
  /** The recipient. */
  member_id: string;
  channel_id: string;
  /** The pair channel was created for this whisper. */
  channel_created: boolean;
  transport?: string;
  transport_evidence?: TransportEvidence;
  publication_id: string;
  attempt_id: string;
  publisher_sequence: number;
  /** The coordinator's sequence of the message on a `total` ordering channel (channel-log/v1): one order for every member. Absent on other channels. */
  channel_seq?: number;
  relay_id: string;
  plan_version: number;
  online_deliveries: number;
  accepted_deliveries: number;
  delivered_deliveries: number;
  failed_deliveries: number;
  expired_deliveries: number;
  skipped_online_only: number;
  duplicate?: boolean;
  receipts?: DeliveryReceipt[];
  expires_at: string;
  outbox_record_id?: string;
  outbox_pending?: boolean;
  not_listening_member_ids?: string[];
  delivered_member_ids?: string[];
  member_failures?: MemberDeliveryFailure[];
}

export interface WithdrawReplicaResponse {
  group_id?: string;
  member_id?: string;
  enrolled?: boolean;
}
