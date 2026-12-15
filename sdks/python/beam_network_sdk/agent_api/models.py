# Generated from specs/agent-api/openapi.json by scripts/agent_api_codegen.py. Do not edit:
# run `python scripts/agent_api_codegen.py` after the contract changes.

"""The schemas of the Beam Agent API 1.0.0 (local API 14).

Every request body, answer and stream line, with the contract's JSON field names (a field
named after a Python keyword is an attribute with a trailing underscore, its JSON name the
alias). Answers keep the fields added after this contract; requests refuse unknown fields,
as the agent does. An array the agent sends as null reads as an empty list.
"""

from __future__ import annotations

import base64
from typing import Annotated, Any, Literal

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, model_validator


def _list_or_empty(value: Any) -> Any:
    return [] if value is None else value


class AgentModel(BaseModel):
    """A schema of the Agent API: an answer, keeping fields added after the contract."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)


class AgentRequest(AgentModel):
    """A request body of the Agent API: an unknown field is refused, as the agent does."""

    model_config = ConfigDict(extra="forbid")


class AcceptHostedMemberRequest(AgentRequest):
    """AcceptHostedMemberRequest."""

    roles: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    role_config: dict[str, Any] | None = None
    """Each role's own settings, by role name."""
    replica_group: str | None = None
    """Makes the member a replica of this group: the host enrolls it and runs its bundle only while it holds the group's lease."""


class AcceptWebhookRequest(AgentRequest):
    """Accept a pending webhook. Give `url` and `secret` for an HTTPS target, or `exec` for a local command (a local bot). The target stays on this agent."""

    url: str | None = None
    secret: str | None = None
    allow_private: bool | None = None
    payload_mode: str | None = None
    """Known values: `envelope`, `raw`."""
    max_file_bytes: int | None = None
    durable: bool | None = None
    async_reply_window_seconds: int | None = None
    """How long the host polls for an asynchronous reply (60 to 86400)."""
    delivery: str | None = None
    """`all` (default) or `mentions`."""
    exec: ExecTarget | None = None


class AppMemberCancelCallResponse(AgentModel):
    """AppMemberCancelCallResponse."""

    room_id: str
    request_id: str
    cancel_sent: bool


class AppMemberListMethodsResponse(AgentModel):
    """AppMemberListMethodsResponse."""

    room_id: str
    methods: Annotated[list[RPCMethod], BeforeValidator(_list_or_empty)]


class AppMemberListenEvent(AgentModel):
    """AppMemberListenEvent."""

    type: str
    publication_id: str | None = None
    publisher_member_id: str | None = None
    content_type: str | None = None
    text: str | None = None
    payload_base64: str | None = None
    channel_seq: int | None = None
    reply_to_publication_id: str | None = None
    mentions: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    received_at: str | None = None


class AppMemberPublishRequest(AgentRequest):
    """AppMemberPublishRequest."""

    content_type: str | None = None
    literal: str | None = None
    payload_base64: str | None = None


class AppMemberPublishResult(AgentModel):
    """AppMemberPublishResult."""

    publication_id: str
    member_id: str


class AppMemberRemoveMethodResponse(AgentModel):
    """AppMemberRemoveMethodResponse."""

    room_id: str
    method: str
    removed: bool


class AppToken(AgentModel):
    """An app token's record. The token itself is shown once, at creation."""

    token_id: str
    name: str
    scopes: Annotated[list[str], BeforeValidator(_list_or_empty)]
    rooms: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    """The rooms the token is restricted to; absent means every room."""
    created_at: str
    expires_at: str | None = None
    last_used_at: str | None = None
    member_id: str | None = None
    """The member the token is bound to (RP6)."""


class AppTokenCreated(AgentModel):
    """AppTokenCreated."""

    app_token: AppToken | None
    token: str
    """The token. This answer is the only time it is shown."""


class AppTokenList(AgentModel):
    """AppTokenList."""

    app_tokens: Annotated[list[AppToken], BeforeValidator(_list_or_empty)]


class AppTokenRequest(AgentRequest):
    """AppTokenRequest."""

    name: str
    scopes: Annotated[
        list[
            Literal[
                "status:read",
                "rooms:read",
                "rooms:manage",
                "messages:read",
                "messages:write",
                "whispers:read",
                "whispers:write",
                "webhooks:manage",
                "objects:read",
                "objects:write",
                "rpc:call",
                "rpc:serve",
                "streams:open",
                "db:read",
                "db:write",
                "app-members:act",
                "state:read",
                "state:write",
                "leases:hold",
                "keep:manage",
                "history:read",
                "drive:read",
                "drive:write",
            ]
        ],
        BeforeValidator(_list_or_empty),
    ]
    rooms: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    expires_in_seconds: int | None = None
    """Zero or absent means the default, 90 days."""
    member_id: str | None = None
    """Binds the token to an app or hosted member this agent runs (RP6). Requires exactly the `app-members:act` scope, and that scope requires it. `rooms`, when given, should name the member's room: the member routes are refused for any other."""


class AppTokenRevoked(AgentModel):
    """AppTokenRevoked."""

    revoked: bool
    app_token: AppToken | None


class AutoCatchUpRequest(AgentModel):
    """Turns the automatic catch-up on or off: a pass when the agent starts and when this membership becomes active again."""

    auto: bool


class BackfillRequest(AgentModel):
    """Starts a backfill. All optional: `after_seq` (default: the start this member may receive), `keeper_member_id` (default: every keeper, in turn), `max_messages` (1 to 1000000, default 10000)."""

    after_seq: int | None = None
    keeper_member_id: str | None = None
    max_messages: int | None = None


class BackfillStatus(AgentModel):
    """A backfill job (RP5b). It accepts a served entry only when the coordinator's log names it identically (sequence, publication id, publisher): `rejected` counts the others, `missing` the entries the log names that no keeper served, `unverifiable` the sequences below the log's floor. A log entry that carries its MLS record is opened here: `authenticated` counts those of `imported`. The other imported messages are the keeper's word: they read back with `content_verified: false` and `source` the keeper, until an authenticated delivery of the same publication replaces them."""

    backfill_id: str
    channel_id: str
    duplicates: int
    ended_at: str | None = None
    error: str | None = None
    first_seq: int
    head_seq: int
    imported: int
    keeper_member_ids: Annotated[list[str], BeforeValidator(_list_or_empty)]
    missing: int
    next_seq: int
    rejected: int
    room_id: str
    started_at: str
    state: str
    unverifiable: int
    authenticated: int


class CallEvent(AgentModel):
    """CallEvent."""

    type: str
    request_id: str
    target_member_id: str | None = None
    method: str | None = None
    deadline: str | None = None
    seq: int | None = None
    parts: int | None = None
    error: RPCError | None = None
    replayed: bool | None = None
    parts_truncated: bool | None = None
    content_type: str | None = None
    payload: Any | None = None
    """A JSON value (exclusive with payload_base64)."""
    payload_base64: str | None = None


class CallInput(AgentRequest):
    """CallInput."""

    target_member_id: str | None = None
    method: str
    request_id: str | None = None
    timeout_ms: int | None = None
    stream: bool | None = None
    content_type: str | None = None
    payload: Any | None = None
    """A JSON value (exclusive with payload_base64)."""
    payload_base64: str | None = None
    group: str | None = None
    """A replica group's id or name, instead of `target_member_id`: the call goes to the group's active replica with its fencing token, and is sent again (at most twice) to the replica resolved next when the one called refuses it before running it (`replica_not_active`, `stale_fencing_token`), with the same request id and within the call's timeout. A request that ran is answered from the replica's journal, never refused; the request-id dedupe is each replica's own."""


class CallResult(AgentModel):
    """CallResult."""

    request_id: str
    target_member_id: str
    method: str
    parts: Annotated[list[CallEvent], BeforeValidator(_list_or_empty)]
    final: CallEvent | None = None
    error: RPCError | None = None
    replayed: bool | None = None


class CancelCallResponse(AgentModel):
    """CancelCallResponse."""

    room_id: str
    request_id: str
    cancel_sent: bool


class Capabilities(AgentModel):
    """Capabilities."""

    room_id: str
    channel_id: str | None = None
    ads: Annotated[list[CapabilityAdView], BeforeValidator(_list_or_empty)]
    rejected: Annotated[list[CapabilityAdRejection] | None, BeforeValidator(_list_or_empty)] = None
    rejections: dict[str, int] | None = None


class CapabilityAdRejection(AgentModel):
    """CapabilityAdRejection."""

    member_id: str
    reason: str
    at: str


class CapabilityAdView(AgentModel):
    """One member's valid capability ad. `sections` is an open map: `methods` (CapabilityMethod list), `models`, `load` ({inflight, max_concurrency, methods}); `replicas` (ReplicaAdEntry list, RP7b: the replica groups the member serves, and for the active replica its fencing token and lease deadline, a routing hint callers verify against the group's signed binding; the fencing token stays authoritative); `ports` and `databases` are reserved."""

    member_id: str
    agent_id: str
    self: bool | None = None
    sequence: int
    issued_at: str
    expires_at: str
    received_at: str
    public_key: str
    sections: dict[str, Any] | None
    """Named sections, each a JSON value."""


class CapabilityLoad(AgentModel):
    """CapabilityLoad."""

    inflight: int
    max_concurrency: int | None = None
    methods: int


class CapabilityMethod(AgentModel):
    """CapabilityMethod."""

    name: str
    schema_ref: str | None = None
    response_schema_ref: str | None = None
    description: str | None = None
    streaming: bool | None = None
    max_concurrency: int | None = None


class CatchUpRequest(AgentModel):
    """Asks depots now for the objects this member missed, on `channel_id` or every object channel."""

    channel_id: str | None = None


class CatchUpRequested(AgentModel):
    """One re-send asked: the depot and the resent publication, or `error` when no depot re-sent it."""

    channel_id: str
    depot_member_id: str | None = None
    error: str | None = None
    publication_id: str
    resent_publication_id: str | None = None
    sha256: str | None = None
    size_bytes: int | None = None
    publisher_member_id: str | None = None
    """The member who published the original object."""


class CatchUpResult(AgentModel):
    """A catch-up: the depots of the room and the re-sends asked. `auto` reports the automatic catch-up (on start and on return)."""

    auto: bool
    depot_member_ids: Annotated[list[str], BeforeValidator(_list_or_empty)]
    requested: Annotated[list[CatchUpRequested], BeforeValidator(_list_or_empty)]
    room_id: str


class Channel(AgentModel):
    """A typed channel of a Room."""

    channel_id: str
    room_id: str
    name: str
    kind: str
    """Known values: `message`, `stream`, `datagram`, `request-reply`, `object`, `media`."""
    content_type: str
    schema_ref: str | None = None
    visibility: str
    """Known values: `room` (every member can discover it), `restricted` (only grant holders)."""
    state: str
    """Known values: `draft` (created, keys not active yet), `active`, `closing`, `closed`, `failed`. A channel carries traffic only once `active`."""
    channel_revision: int
    """Revision of the channel policy; pass it as `expected_channel_revision`."""
    authorization_epoch: int
    key_epoch: int
    rotation_required: bool | None = None
    delivery: DeliveryPolicy | None
    persistence: PersistencePolicy | None
    ordering: str
    """Known values: `none`, `per_publisher`, `per_flow`, `total`. `total` makes the coordinator assign every message a channel sequence (`channel_seq`), the same order for every member."""
    log: ChannelLogPolicy | None = None
    qos: QoSIntent | None
    limits: ResourceLimits | None
    created_by_member_id: str
    created_at: str
    updated_at: str
    closed_at: str | None = None
    rotation_revision: int | None = None


class ChannelDetail(AgentModel):
    """One channel, with the MLS automation's view of it when this agent runs one."""

    channel: Channel | None
    provisioning: ChannelProvisioning | None = None


class ChannelGrant(AgentModel):
    """An additive channel grant to a role or a member."""

    grant_id: str
    room_id: str
    channel_id: str
    subject_type: str
    """Known values: `role`, `member`."""
    subject_id: str
    actions: Annotated[list[str], BeforeValidator(_list_or_empty)]
    """Known values: `discover`, `publish`, `subscribe`, `manage`, `request`, `respond`, `observe`, `process`."""
    state: str
    """Known values: `active`, `revoked`."""
    version: int
    granted_by_member_id: str
    created_at: str
    updated_at: str
    revoked_at: str | None = None
    subscribe_since: str | None = None
    """When subscribe last became effective through this grant (set when an active grant gains `subscribe`, kept while it holds it, absent when it does not). The channel log dates a reader's admission from it."""


class ChannelLimitsInput(AgentModel):
    """Requested resource limits of a channel."""

    max_payload_bytes: int | None = None
    max_rate_bps: int | None = None
    max_inflight: int | None = None
    max_queue_messages: int | None = None
    max_queue_bytes: int | None = None
    max_subscribers: int | None = None
    max_fanout_degree: int | None = None
    max_tree_depth: int | None = None
    deduplication_window_seconds: int | None = None
    publication_ttl_seconds: int | None = None


class ChannelList(AgentModel):
    """The channels this member can see."""

    channels: Annotated[list[Channel], BeforeValidator(_list_or_empty)]
    authorization_epoch: int
    """Room authorization epoch after the call."""


class ChannelLogPolicy(AgentModel):
    """The coordinator log of a `total` ordering channel (channel-log/v1): how long and how much MLS ciphertext the coordinator retains so that a member that was offline replays what it missed. Both zero (or the object absent) keeps only the sequence index. Accepted only with `ordering: total`."""

    retain_seconds: int
    """Retention window, 0 to 2592000 (30 days)."""
    max_bytes: int
    """Retained ciphertext cap, 0 to 1073741824 (1 GiB); the oldest records are dropped first."""
    index_retain_seconds: int | None = None
    """How long the sequence index (ids, no ciphertext) lives, 0 to 31536000 (one year); an index row lives max(retain_seconds, index_retain_seconds, 24 h). A requester verifies keeper-served history only while the log indexes it (RP5b)."""


class ChannelPersistenceInput(AgentModel):
    """Requested retention policy of a channel."""

    mode: str | None = None
    """`none`, `sender_local` or `receiver_local`."""
    allowed_modes: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    """Known values: `none`, `sender_local`, `receiver_local`."""
    max_bytes: int | None = None
    max_age_seconds: int | None = None


class ChannelProvisioning(AgentModel):
    """What the MLS automation is doing for a channel."""

    phase: str
    """Known values: `bootstrapping`, `awaiting_ack`, `joining`, `rekeying`, `active`."""
    attempts: int
    """Passes in the current phase."""
    since: str
    """When the current phase began."""
    last_change: str
    last_error: str | None = None
    key_epoch: int | None = None
    controller_unavailable: MLSControllerUnavailable | None = None
    """The coordinator's reason that no MLS delivery controller is elected."""


class ChannelQoSInput(AgentModel):
    """Requested QoS intent of a channel."""

    class_: str | None = Field(default=None, alias="class")
    """`bulk`, `standard` or `interactive`."""
    max_latency_millis: int | None = None
    preferred_rate_bps: int | None = None


class ChannelResult(AgentModel):
    """One channel."""

    channel: Channel | None
    authorization_epoch: int
    """Room authorization epoch after the call."""


class CheckpointAttestation(AgentModel):
    """One attestation of a checkpoint."""

    attester_member_id: str
    digest: str
    """base64url SHA-256 of the state or drive before the marker (`btr.CheckpointHasher`)."""
    channel_seq: int
    """The attestation's own sequence."""
    holder: bool
    """Whether the attester holds `history.checkpoint` in this member's snapshot now: only a holder's attestation counts."""


class CloseChannelRequest(AgentRequest):
    """Body of a channel close. Send `{}` when no field applies: the body is required."""

    expected_authorization_epoch: int | None = None
    expected_channel_revision: int | None = None


class CoordinatorHostedMember(AgentModel):
    """The coordinator's view of an app or hosted member."""

    room_id: str
    member_id: str
    kind: str
    state: str
    host_agent_id: str | None = None
    proposed_host_agent_id: str | None = None
    membership: Membership | None
    delegation: MemberDelegationSigned | None = None


class CoordinatorHostedMemberEnvelope(AgentModel):
    """CoordinatorHostedMemberEnvelope."""

    hosted_member: CoordinatorHostedMember | None


class CoordinatorHostedMemberList(AgentModel):
    """CoordinatorHostedMemberList."""

    hosted_members: Annotated[list[CoordinatorHostedMember], BeforeValidator(_list_or_empty)]


class CreateAppMemberRequest(AgentRequest):
    """CreateAppMemberRequest."""

    invitation_token: str
    app_id: str
    """1 to 64 of [a-z0-9._-], starting and ending with a letter or digit."""
    display_name: str | None = None
    handle: str | None = None
    roles: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    role_config: dict[str, Any] | None = None
    """Each role's own settings, by role name."""
    replica_group: str | None = None
    """Makes the member a replica of this group: the host enrolls it and runs its bundle only while it holds the group's lease."""


class CreateChannelRequest(AgentRequest):
    """Typed channel metadata. The coordinator validates the policy."""

    name: str | None = None
    kind: str | None = None
    """Known values: `message`, `stream`, `datagram`, `request-reply`, `object`, `media`."""
    content_type: str | None = None
    schema_ref: str | None = None
    visibility: str | None = None
    """`room` or `restricted`."""
    delivery: DeliveryPolicy | None = None
    persistence: ChannelPersistenceInput | None = None
    ordering: str | None = None
    """Known values: `none`, `per_publisher`, `per_flow`, `total`. `total` makes the coordinator assign every message a channel sequence (`channel_seq`), the same order for every member."""
    log: ChannelLogPolicy | None = None
    qos: ChannelQoSInput | None = None
    limits: ChannelLimitsInput | None = None
    expected_authorization_epoch: int | None = None
    """Compare-and-set; 0 skips the check."""
    initial_grants: Annotated[list[InitialChannelGrant] | None, BeforeValidator(_list_or_empty)] = (
        None
    )
    """When set, the channel's only grants: it is created with these member grants instead of the built-in role grants. The channel must be `restricted`, and the caller's own grant must hold `discover` and `manage`."""


class CreateInvitationRequest(AgentRequest):
    """A bounded invitation."""

    bound_principal_id: str | None = None
    """Only this principal may redeem it."""
    bound_agent_id: str | None = None
    """Only this agent may redeem it."""
    max_uses: int | None = None
    """Uses before it is exhausted."""
    ttl_seconds: int | None = None
    """Lifetime."""
    role_ids: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    """Roles the new member gets."""
    channel_access: Annotated[
        list[InvitationChannelAccess] | None, BeforeValidator(_list_or_empty)
    ] = None
    """Channel actions the new member gets."""
    admits_apps: bool | None = None
    """Lets the invitation admit app members (RP6): one app per redeeming principal. The issuer must hold `members.apps`. A plain invitation never admits an app. Experimental."""


class CreateRoleRequest(AgentRequest):
    """A custom role."""

    name: str
    expected_authorization_epoch: int | None = None
    """Compare-and-set: the mutation is refused (409) when the room moved past it. 0 or absent skips the check."""


class CreateRoomRequest(AgentRequest):
    """Create a room, charged to a Beam API key."""

    lease_ttl_seconds: int | None = None
    """Membership lease; 0 or absent uses the daemon default."""
    api_key: str
    """Beam API key the room is charged to. Never persisted, logged or echoed. Missing: `400 api_key_required`."""


class CreateWebhookRequest(AgentRequest):
    """A webhook member, hosted by another member's agent."""

    display_name: str
    host_member_id: str
    grants: Annotated[list[WebhookGrant], BeforeValidator(_list_or_empty)]
    payload_mode: str | None = None
    """`envelope` (default) or `raw`."""
    max_file_bytes: int | None = None


class DatabaseColumn(AgentModel):
    """DatabaseColumn."""

    name: str | None = None
    type: str | None = None
    """The type family, which decides the JSON encoding of the column's values (docs/room-platform/rp5c-db-role.md, Values): numeric and money as strings, json as {"$json": value}, bytes as {"$base64": ...}."""
    db_type: str | None = None


class DatabaseConsentEntry(AgentModel):
    """DatabaseConsentEntry."""

    name: str | None = None
    engine: str
    path: str | None = None
    url: str | None = None
    url_env: str | None = None
    access: str | None = None
    rooms: Annotated[list[str], BeforeValidator(_list_or_empty)]
    max_rows: int | None = None
    statement_timeout_ms: int | None = None
    max_connections: int | None = None
    """Connections of each pool (a read pool, and a write pool for a read-write entry): default 4, at most 32."""
    group: str | None = None
    """A replica group id (letters, digits, '_', '.', '-'): members serving one name under one group are interchangeable for callers, so every member in a group is trusted with the group's calls. Published in the ad."""
    allow_server_access: bool | None = None
    """PostgreSQL: serve through an account with server-level powers (a superuser, a member of one, or of pg_execute_server_program, pg_read_server_files or pg_write_server_files). The room's db.read holders then get those powers on the database host (run programs, read and write its files). Without it such an account is refused. Recommended: a dedicated role with only the grants the room should have, SELECT-only for a read-only entry."""
    description: str | None = None
    member_id: str | None = None
    """The app or hosted member of this agent that serves the entry (RP7b): only that member's `db` role serves it, and the agent's own member never does. Without it, the agent's own member serves the entry and no hosted member does: consent is never inherited. A name is unique per member."""


class DatabaseConsentSaved(AgentModel):
    """A consent entry as saved (secrets redacted), with the database check."""

    name: str | None = None
    engine: str
    path: str | None = None
    url: str | None = None
    url_env: str | None = None
    access: str | None = None
    rooms: Annotated[list[str], BeforeValidator(_list_or_empty)]
    max_rows: int | None = None
    statement_timeout_ms: int | None = None
    max_connections: int | None = None
    """Connections of each pool (a read pool, and a write pool for a read-write entry): default 4, at most 32."""
    group: str | None = None
    """A replica group id (letters, digits, '_', '.', '-'): members serving one name under one group are interchangeable for callers, so every member in a group is trusted with the group's calls. Published in the ad."""
    allow_server_access: bool | None = None
    """PostgreSQL: serve through an account with server-level powers (a superuser, a member of one, or of pg_execute_server_program, pg_read_server_files or pg_write_server_files). The room's db.read holders then get those powers on the database host (run programs, read and write its files). Without it such an account is refused. Recommended: a dedicated role with only the grants the room should have, SELECT-only for a read-only entry."""
    description: str | None = None
    member_id: str | None = None
    """The app or hosted member of this agent that serves the entry (RP7b): only that member's `db` role serves it, and the agent's own member never does. Without it, the agent's own member serves the entry and no hosted member does: consent is never inherited. A name is unique per member."""
    database_check: str | None = None
    """The database check of a PostgreSQL entry: `passed`, or `not checked: <reason>` when the database did not answer (the pools check every connection anyway)."""


class DatabaseConsentView(AgentModel):
    """DatabaseConsentView."""

    path: str | None = None
    databases: Annotated[list[DatabaseConsentEntry] | None, BeforeValidator(_list_or_empty)] = None


class DatabaseExecInput(AgentModel):
    """DatabaseExecInput."""

    sql: str | None = None
    params: Annotated[list[Any] | None, BeforeValidator(_list_or_empty)] = None
    statements: Annotated[list[DatabaseStatement] | None, BeforeValidator(_list_or_empty)] = None
    member_id: str | None = None
    timeout_ms: int | None = None
    request_id: str | None = None


class DatabaseExecResult(AgentModel):
    """DatabaseExecResult."""

    request_id: str | None = None
    member_id: str | None = None
    database: str | None = None
    results: Annotated[list[DatabaseStatementResult] | None, BeforeValidator(_list_or_empty)] = None
    replayed: bool | None = None


class DatabaseList(AgentModel):
    """DatabaseList."""

    room_id: str | None = None
    databases: Annotated[list[DatabaseOffer] | None, BeforeValidator(_list_or_empty)] = None


class DatabaseOffer(AgentModel):
    """DatabaseOffer."""

    name: str | None = None
    group: str | None = None
    """The replica group every provider a call may choose declares (with one engine): the bound group's providers when the offer has `group_id`, else every provider; absent otherwise."""
    primary_member_id: str | None = None
    """The primary: the active replica of a bound group, else the one read-write provider of a single provider or of a group."""
    conflict: str | None = None
    """Why a call must name its member with member_id: `ungrouped` (several members serve the name without declaring one replica group: each is its own database), `several_primaries` (the group has several read-write members: exec names one). A bound replica group wins the name: providers outside it stay listed, reachable with member_id, and never make it ambiguous."""
    providers: Annotated[list[DatabaseProvider] | None, BeforeValidator(_list_or_empty)] = None
    group_id: str | None = None
    """The bound replica group's id (RP7): every exec and primary read to one of its replicas carries the active replica's fencing token, so only the active replica runs it; without member_id it is a group call, retried on the next active replica after a refusal before running."""
    active: ReplicaActive | None = None
    group_pending: str | None = None
    """RP7: the name resolves to a replica group whose binding lists none of the providers that carry its label (no bound replica's ad is present yet): writes and primary reads without `member_id` answer `503 replica_not_active` until a bound replica advertises, rather than reaching a member that only copied the label."""


class DatabaseProvider(AgentModel):
    """DatabaseProvider."""

    member_id: str | None = None
    agent_id: str | None = None
    self: bool | None = None
    engine: str | None = None
    access: str | None = None
    group: str | None = None
    """The replica group this member's copy belongs to, as its consent declares it; kept only when a signed replica group of that name serves this database and lists and enrolls the member."""
    description: str | None = None
    load: CapabilityLoad | None = None
    group_unbound: bool | None = None
    """The consent declares a group that does not bind this member (no signed replica group of that name serves the database with it as an enrolled replica): the member is its own database."""


class DatabaseQueryEnd(AgentModel):
    """The final answer of a query page."""

    database: str | None = None
    engine: str | None = None
    columns: Annotated[list[DatabaseColumn] | None, BeforeValidator(_list_or_empty)] = None
    offset: int | None = None
    row_count: int | None = None
    truncated: str | None = None
    next_cursor: str | None = None
    """Set when the page stopped at a cap and more rows follow, unless the next offset passes 1 000 000 rows (page by key past it)."""


class DatabaseQueryEvent(AgentModel):
    """DatabaseQueryEvent."""

    type: str | None = None
    request_id: str | None = None
    member_id: str | None = None
    database: str | None = None
    columns: Annotated[list[DatabaseColumn] | None, BeforeValidator(_list_or_empty)] = None
    rows: Annotated[list[list[Any]] | None, BeforeValidator(_list_or_empty)] = None
    result: DatabaseQueryEnd | None = None
    error: RPCError | None = None
    replayed: bool | None = None


class DatabaseQueryInput(AgentModel):
    """DatabaseQueryInput."""

    sql: str
    params: Annotated[list[Any] | None, BeforeValidator(_list_or_empty)] = None
    member_id: str | None = None
    consistency: Literal["any", "primary"] | None = None
    max_rows: int | None = None
    max_bytes: int | None = None
    cursor: str | None = None
    """The previous page's next_cursor. A cursor is served by the member that gave it: without member_id the call goes to that member."""
    timeout_ms: int | None = None
    request_id: str | None = None
    stream: bool | None = None


class DatabaseQueryResult(AgentModel):
    """DatabaseQueryResult."""

    request_id: str | None = None
    member_id: str | None = None
    database: str | None = None
    engine: str | None = None
    columns: Annotated[list[DatabaseColumn] | None, BeforeValidator(_list_or_empty)] = None
    rows: Annotated[list[list[Any]] | None, BeforeValidator(_list_or_empty)] = None
    offset: int | None = None
    row_count: int | None = None
    truncated: str | None = None
    next_cursor: str | None = None
    replayed: bool | None = None


class DatabaseStatement(AgentModel):
    """DatabaseStatement."""

    sql: str
    params: Annotated[list[Any] | None, BeforeValidator(_list_or_empty)] = None


class DatabaseStatementResult(AgentModel):
    """DatabaseStatementResult."""

    rows_affected: int | None = None
    last_insert_id: int | None = None


class DelegateHostedMemberRequest(AgentRequest):
    """DelegateHostedMemberRequest."""

    host_agent_id: str
    display_name: str | None = None
    handle: str | None = None
    app_id: str | None = None
    role_ids: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    permissions: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    expires_in_seconds: int


class DeleteDatabaseConsentResponse(AgentModel):
    """DeleteDatabaseConsentResponse."""

    name: str | None = None
    removed: bool | None = None


class DeleteReplicaGroupResponse(AgentModel):
    """DeleteReplicaGroupResponse."""

    deleted: bool | None = None


class Delivery(AgentModel):
    """One message delivered to this agent: one NDJSON line of a channel listen."""

    transport: str | None = None
    """Carrier. `local-history` marks a message written from this agent's kept history before the live ones."""
    transport_evidence: TransportEvidence | None = None
    publication_id: str
    publisher_member_id: str
    publisher_sequence: int
    content_type: str
    payload: str
    """The message bytes, base64."""
    text: str | None = None
    """The payload as text, for a `text/*` content type."""
    relay_id: str
    plan_version: int
    received_at: str
    """When this agent received (or stored) it."""
    inbox_record_id: str | None = None
    """Set when the message is kept under `receiver_local`."""
    hop: int | None = None
    """MLS-authenticated hop count (bridges and webhook replies)."""
    reply_to_publication_id: str | None = None
    """The publication this message replies to: a webhook reply's trigger (authenticated lineage) or an envelope v2 `reply_to`."""
    envelope_version: int | None = None
    """2 for a message envelope v2 (`btr.message.envelope.v2`); absent for v1. `content_type` and `payload` are then the envelope's inner ones."""
    kind: str | None = None
    """Envelope v2: the application's message kind, for example `acme.task.take/v1`."""
    schema_ref: str | None = None
    """Envelope v2: the schema the body follows."""
    thread_root_publication_id: str | None = None
    """Envelope v2: the first message of the thread."""
    correlation_id: str | None = None
    """Envelope v2: the sender's correlation ID."""
    relates_to: RelatesTo | None = None
    channel_seq: int | None = None
    """The coordinator's sequence of the message on a `total` ordering channel (channel-log/v1): one order for every member. Absent on other channels."""
    late: bool | None = None
    """On a `total` ordering channel: this message is delivered after later sequences, because the listen gave its sequence up (a `channel.log_gap` event in state `unrecoverable`) before it arrived. Absent when the message is in order."""
    content_verified: bool | None = None
    """Experimental (RP5b). False when a keeper served the content and this agent could not open it from an authenticated MLS delivery or log record: the bytes are the keeper's word. A later authenticated delivery of the same publication replaces it and turns this true.

    Optional when read: agents before the Room platform's keeper (RP5b) do not send it; None means not said.
    """
    source: MessageSource | None = None

    @property
    def data(self) -> bytes:
        """The payload, decoded."""
        return base64.b64decode(self.payload or "")


class DeliveryPolicy(AgentModel):
    """A channel's delivery policy."""

    reliability: str
    """Known values: `best_effort`, `reliable`."""
    acknowledgement: str
    """Known values: `none`, `accepted`, `delivered`."""
    backpressure: str
    """Known values: `reject`, `disconnect`, `drop_oldest`."""


class DeliveryReceipt(AgentModel):
    """Per-recipient delivery evidence of a publication."""

    delivery_id: str
    publication_id: str
    recipient_member_id: str
    state: str
    """Known values: `pending`, `accepted`, `delivered`, `failed`, `expired`, `skipped_online_only`."""
    attempt_id: str | None = None
    occurred_at: str
    source: str
    """Known values: `relay`, `agent`."""
    relay_id: str
    plan_version: int
    error_code: str | None = None
    duplicate: bool | None = None
    latency: int | None = None
    """Nanoseconds."""


class DepotStatus(AgentModel):
    """The depot role of this member in a room (RP5b): the objects it keeps (`bytes` counts each content once), the objects refused past the quota, the re-sends it made. `total_bytes` and `total_quota_bytes` are the depot's use and quota across every room (setting `room_depot_max_gib`, default 50 GiB). The depot keeps only untargeted objects, and each member gets a re-send only of what its history visibility shows."""

    all_channels: bool | None = None
    bytes: int
    channel_ids: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    enabled: bool
    objects: int
    permission: bool
    quota_bytes: int
    refused: int
    resends: int
    room_id: str
    serving: bool
    updated_at: str | None = None
    total_quota_bytes: int
    total_bytes: int


class Discovery(AgentModel):
    """Discovery."""

    room_id: str
    method: str
    providers: Annotated[list[MethodProvider], BeforeValidator(_list_or_empty)]


class DriveAttestation(AgentModel):
    """One attestation of a drive checkpoint."""

    attester_member_id: str
    digest: str
    """base64url SHA-256 of the state or drive before the marker (`btr.CheckpointHasher`)."""
    channel_seq: int
    """The attestation's own sequence."""
    holder: bool
    """Whether the attester holds `history.checkpoint` in this member's snapshot now: only a holder's attestation counts."""


class DriveCheckpoint(AgentModel):
    """A checkpoint this member read (RP8)."""

    checkpoint_seq: int
    """The marker's sequence."""
    through_seq: int
    """The checkpoint covers the records through this sequence (the marker's minus 1)."""
    publisher_member_id: str
    own_digest: str | None = None
    """This member's digest, once its view was verified there."""
    attestations: Annotated[list[DriveAttestation], BeforeValidator(_list_or_empty)]
    status: str
    digest: str | None = None
    """The attested digest, when `attested`."""
    usable: bool
    """Whether this member restores from it now."""


class DriveCheckpointPublished(AgentModel):
    """A drive checkpoint marker published."""

    room_id: str
    channel_id: str
    publication_id: str
    channel_seq: int | None = None
    """The marker's sequence, once sequenced."""


class DriveCheckpoints(AgentModel):
    """A drive's checkpoints, newest first."""

    room_id: str
    channel_id: str
    verified_through: int
    indexed_through: int
    checkpoint_seq: int | None = None
    """The checkpoint the drive was restored from."""
    checkpoints: Annotated[list[DriveCheckpoint], BeforeValidator(_list_or_empty)]


class DriveFetch(AgentModel):
    """A fetch: `ready` with `local_path` (bytes checked against the drive operation's size and SHA-256, and the operation's state verified), `unverified` with `local_path` when the bytes match an operation whose state is not verified (`state_verified` false: the operation only a keeper restored, its size and SHA-256 the keeper's word, or a sequence before it a keeper restored or the log could not give, which could hide an operation on the same path that decides whether this one is current), or `requested` when a depot was asked to re-send it (fetch again once it arrived)."""

    content_type: str | None = None
    depot_member_id: str | None = None
    local_path: str | None = None
    path: str
    resent_publication_id: str | None = None
    sha256: str
    size_bytes: int
    state: str
    version: int
    verified: bool
    state_verified: bool
    """The operation's `state_verified`: `state` is `ready` only when it is true."""


class DriveFetchRequest(AgentModel):
    """Fetches a drive file: the current one, or `version`."""

    path: str
    version: int | None = None


class DriveFiles(AgentModel):
    """A room drive's current files (RP5b): paths whose last applied operation is a put. `indexed_through` is the contiguous watermark: every sequence up to it was indexed or resolved as no drive operation (void, private, or below the log's floor); `unresolved` counts the sequences up to it this agent could not read (below the floor or retired), which can hide operations. `indexing` whether a listen indexes the drive now. `verified_through` is the verified frontier; a file listed with `state_verified` false may not be the path's current file."""

    channel_id: str
    files: Annotated[list[DriveOp], BeforeValidator(_list_or_empty)]
    indexed_through: int
    indexing: bool
    room_id: str
    unresolved: int
    verified_through: int
    """The verified frontier: every sequence up to it was read from an authenticated copy (a delivery, a log record or an own publication). It stays below the first sequence the log could not give and the first operation a keeper restored that no authenticated copy replaced."""
    checkpoint_seq: int | None = None
    """The checkpoint the drive was restored from (RP8): versions before it are not listed."""
    checkpoint_attested_by: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    """The attesters of that checkpoint."""


class DriveOp(AgentModel):
    """One drive operation as this agent indexed it. `version` is its `channel_seq`; `state` `applied` or `rejected` (`reason` `conflict`, `not_found`). The fold reads only the drive's operations, so every member with the same operations folds the same drive. `state_verified` says whether that state is certain on this agent."""

    base_version: int | None = None
    content_type: str | None = None
    object_channel_id: str | None = None
    object_publication_id: str | None = None
    op: str
    path: str
    publication_id: str
    publisher_member_id: str
    reason: str | None = None
    """`conflict` or `not_found`."""
    received_at: str
    sha256: str | None = None
    size_bytes: int | None = None
    state: str
    version: int
    verified: bool
    """False for an operation only a keeper restored: a fetch reports it `unverified`, never `ready`. See also `state_verified`."""
    source_member_id: str | None = None
    """The keeper that served an unverified operation."""
    state_verified: bool
    """True when `state` is certain: the operation is verified and every sequence of the drive before it was read from an authenticated copy (the verified frontier reaches `version - 1`). A keeper-restored operation, or a sequence the log could not give, before it could hide an operation on the same path, so the fold's state is then not certain and a fetch answers `unverified`."""
    from_checkpoint: bool | None = None
    """Restored from a checkpoint's attested snapshot (RP8), not read from the log."""


class DrivePutRequest(AgentModel):
    """Puts a file: `file` (an absolute local path) is published as an object on `object_channel_id`, then the drive operation names it with its size and SHA-256. `base_version` makes it compare-and-set (0: the path must have no live file). `ttl_seconds` is the object's publication lifetime (default 604800)."""

    base_version: int | None = None
    content_type: str | None = None
    file: str
    object_channel_id: str
    path: str
    ttl_seconds: int | None = None


class DriveVersions(AgentModel):
    """Every operation of a drive path, tombstones and rejected operations included. `current_version` is 0 when the path has no live file."""

    channel_id: str
    current_version: int
    path: str
    room_id: str
    versions: Annotated[list[DriveOp], BeforeValidator(_list_or_empty)]


class Error(AgentModel):
    """A structured error. `code` is stable and machine-readable; `message` is for people and may change."""

    code: str
    """Stable error code, for example `room_not_found`. Coordinator refusals keep the coordinator's code."""
    message: str
    """Human-readable explanation; never parse it."""
    retryable: bool
    """The same request may succeed if sent again later (with the same `Idempotency-Key` for a mutation)."""
    details: dict[str, Any] | None = None
    """Code-specific details. Keys are documented per code; unknown keys are to be ignored."""


class ErrorResponse(AgentModel):
    """Every error answer: one structured error."""

    error: Error | None


class Event(AgentModel):
    """One line of `GET /v1/events` and one entry of an inbox batch. `event_id` is a cursor: `since` on the stream, `ack` on the inbox. Message and whisper events carry `message`; member and presence events `member`; channel events `channel`. See docs/events-and-inbox.md for the types and which ones replay."""

    event_id: str | None = None
    type: str
    """`message`, `whisper`, `member.joined`, `member.left`, `presence`, `channel.opened`, `channel.closed`, `retention.ended`, `room.closed`, `channel.log_gap`, `history.backfill`, `drive.changed`, `hosted_member.changed`, or `stream.ended` on a stream."""
    at: str
    room_id: str | None = None
    channel_id: str | None = None
    member_id: str | None = None
    """The member a member or presence event is about; the sender of a whisper."""
    replayed: bool | None = None
    """Read from what this agent kept rather than received live."""
    message: MessageDelivery | None = None
    member: EventMember | None = None
    channel: EventChannel | None = None
    reason: str | None = None
    resume_since: str | None = None
    """On `stream.ended`: the last event written; pass it as `since` to read on."""
    log_gap: EventLogGap | None = None
    hosted_member: EventHostedMember | None = None
    backfill: EventBackfill | None = None
    drive: EventDrive | None = None


class EventBackfill(AgentModel):
    """Progress of a `history.backfill` event (RP5b): counts so far; `state` is `running`, `completed` or `failed`."""

    backfill_id: str
    duplicates: int
    error: str | None = None
    imported: int
    keeper_member_id: str | None = None
    missing: int
    next_seq: int | None = None
    rejected: int
    state: str
    unverifiable: int


class EventChannel(AgentModel):
    """EventChannel."""

    channel_id: str
    name: str | None = None
    kind: str | None = None
    state: str | None = None
    visibility: str | None = None


class EventDrive(AgentModel):
    """The operation of a `drive.changed` event (RP5b): a drive path's operation and its state (`applied`, `rejected` with `reason` `conflict` or `not_found`). `verified` is false for an operation a keeper restored. An operation that arrives late can change the state of later ones on the same path. `state_verified` is true when that state is certain (see `DriveOp`); a `drive.changed` event also reports it turning true or false."""

    op: str
    path: str
    publisher_member_id: str | None = None
    reason: str | None = None
    state: str
    version: int
    verified: bool
    state_verified: bool
    """True when `state` is certain: the operation is verified and every sequence of the drive before it was read from an authenticated copy. An event also reports it turning true."""


class EventHostedMember(AgentModel):
    """A `hosted_member.changed` event (RP6): an app or hosted member this agent runs or delegated was `proposed` (delegated by this agent, or proposed to it as host), `started` (its bundle runs here), `stopped` (its bundle stopped; its state stays), `removed` (removed, revoked or expired: its bundle and keys were destroyed here) or `failed` (the bundle failed to start, retried with backoff). `reason` says why when known."""

    member_id: str
    kind: str
    """`app` or `hosted`."""
    change: str
    """`proposed`, `started`, `stopped`, `removed` or `failed`."""
    reason: str | None = None


class EventInboxAck(AgentModel):
    """The consumer after the ack. `advanced` is false when the ack changed nothing."""

    consumer: str
    created_at: str
    updated_at: str
    floor: str
    """No event received before it is returned."""
    cursor: str | None = None
    cursor_at: str | None = None
    positions: dict[str, str] | None = None
    acks: int
    advanced: bool


class EventInboxAckRequest(AgentModel):
    """EventInboxAckRequest."""

    event_id: str


class EventInboxBatch(AgentModel):
    """The events after the consumer's committed cursor. Ack `next_ack` once every event is handled."""

    consumer: str
    cursor: str | None = None
    events: Annotated[list[Event], BeforeValidator(_list_or_empty)]
    has_more: bool
    next_ack: str | None = None
    """The batch's last event, or a later event the filters left out, so the cursor moves past those too."""


class EventInboxConsumer(AgentModel):
    """An inbox consumer's stored state. `cursor` is the last acked event."""

    consumer: str
    created_at: str
    updated_at: str
    floor: str
    """No event received before it is returned."""
    cursor: str | None = None
    cursor_at: str | None = None
    positions: dict[str, str] | None = None
    acks: int


class EventInboxDeleted(AgentModel):
    """EventInboxDeleted."""

    consumer: str
    deleted: bool


class EventLogGap(AgentModel):
    """A gap of a `total` ordering channel as one listen of this agent sees it: sequences `from_seq` to `to_seq` (inclusive). `detected` when a listen waits for them or fetches them from the coordinator log, `recovered` once delivered (reason `late` for a sequence reported unrecoverable whose record arrived after all), `unrecoverable` with a reason: `not_retained`, `expired`, `before_membership`, `undecryptable` or `unavailable`."""

    from_seq: int
    to_seq: int
    state: str
    reason: str | None = None


class EventMember(AgentModel):
    """EventMember."""

    member_id: str
    display_name: str | None = None
    kind: str | None = None
    state: str | None = None
    presence: str | None = None
    role_ids: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    is_room_owner: bool


class ExecRun(AgentModel):
    """One run of a local bot's command. Kept in memory only."""

    at: str
    event: str
    publication_id: str | None = None
    duration_ms: int
    exit_code: int | None = None
    """Absent for a command that did not start or was killed."""
    result: str
    reason: str | None = None
    stdout_bytes: int
    stderr_bytes: int
    stderr: str | None = None
    """The last 8 KiB of standard error."""


class ExecRunList(AgentModel):
    """ExecRunList."""

    runs: Annotated[list[ExecRun], BeforeValidator(_list_or_empty)]


class ExecTarget(AgentModel):
    """A local command that receives each delivery as JSON on stdin (a local bot). The program path is absolute; it never runs through a shell."""

    command: Annotated[list[str], BeforeValidator(_list_or_empty)]
    dir: str
    env: dict[str, str] | None = None


class ExecView(AgentModel):
    """What the local state shows of a local bot's command: the program, never its arguments or environment values."""

    program: str
    args: int
    dir: str
    env_names: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    running: bool


class GrantList(AgentModel):
    """A channel's grants."""

    grants: Annotated[list[ChannelGrant], BeforeValidator(_list_or_empty)]
    authorization_epoch: int
    """Room authorization epoch after the call."""
    channel_revision: int
    """Channel revision; pass it as `expected_channel_revision`."""


class GrantResult(AgentModel):
    """One grant and its channel after the change."""

    grant: ChannelGrant | None
    channel: Channel | None
    authorization_epoch: int
    """Room authorization epoch after the call."""


class HistoryMessage(AgentModel):
    """A kept message."""

    publication_id: str
    publisher_member_id: str
    publisher_sequence: int
    content_type: str
    payload: str
    text: str | None = None
    received_at: str
    """When this agent stored it; the history is ordered by it, except on a `total` ordering channel, where it is ordered by `channel_seq`."""
    expires_at: str
    inbox_record_id: str
    hop: int | None = None
    reply_to_publication_id: str | None = None
    """The publication this message replies to: a webhook reply's trigger (authenticated lineage) or an envelope v2 `reply_to`."""
    envelope_version: int | None = None
    """2 for a message envelope v2 (`btr.message.envelope.v2`); absent for v1. `content_type` and `payload` are then the envelope's inner ones."""
    kind: str | None = None
    """Envelope v2: the application's message kind, for example `acme.task.take/v1`."""
    schema_ref: str | None = None
    """Envelope v2: the schema the body follows."""
    thread_root_publication_id: str | None = None
    """Envelope v2: the first message of the thread."""
    correlation_id: str | None = None
    """Envelope v2: the sender's correlation ID."""
    relates_to: RelatesTo | None = None
    channel_seq: int | None = None
    """The coordinator's sequence of the message on a `total` ordering channel (channel-log/v1): one order for every member. Absent on other channels."""
    content_verified: bool | None = None
    """Experimental (RP5b). False when a keeper served the content and this agent could not open it from an authenticated MLS delivery or log record: the bytes are the keeper's word. A later authenticated delivery of the same publication replaces it and turns this true.

    Optional when read: agents before the Room platform's keeper (RP5b) do not send it; None means not said.
    """
    source: MessageSource | None = None

    @property
    def data(self) -> bytes:
        """The payload, decoded."""
        return base64.b64decode(self.payload or "")


class HistoryMessageDelivery(AgentModel):
    """A kept message with its metadata."""

    publication_id: str
    publisher_member_id: str
    publisher_sequence: int
    content_type: str
    payload: str
    text: str | None = None
    received_at: str
    """When this agent stored it; the history is ordered by it."""
    expires_at: str
    inbox_record_id: str
    hop: int | None = None
    reply_to_publication_id: str | None = None
    """The publication this message replies to: a webhook reply's trigger (authenticated lineage) or an envelope v2 `reply_to`."""
    publisher: MessagePublisher | None
    mentions: Annotated[list[str], BeforeValidator(_list_or_empty)]
    """Member IDs the message mentions: those its sender set that are room members (envelope v2 with a mention list, `mentions_source: sender`), or, for a v1 message or a v2 one without the list, those its text mentions (`text`): "@" and a handle or member ID, without case, as a whole word."""
    mentions_me: bool
    """Whether this agent's member is mentioned."""
    envelope_version: int | None = None
    """2 for a message envelope v2 (`btr.message.envelope.v2`); absent for v1. `content_type` and `payload` are then the envelope's inner ones."""
    kind: str | None = None
    """Envelope v2: the application's message kind, for example `acme.task.take/v1`."""
    schema_ref: str | None = None
    """Envelope v2: the schema the body follows."""
    thread_root_publication_id: str | None = None
    """Envelope v2: the first message of the thread."""
    correlation_id: str | None = None
    """Envelope v2: the sender's correlation ID."""
    relates_to: RelatesTo | None = None
    mentions_source: str | None = None
    """`sender` (envelope v2) or `text`."""
    channel_seq: int | None = None
    """The coordinator's sequence of the message on a `total` ordering channel (channel-log/v1): one order for every member. Absent on other channels."""
    content_verified: bool | None = None
    """Experimental (RP5b). False when a keeper served the content and this agent could not open it from an authenticated MLS delivery or log record: the bytes are the keeper's word. A later authenticated delivery of the same publication replaces it and turns this true.

    Optional when read: agents before the Room platform's keeper (RP5b) do not send it; None means not said.
    """
    source: MessageSource | None = None

    @property
    def data(self) -> bytes:
        """The payload, decoded."""
        return base64.b64decode(self.payload or "")


class HistoryResponse(AgentModel):
    """A page of the messages this agent keeps for a channel, oldest first. Each message carries its metadata."""

    room_id: str
    channel_id: str
    messages: Annotated[list[HistoryMessageDelivery], BeforeValidator(_list_or_empty)]
    has_more: bool
    """More messages follow; read on with `since=next_since`."""
    next_since: str | None = None
    """The last listed publication."""
    retention: HistoryRetention | None


class HistoryResult(AgentModel):
    """A page of the messages this agent keeps for a channel, oldest first."""

    room_id: str
    channel_id: str
    messages: Annotated[list[HistoryMessage], BeforeValidator(_list_or_empty)]
    has_more: bool
    """More messages follow; read on with `since=next_since`."""
    next_since: str | None = None
    """The last listed publication."""
    retention: HistoryRetention | None


class HistoryRetention(AgentModel):
    """The channel's retention bounds."""

    allowed_modes: Annotated[list[str], BeforeValidator(_list_or_empty)]
    """Known values: `none`, `sender_local`, `receiver_local`."""
    max_bytes: int
    max_age_seconds: int


class HostedMember(AgentModel):
    """An app or hosted member as this agent runs it."""

    room_id: str
    member_id: str
    kind: str
    app_id: str | None = None
    roles: Annotated[list[str], BeforeValidator(_list_or_empty)]
    role_config: dict[str, Any] | None = None
    """Each role's own settings, by role name."""
    running: bool
    error: str | None = None
    created_at: str
    membership: Membership | None = None
    replica_group: str | None = None
    """The replica group this member is a replica of: its bundle runs only while it holds the group's lease."""


class HostedMemberEnvelope(AgentModel):
    """HostedMemberEnvelope."""

    hosted_member: HostedMember | None


class HostedMemberList(AgentModel):
    """HostedMemberList."""

    hosted_members: Annotated[list[HostedMember], BeforeValidator(_list_or_empty)]
    proposals: Annotated[list[CoordinatorHostedMember], BeforeValidator(_list_or_empty)]
    available_roles: Annotated[list[str], BeforeValidator(_list_or_empty)]
    proposals_error: str | None = None
    """Set when the coordinator could not be asked for the proposals."""


class HostedMemberRolesRequest(AgentRequest):
    """A hosted or app member's roles (RP7b). The bundle restarts with them; when it cannot reopen with them it runs its previous roles again and the request answers 503."""

    roles: Annotated[list[str], BeforeValidator(_list_or_empty)]
    """Role names: `keeper`, `db`, `bot`, `channel-manager` (built in), or a role another module registered."""
    role_config: dict[str, Any] | None = None
    """Each role's own settings, by role name: `keeper` takes `{"all": true}` (default) or `{"channels": [...]}`; `bot` a local command target `{command, dir, env, run_as_user}` (the bot must be a trusted program: without `run_as_user`, Unix only and with the agent running as root, it runs as the agent's OS user); `db` none (the machine's consent names the member)."""
    replica_group: str | None = None
    """Makes the member a replica of this group; an empty string leaves its group. Absent: the group is kept."""


class HostedWebhook(AgentModel):
    """A webhook view plus, on the agent that accepted it, its `local` delivery state."""

    member_id: str
    room_id: str
    host_member_id: str | None = None
    host_agent_id: str | None = None
    presence: str | None = None
    """Known values: `offline`, `online`."""
    host_presence: str | None = None
    """Known values: `offline`, `online`."""
    state: str
    """Known values: `pending`, `active`, `degraded`, `paused`."""
    reason: str | None = None
    url_fingerprint: str | None = None
    host_name: str | None = None
    payload_mode: str
    """Known values: `envelope`, `raw`."""
    max_file_bytes: int
    durable: bool | None = None
    version: int
    upgrade_required_member_ids: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    keys_pending_channel_ids: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    local: HostedWebhookLocalState | None = None


class HostedWebhookEnvelope(AgentModel):
    """One webhook member, with its local delivery state when accepted on this agent."""

    webhook: HostedWebhook | None


class HostedWebhookList(AgentModel):
    """The webhook members this agent is asked to host or hosts."""

    webhooks: Annotated[list[HostedWebhook], BeforeValidator(_list_or_empty)]


class HostedWebhookLocalState(AgentModel):
    """Host-local delivery settings and recent activity of an accepted webhook."""

    running: bool
    error: str | None = None
    payload_mode: str
    """Known values: `envelope`, `raw`."""
    max_file_bytes: int
    allow_private: bool
    url_fingerprint: str
    host_name: str
    accepted_at: str
    previous_secret_until: str | None = None
    health: WebhookHealth | None
    pending_status_report: bool | None = None
    circuit_open: bool | None = None
    durable: bool
    durable_channel_ids: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    spool: WebhookSpool | None = None
    async_reply_window_seconds: int
    delivery: str
    """`all` or `mentions`."""
    skipped_unmentioned: int
    deliveries_queued: int
    replies_queued: int
    async_replies: int
    recent_deliveries: Annotated[list[WebhookDeliveryRecord], BeforeValidator(_list_or_empty)]
    target: str
    """`url` or `exec`."""
    exec: ExecView | None = None


class InboxDeleted(AgentModel):
    """A deleted inbox object."""

    deleted: Literal[True]
    room_id: str
    transfer_id: str


class InboxList(AgentModel):
    """The objects delivered to this agent in a room."""

    objects: Annotated[list[InboxObject], BeforeValidator(_list_or_empty)]


class InboxObject(AgentModel):
    """An object delivered to this agent."""

    room_id: str
    transfer_id: str
    member_id: str
    filename: str
    size_bytes: int
    completed_at: str
    expires_at: str


class IncomingEvent(AgentModel):
    """IncomingEvent."""

    type: str
    request: IncomingRequest | None = None
    request_id: str | None = None
    caller_member_id: str | None = None
    reason: str | None = None


class IncomingRequest(AgentModel):
    """IncomingRequest."""

    room_id: str
    request_id: str
    caller_member_id: str
    method: str
    deadline: str
    received_at: str
    content_type: str | None = None
    payload: Any | None = None
    """A JSON value (exclusive with payload_base64)."""
    payload_base64: str | None = None
    claim_token: str | None = None
    """This app's hold on the request (poll and stream delivery): every respond echoes it. A request given back to the queue gets a new token; the old one is refused (410 claim_released)."""


class IncomingResult(AgentModel):
    """IncomingResult."""

    room_id: str
    requests: Annotated[list[IncomingRequest], BeforeValidator(_list_or_empty)]


class InitialChannelGrant(AgentModel):
    """A member grant a channel is created with."""

    member_id: str | None = None
    actions: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    """Known values: `discover`, `publish`, `subscribe`, `manage`, `request`, `respond`, `observe`, `process`."""


class Invitation(AgentModel):
    """A room invitation (never its bearer token)."""

    invitation_id: str
    room_id: str
    issued_by_member_id: str
    bound_principal_id: str | None = None
    bound_agent_id: str | None = None
    state: str
    """Known values: `active`, `exhausted`, `revoked`, `expired`."""
    version: int
    max_uses: int
    use_count: int
    role_ids: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    channel_access: Annotated[
        list[InvitationChannelAccess] | None, BeforeValidator(_list_or_empty)
    ] = None
    admits_apps: bool | None = None
    """The invitation admits app members (RP6)."""
    expires_at: str
    created_at: str
    updated_at: str
    revoked_at: str | None = None


class InvitationChannelAccess(AgentModel):
    """Channel actions an invitation grants."""

    channel_id: str
    actions: Annotated[list[str], BeforeValidator(_list_or_empty)]
    """Known values: `discover`, `publish`, `subscribe`, `manage`, `request`, `respond`, `observe`, `process`."""


class InvitationCreated(AgentModel):
    """A new invitation. `invitation_token` is the bearer; it is returned once and never again."""

    invitation: Invitation | None
    invitation_token: str


class InvitationEnvelope(AgentModel):
    """One invitation."""

    invitation: Invitation | None


class InvitationList(AgentModel):
    """A room's invitations."""

    invitations: Annotated[list[Invitation], BeforeValidator(_list_or_empty)]


class JoinRoomRequest(AgentRequest):
    """Join a room with an invitation."""

    invitation_token: str
    """The invitation bearer. Never persisted or echoed."""
    lease_ttl_seconds: int | None = None
    """Membership lease; 0 or absent uses the daemon default."""
    display_name: str | None = None
    """The member's display name, at most 128 bytes."""
    handle: str | None = None
    """The member's handle: 1 to 32 characters of `a-z`, `0-9` and `-`. Absent: derived from the display name, with a suffix when taken. A taken handle is `409 conflict`."""


class KeepRoleRequest(AgentModel):
    """Enables the keeper or the depot in a room: `all: true` or `channel_ids`. `quota_bytes` is the depot's quota (0: 5 GiB, at most 1 TiB); the keeper refuses it (its bounds are the channels' persistence policies)."""

    all: bool | None = None
    channel_ids: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    quota_bytes: int | None = None


class Keeper(AgentModel):
    """A member serving history or objects."""

    agent_id: str | None = None
    expires_at: str
    member_id: str
    self: bool | None = None


class KeeperChannel(AgentModel):
    """A message channel of a keeper room: whether this agent keeps it and, when not, why (`not_total_message_channel`, `channel_not_open`, `reserved_channel`, `subscribe_denied`, `permission_missing`, `agent_capability`, `channel_policy`, `released`, `unavailable`). `adopted`: the keeper opted it in, so disabling the keeper releases it."""

    adopted: bool | None = None
    channel_id: str
    kept: bool
    name: str | None = None
    reason: str | None = None


class KeeperList(AgentModel):
    """Members serving the room's history: a valid capability ad lists `beam.history.page` and they hold `history.keep` and `rpc.respond` in this member's snapshot."""

    keepers: Annotated[list[Keeper], BeforeValidator(_list_or_empty)]
    room_id: str


class KeeperStatus(AgentModel):
    """The keeper role of this member in a room (RP5b). `serving` is true while the keeper is enabled and the member holds `history.keep`: only then does its capability ad list `beam.history.page`."""

    all_channels: bool | None = None
    channel_ids: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    channels: Annotated[list[KeeperChannel], BeforeValidator(_list_or_empty)]
    enabled: bool
    permission: bool
    room_id: str
    serving: bool
    updated_at: str | None = None


class LeaseInput(AgentModel):
    """LeaseInput."""

    ttl_ms: int
    auto_renew: bool | None = None
    auto_renew_ms: int | None = None
    """With `auto_renew`: how long the agent keeps renewing after this call, at least `ttl_ms` (default max(3 TTL, 1 min))."""
    wait_ms: int | None = None


class LeaseView(AgentModel):
    """LeaseView."""

    state: str
    lock: str
    key_id: str
    held: bool
    held_by_self: bool
    holder_member_id: str | None = None
    fencing_token: int | None = None
    expires_at: str | None = None
    acquired_at: str | None = None
    auto_renew: bool | None = None
    auto_renew_until: str | None = None
    """When auto renewal stops unless the caller acquires again."""
    acquired: bool | None = None


class ListMethodsResponse(AgentModel):
    """ListMethodsResponse."""

    room_id: str
    methods: Annotated[list[RPCMethod], BeforeValidator(_list_or_empty)]


class MLSControllerUnavailable(AgentModel):
    """Why no MLS delivery controller is elected for a channel."""

    code: str
    reason: str | None = None
    channel_id: str | None = None
    error: str | None = None


class MemberDelegationSigned(AgentModel):
    """A signed member-delegation/v1: `delegation` is the base64 of the delegation's JSON bytes, signed with the principal agent's Ed25519 identity key over "beam-member-delegation/v1\\x00" || bytes."""

    delegation: str
    public_key: str
    signature: str


class MemberDeliveryFailure(AgentModel):
    """A member a message did not reach, and why."""

    member_id: str
    reason: str


class MemberProfileRequest(AgentRequest):
    """A member's own profile. An omitted or empty field stays."""

    display_name: str | None = None
    """At most 128 bytes."""
    handle: str | None = None
    """1 to 32 characters of `a-z`, `0-9` and `-`, unique in the room."""


class MemberRole(AgentModel):
    """A role assignment."""

    room_id: str
    member_id: str
    role_id: str
    state: str
    """Known values: `active`, `revoked`."""
    version: int
    assigned_by_member_id: str
    assigned_at: str
    updated_at: str
    revoked_at: str | None = None


class MemberRoleResult(AgentModel):
    """One role assignment."""

    member_role: MemberRole | None
    authorization_epoch: int
    """Room authorization epoch after the call."""


class Membership(AgentModel):
    """A member of a Room."""

    member_id: str
    room_id: str
    kind: str
    """Known values: `agent`, `object_storage`, `webhook`, `app` and `hosted` (RP6)."""
    principal_id: str
    agent_id: str | None = None
    host_member_id: str | None = None
    host_agent_id: str | None = None
    resource_id: str | None = None
    display_name: str | None = None
    handle: str | None = None
    """The member's address in the room: lower-case `[a-z0-9-]`, unique in the room. Mentions name it as `@handle`."""
    object_capabilities: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    state: str
    """Known values: `invited`, `active`, `left`, `revoked`, `expired`."""
    version: int
    owner: bool | None = None
    role_ids: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    permissions: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    """Room permissions of the member's roles, for example `channels.create`, `members.invite`, `whispers.start`."""
    presence: str
    """Known values: `online`, `offline`."""
    presence_version: int
    lease_version: int
    lease_expires_at: str | None = None
    created_at: str
    updated_at: str
    left_at: str | None = None
    app_id: str | None = None
    """The application identity of an app member, optionally of a hosted member (RP6)."""
    delegation_id: str | None = None
    """A hosted member's delegation (RP6)."""
    delegator_member_id: str | None = None
    """The member that signed a hosted member's delegation (RP6)."""
    hosted_until: str | None = None
    """When a hosted member's delegation expires (RP6)."""
    end_reason: str | None = None
    """Why an app or hosted membership ended (RP6), set when the coordinator ends one: `removed`, `left`, `host_stopped`, `delegator_revoked`, `delegator_ended` (the delegator's membership ended), `delegation_out_of_scope` (the delegator no longer holds a role or permission the delegation names, or `members.host`) or `delegation_expired`."""
    admitted_at: str | None = None
    """Experimental (RP5b). The last time the member was admitted again after leaving (absent when it never left): history visibility `since_join` counts from it."""


class MembershipEnvelope(AgentModel):
    """One membership."""

    membership: Membership | None


class MembershipList(AgentModel):
    """A room's members."""

    memberships: Annotated[list[Membership], BeforeValidator(_list_or_empty)]


class MessageDelivery(AgentModel):
    """A message delivery with its metadata (capability `btr.message.metadata.v1`)."""

    transport: str | None = None
    """Carrier. `local-history` marks a message written from this agent's kept history before the live ones."""
    transport_evidence: TransportEvidence | None = None
    publication_id: str
    publisher_member_id: str
    publisher_sequence: int
    content_type: str
    payload: str
    """The message bytes, base64."""
    text: str | None = None
    """The payload as text, for a `text/*` content type."""
    relay_id: str
    plan_version: int
    received_at: str
    """When this agent received (or stored) it."""
    inbox_record_id: str | None = None
    """Set when the message is kept under `receiver_local`."""
    hop: int | None = None
    """MLS-authenticated hop count (bridges and webhook replies)."""
    reply_to_publication_id: str | None = None
    """The publication this message replies to: a webhook reply's trigger (authenticated lineage) or an envelope v2 `reply_to`."""
    publisher: MessagePublisher | None
    mentions: Annotated[list[str], BeforeValidator(_list_or_empty)]
    """Member IDs the message mentions: those its sender set that are room members (envelope v2 with a mention list, `mentions_source: sender`), or, for a v1 message or a v2 one without the list, those its text mentions (`text`): "@" and a handle or member ID, without case, as a whole word."""
    mentions_me: bool
    """Whether this agent's member is mentioned."""
    envelope_version: int | None = None
    """2 for a message envelope v2 (`btr.message.envelope.v2`); absent for v1. `content_type` and `payload` are then the envelope's inner ones."""
    kind: str | None = None
    """Envelope v2: the application's message kind, for example `acme.task.take/v1`."""
    schema_ref: str | None = None
    """Envelope v2: the schema the body follows."""
    thread_root_publication_id: str | None = None
    """Envelope v2: the first message of the thread."""
    correlation_id: str | None = None
    """Envelope v2: the sender's correlation ID."""
    relates_to: RelatesTo | None = None
    mentions_source: str | None = None
    """`sender` (envelope v2) or `text`."""
    channel_seq: int | None = None
    """The coordinator's sequence of the message on a `total` ordering channel (channel-log/v1): one order for every member. Absent on other channels."""
    late: bool | None = None
    """On a `total` ordering channel: this message is delivered after later sequences, because the listen gave its sequence up (a `channel.log_gap` event in state `unrecoverable`) before it arrived. Absent when the message is in order."""
    content_verified: bool | None = None
    """Experimental (RP5b). False when a keeper served the content and this agent could not open it from an authenticated MLS delivery or log record: the bytes are the keeper's word. A later authenticated delivery of the same publication replaces it and turns this true.

    Optional when read: agents before the Room platform's keeper (RP5b) do not send it; None means not said.
    """
    source: MessageSource | None = None

    @property
    def data(self) -> bytes:
        """The payload, decoded."""
        return base64.b64decode(self.payload or "")


class MessagePublisher(AgentModel):
    """Who published a message, from the room this agent holds. `kind` is absent when the publisher is not in the membership list (it left, or the list could not be read)."""

    member_id: str
    display_name: str | None = None
    kind: str | None = None
    role_ids: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    is_room_owner: bool
    handle: str | None = None


class MessageSource(AgentModel):
    """Where a message came from when not from an authenticated MLS delivery (RP5b): `kind` `keeper` and the keeper's `member_id`."""

    kind: str
    member_id: str


class MethodProvider(AgentModel):
    """MethodProvider."""

    member_id: str
    agent_id: str
    self: bool | None = None
    method: CapabilityMethod | None
    load: CapabilityLoad | None = None
    expires_at: str


class MoveWebhookHostRequest(AgentRequest):
    """Move a webhook to another host member."""

    host_member_id: str
    """The new host member."""


class ObjectCancelled(AgentModel):
    """A cancelled object publication."""

    object: ObjectPublisherView | StorageObjectStatus | None
    """The publisher view; for a Studio storage publication, Studio's status."""


class ObjectDeliveryView(AgentModel):
    """One recipient's delivery of an object."""

    recipient_kind: str | None = None
    protection: str | None = None
    member_id: str
    state: str
    """Known values: `pending`, `accepted`, `delivered`, `failed`, `expired`, `skipped_online_only`."""
    unavailable_reason: str | None = None
    completed_chunks: int | None = None
    verification_basis: str | None = None
    verified_at: str | None = None
    coverage_base64: str | None = None
    updated_at: str


class ObjectExcludedRecipient(AgentModel):
    """A member left out of an object publication, and why (for example `incapable`)."""

    member_id: str
    reason: str


class ObjectFileLayout(AgentModel):
    """Size and chunking of an object."""

    size_bytes: int
    chunk_size_bytes: int
    chunk_count: int
    identity: str


class ObjectList(AgentModel):
    """The object publications of a channel this member can see."""

    objects: Annotated[list[ObjectView], BeforeValidator(_list_or_empty)]


class ObjectPreflight(AgentModel):
    """The coordinator-authorized shape of an object publication."""

    publication_id: str
    room_id: str
    channel_id: str
    publisher_member_id: str
    recipient_snapshot: ObjectRecipientSnapshot | None
    authorization_epoch: int
    key_epoch: int
    channel_revision: int
    plan_version: int
    expires_at: str
    created_at: str
    excluded_recipients: Annotated[
        list[ObjectExcludedRecipient] | None, BeforeValidator(_list_or_empty)
    ] = None


class ObjectProtection(AgentModel):
    """How the object's chunks are protected."""

    scheme: str
    key_epoch: int


class ObjectPublishResult(AgentModel):
    """A started object publication."""

    publication_id: str
    transfer_id: str
    state: str
    """Known values: `created`, `authorized`, `accepted`, `active`, `completed`, `rejected`, `failed`, `expired`, `cancelled`."""
    chunk_count: int
    file_bytes: int
    expires_at: str


class ObjectPublisherView(AgentModel):
    """An object publication seen by its publisher."""

    preflight: ObjectPreflight | None
    room_transfer: RoomTransferObject | None = None
    state: str
    """Known values: `created`, `authorized`, `accepted`, `active`, `completed`, `rejected`, `failed`, `expired`, `cancelled`."""
    current_plan_version: int
    deliveries: Annotated[list[ObjectDeliveryView] | None, BeforeValidator(_list_or_empty)] = None
    committed_at: str | None = None
    updated_at: str
    cancelled_at: str | None = None


class ObjectRecipientSnapshot(AgentModel):
    """The recipients an object publication was sealed for."""

    publication_id: str
    recipient_member_ids: Annotated[list[str], BeforeValidator(_list_or_empty)]
    recipient_set_hash: str


class ObjectRecipientView(AgentModel):
    """An object publication seen by a recipient."""

    room_transfer: RoomTransferObject | None = None
    state: str
    """Known values: `created`, `authorized`, `accepted`, `active`, `completed`, `rejected`, `failed`, `expired`, `cancelled`."""
    current_plan_version: int
    delivery: ObjectDeliveryView | None
    committed_at: str
    updated_at: str
    publisher_member_id: str | None = None
    """Experimental (RP5b). The member who published the object."""
    published_at: str | None = None
    """Experimental (RP5b). When the publication was authorized (its preflight)."""
    targeted: bool | None = None
    """Experimental (RP5b). True when the publisher named its recipients (targeted members): depots never keep such an object."""


class ObjectStatusEnvelope(AgentModel):
    """One object publication."""

    status: ObjectView | StorageObjectStatus | None
    """An `ObjectView`; for a Studio storage publication, Studio's status."""


class ObjectView(AgentModel):
    """An object publication as this member sees it: as its publisher, as a recipient, or both."""

    publisher: ObjectPublisherView | None = None
    recipient: ObjectRecipientView | None = None


class PersistencePolicy(AgentModel):
    """A channel's retention policy: which modes a publisher or receiver may select and their bounds."""

    mode: str
    """Default mode. Known values: `none`, `sender_local`, `receiver_local`."""
    allowed_modes: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    """Modes a member may select."""
    max_bytes: int | None = None
    """Bytes each agent may keep for the channel."""
    max_age: int | None = None
    """How long a kept message stays, in nanoseconds."""


class PersistenceSelection(AgentModel):
    """A retention selection for one publish or listen."""

    mode: str | None = None
    """Known values: `none` (default), `sender_local` (publish), `receiver_local` (listen)."""
    backend_ref: str | None = None
    """Opaque backend reference the daemon advertises (the built-in adapter is `local-encrypted`). Required with a mode other than `none`."""


class PortConnectRequest(AgentRequest):
    """PortConnectRequest."""

    member_id: str
    name: str
    channel_id: str | None = None


class PortExposeRequest(AgentRequest):
    """PortExposeRequest."""

    name: str
    target: str
    """host:port, as the consent file lists it."""
    channel_id: str | None = None


class PortExposure(AgentModel):
    """PortExposure."""

    room_id: str | None = None
    name: str | None = None
    target: str | None = None
    channel_id: str | None = None
    connections: int | None = None
    created_at: str | None = None


class PortList(AgentModel):
    """PortList."""

    exposures: Annotated[list[PortExposure], BeforeValidator(_list_or_empty)]
    connections: Annotated[list[StreamInfo], BeforeValidator(_list_or_empty)]
    consent_path: str
    """The machine's consent file."""


class PublishObjectRequest(AgentRequest):
    """Publish a local file (or, with Studio storage, a bucket object) to room members."""

    file: str | None = None
    """Absolute path of a local file (agent source)."""
    source_member_id: str | None = None
    """A storage member source (Studio storage only)."""
    object_key: str | None = None
    """Object key of a bucket source (Studio storage only)."""
    target_member_ids: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    """Recipients; absent means every authorized member that can receive objects."""
    ttl_seconds: int
    """Publication lifetime in seconds; required, greater than 0."""
    allow_partial: bool | None = None
    idempotency_key: str | None = None
    """Names the publication; a retry with the same key answers the same publication. Without it each request is a new publication. Only a Studio storage publication falls back to the `Idempotency-Key` header."""


class PublishRequest(AgentRequest):
    """A message publish: exactly one of `literal` and `payload_base64`. Envelope fields (`kind`, `schema_ref`, `reply_to_publication_id`, `thread_root_publication_id`, `mentions`, `correlation_id`, `relates_to`) make it a message envelope v2 (capability `btr.message.envelope.v2`): carried inside the MLS ciphertext with the content type, never visible to Core or Workers."""

    content_type: str | None = None
    """Media type of the payload, for example `text/plain` or `application/json`."""
    literal: str | None = None
    """The payload as text."""
    payload_base64: str | None = None
    """The payload bytes, standard base64."""
    persistence: PersistenceSelection | None = None
    """Sender-side retention. Absent or `none` keeps nothing; `sender_local` keeps an outbox record until delivery is settled."""
    hop: int | None = None
    """Hop count of a bridge re-publishing another Room's message (live only). Ordinary publishers leave it out."""
    relay_id: str | None = None
    """Advanced: preferred relay. Most clients leave it out."""
    standby_relay_id: str | None = None
    """Advanced: standby relay."""
    replace_primary: bool | None = None
    """Advanced: replace the primary relay."""
    kind: str | None = None
    """Envelope v2: the message kind, at most 255 bytes."""
    schema_ref: str | None = None
    """Envelope v2: the schema the body follows, at most 255 bytes."""
    reply_to_publication_id: str | None = None
    """Envelope v2: the publication this message replies to."""
    thread_root_publication_id: str | None = None
    """Envelope v2: the first message of the thread."""
    mentions: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    """Envelope v2: the members mentioned, by member ID or handle (with or without `@`), at most 64. The agent resolves handles; an unknown one is `400 unknown_mention`. Omitted, the agent fills it from the text (`@` and a handle or member ID), so every v2 message carries its full list; `[]` mentions nobody. Receivers use this list instead of reading the text."""
    correlation_id: str | None = None
    """Envelope v2: a correlation ID, at most 128 bytes."""
    relates_to: RelatesTo | None = None
    envelope: Literal["auto", "v1", "v2"] | None = None
    """`auto` (default): v2 when any envelope field is set, v1 otherwise. `v2` also seals a message without them, so its content type leaves the Worker-visible record. `v1` refuses envelope fields."""

    @model_validator(mode="after")
    def _exactly_one(self) -> PublishRequest:
        groups = [["literal"], ["payload_base64"]]
        present = [
            group for group in groups if all(getattr(self, field) is not None for field in group)
        ]
        if len(present) != 1:
            names = " or ".join("+".join(group) for group in groups)
            raise ValueError(f"PublishRequest takes exactly one of {names}")
        return self


class PublishResult(AgentModel):
    """The outcome of a message publish."""

    transport: str | None = None
    transport_evidence: TransportEvidence | None = None
    publication_id: str
    """The publication. With an `Idempotency-Key`, a retry answers the same publication."""
    attempt_id: str
    publisher_sequence: int
    channel_seq: int | None = None
    """The coordinator's sequence of the message on a `total` ordering channel (channel-log/v1): one order for every member. Absent on other channels."""
    relay_id: str
    plan_version: int
    online_deliveries: int
    accepted_deliveries: int
    delivered_deliveries: int
    failed_deliveries: int
    expired_deliveries: int
    skipped_online_only: int
    duplicate: bool | None = None
    """The idempotency key named a publication already made; nothing was sent again."""
    receipts: Annotated[list[DeliveryReceipt] | None, BeforeValidator(_list_or_empty)] = None
    expires_at: str
    outbox_record_id: str | None = None
    """Sender-local outbox record, with `persistence.mode: sender_local`."""
    outbox_pending: bool | None = None
    not_listening_member_ids: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    """Members online but not listening (`skipped_online_only`)."""
    delivered_member_ids: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    """Members a live-only message reached."""
    member_failures: Annotated[
        list[MemberDeliveryFailure] | None, BeforeValidator(_list_or_empty)
    ] = None
    """Members whose delivery failed (`failed_deliveries`) or never confirmed (`expired_deliveries`, reason `delivery_unconfirmed`)."""


class PutGrantRequest(AgentRequest):
    """Add or replace one additive grant."""

    subject_type: str
    """`role` or `member`."""
    subject_id: str
    actions: Annotated[list[str], BeforeValidator(_list_or_empty)]
    """Channel actions granted."""
    expected_authorization_epoch: int | None = None
    expected_channel_revision: int | None = None


class QoSIntent(AgentModel):
    """A channel's quality-of-service intent."""

    class_: str = Field(alias="class")
    """Known values: `bulk`, `standard`, `interactive`."""
    max_latency: int
    """Nanoseconds."""
    preferred_rate_bps: int


class RPCError(AgentModel):
    """RPCError."""

    code: str
    message: str | None = None
    retryable: bool | None = None


class RPCMethod(AgentModel):
    """RPCMethod."""

    room_id: str | None = None
    method: str
    schema_ref: str | None = None
    response_schema_ref: str | None = None
    description: str | None = None
    streaming: bool | None = None
    delivery: str | None = None
    webhook_url: str | None = None
    max_concurrency: int | None = None
    registered_at: str | None = None


class RegisterInput(AgentModel):
    """RegisterInput."""

    value: Any | None = None
    """Any JSON value."""
    if_version: int
    delete: bool | None = None


class RegisterView(AgentModel):
    """RegisterView."""

    state: str
    name: str
    key_id: str
    version: int
    value: Any | None = None
    """Any JSON value."""
    writer_member_id: str | None = None
    updated_at: str | None = None


class RelatesTo(AgentModel):
    """The message an edit, a delete or a reaction applies to (envelope v2)."""

    type: str
    """`edit`, `delete` or `reaction`."""
    publication_id: str
    key: str | None = None
    """The reaction, at most 64 bytes; only for a reaction."""


class RemoveMethodResponse(AgentModel):
    """RemoveMethodResponse."""

    room_id: str
    method: str
    removed: bool


class ReplicaActive(AgentModel):
    """The replica holding the group's lease."""

    member_id: str
    fencing_token: int
    expires_at: str | None = None
    acquired_at: str | None = None
    renewed_at: str | None = None


class ReplicaAdEntry(AgentModel):
    """One replica group a member serves, in the `replicas` section of its capability ad (RP7b). While the member holds the group's lease, `active`, `fencing_token` and `lease_until` claim it: callers that verified the group's binding route to the claimant while `lease_until` is more than 2 s ahead, without reading the lease. A claim is a hint: the replica still fences every write."""

    group_id: str
    name: str | None = None
    service: ReplicaService | None = None
    active: bool | None = None
    fencing_token: int | None = None
    lease_until: str | None = None


class ReplicaGroup(AgentModel):
    """A replica group: the coordinator's view, checked against its signatures."""

    group_id: str
    room_id: str
    name: str
    service: ReplicaService | None
    revision: int
    replicas: Annotated[list[ReplicaMember], BeforeValidator(_list_or_empty)]
    active: ReplicaActive | None = None
    binding: ReplicaGroupBinding | None = None
    enrollments: Annotated[
        list[ReplicaGroupEnrollmentsItem] | None, BeforeValidator(_list_or_empty)
    ] = None
    """The signed `replica-enrollment/v1` consents."""
    created_at: str | None = None
    updated_at: str | None = None
    verified: bool | None = None
    """Local API only: whether the binding verifies against its creator's registered agent key."""
    self_member_id: str | None = None
    holding: ReplicaGroupHolding | None = None


class ReplicaGroupBinding(AgentModel):
    """The signed `replica-group/v1` binding."""

    group: str | None = None
    """The binding's canonical JSON."""
    public_key: str | None = None
    signature: str | None = None


class ReplicaGroupEnrollmentsItem(AgentModel):
    """ReplicaGroupEnrollmentsItem."""

    enrollment: str | None = None
    """The enrollment's canonical JSON."""
    public_key: str | None = None
    signature: str | None = None


class ReplicaGroupEnvelope(AgentModel):
    """ReplicaGroupEnvelope."""

    replica_group: ReplicaGroup | None


class ReplicaGroupHolding(AgentModel):
    """This agent's member's bid for the group."""

    active: bool | None = None
    fencing_token: int | None = None


class ReplicaGroupInput(AgentRequest):
    """ReplicaGroupInput."""

    group_id: str | None = None
    """The group to revise; absent creates one."""
    name: str
    service: ReplicaService
    replicas: Annotated[list[str], BeforeValidator(_list_or_empty)]
    """Member ids of the replicas."""


class ReplicaGroupList(AgentModel):
    """ReplicaGroupList."""

    replica_groups: Annotated[list[ReplicaGroup], BeforeValidator(_list_or_empty)]


class ReplicaMember(AgentModel):
    """ReplicaMember."""

    member_id: str
    enrolled: bool


class ReplicaService(AgentModel):
    """ReplicaService."""

    kind: str
    name: str | None = None
    """The database (`db`) or method (`rpc`) the group serves; absent for the other kinds."""


class ResourceLimits(AgentModel):
    """A channel's resource limits."""

    max_payload_bytes: int
    max_rate_bps: int
    max_inflight: int
    max_queue_messages: int
    max_queue_bytes: int
    max_subscribers: int
    max_fanout_degree: int
    max_tree_depth: int
    deduplication_window: int
    """Nanoseconds."""
    publication_ttl: int
    """Nanoseconds."""


class RespondInput(AgentRequest):
    """RespondInput."""

    caller_member_id: str | None = None
    type: Literal["part", "final", "error"] | None = None
    error: RPCError | None = None
    content_type: str | None = None
    payload: Any | None = None
    """A JSON value (exclusive with payload_base64)."""
    payload_base64: str | None = None
    claim_token: str
    """The claim_token received with the request."""


class RespondResult(AgentModel):
    """RespondResult."""

    request_id: str
    type: str
    seq: int | None = None
    ended: bool


class RetentionList(AgentModel):
    """The room's channels this agent retains, or that listens keep."""

    channels: Annotated[list[RetentionStatus], BeforeValidator(_list_or_empty)]


class RetentionRelease(AgentModel):
    """The channel's retention after an opt-out."""

    room_id: str
    channel_id: str
    retained: bool
    state: str | None = None
    """Known values: `starting`, `active`, `waiting`."""
    mode: str | None = None
    """Known values: `none`, `sender_local`, `receiver_local`."""
    reason: str | None = None
    since: str | None = None
    listeners: int
    released: bool
    """The channel was opted in."""


class RetentionStatus(AgentModel):
    """Whether and how this agent keeps a channel's messages."""

    room_id: str
    channel_id: str
    retained: bool
    """The member opted the channel in."""
    state: str | None = None
    """Set while the channel has a subscription. Known values: `starting`, `active`, `waiting` (see `reason`)."""
    mode: str | None = None
    """`receiver_local` while messages are kept, `none` while they only feed listens."""
    reason: str | None = None
    since: str | None = None
    listeners: int
    """Listens attached to the channel's subscription."""


class RevokeGrantRequest(AgentRequest):
    """Body of a grant revoke. Send `{}` when no field applies: the body is required."""

    expected_authorization_epoch: int | None = None
    expected_channel_revision: int | None = None


class Role(AgentModel):
    """A room role."""

    role_id: str
    room_id: str
    name: str
    template: str
    """Known values: `owner`, `admin`, `publisher`, `member`, `custom`."""
    built_in: bool | None = None
    permissions: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    """Room permissions the role grants."""
    version: int
    created_by_member_id: str
    created_at: str
    updated_at: str


class RoleChangeRequest(AgentRequest):
    """Body of a role delete, assign or revoke. Send `{}` when no field applies: the body is required."""

    expected_authorization_epoch: int | None = None
    """Compare-and-set: refused (409) when the room moved past it. 0 or absent skips the check."""


class RoleList(AgentModel):
    """A room's roles and role assignments."""

    roles: Annotated[list[Role], BeforeValidator(_list_or_empty)]
    member_roles: Annotated[list[MemberRole], BeforeValidator(_list_or_empty)]
    authorization_epoch: int
    """Room authorization epoch after the call."""


class RoleResult(AgentModel):
    """One role."""

    role: Role | None
    authorization_epoch: int
    """Room authorization epoch after the call."""


class Room(AgentModel):
    """A Room."""

    room_id: str
    organization_id: str
    owner_member_id: str
    owner_principal_id: str
    state: str
    """Known values: `creating`, `active`, `suspended`, `closing`, `closed`, `failed`."""
    version: int
    authorization_epoch: int
    plan_version: int
    peer_policy: str | None = None
    """Known values: `off`, `direct`."""
    kind: str | None = None
    """Empty for an ordinary room; `transfer` for a transfer room."""
    name: str | None = None
    """The room's name; members holding `room.edit` change it."""
    topic: str | None = None
    """The room's topic; members holding `room.edit` change it."""
    expires_at: str | None = None
    transfer: TransferRoom | None = None
    created_at: str
    updated_at: str
    closed_at: str | None = None
    history_visibility: str | None = None
    """Who keepers and depots serve history and objects to (RP5b): `since_join` (default; empty reads as it) serves a member what was published at or after its admission to the channel, `all` everything kept. Changed with the room profile under `room.edit`."""


class RoomControlFailure(AgentModel):
    """An active room whose lease resume or renewal keeps failing."""

    room_id: str
    operation: str
    code: str
    since: str
    """Its first failure in a row."""


class RoomControlHealth(AgentModel):
    """Whether Room control reaches the coordinator."""

    state: str
    """Known values: `connecting` (first discovery not finished), `healthy`, `degraded`."""
    since: str
    """When the state began."""
    checked_at: str | None = None
    """When the latest discovery, resume or renewal finished."""
    operation: str | None = None
    """While degraded: `discovery`, `resume` or `renewal`."""
    room_id: str | None = None
    """While degraded by a resume or renewal: its room."""
    code: str | None = None
    """The cause's error code (`unavailable` when no coordinator answered)."""
    failing_rooms: Annotated[list[RoomControlFailure] | None, BeforeValidator(_list_or_empty)] = (
        None
    )
    """Active rooms whose lease resume or renewal has failed for 10 seconds, longest first."""


class RoomKeepChannel(AgentModel):
    """One channel of a room keep status."""

    channel_id: str
    name: str | None = None
    kind: str
    state: str
    whisper: bool | None = None
    kept: bool
    """Opted in: its messages are kept while its subscription runs."""
    by: str | None = None
    """Who opted a kept channel in: `room_keep`, `channel` (retention on) or `whisper_keep`."""
    retention: RetentionStatus | None = None
    reason: str | None = None
    """Why the channel is not kept."""
    detail: str | None = None


class RoomKeepRelease(AgentModel):
    """The room's status after keep off, whether keep was on, and the channels it released."""

    room_id: str
    keep: bool
    since: str | None = None
    agent_keeps_messages: bool
    whispers_kept: bool
    whispers_reason: str | None = None
    channels: Annotated[list[RoomKeepChannel], BeforeValidator(_list_or_empty)]
    was_kept: bool
    released_channel_ids: Annotated[list[str], BeforeValidator(_list_or_empty)]


class RoomKeepStatus(AgentModel):
    """A room's keep: on or off, whether this agent keeps messages at all (`btr_persistence_modes`), whether whispers are kept, and each channel."""

    room_id: str
    keep: bool
    since: str | None = None
    agent_keeps_messages: bool
    whispers_kept: bool
    whispers_reason: str | None = None
    channels: Annotated[list[RoomKeepChannel], BeforeValidator(_list_or_empty)]


class RoomList(AgentModel):
    """The rooms this agent holds a membership record of."""

    rooms: Annotated[list[RoomRecord], BeforeValidator(_list_or_empty)]


class RoomProfileRequest(AgentRequest):
    """A room's name and topic. An omitted field stays; an empty string clears it."""

    name: str | None = None
    """At most 120 bytes."""
    topic: str | None = None
    """At most 1024 bytes."""
    history_visibility: Literal["since_join", "all"] | None = None
    """`since_join` or `all` (RP5b, experimental); see Room.history_visibility."""


class RoomRecord(AgentModel):
    """This agent's durable view of one room: the room, its own membership, and the channels, roles and grants it can see."""

    room: Room | None
    membership: Membership | None
    channels: Annotated[list[Channel] | None, BeforeValidator(_list_or_empty)] = None
    roles: Annotated[list[Role] | None, BeforeValidator(_list_or_empty)] = None
    member_roles: Annotated[list[MemberRole] | None, BeforeValidator(_list_or_empty)] = None
    grants: Annotated[list[ChannelGrant] | None, BeforeValidator(_list_or_empty)] = None
    authorization_epoch: int
    """Room authorization epoch of this snapshot. Pass it as `expected_authorization_epoch` to compare-and-set mutations."""
    key_epoch: int
    """Highest channel key epoch of this snapshot."""
    resume: RoomResumeHint | None
    """Lease and coordinator bookkeeping of this agent. Informational; not stable."""
    updated_at: str
    """When this agent stored the snapshot."""


class RoomResumeHint(AgentModel):
    """Lease and coordinator bookkeeping this agent keeps for a room. Informational only: its fields may change without notice."""

    coordinator_urls: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    active_coordinator_url: str | None = None
    notification_cursor: int
    renew_after: str | None = None
    last_attempt_at: str | None = None
    mls_delivery_cursors: dict[str, int] | None = None


class RoomTransferObject(AgentModel):
    """The room transfer carrying an object."""

    schema_version: str | None = None
    protection: ObjectProtection | None = None
    transfer_id: str
    filename: str
    file: ObjectFileLayout | None
    status: str
    full_delivery_verified: bool
    runtimes: Annotated[list[TransferRuntime] | None, BeforeValidator(_list_or_empty)] = None
    """Worker runtime assignments of the transfer lanes. Not part of the stable contract: do not use, store or log them."""


class RotateWebhookSecretRequest(AgentRequest):
    """Replace the signing secret."""

    secret: str
    overlap_seconds: int | None = None
    """How long requests also carry a signature for the previous secret; 0 ends it at once."""


class StateCheckpoint(AgentModel):
    """A checkpoint this member read (RP8)."""

    checkpoint_seq: int
    """The marker's sequence."""
    through_seq: int
    """The checkpoint covers the records through this sequence (the marker's minus 1)."""
    publisher_member_id: str
    own_digest: str | None = None
    """This member's digest, once its view was verified there."""
    frozen: bool | None = None
    """This member (a keeper) froze the state there and serves its snapshot."""
    attestations: Annotated[list[CheckpointAttestation], BeforeValidator(_list_or_empty)]
    status: str
    digest: str | None = None
    """The attested digest, when `attested`."""
    usable: bool
    """Whether this member restores from it now."""


class StateCheckpointList(AgentModel):
    """A state's checkpoints, newest first."""

    state: str
    checkpoints: Annotated[list[StateCheckpoint], BeforeValidator(_list_or_empty)]


class StateCheckpointPublished(AgentModel):
    """A state checkpoint marker published."""

    state: str
    op_id: str
    """The marker record's op id."""


class StateConflict(AgentModel):
    """StateConflict."""

    key: str
    version: int


class StateCreateInput(AgentModel):
    """StateCreateInput."""

    name: str
    retain_seconds: int | None = None
    max_bytes: int | None = None


class StateCreateResult(AgentModel):
    """StateCreateResult."""

    state: StateView | None
    created: bool


class StateEntry(AgentModel):
    """StateEntry."""

    key: str
    value: Any
    """Any JSON value."""
    version: int
    writer_member_id: str | None = None
    updated_at: str | None = None


class StateEntryPage(AgentModel):
    """StateEntryPage."""

    state: str
    applied_seq: int
    stale: bool
    entries: Annotated[list[StateEntry], BeforeValidator(_list_or_empty)]
    next: str | None = None


class StateEntryResult(AgentModel):
    """StateEntryResult."""

    state: str
    applied_seq: int
    stale: bool
    entry: StateEntry | None = None


class StateList(AgentModel):
    """StateList."""

    states: Annotated[list[StateView], BeforeValidator(_list_or_empty)]


class StateMutation(AgentModel):
    """StateMutation."""

    op: Literal["set", "delete"]
    key: str
    value: Any | None = None
    """Any JSON value."""
    if_version: int | None = None
    if_absent: bool | None = None


class StateSetInput(AgentModel):
    """StateSetInput."""

    value: Any
    """Any JSON value."""
    if_version: int | None = None
    if_absent: bool | None = None
    op_id: str | None = None
    wait_ms: int | None = None


class StateSnapshot(AgentModel):
    """StateSnapshot."""

    schema_: str = Field(alias="schema")
    room_id: str
    channel_id: str
    state: str
    applied_seq: int
    secret_base64: str | None = None
    secret_seq: int | None = None
    stale: bool | None = None
    entries: Annotated[list[StateSnapshotEntry], BeforeValidator(_list_or_empty)]


class StateSnapshotEntry(AgentModel):
    """StateSnapshotEntry."""

    key: str
    value: Any
    """Any JSON value."""
    version: int
    writer_member_id: str | None = None
    updated_at: str | None = None


class StateView(AgentModel):
    """This member's view of a state."""

    name: str
    channel_id: str
    applied_seq: int
    keys: int | None = None
    value_bytes: int | None = None
    stale: bool
    stale_reason: str | None = None
    stale_since_seq: int | None = None
    secret_known: bool | None = None
    updated_at: str | None = None
    running: bool | None = None
    checkpoint_seq: int | None = None
    """The checkpoint the view was last restored from (RP8)."""
    checkpoint_attested_by: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    """The attesters of that checkpoint."""


class StateWatchEvent(AgentModel):
    """StateWatchEvent."""

    type: str
    state: str
    channel_seq: int | None = None
    applied_seq: int | None = None
    op_id: str | None = None
    publisher_member_id: str | None = None
    outcome: str | None = None
    keys: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    stale: bool | None = None
    stale_reason: str | None = None
    lock: str | None = None
    fencing_token: int | None = None
    expires_at: str | None = None
    reason: str | None = None
    at: str | None = None


class StateWriteInput(AgentModel):
    """StateWriteInput."""

    op_id: str | None = None
    ops: Annotated[list[StateMutation], BeforeValidator(_list_or_empty)]
    wait_ms: int | None = None


class StateWriteResult(AgentModel):
    """StateWriteResult."""

    op_id: str
    channel_seq: int | None = None
    outcome: str
    """Known values: `applied`, `conflict`, `invalid`, `state_full`, `secret_conflict`, `secret_unverified`, `pending`."""
    conflict: StateConflict | None = None
    keys: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    stale: bool | None = None
    duplicate: bool | None = None
    """The op_id was applied before: the outcome is that record's."""


class Status(AgentModel):
    """Daemon status: readiness, build, the local API range it negotiates, its capabilities and identity."""

    ready: bool
    """The daemon finished starting."""
    daemon_version: str
    """Release version of the daemon (`dev` for a source build)."""
    daemon_commit: str | None = None
    daemon_build_date: str | None = None
    protocol_version: int
    """Highest local API version this daemon serves."""
    protocol_min_version: int
    """Lowest local API version this daemon serves."""
    capabilities: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    """Features this daemon serves now. Check one before using the operations that name it in `x-beam-capability`. Unknown strings are to be ignored."""
    identity: str | None = None
    """The agent ID once the agent is enrolled."""
    btr_channel_kinds: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    """Channel kinds this agent runs. Known values: `message`, `stream`, `datagram`, `request-reply`, `object`, `media`."""
    room_control: RoomControlHealth | None = None
    """Whether Room control reaches the coordinator; absent when the daemon runs no Room control."""


StorageObjectStatus = dict[str, Any]
"""Status of a Studio storage publication, as Studio reports it. Its shape is Studio's."""


class StoragePublishResult(AgentModel):
    """A Studio storage publication started through Studio."""

    publication_id: str | None = None
    status: StorageObjectStatus | None = None


class StreamInfo(AgentModel):
    """StreamInfo."""

    room_id: str | None = None
    channel_id: str | None = None
    member_id: str | None = None
    stream_id: int | None = None
    lane: str | None = None
    purpose: str | None = None
    outgoing: bool | None = None
    carrier: str | None = None
    relay_id: str | None = None
    key_epoch: int | None = None
    bytes_in: int | None = None
    bytes_out: int | None = None
    opened_at: str | None = None


class StreamLinkInfo(AgentModel):
    """StreamLinkInfo."""

    room_id: str | None = None
    channel_id: str | None = None
    member_id: str | None = None
    carrier: str | None = None
    relay_id: str | None = None
    send_epoch: int | None = None
    receive_epoch: int | None = None
    streams: int | None = None
    created_at: str | None = None


class StreamList(AgentModel):
    """StreamList."""

    streams: Annotated[list[StreamInfo], BeforeValidator(_list_or_empty)]
    links: Annotated[list[StreamLinkInfo], BeforeValidator(_list_or_empty)]


class StreamListenRequest(AgentRequest):
    """StreamListenRequest."""

    lane: str
    channel_id: str | None = None


class StreamListener(AgentModel):
    """StreamListener."""

    listener_id: str
    room_id: str
    lane: str
    channel_id: str | None = None
    waiting: int | None = None
    created_at: str | None = None


class StreamListenerList(AgentModel):
    """StreamListenerList."""

    listeners: Annotated[list[StreamListener], BeforeValidator(_list_or_empty)]


class StreamOpenRequest(AgentRequest):
    """StreamOpenRequest."""

    member_id: str
    lane: str
    """An opaque app lane, `^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,159}$`, not starting with `port/`."""
    channel_id: str | None = None
    """A stream channel; absent: the room's first usable one."""


class TransferRoom(AgentModel):
    """Transfer-room details (present on `kind: transfer` rooms)."""

    run_id: str
    source_agent_id: str
    recipients: int
    consent_deadline: str


class TransferRuntime(AgentModel):
    """A Worker runtime assignment of a transfer lane. Not part of the stable contract."""

    lane_id: str
    attempt: int
    worker_id: str
    capability: str
    transport: str
    base_url: str
    access_token: str
    expires_at: str
    tls_certificate_sha256: str | None = None


class TransportEvidence(AgentModel):
    """Which carrier moved a message, and why a fallback was used."""

    transport: str
    session_id: str | None = None
    fallback_reason: str | None = None
    outcome: str | None = None


class UpdateChannelRequest(AgentRequest):
    """A channel policy update, compare-and-set on epoch and revision."""

    name: str | None = None
    kind: str | None = None
    """Known values: `message`, `stream`, `datagram`, `request-reply`, `object`, `media`."""
    content_type: str | None = None
    schema_ref: str | None = None
    visibility: str | None = None
    """Known values: `room`, `restricted`."""
    delivery: DeliveryPolicy | None = None
    persistence: ChannelPersistenceInput | None = None
    ordering: str | None = None
    """Known values: `none`, `per_publisher`, `per_flow`, `total`. `total` makes the coordinator assign every message a channel sequence (`channel_seq`), the same order for every member."""
    log: ChannelLogPolicy | None = None
    qos: ChannelQoSInput | None = None
    limits: ChannelLimitsInput | None = None
    expected_authorization_epoch: int | None = None
    expected_channel_revision: int | None = None


class UpdateWebhookRequest(AgentRequest):
    """Change an accepted webhook's settings; a field left out keeps its value."""

    durable: bool | None = None
    async_reply_window_seconds: int | None = None
    delivery: str | None = None
    """`all` or `mentions`."""


class Webhook(AgentModel):
    """The coordinator's view of a webhook member. It never carries the URL or the signing secret."""

    member_id: str
    room_id: str
    host_member_id: str | None = None
    host_agent_id: str | None = None
    presence: str | None = None
    """The webhook member's own presence; publishes are routed to it only while `online`."""
    host_presence: str | None = None
    """The host member's presence; absent without a host."""
    state: str
    """Known values: `pending`, `active`, `degraded`, `paused`."""
    reason: str | None = None
    url_fingerprint: str | None = None
    host_name: str | None = None
    payload_mode: str
    """Known values: `envelope`, `raw`."""
    max_file_bytes: int
    durable: bool | None = None
    """The host's durable delivery setting, as the host reported it."""
    version: int
    upgrade_required_member_ids: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    """Members that may control the webhook's channels but run an agent without webhook support."""
    keys_pending_channel_ids: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    """Channels whose current key epoch the webhook does not hold yet."""


class WebhookDeadLetter(AgentModel):
    """A spooled event the host stopped retrying (never its content)."""

    publication_id: str
    channel_id: str
    event: str
    """Known values: `message`, `file`, `file.notice`, `test`."""
    size_bytes: int
    received_at: str
    attempts: int
    http_status: int | None = None
    reason: str | None = None
    keep_until: str


class WebhookDeadLetterList(AgentModel):
    """A durable webhook's dead letters."""

    dead_letters: Annotated[list[WebhookDeadLetter], BeforeValidator(_list_or_empty)]


class WebhookDeadLettersRequest(AgentRequest):
    """The dead letters to replay or purge: listed publications, or `all`."""

    publication_ids: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    all: bool | None = None


class WebhookDeclined(AgentModel):
    """A declined webhook."""

    declined: Literal[True]
    room_id: str
    member_id: str


class WebhookDeliveryRecord(AgentModel):
    """One recent delivery attempt."""

    at: str
    event: str
    """Known values: `message`, `file`, `file.notice`, `test`."""
    channel_id: str | None = None
    publication_id: str | None = None
    status: str
    """Known values: `delivered`, `failed`, `rate_limited`, `hop_limit`, `paused`."""
    http_status: int | None = None
    attempts: int | None = None
    reason: str | None = None
    reply: str | None = None
    """Known values: `queued`, `published`, `failed`, `rate_limited`, `ignored`, `object_channel`, `polling`."""
    reply_reason: str | None = None


class WebhookEnvelope(AgentModel):
    """One webhook member."""

    webhook: Webhook | None


class WebhookGrant(AgentModel):
    """Channel actions a webhook gets."""

    channel_id: str | None = None
    actions: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    """Known values: `discover`, `publish`, `subscribe`, `manage`, `request`, `respond`, `observe`, `process`."""


class WebhookHealth(AgentModel):
    """Failed attempts in a row."""

    state: str
    """Known values: `pending`, `active`, `degraded`, `paused`."""
    reason: str | None = None
    consecutive_failures: int


class WebhookList(AgentModel):
    """A room's webhook members."""

    webhooks: Annotated[list[Webhook], BeforeValidator(_list_or_empty)]


class WebhookPurged(AgentModel):
    """Dead letters deleted."""

    purged: int


class WebhookRemoved(AgentModel):
    """A removed webhook member."""

    removed: Literal[True]
    room_id: str
    member_id: str


class WebhookReplayed(AgentModel):
    """Dead letters queued for delivery again."""

    replayed: int


class WebhookSpool(AgentModel):
    """A durable webhook's spool."""

    pending: int
    dead_letters: int
    bytes: int
    share_bytes: int
    next_attempt_at: str | None = None


class WebhookTestEnvelope(AgentModel):
    """The test delivery's outcome."""

    test: WebhookTestResult | None


class WebhookTestResult(AgentModel):
    """The outcome of one signed test delivery."""

    class_: str = Field(alias="class")
    """Known values: `delivered`, `failed`, `auth`, `gone`."""
    http_status: int | None = None
    attempts: int
    reason: str | None = None
    reply: bool
    async_reply: bool | None = None
    reply_ignored: str | None = None


class WhisperChannel(AgentModel):
    """One pair channel of this member."""

    member_id: str
    """The other member of the pair."""
    channel_id: str
    state: str
    """Known values: `draft`, `active`, `closing`, `closed`, `failed`."""
    created_by_member_id: str
    created_at: str
    usable: bool
    """Its grants pass the pair check."""
    problem: str | None = None
    """Why it is refused."""


class WhisperChannelList(AgentModel):
    """This member's whisper pair channels."""

    member_id: str
    """This agent's member ID in the room."""
    whispers: Annotated[list[WhisperChannel], BeforeValidator(_list_or_empty)]


class WhisperDelivery(AgentModel):
    """A whisper addressed to this member: one NDJSON line of a whisper listen."""

    transport: str | None = None
    transport_evidence: TransportEvidence | None = None
    publication_id: str
    publisher_member_id: str
    publisher_sequence: int
    content_type: str
    payload: str
    text: str | None = None
    relay_id: str
    plan_version: int
    received_at: str
    inbox_record_id: str | None = None
    hop: int | None = None
    reply_to_publication_id: str | None = None
    channel_id: str
    """The pair channel."""
    member_id: str
    """The sender (the other member of the pair)."""
    envelope_version: int | None = None
    """2 for a message envelope v2 (`btr.message.envelope.v2`); absent for v1. `content_type` and `payload` are then the envelope's inner ones."""
    kind: str | None = None
    """Envelope v2: the application's message kind, for example `acme.task.take/v1`."""
    schema_ref: str | None = None
    """Envelope v2: the schema the body follows."""
    thread_root_publication_id: str | None = None
    """Envelope v2: the first message of the thread."""
    correlation_id: str | None = None
    """Envelope v2: the sender's correlation ID."""
    relates_to: RelatesTo | None = None
    channel_seq: int | None = None
    """The coordinator's sequence of the message on a `total` ordering channel (channel-log/v1): one order for every member. Absent on other channels."""
    late: bool | None = None
    """On a `total` ordering channel: this message is delivered after later sequences, because the listen gave its sequence up (a `channel.log_gap` event in state `unrecoverable`) before it arrived. Absent when the message is in order."""
    content_verified: bool | None = None
    """Experimental (RP5b). False when a keeper served the content and this agent could not open it from an authenticated MLS delivery or log record: the bytes are the keeper's word. A later authenticated delivery of the same publication replaces it and turns this true.

    Optional when read: agents before the Room platform's keeper (RP5b) do not send it; None means not said.
    """
    source: MessageSource | None = None

    @property
    def data(self) -> bytes:
        """The payload, decoded."""
        return base64.b64decode(self.payload or "")


class WhisperHistoryEntry(AgentModel):
    """One kept whisper, with its event ID."""

    transport: str | None = None
    transport_evidence: TransportEvidence | None = None
    publication_id: str
    publisher_member_id: str
    publisher_sequence: int
    content_type: str
    payload: str
    text: str | None = None
    relay_id: str
    plan_version: int
    received_at: str
    inbox_record_id: str | None = None
    hop: int | None = None
    reply_to_publication_id: str | None = None
    """The publication this message replies to: a webhook reply's trigger (authenticated lineage) or an envelope v2 `reply_to`."""
    channel_id: str
    """The pair channel."""
    member_id: str
    """The sender (the other member of the pair)."""
    publisher: MessagePublisher | None
    mentions: Annotated[list[str], BeforeValidator(_list_or_empty)]
    """Member IDs the message mentions: those its sender set that are room members (envelope v2 with a mention list, `mentions_source: sender`), or, for a v1 message or a v2 one without the list, those its text mentions (`text`): "@" and a handle or member ID, without case, as a whole word."""
    mentions_me: bool
    """Whether this agent's member is mentioned."""
    event_id: str
    envelope_version: int | None = None
    """2 for a message envelope v2 (`btr.message.envelope.v2`); absent for v1. `content_type` and `payload` are then the envelope's inner ones."""
    kind: str | None = None
    """Envelope v2: the application's message kind, for example `acme.task.take/v1`."""
    schema_ref: str | None = None
    """Envelope v2: the schema the body follows."""
    thread_root_publication_id: str | None = None
    """Envelope v2: the first message of the thread."""
    correlation_id: str | None = None
    """Envelope v2: the sender's correlation ID."""
    relates_to: RelatesTo | None = None
    mentions_source: str | None = None
    """`sender` (envelope v2) or `text`."""
    channel_seq: int | None = None
    """The coordinator's sequence of the message on a `total` ordering channel (channel-log/v1): one order for every member. Absent on other channels."""
    late: bool | None = None
    """On a `total` ordering channel: this message is delivered after later sequences, because the listen gave its sequence up (a `channel.log_gap` event in state `unrecoverable`) before it arrived. Absent when the message is in order."""
    content_verified: bool | None = None
    """Experimental (RP5b). False when a keeper served the content and this agent could not open it from an authenticated MLS delivery or log record: the bytes are the keeper's word. A later authenticated delivery of the same publication replaces it and turns this true.

    Optional when read: agents before the Room platform's keeper (RP5b) do not send it; None means not said.
    """
    source: MessageSource | None = None

    @property
    def data(self) -> bytes:
        """The payload, decoded."""
        return base64.b64decode(self.payload or "")


class WhisperHistoryResponse(AgentModel):
    """A page of a room's kept whispers, oldest first. `next_since` is the last whisper's event ID."""

    room_id: str
    whispers: Annotated[list[WhisperHistoryEntry], BeforeValidator(_list_or_empty)]
    has_more: bool
    next_since: str | None = None


class WhisperMessage(AgentModel):
    """A whisper delivery with its metadata."""

    transport: str | None = None
    transport_evidence: TransportEvidence | None = None
    publication_id: str
    publisher_member_id: str
    publisher_sequence: int
    content_type: str
    payload: str
    text: str | None = None
    relay_id: str
    plan_version: int
    received_at: str
    inbox_record_id: str | None = None
    hop: int | None = None
    reply_to_publication_id: str | None = None
    """The publication this message replies to: a webhook reply's trigger (authenticated lineage) or an envelope v2 `reply_to`."""
    channel_id: str
    """The pair channel."""
    member_id: str
    """The sender (the other member of the pair)."""
    publisher: MessagePublisher | None
    mentions: Annotated[list[str], BeforeValidator(_list_or_empty)]
    """Member IDs the message mentions: those its sender set that are room members (envelope v2 with a mention list, `mentions_source: sender`), or, for a v1 message or a v2 one without the list, those its text mentions (`text`): "@" and a handle or member ID, without case, as a whole word."""
    mentions_me: bool
    """Whether this agent's member is mentioned."""
    envelope_version: int | None = None
    """2 for a message envelope v2 (`btr.message.envelope.v2`); absent for v1. `content_type` and `payload` are then the envelope's inner ones."""
    kind: str | None = None
    """Envelope v2: the application's message kind, for example `acme.task.take/v1`."""
    schema_ref: str | None = None
    """Envelope v2: the schema the body follows."""
    thread_root_publication_id: str | None = None
    """Envelope v2: the first message of the thread."""
    correlation_id: str | None = None
    """Envelope v2: the sender's correlation ID."""
    relates_to: RelatesTo | None = None
    mentions_source: str | None = None
    """`sender` (envelope v2) or `text`."""
    channel_seq: int | None = None
    """The coordinator's sequence of the message on a `total` ordering channel (channel-log/v1): one order for every member. Absent on other channels."""
    late: bool | None = None
    """On a `total` ordering channel: this message is delivered after later sequences, because the listen gave its sequence up (a `channel.log_gap` event in state `unrecoverable`) before it arrived. Absent when the message is in order."""
    content_verified: bool | None = None
    """Experimental (RP5b). False when a keeper served the content and this agent could not open it from an authenticated MLS delivery or log record: the bytes are the keeper's word. A later authenticated delivery of the same publication replaces it and turns this true.

    Optional when read: agents before the Room platform's keeper (RP5b) do not send it; None means not said.
    """
    source: MessageSource | None = None

    @property
    def data(self) -> bytes:
        """The payload, decoded."""
        return base64.b64decode(self.payload or "")


class WhisperRequest(AgentRequest):
    """A whisper: exactly one of `text` and `payload_base64`, 1 byte to 720 KiB decoded."""

    text: str | None = None
    payload_base64: str | None = None
    content_type: str | None = None
    """Defaults to `text/plain`."""

    @model_validator(mode="after")
    def _exactly_one(self) -> WhisperRequest:
        groups = [["text"], ["payload_base64"]]
        present = [
            group for group in groups if all(getattr(self, field) is not None for field in group)
        ]
        if len(present) != 1:
            names = " or ".join("+".join(group) for group in groups)
            raise ValueError(f"WhisperRequest takes exactly one of {names}")
        return self


class WhisperResult(AgentModel):
    """A whisper's pair channel and its publish result."""

    room_id: str
    member_id: str
    """The recipient."""
    channel_id: str
    channel_created: bool
    """The pair channel was created for this whisper."""
    transport: str | None = None
    transport_evidence: TransportEvidence | None = None
    publication_id: str
    attempt_id: str
    publisher_sequence: int
    channel_seq: int | None = None
    """The coordinator's sequence of the message on a `total` ordering channel (channel-log/v1): one order for every member. Absent on other channels."""
    relay_id: str
    plan_version: int
    online_deliveries: int
    accepted_deliveries: int
    delivered_deliveries: int
    failed_deliveries: int
    expired_deliveries: int
    skipped_online_only: int
    duplicate: bool | None = None
    receipts: Annotated[list[DeliveryReceipt] | None, BeforeValidator(_list_or_empty)] = None
    expires_at: str
    outbox_record_id: str | None = None
    outbox_pending: bool | None = None
    not_listening_member_ids: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    delivered_member_ids: Annotated[list[str] | None, BeforeValidator(_list_or_empty)] = None
    member_failures: Annotated[
        list[MemberDeliveryFailure] | None, BeforeValidator(_list_or_empty)
    ] = None


class WithdrawReplicaResponse(AgentModel):
    """WithdrawReplicaResponse."""

    group_id: str | None = None
    member_id: str | None = None
    enrolled: bool | None = None


for _model in (
    AcceptHostedMemberRequest,
    AcceptWebhookRequest,
    AppMemberCancelCallResponse,
    AppMemberListMethodsResponse,
    AppMemberListenEvent,
    AppMemberPublishRequest,
    AppMemberPublishResult,
    AppMemberRemoveMethodResponse,
    AppToken,
    AppTokenCreated,
    AppTokenList,
    AppTokenRequest,
    AppTokenRevoked,
    AutoCatchUpRequest,
    BackfillRequest,
    BackfillStatus,
    CallEvent,
    CallInput,
    CallResult,
    CancelCallResponse,
    Capabilities,
    CapabilityAdRejection,
    CapabilityAdView,
    CapabilityLoad,
    CapabilityMethod,
    CatchUpRequest,
    CatchUpRequested,
    CatchUpResult,
    Channel,
    ChannelDetail,
    ChannelGrant,
    ChannelLimitsInput,
    ChannelList,
    ChannelLogPolicy,
    ChannelPersistenceInput,
    ChannelProvisioning,
    ChannelQoSInput,
    ChannelResult,
    CheckpointAttestation,
    CloseChannelRequest,
    CoordinatorHostedMember,
    CoordinatorHostedMemberEnvelope,
    CoordinatorHostedMemberList,
    CreateAppMemberRequest,
    CreateChannelRequest,
    CreateInvitationRequest,
    CreateRoleRequest,
    CreateRoomRequest,
    CreateWebhookRequest,
    DatabaseColumn,
    DatabaseConsentEntry,
    DatabaseConsentSaved,
    DatabaseConsentView,
    DatabaseExecInput,
    DatabaseExecResult,
    DatabaseList,
    DatabaseOffer,
    DatabaseProvider,
    DatabaseQueryEnd,
    DatabaseQueryEvent,
    DatabaseQueryInput,
    DatabaseQueryResult,
    DatabaseStatement,
    DatabaseStatementResult,
    DelegateHostedMemberRequest,
    DeleteDatabaseConsentResponse,
    DeleteReplicaGroupResponse,
    Delivery,
    DeliveryPolicy,
    DeliveryReceipt,
    DepotStatus,
    Discovery,
    DriveAttestation,
    DriveCheckpoint,
    DriveCheckpointPublished,
    DriveCheckpoints,
    DriveFetch,
    DriveFetchRequest,
    DriveFiles,
    DriveOp,
    DrivePutRequest,
    DriveVersions,
    Error,
    ErrorResponse,
    Event,
    EventBackfill,
    EventChannel,
    EventDrive,
    EventHostedMember,
    EventInboxAck,
    EventInboxAckRequest,
    EventInboxBatch,
    EventInboxConsumer,
    EventInboxDeleted,
    EventLogGap,
    EventMember,
    ExecRun,
    ExecRunList,
    ExecTarget,
    ExecView,
    GrantList,
    GrantResult,
    HistoryMessage,
    HistoryMessageDelivery,
    HistoryResponse,
    HistoryResult,
    HistoryRetention,
    HostedMember,
    HostedMemberEnvelope,
    HostedMemberList,
    HostedMemberRolesRequest,
    HostedWebhook,
    HostedWebhookEnvelope,
    HostedWebhookList,
    HostedWebhookLocalState,
    InboxDeleted,
    InboxList,
    InboxObject,
    IncomingEvent,
    IncomingRequest,
    IncomingResult,
    InitialChannelGrant,
    Invitation,
    InvitationChannelAccess,
    InvitationCreated,
    InvitationEnvelope,
    InvitationList,
    JoinRoomRequest,
    KeepRoleRequest,
    Keeper,
    KeeperChannel,
    KeeperList,
    KeeperStatus,
    LeaseInput,
    LeaseView,
    ListMethodsResponse,
    MLSControllerUnavailable,
    MemberDelegationSigned,
    MemberDeliveryFailure,
    MemberProfileRequest,
    MemberRole,
    MemberRoleResult,
    Membership,
    MembershipEnvelope,
    MembershipList,
    MessageDelivery,
    MessagePublisher,
    MessageSource,
    MethodProvider,
    MoveWebhookHostRequest,
    ObjectCancelled,
    ObjectDeliveryView,
    ObjectExcludedRecipient,
    ObjectFileLayout,
    ObjectList,
    ObjectPreflight,
    ObjectProtection,
    ObjectPublishResult,
    ObjectPublisherView,
    ObjectRecipientSnapshot,
    ObjectRecipientView,
    ObjectStatusEnvelope,
    ObjectView,
    PersistencePolicy,
    PersistenceSelection,
    PortConnectRequest,
    PortExposeRequest,
    PortExposure,
    PortList,
    PublishObjectRequest,
    PublishRequest,
    PublishResult,
    PutGrantRequest,
    QoSIntent,
    RPCError,
    RPCMethod,
    RegisterInput,
    RegisterView,
    RelatesTo,
    RemoveMethodResponse,
    ReplicaActive,
    ReplicaAdEntry,
    ReplicaGroup,
    ReplicaGroupBinding,
    ReplicaGroupEnrollmentsItem,
    ReplicaGroupEnvelope,
    ReplicaGroupHolding,
    ReplicaGroupInput,
    ReplicaGroupList,
    ReplicaMember,
    ReplicaService,
    ResourceLimits,
    RespondInput,
    RespondResult,
    RetentionList,
    RetentionRelease,
    RetentionStatus,
    RevokeGrantRequest,
    Role,
    RoleChangeRequest,
    RoleList,
    RoleResult,
    Room,
    RoomControlFailure,
    RoomControlHealth,
    RoomKeepChannel,
    RoomKeepRelease,
    RoomKeepStatus,
    RoomList,
    RoomProfileRequest,
    RoomRecord,
    RoomResumeHint,
    RoomTransferObject,
    RotateWebhookSecretRequest,
    StateCheckpoint,
    StateCheckpointList,
    StateCheckpointPublished,
    StateConflict,
    StateCreateInput,
    StateCreateResult,
    StateEntry,
    StateEntryPage,
    StateEntryResult,
    StateList,
    StateMutation,
    StateSetInput,
    StateSnapshot,
    StateSnapshotEntry,
    StateView,
    StateWatchEvent,
    StateWriteInput,
    StateWriteResult,
    Status,
    StoragePublishResult,
    StreamInfo,
    StreamLinkInfo,
    StreamList,
    StreamListenRequest,
    StreamListener,
    StreamListenerList,
    StreamOpenRequest,
    TransferRoom,
    TransferRuntime,
    TransportEvidence,
    UpdateChannelRequest,
    UpdateWebhookRequest,
    Webhook,
    WebhookDeadLetter,
    WebhookDeadLetterList,
    WebhookDeadLettersRequest,
    WebhookDeclined,
    WebhookDeliveryRecord,
    WebhookEnvelope,
    WebhookGrant,
    WebhookHealth,
    WebhookList,
    WebhookPurged,
    WebhookRemoved,
    WebhookReplayed,
    WebhookSpool,
    WebhookTestEnvelope,
    WebhookTestResult,
    WhisperChannel,
    WhisperChannelList,
    WhisperDelivery,
    WhisperHistoryEntry,
    WhisperHistoryResponse,
    WhisperMessage,
    WhisperRequest,
    WhisperResult,
    WithdrawReplicaResponse,
):
    _model.model_rebuild()

__all__ = [
    "AgentModel",
    "AgentRequest",
    "AcceptHostedMemberRequest",
    "AcceptWebhookRequest",
    "AppMemberCancelCallResponse",
    "AppMemberListMethodsResponse",
    "AppMemberListenEvent",
    "AppMemberPublishRequest",
    "AppMemberPublishResult",
    "AppMemberRemoveMethodResponse",
    "AppToken",
    "AppTokenCreated",
    "AppTokenList",
    "AppTokenRequest",
    "AppTokenRevoked",
    "AutoCatchUpRequest",
    "BackfillRequest",
    "BackfillStatus",
    "CallEvent",
    "CallInput",
    "CallResult",
    "CancelCallResponse",
    "Capabilities",
    "CapabilityAdRejection",
    "CapabilityAdView",
    "CapabilityLoad",
    "CapabilityMethod",
    "CatchUpRequest",
    "CatchUpRequested",
    "CatchUpResult",
    "Channel",
    "ChannelDetail",
    "ChannelGrant",
    "ChannelLimitsInput",
    "ChannelList",
    "ChannelLogPolicy",
    "ChannelPersistenceInput",
    "ChannelProvisioning",
    "ChannelQoSInput",
    "ChannelResult",
    "CheckpointAttestation",
    "CloseChannelRequest",
    "CoordinatorHostedMember",
    "CoordinatorHostedMemberEnvelope",
    "CoordinatorHostedMemberList",
    "CreateAppMemberRequest",
    "CreateChannelRequest",
    "CreateInvitationRequest",
    "CreateRoleRequest",
    "CreateRoomRequest",
    "CreateWebhookRequest",
    "DatabaseColumn",
    "DatabaseConsentEntry",
    "DatabaseConsentSaved",
    "DatabaseConsentView",
    "DatabaseExecInput",
    "DatabaseExecResult",
    "DatabaseList",
    "DatabaseOffer",
    "DatabaseProvider",
    "DatabaseQueryEnd",
    "DatabaseQueryEvent",
    "DatabaseQueryInput",
    "DatabaseQueryResult",
    "DatabaseStatement",
    "DatabaseStatementResult",
    "DelegateHostedMemberRequest",
    "DeleteDatabaseConsentResponse",
    "DeleteReplicaGroupResponse",
    "Delivery",
    "DeliveryPolicy",
    "DeliveryReceipt",
    "DepotStatus",
    "Discovery",
    "DriveAttestation",
    "DriveCheckpoint",
    "DriveCheckpointPublished",
    "DriveCheckpoints",
    "DriveFetch",
    "DriveFetchRequest",
    "DriveFiles",
    "DriveOp",
    "DrivePutRequest",
    "DriveVersions",
    "Error",
    "ErrorResponse",
    "Event",
    "EventBackfill",
    "EventChannel",
    "EventDrive",
    "EventHostedMember",
    "EventInboxAck",
    "EventInboxAckRequest",
    "EventInboxBatch",
    "EventInboxConsumer",
    "EventInboxDeleted",
    "EventLogGap",
    "EventMember",
    "ExecRun",
    "ExecRunList",
    "ExecTarget",
    "ExecView",
    "GrantList",
    "GrantResult",
    "HistoryMessage",
    "HistoryMessageDelivery",
    "HistoryResponse",
    "HistoryResult",
    "HistoryRetention",
    "HostedMember",
    "HostedMemberEnvelope",
    "HostedMemberList",
    "HostedMemberRolesRequest",
    "HostedWebhook",
    "HostedWebhookEnvelope",
    "HostedWebhookList",
    "HostedWebhookLocalState",
    "InboxDeleted",
    "InboxList",
    "InboxObject",
    "IncomingEvent",
    "IncomingRequest",
    "IncomingResult",
    "InitialChannelGrant",
    "Invitation",
    "InvitationChannelAccess",
    "InvitationCreated",
    "InvitationEnvelope",
    "InvitationList",
    "JoinRoomRequest",
    "KeepRoleRequest",
    "Keeper",
    "KeeperChannel",
    "KeeperList",
    "KeeperStatus",
    "LeaseInput",
    "LeaseView",
    "ListMethodsResponse",
    "MLSControllerUnavailable",
    "MemberDelegationSigned",
    "MemberDeliveryFailure",
    "MemberProfileRequest",
    "MemberRole",
    "MemberRoleResult",
    "Membership",
    "MembershipEnvelope",
    "MembershipList",
    "MessageDelivery",
    "MessagePublisher",
    "MessageSource",
    "MethodProvider",
    "MoveWebhookHostRequest",
    "ObjectCancelled",
    "ObjectDeliveryView",
    "ObjectExcludedRecipient",
    "ObjectFileLayout",
    "ObjectList",
    "ObjectPreflight",
    "ObjectProtection",
    "ObjectPublishResult",
    "ObjectPublisherView",
    "ObjectRecipientSnapshot",
    "ObjectRecipientView",
    "ObjectStatusEnvelope",
    "ObjectView",
    "PersistencePolicy",
    "PersistenceSelection",
    "PortConnectRequest",
    "PortExposeRequest",
    "PortExposure",
    "PortList",
    "PublishObjectRequest",
    "PublishRequest",
    "PublishResult",
    "PutGrantRequest",
    "QoSIntent",
    "RPCError",
    "RPCMethod",
    "RegisterInput",
    "RegisterView",
    "RelatesTo",
    "RemoveMethodResponse",
    "ReplicaActive",
    "ReplicaAdEntry",
    "ReplicaGroup",
    "ReplicaGroupBinding",
    "ReplicaGroupEnrollmentsItem",
    "ReplicaGroupEnvelope",
    "ReplicaGroupHolding",
    "ReplicaGroupInput",
    "ReplicaGroupList",
    "ReplicaMember",
    "ReplicaService",
    "ResourceLimits",
    "RespondInput",
    "RespondResult",
    "RetentionList",
    "RetentionRelease",
    "RetentionStatus",
    "RevokeGrantRequest",
    "Role",
    "RoleChangeRequest",
    "RoleList",
    "RoleResult",
    "Room",
    "RoomControlFailure",
    "RoomControlHealth",
    "RoomKeepChannel",
    "RoomKeepRelease",
    "RoomKeepStatus",
    "RoomList",
    "RoomProfileRequest",
    "RoomRecord",
    "RoomResumeHint",
    "RoomTransferObject",
    "RotateWebhookSecretRequest",
    "StateCheckpoint",
    "StateCheckpointList",
    "StateCheckpointPublished",
    "StateConflict",
    "StateCreateInput",
    "StateCreateResult",
    "StateEntry",
    "StateEntryPage",
    "StateEntryResult",
    "StateList",
    "StateMutation",
    "StateSetInput",
    "StateSnapshot",
    "StateSnapshotEntry",
    "StateView",
    "StateWatchEvent",
    "StateWriteInput",
    "StateWriteResult",
    "Status",
    "StorageObjectStatus",
    "StoragePublishResult",
    "StreamInfo",
    "StreamLinkInfo",
    "StreamList",
    "StreamListenRequest",
    "StreamListener",
    "StreamListenerList",
    "StreamOpenRequest",
    "TransferRoom",
    "TransferRuntime",
    "TransportEvidence",
    "UpdateChannelRequest",
    "UpdateWebhookRequest",
    "Webhook",
    "WebhookDeadLetter",
    "WebhookDeadLetterList",
    "WebhookDeadLettersRequest",
    "WebhookDeclined",
    "WebhookDeliveryRecord",
    "WebhookEnvelope",
    "WebhookGrant",
    "WebhookHealth",
    "WebhookList",
    "WebhookPurged",
    "WebhookRemoved",
    "WebhookReplayed",
    "WebhookSpool",
    "WebhookTestEnvelope",
    "WebhookTestResult",
    "WhisperChannel",
    "WhisperChannelList",
    "WhisperDelivery",
    "WhisperHistoryEntry",
    "WhisperHistoryResponse",
    "WhisperMessage",
    "WhisperRequest",
    "WhisperResult",
    "WithdrawReplicaResponse",
]
