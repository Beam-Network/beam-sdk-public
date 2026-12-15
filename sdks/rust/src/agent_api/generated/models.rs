// Generated from specs/agent-api/openapi.json by tools/agent-api-codegen. Do not edit:
// run `cargo run -p beam-agent-api-codegen` in sdks/rust after the contract changes.

//! The schemas of the Beam Agent API 1.0.0 (local API 14).
//!
//! Every request body, answer and stream line, with the contract's JSON field names (a field
//! named after a Rust keyword takes a trailing underscore). Answers keep the fields added after
//! this contract in `extra`; requests whose schema refuses unknown fields refuse them too, as
//! the agent does. An array the agent sends as null reads as an empty one. A `oneOf` is an enum
//! that reads the schema whose fields the value carries.

#![allow(clippy::doc_lazy_continuation, clippy::large_enum_variant, clippy::upper_case_acronyms)]

use std::collections::BTreeMap;

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};

use crate::agent_api::wire;

/// AcceptHostedMemberRequest.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AcceptHostedMemberRequest {
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub roles: Option<Vec<String>>,
    /// Each role's own settings, by role name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role_config: Option<BTreeMap<String, Value>>,
    /// Makes the member a replica of this group: the host enrolls it and runs its bundle only while it holds the group's lease.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replica_group: Option<String>,
}

impl AcceptHostedMemberRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["roles", "role_config", "replica_group"];
}

/// Accept a pending webhook. Give `url` and `secret` for an HTTPS target, or `exec` for a local command (a local bot). The target stays on this agent.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AcceptWebhookRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_private: Option<bool>,
    /// Known values: `envelope`, `raw`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_file_bytes: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub durable: Option<bool>,
    /// How long the host polls for an asynchronous reply (60 to 86400).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub async_reply_window_seconds: Option<i64>,
    /// `all` (default) or `mentions`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exec: Option<ExecTarget>,
}

impl AcceptWebhookRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["url", "secret", "allow_private", "payload_mode", "max_file_bytes", "durable", "async_reply_window_seconds", "delivery", "exec"];
}

/// AppMemberCancelCallResponse.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct AppMemberCancelCallResponse {
    pub room_id: String,
    pub request_id: String,
    pub cancel_sent: bool,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl AppMemberCancelCallResponse {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "request_id", "cancel_sent"];
}

/// AppMemberListMethodsResponse.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct AppMemberListMethodsResponse {
    pub room_id: String,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub methods: Vec<RPCMethod>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl AppMemberListMethodsResponse {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "methods"];
}

/// AppMemberListenEvent.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct AppMemberListenEvent {
    #[serde(rename = "type")]
    pub type_: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publication_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher_member_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload_base64: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_seq: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to_publication_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub mentions: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub received_at: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl AppMemberListenEvent {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["type", "publication_id", "publisher_member_id", "content_type", "text", "payload_base64", "channel_seq", "reply_to_publication_id", "mentions", "received_at"];
}

/// AppMemberPublishRequest.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppMemberPublishRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub literal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload_base64: Option<String>,
}

impl AppMemberPublishRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["content_type", "literal", "payload_base64"];
}

/// AppMemberPublishResult.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct AppMemberPublishResult {
    pub publication_id: String,
    pub member_id: String,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl AppMemberPublishResult {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["publication_id", "member_id"];
}

/// AppMemberRemoveMethodResponse.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct AppMemberRemoveMethodResponse {
    pub room_id: String,
    pub method: String,
    pub removed: bool,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl AppMemberRemoveMethodResponse {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "method", "removed"];
}

/// An app token's record. The token itself is shown once, at creation.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct AppToken {
    pub token_id: String,
    pub name: String,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub scopes: Vec<String>,
    /// The rooms the token is restricted to; absent means every room.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub rooms: Option<Vec<String>>,
    pub created_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_used_at: Option<String>,
    /// The member the token is bound to (RP6).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_id: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl AppToken {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["token_id", "name", "scopes", "rooms", "created_at", "expires_at", "last_used_at", "member_id"];
}

/// AppTokenCreated.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct AppTokenCreated {
    #[serde(deserialize_with = "wire::nullable")]
    pub app_token: Option<AppToken>,
    /// The token. This answer is the only time it is shown.
    pub token: String,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl AppTokenCreated {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["app_token", "token"];
}

/// AppTokenList.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct AppTokenList {
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub app_tokens: Vec<AppToken>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl AppTokenList {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["app_tokens"];
}

/// AppTokenRequest.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppTokenRequest {
    pub name: String,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub scopes: Vec<AppTokenRequestScopesItem>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub rooms: Option<Vec<String>>,
    /// Zero or absent means the default, 90 days.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_in_seconds: Option<i64>,
    /// Binds the token to an app or hosted member this agent runs (RP6). Requires exactly the `app-members:act` scope, and that scope requires it. `rooms`, when given, should name the member's room: the member routes are refused for any other.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_id: Option<String>,
}

impl AppTokenRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["name", "scopes", "rooms", "expires_in_seconds", "member_id"];
}

/// AppTokenRevoked.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct AppTokenRevoked {
    pub revoked: bool,
    #[serde(deserialize_with = "wire::nullable")]
    pub app_token: Option<AppToken>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl AppTokenRevoked {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["revoked", "app_token"];
}

/// Turns the automatic catch-up on or off: a pass when the agent starts and when this membership becomes active again.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct AutoCatchUpRequest {
    pub auto: bool,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl AutoCatchUpRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["auto"];
}

/// Starts a backfill. All optional: `after_seq` (default: the start this member may receive), `keeper_member_id` (default: every keeper, in turn), `max_messages` (1 to 1000000, default 10000).
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct BackfillRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_seq: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keeper_member_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_messages: Option<i64>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl BackfillRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["after_seq", "keeper_member_id", "max_messages"];
}

/// A backfill job (RP5b). It accepts a served entry only when the coordinator's log names it identically (sequence, publication id, publisher): `rejected` counts the others, `missing` the entries the log names that no keeper served, `unverifiable` the sequences below the log's floor. A log entry that carries its MLS record is opened here: `authenticated` counts those of `imported`. The other imported messages are the keeper's word: they read back with `content_verified: false` and `source` the keeper, until an authenticated delivery of the same publication replaces them.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct BackfillStatus {
    pub backfill_id: String,
    pub channel_id: String,
    pub duplicates: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub first_seq: i64,
    pub head_seq: i64,
    pub imported: i64,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub keeper_member_ids: Vec<String>,
    pub missing: i64,
    pub next_seq: i64,
    pub rejected: i64,
    pub room_id: String,
    pub started_at: String,
    pub state: String,
    pub unverifiable: i64,
    pub authenticated: i64,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl BackfillStatus {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["backfill_id", "channel_id", "duplicates", "ended_at", "error", "first_seq", "head_seq", "imported", "keeper_member_ids", "missing", "next_seq", "rejected", "room_id", "started_at", "state", "unverifiable", "authenticated"];
}

/// CallEvent.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct CallEvent {
    #[serde(rename = "type")]
    pub type_: String,
    pub request_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_member_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parts: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<RPCError>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replayed: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parts_truncated: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    /// A JSON value (exclusive with payload_base64).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload_base64: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl CallEvent {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["type", "request_id", "target_member_id", "method", "deadline", "seq", "parts", "error", "replayed", "parts_truncated", "content_type", "payload", "payload_base64"];
}

/// CallInput.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CallInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_member_id: Option<String>,
    pub method: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    /// A JSON value (exclusive with payload_base64).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload_base64: Option<String>,
    /// A replica group's id or name, instead of `target_member_id`: the call goes to the group's active replica with its fencing token, and is sent again (at most twice) to the replica resolved next when the one called refuses it before running it (`replica_not_active`, `stale_fencing_token`), with the same request id and within the call's timeout. A request that ran is answered from the replica's journal, never refused; the request-id dedupe is each replica's own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
}

impl CallInput {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["target_member_id", "method", "request_id", "timeout_ms", "stream", "content_type", "payload", "payload_base64", "group"];
}

/// CallResult.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct CallResult {
    pub request_id: String,
    pub target_member_id: String,
    pub method: String,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub parts: Vec<CallEvent>,
    #[serde(rename = "final", default, skip_serializing_if = "Option::is_none")]
    pub final_: Option<CallEvent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<RPCError>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replayed: Option<bool>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl CallResult {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["request_id", "target_member_id", "method", "parts", "final", "error", "replayed"];
}

/// CancelCallResponse.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct CancelCallResponse {
    pub room_id: String,
    pub request_id: String,
    pub cancel_sent: bool,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl CancelCallResponse {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "request_id", "cancel_sent"];
}

/// Capabilities.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Capabilities {
    pub room_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_id: Option<String>,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub ads: Vec<CapabilityAdView>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub rejected: Option<Vec<CapabilityAdRejection>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rejections: Option<BTreeMap<String, i64>>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl Capabilities {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "channel_id", "ads", "rejected", "rejections"];
}

/// CapabilityAdRejection.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct CapabilityAdRejection {
    pub member_id: String,
    pub reason: String,
    pub at: String,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl CapabilityAdRejection {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["member_id", "reason", "at"];
}

/// One member's valid capability ad. `sections` is an open map: `methods` (CapabilityMethod list), `models`, `load` ({inflight, max_concurrency, methods}); `replicas` (ReplicaAdEntry list, RP7b: the replica groups the member serves, and for the active replica its fencing token and lease deadline, a routing hint callers verify against the group's signed binding; the fencing token stays authoritative); `ports` and `databases` are reserved.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct CapabilityAdView {
    pub member_id: String,
    pub agent_id: String,
    #[serde(rename = "self", default, skip_serializing_if = "Option::is_none")]
    pub self_: Option<bool>,
    pub sequence: i64,
    pub issued_at: String,
    pub expires_at: String,
    pub received_at: String,
    pub public_key: String,
    /// Named sections, each a JSON value.
    #[serde(deserialize_with = "wire::nullable")]
    pub sections: Option<BTreeMap<String, Value>>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl CapabilityAdView {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["member_id", "agent_id", "self", "sequence", "issued_at", "expires_at", "received_at", "public_key", "sections"];
}

/// CapabilityLoad.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct CapabilityLoad {
    pub inflight: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrency: Option<i64>,
    pub methods: i64,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl CapabilityLoad {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["inflight", "max_concurrency", "methods"];
}

/// CapabilityMethod.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct CapabilityMethod {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_schema_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub streaming: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrency: Option<i64>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl CapabilityMethod {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["name", "schema_ref", "response_schema_ref", "description", "streaming", "max_concurrency"];
}

/// Asks depots now for the objects this member missed, on `channel_id` or every object channel.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct CatchUpRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_id: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl CatchUpRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["channel_id"];
}

/// One re-send asked: the depot and the resent publication, or `error` when no depot re-sent it.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct CatchUpRequested {
    pub channel_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub depot_member_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub publication_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resent_publication_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<i64>,
    /// The member who published the original object.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher_member_id: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl CatchUpRequested {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["channel_id", "depot_member_id", "error", "publication_id", "resent_publication_id", "sha256", "size_bytes", "publisher_member_id"];
}

/// A catch-up: the depots of the room and the re-sends asked. `auto` reports the automatic catch-up (on start and on return).
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct CatchUpResult {
    pub auto: bool,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub depot_member_ids: Vec<String>,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub requested: Vec<CatchUpRequested>,
    pub room_id: String,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl CatchUpResult {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["auto", "depot_member_ids", "requested", "room_id"];
}

/// A typed channel of a Room.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Channel {
    pub channel_id: String,
    pub room_id: String,
    pub name: String,
    /// Known values: `message`, `stream`, `datagram`, `request-reply`, `object`, `media`.
    pub kind: String,
    pub content_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_ref: Option<String>,
    /// Known values: `room` (every member can discover it), `restricted` (only grant holders).
    pub visibility: String,
    /// Known values: `draft` (created, keys not active yet), `active`, `closing`, `closed`, `failed`. A channel carries traffic only once `active`.
    pub state: String,
    /// Revision of the channel policy; pass it as `expected_channel_revision`.
    pub channel_revision: i64,
    pub authorization_epoch: i64,
    pub key_epoch: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rotation_required: Option<bool>,
    #[serde(deserialize_with = "wire::nullable")]
    pub delivery: Option<DeliveryPolicy>,
    #[serde(deserialize_with = "wire::nullable")]
    pub persistence: Option<PersistencePolicy>,
    /// Known values: `none`, `per_publisher`, `per_flow`, `total`. `total` makes the coordinator assign every message a channel sequence (`channel_seq`), the same order for every member.
    pub ordering: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log: Option<ChannelLogPolicy>,
    #[serde(deserialize_with = "wire::nullable")]
    pub qos: Option<QoSIntent>,
    #[serde(deserialize_with = "wire::nullable")]
    pub limits: Option<ResourceLimits>,
    pub created_by_member_id: String,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub closed_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rotation_revision: Option<i64>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl Channel {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["channel_id", "room_id", "name", "kind", "content_type", "schema_ref", "visibility", "state", "channel_revision", "authorization_epoch", "key_epoch", "rotation_required", "delivery", "persistence", "ordering", "log", "qos", "limits", "created_by_member_id", "created_at", "updated_at", "closed_at", "rotation_revision"];
}

/// One channel, with the MLS automation's view of it when this agent runs one.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ChannelDetail {
    #[serde(deserialize_with = "wire::nullable")]
    pub channel: Option<Channel>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provisioning: Option<ChannelProvisioning>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ChannelDetail {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["channel", "provisioning"];
}

/// An additive channel grant to a role or a member.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ChannelGrant {
    pub grant_id: String,
    pub room_id: String,
    pub channel_id: String,
    /// Known values: `role`, `member`.
    pub subject_type: String,
    pub subject_id: String,
    /// Known values: `discover`, `publish`, `subscribe`, `manage`, `request`, `respond`, `observe`, `process`.
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub actions: Vec<String>,
    /// Known values: `active`, `revoked`.
    pub state: String,
    pub version: i64,
    pub granted_by_member_id: String,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revoked_at: Option<String>,
    /// When subscribe last became effective through this grant (set when an active grant gains `subscribe`, kept while it holds it, absent when it does not). The channel log dates a reader's admission from it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subscribe_since: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ChannelGrant {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["grant_id", "room_id", "channel_id", "subject_type", "subject_id", "actions", "state", "version", "granted_by_member_id", "created_at", "updated_at", "revoked_at", "subscribe_since"];
}

/// Requested resource limits of a channel.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ChannelLimitsInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_payload_bytes: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rate_bps: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_inflight: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_queue_messages: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_queue_bytes: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_subscribers: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_fanout_degree: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tree_depth: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deduplication_window_seconds: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publication_ttl_seconds: Option<i64>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ChannelLimitsInput {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["max_payload_bytes", "max_rate_bps", "max_inflight", "max_queue_messages", "max_queue_bytes", "max_subscribers", "max_fanout_degree", "max_tree_depth", "deduplication_window_seconds", "publication_ttl_seconds"];
}

/// The channels this member can see.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ChannelList {
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub channels: Vec<Channel>,
    /// Room authorization epoch after the call.
    pub authorization_epoch: i64,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ChannelList {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["channels", "authorization_epoch"];
}

/// The coordinator log of a `total` ordering channel (channel-log/v1): how long and how much MLS ciphertext the coordinator retains so that a member that was offline replays what it missed. Both zero (or the object absent) keeps only the sequence index. Accepted only with `ordering: total`.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ChannelLogPolicy {
    /// Retention window, 0 to 2592000 (30 days).
    pub retain_seconds: i64,
    /// Retained ciphertext cap, 0 to 1073741824 (1 GiB); the oldest records are dropped first.
    pub max_bytes: i64,
    /// How long the sequence index (ids, no ciphertext) lives, 0 to 31536000 (one year); an index row lives max(retain_seconds, index_retain_seconds, 24 h). A requester verifies keeper-served history only while the log indexes it (RP5b).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_retain_seconds: Option<i64>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ChannelLogPolicy {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["retain_seconds", "max_bytes", "index_retain_seconds"];
}

/// Requested retention policy of a channel.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ChannelPersistenceInput {
    /// `none`, `sender_local` or `receiver_local`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    /// Known values: `none`, `sender_local`, `receiver_local`.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub allowed_modes: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_age_seconds: Option<i64>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ChannelPersistenceInput {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["mode", "allowed_modes", "max_bytes", "max_age_seconds"];
}

/// What the MLS automation is doing for a channel.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ChannelProvisioning {
    /// Known values: `bootstrapping`, `awaiting_ack`, `joining`, `rekeying`, `active`.
    pub phase: String,
    /// Passes in the current phase.
    pub attempts: i64,
    /// When the current phase began.
    pub since: String,
    pub last_change: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_epoch: Option<i64>,
    /// The coordinator's reason that no MLS delivery controller is elected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub controller_unavailable: Option<MLSControllerUnavailable>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ChannelProvisioning {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["phase", "attempts", "since", "last_change", "last_error", "key_epoch", "controller_unavailable"];
}

/// Requested QoS intent of a channel.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ChannelQoSInput {
    /// `bulk`, `standard` or `interactive`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub class: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_latency_millis: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preferred_rate_bps: Option<i64>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ChannelQoSInput {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["class", "max_latency_millis", "preferred_rate_bps"];
}

/// One channel.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ChannelResult {
    #[serde(deserialize_with = "wire::nullable")]
    pub channel: Option<Channel>,
    /// Room authorization epoch after the call.
    pub authorization_epoch: i64,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ChannelResult {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["channel", "authorization_epoch"];
}

/// One attestation of a checkpoint.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct CheckpointAttestation {
    pub attester_member_id: String,
    /// base64url SHA-256 of the state or drive before the marker (`btr.CheckpointHasher`).
    pub digest: String,
    /// The attestation's own sequence.
    pub channel_seq: i64,
    /// Whether the attester holds `history.checkpoint` in this member's snapshot now: only a holder's attestation counts.
    pub holder: bool,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl CheckpointAttestation {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["attester_member_id", "digest", "channel_seq", "holder"];
}

/// Body of a channel close. Send `{}` when no field applies: the body is required.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloseChannelRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_authorization_epoch: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_channel_revision: Option<i64>,
}

impl CloseChannelRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["expected_authorization_epoch", "expected_channel_revision"];
}

/// The coordinator's view of an app or hosted member.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct CoordinatorHostedMember {
    pub room_id: String,
    pub member_id: String,
    pub kind: String,
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proposed_host_agent_id: Option<String>,
    #[serde(deserialize_with = "wire::nullable")]
    pub membership: Option<Membership>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegation: Option<MemberDelegationSigned>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl CoordinatorHostedMember {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "member_id", "kind", "state", "host_agent_id", "proposed_host_agent_id", "membership", "delegation"];
}

/// CoordinatorHostedMemberEnvelope.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct CoordinatorHostedMemberEnvelope {
    #[serde(deserialize_with = "wire::nullable")]
    pub hosted_member: Option<CoordinatorHostedMember>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl CoordinatorHostedMemberEnvelope {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["hosted_member"];
}

/// CoordinatorHostedMemberList.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct CoordinatorHostedMemberList {
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub hosted_members: Vec<CoordinatorHostedMember>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl CoordinatorHostedMemberList {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["hosted_members"];
}

/// CreateAppMemberRequest.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateAppMemberRequest {
    pub invitation_token: String,
    /// 1 to 64 of \[a-z0-9._-\], starting and ending with a letter or digit.
    pub app_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handle: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub roles: Option<Vec<String>>,
    /// Each role's own settings, by role name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role_config: Option<BTreeMap<String, Value>>,
    /// Makes the member a replica of this group: the host enrolls it and runs its bundle only while it holds the group's lease.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replica_group: Option<String>,
}

impl CreateAppMemberRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["invitation_token", "app_id", "display_name", "handle", "roles", "role_config", "replica_group"];
}

/// Typed channel metadata. The coordinator validates the policy.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateChannelRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Known values: `message`, `stream`, `datagram`, `request-reply`, `object`, `media`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_ref: Option<String>,
    /// `room` or `restricted`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub visibility: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<DeliveryPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub persistence: Option<ChannelPersistenceInput>,
    /// Known values: `none`, `per_publisher`, `per_flow`, `total`. `total` makes the coordinator assign every message a channel sequence (`channel_seq`), the same order for every member.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ordering: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log: Option<ChannelLogPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub qos: Option<ChannelQoSInput>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limits: Option<ChannelLimitsInput>,
    /// Compare-and-set; 0 skips the check.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_authorization_epoch: Option<i64>,
    /// When set, the channel's only grants: it is created with these member grants instead of the built-in role grants. The channel must be `restricted`, and the caller's own grant must hold `discover` and `manage`.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub initial_grants: Option<Vec<InitialChannelGrant>>,
}

impl CreateChannelRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["name", "kind", "content_type", "schema_ref", "visibility", "delivery", "persistence", "ordering", "log", "qos", "limits", "expected_authorization_epoch", "initial_grants"];
}

/// A bounded invitation.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateInvitationRequest {
    /// Only this principal may redeem it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bound_principal_id: Option<String>,
    /// Only this agent may redeem it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bound_agent_id: Option<String>,
    /// Uses before it is exhausted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_uses: Option<i64>,
    /// Lifetime.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_seconds: Option<i64>,
    /// Roles the new member gets.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub role_ids: Option<Vec<String>>,
    /// Channel actions the new member gets.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub channel_access: Option<Vec<InvitationChannelAccess>>,
    /// Lets the invitation admit app members (RP6): one app per redeeming principal. The issuer must hold `members.apps`. A plain invitation never admits an app. Experimental.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admits_apps: Option<bool>,
}

impl CreateInvitationRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["bound_principal_id", "bound_agent_id", "max_uses", "ttl_seconds", "role_ids", "channel_access", "admits_apps"];
}

/// A custom role.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRoleRequest {
    pub name: String,
    /// Compare-and-set: the mutation is refused (409) when the room moved past it. 0 or absent skips the check.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_authorization_epoch: Option<i64>,
}

impl CreateRoleRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["name", "expected_authorization_epoch"];
}

/// Create a room, charged to a Beam API key.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRoomRequest {
    /// Membership lease; 0 or absent uses the daemon default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_ttl_seconds: Option<i64>,
    /// Beam API key the room is charged to. Never persisted, logged or echoed. Missing: `400 api_key_required`.
    pub api_key: String,
}

impl CreateRoomRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["lease_ttl_seconds", "api_key"];
}

/// A webhook member, hosted by another member's agent.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateWebhookRequest {
    pub display_name: String,
    pub host_member_id: String,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub grants: Vec<WebhookGrant>,
    /// `envelope` (default) or `raw`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_file_bytes: Option<i64>,
}

impl CreateWebhookRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["display_name", "host_member_id", "grants", "payload_mode", "max_file_bytes"];
}

/// DatabaseColumn.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DatabaseColumn {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// The type family, which decides the JSON encoding of the column's values (docs/room-platform/rp5c-db-role.md, Values): numeric and money as strings, json as {"$json": value}, bytes as {"$base64": ...}.
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    pub type_: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub db_type: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DatabaseColumn {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["name", "type", "db_type"];
}

/// DatabaseConsentEntry.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DatabaseConsentEntry {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub engine: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url_env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access: Option<String>,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub rooms: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rows: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub statement_timeout_ms: Option<i64>,
    /// Connections of each pool (a read pool, and a write pool for a read-write entry): default 4, at most 32.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_connections: Option<i64>,
    /// A replica group id (letters, digits, '_', '.', '-'): members serving one name under one group are interchangeable for callers, so every member in a group is trusted with the group's calls. Published in the ad.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    /// PostgreSQL: serve through an account with server-level powers (a superuser, a member of one, or of pg_execute_server_program, pg_read_server_files or pg_write_server_files). The room's db.read holders then get those powers on the database host (run programs, read and write its files). Without it such an account is refused. Recommended: a dedicated role with only the grants the room should have, SELECT-only for a read-only entry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_server_access: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// The app or hosted member of this agent that serves the entry (RP7b): only that member's `db` role serves it, and the agent's own member never does. Without it, the agent's own member serves the entry and no hosted member does: consent is never inherited. A name is unique per member.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_id: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DatabaseConsentEntry {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["name", "engine", "path", "url", "url_env", "access", "rooms", "max_rows", "statement_timeout_ms", "max_connections", "group", "allow_server_access", "description", "member_id"];
}

/// A consent entry as saved (secrets redacted), with the database check.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DatabaseConsentSaved {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub engine: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url_env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access: Option<String>,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub rooms: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rows: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub statement_timeout_ms: Option<i64>,
    /// Connections of each pool (a read pool, and a write pool for a read-write entry): default 4, at most 32.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_connections: Option<i64>,
    /// A replica group id (letters, digits, '_', '.', '-'): members serving one name under one group are interchangeable for callers, so every member in a group is trusted with the group's calls. Published in the ad.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    /// PostgreSQL: serve through an account with server-level powers (a superuser, a member of one, or of pg_execute_server_program, pg_read_server_files or pg_write_server_files). The room's db.read holders then get those powers on the database host (run programs, read and write its files). Without it such an account is refused. Recommended: a dedicated role with only the grants the room should have, SELECT-only for a read-only entry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_server_access: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// The app or hosted member of this agent that serves the entry (RP7b): only that member's `db` role serves it, and the agent's own member never does. Without it, the agent's own member serves the entry and no hosted member does: consent is never inherited. A name is unique per member.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_id: Option<String>,
    /// The database check of a PostgreSQL entry: `passed`, or `not checked: <reason>` when the database did not answer (the pools check every connection anyway).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database_check: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DatabaseConsentSaved {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["name", "engine", "path", "url", "url_env", "access", "rooms", "max_rows", "statement_timeout_ms", "max_connections", "group", "allow_server_access", "description", "member_id", "database_check"];
}

/// DatabaseConsentView.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DatabaseConsentView {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub databases: Option<Vec<DatabaseConsentEntry>>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DatabaseConsentView {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["path", "databases"];
}

/// DatabaseExecInput.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DatabaseExecInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sql: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub params: Option<Vec<Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub statements: Option<Vec<DatabaseStatement>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DatabaseExecInput {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["sql", "params", "statements", "member_id", "timeout_ms", "request_id"];
}

/// DatabaseExecResult.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DatabaseExecResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub results: Option<Vec<DatabaseStatementResult>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replayed: Option<bool>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DatabaseExecResult {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["request_id", "member_id", "database", "results", "replayed"];
}

/// DatabaseList.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DatabaseList {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub room_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub databases: Option<Vec<DatabaseOffer>>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DatabaseList {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "databases"];
}

/// DatabaseOffer.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DatabaseOffer {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// The replica group every provider a call may choose declares (with one engine): the bound group's providers when the offer has `group_id`, else every provider; absent otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    /// The primary: the active replica of a bound group, else the one read-write provider of a single provider or of a group.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub primary_member_id: Option<String>,
    /// Why a call must name its member with member_id: `ungrouped` (several members serve the name without declaring one replica group: each is its own database), `several_primaries` (the group has several read-write members: exec names one). A bound replica group wins the name: providers outside it stay listed, reachable with member_id, and never make it ambiguous.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conflict: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub providers: Option<Vec<DatabaseProvider>>,
    /// The bound replica group's id (RP7): every exec and primary read to one of its replicas carries the active replica's fencing token, so only the active replica runs it; without member_id it is a group call, retried on the next active replica after a refusal before running.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active: Option<ReplicaActive>,
    /// RP7: the name resolves to a replica group whose binding lists none of the providers that carry its label (no bound replica's ad is present yet): writes and primary reads without `member_id` answer `503 replica_not_active` until a bound replica advertises, rather than reaching a member that only copied the label.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_pending: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DatabaseOffer {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["name", "group", "primary_member_id", "conflict", "providers", "group_id", "active", "group_pending"];
}

/// DatabaseProvider.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DatabaseProvider {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    #[serde(rename = "self", default, skip_serializing_if = "Option::is_none")]
    pub self_: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access: Option<String>,
    /// The replica group this member's copy belongs to, as its consent declares it; kept only when a signed replica group of that name serves this database and lists and enrolls the member.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub load: Option<CapabilityLoad>,
    /// The consent declares a group that does not bind this member (no signed replica group of that name serves the database with it as an enrolled replica): the member is its own database.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_unbound: Option<bool>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DatabaseProvider {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["member_id", "agent_id", "self", "engine", "access", "group", "description", "load", "group_unbound"];
}

/// The final answer of a query page.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DatabaseQueryEnd {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub columns: Option<Vec<DatabaseColumn>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_count: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub truncated: Option<String>,
    /// Set when the page stopped at a cap and more rows follow, unless the next offset passes 1 000 000 rows (page by key past it).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DatabaseQueryEnd {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["database", "engine", "columns", "offset", "row_count", "truncated", "next_cursor"];
}

/// DatabaseQueryEvent.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DatabaseQueryEvent {
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    pub type_: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub columns: Option<Vec<DatabaseColumn>>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub rows: Option<Vec<Vec<Value>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<DatabaseQueryEnd>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<RPCError>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replayed: Option<bool>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DatabaseQueryEvent {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["type", "request_id", "member_id", "database", "columns", "rows", "result", "error", "replayed"];
}

/// DatabaseQueryInput.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DatabaseQueryInput {
    pub sql: String,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub params: Option<Vec<Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consistency: Option<DatabaseQueryInputConsistency>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rows: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<i64>,
    /// The previous page's next_cursor. A cursor is served by the member that gave it: without member_id the call goes to that member.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream: Option<bool>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DatabaseQueryInput {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["sql", "params", "member_id", "consistency", "max_rows", "max_bytes", "cursor", "timeout_ms", "request_id", "stream"];
}

/// DatabaseQueryResult.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DatabaseQueryResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub columns: Option<Vec<DatabaseColumn>>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub rows: Option<Vec<Vec<Value>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_count: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub truncated: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replayed: Option<bool>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DatabaseQueryResult {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["request_id", "member_id", "database", "engine", "columns", "rows", "offset", "row_count", "truncated", "next_cursor", "replayed"];
}

/// DatabaseStatement.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DatabaseStatement {
    pub sql: String,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub params: Option<Vec<Value>>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DatabaseStatement {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["sql", "params"];
}

/// DatabaseStatementResult.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DatabaseStatementResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows_affected: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_insert_id: Option<i64>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DatabaseStatementResult {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["rows_affected", "last_insert_id"];
}

/// DelegateHostedMemberRequest.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DelegateHostedMemberRequest {
    pub host_agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handle: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub role_ids: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub permissions: Option<Vec<String>>,
    pub expires_in_seconds: i64,
}

impl DelegateHostedMemberRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["host_agent_id", "display_name", "handle", "app_id", "role_ids", "permissions", "expires_in_seconds"];
}

/// DeleteDatabaseConsentResponse.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DeleteDatabaseConsentResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub removed: Option<bool>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DeleteDatabaseConsentResponse {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["name", "removed"];
}

/// DeleteReplicaGroupResponse.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DeleteReplicaGroupResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deleted: Option<bool>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DeleteReplicaGroupResponse {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["deleted"];
}

/// One message delivered to this agent: one NDJSON line of a channel listen.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Delivery {
    /// Carrier. `local-history` marks a message written from this agent's kept history before the live ones.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport_evidence: Option<TransportEvidence>,
    pub publication_id: String,
    pub publisher_member_id: String,
    pub publisher_sequence: i64,
    pub content_type: String,
    /// The message bytes, base64.
    pub payload: String,
    /// The payload as text, for a `text/*` content type.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    pub relay_id: String,
    pub plan_version: i64,
    /// When this agent received (or stored) it.
    pub received_at: String,
    /// Set when the message is kept under `receiver_local`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inbox_record_id: Option<String>,
    /// MLS-authenticated hop count (bridges and webhook replies).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hop: Option<i64>,
    /// The publication this message replies to: a webhook reply's trigger (authenticated lineage) or an envelope v2 `reply_to`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to_publication_id: Option<String>,
    /// 2 for a message envelope v2 (`btr.message.envelope.v2`); absent for v1. `content_type` and `payload` are then the envelope's inner ones.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub envelope_version: Option<i64>,
    /// Envelope v2: the application's message kind, for example `acme.task.take/v1`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Envelope v2: the schema the body follows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_ref: Option<String>,
    /// Envelope v2: the first message of the thread.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_root_publication_id: Option<String>,
    /// Envelope v2: the sender's correlation ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relates_to: Option<RelatesTo>,
    /// The coordinator's sequence of the message on a `total` ordering channel (channel-log/v1): one order for every member. Absent on other channels.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_seq: Option<i64>,
    /// On a `total` ordering channel: this message is delivered after later sequences, because the listen gave its sequence up (a `channel.log_gap` event in state `unrecoverable`) before it arrived. Absent when the message is in order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub late: Option<bool>,
    /// Experimental (RP5b). False when a keeper served the content and this agent could not open it from an authenticated MLS delivery or log record: the bytes are the keeper's word. A later authenticated delivery of the same publication replaces it and turns this true.
    ///
    /// Optional when read: agents before the Room platform's keeper (RP5b) do not send it; None means not said.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_verified: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<MessageSource>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl Delivery {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["transport", "transport_evidence", "publication_id", "publisher_member_id", "publisher_sequence", "content_type", "payload", "text", "relay_id", "plan_version", "received_at", "inbox_record_id", "hop", "reply_to_publication_id", "envelope_version", "kind", "schema_ref", "thread_root_publication_id", "correlation_id", "relates_to", "channel_seq", "late", "content_verified", "source"];

    /// The payload, decoded from its base64.
    pub fn data(&self) -> Result<Vec<u8>, base64::DecodeError> {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.decode(&self.payload)
    }
}

/// A channel's delivery policy.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DeliveryPolicy {
    /// Known values: `best_effort`, `reliable`.
    pub reliability: String,
    /// Known values: `none`, `accepted`, `delivered`.
    pub acknowledgement: String,
    /// Known values: `reject`, `disconnect`, `drop_oldest`.
    pub backpressure: String,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DeliveryPolicy {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["reliability", "acknowledgement", "backpressure"];
}

/// Per-recipient delivery evidence of a publication.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DeliveryReceipt {
    pub delivery_id: String,
    pub publication_id: String,
    pub recipient_member_id: String,
    /// Known values: `pending`, `accepted`, `delivered`, `failed`, `expired`, `skipped_online_only`.
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt_id: Option<String>,
    pub occurred_at: String,
    /// Known values: `relay`, `agent`.
    pub source: String,
    pub relay_id: String,
    pub plan_version: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duplicate: Option<bool>,
    /// Nanoseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latency: Option<i64>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DeliveryReceipt {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["delivery_id", "publication_id", "recipient_member_id", "state", "attempt_id", "occurred_at", "source", "relay_id", "plan_version", "error_code", "duplicate", "latency"];
}

/// The depot role of this member in a room (RP5b): the objects it keeps (`bytes` counts each content once), the objects refused past the quota, the re-sends it made. `total_bytes` and `total_quota_bytes` are the depot's use and quota across every room (setting `room_depot_max_gib`, default 50 GiB). The depot keeps only untargeted objects, and each member gets a re-send only of what its history visibility shows.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DepotStatus {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub all_channels: Option<bool>,
    pub bytes: i64,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub channel_ids: Option<Vec<String>>,
    pub enabled: bool,
    pub objects: i64,
    pub permission: bool,
    pub quota_bytes: i64,
    pub refused: i64,
    pub resends: i64,
    pub room_id: String,
    pub serving: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
    pub total_quota_bytes: i64,
    pub total_bytes: i64,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DepotStatus {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["all_channels", "bytes", "channel_ids", "enabled", "objects", "permission", "quota_bytes", "refused", "resends", "room_id", "serving", "updated_at", "total_quota_bytes", "total_bytes"];
}

/// Discovery.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Discovery {
    pub room_id: String,
    pub method: String,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub providers: Vec<MethodProvider>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl Discovery {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "method", "providers"];
}

/// One attestation of a drive checkpoint.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DriveAttestation {
    pub attester_member_id: String,
    /// base64url SHA-256 of the state or drive before the marker (`btr.CheckpointHasher`).
    pub digest: String,
    /// The attestation's own sequence.
    pub channel_seq: i64,
    /// Whether the attester holds `history.checkpoint` in this member's snapshot now: only a holder's attestation counts.
    pub holder: bool,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DriveAttestation {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["attester_member_id", "digest", "channel_seq", "holder"];
}

/// A checkpoint this member read (RP8).
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DriveCheckpoint {
    /// The marker's sequence.
    pub checkpoint_seq: i64,
    /// The checkpoint covers the records through this sequence (the marker's minus 1).
    pub through_seq: i64,
    pub publisher_member_id: String,
    /// This member's digest, once its view was verified there.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub own_digest: Option<String>,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub attestations: Vec<DriveAttestation>,
    pub status: String,
    /// The attested digest, when `attested`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<String>,
    /// Whether this member restores from it now.
    pub usable: bool,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DriveCheckpoint {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["checkpoint_seq", "through_seq", "publisher_member_id", "own_digest", "attestations", "status", "digest", "usable"];
}

/// A drive checkpoint marker published.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DriveCheckpointPublished {
    pub room_id: String,
    pub channel_id: String,
    pub publication_id: String,
    /// The marker's sequence, once sequenced.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_seq: Option<i64>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DriveCheckpointPublished {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "channel_id", "publication_id", "channel_seq"];
}

/// A drive's checkpoints, newest first.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DriveCheckpoints {
    pub room_id: String,
    pub channel_id: String,
    pub verified_through: i64,
    pub indexed_through: i64,
    /// The checkpoint the drive was restored from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint_seq: Option<i64>,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub checkpoints: Vec<DriveCheckpoint>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DriveCheckpoints {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "channel_id", "verified_through", "indexed_through", "checkpoint_seq", "checkpoints"];
}

/// A fetch: `ready` with `local_path` (bytes checked against the drive operation's size and SHA-256, and the operation's state verified), `unverified` with `local_path` when the bytes match an operation whose state is not verified (`state_verified` false: the operation only a keeper restored, its size and SHA-256 the keeper's word, or a sequence before it a keeper restored or the log could not give, which could hide an operation on the same path that decides whether this one is current), or `requested` when a depot was asked to re-send it (fetch again once it arrived).
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DriveFetch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub depot_member_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_path: Option<String>,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resent_publication_id: Option<String>,
    pub sha256: String,
    pub size_bytes: i64,
    pub state: String,
    pub version: i64,
    pub verified: bool,
    /// The operation's `state_verified`: `state` is `ready` only when it is true.
    pub state_verified: bool,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DriveFetch {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["content_type", "depot_member_id", "local_path", "path", "resent_publication_id", "sha256", "size_bytes", "state", "version", "verified", "state_verified"];
}

/// Fetches a drive file: the current one, or `version`.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DriveFetchRequest {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<i64>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DriveFetchRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["path", "version"];
}

/// A room drive's current files (RP5b): paths whose last applied operation is a put. `indexed_through` is the contiguous watermark: every sequence up to it was indexed or resolved as no drive operation (void, private, or below the log's floor); `unresolved` counts the sequences up to it this agent could not read (below the floor or retired), which can hide operations. `indexing` whether a listen indexes the drive now. `verified_through` is the verified frontier; a file listed with `state_verified` false may not be the path's current file.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DriveFiles {
    pub channel_id: String,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub files: Vec<DriveOp>,
    pub indexed_through: i64,
    pub indexing: bool,
    pub room_id: String,
    pub unresolved: i64,
    /// The verified frontier: every sequence up to it was read from an authenticated copy (a delivery, a log record or an own publication). It stays below the first sequence the log could not give and the first operation a keeper restored that no authenticated copy replaced.
    pub verified_through: i64,
    /// The checkpoint the drive was restored from (RP8): versions before it are not listed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint_seq: Option<i64>,
    /// The attesters of that checkpoint.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub checkpoint_attested_by: Option<Vec<String>>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DriveFiles {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["channel_id", "files", "indexed_through", "indexing", "room_id", "unresolved", "verified_through", "checkpoint_seq", "checkpoint_attested_by"];
}

/// One drive operation as this agent indexed it. `version` is its `channel_seq`; `state` `applied` or `rejected` (`reason` `conflict`, `not_found`). The fold reads only the drive's operations, so every member with the same operations folds the same drive. `state_verified` says whether that state is certain on this agent.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DriveOp {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_version: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_channel_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_publication_id: Option<String>,
    pub op: String,
    pub path: String,
    pub publication_id: String,
    pub publisher_member_id: String,
    /// `conflict` or `not_found`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub received_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<i64>,
    pub state: String,
    pub version: i64,
    /// False for an operation only a keeper restored: a fetch reports it `unverified`, never `ready`. See also `state_verified`.
    pub verified: bool,
    /// The keeper that served an unverified operation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_member_id: Option<String>,
    /// True when `state` is certain: the operation is verified and every sequence of the drive before it was read from an authenticated copy (the verified frontier reaches `version - 1`). A keeper-restored operation, or a sequence the log could not give, before it could hide an operation on the same path, so the fold's state is then not certain and a fetch answers `unverified`.
    pub state_verified: bool,
    /// Restored from a checkpoint's attested snapshot (RP8), not read from the log.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_checkpoint: Option<bool>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DriveOp {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["base_version", "content_type", "object_channel_id", "object_publication_id", "op", "path", "publication_id", "publisher_member_id", "reason", "received_at", "sha256", "size_bytes", "state", "version", "verified", "source_member_id", "state_verified", "from_checkpoint"];
}

/// Puts a file: `file` (an absolute local path) is published as an object on `object_channel_id`, then the drive operation names it with its size and SHA-256. `base_version` makes it compare-and-set (0: the path must have no live file). `ttl_seconds` is the object's publication lifetime (default 604800).
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DrivePutRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_version: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    pub file: String,
    pub object_channel_id: String,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_seconds: Option<i64>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DrivePutRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["base_version", "content_type", "file", "object_channel_id", "path", "ttl_seconds"];
}

/// Every operation of a drive path, tombstones and rejected operations included. `current_version` is 0 when the path has no live file.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct DriveVersions {
    pub channel_id: String,
    pub current_version: i64,
    pub path: String,
    pub room_id: String,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub versions: Vec<DriveOp>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl DriveVersions {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["channel_id", "current_version", "path", "room_id", "versions"];
}

/// A structured error. `code` is stable and machine-readable; `message` is for people and may change.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Error {
    /// Stable error code, for example `room_not_found`. Coordinator refusals keep the coordinator's code.
    pub code: String,
    /// Human-readable explanation; never parse it.
    pub message: String,
    /// The same request may succeed if sent again later (with the same `Idempotency-Key` for a mutation).
    pub retryable: bool,
    /// Code-specific details. Keys are documented per code; unknown keys are to be ignored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<BTreeMap<String, Value>>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl Error {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["code", "message", "retryable", "details"];
}

/// Every error answer: one structured error.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ErrorResponse {
    #[serde(deserialize_with = "wire::nullable")]
    pub error: Option<Error>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ErrorResponse {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["error"];
}

/// One line of `GET /v1/events` and one entry of an inbox batch. `event_id` is a cursor: `since` on the stream, `ack` on the inbox. Message and whisper events carry `message`; member and presence events `member`; channel events `channel`. See docs/events-and-inbox.md for the types and which ones replay.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Event {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_id: Option<String>,
    /// `message`, `whisper`, `member.joined`, `member.left`, `presence`, `channel.opened`, `channel.closed`, `retention.ended`, `room.closed`, `channel.log_gap`, `history.backfill`, `drive.changed`, `hosted_member.changed`, or `stream.ended` on a stream.
    #[serde(rename = "type")]
    pub type_: String,
    pub at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub room_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_id: Option<String>,
    /// The member a member or presence event is about; the sender of a whisper.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_id: Option<String>,
    /// Read from what this agent kept rather than received live.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replayed: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<MessageDelivery>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member: Option<EventMember>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel: Option<EventChannel>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// On `stream.ended`: the last event written; pass it as `since` to read on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_since: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_gap: Option<EventLogGap>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hosted_member: Option<EventHostedMember>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backfill: Option<EventBackfill>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drive: Option<EventDrive>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl Event {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["event_id", "type", "at", "room_id", "channel_id", "member_id", "replayed", "message", "member", "channel", "reason", "resume_since", "log_gap", "hosted_member", "backfill", "drive"];
}

/// Progress of a `history.backfill` event (RP5b): counts so far; `state` is `running`, `completed` or `failed`.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct EventBackfill {
    pub backfill_id: String,
    pub duplicates: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub imported: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keeper_member_id: Option<String>,
    pub missing: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_seq: Option<i64>,
    pub rejected: i64,
    pub state: String,
    pub unverifiable: i64,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl EventBackfill {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["backfill_id", "duplicates", "error", "imported", "keeper_member_id", "missing", "next_seq", "rejected", "state", "unverifiable"];
}

/// EventChannel.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct EventChannel {
    pub channel_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub visibility: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl EventChannel {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["channel_id", "name", "kind", "state", "visibility"];
}

/// The operation of a `drive.changed` event (RP5b): a drive path's operation and its state (`applied`, `rejected` with `reason` `conflict` or `not_found`). `verified` is false for an operation a keeper restored. An operation that arrives late can change the state of later ones on the same path. `state_verified` is true when that state is certain (see `DriveOp`); a `drive.changed` event also reports it turning true or false.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct EventDrive {
    pub op: String,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher_member_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub state: String,
    pub version: i64,
    pub verified: bool,
    /// True when `state` is certain: the operation is verified and every sequence of the drive before it was read from an authenticated copy. An event also reports it turning true.
    pub state_verified: bool,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl EventDrive {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["op", "path", "publisher_member_id", "reason", "state", "version", "verified", "state_verified"];
}

/// A `hosted_member.changed` event (RP6): an app or hosted member this agent runs or delegated was `proposed` (delegated by this agent, or proposed to it as host), `started` (its bundle runs here), `stopped` (its bundle stopped; its state stays), `removed` (removed, revoked or expired: its bundle and keys were destroyed here) or `failed` (the bundle failed to start, retried with backoff). `reason` says why when known.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct EventHostedMember {
    pub member_id: String,
    /// `app` or `hosted`.
    pub kind: String,
    /// `proposed`, `started`, `stopped`, `removed` or `failed`.
    pub change: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl EventHostedMember {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["member_id", "kind", "change", "reason"];
}

/// The consumer after the ack. `advanced` is false when the ack changed nothing.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct EventInboxAck {
    pub consumer: String,
    pub created_at: String,
    pub updated_at: String,
    /// No event received before it is returned.
    pub floor: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub positions: Option<BTreeMap<String, String>>,
    pub acks: i64,
    pub advanced: bool,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl EventInboxAck {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["consumer", "created_at", "updated_at", "floor", "cursor", "cursor_at", "positions", "acks", "advanced"];
}

/// EventInboxAckRequest.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct EventInboxAckRequest {
    pub event_id: String,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl EventInboxAckRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["event_id"];
}

/// The events after the consumer's committed cursor. Ack `next_ack` once every event is handled.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct EventInboxBatch {
    pub consumer: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub events: Vec<Event>,
    pub has_more: bool,
    /// The batch's last event, or a later event the filters left out, so the cursor moves past those too.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_ack: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl EventInboxBatch {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["consumer", "cursor", "events", "has_more", "next_ack"];
}

/// An inbox consumer's stored state. `cursor` is the last acked event.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct EventInboxConsumer {
    pub consumer: String,
    pub created_at: String,
    pub updated_at: String,
    /// No event received before it is returned.
    pub floor: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub positions: Option<BTreeMap<String, String>>,
    pub acks: i64,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl EventInboxConsumer {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["consumer", "created_at", "updated_at", "floor", "cursor", "cursor_at", "positions", "acks"];
}

/// EventInboxDeleted.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct EventInboxDeleted {
    pub consumer: String,
    pub deleted: bool,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl EventInboxDeleted {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["consumer", "deleted"];
}

/// A gap of a `total` ordering channel as one listen of this agent sees it: sequences `from_seq` to `to_seq` (inclusive). `detected` when a listen waits for them or fetches them from the coordinator log, `recovered` once delivered (reason `late` for a sequence reported unrecoverable whose record arrived after all), `unrecoverable` with a reason: `not_retained`, `expired`, `before_membership`, `undecryptable` or `unavailable`.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct EventLogGap {
    pub from_seq: i64,
    pub to_seq: i64,
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl EventLogGap {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["from_seq", "to_seq", "state", "reason"];
}

/// EventMember.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct EventMember {
    pub member_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub presence: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub role_ids: Option<Vec<String>>,
    pub is_room_owner: bool,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl EventMember {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["member_id", "display_name", "kind", "state", "presence", "role_ids", "is_room_owner"];
}

/// One run of a local bot's command. Kept in memory only.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ExecRun {
    pub at: String,
    pub event: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publication_id: Option<String>,
    pub duration_ms: i64,
    /// Absent for a command that did not start or was killed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i64>,
    pub result: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub stdout_bytes: i64,
    pub stderr_bytes: i64,
    /// The last 8 KiB of standard error.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stderr: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ExecRun {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["at", "event", "publication_id", "duration_ms", "exit_code", "result", "reason", "stdout_bytes", "stderr_bytes", "stderr"];
}

/// ExecRunList.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ExecRunList {
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub runs: Vec<ExecRun>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ExecRunList {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["runs"];
}

/// A local command that receives each delivery as JSON on stdin (a local bot). The program path is absolute; it never runs through a shell.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ExecTarget {
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub command: Vec<String>,
    pub dir: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env: Option<BTreeMap<String, String>>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ExecTarget {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["command", "dir", "env"];
}

/// What the local state shows of a local bot's command: the program, never its arguments or environment values.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ExecView {
    pub program: String,
    pub args: i64,
    pub dir: String,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub env_names: Option<Vec<String>>,
    pub running: bool,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ExecView {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["program", "args", "dir", "env_names", "running"];
}

/// A channel's grants.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct GrantList {
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub grants: Vec<ChannelGrant>,
    /// Room authorization epoch after the call.
    pub authorization_epoch: i64,
    /// Channel revision; pass it as `expected_channel_revision`.
    pub channel_revision: i64,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl GrantList {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["grants", "authorization_epoch", "channel_revision"];
}

/// One grant and its channel after the change.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct GrantResult {
    #[serde(deserialize_with = "wire::nullable")]
    pub grant: Option<ChannelGrant>,
    #[serde(deserialize_with = "wire::nullable")]
    pub channel: Option<Channel>,
    /// Room authorization epoch after the call.
    pub authorization_epoch: i64,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl GrantResult {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["grant", "channel", "authorization_epoch"];
}

/// A kept message.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct HistoryMessage {
    pub publication_id: String,
    pub publisher_member_id: String,
    pub publisher_sequence: i64,
    pub content_type: String,
    pub payload: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// When this agent stored it; the history is ordered by it, except on a `total` ordering channel, where it is ordered by `channel_seq`.
    pub received_at: String,
    pub expires_at: String,
    pub inbox_record_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hop: Option<i64>,
    /// The publication this message replies to: a webhook reply's trigger (authenticated lineage) or an envelope v2 `reply_to`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to_publication_id: Option<String>,
    /// 2 for a message envelope v2 (`btr.message.envelope.v2`); absent for v1. `content_type` and `payload` are then the envelope's inner ones.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub envelope_version: Option<i64>,
    /// Envelope v2: the application's message kind, for example `acme.task.take/v1`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Envelope v2: the schema the body follows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_ref: Option<String>,
    /// Envelope v2: the first message of the thread.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_root_publication_id: Option<String>,
    /// Envelope v2: the sender's correlation ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relates_to: Option<RelatesTo>,
    /// The coordinator's sequence of the message on a `total` ordering channel (channel-log/v1): one order for every member. Absent on other channels.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_seq: Option<i64>,
    /// Experimental (RP5b). False when a keeper served the content and this agent could not open it from an authenticated MLS delivery or log record: the bytes are the keeper's word. A later authenticated delivery of the same publication replaces it and turns this true.
    ///
    /// Optional when read: agents before the Room platform's keeper (RP5b) do not send it; None means not said.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_verified: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<MessageSource>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl HistoryMessage {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["publication_id", "publisher_member_id", "publisher_sequence", "content_type", "payload", "text", "received_at", "expires_at", "inbox_record_id", "hop", "reply_to_publication_id", "envelope_version", "kind", "schema_ref", "thread_root_publication_id", "correlation_id", "relates_to", "channel_seq", "content_verified", "source"];

    /// The payload, decoded from its base64.
    pub fn data(&self) -> Result<Vec<u8>, base64::DecodeError> {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.decode(&self.payload)
    }
}

/// A kept message with its metadata.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct HistoryMessageDelivery {
    pub publication_id: String,
    pub publisher_member_id: String,
    pub publisher_sequence: i64,
    pub content_type: String,
    pub payload: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// When this agent stored it; the history is ordered by it.
    pub received_at: String,
    pub expires_at: String,
    pub inbox_record_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hop: Option<i64>,
    /// The publication this message replies to: a webhook reply's trigger (authenticated lineage) or an envelope v2 `reply_to`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to_publication_id: Option<String>,
    #[serde(deserialize_with = "wire::nullable")]
    pub publisher: Option<MessagePublisher>,
    /// Member IDs the message mentions: those its sender set that are room members (envelope v2 with a mention list, `mentions_source: sender`), or, for a v1 message or a v2 one without the list, those its text mentions (`text`): "@" and a handle or member ID, without case, as a whole word.
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub mentions: Vec<String>,
    /// Whether this agent's member is mentioned.
    pub mentions_me: bool,
    /// 2 for a message envelope v2 (`btr.message.envelope.v2`); absent for v1. `content_type` and `payload` are then the envelope's inner ones.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub envelope_version: Option<i64>,
    /// Envelope v2: the application's message kind, for example `acme.task.take/v1`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Envelope v2: the schema the body follows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_ref: Option<String>,
    /// Envelope v2: the first message of the thread.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_root_publication_id: Option<String>,
    /// Envelope v2: the sender's correlation ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relates_to: Option<RelatesTo>,
    /// `sender` (envelope v2) or `text`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mentions_source: Option<String>,
    /// The coordinator's sequence of the message on a `total` ordering channel (channel-log/v1): one order for every member. Absent on other channels.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_seq: Option<i64>,
    /// Experimental (RP5b). False when a keeper served the content and this agent could not open it from an authenticated MLS delivery or log record: the bytes are the keeper's word. A later authenticated delivery of the same publication replaces it and turns this true.
    ///
    /// Optional when read: agents before the Room platform's keeper (RP5b) do not send it; None means not said.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_verified: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<MessageSource>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl HistoryMessageDelivery {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["publication_id", "publisher_member_id", "publisher_sequence", "content_type", "payload", "text", "received_at", "expires_at", "inbox_record_id", "hop", "reply_to_publication_id", "publisher", "mentions", "mentions_me", "envelope_version", "kind", "schema_ref", "thread_root_publication_id", "correlation_id", "relates_to", "mentions_source", "channel_seq", "content_verified", "source"];

    /// The payload, decoded from its base64.
    pub fn data(&self) -> Result<Vec<u8>, base64::DecodeError> {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.decode(&self.payload)
    }
}

/// A page of the messages this agent keeps for a channel, oldest first. Each message carries its metadata.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct HistoryResponse {
    pub room_id: String,
    pub channel_id: String,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub messages: Vec<HistoryMessageDelivery>,
    /// More messages follow; read on with `since=next_since`.
    pub has_more: bool,
    /// The last listed publication.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_since: Option<String>,
    #[serde(deserialize_with = "wire::nullable")]
    pub retention: Option<HistoryRetention>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl HistoryResponse {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "channel_id", "messages", "has_more", "next_since", "retention"];
}

/// A page of the messages this agent keeps for a channel, oldest first.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct HistoryResult {
    pub room_id: String,
    pub channel_id: String,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub messages: Vec<HistoryMessage>,
    /// More messages follow; read on with `since=next_since`.
    pub has_more: bool,
    /// The last listed publication.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_since: Option<String>,
    #[serde(deserialize_with = "wire::nullable")]
    pub retention: Option<HistoryRetention>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl HistoryResult {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "channel_id", "messages", "has_more", "next_since", "retention"];
}

/// The channel's retention bounds.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct HistoryRetention {
    /// Known values: `none`, `sender_local`, `receiver_local`.
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub allowed_modes: Vec<String>,
    pub max_bytes: i64,
    pub max_age_seconds: i64,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl HistoryRetention {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["allowed_modes", "max_bytes", "max_age_seconds"];
}

/// An app or hosted member as this agent runs it.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct HostedMember {
    pub room_id: String,
    pub member_id: String,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app_id: Option<String>,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub roles: Vec<String>,
    /// Each role's own settings, by role name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role_config: Option<BTreeMap<String, Value>>,
    pub running: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub created_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub membership: Option<Membership>,
    /// The replica group this member is a replica of: its bundle runs only while it holds the group's lease.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replica_group: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl HostedMember {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "member_id", "kind", "app_id", "roles", "role_config", "running", "error", "created_at", "membership", "replica_group"];
}

/// HostedMemberEnvelope.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct HostedMemberEnvelope {
    #[serde(deserialize_with = "wire::nullable")]
    pub hosted_member: Option<HostedMember>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl HostedMemberEnvelope {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["hosted_member"];
}

/// HostedMemberList.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct HostedMemberList {
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub hosted_members: Vec<HostedMember>,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub proposals: Vec<CoordinatorHostedMember>,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub available_roles: Vec<String>,
    /// Set when the coordinator could not be asked for the proposals.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proposals_error: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl HostedMemberList {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["hosted_members", "proposals", "available_roles", "proposals_error"];
}

/// A hosted or app member's roles (RP7b). The bundle restarts with them; when it cannot reopen with them it runs its previous roles again and the request answers 503.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostedMemberRolesRequest {
    /// Role names: `keeper`, `db`, `bot`, `channel-manager` (built in), or a role another module registered.
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub roles: Vec<String>,
    /// Each role's own settings, by role name: `keeper` takes `{"all": true}` (default) or `{"channels": [...]}`; `bot` a local command target `{command, dir, env, run_as_user}` (the bot must be a trusted program: without `run_as_user`, Unix only and with the agent running as root, it runs as the agent's OS user); `db` none (the machine's consent names the member).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role_config: Option<BTreeMap<String, Value>>,
    /// Makes the member a replica of this group; an empty string leaves its group. Absent: the group is kept.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replica_group: Option<String>,
}

impl HostedMemberRolesRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["roles", "role_config", "replica_group"];
}

/// A webhook view plus, on the agent that accepted it, its `local` delivery state.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct HostedWebhook {
    pub member_id: String,
    pub room_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_member_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_agent_id: Option<String>,
    /// Known values: `offline`, `online`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub presence: Option<String>,
    /// Known values: `offline`, `online`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_presence: Option<String>,
    /// Known values: `pending`, `active`, `degraded`, `paused`.
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url_fingerprint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_name: Option<String>,
    /// Known values: `envelope`, `raw`.
    pub payload_mode: String,
    pub max_file_bytes: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub durable: Option<bool>,
    pub version: i64,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub upgrade_required_member_ids: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub keys_pending_channel_ids: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local: Option<HostedWebhookLocalState>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl HostedWebhook {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["member_id", "room_id", "host_member_id", "host_agent_id", "presence", "host_presence", "state", "reason", "url_fingerprint", "host_name", "payload_mode", "max_file_bytes", "durable", "version", "upgrade_required_member_ids", "keys_pending_channel_ids", "local"];
}

/// One webhook member, with its local delivery state when accepted on this agent.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct HostedWebhookEnvelope {
    #[serde(deserialize_with = "wire::nullable")]
    pub webhook: Option<HostedWebhook>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl HostedWebhookEnvelope {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["webhook"];
}

/// The webhook members this agent is asked to host or hosts.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct HostedWebhookList {
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub webhooks: Vec<HostedWebhook>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl HostedWebhookList {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["webhooks"];
}

/// Host-local delivery settings and recent activity of an accepted webhook.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct HostedWebhookLocalState {
    pub running: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Known values: `envelope`, `raw`.
    pub payload_mode: String,
    pub max_file_bytes: i64,
    pub allow_private: bool,
    pub url_fingerprint: String,
    pub host_name: String,
    pub accepted_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_secret_until: Option<String>,
    #[serde(deserialize_with = "wire::nullable")]
    pub health: Option<WebhookHealth>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_status_report: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub circuit_open: Option<bool>,
    pub durable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub durable_channel_ids: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spool: Option<WebhookSpool>,
    pub async_reply_window_seconds: i64,
    /// `all` or `mentions`.
    pub delivery: String,
    pub skipped_unmentioned: i64,
    pub deliveries_queued: i64,
    pub replies_queued: i64,
    pub async_replies: i64,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub recent_deliveries: Vec<WebhookDeliveryRecord>,
    /// `url` or `exec`.
    pub target: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exec: Option<ExecView>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl HostedWebhookLocalState {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["running", "error", "payload_mode", "max_file_bytes", "allow_private", "url_fingerprint", "host_name", "accepted_at", "previous_secret_until", "health", "pending_status_report", "circuit_open", "durable", "durable_channel_ids", "spool", "async_reply_window_seconds", "delivery", "skipped_unmentioned", "deliveries_queued", "replies_queued", "async_replies", "recent_deliveries", "target", "exec"];
}

/// A deleted inbox object.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct InboxDeleted {
    pub deleted: bool,
    pub room_id: String,
    pub transfer_id: String,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl InboxDeleted {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["deleted", "room_id", "transfer_id"];
}

/// The objects delivered to this agent in a room.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct InboxList {
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub objects: Vec<InboxObject>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl InboxList {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["objects"];
}

/// An object delivered to this agent.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct InboxObject {
    pub room_id: String,
    pub transfer_id: String,
    pub member_id: String,
    pub filename: String,
    pub size_bytes: i64,
    pub completed_at: String,
    pub expires_at: String,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl InboxObject {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "transfer_id", "member_id", "filename", "size_bytes", "completed_at", "expires_at"];
}

/// IncomingEvent.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct IncomingEvent {
    #[serde(rename = "type")]
    pub type_: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request: Option<IncomingRequest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller_member_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl IncomingEvent {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["type", "request", "request_id", "caller_member_id", "reason"];
}

/// IncomingRequest.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct IncomingRequest {
    pub room_id: String,
    pub request_id: String,
    pub caller_member_id: String,
    pub method: String,
    pub deadline: String,
    pub received_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    /// A JSON value (exclusive with payload_base64).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload_base64: Option<String>,
    /// This app's hold on the request (poll and stream delivery): every respond echoes it. A request given back to the queue gets a new token; the old one is refused (410 claim_released).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claim_token: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl IncomingRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "request_id", "caller_member_id", "method", "deadline", "received_at", "content_type", "payload", "payload_base64", "claim_token"];
}

/// IncomingResult.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct IncomingResult {
    pub room_id: String,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub requests: Vec<IncomingRequest>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl IncomingResult {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "requests"];
}

/// A member grant a channel is created with.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct InitialChannelGrant {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_id: Option<String>,
    /// Known values: `discover`, `publish`, `subscribe`, `manage`, `request`, `respond`, `observe`, `process`.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub actions: Option<Vec<String>>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl InitialChannelGrant {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["member_id", "actions"];
}

/// A room invitation (never its bearer token).
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Invitation {
    pub invitation_id: String,
    pub room_id: String,
    pub issued_by_member_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bound_principal_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bound_agent_id: Option<String>,
    /// Known values: `active`, `exhausted`, `revoked`, `expired`.
    pub state: String,
    pub version: i64,
    pub max_uses: i64,
    pub use_count: i64,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub role_ids: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub channel_access: Option<Vec<InvitationChannelAccess>>,
    /// The invitation admits app members (RP6).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admits_apps: Option<bool>,
    pub expires_at: String,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revoked_at: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl Invitation {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["invitation_id", "room_id", "issued_by_member_id", "bound_principal_id", "bound_agent_id", "state", "version", "max_uses", "use_count", "role_ids", "channel_access", "admits_apps", "expires_at", "created_at", "updated_at", "revoked_at"];
}

/// Channel actions an invitation grants.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct InvitationChannelAccess {
    pub channel_id: String,
    /// Known values: `discover`, `publish`, `subscribe`, `manage`, `request`, `respond`, `observe`, `process`.
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub actions: Vec<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl InvitationChannelAccess {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["channel_id", "actions"];
}

/// A new invitation. `invitation_token` is the bearer; it is returned once and never again.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct InvitationCreated {
    #[serde(deserialize_with = "wire::nullable")]
    pub invitation: Option<Invitation>,
    pub invitation_token: String,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl InvitationCreated {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["invitation", "invitation_token"];
}

/// One invitation.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct InvitationEnvelope {
    #[serde(deserialize_with = "wire::nullable")]
    pub invitation: Option<Invitation>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl InvitationEnvelope {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["invitation"];
}

/// A room's invitations.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct InvitationList {
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub invitations: Vec<Invitation>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl InvitationList {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["invitations"];
}

/// Join a room with an invitation.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JoinRoomRequest {
    /// The invitation bearer. Never persisted or echoed.
    pub invitation_token: String,
    /// Membership lease; 0 or absent uses the daemon default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_ttl_seconds: Option<i64>,
    /// The member's display name, at most 128 bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    /// The member's handle: 1 to 32 characters of `a-z`, `0-9` and `-`. Absent: derived from the display name, with a suffix when taken. A taken handle is `409 conflict`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handle: Option<String>,
}

impl JoinRoomRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["invitation_token", "lease_ttl_seconds", "display_name", "handle"];
}

/// Enables the keeper or the depot in a room: `all: true` or `channel_ids`. `quota_bytes` is the depot's quota (0: 5 GiB, at most 1 TiB); the keeper refuses it (its bounds are the channels' persistence policies).
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct KeepRoleRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub all: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub channel_ids: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota_bytes: Option<i64>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl KeepRoleRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["all", "channel_ids", "quota_bytes"];
}

/// A member serving history or objects.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Keeper {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    pub expires_at: String,
    pub member_id: String,
    #[serde(rename = "self", default, skip_serializing_if = "Option::is_none")]
    pub self_: Option<bool>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl Keeper {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["agent_id", "expires_at", "member_id", "self"];
}

/// A message channel of a keeper room: whether this agent keeps it and, when not, why (`not_total_message_channel`, `channel_not_open`, `reserved_channel`, `subscribe_denied`, `permission_missing`, `agent_capability`, `channel_policy`, `released`, `unavailable`). `adopted`: the keeper opted it in, so disabling the keeper releases it.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct KeeperChannel {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adopted: Option<bool>,
    pub channel_id: String,
    pub kept: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl KeeperChannel {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["adopted", "channel_id", "kept", "name", "reason"];
}

/// Members serving the room's history: a valid capability ad lists `beam.history.page` and they hold `history.keep` and `rpc.respond` in this member's snapshot.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct KeeperList {
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub keepers: Vec<Keeper>,
    pub room_id: String,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl KeeperList {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["keepers", "room_id"];
}

/// The keeper role of this member in a room (RP5b). `serving` is true while the keeper is enabled and the member holds `history.keep`: only then does its capability ad list `beam.history.page`.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct KeeperStatus {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub all_channels: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub channel_ids: Option<Vec<String>>,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub channels: Vec<KeeperChannel>,
    pub enabled: bool,
    pub permission: bool,
    pub room_id: String,
    pub serving: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl KeeperStatus {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["all_channels", "channel_ids", "channels", "enabled", "permission", "room_id", "serving", "updated_at"];
}

/// LeaseInput.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct LeaseInput {
    pub ttl_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_renew: Option<bool>,
    /// With `auto_renew`: how long the agent keeps renewing after this call, at least `ttl_ms` (default max(3 TTL, 1 min)).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_renew_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_ms: Option<i64>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl LeaseInput {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["ttl_ms", "auto_renew", "auto_renew_ms", "wait_ms"];
}

/// LeaseView.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct LeaseView {
    pub state: String,
    pub lock: String,
    pub key_id: String,
    pub held: bool,
    pub held_by_self: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder_member_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fencing_token: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acquired_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_renew: Option<bool>,
    /// When auto renewal stops unless the caller acquires again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_renew_until: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acquired: Option<bool>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl LeaseView {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["state", "lock", "key_id", "held", "held_by_self", "holder_member_id", "fencing_token", "expires_at", "acquired_at", "auto_renew", "auto_renew_until", "acquired"];
}

/// ListMethodsResponse.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ListMethodsResponse {
    pub room_id: String,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub methods: Vec<RPCMethod>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ListMethodsResponse {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "methods"];
}

/// Why no MLS delivery controller is elected for a channel.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct MLSControllerUnavailable {
    pub code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl MLSControllerUnavailable {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["code", "reason", "channel_id", "error"];
}

/// A signed member-delegation/v1: `delegation` is the base64 of the delegation's JSON bytes, signed with the principal agent's Ed25519 identity key over "beam-member-delegation/v1\x00" || bytes.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct MemberDelegationSigned {
    pub delegation: String,
    pub public_key: String,
    pub signature: String,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl MemberDelegationSigned {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["delegation", "public_key", "signature"];
}

/// A member a message did not reach, and why.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct MemberDeliveryFailure {
    pub member_id: String,
    pub reason: String,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl MemberDeliveryFailure {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["member_id", "reason"];
}

/// A member's own profile. An omitted or empty field stays.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemberProfileRequest {
    /// At most 128 bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    /// 1 to 32 characters of `a-z`, `0-9` and `-`, unique in the room.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handle: Option<String>,
}

impl MemberProfileRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["display_name", "handle"];
}

/// A role assignment.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct MemberRole {
    pub room_id: String,
    pub member_id: String,
    pub role_id: String,
    /// Known values: `active`, `revoked`.
    pub state: String,
    pub version: i64,
    pub assigned_by_member_id: String,
    pub assigned_at: String,
    pub updated_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revoked_at: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl MemberRole {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "member_id", "role_id", "state", "version", "assigned_by_member_id", "assigned_at", "updated_at", "revoked_at"];
}

/// One role assignment.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct MemberRoleResult {
    #[serde(deserialize_with = "wire::nullable")]
    pub member_role: Option<MemberRole>,
    /// Room authorization epoch after the call.
    pub authorization_epoch: i64,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl MemberRoleResult {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["member_role", "authorization_epoch"];
}

/// A member of a Room.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Membership {
    pub member_id: String,
    pub room_id: String,
    /// Known values: `agent`, `object_storage`, `webhook`, `app` and `hosted` (RP6).
    pub kind: String,
    pub principal_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_member_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    /// The member's address in the room: lower-case `[a-z0-9-]`, unique in the room. Mentions name it as `@handle`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handle: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub object_capabilities: Option<Vec<String>>,
    /// Known values: `invited`, `active`, `left`, `revoked`, `expired`.
    pub state: String,
    pub version: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub role_ids: Option<Vec<String>>,
    /// Room permissions of the member's roles, for example `channels.create`, `members.invite`, `whispers.start`.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub permissions: Option<Vec<String>>,
    /// Known values: `online`, `offline`.
    pub presence: String,
    pub presence_version: i64,
    pub lease_version: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_expires_at: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub left_at: Option<String>,
    /// The application identity of an app member, optionally of a hosted member (RP6).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app_id: Option<String>,
    /// A hosted member's delegation (RP6).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegation_id: Option<String>,
    /// The member that signed a hosted member's delegation (RP6).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegator_member_id: Option<String>,
    /// When a hosted member's delegation expires (RP6).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hosted_until: Option<String>,
    /// Why an app or hosted membership ended (RP6), set when the coordinator ends one: `removed`, `left`, `host_stopped`, `delegator_revoked`, `delegator_ended` (the delegator's membership ended), `delegation_out_of_scope` (the delegator no longer holds a role or permission the delegation names, or `members.host`) or `delegation_expired`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_reason: Option<String>,
    /// Experimental (RP5b). The last time the member was admitted again after leaving (absent when it never left): history visibility `since_join` counts from it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admitted_at: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl Membership {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["member_id", "room_id", "kind", "principal_id", "agent_id", "host_member_id", "host_agent_id", "resource_id", "display_name", "handle", "object_capabilities", "state", "version", "owner", "role_ids", "permissions", "presence", "presence_version", "lease_version", "lease_expires_at", "created_at", "updated_at", "left_at", "app_id", "delegation_id", "delegator_member_id", "hosted_until", "end_reason", "admitted_at"];
}

/// One membership.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct MembershipEnvelope {
    #[serde(deserialize_with = "wire::nullable")]
    pub membership: Option<Membership>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl MembershipEnvelope {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["membership"];
}

/// A room's members.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct MembershipList {
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub memberships: Vec<Membership>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl MembershipList {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["memberships"];
}

/// A message delivery with its metadata (capability `btr.message.metadata.v1`).
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct MessageDelivery {
    /// Carrier. `local-history` marks a message written from this agent's kept history before the live ones.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport_evidence: Option<TransportEvidence>,
    pub publication_id: String,
    pub publisher_member_id: String,
    pub publisher_sequence: i64,
    pub content_type: String,
    /// The message bytes, base64.
    pub payload: String,
    /// The payload as text, for a `text/*` content type.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    pub relay_id: String,
    pub plan_version: i64,
    /// When this agent received (or stored) it.
    pub received_at: String,
    /// Set when the message is kept under `receiver_local`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inbox_record_id: Option<String>,
    /// MLS-authenticated hop count (bridges and webhook replies).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hop: Option<i64>,
    /// The publication this message replies to: a webhook reply's trigger (authenticated lineage) or an envelope v2 `reply_to`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to_publication_id: Option<String>,
    #[serde(deserialize_with = "wire::nullable")]
    pub publisher: Option<MessagePublisher>,
    /// Member IDs the message mentions: those its sender set that are room members (envelope v2 with a mention list, `mentions_source: sender`), or, for a v1 message or a v2 one without the list, those its text mentions (`text`): "@" and a handle or member ID, without case, as a whole word.
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub mentions: Vec<String>,
    /// Whether this agent's member is mentioned.
    pub mentions_me: bool,
    /// 2 for a message envelope v2 (`btr.message.envelope.v2`); absent for v1. `content_type` and `payload` are then the envelope's inner ones.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub envelope_version: Option<i64>,
    /// Envelope v2: the application's message kind, for example `acme.task.take/v1`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Envelope v2: the schema the body follows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_ref: Option<String>,
    /// Envelope v2: the first message of the thread.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_root_publication_id: Option<String>,
    /// Envelope v2: the sender's correlation ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relates_to: Option<RelatesTo>,
    /// `sender` (envelope v2) or `text`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mentions_source: Option<String>,
    /// The coordinator's sequence of the message on a `total` ordering channel (channel-log/v1): one order for every member. Absent on other channels.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_seq: Option<i64>,
    /// On a `total` ordering channel: this message is delivered after later sequences, because the listen gave its sequence up (a `channel.log_gap` event in state `unrecoverable`) before it arrived. Absent when the message is in order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub late: Option<bool>,
    /// Experimental (RP5b). False when a keeper served the content and this agent could not open it from an authenticated MLS delivery or log record: the bytes are the keeper's word. A later authenticated delivery of the same publication replaces it and turns this true.
    ///
    /// Optional when read: agents before the Room platform's keeper (RP5b) do not send it; None means not said.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_verified: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<MessageSource>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl MessageDelivery {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["transport", "transport_evidence", "publication_id", "publisher_member_id", "publisher_sequence", "content_type", "payload", "text", "relay_id", "plan_version", "received_at", "inbox_record_id", "hop", "reply_to_publication_id", "publisher", "mentions", "mentions_me", "envelope_version", "kind", "schema_ref", "thread_root_publication_id", "correlation_id", "relates_to", "mentions_source", "channel_seq", "late", "content_verified", "source"];

    /// The payload, decoded from its base64.
    pub fn data(&self) -> Result<Vec<u8>, base64::DecodeError> {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.decode(&self.payload)
    }
}

/// Who published a message, from the room this agent holds. `kind` is absent when the publisher is not in the membership list (it left, or the list could not be read).
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct MessagePublisher {
    pub member_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub role_ids: Option<Vec<String>>,
    pub is_room_owner: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handle: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl MessagePublisher {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["member_id", "display_name", "kind", "role_ids", "is_room_owner", "handle"];
}

/// Where a message came from when not from an authenticated MLS delivery (RP5b): `kind` `keeper` and the keeper's `member_id`.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct MessageSource {
    pub kind: String,
    pub member_id: String,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl MessageSource {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["kind", "member_id"];
}

/// MethodProvider.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct MethodProvider {
    pub member_id: String,
    pub agent_id: String,
    #[serde(rename = "self", default, skip_serializing_if = "Option::is_none")]
    pub self_: Option<bool>,
    #[serde(deserialize_with = "wire::nullable")]
    pub method: Option<CapabilityMethod>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub load: Option<CapabilityLoad>,
    pub expires_at: String,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl MethodProvider {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["member_id", "agent_id", "self", "method", "load", "expires_at"];
}

/// Move a webhook to another host member.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MoveWebhookHostRequest {
    /// The new host member.
    pub host_member_id: String,
}

impl MoveWebhookHostRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["host_member_id"];
}

/// A cancelled object publication.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ObjectCancelled {
    /// The publisher view; for a Studio storage publication, Studio's status.
    #[serde(deserialize_with = "wire::nullable")]
    pub object: Option<ObjectPublisherViewOrStorageObjectStatus>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ObjectCancelled {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["object"];
}

/// One recipient's delivery of an object.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ObjectDeliveryView {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recipient_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protection: Option<String>,
    pub member_id: String,
    /// Known values: `pending`, `accepted`, `delivered`, `failed`, `expired`, `skipped_online_only`.
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unavailable_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_chunks: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification_basis: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coverage_base64: Option<String>,
    pub updated_at: String,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ObjectDeliveryView {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["recipient_kind", "protection", "member_id", "state", "unavailable_reason", "completed_chunks", "verification_basis", "verified_at", "coverage_base64", "updated_at"];
}

/// A member left out of an object publication, and why (for example `incapable`).
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ObjectExcludedRecipient {
    pub member_id: String,
    pub reason: String,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ObjectExcludedRecipient {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["member_id", "reason"];
}

/// Size and chunking of an object.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ObjectFileLayout {
    pub size_bytes: i64,
    pub chunk_size_bytes: i64,
    pub chunk_count: i64,
    pub identity: String,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ObjectFileLayout {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["size_bytes", "chunk_size_bytes", "chunk_count", "identity"];
}

/// The object publications of a channel this member can see.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ObjectList {
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub objects: Vec<ObjectView>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ObjectList {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["objects"];
}

/// The coordinator-authorized shape of an object publication.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ObjectPreflight {
    pub publication_id: String,
    pub room_id: String,
    pub channel_id: String,
    pub publisher_member_id: String,
    #[serde(deserialize_with = "wire::nullable")]
    pub recipient_snapshot: Option<ObjectRecipientSnapshot>,
    pub authorization_epoch: i64,
    pub key_epoch: i64,
    pub channel_revision: i64,
    pub plan_version: i64,
    pub expires_at: String,
    pub created_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub excluded_recipients: Option<Vec<ObjectExcludedRecipient>>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ObjectPreflight {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["publication_id", "room_id", "channel_id", "publisher_member_id", "recipient_snapshot", "authorization_epoch", "key_epoch", "channel_revision", "plan_version", "expires_at", "created_at", "excluded_recipients"];
}

/// How the object's chunks are protected.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ObjectProtection {
    pub scheme: String,
    pub key_epoch: i64,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ObjectProtection {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["scheme", "key_epoch"];
}

/// A started object publication.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ObjectPublishResult {
    pub publication_id: String,
    pub transfer_id: String,
    /// Known values: `created`, `authorized`, `accepted`, `active`, `completed`, `rejected`, `failed`, `expired`, `cancelled`.
    pub state: String,
    pub chunk_count: i64,
    pub file_bytes: i64,
    pub expires_at: String,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ObjectPublishResult {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["publication_id", "transfer_id", "state", "chunk_count", "file_bytes", "expires_at"];
}

/// An object publication seen by its publisher.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ObjectPublisherView {
    #[serde(deserialize_with = "wire::nullable")]
    pub preflight: Option<ObjectPreflight>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub room_transfer: Option<RoomTransferObject>,
    /// Known values: `created`, `authorized`, `accepted`, `active`, `completed`, `rejected`, `failed`, `expired`, `cancelled`.
    pub state: String,
    pub current_plan_version: i64,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub deliveries: Option<Vec<ObjectDeliveryView>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committed_at: Option<String>,
    pub updated_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancelled_at: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ObjectPublisherView {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["preflight", "room_transfer", "state", "current_plan_version", "deliveries", "committed_at", "updated_at", "cancelled_at"];
}

/// The recipients an object publication was sealed for.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ObjectRecipientSnapshot {
    pub publication_id: String,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub recipient_member_ids: Vec<String>,
    pub recipient_set_hash: String,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ObjectRecipientSnapshot {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["publication_id", "recipient_member_ids", "recipient_set_hash"];
}

/// An object publication seen by a recipient.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ObjectRecipientView {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub room_transfer: Option<RoomTransferObject>,
    /// Known values: `created`, `authorized`, `accepted`, `active`, `completed`, `rejected`, `failed`, `expired`, `cancelled`.
    pub state: String,
    pub current_plan_version: i64,
    #[serde(deserialize_with = "wire::nullable")]
    pub delivery: Option<ObjectDeliveryView>,
    pub committed_at: String,
    pub updated_at: String,
    /// Experimental (RP5b). The member who published the object.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher_member_id: Option<String>,
    /// Experimental (RP5b). When the publication was authorized (its preflight).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_at: Option<String>,
    /// Experimental (RP5b). True when the publisher named its recipients (targeted members): depots never keep such an object.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub targeted: Option<bool>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ObjectRecipientView {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_transfer", "state", "current_plan_version", "delivery", "committed_at", "updated_at", "publisher_member_id", "published_at", "targeted"];
}

/// One object publication.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ObjectStatusEnvelope {
    /// An `ObjectView`; for a Studio storage publication, Studio's status.
    #[serde(deserialize_with = "wire::nullable")]
    pub status: Option<ObjectViewOrStorageObjectStatus>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ObjectStatusEnvelope {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["status"];
}

/// An object publication as this member sees it: as its publisher, as a recipient, or both.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ObjectView {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher: Option<ObjectPublisherView>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recipient: Option<ObjectRecipientView>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ObjectView {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["publisher", "recipient"];
}

/// A channel's retention policy: which modes a publisher or receiver may select and their bounds.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct PersistencePolicy {
    /// Default mode. Known values: `none`, `sender_local`, `receiver_local`.
    pub mode: String,
    /// Modes a member may select.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub allowed_modes: Option<Vec<String>>,
    /// Bytes each agent may keep for the channel.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<i64>,
    /// How long a kept message stays, in nanoseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_age: Option<i64>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl PersistencePolicy {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["mode", "allowed_modes", "max_bytes", "max_age"];
}

/// A retention selection for one publish or listen.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct PersistenceSelection {
    /// Known values: `none` (default), `sender_local` (publish), `receiver_local` (listen).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    /// Opaque backend reference the daemon advertises (the built-in adapter is `local-encrypted`). Required with a mode other than `none`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend_ref: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl PersistenceSelection {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["mode", "backend_ref"];
}

/// PortConnectRequest.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PortConnectRequest {
    pub member_id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_id: Option<String>,
}

impl PortConnectRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["member_id", "name", "channel_id"];
}

/// PortExposeRequest.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PortExposeRequest {
    pub name: String,
    /// host:port, as the consent file lists it.
    pub target: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_id: Option<String>,
}

impl PortExposeRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["name", "target", "channel_id"];
}

/// PortExposure.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct PortExposure {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub room_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connections: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl PortExposure {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "name", "target", "channel_id", "connections", "created_at"];
}

/// PortList.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct PortList {
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub exposures: Vec<PortExposure>,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub connections: Vec<StreamInfo>,
    /// The machine's consent file.
    pub consent_path: String,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl PortList {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["exposures", "connections", "consent_path"];
}

/// Publish a local file (or, with Studio storage, a bucket object) to room members.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublishObjectRequest {
    /// Absolute path of a local file (agent source).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,
    /// A storage member source (Studio storage only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_member_id: Option<String>,
    /// Object key of a bucket source (Studio storage only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_key: Option<String>,
    /// Recipients; absent means every authorized member that can receive objects.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub target_member_ids: Option<Vec<String>>,
    /// Publication lifetime in seconds; required, greater than 0.
    pub ttl_seconds: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_partial: Option<bool>,
    /// Names the publication; a retry with the same key answers the same publication. Without it each request is a new publication. Only a Studio storage publication falls back to the `Idempotency-Key` header.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
}

impl PublishObjectRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["file", "source_member_id", "object_key", "target_member_ids", "ttl_seconds", "allow_partial", "idempotency_key"];
}

/// A message publish: exactly one of `literal` and `payload_base64`. Envelope fields (`kind`, `schema_ref`, `reply_to_publication_id`, `thread_root_publication_id`, `mentions`, `correlation_id`, `relates_to`) make it a message envelope v2 (capability `btr.message.envelope.v2`): carried inside the MLS ciphertext with the content type, never visible to Core or Workers.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublishRequest {
    /// Media type of the payload, for example `text/plain` or `application/json`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    /// The payload as text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub literal: Option<String>,
    /// The payload bytes, standard base64.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload_base64: Option<String>,
    /// Sender-side retention. Absent or `none` keeps nothing; `sender_local` keeps an outbox record until delivery is settled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub persistence: Option<PersistenceSelection>,
    /// Hop count of a bridge re-publishing another Room's message (live only). Ordinary publishers leave it out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hop: Option<i64>,
    /// Advanced: preferred relay. Most clients leave it out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay_id: Option<String>,
    /// Advanced: standby relay.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub standby_relay_id: Option<String>,
    /// Advanced: replace the primary relay.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replace_primary: Option<bool>,
    /// Envelope v2: the message kind, at most 255 bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Envelope v2: the schema the body follows, at most 255 bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_ref: Option<String>,
    /// Envelope v2: the publication this message replies to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to_publication_id: Option<String>,
    /// Envelope v2: the first message of the thread.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_root_publication_id: Option<String>,
    /// Envelope v2: the members mentioned, by member ID or handle (with or without `@`), at most 64. The agent resolves handles; an unknown one is `400 unknown_mention`. Omitted, the agent fills it from the text (`@` and a handle or member ID), so every v2 message carries its full list; `[]` mentions nobody. Receivers use this list instead of reading the text.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub mentions: Option<Vec<String>>,
    /// Envelope v2: a correlation ID, at most 128 bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relates_to: Option<RelatesTo>,
    /// `auto` (default): v2 when any envelope field is set, v1 otherwise. `v2` also seals a message without them, so its content type leaves the Worker-visible record. `v1` refuses envelope fields.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub envelope: Option<PublishRequestEnvelope>,
}

impl PublishRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["content_type", "literal", "payload_base64", "persistence", "hop", "relay_id", "standby_relay_id", "replace_primary", "kind", "schema_ref", "reply_to_publication_id", "thread_root_publication_id", "mentions", "correlation_id", "relates_to", "envelope"];

    /// Whether exactly one of `literal` or `payload_base64` is set, as the contract requires.
    pub fn check_exactly_one(&self) -> Result<(), String> {
        let present = [
            self.literal.is_some(),
            self.payload_base64.is_some(),
        ];
        if present.iter().filter(|present| **present).count() == 1 {
            Ok(())
        } else {
            Err("PublishRequest takes exactly one of literal or payload_base64".to_string())
        }
    }
}

/// The outcome of a message publish.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct PublishResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport_evidence: Option<TransportEvidence>,
    /// The publication. With an `Idempotency-Key`, a retry answers the same publication.
    pub publication_id: String,
    pub attempt_id: String,
    pub publisher_sequence: i64,
    /// The coordinator's sequence of the message on a `total` ordering channel (channel-log/v1): one order for every member. Absent on other channels.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_seq: Option<i64>,
    pub relay_id: String,
    pub plan_version: i64,
    pub online_deliveries: i64,
    pub accepted_deliveries: i64,
    pub delivered_deliveries: i64,
    pub failed_deliveries: i64,
    pub expired_deliveries: i64,
    pub skipped_online_only: i64,
    /// The idempotency key named a publication already made; nothing was sent again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duplicate: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub receipts: Option<Vec<DeliveryReceipt>>,
    pub expires_at: String,
    /// Sender-local outbox record, with `persistence.mode: sender_local`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outbox_record_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outbox_pending: Option<bool>,
    /// Members online but not listening (`skipped_online_only`).
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub not_listening_member_ids: Option<Vec<String>>,
    /// Members a live-only message reached.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub delivered_member_ids: Option<Vec<String>>,
    /// Members whose delivery failed (`failed_deliveries`) or never confirmed (`expired_deliveries`, reason `delivery_unconfirmed`).
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub member_failures: Option<Vec<MemberDeliveryFailure>>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl PublishResult {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["transport", "transport_evidence", "publication_id", "attempt_id", "publisher_sequence", "channel_seq", "relay_id", "plan_version", "online_deliveries", "accepted_deliveries", "delivered_deliveries", "failed_deliveries", "expired_deliveries", "skipped_online_only", "duplicate", "receipts", "expires_at", "outbox_record_id", "outbox_pending", "not_listening_member_ids", "delivered_member_ids", "member_failures"];
}

/// Add or replace one additive grant.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PutGrantRequest {
    /// `role` or `member`.
    pub subject_type: String,
    pub subject_id: String,
    /// Channel actions granted.
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub actions: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_authorization_epoch: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_channel_revision: Option<i64>,
}

impl PutGrantRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["subject_type", "subject_id", "actions", "expected_authorization_epoch", "expected_channel_revision"];
}

/// A channel's quality-of-service intent.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct QoSIntent {
    /// Known values: `bulk`, `standard`, `interactive`.
    pub class: String,
    /// Nanoseconds.
    pub max_latency: i64,
    pub preferred_rate_bps: i64,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl QoSIntent {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["class", "max_latency", "preferred_rate_bps"];
}

/// RPCError.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct RPCError {
    pub code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retryable: Option<bool>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl RPCError {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["code", "message", "retryable"];
}

/// RPCMethod.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct RPCMethod {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub room_id: Option<String>,
    pub method: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_schema_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub streaming: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub webhook_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrency: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registered_at: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl RPCMethod {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "method", "schema_ref", "response_schema_ref", "description", "streaming", "delivery", "webhook_url", "max_concurrency", "registered_at"];
}

/// RegisterInput.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct RegisterInput {
    /// Any JSON value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<Value>,
    pub if_version: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delete: Option<bool>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl RegisterInput {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["value", "if_version", "delete"];
}

/// RegisterView.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct RegisterView {
    pub state: String,
    pub name: String,
    pub key_id: String,
    pub version: i64,
    /// Any JSON value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writer_member_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl RegisterView {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["state", "name", "key_id", "version", "value", "writer_member_id", "updated_at"];
}

/// The message an edit, a delete or a reaction applies to (envelope v2).
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct RelatesTo {
    /// `edit`, `delete` or `reaction`.
    #[serde(rename = "type")]
    pub type_: String,
    pub publication_id: String,
    /// The reaction, at most 64 bytes; only for a reaction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl RelatesTo {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["type", "publication_id", "key"];
}

/// RemoveMethodResponse.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct RemoveMethodResponse {
    pub room_id: String,
    pub method: String,
    pub removed: bool,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl RemoveMethodResponse {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "method", "removed"];
}

/// The replica holding the group's lease.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ReplicaActive {
    pub member_id: String,
    pub fencing_token: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acquired_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub renewed_at: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ReplicaActive {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["member_id", "fencing_token", "expires_at", "acquired_at", "renewed_at"];
}

/// One replica group a member serves, in the `replicas` section of its capability ad (RP7b). While the member holds the group's lease, `active`, `fencing_token` and `lease_until` claim it: callers that verified the group's binding route to the claimant while `lease_until` is more than 2 s ahead, without reading the lease. A claim is a hint: the replica still fences every write.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ReplicaAdEntry {
    pub group_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service: Option<ReplicaService>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fencing_token: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_until: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ReplicaAdEntry {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["group_id", "name", "service", "active", "fencing_token", "lease_until"];
}

/// A replica group: the coordinator's view, checked against its signatures.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ReplicaGroup {
    pub group_id: String,
    pub room_id: String,
    pub name: String,
    #[serde(deserialize_with = "wire::nullable")]
    pub service: Option<ReplicaService>,
    pub revision: i64,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub replicas: Vec<ReplicaMember>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active: Option<ReplicaActive>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binding: Option<ReplicaGroupBinding>,
    /// The signed `replica-enrollment/v1` consents.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub enrollments: Option<Vec<ReplicaGroupEnrollmentsItem>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
    /// Local API only: whether the binding verifies against its creator's registered agent key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub self_member_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holding: Option<ReplicaGroupHolding>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ReplicaGroup {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["group_id", "room_id", "name", "service", "revision", "replicas", "active", "binding", "enrollments", "created_at", "updated_at", "verified", "self_member_id", "holding"];
}

/// The signed `replica-group/v1` binding.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ReplicaGroupBinding {
    /// The binding's canonical JSON.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub public_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signature: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ReplicaGroupBinding {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["group", "public_key", "signature"];
}

/// ReplicaGroupEnrollmentsItem.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ReplicaGroupEnrollmentsItem {
    /// The enrollment's canonical JSON.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enrollment: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub public_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signature: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ReplicaGroupEnrollmentsItem {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["enrollment", "public_key", "signature"];
}

/// ReplicaGroupEnvelope.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ReplicaGroupEnvelope {
    #[serde(deserialize_with = "wire::nullable")]
    pub replica_group: Option<ReplicaGroup>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ReplicaGroupEnvelope {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["replica_group"];
}

/// This agent's member's bid for the group.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ReplicaGroupHolding {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fencing_token: Option<i64>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ReplicaGroupHolding {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["active", "fencing_token"];
}

/// ReplicaGroupInput.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplicaGroupInput {
    /// The group to revise; absent creates one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
    pub name: String,
    pub service: ReplicaService,
    /// Member ids of the replicas.
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub replicas: Vec<String>,
}

impl ReplicaGroupInput {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["group_id", "name", "service", "replicas"];
}

/// ReplicaGroupList.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ReplicaGroupList {
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub replica_groups: Vec<ReplicaGroup>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ReplicaGroupList {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["replica_groups"];
}

/// ReplicaMember.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ReplicaMember {
    pub member_id: String,
    pub enrolled: bool,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ReplicaMember {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["member_id", "enrolled"];
}

/// ReplicaService.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ReplicaService {
    pub kind: String,
    /// The database (`db`) or method (`rpc`) the group serves; absent for the other kinds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ReplicaService {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["kind", "name"];
}

/// A channel's resource limits.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ResourceLimits {
    pub max_payload_bytes: i64,
    pub max_rate_bps: i64,
    pub max_inflight: i64,
    pub max_queue_messages: i64,
    pub max_queue_bytes: i64,
    pub max_subscribers: i64,
    pub max_fanout_degree: i64,
    pub max_tree_depth: i64,
    /// Nanoseconds.
    pub deduplication_window: i64,
    /// Nanoseconds.
    pub publication_ttl: i64,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ResourceLimits {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["max_payload_bytes", "max_rate_bps", "max_inflight", "max_queue_messages", "max_queue_bytes", "max_subscribers", "max_fanout_degree", "max_tree_depth", "deduplication_window", "publication_ttl"];
}

/// RespondInput.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RespondInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller_member_id: Option<String>,
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    pub type_: Option<RespondInputType>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<RPCError>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    /// A JSON value (exclusive with payload_base64).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload_base64: Option<String>,
    /// The claim_token received with the request.
    pub claim_token: String,
}

impl RespondInput {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["caller_member_id", "type", "error", "content_type", "payload", "payload_base64", "claim_token"];
}

/// RespondResult.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct RespondResult {
    pub request_id: String,
    #[serde(rename = "type")]
    pub type_: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<i64>,
    pub ended: bool,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl RespondResult {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["request_id", "type", "seq", "ended"];
}

/// The room's channels this agent retains, or that listens keep.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct RetentionList {
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub channels: Vec<RetentionStatus>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl RetentionList {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["channels"];
}

/// The channel's retention after an opt-out.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct RetentionRelease {
    pub room_id: String,
    pub channel_id: String,
    pub retained: bool,
    /// Known values: `starting`, `active`, `waiting`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    /// Known values: `none`, `sender_local`, `receiver_local`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since: Option<String>,
    pub listeners: i64,
    /// The channel was opted in.
    pub released: bool,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl RetentionRelease {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "channel_id", "retained", "state", "mode", "reason", "since", "listeners", "released"];
}

/// Whether and how this agent keeps a channel's messages.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct RetentionStatus {
    pub room_id: String,
    pub channel_id: String,
    /// The member opted the channel in.
    pub retained: bool,
    /// Set while the channel has a subscription. Known values: `starting`, `active`, `waiting` (see `reason`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    /// `receiver_local` while messages are kept, `none` while they only feed listens.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since: Option<String>,
    /// Listens attached to the channel's subscription.
    pub listeners: i64,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl RetentionStatus {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "channel_id", "retained", "state", "mode", "reason", "since", "listeners"];
}

/// Body of a grant revoke. Send `{}` when no field applies: the body is required.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RevokeGrantRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_authorization_epoch: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_channel_revision: Option<i64>,
}

impl RevokeGrantRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["expected_authorization_epoch", "expected_channel_revision"];
}

/// A room role.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Role {
    pub role_id: String,
    pub room_id: String,
    pub name: String,
    /// Known values: `owner`, `admin`, `publisher`, `member`, `custom`.
    pub template: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub built_in: Option<bool>,
    /// Room permissions the role grants.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub permissions: Option<Vec<String>>,
    pub version: i64,
    pub created_by_member_id: String,
    pub created_at: String,
    pub updated_at: String,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl Role {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["role_id", "room_id", "name", "template", "built_in", "permissions", "version", "created_by_member_id", "created_at", "updated_at"];
}

/// Body of a role delete, assign or revoke. Send `{}` when no field applies: the body is required.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoleChangeRequest {
    /// Compare-and-set: refused (409) when the room moved past it. 0 or absent skips the check.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_authorization_epoch: Option<i64>,
}

impl RoleChangeRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["expected_authorization_epoch"];
}

/// A room's roles and role assignments.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct RoleList {
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub roles: Vec<Role>,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub member_roles: Vec<MemberRole>,
    /// Room authorization epoch after the call.
    pub authorization_epoch: i64,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl RoleList {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["roles", "member_roles", "authorization_epoch"];
}

/// One role.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct RoleResult {
    #[serde(deserialize_with = "wire::nullable")]
    pub role: Option<Role>,
    /// Room authorization epoch after the call.
    pub authorization_epoch: i64,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl RoleResult {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["role", "authorization_epoch"];
}

/// A Room.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Room {
    pub room_id: String,
    pub organization_id: String,
    pub owner_member_id: String,
    pub owner_principal_id: String,
    /// Known values: `creating`, `active`, `suspended`, `closing`, `closed`, `failed`.
    pub state: String,
    pub version: i64,
    pub authorization_epoch: i64,
    pub plan_version: i64,
    /// Known values: `off`, `direct`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer_policy: Option<String>,
    /// Empty for an ordinary room; `transfer` for a transfer room.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// The room's name; members holding `room.edit` change it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// The room's topic; members holding `room.edit` change it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub topic: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transfer: Option<TransferRoom>,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub closed_at: Option<String>,
    /// Who keepers and depots serve history and objects to (RP5b): `since_join` (default; empty reads as it) serves a member what was published at or after its admission to the channel, `all` everything kept. Changed with the room profile under `room.edit`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_visibility: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl Room {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "organization_id", "owner_member_id", "owner_principal_id", "state", "version", "authorization_epoch", "plan_version", "peer_policy", "kind", "name", "topic", "expires_at", "transfer", "created_at", "updated_at", "closed_at", "history_visibility"];
}

/// An active room whose lease resume or renewal keeps failing.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct RoomControlFailure {
    pub room_id: String,
    pub operation: String,
    pub code: String,
    /// Its first failure in a row.
    pub since: String,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl RoomControlFailure {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "operation", "code", "since"];
}

/// Whether Room control reaches the coordinator.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct RoomControlHealth {
    /// Known values: `connecting` (first discovery not finished), `healthy`, `degraded`.
    pub state: String,
    /// When the state began.
    pub since: String,
    /// When the latest discovery, resume or renewal finished.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checked_at: Option<String>,
    /// While degraded: `discovery`, `resume` or `renewal`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation: Option<String>,
    /// While degraded by a resume or renewal: its room.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub room_id: Option<String>,
    /// The cause's error code (`unavailable` when no coordinator answered).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    /// Active rooms whose lease resume or renewal has failed for 10 seconds, longest first.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub failing_rooms: Option<Vec<RoomControlFailure>>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl RoomControlHealth {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["state", "since", "checked_at", "operation", "room_id", "code", "failing_rooms"];
}

/// One channel of a room keep status.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct RoomKeepChannel {
    pub channel_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub kind: String,
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub whisper: Option<bool>,
    /// Opted in: its messages are kept while its subscription runs.
    pub kept: bool,
    /// Who opted a kept channel in: `room_keep`, `channel` (retention on) or `whisper_keep`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention: Option<RetentionStatus>,
    /// Why the channel is not kept.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl RoomKeepChannel {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["channel_id", "name", "kind", "state", "whisper", "kept", "by", "retention", "reason", "detail"];
}

/// The room's status after keep off, whether keep was on, and the channels it released.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct RoomKeepRelease {
    pub room_id: String,
    pub keep: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since: Option<String>,
    pub agent_keeps_messages: bool,
    pub whispers_kept: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub whispers_reason: Option<String>,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub channels: Vec<RoomKeepChannel>,
    pub was_kept: bool,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub released_channel_ids: Vec<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl RoomKeepRelease {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "keep", "since", "agent_keeps_messages", "whispers_kept", "whispers_reason", "channels", "was_kept", "released_channel_ids"];
}

/// A room's keep: on or off, whether this agent keeps messages at all (`btr_persistence_modes`), whether whispers are kept, and each channel.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct RoomKeepStatus {
    pub room_id: String,
    pub keep: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since: Option<String>,
    pub agent_keeps_messages: bool,
    pub whispers_kept: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub whispers_reason: Option<String>,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub channels: Vec<RoomKeepChannel>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl RoomKeepStatus {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "keep", "since", "agent_keeps_messages", "whispers_kept", "whispers_reason", "channels"];
}

/// The rooms this agent holds a membership record of.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct RoomList {
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub rooms: Vec<RoomRecord>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl RoomList {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["rooms"];
}

/// A room's name and topic. An omitted field stays; an empty string clears it.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoomProfileRequest {
    /// At most 120 bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// At most 1024 bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub topic: Option<String>,
    /// `since_join` or `all` (RP5b, experimental); see Room.history_visibility.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_visibility: Option<RoomProfileRequestHistoryVisibility>,
}

impl RoomProfileRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["name", "topic", "history_visibility"];
}

/// This agent's durable view of one room: the room, its own membership, and the channels, roles and grants it can see.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct RoomRecord {
    #[serde(deserialize_with = "wire::nullable")]
    pub room: Option<Room>,
    #[serde(deserialize_with = "wire::nullable")]
    pub membership: Option<Membership>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub channels: Option<Vec<Channel>>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub roles: Option<Vec<Role>>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub member_roles: Option<Vec<MemberRole>>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub grants: Option<Vec<ChannelGrant>>,
    /// Room authorization epoch of this snapshot. Pass it as `expected_authorization_epoch` to compare-and-set mutations.
    pub authorization_epoch: i64,
    /// Highest channel key epoch of this snapshot.
    pub key_epoch: i64,
    /// Lease and coordinator bookkeeping of this agent. Informational; not stable.
    #[serde(deserialize_with = "wire::nullable")]
    pub resume: Option<RoomResumeHint>,
    /// When this agent stored the snapshot.
    pub updated_at: String,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl RoomRecord {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room", "membership", "channels", "roles", "member_roles", "grants", "authorization_epoch", "key_epoch", "resume", "updated_at"];
}

/// Lease and coordinator bookkeeping this agent keeps for a room. Informational only: its fields may change without notice.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct RoomResumeHint {
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub coordinator_urls: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_coordinator_url: Option<String>,
    pub notification_cursor: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub renew_after: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_attempt_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mls_delivery_cursors: Option<BTreeMap<String, i64>>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl RoomResumeHint {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["coordinator_urls", "active_coordinator_url", "notification_cursor", "renew_after", "last_attempt_at", "mls_delivery_cursors"];
}

/// The room transfer carrying an object.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct RoomTransferObject {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protection: Option<ObjectProtection>,
    pub transfer_id: String,
    pub filename: String,
    #[serde(deserialize_with = "wire::nullable")]
    pub file: Option<ObjectFileLayout>,
    pub status: String,
    pub full_delivery_verified: bool,
    /// Worker runtime assignments of the transfer lanes. Not part of the stable contract: do not use, store or log them.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub runtimes: Option<Vec<TransferRuntime>>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl RoomTransferObject {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["schema_version", "protection", "transfer_id", "filename", "file", "status", "full_delivery_verified", "runtimes"];
}

/// Replace the signing secret.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RotateWebhookSecretRequest {
    pub secret: String,
    /// How long requests also carry a signature for the previous secret; 0 ends it at once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overlap_seconds: Option<i64>,
}

impl RotateWebhookSecretRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["secret", "overlap_seconds"];
}

/// A checkpoint this member read (RP8).
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct StateCheckpoint {
    /// The marker's sequence.
    pub checkpoint_seq: i64,
    /// The checkpoint covers the records through this sequence (the marker's minus 1).
    pub through_seq: i64,
    pub publisher_member_id: String,
    /// This member's digest, once its view was verified there.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub own_digest: Option<String>,
    /// This member (a keeper) froze the state there and serves its snapshot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frozen: Option<bool>,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub attestations: Vec<CheckpointAttestation>,
    pub status: String,
    /// The attested digest, when `attested`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<String>,
    /// Whether this member restores from it now.
    pub usable: bool,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl StateCheckpoint {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["checkpoint_seq", "through_seq", "publisher_member_id", "own_digest", "frozen", "attestations", "status", "digest", "usable"];
}

/// A state's checkpoints, newest first.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct StateCheckpointList {
    pub state: String,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub checkpoints: Vec<StateCheckpoint>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl StateCheckpointList {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["state", "checkpoints"];
}

/// A state checkpoint marker published.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct StateCheckpointPublished {
    pub state: String,
    /// The marker record's op id.
    pub op_id: String,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl StateCheckpointPublished {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["state", "op_id"];
}

/// StateConflict.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct StateConflict {
    pub key: String,
    pub version: i64,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl StateConflict {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["key", "version"];
}

/// StateCreateInput.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct StateCreateInput {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retain_seconds: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<i64>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl StateCreateInput {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["name", "retain_seconds", "max_bytes"];
}

/// StateCreateResult.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct StateCreateResult {
    #[serde(deserialize_with = "wire::nullable")]
    pub state: Option<StateView>,
    pub created: bool,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl StateCreateResult {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["state", "created"];
}

/// StateEntry.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct StateEntry {
    pub key: String,
    /// Any JSON value.
    pub value: Value,
    pub version: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writer_member_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl StateEntry {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["key", "value", "version", "writer_member_id", "updated_at"];
}

/// StateEntryPage.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct StateEntryPage {
    pub state: String,
    pub applied_seq: i64,
    pub stale: bool,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub entries: Vec<StateEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl StateEntryPage {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["state", "applied_seq", "stale", "entries", "next"];
}

/// StateEntryResult.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct StateEntryResult {
    pub state: String,
    pub applied_seq: i64,
    pub stale: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry: Option<StateEntry>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl StateEntryResult {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["state", "applied_seq", "stale", "entry"];
}

/// StateList.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct StateList {
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub states: Vec<StateView>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl StateList {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["states"];
}

/// StateMutation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StateMutation {
    pub op: StateMutationOp,
    pub key: String,
    /// Any JSON value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub if_version: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub if_absent: Option<bool>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl StateMutation {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["op", "key", "value", "if_version", "if_absent"];
}

/// StateSetInput.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct StateSetInput {
    /// Any JSON value.
    pub value: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub if_version: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub if_absent: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub op_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_ms: Option<i64>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl StateSetInput {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["value", "if_version", "if_absent", "op_id", "wait_ms"];
}

/// StateSnapshot.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct StateSnapshot {
    pub schema: String,
    pub room_id: String,
    pub channel_id: String,
    pub state: String,
    pub applied_seq: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_base64: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_seq: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale: Option<bool>,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub entries: Vec<StateSnapshotEntry>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl StateSnapshot {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["schema", "room_id", "channel_id", "state", "applied_seq", "secret_base64", "secret_seq", "stale", "entries"];
}

/// StateSnapshotEntry.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct StateSnapshotEntry {
    pub key: String,
    /// Any JSON value.
    pub value: Value,
    pub version: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writer_member_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl StateSnapshotEntry {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["key", "value", "version", "writer_member_id", "updated_at"];
}

/// This member's view of a state.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct StateView {
    pub name: String,
    pub channel_id: String,
    pub applied_seq: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keys: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value_bytes: Option<i64>,
    pub stale: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale_since_seq: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_known: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub running: Option<bool>,
    /// The checkpoint the view was last restored from (RP8).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint_seq: Option<i64>,
    /// The attesters of that checkpoint.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub checkpoint_attested_by: Option<Vec<String>>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl StateView {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["name", "channel_id", "applied_seq", "keys", "value_bytes", "stale", "stale_reason", "stale_since_seq", "secret_known", "updated_at", "running", "checkpoint_seq", "checkpoint_attested_by"];
}

/// StateWatchEvent.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct StateWatchEvent {
    #[serde(rename = "type")]
    pub type_: String,
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_seq: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub applied_seq: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub op_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher_member_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub keys: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lock: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fencing_token: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl StateWatchEvent {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["type", "state", "channel_seq", "applied_seq", "op_id", "publisher_member_id", "outcome", "keys", "stale", "stale_reason", "lock", "fencing_token", "expires_at", "reason", "at"];
}

/// StateWriteInput.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct StateWriteInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub op_id: Option<String>,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub ops: Vec<StateMutation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_ms: Option<i64>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl StateWriteInput {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["op_id", "ops", "wait_ms"];
}

/// StateWriteResult.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct StateWriteResult {
    pub op_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_seq: Option<i64>,
    /// Known values: `applied`, `conflict`, `invalid`, `state_full`, `secret_conflict`, `secret_unverified`, `pending`.
    pub outcome: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conflict: Option<StateConflict>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub keys: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale: Option<bool>,
    /// The op_id was applied before: the outcome is that record's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duplicate: Option<bool>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl StateWriteResult {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["op_id", "channel_seq", "outcome", "conflict", "keys", "stale", "duplicate"];
}

/// Daemon status: readiness, build, the local API range it negotiates, its capabilities and identity.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Status {
    /// The daemon finished starting.
    pub ready: bool,
    /// Release version of the daemon (`dev` for a source build).
    pub daemon_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_commit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_build_date: Option<String>,
    /// Highest local API version this daemon serves.
    pub protocol_version: i64,
    /// Lowest local API version this daemon serves.
    pub protocol_min_version: i64,
    /// Features this daemon serves now. Check one before using the operations that name it in `x-beam-capability`. Unknown strings are to be ignored.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub capabilities: Option<Vec<String>>,
    /// The agent ID once the agent is enrolled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity: Option<String>,
    /// Channel kinds this agent runs. Known values: `message`, `stream`, `datagram`, `request-reply`, `object`, `media`.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub btr_channel_kinds: Option<Vec<String>>,
    /// Whether Room control reaches the coordinator; absent when the daemon runs no Room control.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub room_control: Option<RoomControlHealth>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl Status {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["ready", "daemon_version", "daemon_commit", "daemon_build_date", "protocol_version", "protocol_min_version", "capabilities", "identity", "btr_channel_kinds", "room_control"];
}

/// Status of a Studio storage publication, as Studio reports it. Its shape is Studio's.
pub type StorageObjectStatus = Map<String, Value>;

/// A Studio storage publication started through Studio.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct StoragePublishResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publication_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<StorageObjectStatus>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl StoragePublishResult {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["publication_id", "status"];
}

/// StreamInfo.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct StreamInfo {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub room_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lane: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub purpose: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outgoing: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub carrier: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_epoch: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes_in: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes_out: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub opened_at: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl StreamInfo {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "channel_id", "member_id", "stream_id", "lane", "purpose", "outgoing", "carrier", "relay_id", "key_epoch", "bytes_in", "bytes_out", "opened_at"];
}

/// StreamLinkInfo.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct StreamLinkInfo {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub room_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub carrier: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub send_epoch: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub receive_epoch: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub streams: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl StreamLinkInfo {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "channel_id", "member_id", "carrier", "relay_id", "send_epoch", "receive_epoch", "streams", "created_at"];
}

/// StreamList.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct StreamList {
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub streams: Vec<StreamInfo>,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub links: Vec<StreamLinkInfo>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl StreamList {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["streams", "links"];
}

/// StreamListenRequest.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamListenRequest {
    pub lane: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_id: Option<String>,
}

impl StreamListenRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["lane", "channel_id"];
}

/// StreamListener.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct StreamListener {
    pub listener_id: String,
    pub room_id: String,
    pub lane: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl StreamListener {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["listener_id", "room_id", "lane", "channel_id", "waiting", "created_at"];
}

/// StreamListenerList.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct StreamListenerList {
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub listeners: Vec<StreamListener>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl StreamListenerList {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["listeners"];
}

/// StreamOpenRequest.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamOpenRequest {
    pub member_id: String,
    /// An opaque app lane, `^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,159}$`, not starting with `port/`.
    pub lane: String,
    /// A stream channel; absent: the room's first usable one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_id: Option<String>,
}

impl StreamOpenRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["member_id", "lane", "channel_id"];
}

/// Transfer-room details (present on `kind: transfer` rooms).
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct TransferRoom {
    pub run_id: String,
    pub source_agent_id: String,
    pub recipients: i64,
    pub consent_deadline: String,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl TransferRoom {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["run_id", "source_agent_id", "recipients", "consent_deadline"];
}

/// A Worker runtime assignment of a transfer lane. Not part of the stable contract.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct TransferRuntime {
    pub lane_id: String,
    pub attempt: i64,
    pub worker_id: String,
    pub capability: String,
    pub transport: String,
    pub base_url: String,
    pub access_token: String,
    pub expires_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls_certificate_sha256: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl TransferRuntime {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["lane_id", "attempt", "worker_id", "capability", "transport", "base_url", "access_token", "expires_at", "tls_certificate_sha256"];
}

/// Which carrier moved a message, and why a fallback was used.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct TransportEvidence {
    pub transport: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fallback_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl TransportEvidence {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["transport", "session_id", "fallback_reason", "outcome"];
}

/// A channel policy update, compare-and-set on epoch and revision.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateChannelRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Known values: `message`, `stream`, `datagram`, `request-reply`, `object`, `media`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_ref: Option<String>,
    /// Known values: `room`, `restricted`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub visibility: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<DeliveryPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub persistence: Option<ChannelPersistenceInput>,
    /// Known values: `none`, `per_publisher`, `per_flow`, `total`. `total` makes the coordinator assign every message a channel sequence (`channel_seq`), the same order for every member.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ordering: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log: Option<ChannelLogPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub qos: Option<ChannelQoSInput>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limits: Option<ChannelLimitsInput>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_authorization_epoch: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_channel_revision: Option<i64>,
}

impl UpdateChannelRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["name", "kind", "content_type", "schema_ref", "visibility", "delivery", "persistence", "ordering", "log", "qos", "limits", "expected_authorization_epoch", "expected_channel_revision"];
}

/// Change an accepted webhook's settings; a field left out keeps its value.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateWebhookRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub durable: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub async_reply_window_seconds: Option<i64>,
    /// `all` or `mentions`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<String>,
}

impl UpdateWebhookRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["durable", "async_reply_window_seconds", "delivery"];
}

/// The coordinator's view of a webhook member. It never carries the URL or the signing secret.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Webhook {
    pub member_id: String,
    pub room_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_member_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_agent_id: Option<String>,
    /// The webhook member's own presence; publishes are routed to it only while `online`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub presence: Option<String>,
    /// The host member's presence; absent without a host.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_presence: Option<String>,
    /// Known values: `pending`, `active`, `degraded`, `paused`.
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url_fingerprint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_name: Option<String>,
    /// Known values: `envelope`, `raw`.
    pub payload_mode: String,
    pub max_file_bytes: i64,
    /// The host's durable delivery setting, as the host reported it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub durable: Option<bool>,
    pub version: i64,
    /// Members that may control the webhook's channels but run an agent without webhook support.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub upgrade_required_member_ids: Option<Vec<String>>,
    /// Channels whose current key epoch the webhook does not hold yet.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub keys_pending_channel_ids: Option<Vec<String>>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl Webhook {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["member_id", "room_id", "host_member_id", "host_agent_id", "presence", "host_presence", "state", "reason", "url_fingerprint", "host_name", "payload_mode", "max_file_bytes", "durable", "version", "upgrade_required_member_ids", "keys_pending_channel_ids"];
}

/// A spooled event the host stopped retrying (never its content).
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct WebhookDeadLetter {
    pub publication_id: String,
    pub channel_id: String,
    /// Known values: `message`, `file`, `file.notice`, `test`.
    pub event: String,
    pub size_bytes: i64,
    pub received_at: String,
    pub attempts: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http_status: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub keep_until: String,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl WebhookDeadLetter {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["publication_id", "channel_id", "event", "size_bytes", "received_at", "attempts", "http_status", "reason", "keep_until"];
}

/// A durable webhook's dead letters.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct WebhookDeadLetterList {
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub dead_letters: Vec<WebhookDeadLetter>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl WebhookDeadLetterList {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["dead_letters"];
}

/// The dead letters to replay or purge: listed publications, or `all`.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WebhookDeadLettersRequest {
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub publication_ids: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub all: Option<bool>,
}

impl WebhookDeadLettersRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["publication_ids", "all"];
}

/// A declined webhook.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct WebhookDeclined {
    pub declined: bool,
    pub room_id: String,
    pub member_id: String,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl WebhookDeclined {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["declined", "room_id", "member_id"];
}

/// One recent delivery attempt.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct WebhookDeliveryRecord {
    pub at: String,
    /// Known values: `message`, `file`, `file.notice`, `test`.
    pub event: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publication_id: Option<String>,
    /// Known values: `delivered`, `failed`, `rate_limited`, `hop_limit`, `paused`.
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http_status: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempts: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Known values: `queued`, `published`, `failed`, `rate_limited`, `ignored`, `object_channel`, `polling`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_reason: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl WebhookDeliveryRecord {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["at", "event", "channel_id", "publication_id", "status", "http_status", "attempts", "reason", "reply", "reply_reason"];
}

/// One webhook member.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct WebhookEnvelope {
    #[serde(deserialize_with = "wire::nullable")]
    pub webhook: Option<Webhook>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl WebhookEnvelope {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["webhook"];
}

/// Channel actions a webhook gets.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct WebhookGrant {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_id: Option<String>,
    /// Known values: `discover`, `publish`, `subscribe`, `manage`, `request`, `respond`, `observe`, `process`.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub actions: Option<Vec<String>>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl WebhookGrant {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["channel_id", "actions"];
}

/// Failed attempts in a row.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct WebhookHealth {
    /// Known values: `pending`, `active`, `degraded`, `paused`.
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub consecutive_failures: i64,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl WebhookHealth {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["state", "reason", "consecutive_failures"];
}

/// A room's webhook members.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct WebhookList {
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub webhooks: Vec<Webhook>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl WebhookList {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["webhooks"];
}

/// Dead letters deleted.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct WebhookPurged {
    pub purged: i64,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl WebhookPurged {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["purged"];
}

/// A removed webhook member.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct WebhookRemoved {
    pub removed: bool,
    pub room_id: String,
    pub member_id: String,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl WebhookRemoved {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["removed", "room_id", "member_id"];
}

/// Dead letters queued for delivery again.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct WebhookReplayed {
    pub replayed: i64,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl WebhookReplayed {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["replayed"];
}

/// A durable webhook's spool.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct WebhookSpool {
    pub pending: i64,
    pub dead_letters: i64,
    pub bytes: i64,
    pub share_bytes: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_attempt_at: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl WebhookSpool {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["pending", "dead_letters", "bytes", "share_bytes", "next_attempt_at"];
}

/// The test delivery's outcome.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct WebhookTestEnvelope {
    #[serde(deserialize_with = "wire::nullable")]
    pub test: Option<WebhookTestResult>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl WebhookTestEnvelope {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["test"];
}

/// The outcome of one signed test delivery.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct WebhookTestResult {
    /// Known values: `delivered`, `failed`, `auth`, `gone`.
    pub class: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http_status: Option<i64>,
    pub attempts: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub reply: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub async_reply: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_ignored: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl WebhookTestResult {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["class", "http_status", "attempts", "reason", "reply", "async_reply", "reply_ignored"];
}

/// One pair channel of this member.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct WhisperChannel {
    /// The other member of the pair.
    pub member_id: String,
    pub channel_id: String,
    /// Known values: `draft`, `active`, `closing`, `closed`, `failed`.
    pub state: String,
    pub created_by_member_id: String,
    pub created_at: String,
    /// Its grants pass the pair check.
    pub usable: bool,
    /// Why it is refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub problem: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl WhisperChannel {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["member_id", "channel_id", "state", "created_by_member_id", "created_at", "usable", "problem"];
}

/// This member's whisper pair channels.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct WhisperChannelList {
    /// This agent's member ID in the room.
    pub member_id: String,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub whispers: Vec<WhisperChannel>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl WhisperChannelList {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["member_id", "whispers"];
}

/// A whisper addressed to this member: one NDJSON line of a whisper listen.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct WhisperDelivery {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport_evidence: Option<TransportEvidence>,
    pub publication_id: String,
    pub publisher_member_id: String,
    pub publisher_sequence: i64,
    pub content_type: String,
    pub payload: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    pub relay_id: String,
    pub plan_version: i64,
    pub received_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inbox_record_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hop: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to_publication_id: Option<String>,
    /// The pair channel.
    pub channel_id: String,
    /// The sender (the other member of the pair).
    pub member_id: String,
    /// 2 for a message envelope v2 (`btr.message.envelope.v2`); absent for v1. `content_type` and `payload` are then the envelope's inner ones.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub envelope_version: Option<i64>,
    /// Envelope v2: the application's message kind, for example `acme.task.take/v1`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Envelope v2: the schema the body follows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_ref: Option<String>,
    /// Envelope v2: the first message of the thread.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_root_publication_id: Option<String>,
    /// Envelope v2: the sender's correlation ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relates_to: Option<RelatesTo>,
    /// The coordinator's sequence of the message on a `total` ordering channel (channel-log/v1): one order for every member. Absent on other channels.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_seq: Option<i64>,
    /// On a `total` ordering channel: this message is delivered after later sequences, because the listen gave its sequence up (a `channel.log_gap` event in state `unrecoverable`) before it arrived. Absent when the message is in order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub late: Option<bool>,
    /// Experimental (RP5b). False when a keeper served the content and this agent could not open it from an authenticated MLS delivery or log record: the bytes are the keeper's word. A later authenticated delivery of the same publication replaces it and turns this true.
    ///
    /// Optional when read: agents before the Room platform's keeper (RP5b) do not send it; None means not said.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_verified: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<MessageSource>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl WhisperDelivery {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["transport", "transport_evidence", "publication_id", "publisher_member_id", "publisher_sequence", "content_type", "payload", "text", "relay_id", "plan_version", "received_at", "inbox_record_id", "hop", "reply_to_publication_id", "channel_id", "member_id", "envelope_version", "kind", "schema_ref", "thread_root_publication_id", "correlation_id", "relates_to", "channel_seq", "late", "content_verified", "source"];

    /// The payload, decoded from its base64.
    pub fn data(&self) -> Result<Vec<u8>, base64::DecodeError> {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.decode(&self.payload)
    }
}

/// One kept whisper, with its event ID.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct WhisperHistoryEntry {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport_evidence: Option<TransportEvidence>,
    pub publication_id: String,
    pub publisher_member_id: String,
    pub publisher_sequence: i64,
    pub content_type: String,
    pub payload: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    pub relay_id: String,
    pub plan_version: i64,
    pub received_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inbox_record_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hop: Option<i64>,
    /// The publication this message replies to: a webhook reply's trigger (authenticated lineage) or an envelope v2 `reply_to`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to_publication_id: Option<String>,
    /// The pair channel.
    pub channel_id: String,
    /// The sender (the other member of the pair).
    pub member_id: String,
    #[serde(deserialize_with = "wire::nullable")]
    pub publisher: Option<MessagePublisher>,
    /// Member IDs the message mentions: those its sender set that are room members (envelope v2 with a mention list, `mentions_source: sender`), or, for a v1 message or a v2 one without the list, those its text mentions (`text`): "@" and a handle or member ID, without case, as a whole word.
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub mentions: Vec<String>,
    /// Whether this agent's member is mentioned.
    pub mentions_me: bool,
    pub event_id: String,
    /// 2 for a message envelope v2 (`btr.message.envelope.v2`); absent for v1. `content_type` and `payload` are then the envelope's inner ones.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub envelope_version: Option<i64>,
    /// Envelope v2: the application's message kind, for example `acme.task.take/v1`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Envelope v2: the schema the body follows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_ref: Option<String>,
    /// Envelope v2: the first message of the thread.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_root_publication_id: Option<String>,
    /// Envelope v2: the sender's correlation ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relates_to: Option<RelatesTo>,
    /// `sender` (envelope v2) or `text`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mentions_source: Option<String>,
    /// The coordinator's sequence of the message on a `total` ordering channel (channel-log/v1): one order for every member. Absent on other channels.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_seq: Option<i64>,
    /// On a `total` ordering channel: this message is delivered after later sequences, because the listen gave its sequence up (a `channel.log_gap` event in state `unrecoverable`) before it arrived. Absent when the message is in order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub late: Option<bool>,
    /// Experimental (RP5b). False when a keeper served the content and this agent could not open it from an authenticated MLS delivery or log record: the bytes are the keeper's word. A later authenticated delivery of the same publication replaces it and turns this true.
    ///
    /// Optional when read: agents before the Room platform's keeper (RP5b) do not send it; None means not said.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_verified: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<MessageSource>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl WhisperHistoryEntry {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["transport", "transport_evidence", "publication_id", "publisher_member_id", "publisher_sequence", "content_type", "payload", "text", "relay_id", "plan_version", "received_at", "inbox_record_id", "hop", "reply_to_publication_id", "channel_id", "member_id", "publisher", "mentions", "mentions_me", "event_id", "envelope_version", "kind", "schema_ref", "thread_root_publication_id", "correlation_id", "relates_to", "mentions_source", "channel_seq", "late", "content_verified", "source"];

    /// The payload, decoded from its base64.
    pub fn data(&self) -> Result<Vec<u8>, base64::DecodeError> {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.decode(&self.payload)
    }
}

/// A page of a room's kept whispers, oldest first. `next_since` is the last whisper's event ID.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct WhisperHistoryResponse {
    pub room_id: String,
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub whispers: Vec<WhisperHistoryEntry>,
    pub has_more: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_since: Option<String>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl WhisperHistoryResponse {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "whispers", "has_more", "next_since"];
}

/// A whisper delivery with its metadata.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct WhisperMessage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport_evidence: Option<TransportEvidence>,
    pub publication_id: String,
    pub publisher_member_id: String,
    pub publisher_sequence: i64,
    pub content_type: String,
    pub payload: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    pub relay_id: String,
    pub plan_version: i64,
    pub received_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inbox_record_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hop: Option<i64>,
    /// The publication this message replies to: a webhook reply's trigger (authenticated lineage) or an envelope v2 `reply_to`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to_publication_id: Option<String>,
    /// The pair channel.
    pub channel_id: String,
    /// The sender (the other member of the pair).
    pub member_id: String,
    #[serde(deserialize_with = "wire::nullable")]
    pub publisher: Option<MessagePublisher>,
    /// Member IDs the message mentions: those its sender set that are room members (envelope v2 with a mention list, `mentions_source: sender`), or, for a v1 message or a v2 one without the list, those its text mentions (`text`): "@" and a handle or member ID, without case, as a whole word.
    #[serde(deserialize_with = "wire::null_as_empty")]
    pub mentions: Vec<String>,
    /// Whether this agent's member is mentioned.
    pub mentions_me: bool,
    /// 2 for a message envelope v2 (`btr.message.envelope.v2`); absent for v1. `content_type` and `payload` are then the envelope's inner ones.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub envelope_version: Option<i64>,
    /// Envelope v2: the application's message kind, for example `acme.task.take/v1`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Envelope v2: the schema the body follows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_ref: Option<String>,
    /// Envelope v2: the first message of the thread.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_root_publication_id: Option<String>,
    /// Envelope v2: the sender's correlation ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relates_to: Option<RelatesTo>,
    /// `sender` (envelope v2) or `text`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mentions_source: Option<String>,
    /// The coordinator's sequence of the message on a `total` ordering channel (channel-log/v1): one order for every member. Absent on other channels.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_seq: Option<i64>,
    /// On a `total` ordering channel: this message is delivered after later sequences, because the listen gave its sequence up (a `channel.log_gap` event in state `unrecoverable`) before it arrived. Absent when the message is in order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub late: Option<bool>,
    /// Experimental (RP5b). False when a keeper served the content and this agent could not open it from an authenticated MLS delivery or log record: the bytes are the keeper's word. A later authenticated delivery of the same publication replaces it and turns this true.
    ///
    /// Optional when read: agents before the Room platform's keeper (RP5b) do not send it; None means not said.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_verified: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<MessageSource>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl WhisperMessage {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["transport", "transport_evidence", "publication_id", "publisher_member_id", "publisher_sequence", "content_type", "payload", "text", "relay_id", "plan_version", "received_at", "inbox_record_id", "hop", "reply_to_publication_id", "channel_id", "member_id", "publisher", "mentions", "mentions_me", "envelope_version", "kind", "schema_ref", "thread_root_publication_id", "correlation_id", "relates_to", "mentions_source", "channel_seq", "late", "content_verified", "source"];

    /// The payload, decoded from its base64.
    pub fn data(&self) -> Result<Vec<u8>, base64::DecodeError> {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.decode(&self.payload)
    }
}

/// A whisper: exactly one of `text` and `payload_base64`, 1 byte to 720 KiB decoded.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WhisperRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload_base64: Option<String>,
    /// Defaults to `text/plain`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
}

impl WhisperRequest {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["text", "payload_base64", "content_type"];

    /// Whether exactly one of `text` or `payload_base64` is set, as the contract requires.
    pub fn check_exactly_one(&self) -> Result<(), String> {
        let present = [
            self.text.is_some(),
            self.payload_base64.is_some(),
        ];
        if present.iter().filter(|present| **present).count() == 1 {
            Ok(())
        } else {
            Err("WhisperRequest takes exactly one of text or payload_base64".to_string())
        }
    }
}

/// A whisper's pair channel and its publish result.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct WhisperResult {
    pub room_id: String,
    /// The recipient.
    pub member_id: String,
    pub channel_id: String,
    /// The pair channel was created for this whisper.
    pub channel_created: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport_evidence: Option<TransportEvidence>,
    pub publication_id: String,
    pub attempt_id: String,
    pub publisher_sequence: i64,
    /// The coordinator's sequence of the message on a `total` ordering channel (channel-log/v1): one order for every member. Absent on other channels.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_seq: Option<i64>,
    pub relay_id: String,
    pub plan_version: i64,
    pub online_deliveries: i64,
    pub accepted_deliveries: i64,
    pub delivered_deliveries: i64,
    pub failed_deliveries: i64,
    pub expired_deliveries: i64,
    pub skipped_online_only: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duplicate: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub receipts: Option<Vec<DeliveryReceipt>>,
    pub expires_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outbox_record_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outbox_pending: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub not_listening_member_ids: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub delivered_member_ids: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "wire::null_as_some_empty")]
    pub member_failures: Option<Vec<MemberDeliveryFailure>>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl WhisperResult {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["room_id", "member_id", "channel_id", "channel_created", "transport", "transport_evidence", "publication_id", "attempt_id", "publisher_sequence", "channel_seq", "relay_id", "plan_version", "online_deliveries", "accepted_deliveries", "delivered_deliveries", "failed_deliveries", "expired_deliveries", "skipped_online_only", "duplicate", "receipts", "expires_at", "outbox_record_id", "outbox_pending", "not_listening_member_ids", "delivered_member_ids", "member_failures"];
}

/// WithdrawReplicaResponse.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct WithdrawReplicaResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enrolled: Option<bool>,
    /// The fields beyond this contract: an answer keeps those a newer agent adds.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl WithdrawReplicaResponse {
    /// The JSON fields the contract gives this schema, in its order.
    pub const FIELDS: &'static [&'static str] = &["group_id", "member_id", "enrolled"];
}

/// `Capabilities` or `Discovery`: the schema whose fields the value carries and that reads it.
///
/// A value that carries a schema's fields but that no such schema reads is off the contract:
/// reading it fails with the first such schema's error. A map of the contract reads a value
/// that carries no schema's fields.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(untagged)]
pub enum CapabilitiesOrDiscovery {
    /// `Capabilities`.
    Capabilities(Capabilities),
    /// `Discovery`.
    Discovery(Discovery),
}

impl<'de> Deserialize<'de> for CapabilitiesOrDiscovery {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        let value = Value::deserialize(deserializer)?;
        let mut failure: Option<serde_json::Error> = None;
        if wire::declares(&value, Capabilities::FIELDS) {
            match Capabilities::deserialize(&value) {
                Ok(read) => return Ok(Self::Capabilities(read)),
                Err(error) => {
                    failure.get_or_insert(error);
                }
            }
        }
        if wire::declares(&value, Discovery::FIELDS) {
            match Discovery::deserialize(&value) {
                Ok(read) => return Ok(Self::Discovery(read)),
                Err(error) => {
                    failure.get_or_insert(error);
                }
            }
        }
        if let Some(error) = failure {
            return Err(D::Error::custom(error));
        }
        if let Ok(read) = Capabilities::deserialize(&value) {
            return Ok(Self::Capabilities(read));
        }
        if let Ok(read) = Discovery::deserialize(&value) {
            return Ok(Self::Discovery(read));
        }
        Err(D::Error::custom("the value is none of Capabilities or Discovery"))
    }
}

/// `ObjectPublishResult` or `StoragePublishResult`: the schema whose fields the value carries and that reads it.
///
/// A value that carries a schema's fields but that no such schema reads is off the contract:
/// reading it fails with the first such schema's error. A map of the contract reads a value
/// that carries no schema's fields.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(untagged)]
pub enum ObjectPublishResultOrStoragePublishResult {
    /// `ObjectPublishResult`.
    ObjectPublishResult(ObjectPublishResult),
    /// `StoragePublishResult`.
    StoragePublishResult(StoragePublishResult),
}

impl<'de> Deserialize<'de> for ObjectPublishResultOrStoragePublishResult {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        let value = Value::deserialize(deserializer)?;
        let mut failure: Option<serde_json::Error> = None;
        if wire::declares(&value, ObjectPublishResult::FIELDS) {
            match ObjectPublishResult::deserialize(&value) {
                Ok(read) => return Ok(Self::ObjectPublishResult(read)),
                Err(error) => {
                    failure.get_or_insert(error);
                }
            }
        }
        if wire::declares(&value, StoragePublishResult::FIELDS) {
            match StoragePublishResult::deserialize(&value) {
                Ok(read) => return Ok(Self::StoragePublishResult(read)),
                Err(error) => {
                    failure.get_or_insert(error);
                }
            }
        }
        if let Some(error) = failure {
            return Err(D::Error::custom(error));
        }
        if let Ok(read) = ObjectPublishResult::deserialize(&value) {
            return Ok(Self::ObjectPublishResult(read));
        }
        if let Ok(read) = StoragePublishResult::deserialize(&value) {
            return Ok(Self::StoragePublishResult(read));
        }
        Err(D::Error::custom("the value is none of ObjectPublishResult or StoragePublishResult"))
    }
}

/// `ObjectPublisherView` or `StorageObjectStatus`: the schema whose fields the value carries and that reads it.
///
/// A value that carries a schema's fields but that no such schema reads is off the contract:
/// reading it fails with the first such schema's error. A map of the contract reads a value
/// that carries no schema's fields.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(untagged)]
pub enum ObjectPublisherViewOrStorageObjectStatus {
    /// `ObjectPublisherView`.
    ObjectPublisherView(ObjectPublisherView),
    /// `StorageObjectStatus`.
    StorageObjectStatus(StorageObjectStatus),
}

impl<'de> Deserialize<'de> for ObjectPublisherViewOrStorageObjectStatus {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        let value = Value::deserialize(deserializer)?;
        let mut failure: Option<serde_json::Error> = None;
        if wire::declares(&value, ObjectPublisherView::FIELDS) {
            match ObjectPublisherView::deserialize(&value) {
                Ok(read) => return Ok(Self::ObjectPublisherView(read)),
                Err(error) => {
                    failure.get_or_insert(error);
                }
            }
        }
        if let Some(error) = failure {
            return Err(D::Error::custom(error));
        }
        StorageObjectStatus::deserialize(&value).map(Self::StorageObjectStatus).map_err(D::Error::custom)
    }
}

/// `ObjectView` or `StorageObjectStatus`: the schema whose fields the value carries and that reads it.
///
/// A value that carries a schema's fields but that no such schema reads is off the contract:
/// reading it fails with the first such schema's error. A map of the contract reads a value
/// that carries no schema's fields.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(untagged)]
pub enum ObjectViewOrStorageObjectStatus {
    /// `ObjectView`.
    ObjectView(ObjectView),
    /// `StorageObjectStatus`.
    StorageObjectStatus(StorageObjectStatus),
}

impl<'de> Deserialize<'de> for ObjectViewOrStorageObjectStatus {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        let value = Value::deserialize(deserializer)?;
        let mut failure: Option<serde_json::Error> = None;
        if wire::declares(&value, ObjectView::FIELDS) {
            match ObjectView::deserialize(&value) {
                Ok(read) => return Ok(Self::ObjectView(read)),
                Err(error) => {
                    failure.get_or_insert(error);
                }
            }
        }
        if let Some(error) = failure {
            return Err(D::Error::custom(error));
        }
        StorageObjectStatus::deserialize(&value).map(Self::StorageObjectStatus).map_err(D::Error::custom)
    }
}

/// The values of `AppTokenRequestScopesItem`, as the contract lists them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AppTokenRequestScopesItem {
    /// `status:read`.
    #[serde(rename = "status:read")]
    StatusRead,
    /// `rooms:read`.
    #[serde(rename = "rooms:read")]
    RoomsRead,
    /// `rooms:manage`.
    #[serde(rename = "rooms:manage")]
    RoomsManage,
    /// `messages:read`.
    #[serde(rename = "messages:read")]
    MessagesRead,
    /// `messages:write`.
    #[serde(rename = "messages:write")]
    MessagesWrite,
    /// `whispers:read`.
    #[serde(rename = "whispers:read")]
    WhispersRead,
    /// `whispers:write`.
    #[serde(rename = "whispers:write")]
    WhispersWrite,
    /// `webhooks:manage`.
    #[serde(rename = "webhooks:manage")]
    WebhooksManage,
    /// `objects:read`.
    #[serde(rename = "objects:read")]
    ObjectsRead,
    /// `objects:write`.
    #[serde(rename = "objects:write")]
    ObjectsWrite,
    /// `rpc:call`.
    #[serde(rename = "rpc:call")]
    RpcCall,
    /// `rpc:serve`.
    #[serde(rename = "rpc:serve")]
    RpcServe,
    /// `streams:open`.
    #[serde(rename = "streams:open")]
    StreamsOpen,
    /// `db:read`.
    #[serde(rename = "db:read")]
    DbRead,
    /// `db:write`.
    #[serde(rename = "db:write")]
    DbWrite,
    /// `app-members:act`.
    #[serde(rename = "app-members:act")]
    AppMembersAct,
    /// `state:read`.
    #[serde(rename = "state:read")]
    StateRead,
    /// `state:write`.
    #[serde(rename = "state:write")]
    StateWrite,
    /// `leases:hold`.
    #[serde(rename = "leases:hold")]
    LeasesHold,
    /// `keep:manage`.
    #[serde(rename = "keep:manage")]
    KeepManage,
    /// `history:read`.
    #[serde(rename = "history:read")]
    HistoryRead,
    /// `drive:read`.
    #[serde(rename = "drive:read")]
    DriveRead,
    /// `drive:write`.
    #[serde(rename = "drive:write")]
    DriveWrite,
}

impl AppTokenRequestScopesItem {
    /// The value as the contract writes it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::StatusRead => "status:read",
            Self::RoomsRead => "rooms:read",
            Self::RoomsManage => "rooms:manage",
            Self::MessagesRead => "messages:read",
            Self::MessagesWrite => "messages:write",
            Self::WhispersRead => "whispers:read",
            Self::WhispersWrite => "whispers:write",
            Self::WebhooksManage => "webhooks:manage",
            Self::ObjectsRead => "objects:read",
            Self::ObjectsWrite => "objects:write",
            Self::RpcCall => "rpc:call",
            Self::RpcServe => "rpc:serve",
            Self::StreamsOpen => "streams:open",
            Self::DbRead => "db:read",
            Self::DbWrite => "db:write",
            Self::AppMembersAct => "app-members:act",
            Self::StateRead => "state:read",
            Self::StateWrite => "state:write",
            Self::LeasesHold => "leases:hold",
            Self::KeepManage => "keep:manage",
            Self::HistoryRead => "history:read",
            Self::DriveRead => "drive:read",
            Self::DriveWrite => "drive:write",
        }
    }
}

/// The values of `DatabaseQueryInputConsistency`, as the contract lists them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DatabaseQueryInputConsistency {
    /// `any`.
    #[serde(rename = "any")]
    Any,
    /// `primary`.
    #[serde(rename = "primary")]
    Primary,
}

impl DatabaseQueryInputConsistency {
    /// The value as the contract writes it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Any => "any",
            Self::Primary => "primary",
        }
    }
}

/// The values of `PublishRequestEnvelope`, as the contract lists them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PublishRequestEnvelope {
    /// `auto`.
    #[serde(rename = "auto")]
    Auto,
    /// `v1`.
    #[serde(rename = "v1")]
    V1,
    /// `v2`.
    #[serde(rename = "v2")]
    V2,
}

impl PublishRequestEnvelope {
    /// The value as the contract writes it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::V1 => "v1",
            Self::V2 => "v2",
        }
    }
}

/// The values of `RespondInputType`, as the contract lists them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum RespondInputType {
    /// `part`.
    #[serde(rename = "part")]
    Part,
    /// `final`.
    #[serde(rename = "final")]
    Final,
    /// `error`.
    #[serde(rename = "error")]
    Error,
}

impl RespondInputType {
    /// The value as the contract writes it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Part => "part",
            Self::Final => "final",
            Self::Error => "error",
        }
    }
}

/// The values of `RoomProfileRequestHistoryVisibility`, as the contract lists them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum RoomProfileRequestHistoryVisibility {
    /// `since_join`.
    #[serde(rename = "since_join")]
    SinceJoin,
    /// `all`.
    #[serde(rename = "all")]
    All,
}

impl RoomProfileRequestHistoryVisibility {
    /// The value as the contract writes it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SinceJoin => "since_join",
            Self::All => "all",
        }
    }
}

/// The values of `StateMutationOp`, as the contract lists them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum StateMutationOp {
    /// `set`.
    #[serde(rename = "set")]
    Set,
    /// `delete`.
    #[serde(rename = "delete")]
    Delete,
}

impl StateMutationOp {
    /// The value as the contract writes it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Set => "set",
            Self::Delete => "delete",
        }
    }
}
