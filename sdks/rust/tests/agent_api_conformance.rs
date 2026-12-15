//! The Agent API client against its contract, specs/agent-api/openapi.json.
//!
//! Like the agent's own spec test: every schema has a type with its fields and required fields,
//! every operation has a method, and each method sends what the contract documents (method,
//! path, query, headers, idempotency, body) and reads what it answers. The agent is a fake one
//! on a temporary Unix socket.

#![cfg(unix)]

#[allow(dead_code)]
#[path = "../tools/agent-api-codegen/src/codegen.rs"]
mod codegen;
#[path = "agent_api/fake_agent.rs"]
mod fake_agent;
#[path = "agent_api/generated_schemas.rs"]
#[rustfmt::skip]
mod generated_schemas;
#[path = "agent_api/spec.rs"]
mod spec;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use beam_network_sdk::agent_api::{
    models, AgentApiError, AgentApiOperation, AgentCall, AgentStream, BeamLocalAgentClient,
    BeamLocalAgentClientOptions, DeleteStateKeyQuery, EventInboxQuery, EventStreamQuery,
    HistoryQuery, IncomingQuery, ListenQuery, Mentions, Message, ObjectDownload, Retention,
    RoomStream, Since, Stability, WhisperHistoryQuery, WhisperListenQuery, AGENT_API_OPERATIONS,
    AGENT_API_VERSION,
};
use fake_agent::{Answer, FakeAgent, Request};
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::{json, Map, Value};
use spec::{answer_schema, body_schema, operation_of, sample, schema, schemas, violations};

const NDJSON: &str = "application/x-ndjson";
const SINCE: &str = "2026-12-12T09:30:00Z";
/// `SINCE` as seconds since the Unix epoch.
const SINCE_SECONDS: u64 = 1_797_067_800;
const SINCE_QUERY: &str = "2026-12-12T09%3A30%3A00Z";

/// The ID of each path parameter. A client that skips the encoding, or encodes twice, fails on
/// `role_id` and `token_id`; a method name and a state key travel as one segment, a `/` as `%2F`.
fn id(name: &str) -> &'static str {
    match name {
        "room_id" => "btr_room_r",
        "channel_id" => "btr_channel_c",
        "member_id" => "btr_member_m",
        "invitation_id" => "btr_invitation_i",
        "role_id" => "role a+b?c",
        "grant_id" => "btr_grant_g",
        "publication_id" => "btr_pub_p",
        "transfer_id" => "btr_transfer_t",
        "consumer" => "triage",
        "token_id" => "my token#1",
        "request_id" => "req-1",
        "method" => "embed/v1",
        "key" => "notes/a b",
        "listener_id" => "sl_1",
        "name" => "db.main",
        "state" => "notes",
        "lock" => "leader",
        "backfill_id" => "bf_1",
        "group" => "search",
        other => panic!("no ID for {other}"),
    }
}

/// The query each call that sets query parameters sends.
fn expected_query(operation_id: &str) -> String {
    match operation_id {
        "getChannelHistory" => "since=btr_pub_1&since_seq=7&limit=5".to_string(),
        "listWhisperHistory" => format!("since={SINCE_QUERY}&limit=10"),
        "listenMessages" => format!(
            "retention=receiver_local&persistence_backend=local-encrypted&history=true&since={SINCE_QUERY}&since_seq=7&relay_id=relay-a&standby_relay_id=relay-b&replace_primary=true"
        ),
        "listenWhispers" => format!("member_id=btr_member_m&history=true&since={SINCE_QUERY}"),
        "readEventInbox" => format!(
            "consumer=triage&wait=1s&limit=5&mentions=me&whispers=false&rooms=btr_room_r%2Cbtr_room_s&since={SINCE_QUERY}"
        ),
        "streamEvents" => "rooms=btr_room_r&types=message%2Cwhisper&mentions=me&since=e1".to_string(),
        "acceptRoomStream" => "wait_seconds=5".to_string(),
        "roomCapabilities" | "appMemberRoomCapabilities" => "method=embed%2Fv1".to_string(),
        "incomingRequests" | "appMemberIncomingRequests" => {
            "method=embed%2Fv1%2Crank&wait=10&max=4&stream=true".to_string()
        }
        "deleteDatabaseConsent" => "member_id=btr_member_m".to_string(),
        "listStateKeys" => "prefix=notes%2F&after=notes%2Fa&limit=50".to_string(),
        "deleteStateKey" => "if_version=3&op_id=sop_1&wait_ms=500".to_string(),
        "listDriveFiles" => "prefix=docs%2F".to_string(),
        "deleteDriveFile" => "path=docs%2Fa+b.md&base_version=2".to_string(),
        "listDriveVersions" => "path=docs%2Fa+b.md".to_string(),
        _ => String::new(),
    }
}

fn all_capabilities() -> Vec<String> {
    let mut capabilities: BTreeSet<String> = AGENT_API_OPERATIONS
        .iter()
        .filter_map(|operation| operation.capability.map(str::to_string))
        .collect();
    capabilities.insert("btr.webhook.host.exec".to_string());
    capabilities.into_iter().collect()
}

fn encode(text: &str) -> String {
    let mut out = String::new();
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

/// Whether two JSON values are the same, numbers compared by value (`1` and `1.0`).
fn same(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Number(left), Value::Number(right)) => left.as_f64() == right.as_f64(),
        (Value::Array(left), Value::Array(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right)
                    .all(|(left, right)| same(left, right))
        }
        (Value::Object(left), Value::Object(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .all(|(key, value)| right.get(key).is_some_and(|other| same(value, other)))
        }
        _ => left == right,
    }
}

/// The operation a request reaches.
fn operation_for(method: &str, path: &str) -> &'static AgentApiOperation {
    let segments: Vec<&str> = path.split('/').collect();
    AGENT_API_OPERATIONS
        .iter()
        .find(|operation| {
            let pattern: Vec<&str> = operation.path.split('/').collect();
            operation.method == method
                && pattern.len() == segments.len()
                && pattern.iter().zip(&segments).all(|(pattern, segment)| {
                    if pattern.starts_with('{') {
                        !segment.is_empty()
                    } else {
                        pattern == segment
                    }
                })
        })
        .unwrap_or_else(|| panic!("no operation for {method} {path}"))
}

/// Answers each request with a full sample of its answer (a status listing `served`).
async fn recorded(
    request: Request,
    mut answer: Answer,
    served: Arc<Vec<String>>,
) -> Option<Answer> {
    if request.path == "/v1/status" {
        let mut status = sample(schema("Status"));
        status["capabilities"] = json!(*served);
        answer.reply(200, status).await;
        return None;
    }
    let operation = operation_for(&request.method, &request.path);
    let accept = request.header("accept").unwrap_or("");
    if operation.stream || (operation.stream_line.is_some() && accept.starts_with(NDJSON)) {
        answer
            .raw(
                200,
                b"",
                &[("content-type", NDJSON), ("beam-stream-ready", "true")],
            )
            .await;
    } else if operation.response == Some("binary") {
        answer
            .raw(
                206,
                &[1, 2],
                &[("content-type", "application/octet-stream")],
            )
            .await;
    } else if operation.upgrade {
        let _ = answer
            .write(b"HTTP/1.1 101 Switching Protocols\r\nconnection: Upgrade\r\nupgrade: beam-room-stream/1\r\nbeam-stream-id: s1\r\n\r\n")
            .await;
    } else if operation.status[0] == 204 {
        let _ = answer
            .write(b"HTTP/1.1 204 No Content\r\nconnection: close\r\n\r\n")
            .await;
    } else {
        let mut body = answer_schema(operation.operation_id).map_or(json!({}), sample);
        if let Some(field) = operation.unwrap {
            if operation
                .response
                .is_some_and(|response| response.starts_with("Vec<"))
            {
                // The contract lets the agent send an empty array as null.
                body = json!({ field: null });
            }
        }
        answer.reply(operation.status[0], body).await;
    }
    None
}

async fn recording_agent(served: Vec<String>) -> FakeAgent {
    let served = Arc::new(served);
    FakeAgent::start(move |request, answer| recorded(request, answer, served.clone())).await
}

fn client_of(agent: &FakeAgent) -> BeamLocalAgentClient {
    BeamLocalAgentClient::with_options(BeamLocalAgentClientOptions {
        socket_path: Some(agent.socket_path.clone()),
        client_name: Some("conformance/1.0.0".to_string()),
        ..Default::default()
    })
    .unwrap()
}

/// What a method returned.
#[derive(Debug)]
enum Outcome {
    Json(Value),
    Stream,
    Room,
    NoRoom,
    Download(u16, Vec<u8>),
    Empty,
}

type Outcomes = Result<Outcome, AgentApiError>;

async fn json<T: Serialize + Send + 'static>(call: AgentCall<'_, T>) -> Outcomes {
    Ok(Outcome::Json(serde_json::to_value(call.await?).unwrap()))
}

async fn stream<T: Send + 'static>(call: AgentCall<'_, AgentStream<T>>) -> Outcomes {
    let mut stream = call.await?;
    stream.close();
    Ok(Outcome::Stream)
}

async fn empty(call: AgentCall<'_, ()>) -> Outcomes {
    call.await?;
    Ok(Outcome::Empty)
}

async fn room(call: AgentCall<'_, RoomStream>) -> Outcomes {
    drop(call.await?);
    Ok(Outcome::Room)
}

async fn maybe_room(call: AgentCall<'_, Option<RoomStream>>) -> Outcomes {
    Ok(match call.await? {
        Some(_) => Outcome::Room,
        None => Outcome::NoRoom,
    })
}

async fn download(call: AgentCall<'_, ObjectDownload>) -> Outcomes {
    let download = call.await?;
    let status = download.status();
    Ok(Outcome::Download(status, download.bytes().await?))
}

fn model<T: DeserializeOwned>(body: &Option<Value>) -> T {
    serde_json::from_value(body.clone().expect("a body")).expect("the sample reads as its type")
}

fn incoming_query() -> IncomingQuery {
    IncomingQuery {
        methods: Some(vec!["embed/v1".to_string(), "rank".to_string()]),
        wait: Some(10),
        max: Some(4),
    }
}

/// One call of an operation: path IDs from `id`, the query of `expected_query`, the body
/// given.
async fn call(client: &BeamLocalAgentClient, operation_id: &str, body: &Option<Value>) -> Outcomes {
    let body = body.clone();
    match operation_id {
        "acceptHostedMember" => {
            json(client.accept_hosted_member(
                id("room_id"),
                id("member_id"),
                Some(&model::<models::AcceptHostedMemberRequest>(&body)),
            ))
            .await
        }
        "ackEventInbox" => {
            json(client.ack_event_inbox(
                id("consumer"),
                &model::<models::EventInboxAckRequest>(&body),
            ))
            .await
        }
        "appMemberCancelCall" => {
            json(client.app_member_cancel_call(
                id("room_id"),
                id("member_id"),
                id("request_id"),
                Some(&model::<Map<String, Value>>(&body)),
            ))
            .await
        }
        "appMemberListMethods" => {
            json(client.app_member_list_methods(id("room_id"), id("member_id"))).await
        }
        "appMemberRegisterMethod" => {
            json(client.app_member_register_method(
                id("room_id"),
                id("member_id"),
                &model::<models::RPCMethod>(&body),
            ))
            .await
        }
        "appMemberRemoveMethod" => {
            json(client.app_member_remove_method(id("room_id"), id("member_id"), id("method")))
                .await
        }
        "appMemberRespondRequest" => {
            json(client.app_member_respond_request(
                id("room_id"),
                id("member_id"),
                id("request_id"),
                &model::<models::RespondInput>(&body),
            ))
            .await
        }
        "appMemberRoomCapabilities" => {
            json(client.app_member_room_capabilities(
                id("room_id"),
                id("member_id"),
                Some("embed/v1"),
            ))
            .await
        }
        "assignRole" => {
            json(client.assign_role(
                id("room_id"),
                id("role_id"),
                id("member_id"),
                Some(&model::<models::RoleChangeRequest>(&body)),
            ))
            .await
        }
        "cancelCall" => {
            json(client.cancel_call(
                id("room_id"),
                id("request_id"),
                Some(&model::<Map<String, Value>>(&body)),
            ))
            .await
        }
        "cancelObject" => {
            json(client.cancel_object(id("room_id"), id("channel_id"), id("publication_id"))).await
        }
        "casStateRegister" => {
            json(client.cas_state_register(
                id("room_id"),
                id("state"),
                id("name"),
                &model::<models::RegisterInput>(&body),
            ))
            .await
        }
        "catchUpObjects" => {
            json(
                client
                    .catch_up_objects(id("room_id"), Some(&model::<models::CatchUpRequest>(&body))),
            )
            .await
        }
        "closeChannel" => {
            json(client.close_channel(
                id("room_id"),
                id("channel_id"),
                Some(&model::<models::CloseChannelRequest>(&body)),
            ))
            .await
        }
        "closeRoom" => json(client.close_room(id("room_id"))).await,
        "createAppMember" => {
            json(client.create_app_member(
                id("room_id"),
                &model::<models::CreateAppMemberRequest>(&body),
            ))
            .await
        }
        "createAppToken" => {
            json(client.create_app_token(&model::<models::AppTokenRequest>(&body))).await
        }
        "createChannel" => {
            json(
                client.create_channel(id("room_id"), &model::<models::CreateChannelRequest>(&body)),
            )
            .await
        }
        "createInvitation" => {
            json(client.create_invitation(
                id("room_id"),
                Some(&model::<models::CreateInvitationRequest>(&body)),
            ))
            .await
        }
        "createRole" => {
            json(client.create_role(id("room_id"), &model::<models::CreateRoleRequest>(&body)))
                .await
        }
        "createRoom" => json(client.create_room(&model::<models::CreateRoomRequest>(&body))).await,
        "createState" => {
            json(client.create_state(id("room_id"), &model::<models::StateCreateInput>(&body)))
                .await
        }
        "createWebhook" => {
            json(
                client.create_webhook(id("room_id"), &model::<models::CreateWebhookRequest>(&body)),
            )
            .await
        }
        "declineHostedWebhook" => {
            json(client.decline_hosted_webhook(id("room_id"), id("member_id"))).await
        }
        "delegateHostedMember" => {
            json(client.delegate_hosted_member(
                id("room_id"),
                &model::<models::DelegateHostedMemberRequest>(&body),
            ))
            .await
        }
        "deleteDatabaseConsent" => {
            json(client.delete_database_consent(id("name"), Some("btr_member_m"))).await
        }
        "deleteDriveFile" => {
            json(client.delete_drive_file(id("room_id"), id("channel_id"), "docs/a b.md", Some(2)))
                .await
        }
        "deleteEventInboxConsumer" => {
            json(client.delete_event_inbox_consumer(id("consumer"))).await
        }
        "deleteInboxObject" => {
            json(client.delete_inbox_object(id("room_id"), id("transfer_id"))).await
        }
        "deleteReplicaGroup" => json(client.delete_replica_group(id("room_id"), id("group"))).await,
        "deleteRole" => {
            json(client.delete_role(
                id("room_id"),
                id("role_id"),
                Some(&model::<models::RoleChangeRequest>(&body)),
            ))
            .await
        }
        "deleteRoomStreamListener" => {
            empty(client.delete_room_stream_listener(id("room_id"), id("listener_id"))).await
        }
        "disableDepot" => json(client.disable_depot(id("room_id"))).await,
        "disableKeeper" => json(client.disable_keeper(id("room_id"))).await,
        "enableDepot" => {
            json(client.enable_depot(id("room_id"), &model::<models::KeepRoleRequest>(&body))).await
        }
        "enableKeeper" => {
            json(client.enable_keeper(id("room_id"), &model::<models::KeepRoleRequest>(&body)))
                .await
        }
        "enrollReplica" => json(client.enroll_replica(id("room_id"), id("group"))).await,
        "exposeRoomPort" => {
            json(client.expose_room_port(id("room_id"), &model::<models::PortExposeRequest>(&body)))
                .await
        }
        "fetchDriveFile" => {
            json(client.fetch_drive_file(
                id("room_id"),
                id("channel_id"),
                &model::<models::DriveFetchRequest>(&body),
            ))
            .await
        }
        "getAppMember" => json(client.get_app_member(id("room_id"), id("member_id"))).await,
        "getBackfill" => json(client.get_backfill(id("room_id"), id("backfill_id"))).await,
        "getChannel" => json(client.get_channel(id("room_id"), id("channel_id"))).await,
        "getChannelProvisioning" => {
            json(client.get_channel_provisioning(id("room_id"), id("channel_id"))).await
        }
        "getChannelRetention" => {
            json(client.get_channel_retention(id("room_id"), id("channel_id"))).await
        }
        "getDepot" => json(client.get_depot(id("room_id"))).await,
        "getEventInboxConsumer" => json(client.get_event_inbox_consumer(id("consumer"))).await,
        "getHostedWebhook" => json(client.get_hosted_webhook(id("room_id"), id("member_id"))).await,
        "getInvitation" => json(client.get_invitation(id("room_id"), id("invitation_id"))).await,
        "getKeeper" => json(client.get_keeper(id("room_id"))).await,
        "getObjectStatus" => {
            json(client.get_object_status(id("room_id"), id("channel_id"), id("publication_id")))
                .await
        }
        "getRoom" => json(client.get_room(id("room_id"))).await,
        "getRoomKeep" => json(client.get_room_keep(id("room_id"))).await,
        "getState" => json(client.get_state(id("room_id"), id("state"))).await,
        "getStateKey" => json(client.get_state_key(id("room_id"), id("state"), id("key"))).await,
        "getStateLease" => {
            json(client.get_state_lease(id("room_id"), id("state"), id("lock"))).await
        }
        "getStateRegister" => {
            json(client.get_state_register(id("room_id"), id("state"), id("name"))).await
        }
        "getWebhook" => json(client.get_webhook(id("room_id"), id("member_id"))).await,
        "joinRoom" => {
            json(client.join_room(id("room_id"), &model::<models::JoinRoomRequest>(&body))).await
        }
        "keepRoom" => json(client.keep_room(id("room_id"))).await,
        "leaveRoom" => json(client.leave_room(id("room_id"))).await,
        "listAppTokens" => json(client.list_app_tokens()).await,
        "listChannels" => json(client.list_channels(id("room_id"))).await,
        "listDatabaseConsent" => json(client.list_database_consent()).await,
        "listDriveCheckpoints" => {
            json(client.list_drive_checkpoints(id("room_id"), id("channel_id"))).await
        }
        "listDriveFiles" => {
            json(client.list_drive_files(id("room_id"), id("channel_id"), Some("docs/"))).await
        }
        "listDriveVersions" => {
            json(client.list_drive_versions(id("room_id"), id("channel_id"), "docs/a b.md")).await
        }
        "listGrants" => json(client.list_grants(id("room_id"), id("channel_id"))).await,
        "listHostedMembers" => json(client.list_hosted_members()).await,
        "listHostedWebhookDeadLetters" => {
            json(client.list_hosted_webhook_dead_letters(id("room_id"), id("member_id"))).await
        }
        "listHostedWebhooks" => json(client.list_hosted_webhooks()).await,
        "listInbox" => json(client.list_inbox(id("room_id"))).await,
        "listInvitations" => json(client.list_invitations(id("room_id"))).await,
        "listKeepers" => json(client.list_keepers(id("room_id"))).await,
        "listLocalBotRuns" => {
            json(client.list_local_bot_runs(id("room_id"), id("member_id"))).await
        }
        "listMemberships" => json(client.list_memberships(id("room_id"))).await,
        "listMethods" => json(client.list_methods(id("room_id"))).await,
        "listObjects" => json(client.list_objects(id("room_id"), id("channel_id"))).await,
        "listPorts" => json(client.list_ports()).await,
        "listReplicaGroups" => json(client.list_replica_groups(id("room_id"))).await,
        "listRoles" => json(client.list_roles(id("room_id"))).await,
        "listRoomDatabases" => json(client.list_room_databases(id("room_id"))).await,
        "listRoomHostedMembers" => json(client.list_room_hosted_members(id("room_id"))).await,
        "listRoomPorts" => json(client.list_room_ports(id("room_id"))).await,
        "listRoomRetention" => json(client.list_room_retention(id("room_id"))).await,
        "listRoomStreamListeners" => json(client.list_room_stream_listeners(id("room_id"))).await,
        "listRoomStreams" => json(client.list_room_streams(id("room_id"))).await,
        "listRooms" => json(client.list_rooms()).await,
        "listStateCheckpoints" => {
            json(client.list_state_checkpoints(id("room_id"), id("state"))).await
        }
        "listStateKeys" => {
            json(client.list_state_keys(
                id("room_id"),
                id("state"),
                Some("notes/"),
                Some("notes/a"),
                Some(50),
            ))
            .await
        }
        "listStates" => json(client.list_states(id("room_id"))).await,
        "listWebhooks" => json(client.list_webhooks(id("room_id"))).await,
        "listWhisperChannels" => json(client.list_whisper_channels(id("room_id"))).await,
        "listenAsAppMember" => {
            stream(client.listen_as_app_member(id("room_id"), id("member_id"), id("channel_id")))
                .await
        }
        "listenRoomStreams" => {
            json(
                client.listen_room_streams(
                    id("room_id"),
                    &model::<models::StreamListenRequest>(&body),
                ),
            )
            .await
        }
        "moveWebhookHost" => {
            json(client.move_webhook_host(
                id("room_id"),
                id("member_id"),
                &model::<models::MoveWebhookHostRequest>(&body),
            ))
            .await
        }
        "publishAsAppMember" => {
            json(client.publish_as_app_member(
                id("room_id"),
                id("member_id"),
                id("channel_id"),
                &model::<models::AppMemberPublishRequest>(&body),
            ))
            .await
        }
        "publishDriveCheckpoint" => {
            json(client.publish_drive_checkpoint(id("room_id"), id("channel_id"))).await
        }
        "publishMessage" => {
            json(client.publish_message(
                id("room_id"),
                id("channel_id"),
                &model::<models::PublishRequest>(&body),
            ))
            .await
        }
        "publishObject" => {
            json(client.publish_object(
                id("room_id"),
                id("channel_id"),
                &model::<models::PublishObjectRequest>(&body),
            ))
            .await
        }
        "publishStateCheckpoint" => {
            json(client.publish_state_checkpoint(id("room_id"), id("state"))).await
        }
        "purgeHostedWebhookDeadLetters" => {
            json(client.purge_hosted_webhook_dead_letters(
                id("room_id"),
                id("member_id"),
                &model::<models::WebhookDeadLettersRequest>(&body),
            ))
            .await
        }
        "putDatabaseConsent" => {
            json(
                client.put_database_consent(
                    id("name"),
                    &model::<models::DatabaseConsentEntry>(&body),
                ),
            )
            .await
        }
        "putDriveFile" => {
            json(client.put_drive_file(
                id("room_id"),
                id("channel_id"),
                &model::<models::DrivePutRequest>(&body),
            ))
            .await
        }
        "putGrant" => {
            json(client.put_grant(
                id("room_id"),
                id("channel_id"),
                &model::<models::PutGrantRequest>(&body),
            ))
            .await
        }
        "putReplicaGroup" => {
            json(
                client.put_replica_group(id("room_id"), &model::<models::ReplicaGroupInput>(&body)),
            )
            .await
        }
        "refreshRoom" => json(client.refresh_room(id("room_id"))).await,
        "registerMethod" => {
            json(client.register_method(id("room_id"), &model::<models::RPCMethod>(&body))).await
        }
        "releaseChannel" => json(client.release_channel(id("room_id"), id("channel_id"))).await,
        "releaseStateLease" => {
            json(client.release_state_lease(id("room_id"), id("state"), id("lock"))).await
        }
        "removeHostedMember" => {
            json(client.remove_hosted_member(id("room_id"), id("member_id"))).await
        }
        "removeMembership" => json(client.remove_membership(id("room_id"), id("member_id"))).await,
        "removeMethod" => json(client.remove_method(id("room_id"), id("method"))).await,
        "removeWebhook" => json(client.remove_webhook(id("room_id"), id("member_id"))).await,
        "replayHostedWebhookDeadLetters" => {
            json(client.replay_hosted_webhook_dead_letters(
                id("room_id"),
                id("member_id"),
                &model::<models::WebhookDeadLettersRequest>(&body),
            ))
            .await
        }
        "resetState" => json(client.reset_state(id("room_id"), id("state"))).await,
        "respondRequest" => {
            json(client.respond_request(
                id("room_id"),
                id("request_id"),
                &model::<models::RespondInput>(&body),
            ))
            .await
        }
        "resumeHostedWebhook" => {
            json(client.resume_hosted_webhook(id("room_id"), id("member_id"))).await
        }
        "resumeWebhook" => json(client.resume_webhook(id("room_id"), id("member_id"))).await,
        "retainChannel" => json(client.retain_channel(id("room_id"), id("channel_id"))).await,
        "revokeAppToken" => json(client.revoke_app_token(id("token_id"))).await,
        "revokeGrant" => {
            json(client.revoke_grant(
                id("room_id"),
                id("channel_id"),
                id("grant_id"),
                Some(&model::<models::RevokeGrantRequest>(&body)),
            ))
            .await
        }
        "revokeInvitation" => {
            json(client.revoke_invitation(id("room_id"), id("invitation_id"))).await
        }
        "revokeRole" => {
            json(client.revoke_role(
                id("room_id"),
                id("role_id"),
                id("member_id"),
                Some(&model::<models::RoleChangeRequest>(&body)),
            ))
            .await
        }
        "roomCapabilities" => json(client.room_capabilities(id("room_id"), Some("embed/v1"))).await,
        "rotateHostedWebhookSecret" => {
            json(client.rotate_hosted_webhook_secret(
                id("room_id"),
                id("member_id"),
                &model::<models::RotateWebhookSecretRequest>(&body),
            ))
            .await
        }
        "setAutoCatchUp" => {
            json(
                client
                    .set_auto_catch_up(id("room_id"), &model::<models::AutoCatchUpRequest>(&body)),
            )
            .await
        }
        "setHostedMemberRoles" => {
            json(client.set_hosted_member_roles(
                id("room_id"),
                id("member_id"),
                &model::<models::HostedMemberRolesRequest>(&body),
            ))
            .await
        }
        "snapshotState" => json(client.snapshot_state(id("room_id"), id("state"))).await,
        "startBackfill" => {
            json(client.start_backfill(
                id("room_id"),
                id("channel_id"),
                Some(&model::<models::BackfillRequest>(&body)),
            ))
            .await
        }
        "testHostedWebhook" => {
            json(client.test_hosted_webhook(id("room_id"), id("member_id"))).await
        }
        "unexposeRoomPort" => empty(client.unexpose_room_port(id("room_id"), id("name"))).await,
        "unkeepRoom" => json(client.unkeep_room(id("room_id"))).await,
        "updateChannel" => {
            json(client.update_channel(
                id("room_id"),
                id("channel_id"),
                &model::<models::UpdateChannelRequest>(&body),
            ))
            .await
        }
        "updateHostedWebhook" => {
            json(client.update_hosted_webhook(
                id("room_id"),
                id("member_id"),
                &model::<models::UpdateWebhookRequest>(&body),
            ))
            .await
        }
        "updateMemberProfile" => {
            json(client.update_member_profile(
                id("room_id"),
                &model::<models::MemberProfileRequest>(&body),
            ))
            .await
        }
        "updateRoomProfile" => {
            json(
                client.update_room_profile(
                    id("room_id"),
                    &model::<models::RoomProfileRequest>(&body),
                ),
            )
            .await
        }
        "watchState" => stream(client.watch_state(id("room_id"), id("state"))).await,
        "withdrawReplica" => json(client.withdraw_replica(id("room_id"), id("group"))).await,
        "acceptHostedWebhook" => {
            json(client.accept_hosted_webhook(id("room_id"), id("member_id"), &model(&body))).await
        }
        "acceptRoomStream" => {
            maybe_room(client.accept_room_stream(id("room_id"), id("listener_id"), Some(5))).await
        }
        "acquireStateLease" => {
            json(client.acquire_state_lease(id("room_id"), id("state"), id("lock"), &model(&body)))
                .await
        }
        "appMemberCallMethod" => {
            stream(client.app_member_call_method_stream(
                id("room_id"),
                id("member_id"),
                &model(&body),
            ))
            .await
        }
        "appMemberIncomingRequests" => {
            stream(client.app_member_incoming_requests_stream(
                id("room_id"),
                id("member_id"),
                &incoming_query(),
            ))
            .await
        }
        "callMethod" => stream(client.call_method_stream(id("room_id"), &model(&body))).await,
        "connectRoomPort" => room(client.connect_room_port(id("room_id"), &model(&body))).await,
        "deleteStateKey" => {
            json(client.delete_state_key(
                id("room_id"),
                id("state"),
                id("key"),
                &DeleteStateKeyQuery {
                    if_version: Some(3),
                    op_id: Some("sop_1".to_string()),
                    wait_ms: Some(500),
                },
            ))
            .await
        }
        "execRoomDatabase" => {
            json(client.exec_room_database(id("room_id"), id("name"), &model(&body))).await
        }
        "getChannelHistory" => {
            json(client.get_channel_history(
                id("room_id"),
                id("channel_id"),
                &HistoryQuery {
                    since: Some("btr_pub_1".into()),
                    since_seq: Some(7),
                    limit: Some(5),
                },
            ))
            .await
        }
        "getStatus" => json(client.get_status()).await,
        "incomingRequests" => {
            stream(client.incoming_requests_stream(id("room_id"), &incoming_query())).await
        }
        "listWhisperHistory" => {
            json(client.list_whisper_history(
                id("room_id"),
                &WhisperHistoryQuery {
                    since: Some(SINCE.into()),
                    limit: Some(10),
                },
            ))
            .await
        }
        "listenMessages" => {
            stream(client.listen_messages(
                id("room_id"),
                id("channel_id"),
                &ListenQuery {
                    retention: Some(Retention::ReceiverLocal),
                    persistence_backend: Some("local-encrypted".to_string()),
                    history: Some(true),
                    since: Some(SINCE.into()),
                    since_seq: Some(7),
                    relay_id: Some("relay-a".to_string()),
                    standby_relay_id: Some("relay-b".to_string()),
                    replace_primary: Some(true),
                },
            ))
            .await
        }
        "listenWhispers" => {
            stream(client.listen_whispers(
                id("room_id"),
                &WhisperListenQuery {
                    member_id: Some("btr_member_m".to_string()),
                    history: Some(true),
                    since: Some(Since::Time(
                        SystemTime::UNIX_EPOCH + Duration::from_secs(SINCE_SECONDS),
                    )),
                },
            ))
            .await
        }
        "openRoomStream" => room(client.open_room_stream(id("room_id"), &model(&body))).await,
        "queryRoomDatabase" => {
            stream(client.query_room_database_stream(id("room_id"), id("name"), &model(&body)))
                .await
        }
        "readEventInbox" => {
            json(client.read_event_inbox(
                id("consumer"),
                &EventInboxQuery {
                    wait: Some(Duration::from_secs(1)),
                    limit: Some(5),
                    mentions: Some(Mentions::Me),
                    whispers: Some(false),
                    rooms: Some(vec!["btr_room_r".to_string(), "btr_room_s".to_string()]),
                    since: Some(SINCE.into()),
                },
            ))
            .await
        }
        "readInboxObject" => {
            download(client.read_inbox_object(id("room_id"), id("transfer_id"), Some("bytes=0-1")))
                .await
        }
        "setStateKey" => {
            json(client.set_state_key(id("room_id"), id("state"), id("key"), &model(&body))).await
        }
        "streamEvents" => {
            stream(client.stream_events(&EventStreamQuery {
                rooms: Some(vec!["btr_room_r".to_string()]),
                types: Some(vec!["message".to_string(), "whisper".to_string()]),
                mentions: Some(Mentions::Me),
                since: Some("e1".into()),
            }))
            .await
        }
        "whisper" => {
            json(client.whisper(
                id("room_id"),
                id("member_id"),
                model::<models::WhisperRequest>(&body),
            ))
            .await
        }
        "writeStateOps" => {
            json(client.write_state_ops(id("room_id"), id("state"), &model(&body))).await
        }
        other => panic!("{other} has no method"),
    }
}

/// The method returns the operation's answer (its one-field envelope unwrapped).
fn check_answer(operation: &AgentApiOperation, outcome: &Outcome) {
    let id = operation.operation_id;
    if operation.stream || operation.stream_line.is_some() && matches!(outcome, Outcome::Stream) {
        assert!(matches!(outcome, Outcome::Stream), "{id}: {outcome:?}");
    } else if operation.upgrade {
        assert!(matches!(outcome, Outcome::Room), "{id}: {outcome:?}");
    } else if operation.status[0] == 204 {
        assert!(matches!(outcome, Outcome::Empty), "{id}: {outcome:?}");
    } else if operation.response == Some("binary") {
        assert!(
            matches!(outcome, Outcome::Download(206, bytes) if bytes == &[1, 2]),
            "{id}: {outcome:?}"
        );
    } else if operation
        .response
        .is_some_and(|response| response.starts_with("Vec<"))
    {
        assert!(
            matches!(outcome, Outcome::Json(Value::Array(items)) if items.is_empty()),
            "{id}: a null array reads as []"
        );
    } else {
        assert!(matches!(outcome, Outcome::Json(_)), "{id}: {outcome:?}");
    }
}

#[test]
fn every_operation_has_a_method_and_the_table_follows_the_contract() {
    let ids = spec::operation_ids();
    assert_eq!(ids.len(), 161);
    let table: BTreeSet<&str> = AGENT_API_OPERATIONS
        .iter()
        .map(|operation| operation.operation_id)
        .collect();
    assert_eq!(
        ids.iter().map(String::as_str).collect::<BTreeSet<_>>(),
        table
    );
    assert_eq!(
        AGENT_API_VERSION,
        spec::spec()["info"]["x-beam-local-api-version"]
            .as_u64()
            .unwrap() as u32
    );
    assert_eq!(AGENT_API_VERSION, 14);
    for operation in AGENT_API_OPERATIONS.iter() {
        let (path, method, _) = operation_of(operation.operation_id);
        assert_eq!(operation.path, path, "{}", operation.operation_id);
        assert_eq!(
            operation.method,
            method.to_uppercase(),
            "{}",
            operation.operation_id
        );
    }
}

#[test]
fn every_schema_has_a_type_with_its_fields_and_required_fields() {
    let strict: BTreeSet<String> = codegen::request_only(&spec::spec_text()).unwrap();
    assert_eq!(generated_schemas::SCHEMAS.len(), schemas().len());
    for (name, schema) in schemas() {
        assert!(
            generated_schemas::SCHEMAS.contains(&name.as_str()),
            "schema {name} has no type"
        );
        let value = sample(schema);
        let read = generated_schemas::round_trip(name, value.clone())
            .unwrap_or_else(|| panic!("schema {name} has no type"))
            .unwrap_or_else(|error| panic!("{name} reads its sample: {error}"));
        assert!(
            same(&read, &value),
            "{name} keeps every field: {read} != {value}"
        );
        let Some(properties) = schema
            .get("properties")
            .and_then(Value::as_object)
            .filter(|properties| !properties.is_empty())
        else {
            continue;
        };
        let fields: BTreeSet<&str> = generated_schemas::fields(name)
            .unwrap_or_else(|| panic!("{name} has no fields"))
            .iter()
            .copied()
            .collect();
        let documented: BTreeSet<&str> = properties.keys().map(String::as_str).collect();
        assert_eq!(fields, documented, "{name} has the schema's fields");
        let mut required: BTreeSet<&str> = schema
            .get("required")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect();
        if !strict.contains(name) {
            // A field an older agent may leave out is optional when read.
            required.remove("content_verified");
        }
        let Value::Object(object) = &value else {
            continue;
        };
        for field in properties.keys() {
            if !object.contains_key(field) {
                continue; // a field the oneOf leaves out of the sample
            }
            let mut without = object.clone();
            without.remove(field);
            let refused = generated_schemas::round_trip(name, Value::Object(without))
                .unwrap()
                .is_err();
            assert_eq!(
                refused,
                required.contains(field.as_str()),
                "{name}.{field} is required: {}",
                required.contains(field.as_str())
            );
        }
    }
}

#[test]
fn a_request_refuses_unknown_fields_and_an_answer_keeps_them() {
    let mut request = sample(schema("CreateRoomRequest"));
    request["bogus"] = json!(1);
    assert!(serde_json::from_value::<models::CreateRoomRequest>(request).is_err());
    let mut answer = sample(schema("Status"));
    answer["added_later"] = json!(1);
    let status: models::Status = serde_json::from_value(answer).unwrap();
    assert_eq!(status.extra.get("added_later"), Some(&json!(1)));
}

#[test]
fn a_request_whose_fields_exclude_each_other_takes_exactly_one() {
    let publish = models::PublishRequest {
        literal: Some("hi".to_string()),
        ..Default::default()
    };
    assert!(publish.check_exactly_one().is_ok());
    let whisper = models::WhisperRequest {
        payload_base64: Some("AQ==".to_string()),
        content_type: Some("application/octet-stream".to_string()),
        ..Default::default()
    };
    assert!(whisper.check_exactly_one().is_ok());
    for bad in [
        json!({"content_type": "text/plain"}),
        json!({"literal": "hi", "payload_base64": "AQ=="}),
    ] {
        let request: models::PublishRequest = serde_json::from_value(bad).unwrap();
        assert!(request.check_exactly_one().is_err());
    }
}

#[test]
fn an_optional_array_sent_as_null_reads_as_empty_and_an_absent_one_as_none() {
    let mut result = sample(schema("PublishResult"));
    result["delivered_member_ids"] = Value::Null;
    result.as_object_mut().unwrap().remove("receipts");
    let read: models::PublishResult = serde_json::from_value(result).unwrap();
    assert_eq!(read.delivered_member_ids, Some(Vec::new()));
    assert_eq!(read.receipts, None);
}

#[tokio::test]
async fn each_operation_sends_what_the_contract_documents() {
    let agent = recording_agent(all_capabilities()).await;
    for operation in AGENT_API_OPERATIONS.iter() {
        check_operation(&agent, operation).await;
    }
}

async fn check_operation(agent: &FakeAgent, operation: &AgentApiOperation) {
    let id_ = operation.operation_id;
    agent.clear();
    let client = client_of(agent);
    let schema = body_schema(id_);
    let body = schema.map(sample);
    let outcome = call(&client, id_, &body)
        .await
        .unwrap_or_else(|error| panic!("{id_}: {error}"));
    check_answer(operation, &outcome);

    let requests = agent.requests();
    let needs_status = operation.stability == Stability::Experimental
        || (id_ == "acceptHostedWebhook"
            && body.as_ref().is_some_and(|body| !body["exec"].is_null()));
    let sent: Vec<&Request> = requests
        .iter()
        .filter(|request| id_ == "getStatus" || request.path != "/v1/status")
        .collect();
    assert_eq!(
        requests.len() - sent.len(),
        usize::from(needs_status),
        "{id_}: reads the status first only when needed"
    );
    assert_eq!(sent.len(), 1, "{id_}: one request");
    let request = sent[0];

    let (path, method, _) = operation_of(id_);
    assert_eq!(request.method, method.to_uppercase(), "{id_}");
    let mut expected = path;
    for name in operation.path_params {
        expected = expected.replace(&format!("{{{name}}}"), &encode(id(name)));
    }
    assert_eq!(request.path, expected, "{id_}");
    let query = expected_query(id_);
    if !query.is_empty() {
        let mut names: Vec<&str> = request
            .query
            .split('&')
            .map(|pair| pair.split('=').next().unwrap())
            .collect();
        names.sort();
        let mut documented = operation.query.to_vec();
        documented.sort();
        assert_eq!(names, documented, "{id_}: every documented query parameter");
    }
    assert_eq!(request.query, query, "{id_}: the query values");

    assert_eq!(request.header("beam-local-api-min"), Some("14"), "{id_}");
    assert_eq!(request.header("beam-local-api-max"), Some("14"), "{id_}");
    assert_eq!(
        request.header("beam-client"),
        Some("conformance/1.0.0"),
        "{id_}"
    );
    assert_eq!(
        request.header("beam-cli-version"),
        None,
        "{id_}: Beam-CLI-Version is the Beam CLI's own"
    );
    assert_eq!(
        request.header("idempotency-key").is_some(),
        operation.idempotent,
        "{id_}: Idempotency-Key where documented"
    );
    let streamed = operation.stream_line.is_some()
        && (body
            .as_ref()
            .is_some_and(|body| body["stream"] == json!(true))
            || request.query.contains("stream=true"));
    let media = if streamed {
        NDJSON
    } else {
        operation.media.unwrap_or("application/json")
    };
    if operation.upgrade {
        assert_eq!(request.header("connection"), Some("Upgrade"), "{id_}");
        assert_eq!(
            request.header("upgrade"),
            Some("beam-room-stream/1"),
            "{id_}"
        );
    }
    let accept = if media == "application/json" {
        media.to_string()
    } else {
        format!("{media}, application/json")
    };
    assert_eq!(request.header("accept"), Some(accept.as_str()), "{id_}");
    let documented: BTreeSet<String> = operation
        .headers
        .iter()
        .map(|name| name.to_ascii_lowercase())
        .collect();
    for (name, _) in &request.header_list {
        let allowed = documented.contains(name)
            || [
                "accept",
                "content-type",
                "content-length",
                "host",
                "accept-encoding",
                "connection",
                "user-agent",
            ]
            .contains(&name.as_str());
        assert!(allowed, "header {name} is not documented for {id_}");
    }

    match schema {
        Some(schema) => {
            assert_eq!(
                request.header("content-type"),
                Some("application/json"),
                "{id_}"
            );
            let sent_body: Value = serde_json::from_slice(&request.raw_body).unwrap();
            assert_eq!(
                violations(&sent_body, schema, "$"),
                Vec::<String>::new(),
                "{id_}: the body matches the request schema"
            );
            assert!(
                same(&sent_body, body.as_ref().unwrap()),
                "{id_}: every field of the body is passed through: {sent_body} != {}",
                body.as_ref().unwrap()
            );
        }
        None => assert!(request.raw_body.is_empty(), "{id_} takes no body"),
    }
}

#[tokio::test]
async fn each_experimental_operation_is_refused_without_its_capability() {
    let agent = recording_agent(Vec::new()).await;
    let experimental: Vec<&AgentApiOperation> = AGENT_API_OPERATIONS
        .iter()
        .filter(|operation| operation.stability == Stability::Experimental)
        .collect();
    assert_eq!(experimental.len(), 103);
    for operation in experimental {
        agent.clear();
        let client = client_of(&agent);
        let body = body_schema(operation.operation_id).map(sample);
        match call(&client, operation.operation_id, &body).await {
            Err(AgentApiError::CapabilityUnavailable {
                capability,
                operation: method,
            }) => {
                assert_eq!(
                    Some(capability.as_str()),
                    operation.capability,
                    "{}",
                    operation.operation_id
                );
                assert_eq!(method, spec_snake(operation.operation_id));
            }
            other => panic!("{}: {other:?}", operation.operation_id),
        }
        let paths: Vec<String> = agent
            .requests()
            .into_iter()
            .map(|request| request.path)
            .collect();
        assert_eq!(
            paths,
            vec!["/v1/status"],
            "{}: only the status was read",
            operation.operation_id
        );
    }
}

fn spec_snake(operation_id: &str) -> String {
    codegen::snake(operation_id)
}

#[tokio::test]
async fn an_exec_accept_needs_the_exec_capability_and_a_url_accept_does_not() {
    let agent = recording_agent(vec!["btr.webhook.host".to_string()]).await;
    let client = client_of(&agent);
    let exec: models::AcceptWebhookRequest =
        serde_json::from_value(json!({"exec": {"command": ["bot"], "dir": "/srv/bot"}})).unwrap();
    let refused = client
        .accept_hosted_webhook("btr_room_r", "btr_member_m", &exec)
        .await;
    assert!(
        matches!(refused, Err(AgentApiError::CapabilityUnavailable { .. })),
        "{refused:?}"
    );
    let url = models::AcceptWebhookRequest {
        url: Some("https://hooks.example/bot".to_string()),
        secret: Some("s".to_string()),
        ..Default::default()
    };
    client
        .accept_hosted_webhook("btr_room_r", "btr_member_m", &url)
        .await
        .unwrap();
    let last: Vec<String> = agent
        .requests()
        .iter()
        .map(|request| request.path.rsplit('/').next().unwrap().to_string())
        .collect();
    assert_eq!(last, vec!["status", "accept"]);
}

#[tokio::test]
async fn an_operation_whose_body_is_required_but_has_no_field_sends_an_empty_object() {
    let agent = recording_agent(all_capabilities()).await;
    let client = client_of(&agent);
    client
        .close_channel("btr_room_r", "btr_channel_c", None)
        .await
        .unwrap();
    client
        .revoke_grant("btr_room_r", "btr_channel_c", "btr_grant_g", None)
        .await
        .unwrap();
    client
        .delete_role("btr_room_r", "role", None)
        .await
        .unwrap();
    client.create_invitation("btr_room_r", None).await.unwrap();
    for request in agent
        .requests()
        .iter()
        .filter(|request| request.path != "/v1/status")
    {
        assert_eq!(request.raw_body, b"{}", "{}", request.path);
    }
}

#[tokio::test]
async fn publish_and_whisper_send_a_request_of_the_contract() {
    let agent = recording_agent(all_capabilities()).await;
    let client = client_of(&agent);
    client
        .publish("btr_room_r", "btr_channel_c", "hello")
        .await
        .unwrap();
    client
        .publish(
            "btr_room_r",
            "btr_channel_c",
            Message::bytes(vec![1, 2, 3])
                .retention(Retention::SenderLocal)
                .hop(2),
        )
        .await
        .unwrap();
    client
        .whisper("btr_room_r", "btr_member_m", "psst")
        .await
        .unwrap();
    let mut cbor = models::WhisperRequest::from(&[4u8][..]);
    cbor.content_type = Some("application/cbor".to_string());
    client
        .whisper("btr_room_r", "btr_member_m", cbor)
        .await
        .unwrap();
    let bodies: Vec<Value> = agent
        .requests()
        .iter()
        .map(|request| request.body.clone().unwrap())
        .collect();
    for body in &bodies[..2] {
        assert_eq!(
            violations(body, schema("PublishRequest"), "$"),
            Vec::<String>::new()
        );
    }
    for body in &bodies[2..] {
        assert_eq!(
            violations(body, schema("WhisperRequest"), "$"),
            Vec::<String>::new()
        );
    }
    assert_eq!(
        bodies[0],
        json!({"literal": "hello", "content_type": "text/plain", "persistence": {"mode": "none"}})
    );
    assert_eq!(
        bodies[1],
        json!({
            "payload_base64": "AQID",
            "content_type": "application/octet-stream",
            "persistence": {"mode": "sender_local", "backend_ref": "local-encrypted"},
            "hop": 2,
        })
    );
    assert_eq!(
        bodies[2],
        json!({"text": "psst", "content_type": "text/plain"})
    );
    assert_eq!(
        bodies[3],
        json!({"payload_base64": "BA==", "content_type": "application/cbor"})
    );
}

#[tokio::test]
async fn a_union_answer_is_the_schema_whose_fields_it_carries() {
    let agent = FakeAgent::start(|request, mut answer| async move {
        if request.path == "/v1/status" {
            return Some(answer);
        }
        if request.path.contains("/btr_pub_s") {
            answer
                .reply(
                    200,
                    json!({"status": {"state": "uploading", "progress": 3}}),
                )
                .await;
        } else {
            answer
                .reply(200, json!({"status": sample(schema("ObjectView"))}))
                .await;
        }
        None
    })
    .await;
    let client = BeamLocalAgentClient::with_socket(&agent.socket_path).unwrap();
    let object = client
        .get_object_status("btr_room_r", "btr_channel_c", "btr_pub_o")
        .await
        .unwrap();
    assert!(
        matches!(
            object,
            models::ObjectViewOrStorageObjectStatus::ObjectView(_)
        ),
        "{object:?}"
    );
    let storage = client
        .get_object_status("btr_room_r", "btr_channel_c", "btr_pub_s")
        .await
        .unwrap();
    let mut expected = Map::new();
    expected.insert("state".to_string(), json!("uploading"));
    expected.insert("progress".to_string(), json!(3));
    assert_eq!(
        storage,
        models::ObjectViewOrStorageObjectStatus::StorageObjectStatus(expected),
        "a Studio storage status stays a plain map"
    );
}

#[tokio::test]
async fn an_answer_off_its_union_or_without_its_envelope_field_is_refused() {
    let agent = FakeAgent::start(|request, mut answer| async move {
        if request.path == "/v1/status" {
            let mut status = sample(schema("Status"));
            status["capabilities"] = json!(all_capabilities());
            answer.reply(200, status).await;
        } else if request.path.contains("/btr_pub_bad") {
            answer
                .reply(200, json!({"status": {"publisher": "not an object"}}))
                .await;
        } else if request.path.contains("/btr_pub_none") {
            answer.reply(200, json!({"other": 1})).await;
        } else {
            answer.reply(200, json!({})).await;
        }
        None
    })
    .await;
    let client = BeamLocalAgentClient::with_socket(&agent.socket_path).unwrap();
    for publication in ["btr_pub_bad", "btr_pub_none"] {
        let refused = client
            .get_object_status("btr_room_r", "btr_channel_c", publication)
            .await;
        assert!(
            matches!(refused, Err(AgentApiError::Api(_))),
            "{publication}: {refused:?}"
        );
    }
    let rooms = client.list_rooms().await;
    assert!(
        matches!(rooms, Err(AgentApiError::Api(_))),
        "a list envelope must be present: {rooms:?}"
    );
}

#[tokio::test]
async fn request_merges_headers_by_name_and_reads_a_key_given_as_a_header() {
    let agent = FakeAgent::start(|_, mut answer| async move {
        answer.reply(200, json!({})).await;
        None
    })
    .await;
    let client = BeamLocalAgentClient::with_socket(&agent.socket_path).unwrap();
    client
        .request("POST", "/v1/custom")
        .header("Accept", "text/plain")
        .header("Beam-Local-API-Min", "1")
        .header("Idempotency-Key", "hdr-1")
        .header("X-Trace", "t1")
        .await
        .unwrap();
    let request = &agent.requests()[0];
    assert_eq!(request.headers_named("accept"), vec!["application/json"]);
    assert_eq!(
        request.headers_named("beam-local-api-min"),
        vec![AGENT_API_VERSION.to_string()]
    );
    assert_eq!(request.headers_named("idempotency-key"), vec!["hdr-1"]);
    assert_eq!(request.header("x-trace"), Some("t1"));
}

#[tokio::test]
async fn answers_are_read_along_their_schemas() {
    let agent = recording_agent(all_capabilities()).await;
    let client = client_of(&agent);
    assert_eq!(
        client.list_rooms().await.unwrap(),
        Vec::new(),
        "a null array reads as []"
    );
    client.get_room("btr_room_r").await.unwrap();
    let status = client
        .get_object_status("btr_room_r", "btr_channel_c", "btr_pub_p")
        .await
        .unwrap();
    assert!(
        matches!(
            status,
            models::ObjectViewOrStorageObjectStatus::ObjectView(_)
        ),
        "the one-field envelope is unwrapped"
    );
    let page = client
        .history("btr_room_r", "btr_channel_c", &HistoryQuery::default())
        .await
        .unwrap();
    assert_eq!(
        page.messages[0].data().unwrap(),
        vec![1],
        "a message's payload decodes"
    );
}
