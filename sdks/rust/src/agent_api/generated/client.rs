// Generated from specs/agent-api/openapi.json by tools/agent-api-codegen. Do not edit:
// run `cargo run -p beam-agent-api-codegen` in sdks/rust after the contract changes.

//! The client methods of the operations whose arguments the contract alone describes: the
//! path parameters in the path's order, then the query parameters, then the body.
//! `client.rs` writes the others.

#![allow(clippy::doc_lazy_continuation)]

use serde_json::{Map, Value};

use super::models;
use crate::agent_api::{AgentCall, AgentStream, BeamLocalAgentClient};

impl BeamLocalAgentClient {
    /// Accept a hosted member.
    ///
    /// Accepts, as the host, a delegation proposed to this agent, then creates and starts the member's bundle with the roles given. Owner only.
    ///
    /// Errors: `400 invalid_request`, `403 permission_denied` (another host), `404 not_found`, `409` (the delegation expired or the member is not waiting; `hosted_members_upgrade_required` when an agent of the room, possibly this one, predates hosted members: the message counts them and names no other member).
    ///
    /// `POST /v1/rooms/{room_id}/hosted-members/{member_id}/accept` (`acceptHostedMember`): experimental, served while the agent lists `btr.member.host.v1`, which the client checks first.
    pub fn accept_hosted_member(&self, room_id: &str, member_id: &str, body: Option<&models::AcceptHostedMemberRequest>) -> AgentCall<'_, models::HostedMember> {
        self.operation("acceptHostedMember")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .optional_body(body)
            .json()
    }

    /// Commit a consumer's cursor.
    ///
    /// `POST /v1/inbox/{consumer}/ack` (`ackEventInbox`): experimental, served while the agent lists `btr.inbox.v1`, which the client checks first.
    pub fn ack_event_inbox(&self, consumer: &str, body: &models::EventInboxAckRequest) -> AgentCall<'_, models::EventInboxAck> {
        self.operation("ackEventInbox")
            .path("consumer", consumer)
            .body(body)
            .json()
    }

    /// Cancel a call (app member).
    ///
    /// As the app or hosted member (RP7b), through the member's own room RPC service on its host: its journal, its methods and its capability ads, signed by the host; its frames go as worker/v1 workloads to the host. App-token scope `app-members:act` (every such token is bound to one member, `member_id`). The member must be one this agent runs in `room_id`; a token restricted to rooms reaches only members of those rooms. Errors besides the agent route's: `403 app_token_member_denied`, `403 app_token_room_denied`, `404 hosted_member_not_found`, `409 hosted_member_not_running`, `501 btr_capability_unavailable` (the host runs no room RPC in bundles).
    ///
    /// Sends a cancel for a live outgoing call. The responder ends its handler and answers `error cancelled`, which ends the call. App-token scope `rpc:call`.
    ///
    /// Errors: `404 call_not_found`, `502 send_failed`.
    ///
    /// `POST /v1/rooms/{room_id}/app-members/{member_id}/requests/{request_id}/cancel` (`appMemberCancelCall`): experimental, served while the agent lists `btr.room.rpc`, which the client checks first.
    pub fn app_member_cancel_call(&self, room_id: &str, member_id: &str, request_id: &str, body: Option<&Map<String, Value>>) -> AgentCall<'_, models::AppMemberCancelCallResponse> {
        self.operation("appMemberCancelCall")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .path("request_id", request_id)
            .optional_body(body)
            .json()
    }

    /// Methods served (app member).
    ///
    /// As the app or hosted member (RP7b), through the member's own room RPC service on its host: its journal, its methods and its capability ads, signed by the host; its frames go as worker/v1 workloads to the host. App-token scope `app-members:act` (every such token is bound to one member, `member_id`). The member must be one this agent runs in `room_id`; a token restricted to rooms reaches only members of those rooms. Errors besides the agent route's: `403 app_token_member_denied`, `403 app_token_room_denied`, `404 hosted_member_not_found`, `409 hosted_member_not_running`, `501 btr_capability_unavailable` (the host runs no room RPC in bundles).
    ///
    /// The methods this member serves in the room. App-token scope `rpc:serve`.
    ///
    /// `GET /v1/rooms/{room_id}/app-members/{member_id}/methods` (`appMemberListMethods`): experimental, served while the agent lists `btr.room.rpc`, which the client checks first.
    pub fn app_member_list_methods(&self, room_id: &str, member_id: &str) -> AgentCall<'_, models::AppMemberListMethodsResponse> {
        self.operation("appMemberListMethods")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .json()
    }

    /// Serve a method (app member).
    ///
    /// As the app or hosted member (RP7b), through the member's own room RPC service on its host: its journal, its methods and its capability ads, signed by the host; its frames go as worker/v1 workloads to the host. App-token scope `app-members:act` (every such token is bound to one member, `member_id`). The member must be one this agent runs in `room_id`; a token restricted to rooms reaches only members of those rooms. Errors besides the agent route's: `403 app_token_member_denied`, `403 app_token_room_denied`, `404 hosted_member_not_found`, `409 hosted_member_not_running`, `501 btr_capability_unavailable` (the host runs no room RPC in bundles).
    ///
    /// Registers (or replaces) a method this member serves in the room, with its delivery: `poll` (long-poll `GET …/requests/incoming`), `stream` (an NDJSON stream of the same route) or `webhook` (the agent POSTs each request to `webhook_url`: https, or http on loopback; an `application/x-ndjson` answer streams `part`/`final`/`error` lines, any other 2xx answer is the final payload). Registrations survive restarts and are published in this member's capability ad. App-token scope `rpc:serve`; the member must hold `rpc.respond`.
    ///
    /// Errors: `400 invalid_method`, `400 invalid_delivery`, `400 invalid_webhook_url`, `400 invalid_max_concurrency`, `403 permission_denied`, `409 methods_limit_reached`.
    ///
    /// `POST /v1/rooms/{room_id}/app-members/{member_id}/methods` (`appMemberRegisterMethod`): experimental, served while the agent lists `btr.room.rpc`, which the client checks first.
    pub fn app_member_register_method(&self, room_id: &str, member_id: &str, body: &models::RPCMethod) -> AgentCall<'_, models::RPCMethod> {
        self.operation("appMemberRegisterMethod")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .body(body)
            .json()
    }

    /// Stop serving a method (app member).
    ///
    /// As the app or hosted member (RP7b), through the member's own room RPC service on its host: its journal, its methods and its capability ads, signed by the host; its frames go as worker/v1 workloads to the host. App-token scope `app-members:act` (every such token is bound to one member, `member_id`). The member must be one this agent runs in `room_id`; a token restricted to rooms reaches only members of those rooms. Errors besides the agent route's: `403 app_token_member_denied`, `403 app_token_room_denied`, `404 hosted_member_not_found`, `409 hosted_member_not_running`, `501 btr_capability_unavailable` (the host runs no room RPC in bundles).
    ///
    /// Unregisters a method; its requests no app took yet end with `method_not_found`. App-token scope `rpc:serve`.
    ///
    /// Errors: `404 method_not_found`.
    ///
    /// `DELETE /v1/rooms/{room_id}/app-members/{member_id}/methods/{method}` (`appMemberRemoveMethod`): experimental, served while the agent lists `btr.room.rpc`, which the client checks first.
    pub fn app_member_remove_method(&self, room_id: &str, member_id: &str, method: &str) -> AgentCall<'_, models::AppMemberRemoveMethodResponse> {
        self.operation("appMemberRemoveMethod")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .path("method", method)
            .json()
    }

    /// Answer a request (app member).
    ///
    /// As the app or hosted member (RP7b), through the member's own room RPC service on its host: its journal, its methods and its capability ads, signed by the host; its frames go as worker/v1 workloads to the host. App-token scope `app-members:act` (every such token is bound to one member, `member_id`). The member must be one this agent runs in `room_id`; a token restricted to rooms reaches only members of those rooms. Errors besides the agent route's: `403 app_token_member_denied`, `403 app_token_room_denied`, `404 hosted_member_not_found`, `409 hosted_member_not_running`, `501 btr_capability_unavailable` (the host runs no room RPC in bundles).
    ///
    /// Sends a `part` (numbered in order), the `final` answer or an `error` for an incoming request, from the app that holds it: `claim_token` is the token received with the request. A part whose send failed may be sent again. `caller_member_id` is needed only when two callers used the same request id. An `error` with `retryable: true` says the request may run again: a retry with the same request id runs it again; any other end is replayed to a retry. App-token scope `rpc:serve`.
    ///
    /// Errors: `400 invalid_type`, `400 invalid_error`, `400 invalid_payload`, `400 claim_token_required`, `404 request_not_found`, `409 caller_required`, `409 too_many_parts`, `410 request_ended` (answered, cancelled or past its deadline), `410 claim_released` (the request went back to the queue: another app answers it), `502 send_failed` (retryable), `503 journal_unavailable` (retryable: the part could not be recorded for a replay and was not sent).
    ///
    /// `POST /v1/rooms/{room_id}/app-members/{member_id}/requests/{request_id}/respond` (`appMemberRespondRequest`): experimental, served while the agent lists `btr.room.rpc`, which the client checks first.
    pub fn app_member_respond_request(&self, room_id: &str, member_id: &str, request_id: &str, body: &models::RespondInput) -> AgentCall<'_, models::RespondResult> {
        self.operation("appMemberRespondRequest")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .path("request_id", request_id)
            .body(body)
            .json()
    }

    /// Capability ads and discovery (app member).
    ///
    /// As the app or hosted member (RP7b), through the member's own room RPC service on its host: its journal, its methods and its capability ads, signed by the host; its frames go as worker/v1 workloads to the host. App-token scope `app-members:act` (every such token is bound to one member, `member_id`). The member must be one this agent runs in `room_id`; a token restricted to rooms reaches only members of those rooms. Errors besides the agent route's: `403 app_token_member_denied`, `403 app_token_room_denied`, `404 hosted_member_not_found`, `409 hosted_member_not_running`, `501 btr_capability_unavailable` (the host runs no room RPC in bundles).
    ///
    /// The latest valid capability ad (capability-ad/v1) of every active member, this member's own included, and the ads rejected recently (`rejected`, `rejections` by reason). An ad is kept only when its Ed25519 signature verifies, its publisher (MLS-authenticated) is its member, its agent id is the member's, its signing key is the identity key the coordinator registered for that agent (`GET /rooms/{room}/memberships/{member}/agent-key` on the coordinator), and it has not expired. With `method`, the members whose ad lists it and who hold `rpc.respond`, the least loaded first. App-token scope `rpc:call`.
    ///
    /// `GET /v1/rooms/{room_id}/app-members/{member_id}/capabilities` (`appMemberRoomCapabilities`): experimental, served while the agent lists `btr.room.rpc`, which the client checks first.
    pub fn app_member_room_capabilities(&self, room_id: &str, member_id: &str, method: Option<&str>) -> AgentCall<'_, models::CapabilitiesOrDiscovery> {
        self.operation("appMemberRoomCapabilities")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .query("method", method)
            .json()
    }

    /// Assign a role to a member.
    ///
    /// The request body is required; send `{}` when no field applies.
    ///
    /// `PUT /v1/rooms/{room_id}/roles/{role_id}/members/{member_id}` (`assignRole`): stable, capability `btr.rooms`; a change under an `Idempotency-Key` (fresh unless the call names one).
    pub fn assign_role(&self, room_id: &str, role_id: &str, member_id: &str, body: Option<&models::RoleChangeRequest>) -> AgentCall<'_, models::MemberRoleResult> {
        self.operation("assignRole")
            .path("room_id", room_id)
            .path("role_id", role_id)
            .path("member_id", member_id)
            .optional_body(body)
            .json()
    }

    /// Cancel a call.
    ///
    /// Sends a cancel for a live outgoing call. The responder ends its handler and answers `error cancelled`, which ends the call. App-token scope `rpc:call`.
    ///
    /// Errors: `404 call_not_found`, `502 send_failed`.
    ///
    /// `POST /v1/rooms/{room_id}/requests/{request_id}/cancel` (`cancelCall`): experimental, served while the agent lists `btr.room.rpc`, which the client checks first.
    pub fn cancel_call(&self, room_id: &str, request_id: &str, body: Option<&Map<String, Value>>) -> AgentCall<'_, models::CancelCallResponse> {
        self.operation("cancelCall")
            .path("room_id", room_id)
            .path("request_id", request_id)
            .optional_body(body)
            .json()
    }

    /// Cancel an object publication.
    ///
    /// Only the cancel of a Studio storage publication takes an `Idempotency-Key` header.
    ///
    /// `POST /v1/rooms/{room_id}/channels/{channel_id}/objects/{publication_id}/cancel` (`cancelObject`): stable, capability `btr.object.publish`.
    pub fn cancel_object(&self, room_id: &str, channel_id: &str, publication_id: &str) -> AgentCall<'_, models::ObjectPublisherViewOrStorageObjectStatus> {
        self.operation("cancelObject")
            .path("room_id", room_id)
            .path("channel_id", channel_id)
            .path("publication_id", publication_id)
            .json()
    }

    /// Compare-and-set a register.
    ///
    /// Write the register when its version is `if_version` (0: absent), or delete it. `409 version_mismatch` with the current register otherwise. App-token scope `state:write`.
    ///
    /// `PUT /v1/rooms/{room_id}/states/{state}/registers/{name}` (`casStateRegister`): experimental, served while the agent lists `btr.room.state`, which the client checks first.
    pub fn cas_state_register(&self, room_id: &str, state: &str, name: &str, body: &models::RegisterInput) -> AgentCall<'_, models::RegisterView> {
        self.operation("casStateRegister")
            .path("room_id", room_id)
            .path("state", state)
            .path("name", name)
            .body(body)
            .json()
    }

    /// Catch up missed objects.
    ///
    /// Asks the room's depots for the objects this member missed: those addressed to it whose delivery ended without the object, and those depots keep that it never received (it joined later, within the room's history visibility). Each depot re-sends to this member alone; the answer lists the re-sends asked. App-token scope `drive:read`.
    ///
    /// `POST /v1/rooms/{room_id}/objects/catch-up` (`catchUpObjects`): experimental, served while the agent lists `btr.room.keeper`, which the client checks first.
    pub fn catch_up_objects(&self, room_id: &str, body: Option<&models::CatchUpRequest>) -> AgentCall<'_, models::CatchUpResult> {
        self.operation("catchUpObjects")
            .path("room_id", room_id)
            .optional_body(body)
            .json()
    }

    /// Close a channel.
    ///
    /// The request body is required; send `{}` when no field applies.
    ///
    /// `POST /v1/rooms/{room_id}/channels/{channel_id}/close` (`closeChannel`): stable, capability `btr.rooms`; a change under an `Idempotency-Key` (fresh unless the call names one).
    pub fn close_channel(&self, room_id: &str, channel_id: &str, body: Option<&models::CloseChannelRequest>) -> AgentCall<'_, models::ChannelResult> {
        self.operation("closeChannel")
            .path("room_id", room_id)
            .path("channel_id", channel_id)
            .optional_body(body)
            .json()
    }

    /// Close a room (owner).
    ///
    /// `POST /v1/rooms/{room_id}/close` (`closeRoom`): stable, capability `btr.rooms`; a change under an `Idempotency-Key` (fresh unless the call names one).
    pub fn close_room(&self, room_id: &str) -> AgentCall<'_, models::RoomRecord> {
        self.operation("closeRoom")
            .path("room_id", room_id)
            .json()
    }

    /// Join as an app member.
    ///
    /// Redeems an invitation for an app member hosted by this agent: the coordinator creates a membership of kind `app` with its own member id, handle and name, and this agent creates and starts its member bundle (own keys and MLS leaf). The invitation's issuer must hold `members.apps`. Owner only.
    ///
    /// Errors: `400 invalid_request`, `403 permission_denied` (the issuer lacks `members.apps`), `409 conflict` (handle taken).
    ///
    /// `POST /v1/rooms/{room_id}/app-members` (`createAppMember`): experimental, served while the agent lists `btr.member.host.v1`, which the client checks first.
    pub fn create_app_member(&self, room_id: &str, body: &models::CreateAppMemberRequest) -> AgentCall<'_, models::HostedMember> {
        self.operation("createAppMember")
            .path("room_id", room_id)
            .body(body)
            .json()
    }

    /// Create an app token.
    ///
    /// Owner only. The answer is the only time the token is shown; the agent keeps its SHA-256 only.
    ///
    /// `POST /v1/app-tokens` (`createAppToken`): experimental, served while the agent lists `local.api.tokens`, which the client checks first.
    pub fn create_app_token(&self, body: &models::AppTokenRequest) -> AgentCall<'_, models::AppTokenCreated> {
        self.operation("createAppToken")
            .body(body)
            .json()
    }

    /// Create a channel.
    ///
    /// Creates typed channel metadata. The channel starts in `draft` and carries traffic once the MLS automation activates its key epoch (watch `state` or `GET .../provisioning`). Coordinator refusals keep the coordinator's status, code, `retryable` and `details` (for example `403 permission_denied`, `409` on a stale `expected_*`, `503 unavailable`).
    ///
    /// `POST /v1/rooms/{room_id}/channels` (`createChannel`): stable, capability `btr.rooms`; a change under an `Idempotency-Key` (fresh unless the call names one).
    pub fn create_channel(&self, room_id: &str, body: &models::CreateChannelRequest) -> AgentCall<'_, models::ChannelResult> {
        self.operation("createChannel")
            .path("room_id", room_id)
            .body(body)
            .json()
    }

    /// Create an invitation.
    ///
    /// The bearer (`invitation_token`) is returned once, in this response only. Coordinator refusals keep the coordinator's status, code, `retryable` and `details` (for example `403 permission_denied`, `409` on a stale `expected_*`, `503 unavailable`).
    ///
    /// `POST /v1/rooms/{room_id}/invitations` (`createInvitation`): stable, capability `btr.rooms`; a change under an `Idempotency-Key` (fresh unless the call names one).
    pub fn create_invitation(&self, room_id: &str, body: Option<&models::CreateInvitationRequest>) -> AgentCall<'_, models::InvitationCreated> {
        self.operation("createInvitation")
            .path("room_id", room_id)
            .optional_body(body)
            .json()
    }

    /// Create a custom role.
    ///
    /// `POST /v1/rooms/{room_id}/roles` (`createRole`): stable, capability `btr.rooms`; a change under an `Idempotency-Key` (fresh unless the call names one).
    pub fn create_role(&self, room_id: &str, body: &models::CreateRoleRequest) -> AgentCall<'_, models::RoleResult> {
        self.operation("createRole")
            .path("room_id", room_id)
            .body(body)
            .json()
    }

    /// Create a room.
    ///
    /// Creates a room owned by this agent's member, charged to `api_key`. Coordinator refusals keep the coordinator's status, code, `retryable` and `details` (for example `403 permission_denied`, `409` on a stale `expected_*`, `503 unavailable`). Billing refusals: `insufficient_credits`, `billing_account_not_linked`, `api_key_invalid`, `organization_blocked` (402/403), with `details.credits_required`/`credits_available` when the coordinator sent them.
    ///
    /// `POST /v1/rooms` (`createRoom`): stable, capability `btr.rooms`; a change under an `Idempotency-Key` (fresh unless the call names one).
    pub fn create_room(&self, body: &models::CreateRoomRequest) -> AgentCall<'_, models::RoomRecord> {
        self.operation("createRoom")
            .body(body)
            .json()
    }

    /// Create a state.
    ///
    /// Create a state: its channel `beam:state:<name>`, total order, a retained log (default 7 days, 64 MiB). Idempotent on the name: an open state answers 200. Needs `state.write`. App-token scope `state:write`.
    ///
    /// `POST /v1/rooms/{room_id}/states` (`createState`): experimental, served while the agent lists `btr.room.state`, which the client checks first.
    pub fn create_state(&self, room_id: &str, body: &models::StateCreateInput) -> AgentCall<'_, models::StateCreateResult> {
        self.operation("createState")
            .path("room_id", room_id)
            .body(body)
            .json()
    }

    /// Add a webhook member (owner or admin).
    ///
    /// The webhook starts `pending` until its host member's agent accepts it with the URL and secret. Coordinator refusals keep their status and code: `403` (may not manage webhooks), `409` (refused state change; `webhook_controller_upgrade_required`), `422` (ineligible host, grant outside the limits), `429` (over 10 webhooks per room or 20 per host). A grant on a message channel whose policy does not allow `none` answers `422 webhook_channel_requires_retention` (`details.channel_id`).
    ///
    /// `POST /v1/rooms/{room_id}/webhooks` (`createWebhook`): stable, capability `btr.webhook.manage`; a change under an `Idempotency-Key` (fresh unless the call names one).
    pub fn create_webhook(&self, room_id: &str, body: &models::CreateWebhookRequest) -> AgentCall<'_, models::Webhook> {
        self.operation("createWebhook")
            .path("room_id", room_id)
            .body(body)
            .json()
    }

    /// Decline a proposed webhook.
    ///
    /// `POST /v1/hosted-webhooks/{room_id}/{member_id}/decline` (`declineHostedWebhook`): stable, capability `btr.webhook.host`.
    pub fn decline_hosted_webhook(&self, room_id: &str, member_id: &str) -> AgentCall<'_, models::WebhookDeclined> {
        self.operation("declineHostedWebhook")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .json()
    }

    /// Delegate a hosted member.
    ///
    /// Signs a `member-delegation/v1` with this agent's identity key, as the principal, and proposes it to the coordinator: a hosted member that `host_agent_id` runs on this member's behalf, with exactly `role_ids` and `permissions` (bounded by this member's own), until it expires. The member waits for its host's accept. Needs `members.host`. Owner only.
    ///
    /// Errors: `400 invalid_request`, `403 permission_denied`, `409 membership_not_active`. A room in which an agent, possibly this one, predates hosted members answers `409 hosted_members_upgrade_required` (the message counts them and names no other member).
    ///
    /// `POST /v1/rooms/{room_id}/hosted-members` (`delegateHostedMember`): experimental, served while the agent lists `btr.member.host.v1`, which the client checks first.
    pub fn delegate_hosted_member(&self, room_id: &str, body: &models::DelegateHostedMemberRequest) -> AgentCall<'_, models::CoordinatorHostedMember> {
        self.operation("delegateHostedMember")
            .path("room_id", room_id)
            .body(body)
            .json()
    }

    /// Withdraw consent for a database.
    ///
    /// Removes the consent entry `name`: the database is no longer served (requests are refused from now on, the next ad drops it, its connections close). Owner-only.
    ///
    /// Errors: `404 consent_not_found`. An entry naming a hosted or app member (`member_id`) is removed with `?member_id=`.
    ///
    /// `DELETE /v1/databases/consent/{name}` (`deleteDatabaseConsent`): experimental, served while the agent lists `btr.room.db.consent`, which the client checks first.
    pub fn delete_database_consent(&self, name: &str, member_id: Option<&str>) -> AgentCall<'_, models::DeleteDatabaseConsentResponse> {
        self.operation("deleteDatabaseConsent")
            .path("name", name)
            .query("member_id", member_id)
            .json()
    }

    /// Delete a drive file.
    ///
    /// Publishes a tombstone of `path` (`base_version` for compare-and-set). A delete of a path without a live file is recorded `rejected`, `not_found`. App-token scope `drive:write`.
    ///
    /// `DELETE /v1/rooms/{room_id}/drives/{channel_id}/files` (`deleteDriveFile`): experimental, served while the agent lists `btr.room.keeper`, which the client checks first.
    pub fn delete_drive_file(&self, room_id: &str, channel_id: &str, path: &str, base_version: Option<i64>) -> AgentCall<'_, models::DriveOp> {
        self.operation("deleteDriveFile")
            .path("room_id", room_id)
            .path("channel_id", channel_id)
            .query("path", path)
            .query("base_version", base_version)
            .json()
    }

    /// Delete a consumer and its cursor.
    ///
    /// `DELETE /v1/inbox/{consumer}` (`deleteEventInboxConsumer`): experimental, served while the agent lists `btr.inbox.v1`, which the client checks first.
    pub fn delete_event_inbox_consumer(&self, consumer: &str) -> AgentCall<'_, models::EventInboxDeleted> {
        self.operation("deleteEventInboxConsumer")
            .path("consumer", consumer)
            .json()
    }

    /// Delete a delivered object.
    ///
    /// `DELETE /v1/rooms/{room_id}/inbox/{transfer_id}` (`deleteInboxObject`): stable, capability `btr.inbox.delete`.
    pub fn delete_inbox_object(&self, room_id: &str, transfer_id: &str) -> AgentCall<'_, models::InboxDeleted> {
        self.operation("deleteInboxObject")
            .path("room_id", room_id)
            .path("transfer_id", transfer_id)
            .json()
    }

    /// Delete a replica group.
    ///
    /// Deletes a group; its replicas stop bidding for it at their next scan. The creator or a member holding `replicas.manage`. Owner only.
    ///
    /// `DELETE /v1/rooms/{room_id}/replica-groups/{group}` (`deleteReplicaGroup`): experimental, served while the agent lists `btr.room.replicas.v1`, which the client checks first.
    pub fn delete_replica_group(&self, room_id: &str, group: &str) -> AgentCall<'_, models::DeleteReplicaGroupResponse> {
        self.operation("deleteReplicaGroup")
            .path("room_id", room_id)
            .path("group", group)
            .json()
    }

    /// Delete a custom role.
    ///
    /// The request body is required; send `{}` when no field applies.
    ///
    /// `DELETE /v1/rooms/{room_id}/roles/{role_id}` (`deleteRole`): stable, capability `btr.role.delete`; a change under an `Idempotency-Key` (fresh unless the call names one).
    pub fn delete_role(&self, room_id: &str, role_id: &str, body: Option<&models::RoleChangeRequest>) -> AgentCall<'_, models::RoleResult> {
        self.operation("deleteRole")
            .path("room_id", room_id)
            .path("role_id", role_id)
            .optional_body(body)
            .json()
    }

    /// Stop listening.
    ///
    /// Removes the listener; streams waiting for an accept are reset.
    ///
    /// `DELETE /v1/rooms/{room_id}/streams/listeners/{listener_id}` (`deleteRoomStreamListener`): experimental, served while the agent lists `room-streams/v1`, which the client checks first.
    pub fn delete_room_stream_listener(&self, room_id: &str, listener_id: &str) -> AgentCall<'_, ()> {
        self.operation("deleteRoomStreamListener")
            .path("room_id", room_id)
            .path("listener_id", listener_id)
            .empty()
    }

    /// Disable the depot.
    ///
    /// Disables the depot in the room and erases its copies there. App-token scope `keep:manage`.
    ///
    /// `DELETE /v1/rooms/{room_id}/depot` (`disableDepot`): experimental, served while the agent lists `btr.room.keeper`, which the client checks first.
    pub fn disable_depot(&self, room_id: &str) -> AgentCall<'_, models::DepotStatus> {
        self.operation("disableDepot")
            .path("room_id", room_id)
            .json()
    }

    /// Disable the keeper.
    ///
    /// Disables the keeper in the room and releases the channels it adopted; the history kept so far follows the channels' retention. App-token scope `keep:manage`.
    ///
    /// `DELETE /v1/rooms/{room_id}/history/keeper` (`disableKeeper`): experimental, served while the agent lists `btr.room.keeper`, which the client checks first.
    pub fn disable_keeper(&self, room_id: &str) -> AgentCall<'_, models::KeeperStatus> {
        self.operation("disableKeeper")
            .path("room_id", room_id)
            .json()
    }

    /// Enable the depot.
    ///
    /// Enables the depot (local consent) for all object channels or the listed ones, with a quota: while the member holds `objects.keep`, the agent copies the objects delivered to it on those channels out of its inbox (content-addressed in its state directory) and re-sends them, as new publications at the channel's current epoch, to members that missed them (`beam.depot.list`, `beam.depot.resend`). Past the quota new objects are refused, never evicted. App-token scope `keep:manage`.
    ///
    /// `PUT /v1/rooms/{room_id}/depot` (`enableDepot`): experimental, served while the agent lists `btr.room.keeper`, which the client checks first.
    pub fn enable_depot(&self, room_id: &str, body: &models::KeepRoleRequest) -> AgentCall<'_, models::DepotStatus> {
        self.operation("enableDepot")
            .path("room_id", room_id)
            .body(body)
            .json()
    }

    /// Enable the keeper.
    ///
    /// Enables the keeper (local consent) for all channels or the listed ones: the agent keeps every listed `total` message channel it subscribes to through its receiver_local retention and serves its history to other members (`beam.history.page`, room RPC) while the member holds `history.keep`. Channels it opts in are adopted; disabling releases exactly those. Errors: `400 invalid_request`, `400 unknown_channel`, `404 room_not_found`. App-token scope `keep:manage`.
    ///
    /// `PUT /v1/rooms/{room_id}/history/keeper` (`enableKeeper`): experimental, served while the agent lists `btr.room.keeper`, which the client checks first.
    pub fn enable_keeper(&self, room_id: &str, body: &models::KeepRoleRequest) -> AgentCall<'_, models::KeeperStatus> {
        self.operation("enableKeeper")
            .path("room_id", room_id)
            .body(body)
            .json()
    }

    /// Enroll as a replica.
    ///
    /// Signs, with the agent's identity key, this agent's member's consent to replicate the group (`replica-enrollment/v1`), stores it, and starts bidding for the group's lease. The member must be listed by the group and hold the permissions of its service (`db.serve` and `rpc.respond` for a database). Owner only.
    ///
    /// Errors: `403 permission_denied`, `404 not_found`.
    ///
    /// `POST /v1/rooms/{room_id}/replica-groups/{group}/enrollment` (`enrollReplica`): experimental, served while the agent lists `btr.room.replicas.v1`, which the client checks first.
    pub fn enroll_replica(&self, room_id: &str, group: &str) -> AgentCall<'_, models::ReplicaGroup> {
        self.operation("enrollReplica")
            .path("room_id", room_id)
            .path("group", group)
            .json()
    }

    /// Expose a local port.
    ///
    /// Exposes a TCP target of this machine to the room under a name. The member needs `port.expose`, and the machine's consent file (`<state>/room-ports.json`, owner-only) must list the name, target and room. Exposures end with the daemon.
    ///
    /// `POST /v1/rooms/{room_id}/ports` (`exposeRoomPort`): experimental, served while the agent lists `room-streams/v1`, which the client checks first.
    pub fn expose_room_port(&self, room_id: &str, body: &models::PortExposeRequest) -> AgentCall<'_, models::PortExposure> {
        self.operation("exposeRoomPort")
            .path("room_id", room_id)
            .body(body)
            .json()
    }

    /// Fetch a drive file.
    ///
    /// Answers the local path of the file when this agent holds its object (or a depot's re-send of it) with the size and SHA-256 of the drive operation; otherwise asks a depot to re-send it and answers `202 requested`. A file whose bytes do not match is never answered. App-token scope `drive:read`.
    ///
    /// `POST /v1/rooms/{room_id}/drives/{channel_id}/fetch` (`fetchDriveFile`): experimental, served while the agent lists `btr.room.keeper`, which the client checks first.
    pub fn fetch_drive_file(&self, room_id: &str, channel_id: &str, body: &models::DriveFetchRequest) -> AgentCall<'_, models::DriveFetch> {
        self.operation("fetchDriveFile")
            .path("room_id", room_id)
            .path("channel_id", channel_id)
            .body(body)
            .json()
    }

    /// The app member's own view.
    ///
    /// The app or hosted member's own view: room, kind, roles, running state and membership. App-token scope `app-members:act`, with the token bound to this member (`member_id`): every `app-members:act` token is bound to one. The member must be one this agent runs in `room_id`; a token restricted to rooms reaches only members of those rooms. The owner may read any member run here.
    ///
    /// Errors: `403 app_token_member_denied`, `403 app_token_room_denied`, `404 hosted_member_not_found`.
    ///
    /// `GET /v1/rooms/{room_id}/app-members/{member_id}` (`getAppMember`): experimental, served while the agent lists `btr.member.host.v1`, which the client checks first.
    pub fn get_app_member(&self, room_id: &str, member_id: &str) -> AgentCall<'_, models::HostedMember> {
        self.operation("getAppMember")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .json()
    }

    /// A backfill's status.
    ///
    /// A backfill job of this agent (the last 64 are kept in memory). App-token scope `history:read`.
    ///
    /// `GET /v1/rooms/{room_id}/history/backfills/{backfill_id}` (`getBackfill`): experimental, served while the agent lists `btr.room.keeper`, which the client checks first.
    pub fn get_backfill(&self, room_id: &str, backfill_id: &str) -> AgentCall<'_, models::BackfillStatus> {
        self.operation("getBackfill")
            .path("room_id", room_id)
            .path("backfill_id", backfill_id)
            .json()
    }

    /// Get a channel.
    ///
    /// `GET /v1/rooms/{room_id}/channels/{channel_id}` (`getChannel`): stable, capability `btr.rooms`.
    pub fn get_channel(&self, room_id: &str, channel_id: &str) -> AgentCall<'_, models::ChannelDetail> {
        self.operation("getChannel")
            .path("room_id", room_id)
            .path("channel_id", channel_id)
            .json()
    }

    /// Why a channel is not active yet.
    ///
    /// What the MLS automation is doing for the channel. Diagnostic: its phases may change.
    ///
    /// `GET /v1/rooms/{room_id}/channels/{channel_id}/provisioning` (`getChannelProvisioning`): experimental, served while the agent lists `btr.channel.provisioning`, which the client checks first.
    pub fn get_channel_provisioning(&self, room_id: &str, channel_id: &str) -> AgentCall<'_, models::ChannelProvisioning> {
        self.operation("getChannelProvisioning")
            .path("room_id", room_id)
            .path("channel_id", channel_id)
            .json()
    }

    /// Show a channel's retention.
    ///
    /// `GET /v1/rooms/{room_id}/channels/{channel_id}/retention` (`getChannelRetention`): stable, capability `btr.message.retain`.
    pub fn get_channel_retention(&self, room_id: &str, channel_id: &str) -> AgentCall<'_, models::RetentionStatus> {
        self.operation("getChannelRetention")
            .path("room_id", room_id)
            .path("channel_id", channel_id)
            .json()
    }

    /// Depot role status.
    ///
    /// The depot role in the room: the objects kept, bytes, quota, objects refused past the quota and re-sends made. App-token scope `keep:manage`.
    ///
    /// `GET /v1/rooms/{room_id}/depot` (`getDepot`): experimental, served while the agent lists `btr.room.keeper`, which the client checks first.
    pub fn get_depot(&self, room_id: &str) -> AgentCall<'_, models::DepotStatus> {
        self.operation("getDepot")
            .path("room_id", room_id)
            .json()
    }

    /// Show a consumer.
    ///
    /// `GET /v1/inbox/{consumer}` (`getEventInboxConsumer`): experimental, served while the agent lists `btr.inbox.v1`, which the client checks first.
    pub fn get_event_inbox_consumer(&self, consumer: &str) -> AgentCall<'_, models::EventInboxConsumer> {
        self.operation("getEventInboxConsumer")
            .path("consumer", consumer)
            .json()
    }

    /// Get a hosted webhook.
    ///
    /// `GET /v1/hosted-webhooks/{room_id}/{member_id}` (`getHostedWebhook`): stable, capability `btr.webhook.host`.
    pub fn get_hosted_webhook(&self, room_id: &str, member_id: &str) -> AgentCall<'_, models::HostedWebhook> {
        self.operation("getHostedWebhook")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .json()
    }

    /// Get an invitation.
    ///
    /// `GET /v1/rooms/{room_id}/invitations/{invitation_id}` (`getInvitation`): stable, capability `btr.invitation.read`.
    pub fn get_invitation(&self, room_id: &str, invitation_id: &str) -> AgentCall<'_, models::Invitation> {
        self.operation("getInvitation")
            .path("room_id", room_id)
            .path("invitation_id", invitation_id)
            .json()
    }

    /// Keeper role status.
    ///
    /// The keeper role in the room: enabled, serving, and each message channel kept or why not. App-token scope `keep:manage`.
    ///
    /// `GET /v1/rooms/{room_id}/history/keeper` (`getKeeper`): experimental, served while the agent lists `btr.room.keeper`, which the client checks first.
    pub fn get_keeper(&self, room_id: &str) -> AgentCall<'_, models::KeeperStatus> {
        self.operation("getKeeper")
            .path("room_id", room_id)
            .json()
    }

    /// Get an object publication's status.
    ///
    /// `GET /v1/rooms/{room_id}/channels/{channel_id}/objects/{publication_id}/status` (`getObjectStatus`): stable, capability `btr.object.publish`.
    pub fn get_object_status(&self, room_id: &str, channel_id: &str, publication_id: &str) -> AgentCall<'_, models::ObjectViewOrStorageObjectStatus> {
        self.operation("getObjectStatus")
            .path("room_id", room_id)
            .path("channel_id", channel_id)
            .path("publication_id", publication_id)
            .json()
    }

    /// Get a room.
    ///
    /// `GET /v1/rooms/{room_id}` (`getRoom`): stable, capability `btr.rooms`.
    pub fn get_room(&self, room_id: &str) -> AgentCall<'_, models::RoomRecord> {
        self.operation("getRoom")
            .path("room_id", room_id)
            .json()
    }

    /// Show a room's keep and each channel.
    ///
    /// `GET /v1/rooms/{room_id}/keep` (`getRoomKeep`): experimental, served while the agent lists `btr.room.keep`, which the client checks first.
    pub fn get_room_keep(&self, room_id: &str) -> AgentCall<'_, models::RoomKeepStatus> {
        self.operation("getRoomKeep")
            .path("room_id", room_id)
            .json()
    }

    /// A state's view.
    ///
    /// This member's view of the state: applied sequence, stale and why, key count, whether the state's secret is known. App-token scope `state:read`.
    ///
    /// `GET /v1/rooms/{room_id}/states/{state}` (`getState`): experimental, served while the agent lists `btr.room.state`, which the client checks first.
    pub fn get_state(&self, room_id: &str, state: &str) -> AgentCall<'_, models::StateView> {
        self.operation("getState")
            .path("room_id", room_id)
            .path("state", state)
            .json()
    }

    /// Read a key.
    ///
    /// One key: its value, version (the channel_seq of its last write) and writer. `404 key_not_found` when absent. App-token scope `state:read`.
    ///
    /// `GET /v1/rooms/{room_id}/states/{state}/keys/{key}` (`getStateKey`): experimental, served while the agent lists `btr.room.state`, which the client checks first.
    pub fn get_state_key(&self, room_id: &str, state: &str, key: &str) -> AgentCall<'_, models::StateEntryResult> {
        self.operation("getStateKey")
            .path("room_id", room_id)
            .path("state", state)
            .path("key", key)
            .json()
    }

    /// Read a lease.
    ///
    /// The lease: held or not, its holder, fencing token and expiry. App-token scope `state:read`.
    ///
    /// `GET /v1/rooms/{room_id}/states/{state}/leases/{lock}` (`getStateLease`): experimental, served while the agent lists `btr.room.state`, which the client checks first.
    pub fn get_state_lease(&self, room_id: &str, state: &str, lock: &str) -> AgentCall<'_, models::LeaseView> {
        self.operation("getStateLease")
            .path("room_id", room_id)
            .path("state", state)
            .path("lock", lock)
            .json()
    }

    /// Read a register.
    ///
    /// A coordinator register, its value opened with the state's secret. `404 register_not_found` when absent. App-token scope `state:read`.
    ///
    /// `GET /v1/rooms/{room_id}/states/{state}/registers/{name}` (`getStateRegister`): experimental, served while the agent lists `btr.room.state`, which the client checks first.
    pub fn get_state_register(&self, room_id: &str, state: &str, name: &str) -> AgentCall<'_, models::RegisterView> {
        self.operation("getStateRegister")
            .path("room_id", room_id)
            .path("state", state)
            .path("name", name)
            .json()
    }

    /// Get a webhook member.
    ///
    /// On the agent that hosts it, the answer also carries its `local` delivery state.
    ///
    /// `GET /v1/rooms/{room_id}/webhooks/{member_id}` (`getWebhook`): stable, capability `btr.webhook.manage`.
    pub fn get_webhook(&self, room_id: &str, member_id: &str) -> AgentCall<'_, models::HostedWebhook> {
        self.operation("getWebhook")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .json()
    }

    /// Join a room with an invitation.
    ///
    /// Consumes a scoped invitation. The token is never persisted or echoed. A refused invitation keeps the coordinator's status and code, with `details.reason`: `invitation_invalid`, `invitation_not_found`, `invitation_revoked`, `invitation_expired`, `invitation_exhausted` or `room_closed`.
    ///
    /// `POST /v1/rooms/{room_id}/join` (`joinRoom`): stable, capability `btr.rooms`; a change under an `Idempotency-Key` (fresh unless the call names one).
    pub fn join_room(&self, room_id: &str, body: &models::JoinRoomRequest) -> AgentCall<'_, models::RoomRecord> {
        self.operation("joinRoom")
            .path("room_id", room_id)
            .body(body)
            .json()
    }

    /// Keep every keepable channel of a room, now and later.
    ///
    /// Channels whose policy allows `receiver_local` are kept as they open; a member's own opt-out stays. The choice is saved and survives restarts; leaving or closing the room clears it.
    ///
    /// `PUT /v1/rooms/{room_id}/keep` (`keepRoom`): experimental, served while the agent lists `btr.room.keep`, which the client checks first.
    pub fn keep_room(&self, room_id: &str) -> AgentCall<'_, models::RoomKeepStatus> {
        self.operation("keepRoom")
            .path("room_id", room_id)
            .json()
    }

    /// Leave a room.
    ///
    /// `POST /v1/rooms/{room_id}/leave` (`leaveRoom`): stable, capability `btr.rooms`; a change under an `Idempotency-Key` (fresh unless the call names one).
    pub fn leave_room(&self, room_id: &str) -> AgentCall<'_, models::RoomRecord> {
        self.operation("leaveRoom")
            .path("room_id", room_id)
            .json()
    }

    /// List app tokens.
    ///
    /// Owner only: refused on the app listener.
    ///
    /// `GET /v1/app-tokens` (`listAppTokens`): experimental, served while the agent lists `local.api.tokens`, which the client checks first.
    pub fn list_app_tokens(&self) -> AgentCall<'_, Vec<models::AppToken>> {
        self.operation("listAppTokens")
            .json()
    }

    /// List channels.
    ///
    /// `GET /v1/rooms/{room_id}/channels` (`listChannels`): stable, capability `btr.rooms`.
    pub fn list_channels(&self, room_id: &str) -> AgentCall<'_, models::ChannelList> {
        self.operation("listChannels")
            .path("room_id", room_id)
            .json()
    }

    /// This machine's database consent.
    ///
    /// The databases this machine's owner consented to serve (`room-databases.json` in the state directory, owner-only), with their rooms. A PostgreSQL `url` is shown as scheme, host, port and database only. A permission alone never exposes a database: only an entry listing the room does. Owner-only.
    ///
    /// Errors: `409 consent_unreadable` (the file is invalid or not owner-only).
    ///
    /// `GET /v1/databases/consent` (`listDatabaseConsent`): experimental, served while the agent lists `btr.room.db.consent`, which the client checks first.
    pub fn list_database_consent(&self) -> AgentCall<'_, models::DatabaseConsentView> {
        self.operation("listDatabaseConsent")
            .json()
    }

    /// A drive's checkpoints.
    ///
    /// The checkpoints of the drive this member read from authenticated copies, newest first: marker sequence and publisher, this member's own digest of the drive's live files before it, the attestations, `status` and whether the drive restores from it. App-token scope `drive:read`.
    ///
    /// `GET /v1/rooms/{room_id}/drives/{channel_id}/checkpoints` (`listDriveCheckpoints`): experimental, served while the agent lists `btr.room.keeper`, which the client checks first.
    pub fn list_drive_checkpoints(&self, room_id: &str, channel_id: &str) -> AgentCall<'_, models::DriveCheckpoints> {
        self.operation("listDriveCheckpoints")
            .path("room_id", room_id)
            .path("channel_id", channel_id)
            .json()
    }

    /// A drive's files.
    ///
    /// The drive's current files, as this agent indexed the drive's operations (in `channel_seq` order, so every member derives the same drive). App-token scope `drive:read`.
    ///
    /// `GET /v1/rooms/{room_id}/drives/{channel_id}/files` (`listDriveFiles`): experimental, served while the agent lists `btr.room.keeper`, which the client checks first.
    pub fn list_drive_files(&self, room_id: &str, channel_id: &str, prefix: Option<&str>) -> AgentCall<'_, models::DriveFiles> {
        self.operation("listDriveFiles")
            .path("room_id", room_id)
            .path("channel_id", channel_id)
            .query("prefix", prefix)
            .json()
    }

    /// A drive path's versions.
    ///
    /// Every operation of `path`: puts, tombstones and rejected operations, with their state. App-token scope `drive:read`.
    ///
    /// `GET /v1/rooms/{room_id}/drives/{channel_id}/versions` (`listDriveVersions`): experimental, served while the agent lists `btr.room.keeper`, which the client checks first.
    pub fn list_drive_versions(&self, room_id: &str, channel_id: &str, path: &str) -> AgentCall<'_, models::DriveVersions> {
        self.operation("listDriveVersions")
            .path("room_id", room_id)
            .path("channel_id", channel_id)
            .query("path", path)
            .json()
    }

    /// List channel grants.
    ///
    /// `GET /v1/rooms/{room_id}/channels/{channel_id}/grants` (`listGrants`): stable, capability `btr.rooms`.
    pub fn list_grants(&self, room_id: &str, channel_id: &str) -> AgentCall<'_, models::GrantList> {
        self.operation("listGrants")
            .path("room_id", room_id)
            .path("channel_id", channel_id)
            .json()
    }

    /// App and hosted members run here.
    ///
    /// The app and hosted members this agent runs (member bundles of kind hosted, RP6), the delegations proposed to this agent that wait for its accept, and the roles it can run. Owner only.
    ///
    /// `GET /v1/hosted-members` (`listHostedMembers`): experimental, served while the agent lists `btr.member.host.v1`, which the client checks first.
    pub fn list_hosted_members(&self) -> AgentCall<'_, models::HostedMemberList> {
        self.operation("listHostedMembers")
            .json()
    }

    /// List dead letters.
    ///
    /// `GET /v1/hosted-webhooks/{room_id}/{member_id}/dead-letters` (`listHostedWebhookDeadLetters`): experimental, served while the agent lists `btr.webhook.host.durable`, which the client checks first.
    pub fn list_hosted_webhook_dead_letters(&self, room_id: &str, member_id: &str) -> AgentCall<'_, Vec<models::WebhookDeadLetter>> {
        self.operation("listHostedWebhookDeadLetters")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .json()
    }

    /// List webhooks hosted here.
    ///
    /// `GET /v1/hosted-webhooks` (`listHostedWebhooks`): stable, capability `btr.webhook.host`.
    pub fn list_hosted_webhooks(&self) -> AgentCall<'_, Vec<models::HostedWebhook>> {
        self.operation("listHostedWebhooks")
            .json()
    }

    /// List objects delivered here.
    ///
    /// Objects still being received are not listed.
    ///
    /// `GET /v1/rooms/{room_id}/inbox` (`listInbox`): stable, capability `btr.inbox.list`.
    pub fn list_inbox(&self, room_id: &str) -> AgentCall<'_, Vec<models::InboxObject>> {
        self.operation("listInbox")
            .path("room_id", room_id)
            .json()
    }

    /// List invitations.
    ///
    /// `GET /v1/rooms/{room_id}/invitations` (`listInvitations`): stable, capability `btr.rooms`.
    pub fn list_invitations(&self, room_id: &str) -> AgentCall<'_, Vec<models::Invitation>> {
        self.operation("listInvitations")
            .path("room_id", room_id)
            .json()
    }

    /// Members serving history.
    ///
    /// The members whose valid capability ad lists `beam.history.page` and who hold `history.keep` and `rpc.respond` in this member's room snapshot: an ad alone is not a permission. App-token scope `history:read`.
    ///
    /// `GET /v1/rooms/{room_id}/history/keepers` (`listKeepers`): experimental, served while the agent lists `btr.room.keeper`, which the client checks first.
    pub fn list_keepers(&self, room_id: &str) -> AgentCall<'_, models::KeeperList> {
        self.operation("listKeepers")
            .path("room_id", room_id)
            .json()
    }

    /// List a local bot's recent runs.
    ///
    /// Newest first, with the tail of each run's standard error. Kept in memory only: a restart empties it.
    ///
    /// `GET /v1/hosted-webhooks/{room_id}/{member_id}/runs` (`listLocalBotRuns`): experimental, served while the agent lists `btr.webhook.host.exec`, which the client checks first.
    pub fn list_local_bot_runs(&self, room_id: &str, member_id: &str) -> AgentCall<'_, Vec<models::ExecRun>> {
        self.operation("listLocalBotRuns")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .json()
    }

    /// List members.
    ///
    /// `GET /v1/rooms/{room_id}/memberships` (`listMemberships`): stable, capability `btr.rooms`.
    pub fn list_memberships(&self, room_id: &str) -> AgentCall<'_, Vec<models::Membership>> {
        self.operation("listMemberships")
            .path("room_id", room_id)
            .json()
    }

    /// Methods served.
    ///
    /// The methods this member serves in the room. App-token scope `rpc:serve`.
    ///
    /// `GET /v1/rooms/{room_id}/methods` (`listMethods`): experimental, served while the agent lists `btr.room.rpc`, which the client checks first.
    pub fn list_methods(&self, room_id: &str) -> AgentCall<'_, models::ListMethodsResponse> {
        self.operation("listMethods")
            .path("room_id", room_id)
            .json()
    }

    /// List object publications.
    ///
    /// `GET /v1/rooms/{room_id}/channels/{channel_id}/objects` (`listObjects`): stable, capability `btr.object.publish`.
    pub fn list_objects(&self, room_id: &str, channel_id: &str) -> AgentCall<'_, Vec<models::ObjectView>> {
        self.operation("listObjects")
            .path("room_id", room_id)
            .path("channel_id", channel_id)
            .json()
    }

    /// List ports of every room.
    ///
    /// Every room's exposures and port connections.
    ///
    /// `GET /v1/ports` (`listPorts`): experimental, served while the agent lists `room-streams/v1`, which the client checks first.
    pub fn list_ports(&self) -> AgentCall<'_, models::PortList> {
        self.operation("listPorts")
            .json()
    }

    /// Replica groups.
    ///
    /// The room's replica groups (room platform RP7): each group's signed binding, its replicas (listed and enrolled), the active replica holding the group's lease with its fencing token, and whether this agent's member bids for it. Each group is checked against the agent keys the coordinator registered for its creator and its replicas: `verified` is false when the binding does not verify, and a replica whose enrollment does not verify is shown not enrolled. App-token scope `rpc:call`.
    ///
    /// `GET /v1/rooms/{room_id}/replica-groups` (`listReplicaGroups`): experimental, served while the agent lists `btr.room.replicas.v1`, which the client checks first.
    pub fn list_replica_groups(&self, room_id: &str) -> AgentCall<'_, Vec<models::ReplicaGroup>> {
        self.operation("listReplicaGroups")
            .path("room_id", room_id)
            .json()
    }

    /// List roles and assignments.
    ///
    /// `GET /v1/rooms/{room_id}/roles` (`listRoles`): stable, capability `btr.rooms`.
    pub fn list_roles(&self, room_id: &str) -> AgentCall<'_, models::RoleList> {
        self.operation("listRoles")
            .path("room_id", room_id)
            .json()
    }

    /// Databases offered in the room.
    ///
    /// The databases members serve to the room, by name, from their valid capability ads (section `databases`). A database is identified by (member, name): several providers of one name are replicas of one database only when they all declare the same `group` (and engine); otherwise `conflict` is `ungrouped` and calls name a member. Each provider's member, engine, access, group and load; the primary (the one read-write provider of a single provider or of a group). Only members holding `db.serve` and `rpc.respond` are listed: an ad is not a permission. App-token scope `db:read`. See docs/room-platform/rp5c-db-role.md.
    ///
    /// `GET /v1/rooms/{room_id}/databases` (`listRoomDatabases`): experimental, served while the agent lists `btr.room.db`, which the client checks first.
    pub fn list_room_databases(&self, room_id: &str) -> AgentCall<'_, models::DatabaseList> {
        self.operation("listRoomDatabases")
            .path("room_id", room_id)
            .json()
    }

    /// The room's app and hosted members.
    ///
    /// The room's app and hosted members, from the coordinator, each hosted member with its signed delegation. App-token scope `rooms:read`.
    ///
    /// `GET /v1/rooms/{room_id}/hosted-members` (`listRoomHostedMembers`): experimental, served while the agent lists `btr.member.host.v1`, which the client checks first.
    pub fn list_room_hosted_members(&self, room_id: &str) -> AgentCall<'_, Vec<models::CoordinatorHostedMember>> {
        self.operation("listRoomHostedMembers")
            .path("room_id", room_id)
            .json()
    }

    /// List ports.
    ///
    /// The room's exposures and port connections, both ways.
    ///
    /// `GET /v1/rooms/{room_id}/ports` (`listRoomPorts`): experimental, served while the agent lists `room-streams/v1`, which the client checks first.
    pub fn list_room_ports(&self, room_id: &str) -> AgentCall<'_, models::PortList> {
        self.operation("listRoomPorts")
            .path("room_id", room_id)
            .json()
    }

    /// List retained channels.
    ///
    /// The room's channels this agent retains (opted in) or that running listens keep, whisper pair channels included.
    ///
    /// `GET /v1/rooms/{room_id}/retention` (`listRoomRetention`): stable, capability `btr.message.retain`.
    pub fn list_room_retention(&self, room_id: &str) -> AgentCall<'_, Vec<models::RetentionStatus>> {
        self.operation("listRoomRetention")
            .path("room_id", room_id)
            .json()
    }

    /// List listeners.
    ///
    /// The room's listeners.
    ///
    /// `GET /v1/rooms/{room_id}/streams/listeners` (`listRoomStreamListeners`): experimental, served while the agent lists `room-streams/v1`, which the client checks first.
    pub fn list_room_stream_listeners(&self, room_id: &str) -> AgentCall<'_, Vec<models::StreamListener>> {
        self.operation("listRoomStreamListeners")
            .path("room_id", room_id)
            .json()
    }

    /// List app streams and links.
    ///
    /// The logical streams and the links carrying them in the room.
    ///
    /// `GET /v1/rooms/{room_id}/streams` (`listRoomStreams`): experimental, served while the agent lists `room-streams/v1`, which the client checks first.
    pub fn list_room_streams(&self, room_id: &str) -> AgentCall<'_, models::StreamList> {
        self.operation("listRoomStreams")
            .path("room_id", room_id)
            .json()
    }

    /// List rooms.
    ///
    /// The durable room records of this agent's memberships.
    ///
    /// `GET /v1/rooms` (`listRooms`): stable, capability `btr.rooms`.
    pub fn list_rooms(&self) -> AgentCall<'_, Vec<models::RoomRecord>> {
        self.operation("listRooms")
            .json()
    }

    /// A state's checkpoints.
    ///
    /// The checkpoints of the state this member applied, newest first: marker sequence and publisher, this member's own digest, the attestations (attester, digest, whether it holds `history.checkpoint` now), `status` (`pending`, `attested`, `disputed`) and whether the view can restore from it. App-token scope `state:read`.
    ///
    /// `GET /v1/rooms/{room_id}/states/{state}/checkpoints` (`listStateCheckpoints`): experimental, served while the agent lists `btr.room.state`, which the client checks first.
    pub fn list_state_checkpoints(&self, room_id: &str, state: &str) -> AgentCall<'_, models::StateCheckpointList> {
        self.operation("listStateCheckpoints")
            .path("room_id", room_id)
            .path("state", state)
            .json()
    }

    /// List keys.
    ///
    /// Keys by prefix, in key order, paged with `after`. App-token scope `state:read`.
    ///
    /// `GET /v1/rooms/{room_id}/states/{state}/keys` (`listStateKeys`): experimental, served while the agent lists `btr.room.state`, which the client checks first.
    pub fn list_state_keys(&self, room_id: &str, state: &str, prefix: Option<&str>, after: Option<&str>, limit: Option<i64>) -> AgentCall<'_, models::StateEntryPage> {
        self.operation("listStateKeys")
            .path("room_id", room_id)
            .path("state", state)
            .query("prefix", prefix)
            .query("after", after)
            .query("limit", limit)
            .json()
    }

    /// List states.
    ///
    /// The room's open states and this member's view of each (applied sequence, stale, counts). App-token scope `state:read`.
    ///
    /// `GET /v1/rooms/{room_id}/states` (`listStates`): experimental, served while the agent lists `btr.room.state`, which the client checks first.
    pub fn list_states(&self, room_id: &str) -> AgentCall<'_, Vec<models::StateView>> {
        self.operation("listStates")
            .path("room_id", room_id)
            .json()
    }

    /// List webhook members.
    ///
    /// `GET /v1/rooms/{room_id}/webhooks` (`listWebhooks`): stable, capability `btr.webhook.manage`.
    pub fn list_webhooks(&self, room_id: &str) -> AgentCall<'_, Vec<models::Webhook>> {
        self.operation("listWebhooks")
            .path("room_id", room_id)
            .json()
    }

    /// List whisper pair channels.
    ///
    /// `GET /v1/rooms/{room_id}/whispers` (`listWhisperChannels`): stable, capability `btr.message.whisper`.
    pub fn list_whisper_channels(&self, room_id: &str) -> AgentCall<'_, models::WhisperChannelList> {
        self.operation("listWhisperChannels")
            .path("room_id", room_id)
            .json()
    }

    /// Listen as the app member.
    ///
    /// An NDJSON stream of a message channel's messages, as the app or hosted member: a `ready` line, then one `message` line per message (`text` for text and JSON content, `payload_base64` otherwise), and an `ended` line when the listen ends on its own. App-token scope `app-members:act` (every such token is bound to one member, `member_id`). The member must be one this agent runs in `room_id`; a token restricted to rooms reaches only members of those rooms.
    ///
    /// `GET /v1/rooms/{room_id}/app-members/{member_id}/channels/{channel_id}/listen` (`listenAsAppMember`): experimental, served while the agent lists `btr.member.host.v1`, which the client checks first.
    pub fn listen_as_app_member(&self, room_id: &str, member_id: &str, channel_id: &str) -> AgentCall<'_, AgentStream<models::AppMemberListenEvent>> {
        self.operation("listenAsAppMember")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .path("channel_id", channel_id)
            .stream()
    }

    /// Listen on a lane.
    ///
    /// Accepts the app streams other members open on a lane in the room (on one stream channel, or any). The member needs `streams.open`.
    ///
    /// `POST /v1/rooms/{room_id}/streams/listeners` (`listenRoomStreams`): experimental, served while the agent lists `room-streams/v1`, which the client checks first.
    pub fn listen_room_streams(&self, room_id: &str, body: &models::StreamListenRequest) -> AgentCall<'_, models::StreamListener> {
        self.operation("listenRoomStreams")
            .path("room_id", room_id)
            .body(body)
            .json()
    }

    /// Move a webhook to another host.
    ///
    /// The webhook is `pending` again until the new host accepts it.
    ///
    /// `POST /v1/rooms/{room_id}/webhooks/{member_id}/host` (`moveWebhookHost`): stable, capability `btr.webhook.manage`; a change under an `Idempotency-Key` (fresh unless the call names one).
    pub fn move_webhook_host(&self, room_id: &str, member_id: &str, body: &models::MoveWebhookHostRequest) -> AgentCall<'_, models::Webhook> {
        self.operation("moveWebhookHost")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .body(body)
            .json()
    }

    /// Publish as the app member.
    ///
    /// Publishes a message as the app or hosted member on one of its room's message channels, through the member's own MLS keys. App-token scope `app-members:act` (every such token is bound to one member, `member_id`). The member must be one this agent runs in `room_id`; a token restricted to rooms reaches only members of those rooms.
    ///
    /// Errors: `400 invalid_request`, `403 app_token_member_denied`, `403 app_token_room_denied`, `404 hosted_member_not_found`, `409 hosted_member_not_running`, `413 payload_too_large`.
    ///
    /// `POST /v1/rooms/{room_id}/app-members/{member_id}/channels/{channel_id}/messages` (`publishAsAppMember`): experimental, served while the agent lists `btr.member.host.v1`, which the client checks first.
    pub fn publish_as_app_member(&self, room_id: &str, member_id: &str, channel_id: &str, body: &models::AppMemberPublishRequest) -> AgentCall<'_, models::AppMemberPublishResult> {
        self.operation("publishAsAppMember")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .path("channel_id", channel_id)
            .body(body)
            .json()
    }

    /// Publish a drive checkpoint.
    ///
    /// Publish a checkpoint marker on the drive channel now; this member attests the digest of the drive's live files before it once it indexed the marker. Needs `history.checkpoint` and an index verified through its watermark. Owner only.
    ///
    /// `POST /v1/rooms/{room_id}/drives/{channel_id}/checkpoint` (`publishDriveCheckpoint`): experimental, served while the agent lists `btr.room.keeper`, which the client checks first.
    pub fn publish_drive_checkpoint(&self, room_id: &str, channel_id: &str) -> AgentCall<'_, models::DriveCheckpointPublished> {
        self.operation("publishDriveCheckpoint")
            .path("room_id", room_id)
            .path("channel_id", channel_id)
            .json()
    }

    /// Publish a message.
    ///
    /// Publishes one message on a message channel and waits until it settles. A live-only message (`none`) settles once every targeted member is accounted for, or 10 seconds after a Worker read it. Pass an `Idempotency-Key` to make a prompt retry safe: the same key with the same content answers the same publication (`duplicate: true`), with different content `409 message_idempotency_conflict`. The running daemon remembers a key for one minute from the first attempt (extended to the message expiry once it settled) and not across a restart.
    ///
    /// Errors: `400 invalid_payload` (not exactly one of `literal`/`payload_base64`, bad base64), `400 invalid_hop`, `403 permission_denied` (no publish grant), `503 channel_rekeying` (retryable; nothing was sent; `details.phase`, `since`, `waited_ms`), `409 delivery_unconfirmed` (not retryable: a member may have it), `409 room_workload_failed` (`details.member_failures`), `504 channel_setup_timeout` (retryable), `503 messages_unavailable`. Coordinator refusals keep the coordinator's status, code, `retryable` and `details` (for example `403 permission_denied`, `409` on a stale `expected_*`, `503 unavailable`).  A state channel (`beam:state:*`, room-state/v1) is read and written through the state routes only: `409 state_channel`.
    ///
    /// `POST /v1/rooms/{room_id}/channels/{channel_id}/publish` (`publishMessage`): stable, capability `btr.message.publish`; a change under an `Idempotency-Key` (fresh unless the call names one).
    pub fn publish_message(&self, room_id: &str, channel_id: &str, body: &models::PublishRequest) -> AgentCall<'_, models::PublishResult> {
        self.operation("publishMessage")
            .path("room_id", room_id)
            .path("channel_id", channel_id)
            .body(body)
            .check(body.check_exactly_one())
            .json()
    }

    /// Publish a file to room members.
    ///
    /// Starts a BeamCore room transfer of a local file on an object channel. Bytes travel end-to-end encrypted through Worker-hosted runtimes; follow the publication with `GET .../objects/{publication_id}/status`. With `target_member_ids` absent, every authorized member that can receive objects is a recipient. The body's `idempotency_key` names the publication (not the `Idempotency-Key` header); without it each request starts a new publication. A publication with a Studio storage member as source or recipient is sent through Studio and answers `StoragePublishResult`.
    ///
    /// Errors: `400 invalid_object` (malformed body), `400 object_publish_failed` (for example `ttl_seconds` not above 0), billing refusals with the coordinator's status and code, `400 studio_not_connected`/`studio_offline` for storage publications.
    ///
    /// `POST /v1/rooms/{room_id}/channels/{channel_id}/objects/publish` (`publishObject`): stable, capability `btr.object.publish`.
    pub fn publish_object(&self, room_id: &str, channel_id: &str, body: &models::PublishObjectRequest) -> AgentCall<'_, models::ObjectPublishResultOrStoragePublishResult> {
        self.operation("publishObject")
            .path("room_id", room_id)
            .path("channel_id", channel_id)
            .body(body)
            .json()
    }

    /// Publish a state checkpoint.
    ///
    /// Publish a checkpoint marker on the state's channel now; this member attests its digest once it applied the marker. Needs `history.checkpoint` and `state.write`, and a view that is not stale and caught up with the log. Owner only.
    ///
    /// `POST /v1/rooms/{room_id}/states/{state}/checkpoint` (`publishStateCheckpoint`): experimental, served while the agent lists `btr.room.state`, which the client checks first.
    pub fn publish_state_checkpoint(&self, room_id: &str, state: &str) -> AgentCall<'_, models::StateCheckpointPublished> {
        self.operation("publishStateCheckpoint")
            .path("room_id", room_id)
            .path("state", state)
            .json()
    }

    /// Delete dead letters.
    ///
    /// `POST /v1/hosted-webhooks/{room_id}/{member_id}/dead-letters/purge` (`purgeHostedWebhookDeadLetters`): experimental, served while the agent lists `btr.webhook.host.durable`, which the client checks first.
    pub fn purge_hosted_webhook_dead_letters(&self, room_id: &str, member_id: &str, body: &models::WebhookDeadLettersRequest) -> AgentCall<'_, models::WebhookPurged> {
        self.operation("purgeHostedWebhookDeadLetters")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .body(body)
            .json()
    }

    /// Consent to serve a database.
    ///
    /// Adds or replaces the consent entry `name`: `engine` `sqlite` with an absolute `path`, or `postgres` with `url` (kept in the owner-only file) or `url_env` (an environment variable of the daemon); `access` `read-only` (default) or `read-write`; `rooms` (room IDs, or `*`); `group` to make it one replica of a group. Members of those rooms holding `db.serve` serve it from the next scan. A PostgreSQL entry's account is checked when the database answers (`database_check` in the answer): one with server-level powers (superuser, pg_execute_server_program, pg_read_server_files, pg_write_server_files) is refused unless `allow_server_access`, which gives those powers to the room's db.read holders. Use a dedicated role with only the grants the room should have, SELECT-only for a read-only entry. Owner-only.
    ///
    /// Errors: `400 invalid_consent`, `409 server_access_refused`, `409 consent_unwritable`, `409 consent_unreadable`. The body's `member_id` makes the entry the hosted or app member's (RP7b); a name is unique per member.
    ///
    /// `PUT /v1/databases/consent/{name}` (`putDatabaseConsent`): experimental, served while the agent lists `btr.room.db.consent`, which the client checks first.
    pub fn put_database_consent(&self, name: &str, body: &models::DatabaseConsentEntry) -> AgentCall<'_, models::DatabaseConsentSaved> {
        self.operation("putDatabaseConsent")
            .path("name", name)
            .body(body)
            .json()
    }

    /// Put a drive file.
    ///
    /// Publishes the file as an object, then the drive operation that names it with its size and SHA-256; with `base_version` the put applies only if the path's current version is that one (otherwise every member records it `rejected`, `conflict`). App-token scope `drive:write`.
    ///
    /// `PUT /v1/rooms/{room_id}/drives/{channel_id}/files` (`putDriveFile`): experimental, served while the agent lists `btr.room.keeper`, which the client checks first.
    pub fn put_drive_file(&self, room_id: &str, channel_id: &str, body: &models::DrivePutRequest) -> AgentCall<'_, models::DriveOp> {
        self.operation("putDriveFile")
            .path("room_id", room_id)
            .path("channel_id", channel_id)
            .body(body)
            .json()
    }

    /// Add or replace a grant.
    ///
    /// `PUT /v1/rooms/{room_id}/channels/{channel_id}/grants` (`putGrant`): stable, capability `btr.rooms`; a change under an `Idempotency-Key` (fresh unless the call names one).
    pub fn put_grant(&self, room_id: &str, channel_id: &str, body: &models::PutGrantRequest) -> AgentCall<'_, models::GrantResult> {
        self.operation("putGrant")
            .path("room_id", room_id)
            .path("channel_id", channel_id)
            .body(body)
            .json()
    }

    /// Bind a replica group.
    ///
    /// Creates (no `group_id`) or revises a replica group: the agent signs a `replica-group/v1` binding with its identity key, as its member, which must hold `replicas.manage`. A service kind `db` names a database, `rpc` a method, `keeper` and `depot` the history and object roles, `member` a hosted member's roles. Each replica listed must enroll itself before it can take the group's lease. Owner only.
    ///
    /// Errors: `400 invalid_argument`, `403 permission_denied` (no `replicas.manage`, or acting), `409 conflict` (the name is taken, or the revision does not follow), `429 resource_exhausted` (256 groups per room).
    ///
    /// `POST /v1/rooms/{room_id}/replica-groups` (`putReplicaGroup`): experimental, served while the agent lists `btr.room.replicas.v1`, which the client checks first.
    pub fn put_replica_group(&self, room_id: &str, body: &models::ReplicaGroupInput) -> AgentCall<'_, models::ReplicaGroup> {
        self.operation("putReplicaGroup")
            .path("room_id", room_id)
            .body(body)
            .json()
    }

    /// Refresh a room snapshot.
    ///
    /// Pulls the latest metadata snapshot. A room this agent is an active member of but has no record of is adopted and its lease resumed; otherwise `404 room_not_found`.
    ///
    /// `POST /v1/rooms/{room_id}/refresh` (`refreshRoom`): stable, capability `btr.rooms`.
    pub fn refresh_room(&self, room_id: &str) -> AgentCall<'_, models::RoomRecord> {
        self.operation("refreshRoom")
            .path("room_id", room_id)
            .json()
    }

    /// Serve a method.
    ///
    /// Registers (or replaces) a method this member serves in the room, with its delivery: `poll` (long-poll `GET …/requests/incoming`), `stream` (an NDJSON stream of the same route) or `webhook` (the agent POSTs each request to `webhook_url`: https, or http on loopback; an `application/x-ndjson` answer streams `part`/`final`/`error` lines, any other 2xx answer is the final payload). Registrations survive restarts and are published in this member's capability ad. App-token scope `rpc:serve`; the member must hold `rpc.respond`.
    ///
    /// Errors: `400 invalid_method`, `400 invalid_delivery`, `400 invalid_webhook_url`, `400 invalid_max_concurrency`, `403 permission_denied`, `409 methods_limit_reached`.
    ///
    /// `POST /v1/rooms/{room_id}/methods` (`registerMethod`): experimental, served while the agent lists `btr.room.rpc`, which the client checks first.
    pub fn register_method(&self, room_id: &str, body: &models::RPCMethod) -> AgentCall<'_, models::RPCMethod> {
        self.operation("registerMethod")
            .path("room_id", room_id)
            .body(body)
            .json()
    }

    /// Stop keeping a channel's messages.
    ///
    /// Opts the channel out. Messages kept so far stay until they expire or are acknowledged or purged; running listens continue.
    ///
    /// `DELETE /v1/rooms/{room_id}/channels/{channel_id}/retention` (`releaseChannel`): stable, capability `btr.message.retain`.
    pub fn release_channel(&self, room_id: &str, channel_id: &str) -> AgentCall<'_, models::RetentionRelease> {
        self.operation("releaseChannel")
            .path("room_id", room_id)
            .path("channel_id", channel_id)
            .json()
    }

    /// Release a lease.
    ///
    /// Release this member's lease and stop its renewal. App-token scope `leases:hold`.
    ///
    /// `DELETE /v1/rooms/{room_id}/states/{state}/leases/{lock}` (`releaseStateLease`): experimental, served while the agent lists `btr.room.state`, which the client checks first.
    pub fn release_state_lease(&self, room_id: &str, state: &str, lock: &str) -> AgentCall<'_, models::LeaseView> {
        self.operation("releaseStateLease")
            .path("room_id", room_id)
            .path("state", state)
            .path("lock", lock)
            .json()
    }

    /// Revoke or stop a hosted member.
    ///
    /// Revokes (as its delegator or a member holding `members.remove`) or stops (as its host) an app or hosted member through the coordinator. Its leaf leaves every channel group; when it runs here its bundle and keys are destroyed. Owner only.
    ///
    /// `DELETE /v1/rooms/{room_id}/hosted-members/{member_id}` (`removeHostedMember`): experimental, served while the agent lists `btr.member.host.v1`, which the client checks first.
    pub fn remove_hosted_member(&self, room_id: &str, member_id: &str) -> AgentCall<'_, models::Membership> {
        self.operation("removeHostedMember")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .json()
    }

    /// Remove a member.
    ///
    /// `DELETE /v1/rooms/{room_id}/memberships/{member_id}` (`removeMembership`): stable, capability `btr.member.remove`; a change under an `Idempotency-Key` (fresh unless the call names one).
    pub fn remove_membership(&self, room_id: &str, member_id: &str) -> AgentCall<'_, models::Membership> {
        self.operation("removeMembership")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .json()
    }

    /// Stop serving a method.
    ///
    /// Unregisters a method; its requests no app took yet end with `method_not_found`. App-token scope `rpc:serve`.
    ///
    /// Errors: `404 method_not_found`.
    ///
    /// `DELETE /v1/rooms/{room_id}/methods/{method}` (`removeMethod`): experimental, served while the agent lists `btr.room.rpc`, which the client checks first.
    pub fn remove_method(&self, room_id: &str, method: &str) -> AgentCall<'_, models::RemoveMethodResponse> {
        self.operation("removeMethod")
            .path("room_id", room_id)
            .path("method", method)
            .json()
    }

    /// Remove a webhook member.
    ///
    /// `DELETE /v1/rooms/{room_id}/webhooks/{member_id}` (`removeWebhook`): stable, capability `btr.webhook.manage`; a change under an `Idempotency-Key` (fresh unless the call names one).
    pub fn remove_webhook(&self, room_id: &str, member_id: &str) -> AgentCall<'_, models::WebhookRemoved> {
        self.operation("removeWebhook")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .json()
    }

    /// Deliver dead letters again.
    ///
    /// `POST /v1/hosted-webhooks/{room_id}/{member_id}/dead-letters/replay` (`replayHostedWebhookDeadLetters`): experimental, served while the agent lists `btr.webhook.host.durable`, which the client checks first.
    pub fn replay_hosted_webhook_dead_letters(&self, room_id: &str, member_id: &str, body: &models::WebhookDeadLettersRequest) -> AgentCall<'_, models::WebhookReplayed> {
        self.operation("replayHostedWebhookDeadLetters")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .body(body)
            .json()
    }

    /// Restore a view from a verified checkpoint.
    ///
    /// Restore this member's view at its latest usable checkpoint (RP8): fetch the keepers' snapshot whose digest matches the checkpoint's attested digest, replace the view's keys with it and apply again the records this view applied after the checkpoint (kept in its journal; the log is never read again). It clears `stale` when no range the view lost remains after the checkpoint, and never deletes the view's secret. Owner only.
    ///
    /// `POST /v1/rooms/{room_id}/states/{state}/reset` (`resetState`): experimental, served while the agent lists `btr.room.state`, which the client checks first.
    pub fn reset_state(&self, room_id: &str, state: &str) -> AgentCall<'_, models::StateView> {
        self.operation("resetState")
            .path("room_id", room_id)
            .path("state", state)
            .json()
    }

    /// Answer a request.
    ///
    /// Sends a `part` (numbered in order), the `final` answer or an `error` for an incoming request, from the app that holds it: `claim_token` is the token received with the request. A part whose send failed may be sent again. `caller_member_id` is needed only when two callers used the same request id. An `error` with `retryable: true` says the request may run again: a retry with the same request id runs it again; any other end is replayed to a retry. App-token scope `rpc:serve`.
    ///
    /// Errors: `400 invalid_type`, `400 invalid_error`, `400 invalid_payload`, `400 claim_token_required`, `404 request_not_found`, `409 caller_required`, `409 too_many_parts`, `410 request_ended` (answered, cancelled or past its deadline), `410 claim_released` (the request went back to the queue: another app answers it), `502 send_failed` (retryable), `503 journal_unavailable` (retryable: the part could not be recorded for a replay and was not sent).
    ///
    /// `POST /v1/rooms/{room_id}/requests/{request_id}/respond` (`respondRequest`): experimental, served while the agent lists `btr.room.rpc`, which the client checks first.
    pub fn respond_request(&self, room_id: &str, request_id: &str, body: &models::RespondInput) -> AgentCall<'_, models::RespondResult> {
        self.operation("respondRequest")
            .path("room_id", room_id)
            .path("request_id", request_id)
            .body(body)
            .json()
    }

    /// Resume a hosted webhook.
    ///
    /// `POST /v1/hosted-webhooks/{room_id}/{member_id}/resume` (`resumeHostedWebhook`): stable, capability `btr.webhook.host`.
    pub fn resume_hosted_webhook(&self, room_id: &str, member_id: &str) -> AgentCall<'_, models::HostedWebhook> {
        self.operation("resumeHostedWebhook")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .json()
    }

    /// Resume a degraded or paused webhook.
    ///
    /// When this agent hosts the webhook, its local delivery state returns to `active` at once.
    ///
    /// `POST /v1/rooms/{room_id}/webhooks/{member_id}/resume` (`resumeWebhook`): stable, capability `btr.webhook.manage`; a change under an `Idempotency-Key` (fresh unless the call names one).
    pub fn resume_webhook(&self, room_id: &str, member_id: &str) -> AgentCall<'_, models::Webhook> {
        self.operation("resumeWebhook")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .json()
    }

    /// Keep a channel's messages.
    ///
    /// Opts the channel in: the daemon keeps its messages (`receiver_local`) whether or not anything listens, for as long as the agent runs. Idempotent; survives restarts.
    ///
    /// `PUT /v1/rooms/{room_id}/channels/{channel_id}/retention` (`retainChannel`): stable, capability `btr.message.retain`.
    pub fn retain_channel(&self, room_id: &str, channel_id: &str) -> AgentCall<'_, models::RetentionStatus> {
        self.operation("retainChannel")
            .path("room_id", room_id)
            .path("channel_id", channel_id)
            .json()
    }

    /// Revoke an app token.
    ///
    /// Owner only. Requests already open with the token, such as a listen, end.
    ///
    /// `DELETE /v1/app-tokens/{token_id}` (`revokeAppToken`): experimental, served while the agent lists `local.api.tokens`, which the client checks first.
    pub fn revoke_app_token(&self, token_id: &str) -> AgentCall<'_, models::AppTokenRevoked> {
        self.operation("revokeAppToken")
            .path("token_id", token_id)
            .json()
    }

    /// Revoke a grant.
    ///
    /// The request body is required; send `{}` when no field applies.
    ///
    /// `DELETE /v1/rooms/{room_id}/channels/{channel_id}/grants/{grant_id}` (`revokeGrant`): stable, capability `btr.rooms`; a change under an `Idempotency-Key` (fresh unless the call names one).
    pub fn revoke_grant(&self, room_id: &str, channel_id: &str, grant_id: &str, body: Option<&models::RevokeGrantRequest>) -> AgentCall<'_, models::GrantResult> {
        self.operation("revokeGrant")
            .path("room_id", room_id)
            .path("channel_id", channel_id)
            .path("grant_id", grant_id)
            .optional_body(body)
            .json()
    }

    /// Revoke an invitation.
    ///
    /// `DELETE /v1/rooms/{room_id}/invitations/{invitation_id}` (`revokeInvitation`): stable, capability `btr.invitation.revoke`; a change under an `Idempotency-Key` (fresh unless the call names one).
    pub fn revoke_invitation(&self, room_id: &str, invitation_id: &str) -> AgentCall<'_, models::Invitation> {
        self.operation("revokeInvitation")
            .path("room_id", room_id)
            .path("invitation_id", invitation_id)
            .json()
    }

    /// Revoke a member's role.
    ///
    /// The request body is required; send `{}` when no field applies.
    ///
    /// `DELETE /v1/rooms/{room_id}/roles/{role_id}/members/{member_id}` (`revokeRole`): stable, capability `btr.rooms`; a change under an `Idempotency-Key` (fresh unless the call names one).
    pub fn revoke_role(&self, room_id: &str, role_id: &str, member_id: &str, body: Option<&models::RoleChangeRequest>) -> AgentCall<'_, models::MemberRoleResult> {
        self.operation("revokeRole")
            .path("room_id", room_id)
            .path("role_id", role_id)
            .path("member_id", member_id)
            .optional_body(body)
            .json()
    }

    /// Capability ads and discovery.
    ///
    /// The latest valid capability ad (capability-ad/v1) of every active member, this member's own included, and the ads rejected recently (`rejected`, `rejections` by reason). An ad is kept only when its Ed25519 signature verifies, its publisher (MLS-authenticated) is its member, its agent id is the member's, its signing key is the identity key the coordinator registered for that agent (`GET /rooms/{room}/memberships/{member}/agent-key` on the coordinator), and it has not expired. With `method`, the members whose ad lists it and who hold `rpc.respond`, the least loaded first. App-token scope `rpc:call`.
    ///
    /// `GET /v1/rooms/{room_id}/capabilities` (`roomCapabilities`): experimental, served while the agent lists `btr.room.rpc`, which the client checks first.
    pub fn room_capabilities(&self, room_id: &str, method: Option<&str>) -> AgentCall<'_, models::CapabilitiesOrDiscovery> {
        self.operation("roomCapabilities")
            .path("room_id", room_id)
            .query("method", method)
            .json()
    }

    /// Rotate the signing secret.
    ///
    /// `POST /v1/hosted-webhooks/{room_id}/{member_id}/secret` (`rotateHostedWebhookSecret`): stable, capability `btr.webhook.host`.
    pub fn rotate_hosted_webhook_secret(&self, room_id: &str, member_id: &str, body: &models::RotateWebhookSecretRequest) -> AgentCall<'_, models::HostedWebhook> {
        self.operation("rotateHostedWebhookSecret")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .body(body)
            .json()
    }

    /// Automatic catch-up.
    ///
    /// Turns the automatic catch-up on or off for the room: a catch-up pass when the agent starts and when this membership becomes active again. App-token scope `drive:read`.
    ///
    /// `PUT /v1/rooms/{room_id}/objects/catch-up` (`setAutoCatchUp`): experimental, served while the agent lists `btr.room.keeper`, which the client checks first.
    pub fn set_auto_catch_up(&self, room_id: &str, body: &models::AutoCatchUpRequest) -> AgentCall<'_, models::CatchUpResult> {
        self.operation("setAutoCatchUp")
            .path("room_id", room_id)
            .body(body)
            .json()
    }

    /// Set a hosted member's roles.
    ///
    /// Sets the roles of an app or hosted member this agent runs, their settings and its replica group, then restarts its bundle (RP7b). Roles that serve standby replicas (`keeper`, `db`) run on every replica of a group; the others (`bot`) only on the active one. Every role acts as the member only, bounded by the member's permissions, which its delegator's bound; the host sees all it sees. Owner only.
    ///
    /// Errors: `400 invalid_request` (an invalid role name, settings a role refuses, or an invalid group), `404 not_found`.
    ///
    /// `PUT /v1/rooms/{room_id}/hosted-members/{member_id}/roles` (`setHostedMemberRoles`): experimental, served while the agent lists `btr.member.host.v1`, which the client checks first.
    pub fn set_hosted_member_roles(&self, room_id: &str, member_id: &str, body: &models::HostedMemberRolesRequest) -> AgentCall<'_, models::HostedMember> {
        self.operation("setHostedMemberRoles")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .body(body)
            .json()
    }

    /// Export a snapshot.
    ///
    /// This member's view as a snapshot (state-snapshot/v1): the hook RP5b's keeper uses. App-token scope `state:read`.
    ///
    /// `GET /v1/rooms/{room_id}/states/{state}/snapshot` (`snapshotState`): experimental, served while the agent lists `btr.room.state`, which the client checks first.
    pub fn snapshot_state(&self, room_id: &str, state: &str) -> AgentCall<'_, models::StateSnapshot> {
        self.operation("snapshotState")
            .path("room_id", room_id)
            .path("state", state)
            .json()
    }

    /// Backfill a channel's history.
    ///
    /// Starts a backfill of a `total` message channel from the room's keepers. For each range of the log it reads the coordinator's log itself and keeps only the served entries the log names identically (sequence, publication id, publisher), in this agent's inbox, so the history API and listens' replay return them in `channel_seq` order with their original publisher and publication id. Progress is published as `history.backfill` events. Needs the channel kept on this agent (receiver_local). App-token scope `history:read`.
    ///
    /// `POST /v1/rooms/{room_id}/channels/{channel_id}/history/backfill` (`startBackfill`): experimental, served while the agent lists `btr.room.keeper`, which the client checks first.
    pub fn start_backfill(&self, room_id: &str, channel_id: &str, body: Option<&models::BackfillRequest>) -> AgentCall<'_, models::BackfillStatus> {
        self.operation("startBackfill")
            .path("room_id", room_id)
            .path("channel_id", channel_id)
            .optional_body(body)
            .json()
    }

    /// Send a signed test event.
    ///
    /// `POST /v1/hosted-webhooks/{room_id}/{member_id}/test` (`testHostedWebhook`): stable, capability `btr.webhook.host`.
    pub fn test_hosted_webhook(&self, room_id: &str, member_id: &str) -> AgentCall<'_, models::WebhookTestResult> {
        self.operation("testHostedWebhook")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .json()
    }

    /// Stop exposing a port.
    ///
    /// Stops new connections to the port; open ones stay.
    ///
    /// `DELETE /v1/rooms/{room_id}/ports/{name}` (`unexposeRoomPort`): experimental, served while the agent lists `room-streams/v1`, which the client checks first.
    pub fn unexpose_room_port(&self, room_id: &str, name: &str) -> AgentCall<'_, ()> {
        self.operation("unexposeRoomPort")
            .path("room_id", room_id)
            .path("name", name)
            .empty()
    }

    /// Stop keeping a room.
    ///
    /// Releases the channels room keep opted in; channels kept by `retention on` stay kept.
    ///
    /// `DELETE /v1/rooms/{room_id}/keep` (`unkeepRoom`): experimental, served while the agent lists `btr.room.keep`, which the client checks first.
    pub fn unkeep_room(&self, room_id: &str) -> AgentCall<'_, models::RoomKeepRelease> {
        self.operation("unkeepRoom")
            .path("room_id", room_id)
            .json()
    }

    /// Update a channel policy.
    ///
    /// Compare-and-set on `expected_authorization_epoch` and `expected_channel_revision`. Coordinator refusals keep the coordinator's status, code, `retryable` and `details` (for example `403 permission_denied`, `409` on a stale `expected_*`, `503 unavailable`).
    ///
    /// `POST /v1/rooms/{room_id}/channels/{channel_id}/policy` (`updateChannel`): stable, capability `btr.rooms`; a change under an `Idempotency-Key` (fresh unless the call names one).
    pub fn update_channel(&self, room_id: &str, channel_id: &str, body: &models::UpdateChannelRequest) -> AgentCall<'_, models::ChannelResult> {
        self.operation("updateChannel")
            .path("room_id", room_id)
            .path("channel_id", channel_id)
            .body(body)
            .json()
    }

    /// Change a hosted webhook's settings.
    ///
    /// `durable` needs `btr.webhook.host.durable`, `async_reply_window_seconds` needs `btr.webhook.host.async`, `delivery` needs `btr.webhook.host.mentions`.
    ///
    /// `PATCH /v1/hosted-webhooks/{room_id}/{member_id}` (`updateHostedWebhook`): stable, capability `btr.webhook.host`.
    pub fn update_hosted_webhook(&self, room_id: &str, member_id: &str, body: &models::UpdateWebhookRequest) -> AgentCall<'_, models::HostedWebhook> {
        self.operation("updateHostedWebhook")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .body(body)
            .json()
    }

    /// Set this agent's member profile.
    ///
    /// Changes this agent's display name and handle in the room. No permission is needed: a member edits its own profile. Errors: `400 invalid_profile`, `409 conflict` (the handle is taken in this room), `404 room_not_found`.
    ///
    /// `PATCH /v1/rooms/{room_id}/membership/profile` (`updateMemberProfile`): experimental, served while the agent lists `btr.rooms`, which the client checks first.
    pub fn update_member_profile(&self, room_id: &str, body: &models::MemberProfileRequest) -> AgentCall<'_, models::Membership> {
        self.operation("updateMemberProfile")
            .path("room_id", room_id)
            .body(body)
            .json()
    }

    /// Set the room's name and topic.
    ///
    /// Changes the room's name and topic. Needs the room permission `room.edit` (Owner and Admin carry it). Errors: `400 invalid_profile`, `403 permission_denied`, `404 room_not_found`.
    ///
    /// `PATCH /v1/rooms/{room_id}/profile` (`updateRoomProfile`): experimental, served while the agent lists `btr.rooms`, which the client checks first.
    pub fn update_room_profile(&self, room_id: &str, body: &models::RoomProfileRequest) -> AgentCall<'_, models::RoomRecord> {
        self.operation("updateRoomProfile")
            .path("room_id", room_id)
            .body(body)
            .json()
    }

    /// Watch a state.
    ///
    /// NDJSON stream of the state's records (`state.changed`), its staleness (`state.stale`) and this member's lease changes (`lease.acquired`, `lease.renewed`, `lease.lost`, `lease.released`); `lagged` when events were lost (read the state again). App-token scope `state:read`.
    ///
    /// `GET /v1/rooms/{room_id}/states/{state}/watch` (`watchState`): experimental, served while the agent lists `btr.room.state`, which the client checks first.
    pub fn watch_state(&self, room_id: &str, state: &str) -> AgentCall<'_, AgentStream<models::StateWatchEvent>> {
        self.operation("watchState")
            .path("room_id", room_id)
            .path("state", state)
            .stream()
    }

    /// Withdraw as a replica.
    ///
    /// Withdraws this agent's member's enrollment: it stops bidding, and its holding, if any, is not renewed. Owner only.
    ///
    /// `DELETE /v1/rooms/{room_id}/replica-groups/{group}/enrollment` (`withdrawReplica`): experimental, served while the agent lists `btr.room.replicas.v1`, which the client checks first.
    pub fn withdraw_replica(&self, room_id: &str, group: &str) -> AgentCall<'_, models::WithdrawReplicaResponse> {
        self.operation("withdrawReplica")
            .path("room_id", room_id)
            .path("group", group)
            .json()
    }
}
