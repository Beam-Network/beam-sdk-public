// Generated from specs/agent-api/openapi.json by scripts/agent-api-codegen.mjs. Do not edit:
// run `npm run generate:agent-api` after the contract changes.

/**
 * The fields of each schema an answer normalizes (internal): `[]` an array the agent may send as
 * `null`, read as `[]`; `[]Name` an array of schema `Name`; `Name` a nested schema `Name`.
 */
export const SCHEMA_FIELDS: Readonly<Record<string, Readonly<Record<string, string>>>> = {
  "AcceptWebhookRequest": {
    "exec": "ExecTarget"
  },
  "Channel": {
    "delivery": "DeliveryPolicy",
    "persistence": "PersistencePolicy",
    "log": "ChannelLogPolicy",
    "qos": "QoSIntent",
    "limits": "ResourceLimits"
  },
  "ChannelDetail": {
    "channel": "Channel",
    "provisioning": "ChannelProvisioning"
  },
  "ChannelGrant": {
    "actions": "[]"
  },
  "ChannelList": {
    "channels": "[]Channel"
  },
  "ChannelPersistenceInput": {
    "allowed_modes": "[]"
  },
  "ChannelProvisioning": {
    "controller_unavailable": "MLSControllerUnavailable"
  },
  "ChannelResult": {
    "channel": "Channel"
  },
  "CreateChannelRequest": {
    "delivery": "DeliveryPolicy",
    "persistence": "ChannelPersistenceInput",
    "log": "ChannelLogPolicy",
    "qos": "ChannelQoSInput",
    "limits": "ChannelLimitsInput",
    "initial_grants": "[]InitialChannelGrant"
  },
  "CreateInvitationRequest": {
    "role_ids": "[]",
    "channel_access": "[]InvitationChannelAccess"
  },
  "CreateWebhookRequest": {
    "grants": "[]WebhookGrant"
  },
  "Delivery": {
    "transport_evidence": "TransportEvidence",
    "relates_to": "RelatesTo",
    "source": "MessageSource"
  },
  "ErrorResponse": {
    "error": "Error"
  },
  "GrantList": {
    "grants": "[]ChannelGrant"
  },
  "GrantResult": {
    "grant": "ChannelGrant",
    "channel": "Channel"
  },
  "HistoryMessage": {
    "relates_to": "RelatesTo",
    "source": "MessageSource"
  },
  "HistoryResult": {
    "messages": "[]HistoryMessage",
    "retention": "HistoryRetention"
  },
  "HistoryRetention": {
    "allowed_modes": "[]"
  },
  "HostedWebhook": {
    "upgrade_required_member_ids": "[]",
    "keys_pending_channel_ids": "[]",
    "local": "HostedWebhookLocalState"
  },
  "HostedWebhookEnvelope": {
    "webhook": "HostedWebhook"
  },
  "HostedWebhookList": {
    "webhooks": "[]HostedWebhook"
  },
  "HostedWebhookLocalState": {
    "health": "WebhookHealth",
    "durable_channel_ids": "[]",
    "spool": "WebhookSpool",
    "recent_deliveries": "[]WebhookDeliveryRecord",
    "exec": "ExecView"
  },
  "InboxList": {
    "objects": "[]InboxObject"
  },
  "InitialChannelGrant": {
    "actions": "[]"
  },
  "Invitation": {
    "role_ids": "[]",
    "channel_access": "[]InvitationChannelAccess"
  },
  "InvitationChannelAccess": {
    "actions": "[]"
  },
  "InvitationCreated": {
    "invitation": "Invitation"
  },
  "InvitationEnvelope": {
    "invitation": "Invitation"
  },
  "InvitationList": {
    "invitations": "[]Invitation"
  },
  "MemberRoleResult": {
    "member_role": "MemberRole"
  },
  "Membership": {
    "object_capabilities": "[]",
    "role_ids": "[]",
    "permissions": "[]"
  },
  "MembershipEnvelope": {
    "membership": "Membership"
  },
  "MembershipList": {
    "memberships": "[]Membership"
  },
  "ObjectCancelled": {
    "object": "ObjectPublisherView|StorageObjectStatus"
  },
  "ObjectList": {
    "objects": "[]ObjectView"
  },
  "ObjectPreflight": {
    "recipient_snapshot": "ObjectRecipientSnapshot",
    "excluded_recipients": "[]ObjectExcludedRecipient"
  },
  "ObjectPublisherView": {
    "preflight": "ObjectPreflight",
    "room_transfer": "RoomTransferObject",
    "deliveries": "[]ObjectDeliveryView"
  },
  "ObjectRecipientSnapshot": {
    "recipient_member_ids": "[]"
  },
  "ObjectRecipientView": {
    "room_transfer": "RoomTransferObject",
    "delivery": "ObjectDeliveryView"
  },
  "ObjectStatusEnvelope": {
    "status": "ObjectView|StorageObjectStatus"
  },
  "ObjectView": {
    "publisher": "ObjectPublisherView",
    "recipient": "ObjectRecipientView"
  },
  "PersistencePolicy": {
    "allowed_modes": "[]"
  },
  "PublishObjectRequest": {
    "target_member_ids": "[]"
  },
  "PublishRequest": {
    "persistence": "PersistenceSelection",
    "mentions": "[]",
    "relates_to": "RelatesTo"
  },
  "PublishResult": {
    "transport_evidence": "TransportEvidence",
    "receipts": "[]DeliveryReceipt",
    "not_listening_member_ids": "[]",
    "delivered_member_ids": "[]",
    "member_failures": "[]MemberDeliveryFailure"
  },
  "PutGrantRequest": {
    "actions": "[]"
  },
  "RetentionList": {
    "channels": "[]RetentionStatus"
  },
  "Role": {
    "permissions": "[]"
  },
  "RoleList": {
    "roles": "[]Role",
    "member_roles": "[]MemberRole"
  },
  "RoleResult": {
    "role": "Role"
  },
  "Room": {
    "transfer": "TransferRoom"
  },
  "RoomControlHealth": {
    "failing_rooms": "[]RoomControlFailure"
  },
  "RoomList": {
    "rooms": "[]RoomRecord"
  },
  "RoomRecord": {
    "room": "Room",
    "membership": "Membership",
    "channels": "[]Channel",
    "roles": "[]Role",
    "member_roles": "[]MemberRole",
    "grants": "[]ChannelGrant",
    "resume": "RoomResumeHint"
  },
  "RoomResumeHint": {
    "coordinator_urls": "[]"
  },
  "RoomTransferObject": {
    "protection": "ObjectProtection",
    "file": "ObjectFileLayout",
    "runtimes": "[]TransferRuntime"
  },
  "Status": {
    "capabilities": "[]",
    "btr_channel_kinds": "[]",
    "room_control": "RoomControlHealth"
  },
  "StoragePublishResult": {
    "status": "StorageObjectStatus"
  },
  "UpdateChannelRequest": {
    "delivery": "DeliveryPolicy",
    "persistence": "ChannelPersistenceInput",
    "log": "ChannelLogPolicy",
    "qos": "ChannelQoSInput",
    "limits": "ChannelLimitsInput"
  },
  "Webhook": {
    "upgrade_required_member_ids": "[]",
    "keys_pending_channel_ids": "[]"
  },
  "WebhookDeadLetterList": {
    "dead_letters": "[]WebhookDeadLetter"
  },
  "WebhookDeadLettersRequest": {
    "publication_ids": "[]"
  },
  "WebhookEnvelope": {
    "webhook": "Webhook"
  },
  "WebhookGrant": {
    "actions": "[]"
  },
  "WebhookList": {
    "webhooks": "[]Webhook"
  },
  "WebhookTestEnvelope": {
    "test": "WebhookTestResult"
  },
  "WhisperChannelList": {
    "whispers": "[]WhisperChannel"
  },
  "WhisperDelivery": {
    "transport_evidence": "TransportEvidence",
    "relates_to": "RelatesTo",
    "source": "MessageSource"
  },
  "WhisperResult": {
    "transport_evidence": "TransportEvidence",
    "receipts": "[]DeliveryReceipt",
    "not_listening_member_ids": "[]",
    "delivered_member_ids": "[]",
    "member_failures": "[]MemberDeliveryFailure"
  },
  "ExecTarget": {
    "command": "[]"
  },
  "ExecView": {
    "env_names": "[]"
  },
  "ExecRunList": {
    "runs": "[]ExecRun"
  },
  "AppToken": {
    "scopes": "[]",
    "rooms": "[]"
  },
  "AppTokenRequest": {
    "scopes": "[]",
    "rooms": "[]"
  },
  "AppTokenList": {
    "app_tokens": "[]AppToken"
  },
  "AppTokenCreated": {
    "app_token": "AppToken"
  },
  "AppTokenRevoked": {
    "app_token": "AppToken"
  },
  "MessagePublisher": {
    "role_ids": "[]"
  },
  "MessageDelivery": {
    "transport_evidence": "TransportEvidence",
    "publisher": "MessagePublisher",
    "mentions": "[]",
    "relates_to": "RelatesTo",
    "source": "MessageSource"
  },
  "WhisperMessage": {
    "transport_evidence": "TransportEvidence",
    "publisher": "MessagePublisher",
    "mentions": "[]",
    "relates_to": "RelatesTo",
    "source": "MessageSource"
  },
  "WhisperHistoryEntry": {
    "transport_evidence": "TransportEvidence",
    "publisher": "MessagePublisher",
    "mentions": "[]",
    "relates_to": "RelatesTo",
    "source": "MessageSource"
  },
  "WhisperHistoryResponse": {
    "whispers": "[]WhisperHistoryEntry"
  },
  "EventMember": {
    "role_ids": "[]"
  },
  "Event": {
    "message": "MessageDelivery",
    "member": "EventMember",
    "channel": "EventChannel",
    "log_gap": "EventLogGap",
    "hosted_member": "EventHostedMember",
    "backfill": "EventBackfill",
    "drive": "EventDrive"
  },
  "EventInboxBatch": {
    "events": "[]Event"
  },
  "HistoryMessageDelivery": {
    "publisher": "MessagePublisher",
    "mentions": "[]",
    "relates_to": "RelatesTo",
    "source": "MessageSource"
  },
  "HistoryResponse": {
    "messages": "[]HistoryMessageDelivery",
    "retention": "HistoryRetention"
  },
  "RoomKeepChannel": {
    "retention": "RetentionStatus"
  },
  "RoomKeepStatus": {
    "channels": "[]RoomKeepChannel"
  },
  "RoomKeepRelease": {
    "channels": "[]RoomKeepChannel",
    "released_channel_ids": "[]"
  },
  "CallEvent": {
    "error": "RPCError"
  },
  "CallResult": {
    "parts": "[]CallEvent",
    "final": "CallEvent",
    "error": "RPCError"
  },
  "IncomingEvent": {
    "request": "IncomingRequest"
  },
  "IncomingResult": {
    "requests": "[]IncomingRequest"
  },
  "RespondInput": {
    "error": "RPCError"
  },
  "Capabilities": {
    "ads": "[]CapabilityAdView",
    "rejected": "[]CapabilityAdRejection"
  },
  "Discovery": {
    "providers": "[]MethodProvider"
  },
  "MethodProvider": {
    "method": "CapabilityMethod",
    "load": "CapabilityLoad"
  },
  "StreamList": {
    "streams": "[]StreamInfo",
    "links": "[]StreamLinkInfo"
  },
  "StreamListenerList": {
    "listeners": "[]StreamListener"
  },
  "PortList": {
    "exposures": "[]PortExposure",
    "connections": "[]StreamInfo"
  },
  "DatabaseStatement": {
    "params": "[]"
  },
  "DatabaseQueryEnd": {
    "columns": "[]DatabaseColumn"
  },
  "DatabaseProvider": {
    "load": "CapabilityLoad"
  },
  "DatabaseOffer": {
    "providers": "[]DatabaseProvider",
    "active": "ReplicaActive"
  },
  "DatabaseList": {
    "databases": "[]DatabaseOffer"
  },
  "DatabaseQueryInput": {
    "params": "[]"
  },
  "DatabaseQueryResult": {
    "columns": "[]DatabaseColumn",
    "rows": "[]"
  },
  "DatabaseQueryEvent": {
    "columns": "[]DatabaseColumn",
    "rows": "[]",
    "result": "DatabaseQueryEnd",
    "error": "RPCError"
  },
  "DatabaseExecInput": {
    "params": "[]",
    "statements": "[]DatabaseStatement"
  },
  "DatabaseExecResult": {
    "results": "[]DatabaseStatementResult"
  },
  "DatabaseConsentEntry": {
    "rooms": "[]"
  },
  "DatabaseConsentSaved": {
    "rooms": "[]"
  },
  "DatabaseConsentView": {
    "databases": "[]DatabaseConsentEntry"
  },
  "HostedMember": {
    "roles": "[]",
    "membership": "Membership"
  },
  "HostedMemberEnvelope": {
    "hosted_member": "HostedMember"
  },
  "HostedMemberList": {
    "hosted_members": "[]HostedMember",
    "proposals": "[]CoordinatorHostedMember",
    "available_roles": "[]"
  },
  "CoordinatorHostedMember": {
    "membership": "Membership",
    "delegation": "MemberDelegationSigned"
  },
  "CoordinatorHostedMemberEnvelope": {
    "hosted_member": "CoordinatorHostedMember"
  },
  "CoordinatorHostedMemberList": {
    "hosted_members": "[]CoordinatorHostedMember"
  },
  "CreateAppMemberRequest": {
    "roles": "[]"
  },
  "DelegateHostedMemberRequest": {
    "role_ids": "[]",
    "permissions": "[]"
  },
  "AcceptHostedMemberRequest": {
    "roles": "[]"
  },
  "AppMemberListenEvent": {
    "mentions": "[]"
  },
  "StateView": {
    "checkpoint_attested_by": "[]"
  },
  "StateList": {
    "states": "[]StateView"
  },
  "StateCreateResult": {
    "state": "StateView"
  },
  "StateEntryResult": {
    "entry": "StateEntry"
  },
  "StateEntryPage": {
    "entries": "[]StateEntry"
  },
  "StateWriteInput": {
    "ops": "[]StateMutation"
  },
  "StateWriteResult": {
    "conflict": "StateConflict",
    "keys": "[]"
  },
  "StateWatchEvent": {
    "keys": "[]"
  },
  "StateSnapshot": {
    "entries": "[]StateSnapshotEntry"
  },
  "KeepRoleRequest": {
    "channel_ids": "[]"
  },
  "KeeperStatus": {
    "channel_ids": "[]",
    "channels": "[]KeeperChannel"
  },
  "KeeperList": {
    "keepers": "[]Keeper"
  },
  "BackfillStatus": {
    "keeper_member_ids": "[]"
  },
  "DepotStatus": {
    "channel_ids": "[]"
  },
  "CatchUpResult": {
    "depot_member_ids": "[]",
    "requested": "[]CatchUpRequested"
  },
  "DriveFiles": {
    "files": "[]DriveOp",
    "checkpoint_attested_by": "[]"
  },
  "DriveVersions": {
    "versions": "[]DriveOp"
  },
  "StateCheckpoint": {
    "attestations": "[]CheckpointAttestation"
  },
  "StateCheckpointList": {
    "checkpoints": "[]StateCheckpoint"
  },
  "DriveCheckpoint": {
    "attestations": "[]DriveAttestation"
  },
  "DriveCheckpoints": {
    "checkpoints": "[]DriveCheckpoint"
  },
  "ReplicaGroup": {
    "service": "ReplicaService",
    "replicas": "[]ReplicaMember",
    "active": "ReplicaActive",
    "binding": "ReplicaGroupBinding",
    "enrollments": "[]ReplicaGroupEnrollmentsItem",
    "holding": "ReplicaGroupHolding"
  },
  "ReplicaGroupList": {
    "replica_groups": "[]ReplicaGroup"
  },
  "ReplicaGroupEnvelope": {
    "replica_group": "ReplicaGroup"
  },
  "ReplicaGroupInput": {
    "service": "ReplicaService",
    "replicas": "[]"
  },
  "ReplicaAdEntry": {
    "service": "ReplicaService"
  },
  "HostedMemberRolesRequest": {
    "roles": "[]"
  },
  "ListMethodsResponse": {
    "methods": "[]RPCMethod"
  },
  "AppMemberListMethodsResponse": {
    "methods": "[]RPCMethod"
  }
};
