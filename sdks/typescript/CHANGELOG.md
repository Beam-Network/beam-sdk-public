# Changelog

## 0.13.0

Additions:

- Rooms module (`@beam-network/sdk`, also `@beam-network/sdk/rooms`):
  - `BeamRoomsClient` manages rooms with an organization API key over the coordinator's
    developer Rooms API (`/v1/rooms…`): `listRooms`, `getRoom`, `getSnapshot`,
    `createRoom` (billed to the key), `closeRoom`, `listMemberships`, `removeMembership`,
    `addAgent` (an agent of the organization, with one role, without an invitation),
    `listChannels`, `createChannel` (CLI defaults by kind), `closeChannel`, `listGrants`,
    `putGrant`, `revokeGrant`, `listInvitations`, `createInvitation`, `revokeInvitation`, and
    `enrollAgent` (`POST /v1/agents/enroll-room`, Ed25519 proof). Every room call carries the
    key itself with `X-Beam-Organization-ID` (path prefix exported as `ROOMS_API_PATH`).
  - `BeamLocalAgentClient` is the client of the Beam Agent API, the local Beam agent's versioned
    API (local API 14, contract in `specs/agent-api/openapi.json`), with one method per
    operation of the contract (161, named after their `operationId`): rooms, members, roles,
    invitations, channels, grants, messages (`publish`, `listen`, `history`, `historyPages`),
    retention, whispers (`whisper`, `listenWhispers`), webhook members, hosted webhooks, objects
    and the object inbox, plus `request()` for any other route and `connectWithInvitation`
    (outside the contract). It reaches the agent over its socket, or with `url` and `appToken`
    over its loopback app listener (any other host is refused). `clientName` is sent as
    `Beam-Client`; `Beam-Local-API-Min`/`Max` negotiate 14; `Beam-CLI-Version` is never sent.
    Changes carry an `Idempotency-Key` where the contract lists one.
  - The contract as types and data: the `AgentApi` namespace (one type per schema, generated
    from the contract) and `AGENT_API_OPERATIONS` (method, path, stability, capability,
    idempotency of each operation), `AGENT_API_VERSION`, `AGENT_API_CONTRACT_VERSION`.
  - Messages carry `publisher`, `mentions` and `mentions_me`, and `data`, their decoded bytes.
    `publish` and `whisper` send a string as `text/plain` and bytes as `application/octet-stream`
    unless `contentType` says otherwise; `PublishRequest` and `WhisperRequest` take exactly one of
    text or `payload_base64`.
  - `AgentStream`: the NDJSON streams (`listen`, `listenWhispers`, `streamEvents`) with `ready`,
    `retained`, `history` and `endedByAgent`.
  - Experimental operations check their capability in `GET /v1/status` first and throw
    `RoomsCapabilityUnavailableError` without sending when the agent does not list it: the event
    stream (`streamEvents`, which rejects with `RoomsStreamEndedError` and `resumeSince` when the
    agent drops events), inbox consumers (`readEventInbox`, `ackEventInbox`, …), whisper history,
    room keep, local bots (`acceptHostedWebhook` with `exec`, `listLocalBotRuns`), dead letters,
    channel provisioning and app tokens (`createAppToken`, …).
  - The Room platform of the agent (contract synced from the agent's Room platform, 161
    operations, all new ones experimental): profiles (`updateMemberProfile`,
    `updateRoomProfile`); app streams and port forwarding (`openRoomStream`, `acceptRoomStream`
    and `connectRoomPort` hand over the upgraded connection as a `RoomStreamConnection`);
    RPC between members, capabilities and discovery (`callMethod`, `incomingRequests`,
    `respondRequest`, …); shared state, leases, registers and checkpoints (`setStateKey`,
    `writeStateOps`, `watchState`, `acquireStateLease`, …); history keeper, backfill, depot,
    objects catch-up and drives; databases and their consent (`deleteDatabaseConsent` takes
    `memberId`); app and hosted members, with their roles (`setHostedMemberRoles`: `keeper`,
    `db`, `bot`, replica group) and RPC as the member (`appMemberCallMethod`,
    `appMemberIncomingRequests`, `appMemberRespondRequest`, …); replica groups, which capability
    ads list in their `replicas` section (`AgentApi.ReplicaAdEntry`). `callMethod`, `incomingRequests` and `queryRoomDatabase` answer JSON, or with
    `stream: true` an `AgentStream` of their NDJSON events. A call's deadline, a long poll or a
    state write's `wait_ms` comes on top of the client's timeout. A state key or a method name
    travels as one path segment (`/` as `%2F`).
  - Envelope v2: `publish` takes `kind`, `schemaRef`, `replyTo`, `threadRoot`, `mentions`,
    `correlationId`, `relatesTo` and `envelope`; `listen` and `history` take `sinceSeq` on a
    `total` ordering channel.
  - `messageProvenance()` and `isUnverifiedContent()` read a delivered message's
    `content_verified` and `source` (a history keeper). `content_verified` is optional when read:
    an older agent leaves it out, and its absence never reads as unverified.
  - `AGENT_API_OPERATIONS` entries gain `upgrade` (the answer is `101 Switching Protocols`) and
    `streamLine` (the NDJSON line an operation answers on request).
  - Typed errors from both APIs' error codes: `RoomsError` and `RoomsBadRequestError`,
    `RoomsAuthenticationError`, `RoomsInsufficientCreditsError`, `RoomsPermissionDeniedError`,
    `RoomsNotFoundError`, `RoomsConflictError`, `RoomsExpiredError`, `RoomsRateLimitError`,
    `RoomsUnavailableError`, `RoomsUnsupportedError`, `RoomsServerError`; plus
    `LocalAgentUnavailableError`, `RoomsCapabilityUnavailableError` and `RoomsStreamEndedError`.
    `retryAfter` reads a `Retry-After` given as seconds or as an HTTP date.
    `RoomsPermissionDeniedError.requiredPermissions` names the key permissions a refused call
    lacks, and `requiredScope` the app-token scope. The error of a change carries its
    `idempotencyKey`, to send the same change again.
