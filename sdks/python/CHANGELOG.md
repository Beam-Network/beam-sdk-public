# Changelog

## 0.18.0

Additions:

- `beam_network_sdk.agent_api`: `BeamLocalAgentClient`, the async client of the Beam Agent API,
  the local Beam agent's versioned API (local API 14, contract in `specs/agent-api/openapi.json`),
  with one method per operation of the contract (161, named after their `operationId` in snake
  case) and `publish`, `listen`, `history`, `history_pages`, `request()` and
  `connect_with_invitation` (outside the contract). It reaches the agent over its Unix socket, or
  with `url` and `app_token` over its loopback app listener (any other host refused, proxies
  never used). `client_name` is sent as `Beam-Client`; `Beam-Local-API-Min`/`Max` negotiate 14.
  Windows named pipes are not supported yet.
- `models`: one pydantic model per schema, generated from the contract
  (`scripts/agent_api_codegen.py`); `AGENT_API_OPERATIONS`, `AGENT_API_VERSION`,
  `AGENT_API_CONTRACT_VERSION`.
- `AgentStream` for the NDJSON streams (`listen_messages`, `listen_whispers`, `stream_events`),
  `ObjectDownload` for inbox objects.
- Experimental operations check their capability in `GET /v1/status` first and raise
  `AgentCapabilityUnavailableError` without sending. With an app token that lacks `status:read`,
  they are sent and the agent decides.
- Errors by code: `AgentAPIError` and `AgentBadRequestError`, `AgentAuthenticationError`,
  `AgentPermissionDeniedError` (`required_scope`), `AgentNotFoundError`, `AgentConflictError`,
  `AgentExpiredError`, `AgentInsufficientCreditsError`, `AgentRateLimitError`, `AgentUnavailableError`, `AgentUnsupportedError`,
  `AgentServerError`, `AgentStreamEndedError` (`resume_since`); `LocalAgentUnavailableError`
  and `AgentTimeoutError`. A failed change carries its `idempotency_key`.
- The Room platform of the agent (contract synced from the agent's Room platform, 161
  operations, all new ones experimental): profiles; app streams and port forwarding
  (`open_room_stream`, `accept_room_stream` and `connect_room_port` return a `RoomStream` over
  the upgraded connection: `read`, `write`, `close_write`, `aclose`); RPC between members,
  capabilities and discovery (`call_method`, `incoming_requests`, `respond_request`, …); shared
  state, leases, registers and checkpoints; history keeper, backfill, depot, objects catch-up
  and drives; databases and their consent (`delete_database_consent` takes `member_id`); app and
  hosted members, with their roles (`set_hosted_member_roles`: `keeper`, `db`, `bot`, replica
  group) and RPC as the member (`app_member_call_method`, `app_member_incoming_requests`,
  `app_member_respond_request`, …); replica groups, which capability ads list in their
  `replicas` section (`models.ReplicaAdEntry`).
  `call_method`, `incoming_requests` and `query_room_database` return their JSON answer, or with
  `stream=True` an `AgentStream` of their NDJSON events. A call's deadline, a long poll or a
  state write's `wait_ms` comes on top of the timeout. A state key or a method name travels as
  one path segment (`/` as `%2F`).
- Envelope v2: `publish` takes `kind`, `schema_ref`, `reply_to`, `thread_root`, `mentions`,
  `correlation_id`, `relates_to` and `envelope`; `listen_messages` and `get_channel_history`
  take `since_seq` on a `total` ordering channel.
- `message_provenance()` and `is_unverified_content()` read a delivered message's
  `content_verified` and `source` (a history keeper). `content_verified` is optional when read
  (None when absent): an older agent leaves it out, and its absence never reads as unverified.
- `AgentApiOperation` gains `upgrade` and `stream_line`; `AGENT_API_STREAM_LINE_TYPES` maps the
  operations that stream on request to their line model.

## 0.17.2

Fixes:

- `verify_media_webhook` accepts `recording.deleted`, sent once a deleted recording's files are
  purged from its store.
- Bot kit: `MediaSource` plays HTTPS and HLS sources on Debian and Ubuntu. The FFmpeg in PyAV's
  wheels looked for CA certificates only where Red Hat keeps them, so every HTTPS certificate
  failed. HTTPS and RTMPS sources are now checked against `SSL_CERT_FILE` when set, else
  certifi's bundle (`certifi` joins the `media-bot` extra). The kit fetches an HLS playlist, its
  segments and its keys itself, over http(s) only, decrypting AES-128 segments.
- Bot kit: a bot that talks is reported in `active_speakers` (Beam Media highlights it, other
  bots duck their music under it). `AudioOutput` sends pre-encoded Opus, which aiortc sent
  without the RFC 6464 audio level the SFU detects speakers from. `AudioPublisher.write_opus`
  takes `level=` (new `audio_level(pcm)`, as the Go kit's `AudioLevel`), and `AudioOutput` sends
  each frame's level.

## 0.17.1

Fixes:

- `verify_media_webhook` accepts `session.ended` with reason `credits_exhausted`, sent when
  Beam ends a session because its payer's credit no longer covers its media spend.

## 0.17.0

Additions:

- `beam_network_sdk.media` (extra `media`, `cryptography`): beam-media-token/v1 minting and
  verification (`MediaTokenSigner`, `verify_token`), media webhook verification
  (`verify_media_webhook`), beam-sframe-v1 (`SFrameSender`, `SFrameReceiver`), customer key
  documents (`MediaKeyIssuer`, `CustomerKeyProvider`), directory join, node ICE servers and QoE
  beacons. Checked against the vendored media contract vectors in `tests/vectors/media`.
- `beam_network_sdk.media.participant` (extra `media-rtc`, `aiortc`): server-side participants of
  calls and stages: join with a token, receive PCM, I420 or encoded frames per participant,
  subscribe by identity, participant and speaker events, publish PCM or Opus (and VP8), SFrame in
  e2ee sessions, reconnects and QoE beacons. aiortc is pinned to 1.16 (its wheels pull PyAV,
  whose binary wheels bundle GPL FFmpeg libraries; see the README).
- `SFrameReceiver` bounds its per-KID state (spec 7.5): state only after a frame authenticates,
  256 live KIDs, the least recently used one kept as a tombstone (4,096), `kid_limit` when the
  tombstones are full, removed or replaced epochs never installed again. Participants count
  `sframe_kid_limit` in their QoE beacons.
- `SFrameSessionReceivers` (spec 7.5 receiver lifetime): the participant's key manager owns one
  receiver per codec for the session, shared by every receive slot and kept across reconnects, so
  a frame replayed after a forced reconnect is refused. `MediaRequestError.field` names the
  unknown key of a `400 unknown_field`.
  `members_only_refused` (members-only admission of e2ee/MLS sessions).
- Sealed key documents (`beam-media-sealed-keys/v1`, `docs/media-bots.md`): an
  e2ee session's keys sealed (HPKE) to one bot's X25519 key, whose private half (the seal key)
  its app's server never has. `beam_network_sdk.media.SealedKeyProvider` (asks again while the
  key URL answers `409 keys_pending` or `429`; refuses keys sealed over 10 min ago),
  `seal_keys`, `open_sealed_keys`, `parse_seal_key`, `seal_public_key`. The bot kit uses it
  when the secret `BEAM_MEDIA_SEAL_KEY` is set with `BEAM_MEDIA_KEY_URL`.
- `beam_network_sdk.media.bot` (extra `media-bot`; `media-bot-whisper` adds faster-whisper): the
  media bot kit, eleven bricks with the Go kit's names: `runtime`, `audio_in`, `segmentation`,
  `audio_out` (profiles `voice` and `music`: stereo Opus `audio` application at 96–128 kbit/s
  without DTX, encoded by the kit through PyAV), `sources`, `ai`, `turns`, `text_out`,
  `control` (signed command endpoint and polling, D-B5), `capture`, `consent`. The helpers of
  `examples/server-ai-backends` moved into it; that example package is removed. Its commands,
  polling, delivery events, health, leave reasons and settings follow the protocol shared with
  the Go kit (`docs/media-bots.md`); remote `play` goes through a location and host policy
  (`BEAM_BOT_SOURCE_*`); consent fails closed (`consent_refused`).
- `Participant.set_activities` (S65): `recording`, `transcribing`, `translating`, `assisting`;
  the kit's consent brick resends its latest set after `rate_limited` (1 s,
  `SET_ACTIVITIES_MIN_INTERVAL_MS`) and on every new event channel.
- The kit mints `kind: "bot"` tokens (`BEAM_BOT_KIND`, `human` to leave the claim out for nodes
  that predate S63).
- Delivery receipts (S68): a `Participant` joins with an Ed25519 `receipt_key` of its own (in memory),
  gives the directory's receipt grant to nodes, and signs every 20 s, per connection, its connected time
  and the media bytes it received (a publication: sent). It joins again on `receipt_missing` and
  `receipt_mismatch`; a publication its node closed that way is published again, alone. Nothing is signed with a directory that offers no grant, one from before S68 or a
  node that binds none. The bot kit uses it as is. `beam_network_sdk.media.receipts` has the formats;
  `directory.join` takes `receipt_key`.

Changes:

- Received bytes (receipts and beacons) are the contract's media bytes (11.5): header extensions count,
  padding, RTX and packets received again do not.
- The `dev` extra installs aiortc on Python 3.11+ only (aiortc 1.16 needs it); the participant
  and bot kit tests skip on 3.10.
- A pre-encoded publisher drops its oldest queued frame when nothing drains it (connecting,
  recovering) instead of raising.
- `beam_network_sdk.media` token verification follows S60 of `docs/media-delivery.md`:
  `stream_key:*` identities are reserved for managed keys (`mk-*`, else `token_claims_invalid`),
  and `TokenVerifier.verify` refuses a verified one with `token_grant_only` (an ingest grant is
  accepted only by an ingest node). Vectors updated.

Fixes:

- `Participant` beacons carry the received bytes (aiortc 1.16 has none in its statistics, so they
  said 0), retransmissions left out, and cover the connected time, also when the participant only
  publishes or everyone is silent. None is sent while the receive connection is down.
- A participant with more than one receive slot of a kind connects: nodes list their ICE
  candidates in the first bundled media section only, and aiortc read them from the last one, so
  ICE never started and the join timed out. Answers now get the bundle's candidates in every
  bundled section before `setRemoteDescription` (WHEP, WHIP and renegotiations).
- `Participant.connect` and reconnects wait out `503 topology_pending` (and `no_capacity`,
  `rate_limited`) from the directory, asking again after `retry_after_ms` (a floor, with backoff
  and jitter) up to `ParticipantConfig.join_max_wait` (30 s, 0: no retry); `connect_timeout` now
  bounds opening the connection after the join.
- Bot slot sizing counts audio and video against one total of 32 per connection
  (`MAX_RECEIVE_SLOTS`): `audio_slots(listen, kind, video_slots)` and `Bot(video_slots=…)`.
- Utterances end when a speaker stops sending or sends only DTX comfort noise: gaps between
  chunks count as silence, `Segmenter.tick` (run by `Listener` every 100 ms) ends one after
  `silence_ms` without a loud chunk, and `AudioIn` ends a track's utterance when it is muted or
  detached. A publication's re-join waits out `topology_pending` too.
- Voice agent: the system message is byte-stable across turns (`ai.call_messages`), so the
  model server keeps its prompt cache and the time to first token stays flat; each user message
  names its speaker with a quoted, capped `[from "name"]` prefix framed as an untrusted label, the
  history window moves half its size at a time, and `ai.without_label` drops a label the model
  echoes. Qwen3 models get `/no_think` and `ai.without_thinking` drops `<think>` blocks before
  speech; with `thinking=True` it holds only the first 64 non-blank characters looking for a
  `</think>` without its opening tag, so an answer without tags streams at once.

## 0.16.0

Additions:

- R2 and GCS sources and destinations carry the location their bucket reports for
  itself, as `bucket_location` in the transfer plan, when no `storage_location` is
  declared. The client asks each bucket once, within three seconds; a bucket that does
  not answer goes without it.
- `signed_url_lifetime_seconds`: without `expires_in`, a transfer's signed URLs last one
  hour plus the delivered bytes (source bytes × destinations) at 100 MB/s, at most seven
  days.

Changes:

- Waiting on a transfer keeps going through retryable status failures.
- A route batch is checked whole before it is split by payload size.

## 0.15.0

Additions:

- Box as a transfer source: `BoxProviderSource` names a Box file by ID, and
  `box_folder_sources` lists a folder's files, recursively. Each file is read at the
  version recorded when the transfer is prepared, and workers get a Box download link
  and a `Range`, never the access token.
- Box as a transfer destination: `BoxProviderDestination` writes each source as one file
  in a Box folder through a Box upload session, with file-scoped upload tokens the SDK
  mints, renews and revokes as BeamCore asks. A source without a trusted SHA-1 is
  digested by BeamCore when it can read the source directly over HTTPS; otherwise it is
  refused with `box_trusted_digest_required` before anything is written.
- `BoxAPIError` for failed Box calls and `BoxDestinationError` for refused Box
  destinations, and the destination-session capability in `runtime.hello`, which
  BeamCore uses to recover Box uploads after it restarts or moves a transfer. Keep the
  SDK open until a Box transfer is terminal.

## 0.14.0

Additions:

- `InsufficientCreditsError`, `BillingAccountNotLinkedError`, `ApiKeyInvalidError` and
  `PermissionRequiredError` for credit, billing, key and permission refusals.
- Lifecycle reply warnings such as `credits_low` are logged on the
  `beam_network_sdk.warnings` logger.
- `billing_parent` on `create_transfer`, `prepare_provider_transfer`,
  `resume_provider_transfer`, `create`, `create_and_distribute` and `prepare`.
- `beam-send` prints credit and key refusals and exits with status 1.

## 0.13.5

- BeamCore NATS connections use the inbox prefix `_INBOX.c.<key prefix>`, required once BeamCore scopes reply inboxes.
- Transfer ids derived from an idempotency key are scoped to the authenticated client.

## 0.13.4

- Worker source reads are pinned to the source object version captured at prepare.

## 0.13.3

- Packaging: the sdist contains only the hermetic test suite.

## 0.13.2

- Docs: minimal storage-credential text.

## 0.13.1

- Docs: shorter storage-credential guidance.

## 0.13.0

Removals:

- `chunk_size` and `beam-send --chunk-size`; Beam chooses the chunk size.

## 0.12.0

Additions:

- `BeamTransferFailedError`, its `BeamStorageAccessError` subclass and `transfer_failed_error`.
- Docs: storage credentials must not be restricted to specific IP addresses or networks.

Changes:

- `wait_complete` raises `BeamTransferFailedError` instead of `BeamAPIError` for a failed transfer.
- `beam-send` prints a failed transfer's error and exits with status 1.

## 0.10.0

This release brings the Python SDK to parity with the TypeScript SDK, on top of the `transfer-client-control/v7` multipart contract released in 0.9.0.

Fixes:

- `tls://` lifecycle URLs, including the production gateway, now connect with TLS handshake-first and verify the gateway hostname. Before this, the Python SDK could not connect to `tls://orch-gateway.b1m.ai:4222`.
- When a provider transfer failed and could not be recovered, releasing the recovery lease cleared the multipart state before cleanup read it, so created uploads were never aborted. The transfer is now cancelled without releasing the lease, and the lease is released only after cleanup. Cleanup follows the TypeScript order: it aborts first if the route stream never began, retries a failed early abort after cancellation, drops aborted entries, and runs with bounded concurrency.
- Route-recovery signing failed for Hippius and Hugging Face destinations. It now signs plain PUTs for them, and rebuilds multipart controls from the upload ID the Runtime requests.
- Recovery part numbers are checked against the v7 mapping `source_chunk_index + 1`, and `attempt_slot` must be 0. `multipart_part_number(index, attempt_slot)` now takes the attempt slot instead of a logical attempt index and rejects any slot other than 0 instead of ignoring it.
- Route recovery signing, now served by a dedicated signer that also covers resumed transfers and Hippius and Hugging Face destinations, applies the v7 multipart recovery signing (`sign_multipart_recovery`) to every recovered route, as the TypeScript SDK does.
- S3 and R2 source metadata now also records `last_modified`, `content_length`, `driver` and `endpoint_url`, alongside the `etag` and `version_id` pinned since 0.7.8, so integrity audits can pin source reads. Destinations record `driver` and `endpoint_url`.
- Route batches target 4 MiB, with room reserved for the auth token. A single route larger than that but within `max_payload_bytes` is sent alone.
- The auth token is refreshed 30 s before it expires.
- A `recovery: "route_replay_required"` reply now triggers route replay.
- Route replay re-streams the retained plan. It no longer prepares again, repeats the source HEAD, or re-hashes for Hugging Face.
- Lifecycle idempotency keys match TypeScript: `transfer:{id}:create` and `transfer:{id}:prepare`, and the route generation is derived from the prepare key.
- `cancel()` always releases the recovery lease and stops recovery signing and integrity grants.
- Recovery signing is bounded by `route_signing_concurrency`.

Additions:

- `resume_provider_transfer` takes over a transfer in a new process, reusing its existing multipart uploads.
- `create_transfer`, the TypeScript-named alias of `prepare_provider_transfer`. It distributes by default.
- New `prepare_provider_transfer` hooks: `on_before_transfer_prepare`, `on_prepared`, `on_multipart_group_ready` (which receives a credential-free `ProviderMultipartGroupIdentity`) and `throw_if_cancelled`.
- An `ownership` fence (`BeamCancellationToken`). Cancelling it stops this owner's signing and replay without cancelling the transfer or aborting a replacement owner's uploads. A fenced owner's background recovery never replays into, or releases, a replacement owner's lease; if the calling task is itself cancelled, `CancelledError` still propagates.
- `BeamProviderTransferError`, which carries `errors`, `transfer_cancelled` and `multipart_cleanup_complete`, with sanitized messages.
- `BeamSDK` options: `max_payload_bytes`, `multipart_control_concurrency` (default 2), `transfer_client_subject_prefix` and `transfer_runtime_shard_count`.
- `S3CompatibleProviderSource` and `S3CompatibleProviderDestination`, for MinIO, Wasabi and other S3 APIs.
- Hybrid helpers: `sign_destination_url` (with `content_md5`), `list_multipart_parts`, `complete_multipart_upload`, `inspect_destination_object` and `prepare_provider_source_for_plan`.
- `TransferStatusInfo.name` and `integrity_audit_submission_error`. Grant failures are now reported in the status (sanitized) rather than only logged, and concurrent polls share one submission per audit.
- Typed `IntegrityAuditChallenge`, which still supports `challenge["audit_id"]`. `TransferCreateResponse.transfer_key`.
- Package exports: the multipart limits under their TypeScript names (`MULTIPART_ATTEMPT_SLOT_COUNT`, now 1, with `MULTIPART_ATTEMPT_SLOTS` kept as an alias), the provider signing helpers, and the Hugging Face models.
- S3 clients are cached per configuration and make up to 5 attempts per call.

Changes:

- `TransferStatusInfo.destination_groups` is now optional.
- Route metadata keeps `etag_required` in the per-route attempt fields.
- A custom boto3 `client_factory` is now called as `factory("s3", **kwargs)` for every provider, including R2 (previously R2 passed `service_name="s3"` as a keyword).
- R2 presigned URLs now use path-style addressing, because `force_path_style` defaults to on for custom endpoints, as in TypeScript.
- `TransferPrepareResponse` and `TransferPlanResponse` parse failed responses that have no plan. Their plan fields are therefore typed optional; a successful response still requires them.
- `MultipartGroupManifest.final_object_metadata` must be exactly `{"beam-transfer-id": ...}`, and `expected_part_count` is capped at 10000.
- An explicit `idempotency_key` no longer replaces the create or prepare lifecycle key. It still derives the transfer ID.

## 0.9.0

- Use `transfer-client-control/v7`. Multipart uploads use one attempt slot, so each source chunk owns one consecutive part: `part_number = source_chunk_index + 1`, `attempt_slot` is always 0, and a multipart group's `max_part_number` equals its `expected_part_count`. Compact plans must declare `multipart_attempt_slots: 1` and the `source_chunk_index + 1` part-number formula.
- Keep `etag_required` in compact route attempt metadata.
- Add `sign_multipart_recovery`, invoked for every route recovery request: it renews direct multipart controls, or signs a staged per-attempt recovery object with its HEAD, DELETE and `UploadPartCopy` into the original upload, plus listing and deletion of staged objects.

## 0.7.8

- Retain the S3 and R2 source HEAD `ETag` and `VersionId` in prepared source metadata, so integrity grants pin the prepared source object.

## 0.7.6

- Submit source and destination signed range grants for a transfer's pre-completion integrity challenge.

## 0.7.5

- Report the installed distribution version from `__version__` and `beam-send --version`. 0.7.4 reported 0.7.3, because the version was declared both in `pyproject.toml` and as a literal in `__init__.py` and the two drifted.

## 0.7.4

- Use the `b1m_` API key prefix in documentation and examples, matching the keys the Beam Console issues.

## 0.7.2

- Reuse the same default route generation for idempotent prepare retries.

## 0.7.1

- Default encoded route messages to 8 MiB while preserving explicit overrides.
- Expose `BeamRouteRecoveryPendingError` when process-local route replay remains active.

## 0.6.0

- Simplified the Python SDK to transfer creation and transfer lifecycle management.
- Kept `beam-send` as the only packaged CLI entry point.
- Removed local receiver, sender, worker, sink, API wrapper, and MCP modules.
- Removed stream, destination-manager, network, orchestrator, worker, and security managers from `BeamSDK`.
- Kept provider-aware transfer preparation for S3, R2, GCS, Azure, and Hippius models.
