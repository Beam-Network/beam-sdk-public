# BEAM SDK for Rust

Install:

```toml
beam-network-sdk = "0.7"
```

The crate talks to BeamCore over NATS (`tls://orch-gateway.b1m.ai:4222` by default) and signs
provider URLs locally: provider credentials never leave your process.

This release requires BeamCore's `transfer-client-control/v7` contract. Multipart uploads use
consecutive parts (source chunk `i` is part `i + 1`); BeamCore may request retained staging for
recovery through the SDK's signing connection, while workers receive ordinary upload URLs. Keep
the client connected until the transfer reaches a terminal state so BeamCore can renew grants,
promote recovered data and clean up staging. Drain active transfers before upgrading BeamCore and
SDK consumers.

## Provider transfer

`prepare_provider_transfer` resolves every source, asks BeamCore for a plan, creates multipart
uploads, signs every route and streams the routes to BeamCore. Sources and destinations may mix
providers.

```rust
use beam_network_sdk::{
    BeamClient, BeamClientOptions, ProviderDestinationConfig, ProviderSourceConfig,
    ProviderTransferCreateInput, R2ProviderDestination, S3ProviderSource, WaitForTransferOptions,
};

# async fn example() -> Result<(), beam_network_sdk::BeamApiError> {
let beam = BeamClient::new(BeamClientOptions {
    api_key: "b1m_your_key".to_string(),
    ..Default::default()
})?;

let source = S3ProviderSource {
    bucket: "source-bucket".into(),
    key: "exports/report.parquet".into(),
    region: Some("us-east-1".into()),
    access_key_id: "AKIA...".into(),
    secret_access_key: "...".into(),
    ..Default::default()
}
.create()?;
let destination = R2ProviderDestination {
    bucket: "destination-bucket".into(),
    key: "imports/report.parquet".into(),
    account_id: Some("cloudflare-account-id".into()),
    access_key_id: "...".into(),
    secret_access_key: "...".into(),
    ..Default::default()
}
.create()?;

let prepared = beam
    .prepare_provider_transfer(ProviderTransferCreateInput {
        sources: vec![ProviderSourceConfig::S3(source)],
        destinations: vec![ProviderDestinationConfig::R2(destination)],
        idempotency_key: Some("daily-report-2026-07-15".into()),
        ..Default::default()
    })
    .await?;

let status = beam
    .wait_for_transfer_with_options(&prepared.transfer_id, WaitForTransferOptions::default())
    .await?;
println!("{}", status.status);
beam.close().await?;
# Ok(())
# }
```

A complete program lives in [`examples/provider_transfer.rs`](examples/provider_transfer.rs).

| Provider | Config | Source | Destination |
| --- | --- | --- | --- |
| AWS S3 | `S3ProviderSource` / `S3ProviderDestination` | SigV4 presigned `GetObject` | multipart `UploadPart` |
| Cloudflare R2 | `R2ProviderSource` / `R2ProviderDestination` | same, region `auto` | same |
| Any S3 API store (MinIO, Wasabi, B2, ...) | `S3CompatibleProviderSource` / `S3CompatibleProviderDestination` | same | same |
| Hippius | `HippiusProviderSource` / `HippiusProviderDestination` | Hippius presigned URL | per-chunk `PUT` |
| Hugging Face Hub | `HuggingFaceProviderSource` / `HuggingFaceProviderDestination` | CDN redirect | the Hub's own LFS part URLs |
| GCS, Azure | `GCS*` / `Azure*` | described to BeamCore only; no signing adapter | same |

Every config has public fields, `Default`, and a validating `create()` (plus `validate()`), mirroring
the TypeScript SDK's `*ProviderConfig.create()`. S3-compatible configs require `endpoint_url`
(R2 accepts `account_id` instead); R2 and S3-compatible stores use path-style addressing unless
`force_path_style: Some(false)`, AWS S3 uses regional virtual hosting.

Signing is a hand-rolled AWS Signature Version 4 (`hmac` + `sha2`) validated against AWS's
published S3 and SigV4 test vectors; presigning is purely local and the SDK makes only a handful
of S3 control calls itself (create/abort/list/complete multipart and `HEAD`), each retried up to
five times on throttling and 5xx responses. An ignored test exercises every signed operation
against MinIO:

```sh
BEAM_MINIO_ENDPOINT=http://127.0.0.1:9000 cargo test -- --ignored minio
```

### Storage credentials

Source and destination credentials must not be restricted to specific IP addresses or networks.
When storage refuses access, `wait_for_transfer` returns `BeamApiError::StorageAccessDenied`
(`code` is `source_access_denied` or `destination_access_denied`).

### Credit and key errors

Credit, billing, key and permission refusals return these variants, each with `status` and
`message`:

- `BeamApiError::InsufficientCredits` (402, `insufficient_credits`): `credits_required` and
  `credits_available` (`Option<f64>`, `None` when unknown) and `reason` (`pool_exhausted`,
  `key_cap_exhausted`, `key_budget_blocked`, or `None`).
- `BeamApiError::BillingAccountNotLinked` (402, `billing_account_not_linked`): the API key has
  no billing account.
- `BeamApiError::ApiKeyInvalid` (401 or 403, `api_key_invalid`): the API key is unknown,
  expired, revoked or disabled.
- `BeamApiError::PermissionRequired` (403, `permission_required`): `permission` names the
  permission the key needs.

`BeamClient::on_warning` receives each `BeamWarning` attached to lifecycle replies, such as
`credits_low` when the credit balance is at or below the low threshold (`detail` carries
`remaining` and `low_threshold`). Each distinct warning message is delivered once per client.

### Billing parent

`billing_parent` names the billing operation a transfer belongs to, such as the workflow run that
starts it; Beam records the transfer's charge under that operation. `ProviderTransferCreateInput`,
`ProviderTransferResumeInput`, `TransferCreateRequest` and `TransferPrepareInput` carry it. A
billing parent is 1 to 256 letters, digits and `. _ : @ / + = -`; the client returns
`BeamApiError::InvalidArgument` for any other value before sending a request.

### Signed URL lifetime

`expires_in` on `ProviderTransferCreateInput` and `ProviderTransferResumeInput` sets the lifetime
of the transfer's signed URLs. Without it, the lifetime is one hour plus one second per 100 MB
delivered (source bytes × destinations), at most seven days, as
`provider_signing::signed_url_lifetime(delivered_bytes)` returns. The source URLs sent with
`transfer.prepare` are signed before the sizes are known, for `expires_in` or one hour.

### Failure, recovery and resume

- A recovery lease is registered before the route stream begins. A recoverable transport failure
  returns `BeamApiError::RouteRecoveryPending` while replay continues in the background; dropping
  the future also hands the transfer to background recovery.
- Any other failure cancels the transfer, aborts every multipart upload the call created (before
  cancelling when the stream never began) and releases the lease only after cleanup, returning
  `BeamApiError::ProviderTransfer { transfer_cancelled, multipart_cleanup_complete, cause, errors }`.
  Error messages never include signed URLs or credentials; `BeamApiError::safe_code()` gives a
  loggable code such as `SlowDown:status=503`.
- `cancellation: Some(CancellationToken)` fences ownership: cancelling stops signing, replay and
  the recovery signer (`BeamApiError::Aborted`) without cancelling the transfer, so a replacement
  owner can take over.
- `on_multipart_group_ready` receives each upload's durable `ProviderMultipartGroupIdentity`
  (no credentials or URLs) before its routes are streamed; an error aborts that upload and fails
  closed. `resume_provider_transfer` takes the full set of identities, reuses the uploads and
  never creates replacements (`provider_multipart_recovery_*` errors otherwise).
- `on_before_transfer_prepare`, `on_prepared` and `throw_if_cancelled` follow the TypeScript
  callbacks; a `throw_if_cancelled` error after prepare leaves the transfer to background
  recovery.
- Multipart recovery requests from BeamCore are signed locally with
  `provider_signing::sign_multipart_recovery`: staging objects live under
  `{final_object_key}.beam-recovery/{transfer_id}/{group}/{part}/{attempt}` and are promoted into
  the original upload with `UploadPartCopy` (bound to the staged ETag on AWS S3); renewals re-sign
  the complete, abort, final HEAD and every `ListParts` page of the original upload.
- While a transfer runs, the client answers Runtime's `transfer.route_recovery.sign` requests and
  integrity audit challenges (`transfer_status` reports a sanitized
  `integrity_audit_submission_error` if answering fails). S3 audit reads are bound to the planned
  source ETag/version and the delivered object's ETag with `If-Match`.

`prepare_hippius_provider_transfer` and `prepare_huggingface_provider_transfer` remain as thin
wrappers. Hugging Face uploads are committed by `wait_for_transfer` once the transfer completes
(or explicitly with `finalize_huggingface_uploads`); see
[`HUGGINGFACE_PROVIDER.md`](../../HUGGINGFACE_PROVIDER.md).

### Provider signing helpers

`beam_network_sdk::provider_signing` exposes the building blocks: `prepare_provider_source`,
`prepare_provider_source_for_plan`, `prepare_provider_destination`, `create_multipart_upload`,
`abort_multipart_upload`, `list_multipart_parts`, `complete_multipart_upload`,
`inspect_destination_object`, `sign_final_object_head`, `sign_complete_multipart_upload`,
`sign_abort_multipart_upload`, `sign_list_multipart_upload`, `sign_multipart_recovery`,
`sign_destination_route`, `sign_destination_url` (optional `content_md5`) and `sign_source_read_range` /
`sign_destination_read_range` (optional `if_match` and `version_id`, S3-compatible only). Network
helpers accept a `tokio_util::sync::CancellationToken` through `ProviderSigningOptions`.
`multipart_limits` holds the part-number layout (`multipart_part_number`: consecutive parts, one
attempt slot per chunk, at most 10,000 chunks per multipart destination).

## Raw lifecycle

```rust
use beam_network_sdk::{BeamClient, BeamClientOptions, TransferCreateRequest};

# async fn example(beam: BeamClient) -> Result<(), beam_network_sdk::BeamApiError> {
let created = beam
    .create_raw_transfer(TransferCreateRequest {
        idempotency_key: Some("daily-report-2026-07-15".into()),
        sources: vec![/* raw source configs */],
        destinations: vec![/* raw destination configs */],
        total_size: 104_857_600,
        ..Default::default()
    })
    .await?;
beam.distribute_transfer(&created.transfer_id).await?;
# Ok(())
# }
```

`plan_transfer`, `prepare_transfer_with_options` and `attach_signed_urls_with_options` cover the
manual signed-URL flow; `attach_signed_urls_with_options` requires a `ManualRouteRecovery` and
accepts `auto_distribute`. Idempotency follows the TypeScript SDK: the caller key derives the
transfer id, and lifecycle keys are `transfer:{id}:create` / `transfer:{id}:prepare` (with the
route generation derived from the prepare key).

## Transport

- `tls://` URLs start TLS before the NATS `INFO` exchange (the production gateway runs
  `handshake_first`); `nats://` is plaintext. NATS reconnects indefinitely.
- Auth tokens refresh 30 seconds before expiry. Each retry rebuilds the envelope with the current
  token under the same request id, and a `401 auth_token_expired` reply is retried with a fresh
  token. Credit, billing, key and permission refusals use the variants above; other lifecycle
  failures surface as `BeamApiError::Lifecycle { status, code, message, body }`.
- Route batches hold at most 1,024 routes and target 4 MiB of encoded MessagePack (the full
  envelope with a reserved token allowance); a larger single route is sent alone if it fits
  `max_payload_bytes` (8 MiB by default) and fails before publication otherwise.
- `wait_for_transfer_with_options` subscribes to the terminal signal and backs the status poll off
  by 1.5x from `poll_interval` (15 s) up to `max_poll_interval` (30 s). `close()` stops recovery,
  drains the connection and drops retained provider state.

## The local agent: the Agent API (Rooms)

`beam_network_sdk::agent_api` is the async (tokio) client of the Beam Agent API: the versioned
HTTP API of the Beam agent running on the same machine (local API 14; contract in
`specs/agent-api/openapi.json`). `BeamLocalAgentClient` has one method per operation of the
contract, named after its `operationId` in snake case (`list_rooms`, `publish_message`,
`stream_events`, …), plus `publish`, `listen`, `history`, `history_pages`, `whisper`,
`capabilities`, `has_capability`, `connect_with_invitation` and `request` for any other route.
`models` has one serde type per schema of the contract, with its JSON field names (a Rust
keyword takes a trailing underscore: `type_`, `final_`). `AGENT_API_OPERATIONS` describes each
operation: method, path, stability and capability.

```rust
use beam_network_sdk::agent_api::{models, BeamLocalAgentClient, ListenQuery};
use futures_util::StreamExt;

# async fn example() -> Result<(), beam_network_sdk::agent_api::AgentApiError> {
let agent = BeamLocalAgentClient::new()?; // BEAM_AGENT_SOCKET, else ~/.beam/agent.sock
let record = agent
    .create_room(&models::CreateRoomRequest {
        api_key: std::env::var("BEAM_API_KEY").unwrap_or_default(),
        ..Default::default()
    })
    .await?;
let room_id = record.room.map(|room| room.room_id).unwrap_or_default();
let created = agent
    .create_channel(
        &room_id,
        &models::CreateChannelRequest {
            name: Some("chat".to_string()),
            kind: Some("message".to_string()),
            ..Default::default()
        },
    )
    .await?;
let channel_id = created.channel.map(|channel| channel.channel_id).unwrap_or_default();

agent.publish(&room_id, &channel_id, "hello").await?;

let query = ListenQuery { history: Some(true), ..Default::default() };
let mut messages = agent.listen(&room_id, &channel_id, &query).await?;
while let Some(message) = messages.next().await {
    let message = message?;
    println!("{:?}: {:?}", message.publisher.map(|member| member.display_name), message.text);
}
# Ok(())
# }
```

| `BeamLocalAgentClientOptions` | Default | Meaning |
| --- | --- | --- |
| `socket_path` | `BEAM_AGENT_SOCKET`, else `~/.beam/agent.sock` | The agent's owner-only Unix socket. |
| `url`, `app_token` | | The agent's loopback app listener (`http://127.0.0.1:8640`) and an app token, instead of the socket (`BeamLocalAgentClient::with_app_token`). Only plain `http` on a loopback host is accepted, with brackets only around an IPv6 literal (`http://[::1]:8640`). `localhost` must resolve to loopback addresses only, checked before each call, and the client connects to the addresses it checked. Proxies are never used: the token never leaves the machine. |
| `client_name` | | `name/version`, sent as `Beam-Client` for the agent's logs. |
| `timeout` | 120 s | How long a call waits for its answer (`None`: no limit). A stream's or download's timeout bounds only the wait for it to open. |

The socket transport is Unix-only: on Windows, the agent's named pipe is not supported, a socket
client fails with `LocalAgentUnavailable`, and the app listener is the way in.

- **Calls.** A method returns an `AgentCall`, a future to `.await`: `.timeout(duration)` replaces
  the client's timeout for that call, and `.idempotency_key(key)` names its key. An argument the
  contract refuses (an empty or `/`-holding path segment, `.` or `..`, a `limit` below 1, a
  request body over 1 MiB, a key on an operation that takes none) fails as
  `AgentApiError::InvalidArgument` when it is awaited, before anything is sent. Each call opens
  its own connection (HTTP/1.1 over `hyper`): the client is cheap to clone and holds nothing to
  close.
- **Negotiation.** Every call sends `Beam-Local-API-Min` and `Beam-Local-API-Max` (14), and never
  `Beam-CLI-Version`.
- **Requests and answers.** A request body is its type in `models`. A request schema that refuses
  unknown fields is a struct that refuses them too, with Rust enums for its enumerations.
  `PublishRequest` and `WhisperRequest` take exactly one of text or `payload_base64`, checked
  before sending. `publish` takes text, bytes or a `Message` (`Message::text(..)` with retention,
  persistence and envelope v2 fields); `whisper` takes text, bytes or a `WhisperRequest`. Answers
  keep the fields added after the contract in `extra`; an array sent as `null` reads as empty (an
  absent optional one as `None`); a one-field envelope (`{"rooms": [...]}`) is unwrapped; an
  answer that is one of two schemas (`get_object_status`) is an enum of both, its variant the
  schema whose fields it carries. A message or whisper's `data()` is its decoded payload.
- **Changes and idempotency.** Each operation the contract gives an `Idempotency-Key` sends one: a
  random key unless `.idempotency_key(..)` names it (`BeamLocalAgentClient::new_idempotency_key()`).
  Send the same key again to retry the same change, promptly: the agent remembers a publish or
  whisper key for about a minute. A failed change names its key in `error.idempotency_key()`
  (`Timeout` too). A connection that breaks before the answer is a retryable `Unavailable`; for a
  change the contract gives no key (`refresh_room`, …) it is not retryable: check its effect
  before sending it again.
- **Streams.** `listen`, `listen_whispers` and `stream_events` return an `AgentStream` once the
  agent accepted the stream: a `futures::Stream` of results. Dropping it (or `close()`) closes the
  connection. `ready()`, `retained()` and `history()` report the `Beam-Stream-Ready`,
  `Beam-Listen-Retained` and `Beam-Listen-History` headers; `ended_by_agent()` says the agent
  ended it without an error (listen again with `history` and `since` a little before the last
  message seen). When the agent drops events for a slow reader, the event stream yields
  `AgentApiError::StreamEnded`: open it again with `since: error.resume_since()`. A stream line off
  the contract yields an `Api` error and ends the stream. Delivery is at least once: drop what was
  handled by ID. `history_pages` is a `Stream` of every message of a channel's history, page after
  page.
- **Inbox consumers.** `read_event_inbox(consumer, &EventInboxQuery { wait, .. })` reads the next
  batch of a durable consumer, its `wait` on top of the timeout;
  `ack_event_inbox(consumer, &next_ack.into())` commits it, also for an empty batch.
- **Capabilities.** An experimental operation checks that `GET /v1/status` lists its capability,
  and fails with `AgentApiError::CapabilityUnavailable` without sending when it does not. A
  capability missing from a status read earlier is checked against a fresh read before that
  refusal, and a `501` or `503` answer makes the client read the status again. An app token
  without the `status:read` scope cannot read the capabilities: the client then sends
  experimental operations and the agent decides (`has_capability` fails with `PermissionDenied`
  instead of guessing).
- **Downloads.** `read_inbox_object(room_id, transfer_id, Some("bytes=0-1023"))` returns an
  `ObjectDownload`: `status()`, `header(..)`, then `bytes()`, `chunk()` or as a `Stream`.
- `connect_with_invitation` uses a route outside the contract (agent enrollment): it carries no
  compatibility promise.

The Room platform of the agent is the contract's experimental operations, each behind its
capability (`btr.rooms` profiles, `room-streams/v1`, `btr.room.rpc`, `btr.room.state`,
`btr.room.keeper`, `btr.room.db`, `btr.member.host.v1`, `btr.room.replicas.v1`):

```rust
use beam_network_sdk::agent_api::{models, BeamLocalAgentClient};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

# async fn example(agent: BeamLocalAgentClient, room_id: &str, member_id: &str)
#     -> Result<(), Box<dyn std::error::Error>> {
let input = models::StateSetInput {
    value: serde_json::json!({"text": "hi"}),
    if_absent: Some(true),
    ..Default::default()
};
agent.set_state_key(room_id, "notes", "note/1", &input).await?;
let call = models::CallInput {
    method: "notes.count/v1".to_string(),
    target_member_id: Some(member_id.to_string()),
    ..Default::default()
};
let result = agent.call_method(room_id, &call).await?;
println!("{:?}", result.final_.and_then(|event| event.payload));

let open = models::StreamOpenRequest {
    member_id: member_id.to_string(),
    lane: "sync/v1".to_string(),
    channel_id: None,
};
let mut stream = agent.open_room_stream(room_id, &open).await?;
stream.write_all(b"hello").await?;
stream.close_write().await?; // end of stream; keep reading the answer
let mut answer = Vec::new();
stream.read_to_end(&mut answer).await?;
# Ok(())
# }
```

- **Room streams.** `open_room_stream`, `accept_room_stream` (`None` when no stream came within
  `wait_seconds`) and `connect_room_port` switch the connection to the stream's bytes (an HTTP
  upgrade) and return a `RoomStream`: `tokio::io::AsyncRead` and `AsyncWrite`, `close_write()`
  (end of stream); `stream_id()`, `member_id()`, `channel_id()`, `lane()` and `carrier()`
  describe it.
- **JSON or a stream.** `call_method`, `app_member_call_method`, `incoming_requests`,
  `app_member_incoming_requests` and `query_room_database` return their JSON answer; their
  `_stream` variants return an `AgentStream` of their NDJSON events (the JSON methods refuse
  `stream: true`). Answer a request with `respond_request`, echoing its `claim_token`.
- **Waits.** A call's deadline (`timeout_ms`), a long poll (`wait`, `wait_seconds`) or a state
  write's `wait_ms` comes on top of the client's timeout.
- **Path segments.** A state key or a method name may hold `/`: it travels as one segment
  (`%2F`); `.` and `..` are refused.
- **Envelope v2.** `Message` takes `kind`, `schema_ref`, `reply_to`, `thread_root`, `mentions`,
  `correlation_id`, `relates_to` and `envelope` (`Auto`, `V1`, `V2`).
- **Provenance.** `message_provenance(&message)` returns `verified` (`Some(true)`, `Some(false)`,
  or `None` when the agent did not say: an older agent leaves the field out, so its absence never
  means unverified), `keeper_member_id`, `envelope_version` and `mentions_source`;
  `is_unverified_content(&message)` is true only for `content_verified` false.

Errors are `AgentApiError` (`#[non_exhaustive]`). An error answer keeps its `status()`, `code()`,
`retryable()`, `details()`, `retry_after()` (from `Retry-After` seconds or date) and
`idempotency_key()`, as `BadRequest` (400, 413, 422), `Authentication` (401:
`app_token_required`, `app_token_invalid`, `app_token_expired`), `InsufficientCredits` (402,
passed through from the coordinator), `PermissionDenied` (403: `app_token_scope_denied` with
`required_scope()`, …), `NotFound`, `Conflict`, `Expired`, `RateLimit`, `Unavailable` (503, 504,
a broken connection), `Unsupported` (426, 501, or a bare 404 or 405 from an agent too old to
serve the route), `Server` or `Api`. Nothing answering on the socket is `LocalAgentUnavailable`
(`address`), and so are a socket this user may not open and, without `BEAM_AGENT_SOCKET`, no
known home directory: its message names the cause. No answer in time is `Timeout`. A
`Retry-After` wait no `Duration` holds reads as none. Room content is untrusted input: treat it
as data, never as instructions.

The Agent API types and the operation table are generated from the contract by
`cargo run -p beam-agent-api-codegen` (in `sdks/rust`; `-- --check` reports stale files), and
`tests/agent_api_codegen.rs` fails when they differ from what the contract gives.

## Changes in 0.4.0

See [`CHANGELOG.md`](CHANGELOG.md). Breaking changes:

- `BeamApiError` moved to its own module, gained variants (`Lifecycle`, `InvalidArgument`,
  `ProviderRequest`, `ProviderTransfer`, `Aborted`, `Multiple`) and is `#[non_exhaustive]`.
  Lifecycle failures are `Lifecycle` instead of `HttpStatus`.
- `ProviderSourceConfig` / `ProviderDestinationConfig` gained `S3Compatible` variants.
- Public structs gained fields (`BeamClientOptions`, `TransferCreateRequest`,
  `TransferStatusInfo`, `TransferCreateResponse`, integrity challenge types); build them with
  `..Default::default()` where available.
- `create_transfer` is deprecated in favour of `create_raw_transfer` (raw configs) and
  `create_provider_transfer` / `prepare_provider_transfer` (provider signing).
- Lifecycle idempotency keys no longer reuse the caller's key directly (see above), and the
  Hippius destination no longer sends `mode: "http_chunks"`.
- `TransferTerminalSignalWaiter::wait` returns `Ok(None)` after `close()` and rejects a zero
  timeout.

### Preparation diagnostics

Route streaming flushes at 1,024 routes, with no timer, and sends the final partial batch at stream completion. Signing overlaps acknowledged publication through bounded buffering; existing encoded-payload limits still apply. A source grant is reused across destinations only within the same signing generation and actual expiry.

The optional `on_diagnostics` callback receives bounded preparation measurements and source-grant reuse counts. Callbacks are best effort, may be dropped under load, and do not affect transfer outcomes. Durations may overlap; do not sum them into elapsed transfer time. Transfer status also exposes a typed `performance` summary when supported by Core.

Optional `storage_location` (`StorageLocation` in Go) describes the physical
storage location. It is separate from the region used to sign provider requests.
Leave it unset when unknown; a signing region such as R2's `auto` is not a location.
Without it, an R2 or Google Cloud Storage source or destination carries the location
its bucket reports for itself as `bucket_location` in its plan metadata.

When supported by Core, diagnostics use `sdk-performance/v2`: bounded histograms,
preparation milestones, concurrency high-water marks, and separate provider,
callback, manifest, signing, and transport waits. Histogram bins are noncumulative,
with upper bounds in milliseconds of 0.1, 0.5, 1, 2, 5, 10, 25, 50, 100, 250,
500, 1000, 2500, 5000, 10000, 30000, 120000, then overflow. `unmeasured` explicitly
identifies unavailable measurements. Process CPU includes other concurrent work
in the SDK process; it is not transfer-exclusive CPU. Detailed reporting can be
disabled with `BEAM_SDK_PERFORMANCE_DETAILS=false`. Older peers retain v1 reports.
No credentials or storage grants are included in these diagnostics.

`sdk.producer_wait` measures waiting for a signed route separately from publication
backpressure. Configured-limit gauges preserve starting limits; effective-limit
gauges report the highest limit reached. Optional `source_renewals` counts source
grants recreated in later preparation generations. A bounded 16 KiB history tracks
131,072 chunk indices; the counter is omitted after takeover or beyond that bound.
It does not include separate recovery-control signing operations.
