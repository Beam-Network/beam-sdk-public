# BEAM SDK for Python

The Python SDK for BEAM 0.6.0 is now transfer-only. It exposes `BeamSDK.transfers` for transfer creation, provider-aware preparation, distribution, cancellation, status reconciliation, and event-driven completion waiting.

## Install

```bash
pip install beam-network-sdk
```

Optional extras:

```bash
pip install beam-network-sdk[s3]        # S3 provider signing
pip install beam-network-sdk[r2]        # Cloudflare R2 provider signing
pip install beam-network-sdk[gcs]       # GCS provider models
pip install beam-network-sdk[dev]       # lint/typecheck tooling
```

## Configuration

| Setting | Purpose |
| ------- | ------- |
| `BEAM_NATS_URL` | Beam NATS lifecycle endpoint when neither `nats_url` nor `environment` is passed. |
| `BEAM_API_KEY` | API key authentication. |

Pass `api_key` explicitly or set `BEAM_API_KEY`. Provide either `nats_url` or `environment`, not both.

`tls://` lifecycle URLs, including the production gateway `tls://orch-gateway.b1m.ai:4222`,
connect with TLS handshake-first and verify the gateway hostname. The gateway sends no
plaintext `INFO`, so this is required, and matches the TypeScript SDK.

`BeamSDK` options mirror the TypeScript `BeamClientOptions`:

| Option | Default | Purpose |
| ------ | ------- | ------- |
| `timeout` | `30.0` | Seconds per lifecycle request. |
| `route_signing_concurrency` | `64` | Routes signed concurrently; also bounds recovery signing and integrity grants. |
| `multipart_control_concurrency` | `2` (`BEAM_DEFAULT_MULTIPART_CONTROL_CONCURRENCY`) | Concurrent multipart create/abort calls. |
| `max_payload_bytes` | `8 MiB` | Hard guard on encoded lifecycle messages. |
| `transfer_client_subject_prefix` | `beam.transfer.client` | NATS subject prefix. |
| `transfer_runtime_shard_count` | `TRANSFER_RUNTIME_SHARD_COUNT` or `1` | Transfer runtime shard count. |

All counts must be positive integers.

## Basic Transfer

```python
import asyncio

from beam_network_sdk import BeamSDK
from beam_network_sdk.models import DestConfig, SourceConfig


async def main() -> None:
    async with BeamSDK(api_key="b1m_your_key", environment="dev") as beam:
        transfer = await beam.transfers.create(
            sources=[
                SourceConfig(
                    type="http",
                    url="https://downloads.example.com/report.parquet",
                )
            ],
            destinations=[
                DestConfig(
                    type="http",
                    url="https://storage.example.com/ingest/report.parquet",
                )
            ],
            total_size=104_857_600,
            name="daily-report",
            progressive_mode=True,
        )

        await beam.transfers.distribute(transfer.transfer_id)
        status = await beam.transfers.wait_complete(transfer.transfer_id)
        print(status.status)


asyncio.run(main())
```

## Provider-Aware Transfer

```python
import asyncio

from beam_network_sdk import BeamSDK
from beam_network_sdk.models import S3ProviderDestination, S3ProviderSource


async def main() -> None:
    async with BeamSDK(api_key="b1m_your_key", environment="dev") as beam:
        transfer = await beam.transfers.prepare_provider_transfer(
            sources=[
                S3ProviderSource(
                    bucket="source-bucket",
                    key="exports/report.parquet",
                    region="us-east-1",
                    access_key_id="...",
                    secret_access_key="...",
                )
            ],
            destinations=[
                S3ProviderDestination(
                    bucket="dest-bucket",
                    key="imports/report.parquet",
                    region="us-east-1",
                    access_key_id="...",
                    secret_access_key="...",
                )
            ],
            distribute=True,
        )
        print(transfer.transfer_id)


asyncio.run(main())
```

Provider credentials stay in the SDK process. BeamCore receives prepared HTTP source URLs and signed destination routes.

Source and destination credentials must not be restricted to specific IP addresses or
networks. When storage refuses access, `wait_complete` raises `BeamStorageAccessError`
(`code` is `source_access_denied` or `destination_access_denied`).

`create_transfer(...)` is the TypeScript `createTransfer` name for the same call. It
distributes by default. `prepare_provider_transfer` keeps its `distribute=False` default.

S3 and R2 sources record the object's `etag`, `version_id`, `last_modified` and
`content_length` from the HEAD request. Integrity audits use them to pin source reads
with `If-Match`/`VersionId`. A Box source records its file version as `version_id`,
and every read resolves a download URL for that version.

### S3-compatible storage

`S3CompatibleProviderSource` and `S3CompatibleProviderDestination` cover any S3 API
(MinIO, Wasabi, Backblaze B2, and similar):

```python
from beam_network_sdk import S3CompatibleProviderDestination

destination = S3CompatibleProviderDestination(
    provider="wasabi",                      # reported to BeamCore, lower-cased
    bucket="archive",
    key="imports/report.parquet",
    endpoint_url="https://s3.us-east-1.wasabisys.com",
    access_key_id="...",
    secret_access_key="...",
    # region=..., session_token=..., force_path_style=..., account_id=...
)
```

`endpoint_url` is required except for `s3` (AWS regional endpoint) and `r2` (derived
from `account_id`). The region defaults to `auto` for R2 and `us-east-1` otherwise.
Path-style addressing is on by default for custom endpoints. S3 clients are cached per
provider, endpoint, region, and credentials, and retry each call up to 5 attempts in
total.

### Hooks, cancellation, and ownership

```python
from beam_network_sdk import BeamCancellationToken

ownership = BeamCancellationToken()
groups = []

prepared = await beam.transfers.prepare_provider_transfer(
    sources=[...],
    destinations=[...],
    on_before_transfer_prepare=lambda: None,   # sources resolved, before transfer.prepare
    on_prepared=save_transfer_id,              # before any route is streamed
    on_multipart_group_ready=groups.append,    # after each upload is created
    throw_if_cancelled=check_deadline,         # def check_deadline(transfer_id=None): ...
    ownership=ownership,
)
```

Hooks can be sync or async.

- `on_multipart_group_ready` receives a `ProviderMultipartGroupIdentity` holding the
  transfer, group, source, destination, object key, upload ID, size, part count, and
  expiry. It contains no credentials, headers, or URLs. If the hook raises, that upload
  is aborted and the transfer fails closed.
- If `on_prepared` or `throw_if_cancelled` raises, or the calling task is cancelled
  with `asyncio`, the foreground call stops. The recovery lease keeps the prepared
  transfer going in the background.
- `ownership.cancel(reason)` may be called from any thread. It fences this owner:
  signing, route replay, and multipart creation stop, and this owner's recovery lease
  and signer are released. It does **not** cancel the transfer, and it never aborts
  uploads that a replacement owner may use.

### Resuming in another process

Persist the identities from `on_multipart_group_ready`. A new process can then take
the transfer over without creating replacement uploads:

```python
prepared = await beam.transfers.resume_provider_transfer(
    transfer_id=saved_transfer_id,
    multipart_groups=saved_identities,         # ProviderMultipartGroupIdentity or dicts
    sources=[...],
    destinations=[...],
    ownership=new_owner_token,
)
```

`resume_provider_transfer` re-prepares the transfer under a fresh
`transfer:{id}:prepare:resume:{uuid}` key and gets a new route generation. It checks
that BeamCore returned the same transfer, then reuses the given upload IDs. The
identities must cover every multipart group of the plan exactly once. Otherwise it
raises a `provider_multipart_recovery_*` error, and nothing is created. As in the
TypeScript SDK, `distribute` defaults to `True`.

### Failures

A transfer failure that cannot be recovered raises `BeamProviderTransferError`, after
the SDK has cancelled the transfer and aborted the uploads it created:

- If the route stream never began, uploads are aborted first. A failed abort is retried
  once after cancellation.
- Otherwise the transfer is cancelled first, so that no worker finishes a part after
  its upload is aborted.

`errors` lists the cause, then any cancellation or cleanup failure.
`transfer_cancelled` and `multipart_cleanup_complete` report the outcome of each step.
Messages carry only error types and HTTP statuses, never signed URLs. The recovery lease
is released only after cleanup finishes, because cleanup still needs the retained
credentials.

### Credit and key errors

A refused lifecycle request raises `BeamAPIError` (`status_code`, `detail`, `body`).
Credit, billing, key and permission refusals raise these subclasses, each with `code`:

- `InsufficientCreditsError` (402, `insufficient_credits`): `credits_required` and
  `credits_available` (floats, or `None` when unknown) and `reason` (`pool_exhausted`,
  `key_cap_exhausted`, `key_budget_blocked`, or `None`).
- `BillingAccountNotLinkedError` (402, `billing_account_not_linked`): the API key has no
  billing account.
- `ApiKeyInvalidError` (401 or 403, `api_key_invalid`): the API key is unknown, expired,
  revoked or disabled.
- `PermissionRequiredError` (403, `permission_required`): `permission` names the
  permission the key needs.

Advisories attached to lifecycle replies, such as `credits_low` when the credit balance is
at or below the low threshold, are logged at `WARNING` on the `beam_network_sdk.warnings`
logger as `<code>: <message>`, once per distinct message.

### Billing parent

`billing_parent` names the billing operation a transfer belongs to, such as the workflow
run that starts it; Beam records the transfer's charge under that operation.
`create_transfer`, `prepare_provider_transfer`, `resume_provider_transfer`, `create`,
`create_and_distribute` and `prepare` accept it. A billing parent is 1 to 256 letters,
digits and `. _ : @ / + = -`; the SDK raises `ValueError` for any other value before
sending a request.

### Signed URL lifetime

`create_transfer`, `prepare_provider_transfer` and `resume_provider_transfer` sign
transfer URLs for `expires_in` seconds. Without `expires_in`, the lifetime is one hour plus
one second per 100 MB delivered (source bytes × destinations), at most seven days, as
`signed_url_lifetime_seconds(delivered_bytes)` returns. The source URLs sent with
`transfer.prepare` are signed before the sizes are known, for `expires_in` or one hour.

### Hybrid helpers

These are provider metadata operations. None of them reads or proxies object bytes:

- `sign_destination_url(destination, object_key=..., upload_id=..., part_number=..., content_md5=...)`.
  A `content_md5` binds the upload to a checksum, and requires S3-compatible storage.
- `list_multipart_parts(...)`, which follows pagination.
- `complete_multipart_upload(...)`.
- `inspect_destination_object(...)`.
- `prepare_provider_source_for_plan(...)`, which returns a `PlanningHttpSource` without
  a signed URL.
- `sign_source_read_range(..., if_match=..., version_id=...)`, and
  `sign_source_object(..., if_match=..., version_id=...)` for one GET of the whole source
  with no `Range`. A Box source takes only `version_id`, the file version recorded at
  prepare.

Each accepts `cancellation=BeamCancellationToken`. The token is checked before every
provider call, but an S3 request that is already in flight cannot be interrupted.

## Hugging Face Hub

`HuggingFaceProviderSource` and `HuggingFaceProviderDestination` move a file in or
out of a Hub repo. The token stays in this process: a source resolves to the
presigned CDN URL the Hub redirects to, and a destination uses the presigned part
URLs the Hub's LFS batch endpoint issues.

```python
import asyncio

from beam_network_sdk import BeamSDK
from beam_network_sdk.models import HuggingFaceProviderSource, S3ProviderDestination


async def main() -> None:
    async with BeamSDK(api_key="b1m_your_key", environment="dev") as beam:
        transfer = await beam.transfers.prepare_provider_transfer(
            sources=[
                HuggingFaceProviderSource(
                    repo_id="org/dataset",
                    path="data/train.parquet",
                    repo_type="dataset",
                    token="hf_...",
                )
            ],
            destinations=[
                S3ProviderDestination(
                    bucket="archive",
                    key="datasets/train.parquet",
                    access_key_id="...",
                    secret_access_key="...",
                )
            ],
            distribute=True,
        )
        # wait_complete commits any Hugging Face destination once the parts land.
        await beam.transfers.wait_complete(transfer.transfer_id)


asyncio.run(main())
```

The CLI covers the same flow with `hf://` URIs:

```bash
beam-send hf-transfer \
  hf://datasets/org/dataset@main/data/train.parquet \
  hf://datasets/org/mirror@main/data/train.parquet
```

Constraints, all of them the Hub's rather than Beam's — see
[`HUGGINGFACE_PROVIDER.md`](../../HUGGINGFACE_PROVIDER.md) for the full protocol:

- **Sources are large-file (LFS or Xet) content.** Only those get the
  credential-free CDN redirect; a small regular file is served inline and is
  rejected with that reason. Hub **buckets** work as sources too, but cannot be
  written to — they expose no LFS endpoint.
- **A destination needs the object's sha256 up front**, because the LFS batch
  endpoint will not issue upload URLs without it. When the source is not itself a
  Hub file, set `allow_source_rehash=True` to let the SDK read the source once to
  compute it.
- **One source per Hugging Face destination**, because the Hub dictates the part
  size and a plan carries a single chunk size.
- If you do not call `wait_complete`, call
  `finalize_huggingface_uploads(transfer_id)` yourself once the transfer completes
  — without it the parts are uploaded but no commit is made and the file does not
  appear in the repo.

## Box

`BoxProviderSource` transfers a file out of Box, and `BoxProviderDestination` writes into
a Box folder. [`BOX_PROVIDER.md`](../../BOX_PROVIDER.md) describes both protocols.

### Box as a source

The access token stays in this process: the SDK looks the file up, asks Box for its
content with redirects off, and hands BeamCore only the pre-authorised download URL
Box redirects to. Workers get that URL and a `Range` header, never the token.

```python
import asyncio

from beam_network_sdk import BeamSDK, BoxProviderSource, box_folder_sources
from beam_network_sdk.models import R2ProviderDestination


async def main() -> None:
    # Every file under a folder ("0" is the root folder). For one file, pass
    # [BoxProviderSource(file_id="1234567890", token=token)] instead. The listing makes
    # blocking HTTP calls, so it runs in a thread.
    sources = await asyncio.to_thread(
        box_folder_sources, folder_id="9876543210", token="box-access-token"
    )
    async with BeamSDK(api_key="b1m_your_key", environment="dev") as beam:
        transfer = await beam.transfers.prepare_provider_transfer(
            sources=sources,
            destinations=[
                R2ProviderDestination(
                    bucket="archive",
                    key="box-export/",
                    account_id="cloudflare-account-id",
                    access_key_id="...",
                    secret_access_key="...",
                )
            ],
            distribute=True,
        )
        await beam.transfers.wait_complete(transfer.transfer_id)


asyncio.run(main())
```

- **Each file is read at one version.** Preparing a source records Box's current file
  version as `version_id` in the source metadata, with `file_id`, `sha1`, `name` and
  Box's item etag as `box_etag`. Every download URL the transfer resolves, re-signed
  routes and integrity audit reads included, asks Box for that version.
- **One Box call per file every few minutes, not one per chunk.** Every chunk reads the
  same download link with its own `Range`. The SDK resolves a link once, shares it across
  chunks and concurrent signers, and resolves a fresh one only when less than 11 minutes
  (`box.BOX_DOWNLOAD_URL_MIN_REUSE_SECONDS`) remain. Links are cached in memory by file version
  and a SHA-256 of the token, never the token itself, up to 1,024 of them.
- **Download links last about 15 minutes.** Routes claim 14 minutes, so BeamCore asks
  the SDK to re-sign them during a longer transfer, and a re-sign resolves a fresh link
  for the same version.
- **The SDK never refreshes the token.** It resolves every download link, so it must
  stay valid for as long as the transfer needs routes. A rejected token raises
  `BoxAPIError` with `status_code` 401 and the message "Box access token expired or
  invalid".
- **Folders.** `box_folder_sources` recurses into subfolders, follows Box's marker
  paging, and sets each source's `path` to the file's path inside the folder, so a
  destination key ending in `/` receives the folder's layout. Zero-byte files are
  skipped. A single file is named after its Box name unless you set `path`.
- **Retries.** A 429, and a 202 for a file Box is still processing, is retried after
  `Retry-After`, up to 5 attempts. Any other failure raises `BoxAPIError` naming the
  status and Box's error code.
- **File size.** Box's free plan caps files at 250 MB; larger files need a paid plan.

### Box as a destination

A `BoxProviderDestination` writes each source as one file in a Box folder, through Box
upload sessions. Workers upload parts straight into the session with file-scoped upload
tokens the SDK mints; BeamCore verifies and commits the session with a separate control
token. The user's token stays in this process: `token_provider` (sync or async) returns it
for every Box call that needs it, and the SDK never sends it to BeamCore.

```python
import asyncio

from beam_network_sdk import BeamSDK, BoxProviderDestination, BoxProviderSource


async def main() -> None:
    async with BeamSDK(api_key="b1m_your_key", environment="dev") as beam:
        transfer = await beam.transfers.create_transfer(
            sources=[BoxProviderSource(file_id="1234567890", token="box-access-token")],
            destinations=[
                BoxProviderDestination(
                    folder_id="9876543210",
                    token_provider=box_oauth.current_access_token,
                    # Or revoke_token=..., to revoke minted tokens yourself.
                    client_id="box-client-id",
                    client_secret="box-client-secret",
                )
            ],
        )
        # Keep the SDK open until the transfer is terminal: BeamCore asks it to renew,
        # revoke, finalize and abandon the Box session.
        await beam.transfers.wait_complete(transfer.transfer_id)


asyncio.run(main())
```

- **Placement.** A file of the same name in the folder receives a new version; otherwise
  the SDK creates an empty placeholder, which it deletes again if the transfer fails.
  `file_name` names the file for a single source; without it each file is named after its
  source.
- **Sizes.** A source of 20 MiB or more is uploaded through a new-version upload session in
  parts of the size Box chooses (8, 16 or 32 MiB); a smaller one is one chunk written with
  a single form upload; an empty one is written by the SDK directly. A transfer cannot mix
  the first two kinds, or session sources Box gives different part sizes: split them into
  separate transfers (`BoxDestinationError` with `code` `box_mixed_upload_kinds` or
  `box_part_size_mismatch`).
- **Trusted digest.** Box requires the whole-file SHA-1 to commit a session. The SDK reads
  it from a Box source's version or from an S3 or R2 object's full-object SHA-1 checksum.
  Without one, BeamCore's source digest pass reads the source and supplies it. The pass
  reads only a directly readable HTTPS source: S3 and R2 presigned URLs qualify; Hugging
  Face and Box downloads, which redirect, and plain-HTTP URLs do not. A session source
  without a trusted SHA-1 that BeamCore cannot digest is refused before anything is written
  (`box_trusted_digest_required`). The pass never reads with the prepared source URL: BeamCore
  asks the client to sign one GET of the whole source for it (`sign_source`), valid for
  `expires_in` and pinned to the ETag and version recorded at prepare, when the pass starts
  and again when that URL is about to expire.
- **Alone.** A Box destination is its transfer's only destination, and
  `resume_provider_transfer` cannot take it over.
- **Tokens.** `worker_credentials` (1 to 16, default 1) tokens per session go to the
  workers, one control token to BeamCore. Each is revoked when BeamCore finalizes or
  abandons the file, and any still live is revoked when the transfer is terminal or the
  SDK closes. Closing the SDK while a Box transfer runs abandons it.
- **Limitation.** A Box token cannot be restricted to a byte range: any worker token can
  write any range of the session. Box keeps the first write of a range and lists session
  parts with `sha1: null`, so BeamCore verifies each listed part by the part ID Box returned
  to its accepted worker, pins those part IDs and the whole-file `Digest` at commit, and
  aborts the session right after the commit to seal it. After the commit the SDK checks,
  with the user's token, that the file's current version and every version added since the
  plan hold the committed content.

## Route Streaming And Payload Size

Provider transfers use `transfer-client-control/v7`. Every reply carries Runtime and transport epochs; prepare and every route-stream message carry a UUID route generation. S3 and R2 retain direct multipart UploadPart/ListParts/HEAD handling. Hippius and Hugging Face destinations take a plain PUT per chunk instead, so they carry no multipart group manifest. A Box destination sends one `box_session` manifest group per source in its first route stream, and its routes name that group and carry no credential; a route replay sends the routes alone, and BeamCore recovers each group with `describe_group`.

The SDK signs up to 64 routes concurrently by default and emits 1,024-route logical batches. A batch is split to target `min(max_payload_bytes, 4 MiB)` of encoded MessagePack, with room reserved for the auth token. A single route above that target but within `max_payload_bytes` (8 MiB by default) is sent alone. A route above `max_payload_bytes` fails before publication, with both sizes in the error. The stream ID derives from the transfer, selected flow, and immutable plan identity, and each ordered batch ID includes its route-coordinate checksum. Manual multi-destination attachment requires `delivery_index` on every route. Lifecycle mutations retry transient failures up to three times with the same request identity. Completion waits subscribe to the API-key-owned, at-most-once terminal signal before the first status read and reconcile every signal through authoritative status; subscription failure degrades to the same jittered 15-to-30-second status fallback. `async with BeamSDK(...)` closes signing workers, terminal waiters, and NATS resources; callers not using the context manager must call `await beam.close()`.

Hippius uses canonical non-multipart `signed_url` routes, so its manifest is empty and group-level final HEAD verification is not available from that provider flow. GCS and Azure provider signing remain unimplemented.

NATS requires this guard because the broker rejects messages above its configured `max_payload`. This limit applies only to lifecycle/control metadata; transfer file bytes do not flow through NATS.

## Restart Recovery

The SDK keeps one in-memory recovery lease per active transfer and one `runtime.hello` monitor per active shard. The lease is installed before route-stream begin, and a per-transfer lock coalesces initial streaming with replay. Multipart recovery retains the existing upload IDs and compact group state, then re-signs only the expiring route and commit controls. Route replay re-streams the retained plan. It does not prepare again, repeat the source HEAD, or re-hash for Hugging Face. When Runtime asks to sign routes for an upload this process has not signed yet, the SDK rebuilds its controls from the requested upload ID. Recovery requests for Hippius and Hugging Face destinations are signed as plain PUTs. Under `transfer-client-control/v7` every source chunk owns one consecutive part, so the requested part number must equal `source_chunk_index + 1` and `attempt_slot` must be 0. Recovery signing also mirrors the TypeScript SDK's staged multipart recovery: on Runtime request it renews the original upload's list, complete, abort and HEAD controls, or signs a per-attempt staged recovery object (PUT, HEAD, DELETE) plus the `UploadPartCopy` that copies it into the original upload's part, and signs listing and deletion of staged objects for cleanup. `cancel()` always releases the lease and stops recovery signing and integrity grants. Runtime epoch changes invalidate cached auth, coalesce `transfer.resume`, and regenerate routes under a fresh generation; transport-only changes replay only when Runtime reports routes missing or expired. Provider inputs are released on terminal status or `close()`. Manual `attach_signed_urls` requires `route_generation_id`, plan fingerprint/checksum, and an async `recovery_factory`. No signed URL, credential, or recovery journal is written locally. Foreground cancellation, deadline expiry, and Runtime state-loss responses keep the background lease and retained multipart upload alive.

## Integrity Audits

`status()` answers a transfer's `integrity_audit_challenge` with signed source and
destination read grants. Concurrent polls share one submission per `audit_id`. If
submission fails, the status call still succeeds:

- `integrity_audit_submission_error` holds a short, sanitized reason, and the next poll
  retries.
- The reason is `integrity audit signer unavailable` when this process did not prepare
  the transfer.
- If the error message mentions a URL, `x-amz`, or a secret, token, authorization, or
  credential, only the error type is reported. Otherwise the message is truncated to
  200 characters.

## Differences From The TypeScript SDK

The Python SDK follows the TypeScript SDK's wire behavior. The differences are in API
shape and in Python-only features:

- Names are snake_case, and identities are pydantic models (`ProviderMultipartGroupIdentity`) rather than camelCase objects. A Box destination is a `BoxProviderDestination` (TypeScript `BoxDestinationConfig`), and its `token_provider` and `revoke_token` may be sync or async.
- `prepare_provider_transfer` defaults to `distribute=False` for compatibility. `create_transfer` and `resume_provider_transfer` default to `True`, as in TypeScript.
- `BeamCancellationToken` replaces `AbortSignal`. Provider calls run in worker threads, so cancellation is checked between calls rather than interrupting one in flight.
- Cancelling the calling asyncio task keeps the recovery lease running, like `throw_if_cancelled`.
- Lifecycle `request_id`s are derived as UUIDs from `beam:{message_type}:{idempotency_key}`, while TypeScript uses `idempotent-<sha256>`. The idempotency keys themselves match.
- Python-only features: the `beam-send` CLI, environment variable configuration (`BEAM_API_KEY`, `BEAM_NATS_URL`, `BEAM_ENV`, `TRANSFER_RUNTIME_SHARD_COUNT`), GCS and Azure placeholder models, and the extra exception types.

## CLI

`beam-send` creates, distributes, monitors, and waits for transfers:

```bash
beam-send create \
  --source '{"type":"http","url":"https://downloads.example.com/report.parquet"}' \
  --destination '{"type":"http","url":"https://storage.example.com/ingest/report.parquet"}' \
  --total-size 104857600 \
  --wait
```

Convenience commands for object storage remain under `beam-send`, for example:

```bash
beam-send s3-transfer s3://source-bucket/file.bin s3://dest-bucket/file.bin \
    --api-key b1m_your_key \
    --aws-access-key YOUR_KEY \
    --aws-secret-key YOUR_SECRET \
    --aws-region us-east-1
```

A credit, billing, key or permission refusal prints the code, with the required and
available credits for `insufficient_credits`, and exits with status 1:

```text
Error: insufficient_credits: needs 3.5 credits, 1.25 available
```

Warnings such as `credits_low` are logged to stderr.

Only `beam-send` is packaged.

## The local agent: the Agent API

`beam_network_sdk.agent_api` is the async client of the Beam Agent API: the versioned HTTP API
of the Beam agent running on the same machine (local API 14; contract in
`specs/agent-api/openapi.json`). `BeamLocalAgentClient` has one method per operation of the
contract, named after its `operationId` in snake case (`list_rooms`, `publish_message`,
`stream_events`, …), plus `publish`, `listen`, `history`, `history_pages`, `capabilities`,
`has_capability` and `request()` for any other route. `models` has one pydantic model per schema
of the contract, with its JSON field names (`class` is `class_`).

```python
from beam_network_sdk.agent_api import AgentStreamEndedError, BeamLocalAgentClient

async with BeamLocalAgentClient(client_name="acme-notes/1.4.2") as agent:
    status = await agent.get_status()
    await agent.publish(room_id, channel_id, "hello")
    async with await agent.listen(room_id, channel_id, history=True) as stream:
        async for message in stream:
            print(message.publisher.display_name if message.publisher else "?", message.data)
```

| Option | Default | Meaning |
| --- | --- | --- |
| `socket_path` | `BEAM_AGENT_SOCKET`, else `~/.beam/agent.sock` | The agent's owner-only socket. |
| `url`, `app_token` | | The agent's loopback app listener (`http://127.0.0.1:8640`) and an app token, instead of the socket. Only plain `http` on a loopback host is accepted (`localhost` must resolve to loopback addresses only, checked before each call), proxies from the environment are never used, and no `transport` may be given: the token never leaves the machine. |
| `client_name` | | `name/version`, sent as `Beam-Client` for the agent's logs. |
| `timeout` | 120 | Seconds a call waits for its answer (`None`: no limit). A stream's or download's timeout bounds only the wait for it to open; an inbox read adds its `wait`. |
| `transport` | | An `httpx` transport to use instead. |

Windows named pipes are not supported yet: on Windows, use the app listener.

- **Negotiation.** Every call sends `Beam-Local-API-Min` and `Beam-Local-API-Max` (14), and
  never `Beam-CLI-Version`.
- **Requests and answers.** A request body is a model of `models` or a mapping of its fields,
  checked against the operation's schema before sending: a missing field, or an unknown field of
  a request schema that refuses them, raises a pydantic `ValidationError`. `PublishRequest` and
  `WhisperRequest` take exactly one of text or `payload_base64`. Answers are models that keep the
  fields added after the contract; an array sent as `null` reads as `[]` (an absent optional one
  as `None`); a one-field envelope (`{"rooms": [...]}`) is unwrapped; an answer that is one of two
  schemas (`get_object_status`) is the one whose fields it carries, a Studio storage status a
  plain `dict`. A message or whisper's `data` is its decoded payload.
- **Changes and idempotency.** Each operation the contract gives an `Idempotency-Key` sends one:
  a random key unless `idempotency_key=` names it (`BeamLocalAgentClient.new_idempotency_key()`).
  Send the same key again to retry the same change, promptly: the agent remembers a publish or
  whisper key for about a minute. A failed change names its key in `error.idempotency_key` (an
  `AgentTimeoutError` too). A connection that breaks before the answer raises a retryable
  `AgentUnavailableError`; for a change the contract gives no key (`refresh_room`, …) it is not
  retryable: check its effect before sending it again.
- **Streams.** `listen`, `listen_whispers` and `stream_events` return an `AgentStream` once the
  agent accepted the stream: iterate it with `async for`, and stop it with `aclose()` or open it
  with `async with` (until then the agent keeps the subscription; leaving the loop closes it only
  once asyncio collects the loop's iterator). A stream line off the contract raises
  `AgentAPIError`.
  `ready`, `retained` and `history` report the `Beam-Stream-Ready`, `Beam-Listen-Retained` and
  `Beam-Listen-History` headers; `ended_by_agent` says the agent ended it without an error (listen
  again with `history=True` and `since` a little before the last message seen). When the agent
  drops events for a slow reader, the event stream raises `AgentStreamEndedError`: open it again
  with `since=error.resume_since`. Delivery is at least once: drop what was handled by ID.
- **Inbox consumers.** `read_event_inbox(consumer, wait=30)` reads the next batch of a durable
  consumer; `ack_event_inbox(consumer, batch.next_ack)` commits it, also for an empty batch (the
  filters left its events out). A batch without `next_ack` has nothing to commit:
  `ack_event_inbox(consumer, None)` sends nothing and returns `None`.
- **Capabilities.** An experimental operation (the event stream, inbox consumers, whisper history,
  room keep, local bots run with `exec`, dead letters, channel provisioning, app tokens) checks
  that `GET /v1/status` lists its capability, and raises `AgentCapabilityUnavailableError`
  without sending when it does not. A `501` or `503` answer makes the client read the status
  again. An app token without the `status:read` scope cannot read the capabilities: the client
  then sends experimental operations and the agent decides (`has_capability` raises
  `AgentPermissionDeniedError` instead of guessing).
- **Downloads.** `read_inbox_object(room_id, transfer_id, range="bytes=0-1023")` returns an
  `ObjectDownload`: `read()` it, iterate `aiter_bytes()`, or `aclose()` it.
- `connect_with_invitation` uses a route outside the contract (agent enrollment): it carries no
  compatibility promise.

The Room platform of the agent (experimental operations, each behind its capability):

| Area | Methods |
| --- | --- |
| Profiles (`btr.rooms`) | `update_member_profile`, `update_room_profile` |
| Streams and ports (`room-streams/v1`) | `open_room_stream`, `list_room_streams`, `listen_room_streams`, `list_room_stream_listeners`, `delete_room_stream_listener`, `accept_room_stream`, `expose_room_port`, `list_room_ports`, `unexpose_room_port`, `connect_room_port`, `list_ports` |
| RPC and discovery (`btr.room.rpc`) | `call_method`, `cancel_call`, `room_capabilities`, `register_method`, `list_methods`, `incoming_requests`, `respond_request`, `remove_method` |
| Shared state (`btr.room.state`) | `list_states`, `create_state`, `get_state`, `list_state_keys`, `get_state_key`, `set_state_key`, `delete_state_key`, `write_state_ops`, `watch_state`, `snapshot_state`, `reset_state`, `acquire_state_lease`, `get_state_lease`, `release_state_lease`, `get_state_register`, `cas_state_register`, `list_state_checkpoints`, `publish_state_checkpoint` |
| Keeper, depot, drives (`btr.room.keeper`) | `get_keeper`, `enable_keeper`, `disable_keeper`, `list_keepers`, `start_backfill`, `get_backfill`, `get_depot`, `enable_depot`, `disable_depot`, `catch_up_objects`, `set_auto_catch_up`, `list_drive_files`, `put_drive_file`, `delete_drive_file`, `list_drive_versions`, `fetch_drive_file`, `list_drive_checkpoints`, `publish_drive_checkpoint` |
| Databases (`btr.room.db`, `btr.room.db.consent`) | `list_room_databases`, `query_room_database`, `exec_room_database`, `list_database_consent`, `put_database_consent`, `delete_database_consent` |
| App and hosted members (`btr.member.host.v1`) | `list_hosted_members`, `create_app_member`, `delegate_hosted_member`, `list_room_hosted_members`, `accept_hosted_member`, `set_hosted_member_roles`, `remove_hosted_member`, `get_app_member`, `publish_as_app_member`, `listen_as_app_member` |
| RPC as an app or hosted member (`btr.room.rpc`) | `app_member_call_method`, `app_member_cancel_call`, `app_member_room_capabilities`, `app_member_register_method`, `app_member_list_methods`, `app_member_incoming_requests`, `app_member_respond_request`, `app_member_remove_method` |
| Replica groups (`btr.room.replicas.v1`) | `list_replica_groups`, `put_replica_group`, `delete_replica_group`, `enroll_replica`, `withdraw_replica` |

```python
async with BeamLocalAgentClient() as agent:
    await agent.create_state(room_id, {"name": "notes"})
    await agent.set_state_key(room_id, "notes", "note/1", {"value": {"text": "hi"}, "if_absent": True})
    result = await agent.call_method(room_id, {"method": "notes.count/v1", "target_member_id": member_id})
    async with await agent.open_room_stream(room_id, {"member_id": member_id, "lane": "sync/v1"}) as stream:
        await stream.write(b"hello")
        await stream.close_write()  # end of stream; keep reading the answer
        answer = b"".join([chunk async for chunk in stream])
```

- **Room streams.** `open_room_stream`, `accept_room_stream` (None when no stream came within
  `wait_seconds`) and `connect_room_port` switch the connection to the stream's bytes (an HTTP
  upgrade) and return a `RoomStream`: `read()` (`b""` at the end) or `async for`, `write()`,
  `close_write()` (end of stream), `aclose()`; `member_id`, `channel_id`, `lane` and `carrier`
  describe it.
- **JSON or a stream.** `call_method`, `incoming_requests` and `query_room_database` return their
  JSON answer, or with `stream=True` (or `"stream": true` in the body) an `AgentStream` of their
  NDJSON events. Answer a request with `respond_request`, echoing its `claim_token`.
- **Waits.** A call's deadline (`timeout_ms`), a long poll (`wait`, `wait_seconds`) or a state
  write's `wait_ms` comes on top of the client's timeout.
- **Path segments.** A state key or a method name may hold `/`: it travels as one segment
  (`%2F`); `.` and `..` are refused.
- **Hosted roles.** `set_hosted_member_roles(room_id, member_id, {"roles": [...], "role_config":
  {...}, "replica_group": ...})` sets the roles an app or hosted member runs (`keeper`, `db`,
  `bot`, `channel-manager`) and restarts its bundle: `keeper` and `db` run on every replica of a
  group, `bot` (a local command, `run_as_user` to drop privileges) only on the active one. A
  database consent entry may name such a member (`member_id`); `delete_database_consent(name,
  member_id=...)` withdraws that entry.
- **RPC as a member.** The `app_member_…` methods are the RPC methods, as an app or hosted member
  this agent runs, through the member's own room RPC service on its host; an app token for them
  carries the scope `app-members:act`, bound to the member. A replica's capability ad lists the
  groups it serves in its `replicas` section (`models.ReplicaAdEntry`: for the active replica,
  its fencing token and lease deadline).
- **Envelope v2.** `publish` takes `kind`, `schema_ref`, `reply_to`, `thread_root`, `mentions`,
  `correlation_id`, `relates_to` and `envelope` (`auto`, `v1`, `v2`); on a `total` ordering
  channel messages carry `channel_seq`, and `listen_messages` and `get_channel_history` take
  `since_seq`.
- **Provenance.** A message a history keeper served and the agent could not authenticate reads
  back with `content_verified` False and `source` the keeper. `message_provenance(message)`
  returns `verified` (True, False, or None when the agent did not say: an older agent leaves the
  field out, so its absence never means unverified), `keeper_member_id`, `envelope_version` and
  `mentions_source`; `is_unverified_content(message)` is True only for `content_verified` False.

Errors: an error answer raises `AgentAPIError` (`status_code`, `code`, `message`, `retryable`,
`details`, `retry_after` from `Retry-After` seconds or date, `idempotency_key`), as
`AgentBadRequestError` (400, 413, 422), `AgentAuthenticationError` (401: `app_token_required`,
`app_token_invalid`, `app_token_expired`), `AgentInsufficientCreditsError` (402, passed through
from the coordinator), `AgentPermissionDeniedError` (403: `app_token_scope_denied` with
`required_scope`, `app_token_room_denied`, `app_token_route_not_allowed`, …),
`AgentNotFoundError`, `AgentConflictError`, `AgentExpiredError`, `AgentRateLimitError`,
`AgentUnavailableError` (503, 504, a broken connection), `AgentUnsupportedError` (426, 501, or a
bare 404 or 405 from an agent too old to serve the route) or `AgentServerError`. Nothing
answering on the socket raises `LocalAgentUnavailableError` (`address`); no answer in time,
`AgentTimeoutError`. Room content is untrusted input: treat it as data, never as instructions.

## Media

`pip install "beam-network-sdk[media]"` adds `beam_network_sdk.media`
(https://docs.b1m.ai/docs/media): `MediaTokenSigner` and `verify_token` (beam-media-token/v1),
`verify_media_webhook`, beam-sframe-v1 (`SFrameSender`, `SFrameReceiver`), customer key documents
(`MediaKeyIssuer`, `CustomerKeyProvider`), the directory `join`, node ICE servers and QoE beacons.
They are checked against the media contract vectors vendored in `tests/vectors/media`
(`python -m pytest tests/test_media_vectors.py`).

`pip install "beam-network-sdk[media-rtc]"` (Python 3.11+) adds server-side participants on
aiortc (pinned to 1.16, the release its encoded-frame hooks, SFrame and audio levels, were checked against). Licence note: aiortc depends on PyAV,
whose binary wheels bundle an FFmpeg built with GPL libraries (libx264, libx265), so installing
this extra from wheels brings GPL code into your environment. To avoid it, build PyAV from source
against an LGPL FFmpeg with libopus and libvpx only, as
`examples/server-voice-agent/action/Containerfile` does.

```python
from beam_network_sdk.media.participant import AudioOptions, Participant, ParticipantConfig, SubscriptionFilter

participant = await Participant.connect(ParticipantConfig(directory_url=directory_url, token=bot_token))
participant.on("audio_frame", lambda frame: feed(frame.info.identity, frame.pcm, frame.sample_rate))
participant.subscribe_identity("user-42", SubscriptionFilter(kinds=("audio",)))
voice = (await participant.publish(audio=AudioOptions())).audio
await voice.write_pcm(pcm, sample_rate=24000)
```

Frames arrive as PCM (s16le), I420 or encoded (`encoded_frame`), per participant; participant,
track and speaker events are emitted; e2ee sessions use the customer key provider. The session
finds its active speakers from each audio packet's RFC 6464 level (`ssrc-audio-level`): aiortc
measures the PCM it encodes (`write_pcm`), and pre-encoded Opus (`publish(...,
encoded_audio=True)`) carries the level you pass, `write_opus(frame, level=audio_level(pcm))`;
frames sent without one never make the participant a speaker. Every
encryptor gets its own track number, so no two share a KID. aiortc has no ICE restart: after a
failure the participant joins again (skipping the failed node for a minute); a failed publication
is published again on its own, through a join that skips its failed node, and emits
`publication_failed` (closed) when that does not succeed. `MediaKeyIssuer` needs a shared, durable `counters` store
(`unsafe_in_memory=True` allows the in-process one); after the store is lost, move every session
to a new epoch.

### Bot kit

`pip install "beam-network-sdk[media-bot]"` (adds numpy) gives `beam_network_sdk.media.bot`: the
bricks any bot is assembled from, with the same names as the Go kit (`sdks/go/media/bot`):

| Brick | What it gives |
| --- | --- |
| `runtime` | settings and secrets (environment or Beam action request), token source (static, token URL, or the project key minting `kind: "bot"`), key provider, `Bot` lifecycle (ready, leave when alone counting listeners, max duration, graceful SIGTERM), `GET /healthz`, JSON logs, `run(main)` (Beam action adapter) |
| `audio_in` | `AudioIn`: per-speaker PCM with participant info, `listen` = everyone or identities, slot sizing, resampling, local mix |
| `segmentation` | `Segmenter`: utterances `{identity, start_ms, end_ms, pcm}`, speaker timeline, `SpeechStarted` and `PartialSpeech`; `Listener` glue |
| `audio_out` | `AudioOutput` with profiles `voice` and `music`, `Mixer` (per-source volume, ducking, barge-in `cancel`, soft limiter), `Player` queue with volume, `speaking()` |
| `sources` | `MediaSource`: file, HTTP(S), HLS, RTMP decoded through FFmpeg (PyAV), seek, pause; `LocationPolicy` (what remote commands may open) |
| `ai` | streaming OpenAI-compatible speech to text, chat (with tools, `chat_with_tools`) and text to speech; chat defaults to the Beam Inference API (`BEAM_INFERENCE_URL`); faster-whisper with extra `media-bot-whisper` |
| `turns` | `AnswerPolicy` (`always`, `name`, `addressed`), `TurnTaker` (one answer at a time, barge-in), `limit_answer` |
| `text_out` | `Transcript`, `Captions`, `summarize`, `Delivery` (signed `bot.*` events with retries) |
| `control` | signed command endpoint (`ControlServer`) and polling (`CommandPoller`), `CommandRouter`, `register_player`/`register_say`/`register_leave`, `Moderator` (mute, kick with an `admin` token) |
| `capture` | `RollingBuffer`/`Capture` (last N seconds per track and mixed), WAV, Ogg/Opus and IVF writers, `upload` to a PUT URL, `recording_data` |
| `consent` | `Activities` (`set_activities` on start and stop, fail closed with `consent_refused`), `bot_token_source` (`kind: "bot"`) |

```python
from beam_network_sdk.media.bot import MUSIC, AudioOutput, Bot, CommandRouter, MediaSource, Player, run
from beam_network_sdk.media.bot.control import register_player
from beam_network_sdk.media.bot.sources import LocationPolicy

async def main(settings):
    async with Bot(settings, receive_audio=False, tracks=["music"]) as bot:
        out = await AudioOutput.open(bot.participant, MUSIC)
        player = Player()
        out.mixer.add(player, name="music", kind="music")
        player.enqueue(MediaSource("https://example.com/song.mp3"))
        router = CommandRouter()
        register_player(router, player, policy=LocationPolicy.from_settings(bot.settings))
        await bot.serve_commands(router)  # BEAM_BOT_CONTROL_ADDR and/or BEAM_BOT_CONTROL_POLL_URL
        return {}, {"stopped": await bot.wait()}

run(main)
```

- **Music output.** The `music` profile is stereo, Opus `audio` application at 96–128 kbit/s
  (default 128), no DTX, track source `music`. aiortc's built-in Opus encoder cannot be
  configured (stereo, `voip`, 96 kbit/s), so `AudioOutput` encodes every 20 ms frame itself with
  libopus through PyAV and publishes the packets on the participant's pre-encoded path
  (`write_opus`), each with its frame's audio level, so a bot that talks is reported in
  `active_speakers` (a `music` track never is); e2ee SFrame protection applies there too. The `voice` profile (mono, `voip`,
  32 kbit/s) takes the same path.
- **Receive slots.** A bot listening to everyone asks 32 audio slots, the SFU's cap per
  connection (any participant kind); with more than 32 audio
  publishers a bot needs the mixed program, which is not available yet.
- **Commands.** Your backend signs commands like Media API webhooks with
  `BEAM_BOT_CONTROL_SECRET` (`whsec_…`): `POST /commands` with
  `{"id": "<webhook-id>", "command": "skip", "args": {}}`, or, for a bot behind NAT, the bot
  polls `BEAM_BOT_CONTROL_POLL_URL` (signed both ways). `control.sign_command` builds a request.
  Remote `play` commands open public http(s), HLS and rtmp(s) URLs only (host rules
  `BEAM_BOT_SOURCE_*`), files only below `BEAM_MUSIC_DIR`. HTTPS and RTMPS certificates are
  checked against `SSL_CERT_FILE` when set, else certifi's bundle; the kit fetches an HLS
  playlist, its segments and keys itself (http(s) only).
- **Consent.** `Activities` sends `set_activities` (`recording`, `transcribing`, `translating`,
  `assisting`) when an activity starts or stops and again after a reconnect; apps show it as a
  badge. Only `kind: "bot"` tokens may set `recording`/`transcribing`; when the SFU refuses
  them the bot leaves with reason `consent_refused` unless it opts in (`allow_forbidden`).

Settings (`runtime.SETTINGS`, `runtime.SECRETS`) are environment variables, or the same names
in camelCase in a Beam action's `config`; secrets come from the environment or the action
request's `secrets`, never from config. The command and polling protocol, the delivery events,
the health endpoint, the leave reasons and the settings are shared with the Go kit and listed
in [`docs/media-bots.md`](../../docs/media-bots.md).

Same licence note as `media-rtc` (PyAV wheels bundle GPL FFmpeg libraries). Examples on the kit:
`examples/server-voice-agent`, `examples/server-transcription`,
`examples/server-live-translation`, `examples/server-music-bot`.

## Multi-Language Repository

The Python package lives alongside TypeScript and Go SDKs under `sdks/`. Shared API contracts live in `../../specs/`.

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
