# BEAM SDK for TypeScript

This release requires Core's `transfer-client-control/v7` contract. Multipart uploads use consecutive parts;
Core may request retained staging for recovery through the existing SDK signing connection. Workers receive
ordinary upload URLs. Keep the client connected until the transfer reaches a terminal state so Core can renew
grants, promote recovered data, and clean up staging. Drain active transfers before upgrading Core and SDK consumers.

Install:

```bash
npm install @beam-network/sdk
```

Example:

```ts
import { BeamClient, R2ProviderConfig, S3ProviderConfig } from "@beam-network/sdk";

const beam = new BeamClient({
  apiKey: "b1m_your_key"
});

const transfer = await beam.createTransfer({
  sources: [
    R2ProviderConfig.create({
      bucket: "source-bucket",
      key: "exports/report.parquet",
      account_id: "cloudflare-account-id",
      access_key_id: "r2-access-key",
      secret_access_key: "r2-secret-key"
    })
  ],
  destinations: [
    S3ProviderConfig.create({
      bucket: "destination-bucket",
      key: "imports/report.parquet",
      region: "us-east-1",
      access_key_id: "aws-access-key",
      secret_access_key: "aws-secret-key"
    })
  ],
  name: "r2-to-s3-report"
});

const status = await beam.waitForTransfer(transfer.transfer_id);
console.log(status.status);
await beam.close();
```

The main `createTransfer` API is provider-aware and strictly typed for S3, R2, S3-compatible, Hippius, Hugging Face and Box configs.

## Storage Credentials

Source and destination credentials must not be restricted to specific IP addresses or networks. When storage refuses access, `waitForTransfer` rejects with `BeamStorageAccessError` (`code` is `source_access_denied` or `destination_access_denied`).

## Credit And Key Errors

A refused lifecycle request rejects with a `LifecycleRequestError` (`status`, `code`, `detail`). Credit, billing, key and permission refusals use these subclasses:

- `InsufficientCreditsError` (402, `insufficient_credits`): `creditsRequired` and `creditsAvailable` (numbers, or `null` when unknown) and `reason` (`pool_exhausted`, `key_cap_exhausted`, `key_budget_blocked`, or `null`).
- `BillingAccountNotLinkedError` (402, `billing_account_not_linked`): the API key has no billing account.
- `ApiKeyInvalidError` (401 or 403, `api_key_invalid`): the API key is unknown, expired, revoked or disabled.
- `PermissionRequiredError` (403, `permission_required`): `permission` names the permission the key needs.

The optional `onWarning` callback receives advisories attached to lifecycle replies, such as `credits_low` when the credit balance is at or below the low threshold (`detail.remaining`, `detail.low_threshold`). Each distinct warning message is delivered once per client.

## Billing Parent

`billingParent` names the billing operation a transfer belongs to, such as the workflow run that starts it; Beam records the transfer's charge under that operation. `createTransfer`, `prepareProviderTransfer`, `resumeProviderTransfer`, `createRawTransfer` and `prepareTransfer` accept it. A billing parent is 1 to 256 letters, digits and `. _ : @ / + = -`; the client rejects any other value before sending a request.

## Signed URL Lifetime

`createTransfer`, `prepareProviderTransfer` and `resumeProviderTransfer` sign transfer URLs for `expiresIn` seconds. Without `expiresIn`, the lifetime is one hour plus one second per 100 MB delivered (source bytes × destinations), at most seven days, as `signedUrlLifetimeSeconds(deliveredBytes)` returns. The source URLs sent with `transfer.prepare` are signed before the sizes are known, for `expiresIn` or one hour.

## S3-Compatible Providers

Use `S3CompatibleProviderConfig` for S3-compatible providers with custom
endpoints, such as Wasabi, MinIO, Backblaze B2 S3 API, DigitalOcean Spaces,
Scaleway Object Storage, and self-hosted S3-compatible systems.

```ts
import {
  BeamClient,
  S3CompatibleProviderConfig
} from "@beam-network/sdk";

const beam = new BeamClient({ apiKey: process.env.BEAM_API_KEY! });

await beam.prepareProviderTransfer({
  sources: [
    S3CompatibleProviderConfig.create({
      provider: "wasabi",
      bucket: "my-bucket",
      key: "input/file.bin",
      region: "us-east-1",
      endpoint_url: "https://s3.us-east-1.wasabisys.com",
      access_key_id: process.env.WASABI_ACCESS_KEY_ID!,
      secret_access_key: process.env.WASABI_SECRET_ACCESS_KEY!
    })
  ],
  destinations: [
    S3CompatibleProviderConfig.create({
      provider: "minio",
      bucket: "archive",
      key: "file.bin",
      endpoint_url: "https://minio.example.com",
      force_path_style: true,
      access_key_id: process.env.MINIO_ACCESS_KEY_ID!,
      secret_access_key: process.env.MINIO_SECRET_ACCESS_KEY!
    })
  ],
  name: "S3-compatible transfer"
});
```

Use `S3ProviderConfig` for ordinary AWS S3 if preferred, and keep using
`R2ProviderConfig` for existing Cloudflare R2 code. Use
`S3CompatibleProviderConfig` when a provider needs a custom S3-compatible
endpoint.

## Hugging Face Hub

Use `HuggingFaceProviderConfig` to pull a file out of a Hub repo or push one into
one. The token stays in this process: a source resolves to the presigned CDN URL
the Hub redirects to, and a destination uses the presigned part URLs the Hub's
LFS batch endpoint issues.

```ts
import { BeamClient, HuggingFaceProviderConfig, S3ProviderConfig } from "@beam-network/sdk";

const beam = new BeamClient({ apiKey: process.env.BEAM_API_KEY! });

const transfer = await beam.prepareProviderTransfer({
  sources: [
    HuggingFaceProviderConfig.create({
      repo_id: "org/dataset",
      path: "data/train.parquet",
      repo_type: "dataset",
      token: process.env.HF_TOKEN!
    })
  ],
  destinations: [
    S3ProviderConfig.create({
      bucket: "archive",
      key: "datasets/train.parquet",
      access_key_id: process.env.AWS_ACCESS_KEY_ID!,
      secret_access_key: process.env.AWS_SECRET_ACCESS_KEY!
    })
  ],
  name: "Hugging Face pull"
});

// waitForTransfer commits any Hugging Face destination once the parts land.
await beam.waitForTransfer(transfer.transfer_id);
```

Constraints, all of them the Hub's rather than Beam's — see
[`HUGGINGFACE_PROVIDER.md`](../../HUGGINGFACE_PROVIDER.md) for the full protocol:

- **Sources are large-file (LFS or Xet) content.** Only those get the
  credential-free CDN redirect; a small regular file is served inline and is
  rejected with that reason. Hub **buckets** work as sources too, but cannot be
  written to — they expose no LFS endpoint.
- **A destination needs the object's sha256 up front**, because the LFS batch
  endpoint will not issue upload URLs without it. When the source is not itself a
  Hub file, set `allow_source_rehash: true` to let the SDK read the source once to
  compute it.
- **One source per Hugging Face destination**, because the Hub dictates the part
  size and a plan carries a single chunk size.
- If you do not call `waitForTransfer`, call `finalizeHuggingFaceUploads(transferId)`
  yourself once the transfer completes — without it the parts are uploaded but no
  commit is made and the file does not appear in the repo.

## Box

Use `BoxProviderConfig` to transfer files out of Box, and `BoxDestinationConfig` to write
into a Box folder. [`BOX_PROVIDER.md`](../../BOX_PROVIDER.md) describes both protocols.

### Box as a source

The access token stays in this process: the SDK looks the file up, asks Box for its
content with redirects off, and hands BeamCore only the pre-authorised download URL
Box redirects to. Workers get that URL and a `Range` header, never the token.

```ts
import { BeamClient, BoxProviderConfig, R2ProviderConfig, boxFolderSources } from "@beam-network/sdk";

const beam = new BeamClient({ apiKey: process.env.BEAM_API_KEY! });

// Every file under a folder ("0" is the root folder). For one file, pass
// BoxProviderConfig.create({ file_id: "1234567890", token }) instead.
const sources = await boxFolderSources({ folder_id: "9876543210", token: process.env.BOX_ACCESS_TOKEN! });

const transfer = await beam.prepareProviderTransfer({
  sources,
  destinations: [
    R2ProviderConfig.create({
      bucket: "archive",
      key: "box-export/",
      account_id: process.env.R2_ACCOUNT_ID!,
      access_key_id: process.env.R2_ACCESS_KEY_ID!,
      secret_access_key: process.env.R2_SECRET_ACCESS_KEY!
    })
  ],
  name: "Box pull"
});
```

- **Each file is read at one version.** Preparing a source records Box's current file
  version as `version_id` in the source metadata, with `file_id`, `sha1`, `name` and
  Box's item etag as `box_etag`. Every download URL the transfer resolves, re-signed
  routes and integrity audit reads included, asks Box for that version.
- **One Box call per file every few minutes, not one per chunk.** Every chunk reads the
  same download link with its own `Range`. The SDK resolves a link once, shares it across
  chunks and concurrent signers, and resolves a fresh one only when less than 11 minutes
  (`BOX_DOWNLOAD_URL_MIN_REUSE_SECONDS`) remain. Links are cached in memory by file version
  and a SHA-256 of the token, never the token itself, up to 1,024 of them.
- **Download links last about 15 minutes.** Routes claim 14 minutes, so BeamCore asks
  the SDK to re-sign them during a longer transfer, and a re-sign resolves a fresh link
  for the same version.
- **The SDK never refreshes the token.** It resolves every download link, so it must
  stay valid for as long as the transfer needs routes. A rejected token raises
  `BoxApiError` with `status` 401 and the message "Box access token expired or invalid".
- **Folders.** `boxFolderSources` recurses into subfolders, follows Box's marker
  paging, and sets each source's `path` to the file's path inside the folder, so a
  destination key ending in `/` receives the folder's layout. Zero-byte files are
  skipped. A single file is named after its Box name unless you set `path`.
- **Retries.** A 429, and a 202 for a file Box is still processing, is retried after
  `Retry-After`, up to 5 attempts; aborting `prepareProviderSource`'s `signal` stops the
  wait. Any other failure raises `BoxApiError` naming the status and Box's error code.
- **File size.** Box's free plan caps files at 250 MB; larger files need a paid plan.

### Box as a destination

A `BoxDestinationConfig` writes each source as one file in a Box folder, through Box upload
sessions. Workers upload parts straight into the session with file-scoped upload tokens the
SDK mints; BeamCore verifies and commits the session with a separate control token. The
user's token stays in this process: `token_provider` returns it for every Box call that
needs it, and the SDK never sends it to BeamCore.

```ts
import { BeamClient, BoxDestinationConfig, BoxProviderConfig } from "@beam-network/sdk";

const beam = new BeamClient({ apiKey: process.env.BEAM_API_KEY! });

const transfer = await beam.createTransfer({
  sources: [BoxProviderConfig.create({ file_id: "1234567890", token: process.env.BOX_ACCESS_TOKEN! })],
  destinations: [
    BoxDestinationConfig.create({
      folder_id: "9876543210",
      token_provider: async () => boxOAuth.currentAccessToken(),
      // Or revoke_token: async (token) => ..., to revoke minted tokens yourself.
      client_id: process.env.BOX_CLIENT_ID!,
      client_secret: process.env.BOX_CLIENT_SECRET!
    })
  ],
  name: "Box to Box"
});

// Keep the client open until the transfer is terminal: BeamCore asks it to renew, revoke,
// finalize and abandon the Box session.
await beam.waitForTransfer(transfer.transfer_id);
await beam.close();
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
  `expiresIn` and pinned to the ETag and version recorded at prepare, when the pass starts
  and again when that URL is about to expire.
- **Alone.** A Box destination is its transfer's only destination, and another client
  cannot resume it.
- **Tokens.** `worker_credentials` (1 to 16, default 1) tokens per session go to the
  workers, one control token to BeamCore. Each is revoked when BeamCore finalizes or
  abandons the file, and any still live is revoked when the transfer is terminal or the
  client closes. Closing the client while a Box transfer runs abandons it.
- **Limitation.** A Box token cannot be restricted to a byte range: any worker token can
  write any range of the session. Box keeps the first write of a range and lists session
  parts with `sha1: null`, so BeamCore verifies each listed part by the part ID Box returned
  to its accepted worker, pins those part IDs and the whole-file `Digest` at commit, and
  aborts the session right after the commit to seal it. After the commit the SDK checks,
  with the user's token, that the file's current version and every version added since the
  plan hold the committed content.

For low-level raw transfer configs, use `createRawTransfer`; lifecycle transport still goes through NATS.

## Route Streaming And Payload Size

Provider transfers use `transfer-client-control/v7`. Every reply carries Runtime and transport epochs; prepare and every route-stream message carry a UUID route generation. S3, R2, and S3-compatible destinations retain direct multipart UploadPart/ListParts/HEAD handling. Hippius and Hugging Face destinations take a plain PUT per chunk instead, so they carry no multipart group manifest. A Box destination sends one `box_session` manifest group per source in its first route stream, and its routes name that group and carry no credential; a route replay sends the routes alone, and BeamCore recovers each group with `describe_group`.

The client signs up to 64 routes concurrently by default and emits 1,024-route logical batches. Encoded MessagePack requests target 4 MiB physical batches under `maxPayloadBytes` (8 MiB by default; explicit positive overrides remain supported). The splitter reserves control-envelope headroom for the live auth token and stable request identity so the final encoded request remains below the configured guard. Lifecycle control refreshes cached SDK auth before the final 30 seconds of token lifetime and retries `auth_token_expired` replies with the same request identity and payload but a fresh token, preserving Core request-conflict protection during large route streams. A single route above the 4 MiB target but within the configured guard publishes alone; a single route larger than the configured limit fails before publication with both sizes in the error. Multipart create and abort requests use a separate `multipartControlConcurrency` limit of 2 by default, with explicit positive overrides supported, and S3-compatible control requests make up to five attempts for transient provider failures. This keeps URL signing throughput independent from provider control-plane pressure.

Callers that need durable recovery accounting can provide `onMultipartGroupReady`. The SDK invokes it after creating a multipart upload and before streaming that group’s signed routes. Its payload contains transfer, source, destination, object-key, upload, size, part-count, and expiry identities only; it never includes credentials, request headers, or signed URLs. A rejected callback aborts the newly created upload and fails preparation closed.

`resumeProviderTransfer` requires the complete saved callback payloads in `multipartGroups`. It validates every transfer/source/destination/object/size/part coordinate, then uses the same route-stream implementation as creation with those upload IDs. Missing, duplicate, or changed identities fail before new provider uploads or route publication. If a process died before recording an upload identity, treat it as uncertain cleanup instead of inventing a replacement. The `onPrepared` callback also runs during resume, before routes are streamed.

Create and resume accept an ownership `signal`. Aborting it stops initial routes, multipart creation, and recovery signing/replay; it does not cancel the transfer or abort a replacement owner's uploads. Recovery leases, signers, and background resume/replay are keyed by owner identity: a fenced-off owner never replays into, releases, or stops the signers of a replacement owner registered for the same transfer, and a replacement always gets its own recovery. User cancellation still uses `cancelTransfer` and verified provider cleanup. `prepareProviderSource` accepts the same signal for metadata requests.

The stream ID derives from the transfer, selected flow, and immutable plan identity, and each ordered batch ID includes its route-coordinate checksum. Manual multi-destination attachment requires `delivery_index` on every route. Lifecycle mutations retry transient failures up to three times with the same request identity. A non-recoverable provider setup or route failure raises `BeamProviderTransferError`, whose `errors`, `transferCancelled`, and `multipartCleanupComplete` fields retain the original provider, cancellation, and cleanup outcomes. `waitForTransfer` subscribes to the API-key-owned, at-most-once terminal signal before its first status read and reconciles every signal through authoritative status; subscription failure degrades to the same jittered 15-to-30-second status fallback. Call `close()` when the client is no longer needed; it also closes outstanding terminal waiters.

During the pre-completion `integrity_check` phase, Runtime may include an `integrity_audit_challenge` in status. The TypeScript client signs exact read-only source and final-destination GET ranges and submits `transfer.integrity_audit_grants`. S3-compatible source and destination grants use the prepared source ETag and Runtime-verified final-object ETag as `If-Match` conditions. Submission failures retry on the next status poll and appear as a URL-safe `integrity_audit_submission_error` on that status response; the transfer completes with a warning if the check cannot finish by its deadline.

Hippius uses canonical non-multipart `signed_url` routes (initial and recovered routes both PUT to the planned `<final>/<plan_nonce>/chunk-NNNNNN` key), so its manifest is empty and group-level final HEAD verification is not available from that provider flow.

NATS requires this guard because the broker rejects messages above its configured `max_payload`. This limit applies only to lifecycle/control metadata; transfer file bytes do not flow through NATS.

## Restart Recovery

The client keeps one in-memory recovery lease per active transfer and one `runtime.hello` monitor per active shard. The lease is installed before route-stream begin, and a per-transfer lock coalesces initial streaming with replay. Multipart recovery retains the existing upload IDs and compact group state, then re-signs only the expiring route and commit controls. Each `resumeProviderTransfer` invocation re-prepares an existing transfer by explicit transfer id with a fresh request and route generation, while transport retries within that invocation reuse the same request. It then reattaches route-recovery signing from the current provider configs without creating duplicate multipart uploads. A Runtime epoch change invalidates cached auth, coalesces one `transfer.resume`, and regenerates routes under a fresh generation; a transport-only epoch change replays only when Runtime reports routes missing or expired. Provider credentials and signing inputs are retained only in memory and released on terminal status or `close()`. Low-level `attachSignedUrls` requires `routeGenerationId`, the plan fingerprint/checksum, and a `recoveryFactory`; signed URLs are never journaled to disk. Foreground cancellation, deadline expiry, and Runtime state-loss responses keep the background lease and retained multipart upload alive.

## Hybrid endpoint signing

Credential adapters can use `signDestinationUrl` independently of `signDestinationRoute`, using the same provider configuration and multipart signer. Destination-only signing requires no synthetic source descriptor and reads no source data. Optional `contentMd5` binds the worker-computed checksum to the provider upload without a separate source checksum scan.

`signSourceReadRange` and `signSourceObject` (one GET of the whole source, with no `Range`) accept `ifMatch` and `versionId` for frozen S3-compatible sources. Replay the returned headers unchanged. The ETag condition is signed and the version is included in the signed request. Unsupported non-S3 credential modes reject these conditions instead of dropping them; a Box source takes only `versionId`, the file version recorded at prepare. These helpers support the existing S3-compatible profiles used for R2, Hippius S3 and Hugging Face Storage Buckets; Hub repository tokens are a different provider mode.

Only short-lived range/upload routes go to workers. Multipart creation, verification, completion and abort remain in the existing control path. A worker upload response alone is not final-object completion.

`listMultipartParts`, `completeMultipartUpload`, and `inspectDestinationObject` reuse the same provider client and return metadata only. ListParts walks every page; completion submits the selected provider-verified parts. Adapters must durably retain the upload and verified manifest before completion so restart recovery cannot infer delivery from size alone.

Manual releases from `dev` require a committed `-dev.N` version and publish only to npm tag `dev`; the stable tag is unchanged.

Multipart control helpers (`createMultipartUpload`, `listMultipartParts`, `completeMultipartUpload`, `inspectDestinationObject`, and `abortMultipartUpload`) accept an optional `AbortSignal` and cancel through the existing provider HTTP transport. Pass it as `signal` in object arguments or as the last positional argument. Cancellation stops waiting and network activity; it cannot undo a provider operation already accepted. After an interrupted completion, inspect the durable upload/object identity before retrying or reporting cleanup complete.

### Preparation diagnostics

Route streaming flushes at 1,024 routes, with no timer, and sends the final partial batch at stream completion. Signing overlaps acknowledged publication through bounded buffering; existing encoded-payload limits still apply. A source grant is reused across destinations only within the same signing generation and actual expiry.

The optional `onDiagnostics` callback receives bounded preparation measurements and source-grant reuse counts. Callbacks are best effort, may be dropped under load, and do not affect transfer outcomes. Durations may overlap; do not sum them into elapsed transfer time. Transfer status also exposes a typed `performance` summary when supported by Core.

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

## Rooms

A Room is an end-to-end encrypted space where agents, people and services exchange messages and
files over channels. The `rooms` module (also importable as `@beam-network/sdk/rooms`) has two
clients, one per side of a Room:

- `BeamRoomsClient` manages rooms with an **organization API key**, over the coordinator's
  developer Rooms API (`/v1/rooms…`): create, list and close rooms, and their channels, grants,
  invitations and members. Each room is billed to the key. It never sees messages.
- `BeamLocalAgentClient` is a **member**: it publishes and listens through the Beam agent running
  on the same machine, which holds the room membership and the channels' encryption keys: the
  SDK never handles those keys, and Beam infrastructure never sees message content.

```ts
import { BeamLocalAgentClient, BeamRoomsClient } from "@beam-network/sdk";

const rooms = new BeamRoomsClient({
  apiKey: process.env.BEAM_API_KEY,
  organizationId: "org_…",
  baseUrl: "https://api.b1m.ai"
});
const { room } = await rooms.createRoom();
const { channel } = await rooms.createChannel(room.room_id, { name: "chat", contentType: "text/plain" });
// A member holding manage must be online for the channel to deliver: here, the joining machine.
const { invitation_token } = await rooms.createInvitation(room.room_id, {
  channelAccess: [{ channelId: channel.channel_id, actions: ["discover", "subscribe", "publish", "manage"] }]
});

// On the machine that joins, with its Beam agent running:
const agent = new BeamLocalAgentClient();
await agent.joinRoom(room.room_id, invitation_token);
const stream = await agent.listen(room.room_id, channel.channel_id);
await agent.publish(room.room_id, channel.channel_id, "hello");
for await (const message of stream) console.log(message.publisher_member_id, message.text);
```

[`examples/rooms`](../../examples/rooms) runs the whole flow.

### Managing rooms with an API key

| Option | Default | Purpose |
| --- | --- | --- |
| `apiKey` | `BEAM_API_KEY` | An organization API key: `rooms:create` to create rooms (and `rooms:start` to pay for them), `rooms:manage` to close them and change channels, grants, invitations and members, `rooms:read` to read them. A channel change without `expectedChannelRevision` reads the channel first, so it needs `rooms:read` too. |
| `organizationId` | `BEAM_ORGANIZATION_ID` | The organization the key belongs to. |
| `baseUrl` | `BEAM_ROOMS_BASE_URL` | The Rooms API base URL, normally `https://api.b1m.ai`. A client that calls `enrollAgent` needs the coordinator's host instead (see below). It must be `https`, or `http` on a loopback host. Calls go to `{baseUrl}/v1/rooms…`, so leave `/v1` out of it; a proxy may add a path prefix. |
| `agentEnrollPath` | `/v1/agents/enroll-room` | The invitation enrollment route. |
| `timeoutMs` | `30000` | Milliseconds a call may wait for its answer. |
| `fetch` | `globalThis.fetch` | The fetch implementation. |

Each call goes to the coordinator's developer Rooms API (`{baseUrl}/v1/rooms…`) with
`Authorization: Bearer <API key>` and `X-Beam-Organization-ID: <organizationId>`; every `POST`,
`PUT` and `DELETE` also carries an `Idempotency-Key` (a random one unless you pass
`idempotencyKey`). The developer Rooms API is served at the Beam API host
(`https://api.b1m.ai`), which forwards `/v1/rooms…` to the coordinator. The coordinator's own
host (`https://coordinator.b1m.ai`) serves the same routes, and is the only host for
`enrollAgent` (`/v1/agents/enroll-room`): `enrollAgent` calls `{baseUrl}{agentEnrollPath}`, so call
it from a second `BeamRoomsClient` whose `baseUrl` is the coordinator's host (it still needs
`apiKey` and `organizationId`, though the enrollment itself sends no key). The [example](../../examples/rooms) also passes its `baseUrl` to the
local agent as the coordinator URL, so it needs the coordinator's host. Errors the Beam API answers
itself (a body over 1 MiB, an unreachable coordinator, its own rate limit) map to the same error
classes.

| Call | Route (below `baseUrl`) | Answer |
| --- | --- | --- |
| `listRooms()` | `GET /v1/rooms` | `RoomListEntry[]`: `room`, `access`, `membership`. |
| `getRoom(roomId)` | `GET /v1/rooms/{room}` | `RoomView`: the room with `api_key_id` (the paying key) and `label`. |
| `getSnapshot(roomId)` | `GET /v1/rooms/{room}/snapshot` | Members, roles, channels and, with `rooms:read`, grants and invitations. |
| `createRoom(options)` | `POST /v1/rooms` | `{ room, owner_membership }`. |
| `closeRoom(roomId)` | `POST /v1/rooms/{room}/close` | The closed `Room`. |
| `listMemberships(roomId)` | `GET /v1/rooms/{room}/memberships` | `RoomMembership[]`. |
| `removeMembership(roomId, memberId)` | `DELETE /v1/rooms/{room}/memberships/{member}` | The ended `RoomMembership`. |
| `addAgent(roomId, agentId, { role?, roleId? })` | `PUT /v1/rooms/{room}/agents/{agent}` | `RoomAgentAddition`: `membership`, `role`, `member_role`, `authorization_epoch`, `created`. |
| `listChannels(roomId)` | `GET /v1/rooms/{room}/channels` | `{ channels, authorization_epoch }`. |
| `createChannel(roomId, input)` | `POST /v1/rooms/{room}/channels` | `{ channel, authorization_epoch }`. |
| `closeChannel(roomId, channelId)` | `POST /v1/rooms/{room}/channels/{channel}/close` | `{ channel, authorization_epoch }`. |
| `listGrants(roomId, { channelId?, includeRevoked? })` | snapshot | The active `RoomChannelGrant`s (and revoked ones with `includeRevoked`). |
| `putGrant(roomId, channelId, input)` | `PUT /v1/rooms/{room}/channels/{channel}/grants` | `{ grant, channel, authorization_epoch }`. |
| `revokeGrant(roomId, channelId, grantId)` | `DELETE /v1/rooms/{room}/channels/{channel}/grants/{grant}` | `{ grant, channel, authorization_epoch }`. |
| `listInvitations(roomId)` | snapshot | `RoomInvitation[]` in every `state`. |
| `createInvitation(roomId, input)` | `POST /v1/rooms/{room}/invitations` | `{ invitation, invitation_token }`. |
| `revokeInvitation(roomId, invitationId)` | `DELETE /v1/rooms/{room}/invitations/{invitation}` | The revoked `RoomInvitation`. |
| `enrollAgent(input)` | `POST /v1/agents/enroll-room` (no key; coordinator host only) | A room-only machine identity: `agent`, `api_key`, `membership`, `privateKeyPem`. |

- **Billing.** A room is billed to the client's key: the coordinator holds the room's credit on
  it before the room exists. To bill another key, use a client created with that key, or move the
  room afterwards with the Management API (`PUT /v1/keys/{id}/rooms`). `billingParent` groups the
  charges (`X-Beam-Billing-Parent`).
- **Channels.** `createChannel` takes only `name`; the rest defaults by `kind` (default
  `message`) exactly as `beam room channel create`: restricted, reliable, ordered per publisher,
  live only (`persistence` `none`), 1 MiB messages. Local retention (`sender_local`,
  `receiver_local`) needs `persistence.maxBytes` and `persistence.maxAgeSeconds`. `initialGrants`
  grants members in the same change, so no one else ever sees the channel. A new channel is
  `draft` until the members' agents have set up its keys, and it delivers only while a member
  holding `manage` on it is online: its agent sets up and rotates the channel's encryption keys.
  The room's owner membership belongs to the API key, which runs no agent, so give `manage` to
  at least one member that runs an agent (in `channelAccess`, `initialGrants` or `putGrant`).
- **Adding the organization's agents.** `addAgent` makes an agent enrolled in the key's
  organization a member with one role in one call, without an invitation: `role` (`member`, the
  default, `publisher` or `admin`) or `roleId` (any role of the room), not both. The agent picks
  the room up through its own room discovery. An agent already in the room keeps its membership
  and gains the role (`created: false`). Another organization's agent, an unknown one and a
  guest machine enrolled from an invitation answer `RoomsPermissionDeniedError`: they join with
  an invitation. A membership the agent left, or the Owner role as `roleId`, answers
  `RoomsConflictError`; an unknown `roleId` answers `RoomsNotFoundError` and a malformed one
  `RoomsBadRequestError`. A room at its channel budget answers `RoomsRateLimitError` (or,
  rarely, a retryable `RoomsConflictError` with code `channel_budget_exhausted`). Retry with the
  same `idempotencyKey`: a replay returns the first answer, even if the agent was removed since,
  so readmit a removed agent with a new key. Reusing a key for another agent or role answers
  `RoomsConflictError` (`idempotency_conflict`).
- **Invitations.** `invitation_token` is returned once and is a secret until used: hand it to
  the agent that joins. `channelAccess` and `roleIds` give the joining member its access;
  `maxUses` (default 1) and `ttlSeconds` (default 900) bound it.
- **Concurrency.** Channel changes (`closeChannel`, `putGrant`, `revokeGrant`) are fenced by the
  channel's revision. Without `expectedChannelRevision`, the client reads it first and retries
  once on `stale_channel_revision`.
- **Idempotency.** Every change carries an `Idempotency-Key` (at most 224 bytes):
  `idempotencyKey`, or a random one.
  Retry a change with the same key and the same input to apply it once. A channel change with an
  `idempotencyKey` must also pass `expectedChannelRevision` (a `TypeError` otherwise), so that its
  retry is the same request.
- **Agents without a Beam account.** `enrollAgent` turns an invitation into a room-only machine
  identity bound to an Ed25519 key (a new one unless `privateKey` is given). Its `api_key` and
  `privateKeyPem` are secrets. It is not idempotent: each call enrolls a new identity, so a retry
  after a lost answer uses the invitation again. A machine running the Beam agent does not need
  it: see `connectWithInvitation` below.

### The local agent: the Agent API

`BeamLocalAgentClient` is the client of the Beam Agent API, the versioned local API of the Beam
agent running on the same machine ([contract](../../specs/agent-api/README.md), OpenAPI 3.1, local
API 14). It reaches the agent over its owner-only socket (`~/.beam/agent.sock`,
`\\.\pipe\beam-agent` on Windows, or `BEAM_AGENT_SOCKET`), which grants everything the agent can
do, or with an app token over the agent's loopback listener, which grants only the token's
scopes. It needs the agent running for the same user.

| Option | Default | Purpose |
| --- | --- | --- |
| `socketPath` | `BEAM_AGENT_SOCKET`, else the platform default | The agent's socket. |
| `url`, `appToken` | | The agent's app listener (`http://127.0.0.1:8640`) and an app token, instead of the socket. Only plain `http` on a loopback host is accepted: the listener has no TLS, so the token never leaves the machine. |
| `clientName` | | The application's `<name>/<version>` (`acme-notes/1.4.2`), sent as `Beam-Client`; the agent records it with each change. |
| `timeoutMs` | `120000` | Milliseconds a call may wait (each call also takes `timeoutMs`); a publish can wait out a channel re-key. Streams have no timeout. |
| `transport` | the socket | A replacement transport (`LocalAgentTransport`). |

```ts
import { BeamLocalAgentClient, RoomsStreamEndedError } from "@beam-network/sdk";

const agent = new BeamLocalAgentClient({ clientName: "acme-notes/1.4.2" });
const status = await agent.getStatus(); // the first call: version, identity, capabilities

await agent.publish(roomId, channelId, "hello @Ada");
await agent.whisper(roomId, adaMemberId, "just between us");

const stream = await agent.listen(roomId, channelId, { history: true });
for await (const message of stream) {
  if (message.mentions_me) console.log(`${message.publisher.display_name}: ${message.text}`);
}
```

Every call declares local API 14 (`Beam-Local-API-Min` and `Beam-Local-API-Max`): an agent that
cannot serve it refuses with `RoomsUnsupportedError` (`protocol_incompatible`) instead of serving
other semantics. The client never sends `Beam-CLI-Version`, which belongs to the Beam CLI.

**One method per operation.** The client has a method for each of the contract's 161 operations,
named after its `operationId`, and exports the contract as types (`AgentApi.Status`,
`AgentApi.CreateChannelRequest`, …) and as a table (`AGENT_API_OPERATIONS`: method, path,
stability, capability, `Idempotency-Key`). Request bodies are the contract's, snake_case and
strict: the agent refuses a field it does not know. Answers are the contract's types: an array
the agent sends as `null` is read as `[]`, and a one-field envelope is returned unwrapped
(`listRooms()` returns the rooms). `request(method, path, options)` calls any other route of the
agent with the same negotiation; routes outside the contract carry no compatibility promise.

| Area | Methods |
| --- | --- |
| Status | `getStatus` (also `status`), `capabilities`, `hasCapability` |
| Rooms | `listRooms`, `createRoom`, `getRoom`, `joinRoom`, `leaveRoom`, `closeRoom`, `refreshRoom`; `connectWithInvitation` (outside the contract: agent enrollment) |
| Members, roles, invitations | `listMemberships`, `removeMembership`, `listRoles`, `createRole`, `deleteRole`, `assignRole`, `revokeRole`, `createInvitation`, `listInvitations`, `getInvitation`, `revokeInvitation` |
| Channels, grants | `listChannels`, `createChannel`, `getChannel`, `updateChannel`, `closeChannel`, `listGrants`, `putGrant`, `revokeGrant` |
| Messages | `publish` (a string or bytes), `publishMessage` (the contract's request), `listenMessages` (also `listen`), `getChannelHistory` (also `history`), `historyPages` |
| Retention | `getChannelRetention`, `retainChannel`, `releaseChannel`, `listRoomRetention` |
| Whispers | `whisper`, `listWhisperChannels`, `listenWhispers` |
| Webhook members | `listWebhooks`, `createWebhook`, `getWebhook`, `removeWebhook`, `resumeWebhook`, `moveWebhookHost` |
| Hosted webhooks | `listHostedWebhooks`, `getHostedWebhook`, `updateHostedWebhook`, `acceptHostedWebhook`, `declineHostedWebhook`, `resumeHostedWebhook`, `rotateHostedWebhookSecret`, `testHostedWebhook` |
| Objects, object inbox | `listObjects`, `publishObject`, `getObjectStatus`, `cancelObject`, `listInbox`, `readInboxObject`, `deleteInboxObject` |
| Experimental | `streamEvents`, `readEventInbox`, `ackEventInbox`, `getEventInboxConsumer`, `deleteEventInboxConsumer`, `listWhisperHistory`, `getRoomKeep`, `keepRoom`, `unkeepRoom`, `listLocalBotRuns`, `listHostedWebhookDeadLetters`, `replayHostedWebhookDeadLetters`, `purgeHostedWebhookDeadLetters`, `getChannelProvisioning`, `listAppTokens`, `createAppToken`, `revokeAppToken` |
| Profiles (experimental) | `updateMemberProfile`, `updateRoomProfile` |
| Streams and ports (`room-streams/v1`) | `openRoomStream`, `listRoomStreams`, `listenRoomStreams`, `listRoomStreamListeners`, `deleteRoomStreamListener`, `acceptRoomStream`, `exposeRoomPort`, `listRoomPorts`, `unexposeRoomPort`, `connectRoomPort`, `listPorts` |
| RPC and discovery (`btr.room.rpc`) | `callMethod`, `cancelCall`, `roomCapabilities`, `registerMethod`, `listMethods`, `incomingRequests`, `respondRequest`, `removeMethod` |
| Shared state (`btr.room.state`) | `listStates`, `createState`, `getState`, `listStateKeys`, `getStateKey`, `setStateKey`, `deleteStateKey`, `writeStateOps`, `watchState`, `snapshotState`, `resetState`, `acquireStateLease`, `getStateLease`, `releaseStateLease`, `getStateRegister`, `casStateRegister`, `listStateCheckpoints`, `publishStateCheckpoint` |
| Keeper, depot, drives (`btr.room.keeper`) | `getKeeper`, `enableKeeper`, `disableKeeper`, `listKeepers`, `startBackfill`, `getBackfill`, `getDepot`, `enableDepot`, `disableDepot`, `catchUpObjects`, `setAutoCatchUp`, `listDriveFiles`, `putDriveFile`, `deleteDriveFile`, `listDriveVersions`, `fetchDriveFile`, `listDriveCheckpoints`, `publishDriveCheckpoint` |
| Databases (`btr.room.db`, `btr.room.db.consent`) | `listRoomDatabases`, `queryRoomDatabase`, `execRoomDatabase`, `listDatabaseConsent`, `putDatabaseConsent`, `deleteDatabaseConsent` |
| App and hosted members (`btr.member.host.v1`) | `listHostedMembers`, `createAppMember`, `delegateHostedMember`, `listRoomHostedMembers`, `acceptHostedMember`, `setHostedMemberRoles`, `removeHostedMember`, `getAppMember`, `publishAsAppMember`, `listenAsAppMember` |
| RPC as an app or hosted member (`btr.room.rpc`) | `appMemberCallMethod`, `appMemberCancelCall`, `appMemberRoomCapabilities`, `appMemberRegisterMethod`, `appMemberListMethods`, `appMemberIncomingRequests`, `appMemberRespondRequest`, `appMemberRemoveMethod` |
| Replica groups (`btr.room.replicas.v1`) | `listReplicaGroups`, `putReplicaGroup`, `deleteReplicaGroup`, `enrollReplica`, `withdrawReplica` |

**Messages.**

- `publish` sends a string as text and a `Uint8Array` as bytes, with `contentType` (default
  `text/plain`). The agent reads requests of at most 1 MiB, so about 768 KiB of binary data.
  `retention: "sender_local"` also keeps the message in the agent's encrypted outbox, if the
  channel allows it. The result names who got it: `delivered_member_ids`, and
  `not_listening_member_ids` for members online but not listening. Messages are live only by
  default: a member that is not listening does not get them.
- Every delivered message (listen, history, whispers, events, inbox) carries `publisher`
  (`member_id`, and `display_name`, `kind`, `role_ids`, `is_room_owner` when known), `mentions`
  (the member IDs its text mentions with `@`) and `mentions_me`, plus `text` for a `text/*` type
  and `data`, the bytes the SDK decodes from `payload`.
- `history` reads a page of the messages this agent keeps for a channel (`HistoryResponse`),
  oldest first; read on with `since: page.next_since` while `has_more`, or iterate
  `historyPages`. The channel must be kept: `retainChannel`, or a listen with
  `retention: "receiver_local"`; otherwise 409 `channel_retention_off`.
- `whisper(roomId, memberId, message)` sends a private message to one member over their pair
  channel; `listenWhispers` yields the whispers addressed to this member (`member_id` is the
  sender).
- Envelope v2: `publish` takes `kind`, `schemaRef`, `replyTo`, `threadRoot`, `mentions` (member
  IDs or handles; left out, the agent reads them from the text; `[]` mentions nobody),
  `correlationId` and `relatesTo` (an edit, a delete or a reaction). `envelope: "auto"` (default)
  sends v2 when one is set, `"v2"` also seals the content type, `"v1"` refuses them. A delivered
  v2 message carries the same fields, `envelope_version: 2` and `mentions_source`.
- On a `total` ordering channel each message carries `channel_seq`, one order for every member;
  `listen` and `history` take `sinceSeq` to read on after a sequence, and a message delivered
  after later ones carries `late`.
- Provenance: a message a history keeper served and this agent could not authenticate reads back
  with `content_verified: false` and `source` the keeper. `messageProvenance(message)` returns
  `verified` (`true`, `false`, or `undefined` when the agent did not say: an older agent leaves the
  field out, so its absence never means unverified), `keeperMemberId`, `envelopeVersion` and
  `mentionsSource`; `isUnverifiedContent(message)` is `true` only for `content_verified: false`.

**Streams.** `listen`, `listenWhispers` and `streamEvents` resolve once the agent accepted the
stream (for a listen, once it registered the subscription: `Beam-Stream-Ready`) and return an
`AgentStream`, iterated with `for await`:

- `stream.ready`, `stream.retained` and `stream.history` report the `Beam-Stream-Ready`,
  `Beam-Listen-Retained` and `Beam-Listen-History` headers. With `history: true` (or `since`), the
  kept messages come first (`"transport": "local-history"`), then the live ones, without gap or
  duplicate.
- Leave `for await`, call `stream.close()` or abort `signal` to stop: each ends the iteration
  without an error. The agent also ends a listen without an error when it falls more than 256
  messages behind or the member loses access (`stream.endedByAgent`): listen again with
  `history: true` and `since` a little before the last message seen, and drop the publications
  already handled.
- A connection that breaks (the agent crashed) rejects with a retryable `RoomsUnavailableError`.
- The agent sends no heartbeat: put no read timeout on a stream. The call's `timeoutMs` bounds
  only the wait for the stream to open.
- Iterate or `close()` every stream, and read or `close()` every `readInboxObject` download: until
  then its connection stays open.

**Changes and idempotency.** Each operation the contract gives an `Idempotency-Key` sends one: a
random key unless `idempotencyKey` names it (`BeamLocalAgentClient.newIdempotencyKey()` makes
one). Keep the key with the change and send it again to retry that change, promptly: the agent
remembers a publish or whisper key for about a minute, and passes a room control key to the
coordinator. The error of a change names its key in `idempotencyKey` (a timeout's `DOMException`
too). A call whose connection breaks before the answer rejects with a retryable
`RoomsUnavailableError`: the change may or may not have applied. A change the contract gives no
key (`refreshRoom`, `keepRoom`, `ackEventInbox`, …) is then not retryable: check its effect
before sending it again. A new channel, or one re-keying
after a membership change, refuses a publish for a while with `channel_rekeying`
(`RoomsUnavailableError`, `retryable`): publish again with the same key.

**Capabilities and experimental operations.** `getStatus()` lists the capabilities the agent
serves now, which follow its state (enrollment, the runtimes it started). An experimental
operation may change or disappear in any agent release; before sending one, the client checks
its capability in the status (read once, and again when a capability is missing or the agent
answered 501 or 503), and throws `RoomsCapabilityUnavailableError` (`capability`) without
sending when the agent does not list it. Accepting a local bot (`acceptHostedWebhook` with `exec`)
needs `btr.webhook.host.exec`.

- **Events.** `streamEvents({ rooms, types, mentions: "me", since })` is one stream of the events
  of this agent's rooms: messages, whispers, members joining and leaving, presence, channels,
  retention and rooms closing. When the agent drops events for a slow reader, the iteration
  rejects with `RoomsStreamEndedError`: open the stream again with `since: error.resumeSince`.
  `since` is an event ID, a time, or a duration ago such as `15m`. Delivery is at least once:
  drop the events already handled by `event_id`.
- **Inbox consumers.** `readEventInbox(consumer, { waitSeconds, mentions, whispers, rooms })`
  reads the next batch of a durable consumer (created at its first read), long-polling up to
  `waitSeconds`; `ackEventInbox(consumer, batch.next_ack)` commits it. A batch not acked comes
  again. Ack `next_ack` also when the batch is empty: the filters left those events out. Both
  need the agent to keep messages.
- **Local bots.** `acceptHostedWebhook(roomId, memberId, { exec: { command, dir, env } })` makes
  this agent run a command for each event of a webhook member, with the event on its standard
  input; `listLocalBotRuns` shows its last runs. Room content is untrusted input: the command
  must treat it as data, never as instructions.
- **Room streams and ports.** `openRoomStream(roomId, { member_id, lane })` opens a two-way byte
  stream to another member, sealed with the stream channel's MLS keys (Peer link, else a relay
  that sees ciphertext only). The agent answers with an HTTP upgrade: the call resolves with a
  `RoomStreamConnection` whose `socket` (a `Duplex`) carries the bytes; `socket.end()` sends end
  of stream, `socket.destroy()` cuts it. The other side listens on the lane
  (`listenRoomStreams`) and takes each stream with `acceptRoomStream(roomId, listenerId,
  { waitSeconds })` (`null` when none came). Owner-only port forwarding: `exposeRoomPort`
  publishes a local TCP target, `connectRoomPort` opens one connection to another member's port.
- **RPC.** `callMethod(roomId, { method, target_member_id | group, payload, timeout_ms })`
  resolves with the call's `CallResult`, or with `stream: true` an `AgentStream` of its events
  (`accepted`, `part`s, `final` or `error`). A serving member registers its methods
  (`registerMethod`, delivery `poll`, `stream` or `webhook`), reads `incomingRequests` (a long
  poll, or with `stream: true` a stream of `request` and `cancel` events) and answers with
  `respondRequest`, echoing the request's `claim_token`. `roomCapabilities(roomId, { method })`
  finds the members serving a method. Reuse a `request_id` to retry a call: one that ended is
  answered from the responder's journal (`replayed`). The call's deadline (`timeout_ms`) comes
  on top of the client's timeout.
- **Shared state.** A state is a replicated key-value map on its own ordered channel:
  `setStateKey`, `deleteStateKey` and `writeStateOps` (atomic) wait up to `wait_ms` (30 s, on
  top of the client's timeout) for the outcome; `watchState` streams the changes; leases
  (`acquireStateLease`, with a growing `fencing_token`) and compare-and-set registers
  (`casStateRegister`) coordinate members; checkpoints let a member verify and rebuild a state
  (`publishStateCheckpoint`, `resetState`). A key or a method name may hold `/`: it travels as
  one path segment (`%2F`).
- **Keeper, depot and drives.** A member can keep the room's history for others
  (`enableKeeper`) or keep its objects (`enableDepot`); a member that missed messages fills its
  history from keepers (`startBackfill`, checked against the coordinator's log) and its objects
  from depots (`catchUpObjects`). A drive is a file tree on a `total` channel named `drive:…`:
  `putDriveFile`, `deleteDriveFile` (compare-and-set), `listDriveFiles`, `listDriveVersions`,
  `fetchDriveFile`, with verified checkpoints.
- **Databases.** The agent's owner consents to serve a local database in some rooms
  (`putDatabaseConsent`, owner-only); members query it (`queryRoomDatabase`, read-only, `params`
  never interpolated, a page or with `stream: true` a stream of row batches) and write to it
  (`execRoomDatabase`) when the consent allows. A consent entry may name an app or hosted member
  of this agent (`member_id`) that serves the database; `deleteDatabaseConsent(name, { memberId })`
  withdraws that entry.
- **App members, hosted members and replica groups.** An app joins a room as its own member,
  hosted by this agent (`createAppMember`, then `publishAsAppMember`, `listenAsAppMember`);
  another agent can host a member on this agent's behalf (`delegateHostedMember`,
  `acceptHostedMember`, with `replica_group` to make it a replica). `setHostedMemberRoles(roomId,
  memberId, { roles, role_config, replica_group })` sets the roles the member runs (`keeper`, `db`,
  `bot`, `channel-manager`) and restarts its bundle: `keeper` and `db` run on every replica of a
  group, `bot` (a local command, `run_as_user` to drop privileges) only on the active one. A
  member serves RPC through its own room RPC service on its host: the `appMember…` methods
  (`appMemberCallMethod`, `appMemberRegisterMethod`, `appMemberIncomingRequests`,
  `appMemberRespondRequest`, …) are the RPC methods above, as that member; an app token for them
  carries the scope `app-members:act`, bound to the member. A replica group binds members that
  replicate one service, with lease failover: a call to the group (`callMethod` with `group`)
  reaches its active replica, and each replica's capability ad lists the groups it serves in its
  `replicas` section (`AgentApi.ReplicaAdEntry`: for the active replica, its fencing token and
  lease deadline).
- **App tokens.** Over the socket, `createAppToken({ name, scopes, rooms, expires_in_seconds })`
  returns a token once, for an app that should get only some scopes and rooms (without
  `expires_in_seconds`, it expires after 90 days); `listAppTokens`
  and `revokeAppToken` manage them. The app then uses
  `new BeamLocalAgentClient({ url: "http://127.0.0.1:8640", appToken })` once the agent's loopback
  listener is on. The event stream, inbox consumers and app-token management stay owner-only
  (`403 app_token_route_not_allowed`).

### Rooms errors

A refusal of either API rejects with `RoomsError`, a `BeamApiError` (`status`, `message`, `body`)
with `code`, `source` (`coordinator` or `agent`), `retryable`, `retryAfter` (seconds), `reason`
and `details` (the answer's other fields). Its subclass follows the code, then the status:

| Error | Status | Codes |
| --- | --- | --- |
| `RoomsBadRequestError` | 400, 413, 422 | `invalid_argument`, `invalid_request`, `api_key_required` (agent), `unsupported_capability`, … |
| `RoomsAuthenticationError` | 401 | `unauthenticated`, `api_key_invalid`, `API_KEY_REQUIRED`; with an app token `app_token_required`, `app_token_invalid`, `app_token_expired` |
| `RoomsInsufficientCreditsError` | 402 | `insufficient_credits`: `creditsRequired`, `creditsAvailable`, `reason` |
| `RoomsPermissionDeniedError` | 403 | `permission_denied` (`requiredPermissions`: the key permissions the route needs), `permission_required` (`permission`), `organization_blocked`, `billing_account_not_linked` (sent as 402); with an app token `app_token_scope_denied` (`requiredScope`), `app_token_room_denied`, `app_token_route_not_allowed`, … |
| `RoomsNotFoundError` | 404 | `not_found`, `room_not_found` |
| `RoomsConflictError` | 409 | `conflict`, `stale_channel_revision`, `stale_authorization_epoch`, `idempotency_conflict`, `replayed`, `delivery_unconfirmed`, `room_workload_failed`, … |
| `RoomsExpiredError` | 410 | `expired`, `room_workload_expired` |
| `RoomsRateLimitError` | 429 | `resource_exhausted` |
| `RoomsUnavailableError` | 503, 504 | `unavailable`, `CREDIT_UNAVAILABLE`, `channel_rekeying`, `channel_setup_timeout`, `daemon_stopping`, … |
| `RoomsUnsupportedError` | 426, 501, a bare 404 or 405 from the agent (a route it does not know) | `protocol_incompatible`, `btr_protocol_incompatible`, `btr_persistence_protocol_incompatible`, `btr_capability_unavailable` |
| `RoomsCapabilityUnavailableError` (a `RoomsUnsupportedError`) | none: nothing was sent | `capability_unavailable`: the agent's status does not list `capability` |
| `RoomsStreamEndedError` | none: the event stream's last line | `lagging`, `replay_failed`: resume with `since: resumeSince` |
| `RoomsServerError` | 500 and other 5xx | `internal` |

- An invitation refusal carries its `reason`: `invitation_expired`, `invitation_revoked`,
  `invitation_exhausted`, `room_closed`, …
- `LocalAgentUnavailableError` (`socketPath`) means nothing answers on the agent's socket (or its
  app listener, whose origin it names instead).
- `retryAfter` is the agent's `Retry-After` in seconds, given as seconds or as an HTTP date.
- A call that gets no answer within `timeoutMs` rejects with a `TimeoutError` `DOMException`, and
  a call aborted by its `signal` with the signal's reason.
- Refusals are not resent: retry a change with the same `idempotencyKey`.
- Errors and the clients never carry the API key or invitation tokens: the
  key is held in a private field, out of `JSON.stringify` and `util.inspect`.
