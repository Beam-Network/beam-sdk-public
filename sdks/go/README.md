# BEAM SDK for Go

Install:

```bash
go get github.com/Beam-Network/beam-sdk-public/sdks/go
```

Example:

```go
package main

import (
	"context"
	"fmt"

	beam "github.com/Beam-Network/beam-sdk-public/sdks/go"
)

func main() {
	ctx := context.Background()
	client, err := beam.New(beam.WithAPIKey("b1m_your_key"))
	if err != nil {
		panic(err)
	}
	defer client.Close()

	source, err := beam.NewR2ProviderSource(beam.R2ProviderSource{
		Bucket:          "source-bucket",
		Key:             "exports/report.parquet",
		AccountID:       "cloudflare-account-id",
		AccessKeyID:     "r2-access-key",
		SecretAccessKey: "r2-secret-key",
	})
	if err != nil {
		panic(err)
	}
	destination, err := beam.NewS3ProviderDestination(beam.S3ProviderDestination{
		Bucket:          "destination-bucket",
		Key:             "imports/report.parquet",
		Region:          "us-east-1",
		AccessKeyID:     "aws-access-key",
		SecretAccessKey: "aws-secret-key",
	})
	if err != nil {
		panic(err)
	}

	transfer, err := client.CreateProviderTransfer(ctx, beam.ProviderTransferOptions{
		Sources:      []beam.ProviderSource{source},
		Destinations: []beam.ProviderDestination{destination},
		Name:         "r2-to-s3-report",
	})
	if err != nil {
		panic(err)
	}

	status, err := client.WaitForTransfer(ctx, transfer.TransferID, 0, 0)
	if err != nil {
		panic(err)
	}
	fmt.Println(status.Status)
}
```

The provider-aware API covers S3, R2, S3-compatible, Hippius, and Hugging Face configs. GCS and Azure models exist for configuration and raw transfers, but provider signing for them is not implemented; passing them to a provider transfer fails before anything is created.

## Storage Credentials

Source and destination credentials must not be restricted to specific IP addresses or networks. When storage refuses access, `WaitForTransfer` returns `*StorageAccessError` (`Code` is `source_access_denied` or `destination_access_denied`).

## Credit And Key Errors

Credit, billing, key and permission refusals return these errors. Each embeds `LifecycleRequestError`, so `errors.As` matches both the specific type and `*LifecycleRequestError`:

- `*InsufficientCreditsError` (402, `insufficient_credits`): `CreditsRequired` and `CreditsAvailable` (`*float64`, nil when unknown) and `Reason` (`pool_exhausted`, `key_cap_exhausted`, `key_budget_blocked`, or empty).
- `*BillingAccountNotLinkedError` (402, `billing_account_not_linked`): the API key has no billing account.
- `*APIKeyInvalidError` (401 or 403, `api_key_invalid`): the API key is unknown, expired, revoked or disabled.
- `*PermissionRequiredError` (403, `permission_required`): `Permission` names the permission the key needs.

`WithWarningHandler(func(Warning))` receives advisories attached to lifecycle replies, such as `credits_low` when the credit balance is at or below the low threshold (`Detail["remaining"]`, `Detail["low_threshold"]`). Each distinct warning message is delivered once per client, on its own goroutine.

## Billing Parent

`BillingParent` names the billing operation a transfer belongs to, such as the workflow run that starts it; Beam records the transfer's charge under that operation. `ProviderTransferOptions` (and so `CreateProviderTransfer`, `PrepareProviderTransferWithOptions` and `ResumeProviderTransfer`), `TransferCreateRequest` and `TransferPrepareRequest` carry it; an empty value sends none. A billing parent is 1 to 256 letters, digits and `. _ : @ / + = -`; the client returns an error for any other value before sending a request.

## Client Configuration

`New` validates configuration like the TypeScript constructor: the API key is required, the lifecycle URL must be `nats://` or `tls://`, and numeric options must be positive. `NewClient` keeps its original lenient behaviour (invalid option values are ignored and a missing API key fails at the first request).

Configuration falls back to the environment: `BEAM_API_KEY`, `BEAM_NATS_URL`, `BEAM_ENV` (`prod` by default; other environments use `BEAM_DEV_NATS_URL` or `nats://127.0.0.1:4222`), and `TRANSFER_RUNTIME_SHARD_COUNT`.

| Option | Default |
| --- | --- |
| `WithAPIKey`, `WithNATSURL`, `WithEnvironment` | environment |
| `WithHTTPClient` | `http.DefaultClient` (Hippius and Hugging Face calls) |
| `WithRouteSigningConcurrency` | 64, adaptive up to 256 unless set |
| `WithMultipartControlConcurrency` | `DefaultMultipartControlConcurrency` (2) |
| `WithMaxPayloadBytes` | 8 MiB |
| `WithSubjectPrefix` | `beam.transfer.client` |
| `WithTransferRuntimeShardCount` | `TRANSFER_RUNTIME_SHARD_COUNT` or 1 |
| `WithRequestTimeout` | 30s per lifecycle attempt |

The production gateway `tls://orch-gateway.b1m.ai:4222` performs the TLS handshake before sending NATS `INFO`. For every `tls://` URL the client connects with TLS handshake-first and presents the URL hostname for SNI and certificate verification.

## S3-Compatible Providers

Use `S3CompatibleProviderSource` and `S3CompatibleProviderDestination` for S3-compatible providers with custom endpoints, such as Wasabi, MinIO, Backblaze B2 S3 API, DigitalOcean Spaces, Scaleway Object Storage, Hippius S3, and self-hosted S3-compatible systems.

```go
source, err := beam.NewS3CompatibleProviderSource(beam.S3CompatibleProviderSource{
	Provider:        "wasabi",
	Bucket:          "my-bucket",
	Key:             "input/file.bin",
	Region:          "us-east-1",
	EndpointURL:     "https://s3.us-east-1.wasabisys.com",
	AccessKeyID:     os.Getenv("WASABI_ACCESS_KEY_ID"),
	SecretAccessKey: os.Getenv("WASABI_SECRET_ACCESS_KEY"),
})
destination, err := beam.NewS3CompatibleProviderDestination(beam.S3CompatibleProviderDestination{
	Provider:        "minio",
	Bucket:          "archive",
	Key:             "file.bin",
	EndpointURL:     "https://minio.example.com",
	ForcePathStyle:  beam.Bool(true),
	AccessKeyID:     os.Getenv("MINIO_ACCESS_KEY_ID"),
	SecretAccessKey: os.Getenv("MINIO_SECRET_ACCESS_KEY"),
})
```

Endpoint, region, and addressing resolve like the TypeScript `s3Compatible*` helpers (exported as `S3CompatibleEndpoint`, `S3CompatibleRegion`, and `S3CompatibleForcePathStyle`):

- An explicit `EndpointURL` wins; R2 derives `https://<account>.r2.cloudflarestorage.com` from `AccountID`; AWS S3 uses the SDK endpoint; any other provider requires `EndpointURL`.
- The region defaults to `auto` for R2 and `us-east-1` otherwise.
- `ForcePathStyle` wins when set. AWS S3 otherwise keeps the SDK default (virtual-hosted, or path style for IP endpoints); every other provider uses path style whenever an endpoint is set. `S3ProviderSource`/`S3ProviderDestination` also accept `ForcePathStyle`, so set it for MinIO-style endpoints configured through the S3 types.

The same addressing is used for SDK-signed operations and for the SDK's own presigned CompleteMultipartUpload, AbortMultipartUpload, and ListParts URLs. S3 clients are cached per configuration and make up to five attempts for transient provider failures.

Every provider has a validating constructor (`NewS3ProviderSource`, `NewR2ProviderDestination`, `NewS3CompatibleProviderSource`, `NewHippiusProviderSource`, `NewHuggingFaceProviderDestination`, and so on) matching the TypeScript `create` helpers, including Hugging Face `repo_id` and `repo_type` checks. Struct literals keep working without them.

## Hugging Face Hub

Use `HuggingFaceProviderSource` to pull a file out of a Hub repo or `HuggingFaceProviderDestination` to push one into one. The token stays in this process: a source resolves to the presigned CDN URL the Hub redirects to, and a destination uses the presigned part URLs the Hub's LFS batch endpoint issues.

```go
transfer, err := client.CreateProviderTransfer(ctx, beam.ProviderTransferOptions{
	Sources: []beam.ProviderSource{beam.HuggingFaceProviderSource{
		RepoID:   "org/dataset",
		Path:     "data/train.parquet",
		RepoType: "dataset",
		Token:    os.Getenv("HF_TOKEN"),
	}},
	Destinations: []beam.ProviderDestination{destination},
	Name:         "Hugging Face pull",
})
// WaitForTransfer commits any Hugging Face destination once the parts land.
_, err = client.WaitForTransfer(ctx, transfer.TransferID, 0, 0)
```

Constraints, all of them the Hub's rather than Beam's; see [`HUGGINGFACE_PROVIDER.md`](../../HUGGINGFACE_PROVIDER.md):

- Sources are large-file (LFS or Xet) content. Hub buckets work as sources but cannot be written to.
- A destination needs the object's sha256 up front. When the source is not itself a Hub file, set `AllowSourceRehash: true` to let the SDK read the source once.
- One source per Hugging Face destination, because the Hub dictates the part size.
- If you do not call `WaitForTransfer`, call `FinalizeHuggingFaceUploads(ctx, transferID)` once the transfer completes; without it no commit is made.

Route replay after a Runtime epoch change reuses the negotiated Hub plan; it never re-hashes the source or re-requests upload URLs.

## Provider Transfer Options

`CreateProviderTransfer` (the TypeScript `createTransfer`) and `PrepareProviderTransferWithOptions` take `ProviderTransferOptions`: `Sources`, `Destinations`, `Name`, `ExpiresIn` (by default `SignedURLLifetime(source bytes × destinations)`: one hour plus one second per 100 MB delivered, at most seven days), `Distribute` (true when nil), `IdempotencyKey`, `RouteGenerationID`, `BillingParent`, `Ownership`, and the callbacks below. The positional `PrepareProviderTransfer` remains and behaves as before.

- `OnBeforeTransferPrepare` runs after sources are signed and before `transfer.prepare`.
- `OnPrepared` runs after prepare and before routes stream, including during resume.
- `OnMultipartGroupReady` runs after the SDK creates a multipart upload and before that group's routes stream. Its `ProviderMultipartGroupIdentity` carries transfer, group, source, destination, object key, upload id, size, part count, and expiry only; never credentials, headers, or signed URLs. An error aborts the new upload and fails the transfer closed.
- `ThrowIfCancelled` is polled before prepare and before each planned chunk of the initial stream.

When `OnPrepared` or `ThrowIfCancelled` fails, or the foreground `ctx` is cancelled or times out after prepare, the call returns but the recovery lease and retained multipart uploads stay active and background recovery continues.

`Ownership` is an ownership fence, separate from the foreground `ctx`. Cancelling it (for example with `context.WithCancelCause`) stops initial routes, multipart creation, route replay, and route recovery signing, and releases the lease; it does not cancel the transfer or abort a replacement owner's uploads. A fenced owner releases only its own lease and signers, never a replacement owner's on the same `Client`, and it sends no further `transfer.resume` or route replay. Operations then return `context.Cause(Ownership)`. User cancellation still goes through `CancelTransfer`.

## Route Streaming And Payload Size

Provider transfers use `transfer-client-control/v7`. Every reply carries Runtime and transport epochs; prepare and every route-stream message carry a UUID route generation. S3, R2, and S3-compatible destinations use direct multipart UploadPart/ListParts/HEAD handling with consecutive part numbers: source chunk N is part N + 1, every retry reuses that part, and each group manifest's `max_part_number` equals its `expected_part_count`. Hippius and Hugging Face destinations take a plain PUT per chunk, so they carry no multipart group manifest, and their routes carry only per-attempt metadata (Hugging Face routes omit `part_number`).

The client signs up to 64 routes concurrently by default and emits 1,024-route logical batches. Encoded MessagePack requests target 4 MiB physical batches under `maxPayloadBytes` (8 MiB by default). The splitter reserves control-envelope headroom for the live auth token and request identity so the encoded request stays below the guard. A single route above the 4 MiB target but within the guard publishes alone; one larger than the guard fails before publication with both sizes in the error. Each multipart group manifest is published as its own request. Multipart create and abort requests use `WithMultipartControlConcurrency` (2 by default), independent from route signing.

Lifecycle requests retry transient failures up to three times with the same request identity and payload. Cached SDK auth refreshes 30 seconds before expiry, and an `auth_token_expired` reply is retried with a fresh token and the same request identity. Lifecycle idempotency keys derive from the transfer id (`transfer:<id>:create`, `transfer:<id>:prepare`), and the route generation derives from the prepare key. Non-success replies surface as `*LifecycleRequestError` with `Status`, `Code`, `Message`, and `Body`, directly or through the credit and key error types.

A non-recoverable provider setup or route failure cancels the transfer, aborts the multipart uploads this owner created, and returns `*ProviderTransferError`. Its `TransferCancelled` and `MultipartCleanupComplete` fields report the outcome, `Errors` (via `Unwrap() []error`) keeps the original, cancellation, and cleanup failures, and its message never echoes provider errors. The recovery lease, whose credentials the cleanup needs, is released only after cleanup finishes.

`WaitForTransfer` subscribes to the API-key-owned, at-most-once terminal signal before its first status read and reconciles every signal through authoritative status; subscription failure degrades to a jittered 15-to-30-second status fallback. `WaitForTransferWithOptions` accepts `Timeout`, `PollInterval`, and `MaxPollInterval` (negative values are rejected). On completion it commits Hugging Face uploads before returning. Always call `Close`; it also closes terminal waiters and recovery signers.

During the pre-completion `integrity_check` phase, Runtime may include an `integrity_audit_challenge` in status. The client signs exact read-only source and final-destination GET ranges and submits `transfer.integrity_audit_grants`. S3-compatible sources report `driver`, `endpoint_url`, `content_length`, `etag`, `last_modified`, and `version_id`, so source grants are pinned with `If-Match` and `VersionId`, and destination grants use the Runtime-verified final-object ETag as `If-Match`. Concurrent polls share one submission per audit. Failures retry on the next status poll and appear as a URL- and credential-safe `IntegrityAuditSubmissionError` on that status.

NATS enforces `max_payload`, so this guard applies to lifecycle metadata only; transfer file bytes never flow through NATS.

## Restart Recovery

The client keeps one in-memory recovery lease per active transfer and one `runtime.hello` monitor (every 5 seconds) per active shard. The lease is installed before route-stream begin, and a per-transfer lock serializes the initial stream with replay. Replay reuses the prepared plan and existing multipart upload ids and re-signs only the expiring route and group controls. A Runtime epoch change invalidates cached auth, coalesces one `transfer.resume`, and replays routes under a fresh generation when Runtime reports `route_replay_required`. Provider credentials are retained only in memory and released on terminal status, cancellation, ownership loss, or `Close`. `AttachSignedURLs` requires a `ManualRouteRecovery` factory and the plan fingerprint/checksum; signed URLs are never journaled to disk.

While a provider transfer is active the client also answers Runtime's route recovery signing requests on `<prefix>.<env>.sdk.<key_prefix>.transfer.<id>.route_recovery_sign`. It validates each request against the plan (attempt slot 0 and part number `source_chunk_index + 1`), re-signs the route, and rebuilds multipart group controls from the existing upload id; it never creates an upload. When Runtime attaches a multipart `recovery` directive to an S3, R2, or S3-compatible route, the signer applies it to the signed route like the TypeScript `signMultipartRecovery`: a `staged` attempt uploads to its own staging object under `<final key>.beam-recovery/<transfer>/<group>/<part>/<attempt>` and receives presigned HEAD, DELETE, and UploadPartCopy grants (with `x-amz-copy-source-if-match` on AWS S3 when Runtime supplies an ETag) that copy it into the original upload; `list` and `delete` sign the staging listing and cleanup; `renew` re-signs the group's complete, abort, final HEAD, and ListParts controls. Hippius and Hugging Face routes keep their per-chunk plain PUT.

`ResumeProviderTransfer` re-attaches after a process restart. Pass the complete identities saved from `OnMultipartGroupReady` in `MultipartGroups`. Each call re-prepares the transfer by explicit id with a fresh request (`transfer:<id>:prepare:resume:<uuid>`) and route generation, validates every transfer/source/destination/object/size/part coordinate, and streams routes that reuse those upload ids. Missing, duplicate, or changed identities fail with a `provider_multipart_recovery_*` error before any upload or route is created. A nil `MultipartGroups` is the same as an empty list, so plans whose destinations are all Hippius or Hugging Face resume without identities. If a process died before recording an identity, treat it as uncertain cleanup rather than inventing a replacement.

## Planning

`PlanTransfer` sends `transfer.plan` and returns the compact plan BeamCore would use, without creating a transfer. Build its sources with `PrepareProviderSourceForPlan`, which uses metadata requests only.

## Hybrid Endpoint Signing

Credential adapters can sign single provider operations with the same configs, cached clients, and addressing as the transfer flow. Every helper takes a `context.Context`; cancellation stops waiting and network activity but cannot undo a provider operation already accepted.

- `PrepareProviderSource`, `PrepareProviderSourceForPlan`, `PrepareProviderDestination`.
- `SignDestinationURL` signs an upload URL without a source descriptor and reads no source data. `ContentMD5` binds the worker-computed checksum into the signature (S3-compatible only).
- `SignDestinationRoute` signs a full worker route.
- `SignSourceReadRange` accepts `IfMatch` and `VersionID` for frozen S3-compatible sources; replay the returned headers unchanged. Other providers reject these conditions instead of dropping them. `SignDestinationReadRange` accepts `IfMatch`.
- `CreateMultipartUpload`, `AbortMultipartUpload`, `SignFinalObjectHead`, `SignCompleteMultipartUpload`, `SignAbortMultipartUpload`, and `SignListMultipartUpload`.
- `ListMultipartParts` walks every page, `CompleteMultipartUpload` submits provider-verified parts in order, and `InspectDestinationObject` HEADs the final object. They return metadata only. Retain the upload and verified manifest durably before completing so restart recovery cannot infer delivery from size alone; after an interrupted completion, inspect the object before retrying.

The multipart limits are exported as `MultipartMaxPartNumber` (10,000), `MultipartAttemptSlotCount` (1), `MultipartMaxSourceChunks` (10,000), and `MultipartPartNumber(chunkIndex, attemptSlot)`, which returns `chunkIndex + 1` and rejects any slot other than 0.

## Breaking And Behavior Changes

- **Breaking:** Beam chooses the chunk size. The `ChunkSize` fields and `CalculateOptimalChunkSize` are removed.
- **Breaking:** the SDK speaks `transfer-client-control/v7`. Multipart destinations use consecutive part numbers (`MultipartAttemptSlotCount` is 1, `MultipartMaxSourceChunks` is 10,000, and `MultipartPartNumber` rejects any slot other than 0); a retried chunk reuses its part, and Runtime-directed staged recovery copies a new attempt into the original upload with UploadPartCopy.
- **Breaking:** `SignedChunkRoute.DeliveryIndex` changed from `int` to `*int` so delivery index 0 is distinguishable from unset. Code that sets or reads it must take or dereference a pointer.
- Options now record invalid values instead of dropping them silently. `NewClient` still ignores the recorded errors and keeps defaults; the new `New` constructor returns them (joined) and fails.
- `Close` also stops every route recovery and integrity audit signer, and releases the retained provider credentials.
- A non-recoverable `PrepareProviderTransfer` failure now cancels the transfer, aborts the multipart uploads it created, and returns `*ProviderTransferError`. Its message no longer contains provider or lifecycle error text (which can carry signed URLs); use `errors.As`/`errors.Is` on the error, whose `Unwrap() []error` exposes the original failure.
- A failed transfer makes `WaitForTransfer` return `*TransferFailedError` instead of an untyped error.
- A rejected first NATS connect (for example `nats: authorization violation` for an invalid API key) fails immediately instead of retrying; reconnects after a successful connect stay unbounded.

## Differences From The TypeScript SDK

- `CreateTransfer` is the raw transfer in Go; `CreateRawTransfer` is its TypeScript-named alias. The TypeScript provider-aware `createTransfer` is `CreateProviderTransfer`.
- Optional TypeScript inputs are options structs: `ProviderTransferOptions`, `ProviderTransferResumeOptions`, `TransferPrepareRequest` (`PrepareTransferWithRequest`, which also accepts an explicit `TransferID`), `TransferPlanRequest`, and `WaitForTransferOptions`. The positional methods remain.
- The TypeScript `signal` is `ProviderTransferOptions.Ownership`; the foreground `ctx` keeps continue-recovery semantics.
- Callbacks return `error` and receive the foreground `ctx`.
- `SignedChunkRoute.DeliveryIndex` is `*int`, so delivery index 0 is representable; a numeric `metadata["delivery_index"]` still takes precedence.
- Go keeps GCS and Azure models and environment-based configuration; the TypeScript SDK has neither.

### Preparation diagnostics

Route streaming flushes at 1,024 routes, with no timer, and sends the final partial batch at stream completion. Signing overlaps acknowledged publication through bounded buffering; existing encoded-payload limits still apply. A source grant is reused across destinations only within the same signing generation and actual expiry.

The optional `WithDiagnostics` callback receives bounded preparation measurements and source-grant reuse counts. Callbacks are best effort, may be dropped under load, and do not affect transfer outcomes. Durations may overlap; do not sum them into elapsed transfer time. Transfer status also exposes a typed `performance` summary when supported by Core.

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

## Media

`github.com/Beam-Network/beam-sdk-public/sdks/go/media` is the server SDK of Beam media
(https://docs.b1m.ai/docs/media):

```go
signer, _ := media.NewSigner(media.SignerOptions{ProjectID: projectID, KeyID: "k-1", PrivateKey: key})
token, _, err := signer.Mint(media.MintOptions{Session: sessionID, Role: media.RolePublish, Identity: userID})

client, _ := media.NewClient(media.ClientOptions{APIKey: os.Getenv("BEAM_API_KEY")})
session, err := client.CreateSession(ctx, media.CreateSessionRequest{ProjectID: projectID, DeliveryProfile: "stage"})

http.Handle("/webhooks/beam", media.WebhookHandler([]string{secret}, handle))
http.Handle("/media/keys", media.KeyHandler(media.KeyHandlerOptions{Issuer: issuer, ProjectID: projectID, Keys: keys}))
```

`Client` covers every Media API route (`Join` needs `DirectoryURL`); `VerifyWebhook` checks
Standard Webhooks signatures and decodes the typed event data; `KeyIssuer` serves
`beam-media-keys/v1` documents with a unique sender pair per document. Its `Counters` store is
required (shared and durable; `UnsafeInMemory` allows the in-process one for a single process);
if the counter state is ever lost, move every session to a new epoch.
A broadcast without a GPU sets `Ladder: media.SourceLadderRequest()` (`ladder: "source"`): the
publisher's H.264 video is copied as one rendition `source` (keyframe at least every 2 s; other
sources end with the `ingest.disconnected` reason `source_incompatible`). A zero
`media.LadderRequest` fails to encode (`media.ErrLadderRequest`); leave `Ladder` nil for the
default ladder.
Stream keys: `WaitIngestReady` (session key) and `WaitChannelIngestReady` (channel key) poll until
`Ingest.Ready`; a key that cannot become ready by waiting (revoked, session ended, or a channel
with no open session) ends the wait at once with an `*media.IngestInactiveError` and its `Reason`,
a wait that runs out is `ingest_not_ready`. Session key URLs name the ingest Worker's host (nil
until the ingest is placed, changed on re-placement). A broadcast channel keeps one set of URLs:

```go
standby := true
channel, err := client.CreateChannel(ctx, media.CreateChannelRequest{ProjectID: projectID, Name: "Main stage",
	IngestStandby: &standby, Template: &media.ChannelTemplateRequest{IdleEndS: &week}})
key, err := client.CreateChannelStreamKey(ctx, channel.ID, media.StreamKeyRequest{})
// key.Key once; key.Ingest: stable WHIP (Core redirects), RTMP and SRT URLs; RTMPS stays on the
// current ingest Worker's host. Without standby, OpenChannelSession opens a session for RTMP/SRT.
```

`IngestStandby` keeps a session open with its ingest placed (`409 channel_standby_limit` beyond
the project's cap; `MediaChannel.StandbyError` when Core could not open it). RTMP, RTMPS and SRT
hand the key to the ingest Worker, which may be rented from a third party: prefer WHIP on untrusted
networks and rotate channel keys (`RotateChannelStreamKey`).
The contract code is a vendored copy of the Beam media contracts in `internal/mediacontracts`,
checked by `go test ./internal/mediacontracts/ -run TestMediaContractVectors`.

Server-side participants (bots, recorders, AI voice agents) are the separate module
`github.com/Beam-Network/beam-sdk-public/sdks/go/media/participant` (Pion WebRTC, Go 1.24): join
with a token, receive encoded frames or PCM/I420 (cgo codecs in `participant/codec/opus` and
`participant/codec/vp8`, libopus and libvpx), subscribe by identity, publish Opus/VP8 or raw
media, SFrame in e2ee sessions (each encryptor with its own track number), reconnects as spec 8.6
(ICE restart with PATCH and the same token first, then a new join that skips a failed node for a
minute; a failed publication recovers on its own, re-joining without its failed node, and
`Handlers.OnPublicationFailed` fires when it cannot) and QoE beacons. A restart counts only once
the connection is connected again. Examples: `examples/server-backend-go`,
`examples/server-recorder`, `examples/server-music-bot-go`.

Music publications (S64): `AudioOptions{Source: "music", Channels: 2, Encoder: &music}` with
`music := participant.MusicEncoderOptions(0)` offers stereo Opus (`stereo=1;sprop-stereo=1`, no DTX)
and encodes with `opus.NewEncoderWithOptions` (application audio, 96–128 kbit/s); voice tracks
keep the VoIP encoder defaults and offer `media.OpusFmtpVoice`; WHEP receive slots offer
`media.OpusFmtpWHEPSlot` (`stereo=1`) so any slot can carry music in stereo.
`Participant.SetActivities` sends `set_activities` (S65; origin `sfu` only, at most one accepted
change per `media.SetActivitiesMinIntervalMS`, else `rate_limited`), and participants carry
`Kind` and `Activities` (S63, S65; `participant.IsBot`).

The bot kit is the separate module `github.com/Beam-Network/beam-sdk-public/sdks/go/media/bot`
(pure Go; raw audio takes the cgo codecs as `bot.Codecs`), with the same bricks and names as the
Python kit: `runtime` (settings, token sources including the kit's own token with
`kind: "bot"` — `BEAM_BOT_KIND`, default `bot`, `human` for deployments whose nodes predate S63;
a bot token connects to the origin `sfu` only — the `Bot` lifecycle with leave-when-alone, max duration, SIGTERM, health),
`audio_in` (per-speaker PCM, `listen`, the audio slots it needs up to 32 for any token kind,
resampling, local mix), `segmentation` (utterances, partial speech, timeline), `audio_out`
(profiles `voice` and `music`, mixer with per-source volume, ducking, players, barge-in),
`sources` (file, HTTP, HLS, RTMP through an ffmpeg subprocess), `ai` (OpenAI-compatible
streaming STT, chat with tools, TTS over `net/http`), `turns`, `text_out` (transcript,
captions, summary, signed delivery with retries), `control` (commands `play`, `pause`,
`resume`, `skip`, `volume`, `say`, `leave`, `mute_participant`, `kick`, signed like Media API
webhooks, or polling), `capture` (rolling buffers, Ogg/WAV/IVF, PUT upload) and `consent`
(activities, declared again on every new event channel, paced to one change per second and sent
again after `rate_limited`; fails closed: a refused `recording` or `transcribing` makes the bot
leave unless `Consent.AllowForbidden`, and capture pauses while the set is not declared). The bot protocol shared with the Python kit (command and poll
messages, delivery events, settings) is described in [`docs/media-bots.md`](../../docs/media-bots.md).
URL sources are checked by `HostPolicy` (private addresses refused by default,
`BEAM_BOT_SOURCE_ALLOW_HOSTS`, `BEAM_BOT_SOURCE_DENY_HOSTS`, `BEAM_BOT_SOURCE_ALLOW_PRIVATE`).
See the package documentation (`go doc`) for each brick.

## Rooms: the local agent's Agent API

`github.com/Beam-Network/beam-sdk-public/sdks/go/agentapi` is the client of the Beam Agent API:
the versioned HTTP API of the Beam agent running on the same machine (local API 14; contract in
`specs/agent-api/openapi.json`). `Client` has one method per operation of the contract, named
after its `operationId` (`ListRooms`, `PublishMessage`, `StreamEvents`, …), plus `Publish`,
`PublishBytes`, `Listen`, `History`, `HistoryPages`, `Capabilities`, `HasCapability`,
`ConnectWithInvitation` and `Request` for any other route. Each schema of the contract is a Go
type with its JSON field names. The types, the operation table and the methods are generated
from the contract (`go generate ./agentapi`); a test fails when they differ from it.

```go
client, err := agentapi.New(agentapi.Options{ClientName: "acme-notes/1.4.2"})
defer client.Close()

record, err := client.CreateRoom(ctx, agentapi.CreateRoomRequest{APIKey: apiKey})
roomID := record.Room.RoomID
created, err := client.CreateChannel(ctx, roomID, agentapi.CreateChannelRequest{Name: agentapi.Ptr("notes")})
channelID := created.Channel.ChannelID

_, err = client.Publish(ctx, roomID, channelID, "hello", nil)

stream, err := client.Listen(ctx, roomID, channelID, &agentapi.ListenMessagesParams{History: agentapi.Ptr(true)})
defer stream.Close()
for {
	message, err := stream.Next()
	if err == io.EOF {
		break // the agent ended the stream (stream.EndedByAgent()): listen again with Since
	}
	if err != nil {
		return err
	}
	data, _ := message.Data()
	fmt.Println(message.PublisherMemberID, string(data))
}
```

| Option | Default | Meaning |
| --- | --- | --- |
| `SocketPath` | `BEAM_AGENT_SOCKET`, else `~/.beam/agent.sock` | The agent's owner-only socket. |
| `URL`, `AppToken` | | The agent's loopback app listener (`http://127.0.0.1:8640`) and an app token, instead of the socket. Only plain `http` on a loopback host is accepted (`localhost` must resolve to loopback addresses only, checked before each call; the call dials each address checked in turn, and no other), proxies are never used, and no `Transport` may be given: the token never leaves the machine. |
| `ClientName` | | `name/version`, sent as `Beam-Client` for the agent's logs. |
| `Timeout` | 120 s | How long a call waits for its answer (negative: no limit). A stream's, download's or room stream's timeout bounds only the wait for it to open. |
| `Transport` | | An `http.RoundTripper` to use instead of the socket. |

Windows named pipes are not supported: on Windows, use the app listener.

- **Calls.** A method takes the context first, then the path parameters, the request body (a
  value of its schema's type), the query and header parameters (`*<Method>Params`, nil for none)
  and `CallOption`s (`WithTimeout`, `WithIdempotencyKey`). Optional fields are pointers
  (`agentapi.Ptr`); an optional list left nil is not sent, an empty non-nil one is sent as `[]`
  (`Mentions: []string{}` mentions nobody); a required list or map left nil is sent as `[]` or
  `{}`. `PublishRequest` and `WhisperRequest` take exactly
  one of their text and `payload_base64`. IDs in a path are trimmed and must be one segment; a
  state key or a method name may hold `/` and travels as one segment (`%2F`); `.` and `..` are
  refused. The context ends a call, a stream, a download and a room stream.
- **Answers.** A one-field envelope (`{"rooms": [...]}`) is unwrapped, a `null` list in it reads
  as empty; an answer missing a field its schema requires, or off its union, is an `*APIError`.
  An answer that is one of two schemas (`GetObjectStatus`) is a struct with one branch set, a
  Studio storage status a `StorageObjectStatus` map. A message's or whisper's `Payload` stays
  base64: `Data()` decodes it, and `Provenance()` says where its content comes from and whether
  the agent authenticated it.
- **Negotiation.** Every call sends `Beam-Local-API-Min` and `Beam-Local-API-Max` (14).
- **Changes and idempotency.** Each operation the contract gives an `Idempotency-Key` sends one:
  a fresh key (`NewIdempotencyKey`) unless `WithIdempotencyKey` names it. Send the same key again
  to retry the same change, promptly: the agent remembers a publish or whisper key for about a
  minute. A failed change names its key in `APIError.IdempotencyKey` (a `*TimeoutError` too). A
  connection that breaks before the answer is a retryable `*UnavailableError`; for a change the
  contract gives no key (`RefreshRoom`, …) it is not retryable: check its effect before sending
  it again.
- **Errors.** `*BadRequestError`, `*AuthenticationError`, `*InsufficientCreditsError`,
  `*PermissionDeniedError` (`RequiredScope()`), `*NotFoundError`, `*ConflictError`,
  `*ExpiredError`, `*RateLimitError`, `*UnavailableError`, `*UnsupportedError` and
  `*ServerError` follow the agent's code, then the HTTP status; each wraps an `*APIError` (`Code`,
  `Message`, `Retryable`, `Details`, `RetryAfter`, at most the longest `time.Duration`). A bare
  404 or 405 is an `*UnsupportedError` (an agent too old for the route).
  `*LocalAgentUnavailableError`: nothing answers on the socket (or the app listener).
  `*TimeoutError` (`errors.Is(err, context.DeadlineExceeded)`): no answer in time. A call refused
  before anything was sent wraps `ErrInvalidArgument` (a header name that is not a token, or a
  header value with a control character other than a tab, among others); only a connection that
  broke is an `*UnavailableError` without a status.
- **Streams.** `ListenMessages` (`Listen`), `ListenWhispers`, `StreamEvents`, `WatchState`,
  `ListenAsAppMember` and the `Stream` methods (`CallMethodStream`, `IncomingRequestsStream`,
  `QueryRoomDatabaseStream`, …) return a `*Stream` once the agent accepted it: `Next` until
  `io.EOF`, then `Close` (until then the agent keeps the subscription). `Ready`, `Retained` and
  `History` report the `Beam-Stream-Ready`, `Beam-Listen-Retained` and `Beam-Listen-History`
  headers; `EndedByAgent` says the agent ended it without an error. When the agent drops events
  for a slow reader, the event stream ends with a `*StreamEndedError`: open it again with
  `Since: err.ResumeSince`. A line off the contract is an `*APIError`. Delivery is at least once:
  drop what was handled by ID.
- **Inbox consumers.** `ReadEventInbox` (`Consumer`, `Wait` such as `"30s"`) reads the next batch
  of a durable consumer; `AckEventInbox` commits `batch.NextAck`, also for an empty batch. An ack
  without an event ID sends nothing and returns nil, nil.
- **Capabilities.** An experimental operation checks that `GET /v1/status` lists its capability
  (read once, read again when one is missing and after a 501 or 503 answer), and fails with a
  `*CapabilityUnavailableError` without sending when it does not. An app token without the
  `status:read` scope cannot read the capabilities: the client then sends experimental
  operations and the agent decides (`HasCapability` returns the `*PermissionDeniedError` instead
  of guessing).
- **Waits.** A call's deadline (`timeout_ms`), a long poll (`wait`, `wait_seconds`) or a state
  write's `wait_ms` comes on top of the client's timeout.
- **Room streams.** `OpenRoomStream`, `AcceptRoomStream` (nil when no stream came within
  `wait_seconds`) and `ConnectRoomPort` switch the connection to the stream's bytes and return a
  `*RoomStream`, an `io.ReadWriteCloser` with `CloseWrite` (end of stream; keep reading the
  answer); `StreamID`, `MemberID`, `ChannelID`, `Lane` and `Carrier` describe it.
- **Downloads.** `ReadInboxObject` (`Range: "bytes=0-1023"`) returns an `*ObjectDownload`, an
  `io.ReadCloser` with `StatusCode`, `Header` and `Bytes()`.
- `Request` calls any route with the negotiation headers and returns its JSON as it is;
  `ConnectWithInvitation` uses a route outside the contract (agent enrollment): neither carries a
  compatibility promise.

Differences from the Python client (`beam_network_sdk.agent_api`):

- Methods are generated from the contract and take its types: a body is the schema's struct, not
  a mapping, and query parameters keep the contract's form (`Wait: "30s"`, comma-separated
  `Rooms`; `SinceTime` formats a `time.Time`). `Publish` takes text and `PublishBytes` bytes;
  `Whisper` takes the contract's `WhisperRequest`, whose content type is left to the caller.
- A request is checked for its exclusive fields only: a required field left at its zero value is
  sent as it is, and the agent answers `invalid_request`.
- An operation that streams on request has a second method, `<Method>Stream`; a `stream: true` in
  the body or the query of the plain method is refused.
- Answers drop the fields added after the contract, and an optional list sent as `null` reads as
  nil, like an absent one.
- `OpenRoomStream` and `ConnectRoomPort` answered with a status other than 101 are an error;
  `AcceptRoomStream` returns nil for its 204.
