# Changelog

## 0.9.0

### Added

- `agentapi`: the client of the local Beam agent's Agent API (Rooms, local API 14), generated
  from `specs/agent-api/openapi.json`: one type per schema and one `Client` method per operation
  (161), over the agent's Unix socket or, with an app token, its loopback app listener only.
  Experimental operations check their capability in `GET /v1/status` first; changes carry an
  `Idempotency-Key`; errors are typed by the agent's code; NDJSON streams (`Stream`), room streams
  and port connections (`RoomStream`) and inbox downloads (`ObjectDownload`); helpers `Publish`,
  `PublishBytes`, `Listen`, `History`, `HistoryPages`, `Request` and `ConnectWithInvitation`.

## 0.8.1

### Added

- `media`: end-to-end encrypted recordings (media contracts S85).
  `RecordingRequest.PublicKey` names the X25519 recording key of a recorded `e2ee` session on
  create; `SessionRecordingSettings` is a session resource's recording, with `PublicKey` and
  `RecordingKeyID` set for such a session; `Recording` carries `Format` (`hls` or `sframe`) and,
  for `sframe`, its `PublicKey` and `RecordingKeyID`.

### Fixed

- `media`: `ListRecordings` and `GetRecording` accept recordings with `PurgedAt` (`purged_at`):
  when Beam purged a deleted recording's files from its store, nil until then. 0.8.0 refuses
  every recording that carries it (`invalid_response`).
- `media`: `VerifyWebhook` and `WebhookHandler` accept `recording.deleted`, decoded as
  `*RecordingDeletedData`, sent once a deleted recording's files are purged.
- `sdks/go/media/participant` (`v0.1.0`) requires this module at `v0.8.1`, and
  `sdks/go/media/bot` (`v0.1.0`) requires it and `media/participant v0.1.0`, so `go get`
  resolves both outside this repository. They required `v0.0.0`, which only their in-repository
  `replace` lines could satisfy.

### Changed

- `media`: `LadderNeedsEncoder` is false for a CPU ladder: at most two H.264 video renditions of
  at most 1280×720 and 30 fps, which Beam encodes without a GPU.

## 0.8.0

First release of the media packages: `media` in this module, and the modules
`sdks/go/media/participant` and `sdks/go/media/bot` (tagged `v0.1.0`).

### Added

- Media bot kit: the module `sdks/go/media/bot` with the bricks runtime,
  audio_in, segmentation, audio_out, sources, ai, turns, text_out, control, capture and consent
  (same names as the Python kit). `examples/server-recorder` runs on it; new
  `examples/server-music-bot-go`.
- `participant`: Opus encoder options (`AudioEncoderOptions`, `VoiceEncoderOptions`,
  `MusicEncoderOptions`, `Codecs.NewAudioEncoderWithOptions`, `AudioOptions.Encoder`;
  `opus.NewEncoderWithOptions`, `opus.EncoderOptions`; defaults unchanged), the `music` track
  source with a stereo Opus offer (S64), WHEP slots offering `OpusFmtpWHEPSlot`, WHIP voice
  sections offering `OpusFmtpVoice`, `SetActivities`, `IsBot`, `IsForbidden`, `IsRateLimited`
  and `CommandCode` (S63, S65).
- `media`: `MintOptions.Kind` (token claim `kind`, S63) and the S63–S65 contract names
  (`KindBot`, `TrackSourceMusic`, `OpusFmtp*`, `WHEPReceiveSlotsMax`, activities,
  `SetActivitiesMinIntervalMS`, `SetActivitiesCommand`, `ValidateActivities`, …).
- `media.SignWebhook` and `media.VerifyWebhookSignature` (Standard Webhooks signatures of
  any body).
- Broadcast channels (spec 9.11, S60): `CreateChannel`, `ListChannels`, `GetChannel`,
  `UpdateChannel`, `DeleteChannel`, `OpenChannelSession` (reports whether it opened a session or
  reused the current one), the channel stream-key methods `CreateChannelStreamKey`,
  `ListChannelStreamKeys`, `RotateChannelStreamKey`, `RevokeChannelStreamKey`, and
  `WaitChannelIngestReady`; the channel types (`MediaChannel` with `StandbyError`,
  `ChannelTemplateRequest`, …), `ListSessionsOptions.ChannelID`, the channel error codes
  (`ErrCodeChannelStandbyLimit`, `ChannelErrorCodes`) and `ChannelIngestURLsFor`. Create and
  update requests are checked locally with the contract rules (`invalid_request`).
- Sealed key documents (`beam-media-sealed-keys/v1`, `docs/media-bots.md`): an e2ee session's
  keys sealed (HPKE) to one bot's X25519 key, whose private half (the seal key) its app's server
  never has. `media.SealKeys`, `media.OpenSealedKeys`, `media.ParseSealKey`,
  `media.SealPublicKey`, and the participant key provider `participant.SealedKeyURL` (asks again
  while the key URL answers `409 keys_pending` or `429`; refuses keys sealed over 10 min ago). The bot
  kit uses it when the secret `BEAM_MEDIA_SEAL_KEY` is set with `BEAM_MEDIA_KEY_URL`.
- `participant` joins with an Ed25519 `receipt_key` of its own (in memory), gives the directory's
  receipt grant to nodes, and signs every 20 s, per connection, its connected time and the media bytes
  it received (a publication: sent), counted as `docs/media-delivery.md` 11.5 (header, extensions and
  payload of each packet the first time, no padding). It re-joins on `receipt_missing` and
  `receipt_mismatch`; a publication its node closed that way is published again, alone. Nothing is signed with a directory that offers no grant, one from before S68, or a
  node that binds none. The bot kit uses it as is.
- `media`: `Receipt`, `SignReceipt`, `ParseReceipt`, `ParseReceiptGrant`, `ReceiptCommand`,
  `ReceiptPost`, `RTPPacketBytes`, `JoinRequest.ReceiptKey`, `JoinResponse.Receipts`.
- Broadcast channel stream keys:
  `media.StreamKey.SessionID` and `media.IngestURLs.WHIPURL` (`mediacontracts.StreamKey`,
  `mediacontracts.IngestURLs`) are `*string`. A channel stream key has no session (`SessionID`
  nil, `ChannelID` set), and a session key's WHIP URL is nil until its ingest node is placed
  (it names the ingest Worker's host and changes when the ingest is re-placed). Check for nil
  before use, and wait for `Ingest.Ready` before connecting.
- `media.Client.WaitIngestReady` ends a wait that cannot succeed (Core answers `ready: false` with
  `retry_after_ms: null`) with an `*media.IngestInactiveError` (code `ingest_inactive`, 409, with a
  `Reason`: `revoked`, `session_ended` or `no_session`). `ingest_not_ready` (503) means the wait
  ran out of time.

### Changed

- Token verification refuses `stream_key:*` identities: only a managed key (`mk-*`) may sign them
  (`token_claims_invalid`), and a verified one is an ingest grant, refused everywhere but an
  ingest node's grant check (`token_grant_only`).

### Fixed

- Participant beacons cover the connected time, also when the participant only publishes or everyone
  is silent (they said 0 ms), restart their deltas with each new receive connection (not after an ICE
  restart), count RTP headers, and are not sent while the connection is down.
- Bot slot sizing counts audio and video against one total of 32 per connection
  (`bot.MaxReceiveSlots`): the recorder asked 32 audio + 3 video slots and the SFU refused it
  (`400 too many receive slots`); it now asks 29 + 3. `bot.FitSlots` cuts overrides to fit.
- `participant.Connect` and reconnects wait out `503 topology_pending` (and `no_capacity`,
  `rate_limited`) from the directory, asking again after `retry_after_ms` (a floor, with backoff
  and jitter) up to `Config.JoinMaxWait` (30 s, negative: no retry); `ConnectTimeout` now bounds
  opening the connection after the join. Publication re-joins wait the same way, and a caller
  cancelling the wait gets an error matching `context.Canceled`.
- `play {"file"}` answers `403 forbidden` for a file outside the music folder (`../x`, an
  absolute path elsewhere, a symlink out) instead of rewriting it into the folder, as the Python
  kit and `docs/media-bots.md` do.
- `bot.Segmenter.Handlers` and `EndTrack`: a muted, detached or unpublished track (or its
  participant leaving) ends its utterance at once.
