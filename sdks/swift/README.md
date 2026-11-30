# Beam media SDK for iOS (Swift)

Calls, stages and broadcasts on Beam's media network from iOS apps: WebRTC (WHIP/WHEP) for calls
and stages, LL-HLS through the Beam CDN for broadcasts and recordings. It implements the
Beam media specification (sections quoted below) with the same names as the browser SDK
(`docs/web-sdk/media.md`).

```swift
// Package.swift
.package(path: "../beam-sdk/sdks/swift") // or the repository URL once published
.product(name: "BeamMedia", package: "BeamMedia")
```

libwebrtc comes from the WebRTC-SDK binary distribution (`webrtc-sdk/Specs`, BSD-3-Clause
WebRTC sources, MIT packaging), pinned exactly to `150.7871.8` and downloaded by SwiftPM.

## API

| Name | Purpose |
| --- | --- |
| `BeamMedia.connect(_ token: TokenSource, options:)` | Joins the directory (`transport: "auto"`) and returns `.call`, `.stage` or `.player` by delivery profile |
| `Call.join(_:options:)` | `interactive` sessions |
| `Stage.join(_:options:)`, `stage.promote(_ token:)` | `stage` sessions; promotion keeps the WHEP connection and the participant (same identity) |
| `Player.load(_:options:)` | broadcasts and recordings (`mrec_…`) through AVPlayer |
| `RemoteTrack` | `attach(renderer, size:)`, `detach()`, `setSize(width:height:)`, `setLayer(spatial:temporal:)` |
| `customerKeyProvider(url:)` / `customerKeyProvider(fetchKeys:)` | E2EE keys from the customer backend (`key_provider: "customer"`) |
| `gatewayKeyProvider(fetchKeys:)` | E2EE keys from any `beam-media-keys/v1` source |
| `mlsKeyProvider(group:epochOffset:)` | E2EE keys from an MLS group the app runs (`MlsGroupKeySource`); Beam epoch = raw MLS epoch + 1 + offset |
| `BeamMediaError` | every failure; `mediaCode` is the contract code, `code` the SDK-wide vocabulary |
| `TokenSource` | `.token("bmt1.…")` (or a string literal), or `.provider { reason in … }` called again before re-joins after expiry |

Session methods (`Call`, `Stage`): `publishCamera`, `publishMicrophone`, `publishScreen`,
`publishTrack`, `unpublish`, `mute`, `isMuted`, `subscribe`, `unsubscribe`, `setActivities`, `kick`,
`muteParticipant`, `reconnect`, `leave`. Properties: `state`, `sessionId`, `protection`,
`localParticipant`, `participants`, `remoteParticipants`, `tracks`, `subscribedTracks`,
`activeSpeakers`, `dominantSpeaker`, `listenerCount`, `canPublish`, `localTracks`.
Events: `session.events()` is an `AsyncStream<MediaSessionEvent>` (`.stateChanged`,
`.reconnecting`, `.reconnected`, `.closed`, `.participantJoined/Updated/Left`, `.activitiesChanged`,
`.trackPublished/Unpublished/Muted`, `.trackSubscribed/Unsubscribed`, `.layerChanged`,
`.speakersChanged`, `.listenersChanged`, `.localPublished/Unpublished`, `.e2eeErrors`, `.error`).

Media bots (docs/media-delivery.md S63–S65): `Participant.kind` is `.bot` for a server-side
participant, `Participant.activities` lists what it does with the media (`.recording`,
`.transcribing`, `.translating`, `.assisting`): show both for consent. `setActivities(_:)` replaces
this participant's set (`.recording` and `.transcribing` are for bots: `forbidden` otherwise).
`.music` tracks play in stereo: every receive slot asks for stereo Opus.

Player: `play`, `pause`, `setRendition`, `destroy`; `state`, `sessionId`, `protection`,
`latencyMs`, `renditions`, `rendition`, `avPlayer`; `player.events()` (`.stateChanged`,
`.edgeChanged`, `.renditionChanged`, `.integrityFailed`, `.error`, `.closed`).

```swift
var options = MediaOptions(directoryURL: directoryURL) // BEAM_MEDIA_DIRECTORY_URL, never hard-coded
options.e2ee = E2EEOptions(keyProvider: customerKeyProvider(url: backendKeysURL))
let call = try await Call.join(.provider { _ in try await backend.mediaToken() }, options: options)
Task { for await event in call.events() { if case let .trackSubscribed(track) = event { track.attach(videoView) } } }
try await call.publishCamera()      // VP8 simulcast q/h/f, L1T3
try await call.publishMicrophone()  // same WHIP resource as the camera
try await call.mute(.microphone, true)
await call.leave()
```

## How it works

- **Directory** (8.1): `POST {directory}/v1/media/join` with `client: {sdk: "beam-ios/<semver>",
  platform: "ios"}`; `topology_pending`, `no_capacity`, `rate_limited` retried for `joinTimeout`
  (30 s).
- **Publishing** (8.5): one WHIP resource per group with `Beam-Track-Sources`; camera and
  microphone share one resource (the second fills a reserved slot without renegotiation). The
  token's role and `tracks` are checked before anything is sent. TURN credentials come from the
  node's `GET /v1/rtc/<session>/ice`.
- **Receiving**: one WHEP connection with receive slots (3 video, 8 audio; more by renegotiating
  over `beam.events.v1`), mapped by `slot_assigned`. Publishers keep this connection too, so they
  receive `migrate`.
- **Reconnect** (8.6): ICE disconnected 3 s or failed → ICE restart (`PATCH`, `If-Match: "*"`);
  otherwise a directory re-join excluding the failed node, a new WHEP connection made before the old
  one closes, new WHIP resources with the same tracks; `migrate`/`draining` after a random part of
  `after_ms`; gives up after `reconnectTimeout` (60 s) with `.closed(.connectionFailed)`.
- **Receipts** (11.7, 12.4): when the directory offers a receipt grant, each connection signs its connected
  time and media bytes every 20 s (over the event channel, `POST <resource>/receipt` or the edge's
  `POST /v1/hls/<session>/receipt`), with a key made per call or player and kept in memory. Nothing to do
  in the app.
- **E2EE** (7): SFrame `beam-sframe-v1` (AES_128_GCM_SHA256_128, CryptoKit) through libwebrtc's
  `FrameEncryptorInterface`/`FrameDecryptorInterface`. Only Opus and VP8 are negotiated; VP8 keeps
  its 10/3-byte clear prefix as authenticated metadata. Counters are reserved under a lock (never
  reused); one encryptor per source lives for the whole session, across epochs and reconnects; the
  sender pair of the first key document is kept. Receivers keep a 1,024 replay window per KID and
  bound their state (section 7.5): state only after a frame authenticates, 256 live KIDs per receive
  slot, the least recently used one kept as a tombstone (4,096), `kid_limit` (beacon error
  `sframe_kid_limit`) when the tombstones are full, removed epochs never installed again; new
  epochs are installed at once, senders switch 1 s later, the previous epoch is dropped after 5 s;
  frames without a key are reported recoverable to libwebrtc (it stashes and retries them).
- **The libwebrtc hook**: the binary distribution ships Objective-C headers only, so the
  `BeamWebRTCCrypto` target declares the two C++ interfaces itself (`webrtc_abi.h`) and attaches them
  through `-[RTCRtpSender setFrameEncryptor:]` / `-[RTCRtpReceiver setFrameDecryptor:]`. The
  layout was checked by disassembling the pinned binary (vtable slots, argument passing); re-check
  it whenever the WebRTC pin moves.
- **Playback** (11.3, 12): AVPlayer cannot check segment hashes, so it reads from a loopback proxy
  (`VerifyingHLSProxy`, 127.0.0.1, every URL under a random 128-bit path prefix; other requests are
  refused) that sends the token on the multivariant playlist only, keeps
  each rendition's playback credential (`pc=`), verifies every `beam-segment-manifest/v1` with the
  join's `manifest_keys` (live: its one key, non-decreasing sequence, an init checked with the
  window at a segment that uses it; recording: the key of each packager generation, pages
  `<rendition>/g<g>/manifest.json?page=k` computed from the stitched playlist), checks the SHA-256
  of every init segment, segment and part, refetches mismatches from another edge, fails over
  between edges and re-joins on any playlist `401` (fresh multivariant playlist and credentials) or
  when manifests stop verifying. Edge responses are capped at the size the signed manifest gives.
- **Protected sessions** (12.2): AVPlayer has no EME ClearKey, so the directory answers
  `protected_unsupported` (and the player stops with the same code and reports it in a beacon).
  FairPlay is a later version of the contract.
- **Beacons** (9.7): `beam-media-qoe/v1` every `beacon.interval_ms` (≥ 5 s) with bytes, stalls,
  RTT, jitter, loss, latency, frames, bitrate, rendition, edge switches and error counts.

Screen sharing uses in-app ReplayKit capture (this app's screen, no screen audio); system-wide
capture needs a Broadcast Upload Extension feeding `publishTrack`.

## Build and contract vectors

```bash
cd sdks/swift
swift build                               # macOS build of every target
swift test --filter MediaVectorTests      # contract vector check
xcodebuild -scheme BeamMedia -destination 'generic/platform=iOS' build
```

The vectors in `Tests/BeamMediaTests/Resources/vectors/` are vendored byte for byte from the Beam
media contracts; the check verifies
`SHA256SUMS` first, then the token, SFrame, RFC 9605 and segment-manifest sets. Never edit them:
re-vendor them.

`swift run BeamMediaExample` joins a session from `BEAM_MEDIA_DIRECTORY_URL`, `BEAM_MEDIA_TOKEN` and
(for e2ee) `BEAM_MEDIA_KEYS_URL`, publishes the microphone when allowed and prints events.
