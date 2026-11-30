# Beam media SDK for Android (Kotlin)

Calls, stages and broadcasts on Beam's media network from Android apps: WebRTC (WHIP/WHEP) for
calls and stages, LL-HLS through the Beam CDN for broadcasts and recordings. It implements the
Beam media specification with the same names as the browser SDK (`docs/web-sdk/media.md`) and the
iOS SDK (`sdks/swift`).

Dependencies (all permissive): `io.github.webrtc-sdk:android:150.7871.08` (libwebrtc, BSD-3-Clause,
pinned exactly), Media3 ExoPlayer + HLS 1.11.1 (Apache-2.0), OkHttp 4.12.0 (Apache-2.0),
kotlinx-coroutines 1.10.2 (Apache-2.0), BouncyCastle `bcprov-jdk18on` 1.82 (MIT, Ed25519 on every API
level), androidx annotation-experimental (Apache-2.0). Gradle 8.14.3 (wrapper), AGP 8.13.2,
Kotlin 2.2.21, compileSdk 36, minSdk 24, NDK 27.2.12479018 (pinned) and CMake 3.22.1 for
`libbeam_frame_crypto` (16 KB page aligned).

## API

| Name | Purpose |
| --- | --- |
| `BeamMedia.connect(token, options)` | Joins the directory (`transport: "auto"`): `CallConnection`, `StageConnection` or `PlayerConnection` |
| `Call.join(token, options)` | `interactive` sessions |
| `Stage.join(token, options)`, `stage.promote(token)` | `stage` sessions; promotion keeps the WHEP connection and the participant (same identity) |
| `Player.load(token, options)` | broadcasts and recordings (`mrec_…`) through Media3 ExoPlayer |
| `RemoteTrack` | `attach(sink, width, height)`, `detach()`, `setSize()`, `setLayer()` |
| `customerKeyProvider(url)` / `customerKeyProvider { sessionId, token, knownEpoch -> … }` | E2EE keys from the customer backend |
| `gatewayKeyProvider { … }` | E2EE keys from any `beam-media-keys/v1` source |
| `mlsKeyProvider(group, epochOffset)` | E2EE keys from an MLS group the app runs; Beam epoch = raw MLS epoch + 1 + offset |
| `BeamMediaException` | every failure; `mediaCode` is the contract code, `code` the SDK-wide vocabulary |
| `TokenSource` | `TokenSource.of("bmt1.…")`, or `TokenSource.of { reason -> … }` called again before re-joins after expiry |

Session methods: `publishCamera`, `publishMicrophone`, `publishScreen(permissionResultData)`,
`publishTrack`, `unpublish`, `mute`, `isMuted`, `subscribe`, `unsubscribe`, `setActivities`, `kick`,
`muteParticipant`, `reconnect`, `leave`; properties `state`, `sessionId`, `protection`,
`localParticipant`, `participants`, `remoteParticipants`, `tracks`, `subscribedTracks`,
`activeSpeakers`, `dominantSpeaker`, `listenerCount`, `canPublish`, `localTracks`; `events` is a
`SharedFlow<MediaSessionEvent>` with the browser SDK's events (`StateChanged`, `Reconnecting`,
`Reconnected`, `Closed`, `ParticipantJoined/Updated/Left`, `ActivitiesChanged`, `TrackPublished/Unpublished/Muted`,
`TrackSubscribed/Unsubscribed`, `LayerChanged`, `SpeakersChanged`, `ListenersChanged`,
`LocalPublished/Unpublished`, `E2eeErrors`, `Error`). Player: `play`, `pause`, `setRendition`,
`destroy`, `exoPlayer` (for a `PlayerView`), events `StateChanged`, `EdgeChanged`,
`RenditionChanged`, `IntegrityFailed`, `Error`, `Closed`.

Media bots (docs/media-delivery.md S63–S65): `Participant.kind` is `BOT` for a server-side
participant, `Participant.activities` lists what it does with the media (`RECORDING`,
`TRANSCRIBING`, `TRANSLATING`, `ASSISTING`): show both for consent. `setActivities` replaces this
participant's set (`RECORDING` and `TRANSCRIBING` are for bots: `forbidden` otherwise).
`TrackSource.MUSIC` tracks play in stereo: every receive slot asks for stereo Opus.

```kotlin
val options = MediaOptions(context, directoryUrl, e2ee = E2eeOptions(customerKeyProvider(backendKeysUrl)))
val call = Call.join(TokenSource.of { backend.mediaToken() }, options)
scope.launch { call.events.collect { if (it is MediaSessionEvent.TrackSubscribed) it.track.attach(renderer) } }
call.publishCamera()      // VP8 simulcast q/h/f, L1T3
call.publishMicrophone()  // same WHIP resource as the camera
call.mute(TrackSource.MICROPHONE, true)
call.leave()
```

Renderers are `SurfaceViewRenderer`s initialised with `PeerFactory.eglBase.eglBaseContext`. The app
requests `CAMERA` and `RECORD_AUDIO` at runtime; screen capture needs the MediaProjection permission
Intent and, on Android 10+, a foreground service of type `mediaProjection`.

## How it works

Same behaviour as the iOS SDK (see `sdks/swift/README.md`): directory join with `client.platform:
"android"`, WHIP groups with `Beam-Track-Sources`, a WHEP connection with receive slots and
`beam.events.v1` kept by publishers too, ICE restart then re-join excluding the failed node,
`migrate`, QoE beacons. Differences:

- **Receipts** (11.7, 12.4): when the directory offers a receipt grant, each connection signs its connected
  time and media bytes every 20 s (over the event channel, `POST <resource>/receipt` or the edge's
  `POST /v1/hls/<session>/receipt`), with a key made per call or player and kept in memory. Nothing to do
  in the app.
- **E2EE hook**: `org.webrtc.RtpSender.setFrameEncryptor` / `RtpReceiver.setFrameDecryptor` take a
  native pointer. `src/main/cpp/beam_frame_crypto.cpp` implements libwebrtc's frame crypto
  interfaces (`webrtc_abi.h`, the layout checked against the pinned release) and calls the Kotlin
  `FrameTransformer` for each frame through JNI; SFrame itself runs in Kotlin with `javax.crypto`
  (AES/GCM, HMAC-SHA256 HKDF). WebRTC-SDK's arm64-v8a binary uses Chromium's relative vtables, so
  the library is compiled with `-fexperimental-relative-c++-abi-vtables` on arm64-v8a only (the
  other ABIs use absolute pointers); the source refuses to compile with the wrong setting, and a
  load-time self-check disables E2EE (`e2ee_unsupported`) rather than hand libwebrtc a bad object.
- **Playback**: Media3 reads every HLS object through `VerifyingDataSource`, which applies edge
  failover, credential renewal, manifest verification and SHA-256 checks (section 11.3; recordings:
  each packager generation's key and pages under `<rendition>/g<g>/`, pages computed from the
  stitched playlist).
- **Protected sessions** (12.2): played with EME ClearKey (`C.CLEARKEY_UUID`), the license request
  going to `hls.content_key_url` with the media token.

## Example

`example/` is a minimal app: it joins the call named by a token with the customer key provider,
publishes camera and microphone and renders the first remote video.

```bash
adb shell am start -n network.beam.media.example/.MainActivity \
  --es directory https://<directory host> --es token bmt1.… --es keys https://<backend>/media-keys
```

## Build and contract vectors

```bash
cd sdks/kotlin
./gradlew assembleDebug assembleRelease lint   # JDK 17, Android SDK (platform 36), NDK, CMake 3.22.1
./gradlew testDebugUnitTest --tests '*MediaVectors*'   # contract vector check (JVM unit test)
```

The vectors in `src/test/resources/vectors/media/` are vendored byte for byte from the Beam media
contracts; `MediaVectorsTest`
verifies `SHA256SUMS` first, then the token, SFrame, RFC 9605 and segment-manifest sets.
