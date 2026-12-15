# Capability matrix

What this SDK exposes today, what it does not, and why. Capabilities that are not
ready are **absent from the API** rather than stubbed — a method that throws
`NotImplemented` is worse than no method, because it survives code review and
fails in production.

## Available

| Capability                                          | API                                                                  | Backed by                                                        |
| --------------------------------------------------- | -------------------------------------------------------------------- | ---------------------------------------------------------------- |
| Calls: camera, microphone, screen, simulcast        | `Call.join`, `publishCamera` / `publishMicrophone` / `publishScreen` | Directory join, WHIP to the origin SFU                           |
| Participants, tracks, mute, active speaker          | `call.on(…)`, `mute`, `activeSpeakers`                               | `beam.events.v1` on the WHEP connection                          |
| Subscriptions sized to the tile                     | `subscribe`, `RemoteTrack.attach`                                    | Event-channel `subscribe` with the rendered size                 |
| Stages: listen, promotion                           | `Stage.join`, `promote`                                              | Relays near the listener; WHIP after promotion                   |
| Auto reconnect, ICE restart, trickle ICE, migration | automatic, `reconnect()`                                             | WHIP/WHEP `PATCH`, directory re-join                             |
| End-to-end encryption                               | `e2ee: { keyProvider }`                                              | SFrame in a worker (RTCRtpScriptTransform or insertable streams) |
| E2EE keys from the customer backend                 | `customerKeyProvider`                                                | `beam-media-keys/v1` from your key URL                           |
| E2EE keys for room members                          | `memberMediaAccess`, `gatewayKeyProvider`                            | Web Agent `media.access` / `media.keys`                          |
| Broadcast and recording playback                    | `Player.load`                                                        | hls.js with the Beam loader, Beam CDN edges                      |
| Edge steering and failover                          | automatic                                                            | Directory ranking, `exclude_node_ids`                            |
| Segment integrity                                   | automatic                                                            | Packager-signed segment manifests                                |
| Protected broadcasts                                | automatic in `Player`                                                | EME ClearKey, CMAF cbcs                                          |
| App intro and outro around a recording              | `intro`, `outro` in `Player.load`                                    | Composed media playlists; clips fetched from the app             |
| End-to-end encrypted recordings                     | `E2eeRecordingPlayer.load`, `exportTrack`                            | Stored SFrame frames, keys sealed to your recording key          |
| Sealing keys for a recorded E2EE session            | publishers, to the key pinned or approved in `e2ee.recording`        | HPKE to the recording key, `POST /v1/media/recording-keys`       |
| QoE beacons                                         | automatic                                                            | `beam-media-qoe/v1`                                              |
| Create, watch, cancel transfers                     | `beam.transfers.*`                                                   | `@beam-network/sdk` in your broker                               |
| Camera, microphone, screen capture                  | `beam.media.*`, `camera()`, `screen()`                               | `getUserMedia` / `getDisplayMedia`                               |

Browser support for E2EE: `RTCRtpScriptTransform` (Safari 15.4+, Firefox 117+,
recent Chrome) or Chrome's encoded insertable streams; `e2eeSupport()` reports
which. End-to-end encrypted recordings play with WebCodecs (`VideoDecoder`,
`AudioDecoder`); `e2eeRecordingSupport()` reports it. Protected broadcasts need EME ClearKey with cbcs: not Safari or iOS
(`protected_unsupported`; FairPlay is a later contract version). The broker
`beam.rooms` / `beam.broadcast` client was removed (its `/sfu/participants`
route no longer exists), and so were the broker's `/rooms` routes and the
`rooms:*` / `broadcast:*` token scopes: media sessions use media tokens your
backend signs. See [media.md](media.md).

### Not available yet

| Capability                                                                        | Why                                                                                                                                                                                                                                                                          |
| --------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| MLS group membership in the browser (`mlsKeyProvider` with a shipped MLS library) | The agents' keys are RFC 9420 exports (OpenMLS or mls-rs in WASM could derive them), but the browser's membership flow in the room group is not defined by the media contracts; `mlsKeyProvider` is the plug-in interface, member browsers use the Web Agent's key documents |
| FairPlay (protected playback on Apple platforms)                                  | Not in the v1 contract                                                                                                                                                                                                                                                       |
| SVC (VP9/AV1) and H.264 in E2EE sessions                                          | Not in the v1 contract (VP8 simulcast and Opus only)                                                                                                                                                                                                                         |

## Standalone Web Agent integration

The separate `WebAgent` export talks to a standalone Web Agent, a normal Beam
agent that the browser drives over an authenticated WebSocket. It uses that
instance's identity and grants; it does not add room administration or change
the existing `Beam` broker client. See [the Web Agent guide](web-agent.md).

| Capability                               | `WebAgent` API                                              | Notes                                            |
| ---------------------------------------- | ----------------------------------------------------------- | ------------------------------------------------ |
| Join and leave an existing room          | `joinRoom` / `leaveRoom`                                    | Leave is agent-wide: it affects every browser    |
| Channel discovery                        | `listChannels` / `getChannel`                               | Only channels the instance may see               |
| Message channels                         | `subscribe(scope, "message")` / `publishMessage`            | Delivery counts; no replay or cursor             |
| Stream channels (byte streams)           | `subscribe(scope, "stream")` / `openStream`                 | Ordered bytes, 1 MiB credit window, explicit end |
| Media channels                           | `subscribe(scope, "media")` / `publishMedia` / `watchMedia` | WebRTC to the Web Agent                          |
| Room/channel creation, members, grants   | —                                                           | Absent: administration stays outside this client |
| Datagram, request-reply, object channels | —                                                           | Absent: the Web Agent API does not offer them    |

The browser-MLS restriction below still applies to direct browser access. For
`WebAgent`, MLS lives in the server-side agent: the Web Agent decrypts room
messages and stream bytes and passes plaintext to the browser over the
authenticated TLS WebSocket, and media flows between the browser and the Web
Agent over WebRTC (DTLS-SRTP). This is not browser end-to-end encryption: the
Web Agent instance, and whoever operates it, sees the plaintext.

## Not available

### `beam.streams` — room data channels

**Blocked on end-to-end encryption the browser cannot participate in.** (On the
broker `Beam` client. The `WebAgent` client above reaches message and stream
channels through a server-side agent.)

BTR channels carry `message`, `stream`, `datagram`, `request-reply`, and `object`
payloads, and every protected channel is an RFC 9420 **MLS group**. Only
authenticated Beam agents hold MLS credentials, leaf private keys, ratchet state,
and exporter secrets. The coordinator's `mls-deliveries` endpoint is a mailbox for
opaque ciphertext — it can be long-polled from a browser, but nothing there can be
decrypted without an MLS implementation and a credential the browser has no way
to obtain.

To unblock: either a browser MLS stack plus an enrollment path that yields real
MLS credentials, or a server-side channel bridge that terminates MLS in the
broker and re-encrypts to the browser over TLS. The second is far simpler and
weakens the guarantee — the broker would see plaintext — so it is a product
decision, not just an engineering one.

On the broker client, room _media_ works and room _data channels_ do not. That distinction is
the whole reason `beam.streams` is missing rather than half-present.

### `beam.tunnels` — private resource exposure

**Blocked on the browser not being able to be an agent.**

A tunnel exposes a private resource — a local file, an HTTP service, a TCP port —
by running an agent process on the machine that holds it. That agent dials out,
maintains a yamux-over-TLS or QUIC session, and serves the resource. A browser
tab cannot do any of that, and should not.

A browser _can_ consume the resulting public URL, but that is an ordinary HTTPS
fetch and needs no SDK support.

To unblock: nothing, for the publishing side. If tunnel _management_ from a
dashboard is wanted — list, create, revoke — that is a control-plane API and
would fit the existing broker pattern.

## Deliberate API departures

The brief sketched an API. Where this SDK differs, it is on purpose.

**`apiKey` → `clientKey` / `tokenEndpoint` / `getToken`.** The example
constructor took an `apiKey`. Accepting one would mean shipping a
credit-spending credential to every visitor. This is the single most important
change in the design.

**No `beam.streams.create({ roomId })`.** In the sketch this created a stream in a
room — which is what publishing into a `Call` or `Stage` already does. A separate
`streams` namespace would either duplicate rooms or imply the MLS channels above
work, and neither is honest.

**Typed events per object, not `on(string, any)`.** `session.on` and
`transfer.on` have distinct, exhaustive event maps, so a typo is a compile error
and payloads are inferred.

**Namespaced event names.** `participant.joined`, not `joined`, so the vocabulary
can grow without collisions.

## Beam internals the SDK never exposes

Not incidental — an explicit boundary. None of these appear in any type, event, or
error the SDK produces:

orchestrators · workers · validators · relays · relay ids · tunnels · tunnel ids ·
leases · plans · plan versions · assignments · assignment tokens · epochs ·
authorization epochs · key epochs · PRISM · shards · NATS subjects · JetStream ·
metagraph · netuid · hotkeys · workload ids · flow ids · path ids · attempt ids ·
federation edges

The browser package maps control-plane responses onto its own types. The media
API is the one place where contract-level terms appear because the frozen media
contract defines them for customers: key epochs in `beam-media-keys/v1`
documents, and CDN edges (by region and rank, never by node or Worker id). If a future capability
needs one of them in the browser, it gets an SDK-level name and an SDK-level type
first.
