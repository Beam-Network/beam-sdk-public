# Media: calls, stages and broadcasts

`@beam-network/web-sdk/media` connects browsers straight to Beam's media nodes
(Worker nodes run by miners): WebRTC (WHIP/WHEP) for calls and stages, LL-HLS
through the Beam CDN for broadcasts and recordings, and the stored SFrame frames of
end-to-end encrypted recordings. The contract it implements
is the Beam media specification (frozen for the media-streaming project);
section numbers below refer to it.

```ts
import { Call, Stage, connect, customerKeyProvider } from "@beam-network/web-sdk/media";
import { E2eeRecordingPlayer, Player } from "@beam-network/web-sdk/player";
import Hls from "hls.js"; // only for Player (and clips around an E2EE recording)
```

The same names are exported from the package root and from the script-tag
build (`Beam.Call`, `Beam.connect`, …).

## How it fits together

```
your backend ── Media API (API key) ──► Beam: sessions, signing keys, webhooks
     │ signs media tokens (Ed25519, beam-media-token/v1)
     ▼
browser SDK ── POST /v1/media/join ──► directory ──► ranked nodes
browser SDK ── WHIP / WHEP ──► SFU or relay        (Call, Stage)
browser SDK ── HLS ──► edges of the Beam CDN       (Player)
browser SDK ── GET /v1/rec/ ──► edges of the Beam CDN  (E2eeRecordingPlayer)
```

1. Your backend creates a media session (`POST /v1/media/sessions`) with its API
   key, and registers an Ed25519 public key on the project once.
2. For each user it signs a short-lived **media token** (`bmt1.…`) naming the
   session, the user's identity and role (`subscribe`, `publish`, `admin`). The
   server SDKs mint them; the browser never holds a Beam API key.
3. The browser passes the token to `connect` / `Call.join` / `Stage.join` /
   `Player.load` with the **directory URL** of your Beam environment
   (`BEAM_MEDIA_DIRECTORY_URL`; never hard-coded in the SDK).

Pass the token as a function whenever a session may outlive it: the SDK calls it
again before re-joining after the current one expired.

```ts
const token = async ({ reason }) => (await fetch(`/api/media-token?reason=${reason}`)).text();
```

## API names

These names are the cross-SDK surface; the mobile (`sdks/swift`, `sdks/kotlin`)
and server SDKs mirror them.

| Name                      | Kind     | Purpose                                                                                                                   |
| ------------------------- | -------- | ------------------------------------------------------------------------------------------------------------------------- |
| `connect(token, options)` | function | Joins the directory (`transport: "auto"`) and returns a `Call`, `Stage`, `Player` or `E2eeRecordingPlayer` by the session |
| `Call`                    | class    | `interactive` sessions: `Call.join(token, options)`                                                                       |
| `Stage`                   | class    | `stage` sessions: `Stage.join(token, options)`, `promote(token)`                                                          |
| `Player`                  | class    | `broadcast` sessions and recordings (`mrec_…`): `Player.load(token, options)`                                             |
| `E2eeRecordingPlayer`     | class    | End-to-end encrypted recordings (`mrec_…` of an `e2ee` session): `E2eeRecordingPlayer.load(token, options)`               |
| `e2eeRecordingSupport`    | function | Whether this browser can play end-to-end encrypted recordings (WebCodecs)                                                 |
| `RemoteTrack`             | class    | A subscribed remote track: `attach(element)`, `detach()`, `setSize()`, `setLayer()`                                       |
| `customerKeyProvider`     | function | E2EE keys from your backend (`key_provider: "customer"`)                                                                  |
| `gatewayKeyProvider`      | function | E2EE keys from any `beam-media-keys/v1` source, Web Agent for room members (`"mls"`)                                      |
| `mlsKeyProvider`          | function | E2EE keys from a browser MLS group (plug-in interface, see below)                                                         |
| `memberMediaAccess`       | function | Room members: token, directory and keys from the member's Web Agent                                                       |
| `BeamMediaError`          | class    | Every media failure; `mediaCode` is the contract's code                                                                   |
| `TokenSource`             | type     | A token string, or a function returning one                                                                               |

Session methods (`Call` and `Stage`): `publishCamera`, `publishMicrophone`,
`publishScreen`, `publishTrack`, `publishMusic`, `unpublish`, `mute`, `isMuted`,
`subscribe`, `unsubscribe`, `setActivities`, `kick`, `muteParticipant`,
`reconnect`, `leave`. Properties:
`state`, `sessionId`, `protection`, `localParticipant`, `participants`,
`remoteParticipants`, `tracks`, `subscribedTracks`, `activeSpeakers`,
`dominantSpeaker`, `listenerCount`, `canPublish`, `localTracks`.

Player methods: `play`, `pause`, `setRendition`, `goLive`, `seekTo`, `destroy`.
Properties: `state`, `sessionId`, `protection`, `latencyMs`, `live`,
`renditions`, `rendition`, `video`.

E2eeRecordingPlayer methods: `play`, `pause`, `seekTo`, `exportTrack`, `destroy`.
Properties: `state`, `recordingId`, `edge`, `duration`, `currentTime`, `volume`,
`muted`, `tracks`, `decryptFailures`. Its events are the Player's
`state.changed`, `edge.changed`, `integrity.failed`, `error` and `closed`, and
`time.changed` (`{ positionS }`, at most four times a second while the
position moves, and after a seek).

Events (`on`, `once`, `off`, each returning an unsubscribe function):

| Session event                                           | Payload                                                                                                                                            |
| ------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- |
| `state.changed`                                         | `{ state }`: `connecting`, `connected`, `reconnecting`, `closed`                                                                                   |
| `reconnecting` / `reconnected`                          | `{ reason }` / `{ migrated }`                                                                                                                      |
| `closed`                                                | `{ reason, error? }`: `left`, `kicked`, `replaced`, `token_revoked`, `token_expired`, `session_ended`, `connection_failed`, `page_hidden`, `error` |
| `participant.joined` / `participant.updated`            | `Participant`                                                                                                                                      |
| `participant.left`                                      | `{ participant, reason }`                                                                                                                          |
| `activities.changed`                                    | `{ participant, activities, previous }`: a participant's activities changed (also on join with some)                                               |
| `track.published` / `track.unpublished` / `track.muted` | `TrackInfo`                                                                                                                                        |
| `track.subscribed` / `track.unsubscribed`               | `RemoteTrack`                                                                                                                                      |
| `layer.changed`                                         | `{ trackId, spatial, temporal, reason }`                                                                                                           |
| `speakers.changed`                                      | `{ speakers, dominantId }`                                                                                                                         |
| `listeners.changed`                                     | `{ count }`                                                                                                                                        |
| `local.published` / `local.unpublished`                 | `{ source, track? }`                                                                                                                               |
| `e2ee.errors`                                           | frames dropped since the last report, by reason                                                                                                    |
| `e2ee.recording_key_refused`                            | `{ sessionId, publicKey, recordingKeyId, reason }`: no key epoch is sealed to a recording key the page did not pin or approve (`e2ee.recording`)   |
| `error`                                                 | `BeamMediaError`                                                                                                                                   |

| Player event        | Payload                                                                              |
| ------------------- | ------------------------------------------------------------------------------------ |
| `state.changed`     | `{ state }`: `loading`, `playing`, `paused`, `buffering`, `ended`, `error`, `closed` |
| `edge.changed`      | `{ region, rank }`                                                                   |
| `rendition.changed` | `{ renditionId, bitrateBps, height }`                                                |
| `integrity.failed`  | `{ code, uri }` (the object is fetched again from another edge)                      |
| `live.changed`      | `{ following, behindS, window }` (live only, see "Live DVR and follow-live")         |
| `error` / `closed`  | `BeamMediaError` / `{ reason }`                                                      |

## Bots, activities and music

A bot is a server-side participant (a note-taker, a voice agent, a music bot)
joining with a token whose `kind` claim is `bot` (docs/media-delivery.md S63).
Every `Participant` carries `kind` (`human` or `bot`) and `activities`, what it
does with the media (S65): `recording`, `transcribing`, `translating`,
`assisting`. Show both, for consent:

```ts
call.on("activities.changed", ({ participant, activities }) => badges.set(participant.id, activities));
const bots = call.participants.filter((participant) => participant.kind === "bot");
await call.setActivities(["translating"]); // replaces the set; [] clears it
```

`recording` and `transcribing` are for bots only: the node refuses them for
anyone else (`mediaCode` `forbidden`). A subscribe-only bot is announced to
everyone, never counted as a silent listener.

`publishMusic(track, { maxBitrateBps })` publishes the `music` source (S64):
stereo Opus without DTX, 128 kbit/s by default, never an active speaker. Use a
stereo track without voice processing (a file or a Web Audio graph). Every
receive slot asks for stereo, so received music plays in stereo.

## Calls

```ts
const call = await Call.join(token, {
  directoryUrl,
  e2ee: { keyProvider: customerKeyProvider({ url: "/api/media-keys" }) },
});
call.on("track.subscribed", (track) => tiles.append(track.attach()));
call.on("speakers.changed", ({ dominantId }) => highlight(dominantId));
await call.publishCamera(); // VP8 simulcast q/h/f
await call.publishMicrophone();
await call.publishScreen(); // screen + its audio, one WHIP resource
await call.mute("microphone", true);
await call.leave();
```

- **Publishing** (section 8.5): one WHIP resource per group: camera +
  microphone, screen + screen audio, or a custom track. Camera and microphone
  share one resource; publishing the second one later swaps a reserved slot
  instead of reconnecting. The publish and unpublish calls of a group run in
  call order, so they may overlap:
  `await Promise.all([call.publishCamera(), call.publishMicrophone()])`
  publishes both. Video is simulcast (`q`, `h`, `f`, L1T3 for VP8).
  `Beam-Track-Sources` maps each media section to its source; the token's
  `tracks` claim is enforced before anything is sent.
- **Receiving**: one WHEP connection per participant with receive slots (3
  video, 8 audio by default, more added on demand by renegotiating over the
  event channel). `autoSubscribe` (`all`, `audio`, `none`) decides what arrives
  without asking; `subscribe(trackId, { size })` receives a track explicitly.
- **Tiles**: `RemoteTrack.attach(video)` watches the element's size (times
  `devicePixelRatio`) and asks the node for the layer that fits; while the tile
  is off screen it asks for the lowest layer.
- **Participants**: one participant per identity (S21). Listeners (subscribe-only)
  are counted in `listenerCount`, not announced. A second tab with the same
  identity replaces the first, which closes with `replaced`.
- **Moderation** with an `admin` token: `kick(participantId)`,
  `muteParticipant(participantId, trackId?)`.

## Stages

```ts
const stage = await Stage.join(listenerToken, { directoryUrl });
stage.on("listeners.changed", ({ count }) => render(count));
// Your backend signs a publish token for the SAME identity:
await stage.promote(await api.speakerToken(stageId));
await stage.publishMicrophone();
```

`promote` keeps the WHEP connection and the participant; it re-joins the
directory with the new token to get the origin's WHIP endpoint. Listeners are
served by relays near them (section 8.7).

## Reconnection

Automatic, in this order (sections 8.4, 8.6):

1. ICE disconnected for 3 s, or failed: **ICE restart** with `PATCH`
   (`If-Match: "*"`), same token, same node. Candidates gathered for the restart
   go in that `PATCH`, later ones trickle only after its answer (S58). A
   connection still establishing (ICE `new` or `checking`) is waited for, never
   restarted.
2. Otherwise a new **directory join** excluding the failed node
   (`exclude_node_ids`, with measured `rtt_hints`), a new WHEP connection made
   before the old one closes, and new WHIP resources carrying the same local
   tracks. Subscriptions are restored by identity and source. An exclusion
   names the failed placement: it carries the topology epoch the node failed in
   (`exclude_epoch`, S56), so a node Core re-placed on another Worker under the
   same id (the only SFU of a call) is offered again once the epoch moves. The
   node is excluded only when the WHEP connection to it failed: a WHIP
   connection failing while the WHEP one is healthy does not exclude it. A
   recovery asked for by connections that a re-join has since replaced is
   dropped. Excluded nodes get a second chance every third attempt, or after
   2.5 s (a third of `reconnectTimeoutMs` when that is shorter), so a node
   restarted in place, which keeps its epoch, is joined again as soon as it is
   back. Every participant has a new `id` there: `participant.updated` carries
   it, so key a UI by `identity`, not by `id`.
3. `migrate` from the node: the same after a random part of `after_ms`;
   `connection_closed: draining` likewise. Publishers keep their WHEP event
   connection, so they get `migrate` too.
4. Gives up after `reconnectTimeoutMs` (60 s) with `closed: connection_failed`.
   Token and session errors (`token_revoked`, `session_ended`, …) close at once.
5. On `pagehide` the session leaves the node (its `DELETE`s go out at once, as
   keepalive requests): `closed: left` for a closed page, `closed: page_hidden`
   for a page kept in the back/forward cache (`persisted`): join again on
   `pageshow`.

Candidates trickle with `PATCH` (`application/trickle-ice-sdpfrag`) after a
250 ms gathering window. Node ICE servers come from
`GET /v1/rtc/<session_id>/ice` (TURN credentials of the node's operator).

## End-to-end encryption

Sessions with `protection.mode: "e2ee"` carry SFrame (`beam-sframe-v1`,
RFC 9605, AES-128-GCM) frames that the SFU forwards without reading (section 7).

- Encryption runs in a worker through `RTCRtpScriptTransform` (Safari, Firefox,
  recent Chrome) or Chrome's encoded insertable streams. `e2eeSupport()` tells
  which. The worker starts from a blob URL; with a strict Content Security
  Policy serve `dist/media/sframe-worker.js` and pass `e2ee: { keyProvider,
workerUrl }`.
- Only Opus and VP8 are negotiated in E2EE sessions; VP8 keeps its 10/3-byte
  clear prefix as authenticated metadata.
- Key schedule (7.5): receivers install a new epoch at once, senders switch
  1 s later, the previous epoch is dropped 5 s after the new one; frames
  without a key wait up to 1 s. Replay windows of 1,024 per KID.
- Receiver lifetime (7.5, S40): receive state belongs to the session's key
  context (the SFrame worker of the session), not to a connection: one receiver
  per codec is shared by every inbound track, the ones created after a
  reconnect included, so a frame received before a reconnect is refused as a
  replay after it. Only a new session starts new receivers.
- Bounded receivers (7.5): each receiver keeps
  state for a KID only after one of its frames authenticates, at most 256 live
  KIDs (the least recently used one becomes a tombstone that refuses its old
  counters, up to 4,096), and never reinstalls a removed epoch. A frame refused
  because the tombstones are full counts as `sframe_kid_limit`.
- Sender identity (7.3): the `(sender_index, sender_slot)` of the **first**
  key document is kept for the life of the encryptors, across epochs and
  reconnects (the worker keeps its counters, so a (KID, CTR) is never reused).

### Recorded sessions

An `e2ee` session created with `recording: { enabled: true, public_key }` is
recorded as stored SFrame frames (section 9.14, S85): `public_key` is your
X25519 **recording key**, whose private key only you hold. A publisher's join
then carries `recording_key`.

The join response comes from Beam, so a key in it proves nothing about who
holds the private key: whoever can add `recording_key` to a join (Beam Core,
the directory, or the server that created the session) would receive every
publisher's base keys. The SDK therefore seals only to a recording key the page
pinned or approved, with `e2ee.recording`:

```ts
const call = await Call.join(token, {
  directoryUrl,
  e2ee: {
    keyProvider,
    recording: {
      // The key the page knows on its own: 32 bytes or B64URL, as `public_key`.
      expectedKey: recordingPublicKey,
      // Or (or also) decide on the key the join offers; called once per key.
      // approve: ({ sessionId, publicKey, recordingKeyId }) => trusted.has(publicKey),
      onRefused: ({ reason }) => showRecordingWarning(reason),
    },
  },
});
```

- `expectedKey` (`Uint8Array` or B64URL, the encoding of `public_key`): the
  SDK seals to that key only; any other key is refused (`mismatch`).
- `approve(key)`: returns `true` (or a promise of it) to seal to `key`
  (`{ sessionId, publicKey, recordingKeyId }`); `false`, a rejection or a throw
  refuses it (`rejected`). The join waits for it; it is asked once per key.
  With both, both must agree.
- Neither (the default): no key is sealed (`not_configured`), and the
  publisher's media cannot be played from the recording.
- A refused key is logged at `warn` (its `recording_key_id`, never the key)
  and reported once per key to `onRefused` and the session event
  `e2ee.recording_key_refused` (`{ sessionId, publicKey, recordingKeyId,
reason }`, `reason` one of `not_configured`, `mismatch`, `rejected`,
  `invalid`: a `recording_key_id` that is not the key's). The first join is
  decided before `join` resolves: only `onRefused` sees it.
- The same check runs for every join that can start sealing: the first join,
  a re-join, and a stage listener's promotion (its publish join is the first
  to carry `recording_key`). Once sealing, a session keeps the key it was
  allowed. `memberMediaAccess(agent, subscription, { recording })` passes
  `recording` on for room members.

To a key the page pinned or approved, the SDK:

- seals each key epoch's 16-byte base key to the recording key once, when it
  installs the epoch, with HPKE (X25519, HKDF-SHA256, AES-128-GCM;
  `info = "beam-media-recording-key/v1"`, `aad` = session id ‖ 0x00 ‖
  uint64be(epoch) ‖ the 8 bytes of `recording_key_id`). It works the same with
  every key provider;
- posts `{session_id, epoch, recording_key_id, enc, ciphertext}` to the join's
  `recording_key.url` (the Media API's `/v1/media/recording-keys`) with the
  media token as `Bearer`. A `429` waits
  for its `Retry-After` (else the backoff); a `5xx` or a network failure is retried after 1 s, doubling
  up to 30 s, 8 attempts in all; any other `4xx` is final and logged. Posting
  never holds media back.

Joins without `recording_key`, and joins whose key was refused, post nothing. Viewers play the recording with
`E2eeRecordingPlayer` (see "End-to-end encrypted recordings").

### Key providers

| Session `key_provider`     | Provider                                                          | Source of the `beam-media-keys/v1` document                                                                                                                                      |
| -------------------------- | ----------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `customer`                 | `customerKeyProvider({ url })` or `({ fetchKeys })`               | Your backend. The SDK `POST`s `{"session_id", "known_epoch"}` with `Authorization: Bearer <media token>`; it re-fetches at `refresh_after_ms` and after every `participant.left` |
| `mls` (member browser)     | `gatewayKeyProvider({ fetchKeys })`, wired by `memberMediaAccess` | The member's Web Agent (`media.access`, then `media.keys`), or any other source of the document (Studio link)                                                                    |
| `mls` (browser MLS member) | `mlsKeyProvider({ group, epochOffset })`                          | A local MLS group: `MLS-Exporter("SFrame 1.0 Base Key", "", 16)`                                                                                                                 |

Customer backends derive base keys with
`HKDF-SHA256(salt "beam-sframe-v1 customer key", master, session || 0x00 || uint64be(epoch), 16)`
and hand out sender pairs from a per-session counter; the server SDKs ship the
helper, and `examples/browser-media/backend.mjs` shows it in Node.

**MLS in the browser.** The SDK ships no MLS library. The room agents' SFrame
base keys are plain RFC 9420 exports, so an RFC 9420 library compiled to WASM
(OpenMLS, MIT; mls-rs, Apache-2.0/MIT) holding the same group epoch derives the
same keys. What is missing is the browser's membership in the room group
(credential, Welcome and commits delivered through the Web Agent), which the
media contracts do not define. `mlsKeyProvider` is the plug-in point for it:
implement `MlsGroupKeySource` over such a library and pass the group's
`epochOffset`: the SFrame epoch is Beam's key epoch
(`raw MLS epoch + 1 + group offset`, the channel authorization epoch), not the
raw MLS epoch. Member browsers today use `memberMediaAccess`.

## Room members (Web Agent)

```ts
const subscription = await agent.subscribe({ roomId, channelId }, "media");
const access = await memberMediaAccess(agent, subscription, { role: "publish", clientId: deviceId });
const session = await connect(access.token, { directoryUrl: access.directoryUrl, ...access.options });
```

The Web Agent mints the member token with its own room credentials and, on an
E2EE (MLS) channel, hands over the key document with a sender slot of this
browser's own (section 9.8). The token's identity is
`member:<member_id>/b-<clientId>`, or `member:<member_id>/b-<subscription>`
without a `clientId`. Pass a stable per-device `clientId` (`[a-z0-9-]{1,32}`,
kept across page loads, for example in `localStorage`): a reload then replaces
its previous connection instead of leaving a ghost participant, and two
browsers of one member never replace each other. `clientId` requires a Web Agent
advertising `room-media-direct/v1`; older agents refuse the field. Media goes browser to Worker; the Web Agent stays
out of the media path.

## Broadcasts and recordings

```ts
const player = await Player.load(token, { directoryUrl, video, hls: Hls });
player.on("edge.changed", ({ region }) => console.info("now served from", region));
player.setRendition("720p"); // or "auto"
```

### Live DVR and follow-live

A live player **follows the live edge** at hls.js's target latency. With
`liveCatchUp: "auto"` (default) it catches up after a stall at 1.1× (from 1 s
behind the target until 0.25 s from it, never in steady playback), and hls.js
jumps back to live after a long stall. `liveCatchUp: "off"` never changes the
playback rate (a `maxLiveSyncPlaybackRate` in `hlsConfig` is forced to 1; under
`"auto"` it applies only while following).

- A seek that lands more than `max(3 s, 2 × target latency)` behind the live
  edge (never beyond hls.js's latency limit), **stops following**: no
  catch-up and no jump to live; playback stays at the chosen delay inside the
  DVR window. Seeks toward live (hls.js's own gap skips included) never stop
  following. A seek landing within the threshold follows again.
- **Pauses.** The player never follows while paused (except right after
  `goLive()`). A viewer's pause (`player.pause()`, or a pause while a user
  gesture is active, such as native controls) resumes at the paused frame,
  not following. A pause the browser makes (a hidden page, muted autoplay
  paused offscreen, no user gesture) follows live again on the next play. A
  seek near the edge while paused also follows on the next play. Limits:
  browsers without `navigator.userActivation` count every pause on a visible
  page as the viewer's; an application's own `video.pause()` counts as the
  viewer's only within a user gesture; `player.pause()` on a hidden page
  counts as the browser's.
- `goLive()` seeks to the live sync position, follows again and resumes a
  paused player.
- `seekTo(positionS)` clamps into `live.window`, its top at the live sync
  position (a recording: its range). It does nothing before the window is
  known.
- QoE beacons report `latency_ms: null` while not following: watching behind
  live is not delivery latency.
- `player.live` is `{ following, behindS, window }`: `window` is the seekable
  DVR range in media time (`{ startS, endS }`, from the playing playlist, else
  the element's `seekable` range; null until known) and `behindS` the distance
  from its end. `live.changed` fires when `following` flips, when the window
  first becomes known, and at most once a second while `behindS` moves by
  0.5 s or more. Recordings: `live` is null and `goLive()` does nothing.
- After a fatal network error the player re-joins and starts a new hls.js
  instance (its own media timeline). A viewer watching behind live is brought
  back once it can play: a paused viewer to the paused frame, a playing one at
  the same delay. The position is carried by media sequence number (Beam
  playlists carry no `PROGRAM-DATE-TIME`), else as the delay from hls.js's
  estimated live edge (`edge + age`). A seek under a user gesture before then
  cancels it.

hls.js is an optional peer dependency: pass its constructor as `hls`, or load
its script tag (`window.Hls`). A recording plays with a token whose `session`
is the recording id (`mrec_…`).

The Beam loader handles every request hls.js makes:

- **Steering and failover** (8.2, D7): requests go to the best-ranked edge of
  the join response; on a network error, a timeout or a 5xx the same request
  goes to the next edge, then the player re-joins the directory excluding the
  failed edges. The player also re-joins at the join's expiry to follow the
  ranking, without interrupting playback.
- **Integrity** (11.3): every init segment, segment and part is hashed and
  compared with a `beam-segment-manifest/v1` signed by the packager, verified
  with `verifySegmentManifest` against the join's `manifest_keys` (live: the
  join's one key, windowed manifests with a non-decreasing sequence, an init
  segment checked with the window at a segment that uses it; recording: the
  stitched playlist's objects under `<rendition>/g<g>/` are checked with
  generation `g`'s key and page `g<g>/manifest.json?page=k`, the page computed
  from the playlist, bound to the live session and that generation's packager).
  Init segments are named after their content (`init_<16 hex>.mp4`).
  A mismatching object is reported (`integrity.failed`, beacon
  `segment_hash_mismatch`) and fetched from another edge. A manifest that stops
  verifying makes the player re-join for new `manifest_keys` first.
- **Tokens and playback credentials** (12.1): the media token goes only on the
  multivariant playlist (`?token=`); media playlists carry the edge's playback
  credential (`pc=`), valid on every edge for 24 h, so playback outlives the
  token. A `401` on a media playlist renews the credential with a fresh token.
- **Protected sessions** (12.2): CMAF `cbcs` with EME ClearKey. The license
  request goes to `hls.content_key_url` (or `contentKeyUrl`) with the media
  token. Browsers without ClearKey for cbcs get `protected_unsupported`
  (also reported in a beacon); `protectedPlaybackSupported()` checks ahead.

### Intro and outro clips

A recording can play between the app's own clips, for example branded opening
and closing slides, as real video on one timeline:

```ts
const player = await Player.load(recordingToken, {
  directoryUrl,
  video,
  hls: Hls,
  intro: { video: "/clips/intro/video.m3u8", audio: "/clips/intro/audio.m3u8" },
  outro: { video: "/clips/outro/video.m3u8", audio: "/clips/outro/audio.m3u8" },
});
```

- A clip is two VOD fMP4 HLS media playlists from one encode: video and
  audio, each an `EXT-X-MAP`, its segments and `EXT-X-ENDLIST`. Both last the same
  (within 0.25 s) and have the same discontinuities. Encode them with the
  recording's codecs (the `CODECS` of its multivariant playlist). Clips with
  `EXT-X-KEY` or `EXT-X-BYTERANGE` are refused.
- The player loads the clip playlists before playback. `Player.load` rejects
  with `invalid_request` when one is missing or malformed, and for a live
  session. Relative URLs resolve against the page; clips on another origin need
  CORS.
- Every media playlist of the recording plays as intro, `EXT-X-DISCONTINUITY`,
  the recording, `EXT-X-DISCONTINUITY`, outro. Its video renditions get the clips'
  video, its audio renditions their audio. The seek bar, `currentTime`,
  `video.duration` and `seekTo` cover the whole timeline.
- Clip objects are the app's content and are trusted as such. The player
  fetches them straight from their URLs: no edge steering, no media token or
  playback credential, no manifest check, no delivery receipt. Beam's objects
  keep every check above; the verifier reads Beam's own playlists, never the
  composed ones.

### End-to-end encrypted recordings

A recorded `e2ee` session is stored as its SFrame frames, never decrypted, with
a timeline of participants and tracks by identity (section 9.14). Workers and
Beam hold ciphertext only; the browser decrypts with the recording key's
private key and draws the call on a canvas:

```ts
import { E2eeRecordingPlayer, e2eeRecordingSupport } from "@beam-network/web-sdk/player";

if (!e2eeRecordingSupport()) showUnsupported();
const player = await E2eeRecordingPlayer.load(recordingToken, {
  directoryUrl,
  canvas, // an HTMLCanvasElement; the player sets it to 1280 × 720 (`width`, `height`)
  unseal: (sealed) =>
    fetch("/api/recording-key", { method: "POST", body: JSON.stringify(sealed) })
      .then((response) => (response.ok ? response.arrayBuffer() : null))
      .then((key) => key && new Uint8Array(key)),
  nameOf: (identity) => people.get(identity)?.displayName,
});
player.on("time.changed", ({ positionS }) => seekBar.update(positionS, player.duration));
seekBar.onseek = (positionS) => player.seekTo(positionS);
```

- **Token and join.** The viewer's token names the recording (`mrec_…`), as for
  `Player`. `E2eeRecordingPlayer.load` joins with `transport: "record"`;
  `connect` returns an `E2eeRecordingPlayer` for such a token when given
  `canvas` and a key option, and `Player.load` refuses one (`invalid_request`).
- **Keys.** Give the private key as `privateKey` (32 bytes, or base64url), or
  an `unseal` function that receives
  `{ session_id, epoch, recording_key_id, enc, ciphertext }` and returns the
  16-byte base key, or null when it cannot open it. `unseal` keeps the private
  key off the page: your backend checks the viewer and opens the entry. A
  `privateKey` that is not the recording's (its `recording_key_id` differs) is
  refused at load. Each epoch may hold up to four entries from different
  publishers; the player tries each and keeps the key whose frames
  authenticate, so one faulty or hostile publisher cannot spoil an epoch.
  Frames no key opens are dropped and counted in `decryptFailures`.
- **Fetching and checks.** The player reads `recording.json`, the signed index
  pages, the timeline and the frame chunks from the ranked edges, with the media
  token as `Bearer` on every `GET` (a `401` asks the token function for a new
  one, once). Every object is checked against the record node's signed index
  (Ed25519, its key from the join) before use; one that fails is fetched from
  the next edge and reported as `integrity.failed`. Edge failover is automatic
  and reported as `edge.changed`. The record node may have been replaced during
  the call: the player joins its generations by time and drops the frames two
  generations both wrote.
- **Picture and sound.** The canvas shows what the composition shows (8.7):
  - up to nine 16:9 tiles in join order; past nine, the participants who spoke
    last keep a tile;
  - a screen share at full height on the left, beside a strip of up to four
    tiles;
  - the participant's initials while a camera is off, muted or sends no
    picture for 2 s; a screen share shows the grid until
    its first picture;
  - a name tag at the bottom left of each tile, from `nameOf(identity)`, or
    `Guest` when it returns nothing. The recording holds no names.

  Every audio track (microphone, screen audio, music) is mixed with WebAudio;
  `volume` and `muted` apply to the mix. Video and audio decode with WebCodecs.

- **Playback.** `play`, `pause` and `seekTo(positionS)`. A seek decodes video
  from the key frame before the moment and plays on once every track has what
  it needs from there. `autoplay` (default true) starts at load; a page that
  needs a gesture before sound calls `play()` from one.
- **Intro and outro.** `intro` and `outro` take the clips `Player` takes and
  play them on the same timeline, drawn on the canvas; they need hls.js
  (`hls: Hls`, else `hls_unsupported`).
- **Export.** `exportTrack(trackId)` resolves to a WebM `Blob` of one track,
  decrypted and not re-encoded: VP8 as `video/webm`, Opus as `audio/webm`.
  `tracks` lists them with their participant's identity and `startS`/`endS` on
  the player's timeline; each file starts at its track's first frame. The
  whole track is read and held in memory while the file is built.
- **Browsers.** The player needs WebCodecs (`VideoDecoder`, `AudioDecoder`) and
  Web Crypto; without them `load` rejects with `e2ee_unsupported`.

## Delivery receipts

Where the directory offers them (section 8.2, S68), a call, stage or player signs
how long it was connected and the media bytes it got, every 20 s and per
connection, so that usage has a client's word under it. The SDK generates an
Ed25519 key per call or player (WebCrypto, not extractable, never stored) and
needs nothing from the application. Receipts go over the event channel, or by
`POST` to the node; they never hold media back, and a failed one is replaced by
the next. Signing also happens when the page is hidden and on `leave()` (held 300 ms
at most before the DELETEs); `pagehide` itself signs nothing, its DELETEs go at once.

A browser without WebCrypto Ed25519 (before Chrome 137, Safari 17, Firefox 129) or
a page in an insecure context joins without a key: it works as before, at a lower
evidence level. A session the node closes for its receipts (`receipt_missing`,
`receipt_mismatch`) reconnects by itself; a published group it closes that way is
published again, alone.

## QoE beacons

Every session and player sends `beam-media-qoe/v1` beacons to the join's
`beacon.url` every `beacon.interval_ms` (at least 5 s apart; section 9.7):
bytes, media time, stalls, RTT, jitter, loss, latency, frames, bitrate,
rendition, edge switches and error counts (`segment_hash_mismatch`,
`sframe_decrypt_failed`, `sframe_kid_limit`, `ice_failed`,
`protected_unsupported`, …). Beacons are
one of the three metering sources Core cross-checks. `E2eeRecordingPlayer` sends
none in this version.

## Errors

`BeamMediaError.mediaCode` carries the contract codes: `token_*` (5.5),
directory codes (`topology_pending`, `no_capacity`, `session_ended`,
`e2ee_members_only`, `protected_unsupported`, …), node codes (`session_full`,
`draining`, `topology_expired`, `codec_not_allowed`, …), event-channel codes
(`no_slot`, `forbidden`, …), integrity codes (`segment_hash_mismatch`,
`manifest_mismatch`, `envelope_invalid`, …) and SDK codes (`network`,
`timeout`, `ice_failed`, `connection_failed`, `e2ee_unsupported`,
`e2ee_key_provider_required`, `hls_unsupported`, …). A `400 unknown_field`
(the request named a key the route does not define) sets `field` to that
key as a dotted path (`client.foo`). `code` keeps the
SDK-wide vocabulary (`auth_failed`, `unavailable`, …). The directory's
`topology_pending`, `no_capacity` and `rate_limited` are retried for up to
`joinTimeoutMs` (30 s) before they surface.

## Packaging

- Zero runtime dependencies: zod (used by the vendored contract schemas) is
  bundled; hls.js is an optional peer dependency used only by `Player`.
- Subpaths: `.`, `./media`, `./player`, `./transfers`, `./web-agent`,
  `./media/sframe-worker.js`.
- The vendored contracts live in `packages/web-sdk/src/media/contracts/`
  (source commit in `MEDIA_CONTRACTS_SOURCE`); `npm run check:vectors -w
@beam-network/web-sdk` checks them against `test/vectors/media/` and runs as
  part of the package's `test`.
