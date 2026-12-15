# Changelog

## 0.4.0

### Security

- A publisher of a recorded `e2ee` session seals its key epochs only to a recording key the page
  pinned or approved. Before, it sealed them to whatever `recording_key` the join response
  carried, so whoever could add one to a join (Beam Core, the directory, or the server that
  created the session) received every publisher's base keys and could read the call. The same
  check runs for the first join, a re-join and a stage listener's promotion.

### Added

- `e2ee.recording` (`E2eeRecordingOptions`): `expectedKey` (the recording public key, 32 bytes
  or B64URL, as `recording.public_key`), `approve(key)` (`true` seals to `key`; called once per
  key, the join waits for it) and `onRefused`. With both `expectedKey` and `approve`, both must
  agree. `memberMediaAccess` takes `recording` and passes it on.
- Session event `e2ee.recording_key_refused` (`RecordingKeyRefused`: `sessionId`, `publicKey`,
  `recordingKeyId`, `reason`): `not_configured`, `mismatch`, `rejected` or `invalid` (a
  `recording_key_id` that is not its key's). Reported once per key, and logged at `warn` with the
  `recording_key_id` only.

### Changed

- Breaking: sealing is no longer automatic. A publisher of a recorded `e2ee` session that passes
  neither `expectedKey` nor `approve` seals nothing (`not_configured`), and its media cannot be
  played from the recording. Pass `e2ee.recording` to keep recording such sessions.

## 0.3.0

### Added

- `Player` options `intro` and `outro`: a recording plays between the app's own clips (branded
  opening and closing slides, for example) on one timeline. Each clip is a pair of VOD fMP4 HLS
  media playlists, `{ video, audio }`. The player composes every media playlist of the recording
  as intro, discontinuity, recording, discontinuity, outro, so the seek bar, `currentTime` and
  `seekTo` cover the clips. Clip objects are fetched straight from the app's URLs, with no edge
  steering, token, manifest check or receipt; every Beam object is still verified against the
  packager's signed manifest. `Player.load` rejects with `invalid_request` for a live session
  or a clip playlist that is missing, malformed, or whose audio and video do not line up.
- `E2eeRecordingPlayer` plays end-to-end encrypted recordings (S85): a recorded `e2ee` session's
  SFrame frames as Beam stored them. It joins with `transport: "record"`, reads `recording.json`,
  the signed index pages, the timeline and the frame chunks from the ranked edges with the media
  token on every `GET`, and checks each object against the record node's signed index (failover to
  the next edge, `integrity.failed`). It unseals each epoch's keys with `privateKey` or an `unseal`
  function, keeping the entry whose key authenticates frames; decrypts with one SFrame receiver per
  codec; decodes with WebCodecs; draws the composition's layout on a canvas (grid of nine, screen
  share beside a strip of four, initials while a camera is off, name tags from `nameOf`, else
  `Guest`); mixes the audio with WebAudio; seeks from the previous key frame; stitches record node
  generations by time, dropping repeated frames; and plays `intro` and `outro` clips.
  `exportTrack(trackId)` gives one track as WebM, not re-encoded. `e2eeRecordingSupport()` says
  whether the browser can play them. Exported from `./player`, `./media`, the root and `window.Beam`.
- Publishers of a recorded `e2ee` session (their join carries `recording_key`) seal each key epoch's
  base key to the recording key and post it to the join's `recording_key.url` (the Media API's
  `/v1/media/recording-keys`) with their media token, retrying `429` (after `Retry-After`), `5xx`
  and network failures with backoff. A stage listener promoted to speak starts sealing once its
  publish join carries `recording_key`: it fetches its key document again, so the epochs it
  already holds are sealed too.

### Changed

- `connect` returns an `E2eeRecordingPlayer` for an end-to-end encrypted recording (`MediaSession`
  includes it); give it `canvas` and `privateKey` or `unseal`. `Player` refuses such a token with
  `invalid_request`.
- Media contracts S85. `listRecordings` and `getRecording`
  (`@beam-network/web-sdk-server`) read each recording's `format` (`hls` or `sframe`) and, for
  `sframe`, its `public_key` and `recording_key_id`; `createSession` takes `recording.public_key`.

## 0.2.2

### Fixed

- `listRecordings` and `getRecording` (`@beam-network/web-sdk-server`) accept recordings with
  `purged_at`: when Beam purged a deleted recording's files from its store, null until then.
  Earlier versions refuse every recording that carries it (`invalid_response`).
- `verifyMediaWebhook` and `createMediaWebhookHandler` (`@beam-network/web-sdk-server`) accept
  `recording.deleted`, sent once a deleted recording's files are purged.

### Changed

- `ladderNeedsEncoder` (`@beam-network/web-sdk-server`) is false for a CPU ladder: at most two
  H.264 video renditions of at most 1280×720 and 30 fps, which Beam encodes without a GPU.

## 0.2.1

### Fixed

- `verifyMediaWebhook` (`@beam-network/web-sdk-server`) and the contract schemas accept
  `session.ended` with reason `credits_exhausted`, sent when Beam ends a session because its
  payer's credit no longer covers its media spend.

## 0.2.0

### Fixed

- `publishCamera()` and `publishMicrophone()` called together (for example in
  `Promise.all`), or the second one while the first was connecting, published
  one of the two sources only, while both promises resolved. The publish and
  unpublish calls of a group now run in call order: the second source goes into
  the reserved slot of the first one's WHIP resource, and an `unpublish()` called
  during a publish takes the source down after it.
- A call whose only SFU restarts in place reconnects as soon as the SFU is
  back: the failed node was excluded for a third of `reconnectTimeoutMs`
  (20 s), it is now for 2.5 s at most.
- A `401` or `403` on a media playlist renews the playback credential again: the
  error body was read twice and the request failed as a network error instead.
- A speaker whose SFU was re-placed on another Worker keeps publishing: the
  ICE failures of the replaced connections started a second
  recovery right after the re-join, which ICE-restarted the new WHIP connection
  in the middle of its first checks and, when that failed, re-joined excluding
  the recovered SFU at its new epoch (`topology_pending` until
  `connection_failed`). Such follow-ups are dropped, connections still
  establishing are waited for instead of restarted, and a node whose WHEP
  connection is healthy is not excluded. Excluded nodes also get their second
  chance after a third of `reconnectTimeoutMs` (a join that sends exclusions
  waits no longer), not only every third attempt, which 30 s joins never
  reached within the 60 s deadline.
- ICE restarts work against the SFU: a trickle `PATCH` with the restart's new
  credentials went out before the restart `PATCH`, the node took it for the
  restart, and the two sides ended with different credentials. Candidates now
  wait for the restart's answer.
- A call or stage whose SFU was recovered on another Worker reconnects to it:
  the re-join excluded the node id the recovered SFU kept, and the directory
  answered `topology_pending` until `connection_failed`. Exclusions now carry
  the topology epoch they failed in (`exclude_epoch`) and lapse when it moves.
- A camera unpublished then published again, or a microphone added after the
  camera, no longer starts muted for others: the SDK took its own mute of the
  empty slot for the user's mute.
- Live `Player` audio no longer stutters in steady playback: hls.js's own
  latency control (`maxLiveSyncPlaybackRate`) flipped the playback rate between
  1 and 1.05 several times a second around its 1 s buffer threshold. The player
  now catches up itself after a stall, at 1.1× from 1 s behind the target
  latency until 0.25 s from it, and keeps rate 1 otherwise, only while
  following live. Setting `maxLiveSyncPlaybackRate` in `hlsConfig` restores
  hls.js's control.

### Added

- Live DVR and follow-live control on `Player` (Twitch-like): `player.live`
  (`{ following, behindS, window }`, null for recordings), the `live.changed`
  event, `goLive()` and `seekTo(positionS)`, and the option
  `liveCatchUp: "auto" | "off"` (default `"auto"`). A live player follows the
  live edge; a pause, or a seek landing more than
  `max(3 s, 2 × target latency)` behind it, stops following: no catch-up and
  no jump back to live, playback stays at the chosen delay inside the DVR
  window. `goLive()` (or a seek back within that distance) follows again.
  Pauses the browser makes (hidden page, no user gesture) follow live again on
  the next play. `"off"` never changes the playback rate. A recovery after a
  fatal network error keeps a viewer's delay or paused frame. QoE beacons
  report `latency_ms: null` while not following.
  New types `LiveCatchUpMode`, `LiveWindow` and `PlayerLiveState`.
- Calls, stages and broadcasts with media tokens from your backend
  (`@beam-network/web-sdk/media`, `@beam-network/web-sdk/player`): `connect`,
  `Call`, `Stage`, `Player`, `RemoteTrack`, SFrame end-to-end encryption with
  `customerKeyProvider`, `gatewayKeyProvider`, `mlsKeyProvider`, and
  `memberMediaAccess` for room members behind a Web Agent. See
  `docs/web-sdk/media.md`.
- `WebAgent.mediaAccess` and `WebAgent.mediaKeys`.
- A call or stage leaves its session on `pagehide` (closed tab or browser):
  its WHIP and WHEP `DELETE`s go out at once (keepalive), without waiting for
  the last QoE beacon. A page kept in the back/forward cache closes with the
  new reason `page_hidden` (join again on `pageshow`).
- `./media/sframe-worker.js` for apps whose Content Security Policy refuses
  `blob:` workers.
- Media bots (docs/media-delivery.md S63–S65): `Participant.kind` (`human` or
  `bot`) and `Participant.activities`, the `activities.changed` event,
  `setActivities()` (`recording` and `transcribing` are for bots), and
  `publishMusic()` for the `music` source (stereo Opus without DTX, never an
  active speaker). Receive slots ask for stereo Opus, so music plays in stereo;
  a browser that refuses the stereo offer connects with its own offer. The
  local participant's kind comes from the token, and its activities follow
  `setActivities()` once the node acknowledges them.
- Delivery receipts (docs/media-delivery.md S68): a call, stage or player joins
  with an Ed25519 `receipt_key` of its own (in memory, never stored), gives the
  directory's receipt grant to nodes, and signs every 20 s, per connection, how
  long it was connected and the media bytes it received (a WHIP connection: sent).
  Totals run through ICE restarts, frozen pages and throttled tabs; a session
  closed with `receipt_missing` or `receipt_mismatch` joins again, and a published
  group closed that way is published again. Nothing is
  signed with a directory that offers no grant, with one from before S68
  (`400 unknown_field`, not sent the key again) or with a node that binds none. A
  browser without WebCrypto Ed25519 (before Chrome 137, Safari 17, Firefox 129,
  or an insecure context) joins without a key, as an older SDK.
- The player keeps the playback tag (`v`, S67) of its playlist on the segment
  manifests it fetches.

### Removed (breaking)

- `beam.rooms` and `beam.broadcast`, the exports `Rooms`, `Broadcast`,
  `BroadcastConnection` and their types, the subpaths `./rooms` and
  `./broadcast`, and the same names on the script-tag global (`Beam.Rooms`,
  `Beam.Broadcast`, `Beam.BroadcastConnection`). They called
  `/sfu/participants`, which no Beam server implements any more. Use `Call`,
  `Stage` and `Player`.
- The `rooms:create`, `rooms:join`, `room:read`, `broadcast:publish` and
  `broadcast:watch` scopes of `BeamScope`: no broker route uses them any more
  (`@beam-network/web-sdk-server` dropped its `/rooms` routes). Media sessions
  are authorised by media tokens, not broker scopes.

### Changed

- `beam.media` (capture helpers) is unchanged; the same helpers are also
  exported from `./media`.
