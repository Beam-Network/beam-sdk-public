# Changelog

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
