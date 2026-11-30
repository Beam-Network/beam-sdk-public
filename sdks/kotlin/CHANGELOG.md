# Changelog

## Unreleased

### Added

- Media bots (docs/media-delivery.md S63–S65): `Participant.kind` (`ParticipantKind.HUMAN`,
  `BOT`) and `Participant.activities` (`ParticipantActivity.RECORDING`, `TRANSCRIBING`,
  `TRANSLATING`, `ASSISTING`), `setActivities` (`ClientCommand.SetActivities`) and the
  `MediaSessionEvent.ActivitiesChanged` event. Receive slots offer `OpusSdp.WHEP_SLOT`
  (`OPUS_FMTP_WHEP_SLOT`), so music plays in stereo; `publishTrack(track, TrackSource.MUSIC)`
  publishes an audio track.
- Delivery receipts (docs/media-delivery.md S68): a call, stage or player joins with an Ed25519
  `receipt_key` of its own (in memory), gives the directory's receipt grant to nodes, and signs every
  20 s, per connection, its connected time and the media bytes it received (a WHIP connection: sent; a
  player: HTTP bodies). It joins again on `receipt_missing` and `receipt_mismatch`. Nothing is signed with
  a directory that offers no grant, one from before S68, or a node that binds none. New types:
  `ReceiptKey`, `ReceiptGrant`, `Receipt`, `RtcReceipts`; `MediaDirectory` takes a `receiptKey`.

### Fixed

- The player keeps the playback tag (`v`, S67) of object URIs on what it fetches, segment manifests
  included: `VerifyingDataSource` dropped the query of every URI.

### Changed

- New public case `ClientCommand.Receipt`: an exhaustive `when` needs a branch (or `else`).
- Binary changes, source compatible through defaults (recompile callers): `JoinResponse` (`receipts`),
  `WhipClient.Resource` (`receiptConnection`), `WhipClient.post` (`receiptGrant`), `MediaDirectory`
  (`receiptKey`), `MediaHttp.send` (`received`) and `ServerEvent.ConnectionClosed` (`connectionId`).

- New public cases: `ClientCommand.SetActivities` and `MediaSessionEvent.ActivitiesChanged`
  (sealed classes; `TrackSource.MUSIC` comes from the vendored S64 contracts). An exhaustive
  `when` over them needs a branch (or `else`) for each.
