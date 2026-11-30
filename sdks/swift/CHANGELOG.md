# Changelog

## Unreleased

### Added

- Media bots (docs/media-delivery.md S63–S65): `Participant.kind` (`ParticipantKind`: `.human`,
  `.bot`) and `Participant.activities` (`ParticipantActivity`: `.recording`, `.transcribing`,
  `.translating`, `.assisting`), `setActivities(_:)` (`ClientCommand.setActivities`) and the
  `MediaSessionEvent.activitiesChanged` event. Receive slots offer `OpusSDP.whepSlot`
  (`OPUS_FMTP_WHEP_SLOT`), so music plays in stereo; `publishTrack(_:source: .music)` publishes
  an audio track.
- Delivery receipts (docs/media-delivery.md S68): a call, stage or player joins with an Ed25519
  `receipt_key` of its own (CryptoKit, in memory), gives the directory's receipt grant to nodes, and signs
  every 20 s, per connection, its connected time and the media bytes it received (a WHIP connection: sent;
  a player: HTTP bodies). It joins again on `receipt_missing` and `receipt_mismatch`. Nothing is signed
  with a directory that offers no grant, one from before S68, or a node that binds none. New types:
  `ReceiptKey`, `ReceiptGrant`, `Receipt`, `RtcReceipts`; `VerifyingHLSProxy` takes a `receiptKey`.

### Fixed

- `VerifyingHLSProxy` keeps the playback tag (`v`, S67) of object URIs on what it fetches, segment
  manifests included, and finds the init segment of a tagged playlist in the signed manifest.

### Changed

- New public enum case `ClientCommand.receipt`, and `ServerEvent.connectionClosed` carries a
  `connectionId` (nil: the event channel's connection). An exhaustive `switch` needs the new case, and a
  pattern that binds the reason needs the second value (`case let .connectionClosed(reason, _)`).
- `JoinResponse.receipts`, `JoinRequest.receiptKey` and `WhipClient.Resource.receiptConnection` are new;
  `WhipClient.post` and `VerifyingHLSProxy.init` take one more parameter, with a default (source compatible).

- New public enum cases: `ClientCommand.setActivities` and `MediaSessionEvent.activitiesChanged`
  (and `TrackSource.music`, from the vendored S64 contracts). An exhaustive `switch` over these
  enums needs a case (or `default`) for them.
