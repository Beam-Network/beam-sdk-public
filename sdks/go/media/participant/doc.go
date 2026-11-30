// Package participant is a server-side participant of Beam calls and stages on Pion WebRTC
// (docs/media-delivery.md D14, sections 7 and 8): bots, recorders, transcribers and AI voice
// agents join exactly like browsers.
//
//   - Connect joins the session of a media token through the edge directory (platform
//     server-go), opens one WHEP connection with receive slots and the beam.events.v1 channel,
//     and follows participants, tracks, slots and active speakers.
//   - SubscribeIdentity, SubscribeAll and SubscribeTrack choose what to receive; frames arrive
//     encoded (OnEncodedFrame) or decoded to PCM and I420 (OnAudioFrame, OnVideoFrame) with
//     Config.Codecs.
//   - Publish opens a WHIP resource for a group of tracks: WriteOpus and WriteVP8 for encoded
//     media, WritePCM and WriteI420 for raw media.
//   - In e2ee sessions (key_provider customer) frames are SFrame-protected (beam-sframe-v1)
//     with keys from Config.KeyProvider, epochs switched as spec 7.5 requires.
//   - Reconnects (migrate, draining, ICE failure) re-join the directory, skip the failed node,
//     re-subscribe and re-publish; QoE beacons are sent at the join response's interval.
//
// Raw codecs are optional cgo packages: .../participant/codec/opus (libopus) and
// .../participant/codec/vp8 (libvpx), both BSD-licensed libraries.
package participant
