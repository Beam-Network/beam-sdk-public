// Package media is the Go server SDK of Beam media (https://docs.b1m.ai/docs/media):
//
//   - Signer mints beam-media-token/v1 tokens with a project's Ed25519 key.
//   - Client calls every Media API route (projects, keys, sessions, broadcast channels, stream keys, recordings,
//     usage, webhooks, content keys), the edge directory join and QoE beacons.
//   - VerifyWebhook and WebhookHandler verify Standard Webhooks deliveries and decode their data.
//   - KeyIssuer and KeyHandler serve beam-media-keys/v1 documents for e2ee sessions with the
//     customer key provider, giving every encryptor a unique (sender index, sender slot) pair.
//
// The contract primitives come from a vendored copy of the Beam media contracts
// (internal/mediacontracts); the types of this package alias them, so values encode exactly
// as the contract vectors pin them. Server-side participants (WebRTC, Pion) live in the
// separate module github.com/Beam-Network/beam-sdk-public/sdks/go/media/participant.
package media
