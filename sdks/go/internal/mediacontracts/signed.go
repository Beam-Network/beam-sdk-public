package mediacontracts

import (
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"regexp"
	"strconv"
	"strings"
)

// Signed media envelopes (docs/media-delivery.md section 11): a node signs a JSON payload
// with its lease-bound Ed25519 node key. The signature input is the ASCII bytes
// schema + "." + payload, where payload is the unpadded base64url of the exact JSON bytes,
// so no JSON canonicalization is needed.

const (
	UsageReportSchema     = "beam-media-usage/v1"
	UsageReportV2Schema   = "beam-media-usage/v2"
	SegmentManifestSchema = "beam-segment-manifest/v1"
	// RecordIndexSchema is the index page of an SFrame recording generation (section 9.14, S85),
	// signed by its record node.
	RecordIndexSchema = "beam-media-record-index/v1"
)

var ErrEnvelope = errors.New("mediacontracts: invalid signed envelope")

// SignedEnvelope is {"schema", "payload", "signature"}.
type SignedEnvelope struct {
	Schema    string `json:"schema"`
	Payload   string `json:"payload"`
	Signature string `json:"signature"`
}

// SignEnvelope signs payload bytes under schema.
func SignEnvelope(schema string, payload []byte, privateKey ed25519.PrivateKey) SignedEnvelope {
	encoded := B64URL(payload)
	signature := ed25519.Sign(privateKey, []byte(schema+"."+encoded))
	return SignedEnvelope{Schema: schema, Payload: encoded, Signature: B64URL(signature)}
}

// OpenEnvelope checks the schema and the signature and returns the payload bytes.
func OpenEnvelope(envelope SignedEnvelope, schema string, publicKey []byte) ([]byte, error) {
	if envelope.Schema != schema || len(publicKey) != ed25519.PublicKeySize {
		return nil, ErrEnvelope
	}
	payload, err := DecodeB64URL(envelope.Payload)
	if err != nil {
		return nil, ErrEnvelope
	}
	signature, err := DecodeB64URL(envelope.Signature)
	if err != nil || len(signature) != ed25519.SignatureSize {
		return nil, ErrEnvelope
	}
	if !ed25519.Verify(publicKey, []byte(schema+"."+envelope.Payload), signature) {
		return nil, ErrEnvelope
	}
	return payload, nil
}

// UsageConnection is one token session on a node during a report period.
type UsageConnection struct {
	ConnectionID string    `json:"connection_id"`
	TokenNonce   *string   `json:"token_nonce"`
	Identity     *string   `json:"identity"`
	Direction    string    `json:"direction"` // ingress | egress
	Transport    string    `json:"transport"` // whip | whep | hls | rtmp | rtmps | srt | child | upstream
	Bytes        int64     `json:"bytes"`
	MediaMS      int64     `json:"media_ms"`
	LayersMS     *LayersMS `json:"layers_ms"`
	LossPPM      *int64    `json:"loss_ppm"`
	RTTMS        *int64    `json:"rtt_ms"`
}

// LayersMS splits a subscriber's video time by the layer it received.
type LayersMS struct {
	High      int64 `json:"high"`
	Medium    int64 `json:"medium"`
	Low       int64 `json:"low"`
	AudioOnly int64 `json:"audio_only"`
}

// UsageTotals sums a report.
type UsageTotals struct {
	IngressBytes int64 `json:"ingress_bytes"`
	EgressBytes  int64 `json:"egress_bytes"`
	ConnectionMS int64 `json:"connection_ms"`
}

// UsageReport is the beam-media-usage/v1 payload.
type UsageReport struct {
	SchemaVersion string            `json:"schema_version"`
	SessionID     string            `json:"session_id"`
	NodeID        string            `json:"node_id"`
	WorkerID      string            `json:"worker_id"`
	Role          string            `json:"role"`
	TopologyEpoch int64             `json:"topology_epoch"`
	Sequence      int64             `json:"sequence"`
	PeriodStartMS int64             `json:"period_start_ms"`
	PeriodEndMS   int64             `json:"period_end_ms"`
	Connections   []UsageConnection `json:"connections"`
	Totals        UsageTotals       `json:"totals"`
}

// SegmentEntry is one segment or part of a rendition.
type SegmentEntry struct {
	URI    string `json:"uri"`
	MSN    int64  `json:"msn"`
	Part   *int64 `json:"part"`
	SHA256 string `json:"sha256"`
	Bytes  int64  `json:"bytes"`
}

// SegmentInit is the rendition's initialization segment.
type SegmentInit struct {
	URI    string `json:"uri"`
	SHA256 string `json:"sha256"`
}

// SegmentWindow is the media sequence range a manifest covers.
type SegmentWindow struct {
	FirstMSN int64 `json:"first_msn"`
	LastMSN  int64 `json:"last_msn"`
}

// SegmentPage locates a VOD manifest page.
type SegmentPage struct {
	Index int64 `json:"index"`
	Count int64 `json:"count"`
}

// SegmentManifest is the beam-segment-manifest/v1 payload.
type SegmentManifest struct {
	SchemaVersion string         `json:"schema_version"`
	SessionID     string         `json:"session_id"`
	NodeID        string         `json:"node_id"`
	RenditionID   string         `json:"rendition_id"`
	TopologyEpoch int64          `json:"topology_epoch"`
	Sequence      int64          `json:"sequence"`
	IssuedAtMS    int64          `json:"issued_at_ms"`
	Ended         bool           `json:"ended"`
	Window        SegmentWindow  `json:"window"`
	Page          *SegmentPage   `json:"page"`
	Init          SegmentInit    `json:"init"`
	Entries       []SegmentEntry `json:"entries"`
}

// Manifest limits (docs/media-delivery.md section 11.3).
const (
	ManifestLiveWindowSegments = 16
	ManifestVODPageSegments    = 256
	ManifestMaxEntries         = 2048
)

var segmentURIPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)

// InitURIPattern is the versioned init segment name (section 12, D-C6).
var InitURIPattern = regexp.MustCompile(`^init_[0-9a-f]{16}\.mp4$`)

// SegmentInitURI is the name of an init segment: "init_" + the first 16 hex digits of its
// SHA-256 + ".mp4". Every distinct init gets its own immutable URI, so edges never serve a stale
// one after an encoder change or a packager replacement.
func SegmentInitURI(init []byte) string {
	digest := sha256.Sum256(init)
	return "init_" + hex.EncodeToString(digest[:8]) + ".mp4"
}

// CheckSegment reports whether body is the segment or part a verified manifest lists under
// uri (relative to the rendition directory).
func CheckSegment(manifest SegmentManifest, uri string, body []byte) bool {
	digest := sha256.Sum256(body)
	expected := ""
	if manifest.Init.URI == uri {
		expected = manifest.Init.SHA256
	}
	for _, entry := range manifest.Entries {
		if entry.URI == uri {
			expected = entry.SHA256
		}
	}
	if !segmentURIPattern.MatchString(uri) || expected == "" {
		return false
	}
	want, err := DecodeHex(expected)
	return err == nil && subtle.ConstantTimeCompare(want, digest[:]) == 1
}

// DecodeUsageReport opens and strictly decodes a usage report envelope.
func DecodeUsageReport(envelope SignedEnvelope, nodeKey []byte) (UsageReport, error) {
	var report UsageReport
	payload, err := OpenEnvelope(envelope, UsageReportSchema, nodeKey)
	if err != nil {
		return report, err
	}
	if err := UnmarshalStrict(payload, &report); err != nil || report.SchemaVersion != UsageReportSchema {
		return report, ErrEnvelope
	}
	return report, nil
}

// DecodeSegmentManifest opens and strictly decodes a segment manifest envelope. Players use
// VerifySegmentManifest, which also binds it to the expected session, rendition and freshness.
func DecodeSegmentManifest(envelope SignedEnvelope, packagerKey []byte) (SegmentManifest, error) {
	var manifest SegmentManifest
	payload, err := OpenEnvelope(envelope, SegmentManifestSchema, packagerKey)
	if err != nil {
		return manifest, err
	}
	if err := UnmarshalStrict(payload, &manifest); err != nil || manifest.SchemaVersion != SegmentManifestSchema {
		return manifest, ErrEnvelope
	}
	if !validManifestShape(manifest) {
		return manifest, ErrManifestInvalid
	}
	return manifest, nil
}

var (
	ErrManifestInvalid  = errors.New("manifest: invalid shape")
	ErrManifestMismatch = errors.New("manifest: other session, rendition or node")
	ErrManifestStale    = errors.New("manifest: sequence older than one already used")
)

// ManifestExpectation is what a player knows before it trusts a manifest: the session id and
// package node of the join response's manifest_keys entry (for a recording, the live session
// and the recording packager), the rendition, and either the live minimum sequence or the VOD
// page it requested.
type ManifestExpectation struct {
	SessionID   string
	RenditionID string
	NodeID      string
	MinSequence int64  // live only: the highest sequence already accepted for this rendition (0: none)
	Page        *int64 // VOD only: the page index requested; nil for live manifests
}

// VerifySegmentManifest opens a manifest envelope with the packager key and binds it to the
// expected session, rendition and package node. A live manifest (no page requested) has no page
// and a sequence not below MinSequence; a VOD page is the requested page and is ended. Seeking
// back in a VOD never fails on sequence.
func VerifySegmentManifest(envelope SignedEnvelope, packagerKey []byte, expect ManifestExpectation) (SegmentManifest, error) {
	manifest, err := DecodeSegmentManifest(envelope, packagerKey)
	if err != nil {
		return manifest, err
	}
	if manifest.SessionID != expect.SessionID || manifest.RenditionID != expect.RenditionID || manifest.NodeID != expect.NodeID {
		return manifest, ErrManifestMismatch
	}
	if expect.Page == nil {
		if manifest.Page != nil {
			return manifest, ErrManifestMismatch
		}
		if manifest.Sequence < expect.MinSequence {
			return manifest, ErrManifestStale
		}
		return manifest, nil
	}
	if manifest.Page == nil || manifest.Page.Index != *expect.Page || !manifest.Ended {
		return manifest, ErrManifestMismatch
	}
	return manifest, nil
}

var (
	manifestSessionPattern   = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
	manifestRenditionPattern = regexp.MustCompile(`^[a-z0-9_-]{1,32}$`)
)

// validManifestShape applies the rules of the TypeScript segmentManifestSchema.
func validManifestShape(manifest SegmentManifest) bool {
	if !manifestSessionPattern.MatchString(manifest.SessionID) || !nodeIDPattern.MatchString(manifest.NodeID) ||
		!manifestRenditionPattern.MatchString(manifest.RenditionID) || manifest.TopologyEpoch < 1 || manifest.IssuedAtMS < 0 {
		return false
	}
	if len(manifest.Entries) > ManifestMaxEntries || manifest.Sequence < 1 || manifest.Window.FirstMSN < 0 ||
		manifest.Window.LastMSN < manifest.Window.FirstMSN || !InitURIPattern.MatchString(manifest.Init.URI) ||
		!sha256HexPattern.MatchString(manifest.Init.SHA256) || manifest.Init.URI != "init_"+manifest.Init.SHA256[:16]+".mp4" {
		return false
	}
	if manifest.Page != nil && (manifest.Page.Index < 0 || manifest.Page.Count < 1 || manifest.Page.Index >= manifest.Page.Count) {
		return false
	}
	for _, entry := range manifest.Entries {
		if !segmentURIPattern.MatchString(entry.URI) || !sha256HexPattern.MatchString(entry.SHA256) || entry.MSN < manifest.Window.FirstMSN ||
			entry.MSN > manifest.Window.LastMSN || entry.Bytes < 0 || (entry.Part != nil && *entry.Part < 0) {
			return false
		}
	}
	return true
}

// Standard Webhooks (https://www.standardwebhooks.com), symmetric v1 signatures: HMAC-SHA256
// keyed by the decoded secret over id + "." + timestamp + "." + body, sent base64 as
// "v1,<signature>" in webhook-signature (space-separated when several secrets are active).

const (
	WebhookSecretPrefix     = "whsec_"
	WebhookToleranceSeconds = 300
)

var (
	ErrWebhookSecret    = errors.New("webhook: invalid secret")
	ErrWebhookTimestamp = errors.New("webhook: timestamp outside tolerance")
	ErrWebhookSignature = errors.New("webhook: no matching signature")
)

func webhookKey(secret string) ([]byte, error) {
	// encoding/base64 skips CR and LF; a secret is one line.
	if !strings.HasPrefix(secret, WebhookSecretPrefix) || strings.ContainsAny(secret, "\r\n") {
		return nil, ErrWebhookSecret
	}
	key, err := base64.StdEncoding.Strict().DecodeString(secret[len(WebhookSecretPrefix):])
	if err != nil || len(key) < 24 || len(key) > 64 {
		return nil, ErrWebhookSecret
	}
	return key, nil
}

// SignWebhook returns the webhook-signature value ("v1,<base64>") of one secret.
func SignWebhook(secret, messageID string, timestamp int64, body []byte) (string, error) {
	key, err := webhookKey(secret)
	if err != nil {
		return "", err
	}
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(messageID + "." + strconv.FormatInt(timestamp, 10) + "."))
	mac.Write(body)
	return "v1," + base64.StdEncoding.EncodeToString(mac.Sum(nil)), nil
}

// VerifyWebhook checks the webhook-id, webhook-timestamp and webhook-signature headers
// against a secret at time now (unix seconds).
func VerifyWebhook(secret, messageID, timestampHeader, signatureHeader string, body []byte, now int64) error {
	timestamp, err := strconv.ParseInt(timestampHeader, 10, 64)
	if err != nil || strconv.FormatInt(timestamp, 10) != timestampHeader {
		return ErrWebhookTimestamp
	}
	if timestamp < now-WebhookToleranceSeconds || timestamp > now+WebhookToleranceSeconds {
		return ErrWebhookTimestamp
	}
	expected, err := SignWebhook(secret, messageID, timestamp, body)
	if err != nil {
		return err
	}
	for _, candidate := range strings.Fields(signatureHeader) {
		if subtle.ConstantTimeCompare([]byte(candidate), []byte(expected)) == 1 {
			return nil
		}
	}
	return ErrWebhookSignature
}

// Playback tags (docs/media-delivery.md section 12.4, S67): "v=<tag>" on the object URIs of the
// playlists a node answers to a player attributes its segment requests to its token nonce. A tag
// authorises nothing and is never part of a cache key.

const (
	PlaybackTagDomain         = "bpv1."
	PlaybackTagQueryParameter = "v"
)

var (
	playbackTagPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{16}$`)
	playlistURIPattern = regexp.MustCompile(`[:,]URI="[^"]*"`)
	taggedPlaylistTags = []string{"#EXT-X-MAP:", "#EXT-X-PART:", "#EXT-X-PRELOAD-HINT:"}
)

// PlaybackTag is B64URL(first 12 bytes of HMAC-SHA256(playback secret, "bpv1." + token nonce)); ""
// when the secret is not 32 bytes.
func PlaybackTag(secret []byte, nonce string) string {
	if len(secret) != 32 {
		return ""
	}
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(PlaybackTagDomain + nonce))
	return B64URL(mac.Sum(nil)[:12])
}

// RequestPlaybackTag is the tag of a request: its one v value when it has the form of a tag, else
// "" (the request is anonymous).
func RequestPlaybackTag(values []string) string {
	if len(values) != 1 || !playbackTagPattern.MatchString(values[0]) {
		return ""
	}
	return values[0]
}

// TagMediaPlaylist is a media playlist with the viewer's tag on every object URI: segments, inits
// (EXT-X-MAP), parts (EXT-X-PART) and preload hints. Playlist URIs and keys are left alone. Nodes
// tag when they answer a player, never what they cache and never an answer to a child node. An
// invalid tag leaves the playlist untagged. Not for multivariant playlists.
func TagMediaPlaylist(body, tag string) string {
	if !playbackTagPattern.MatchString(tag) {
		return body
	}
	tagged := func(uri string) string {
		separator := "?"
		if strings.Contains(uri, "?") {
			separator = "&"
		}
		return uri + separator + PlaybackTagQueryParameter + "=" + tag
	}
	lines := strings.Split(body, "\n")
	for index, raw := range lines {
		line := strings.TrimSuffix(raw, "\r")
		end := raw[len(line):]
		switch {
		case line == "":
		case !strings.HasPrefix(line, "#"):
			lines[index] = tagged(line) + end
		default:
			for _, name := range taggedPlaylistTags {
				if !strings.HasPrefix(line, name) {
					continue
				}
				if at := playlistURIPattern.FindStringIndex(line); at != nil {
					lines[index] = line[:at[0]+6] + tagged(line[at[0]+6:at[1]-1]) + line[at[1]-1:] + end
				}
			}
		}
	}
	return strings.Join(lines, "\n")
}

// Playback credentials (docs/media-delivery.md section 12.1): an edge that accepted a media
// token on a multivariant playlist rewrites the variant URIs with
// "pc=bpc1.<B64URL(payload)>.<B64URL(HMAC-SHA256(playback secret, "bpc1." + payload))>", where
// the playback secret (32 bytes) is shared by the session's package, shield and edge nodes. The
// credential outlives the token so native players keep their URLs; revocation still applies.

const (
	PlaybackCredentialPrefix   = "bpc1."
	PlaybackCredentialLifetime = 86_400_000 // ms
	PlaybackCredentialSkew     = 60_000     // ms
	PlaybackQueryParameter     = "pc"
)

var (
	ErrCredentialMalformed       = errors.New("playback credential: malformed")
	ErrCredentialInvalid         = errors.New("playback credential: bad signature")
	ErrCredentialSessionMismatch = errors.New("playback credential: other session")
	ErrCredentialExpired         = errors.New("playback credential: expired")
)

// PlaybackCredential is the payload of a playback credential, in canonical field order.
type PlaybackCredential struct {
	SessionID  string `json:"session_id"`
	Identity   string `json:"identity"`
	Nonce      string `json:"nonce"`
	IssuedAtMS int64  `json:"iat_ms"`
}

func playbackMAC(secret []byte, signed string) []byte {
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(signed))
	return mac.Sum(nil)
}

// MintPlaybackCredential encodes and authenticates a credential.
func MintPlaybackCredential(secret []byte, credential PlaybackCredential) (string, error) {
	if len(secret) != 32 {
		return "", ErrCredentialMalformed
	}
	payload, err := MarshalWire(credential)
	if err != nil {
		return "", err
	}
	signed := PlaybackCredentialPrefix + B64URL(payload)
	return signed + "." + B64URL(playbackMAC(secret, signed)), nil
}

// VerifyPlaybackCredential checks a credential for a session at nowMS. The caller then applies
// the topology deny list to its nonce and identity (TokenVerifier.Revoked).
func VerifyPlaybackCredential(value string, secret []byte, sessionID string, nowMS int64) (PlaybackCredential, error) {
	var credential PlaybackCredential
	if len(value) > 1024 || !strings.HasPrefix(value, PlaybackCredentialPrefix) || len(secret) != 32 {
		return credential, ErrCredentialMalformed
	}
	parts := strings.Split(value[len(PlaybackCredentialPrefix):], ".")
	if len(parts) != 2 {
		return credential, ErrCredentialMalformed
	}
	payload, err := DecodeB64URL(parts[0])
	if err != nil {
		return credential, ErrCredentialMalformed
	}
	mac, err := DecodeB64URL(parts[1])
	if err != nil || len(mac) != sha256.Size {
		return credential, ErrCredentialMalformed
	}
	if !hmac.Equal(mac, playbackMAC(secret, PlaybackCredentialPrefix+parts[0])) {
		return credential, ErrCredentialInvalid
	}
	if err := UnmarshalStrict(payload, &credential); err != nil || !tokenIdentityPattern.MatchString(credential.Identity) ||
		!tokenNoncePattern.MatchString(credential.Nonce) {
		return PlaybackCredential{}, ErrCredentialMalformed
	}
	// Edges mint the canonical form only; anything else is malformed in every implementation.
	if canonical, err := MarshalWire(credential); err != nil || string(canonical) != string(payload) {
		return PlaybackCredential{}, ErrCredentialMalformed
	}
	if credential.SessionID != sessionID {
		return credential, ErrCredentialSessionMismatch
	}
	if credential.IssuedAtMS > nowMS+PlaybackCredentialSkew || nowMS-credential.IssuedAtMS >= PlaybackCredentialLifetime {
		return credential, ErrCredentialExpired
	}
	return credential, nil
}
