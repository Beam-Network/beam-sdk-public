package mediacontracts

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"unicode/utf8"
)

// Broadcast channels (docs/media-delivery.md S59, S60, sections 9.1 to 9.4 and 13): a Media API
// channel (mch_…) opens broadcast sessions from its template; its stream keys authenticate on every
// session of the channel; encoders use stable URLs: WHIP on Core's ingest.<domain> (a 307 to the
// current ingest node carrying a one-use ingest grant), RTMP and SRT on <channel label>.ingest.<domain>,
// which Core points at the current ingest Worker.

// ChannelIDPattern is a Media API broadcast channel id: mch_ and 26 [0-9a-z].
var ChannelIDPattern = regexp.MustCompile(`^mch_[0-9a-z]{26}$`)

// ChannelStreamKeysMax is the number of active stream keys one channel holds at most.
const ChannelStreamKeysMax = 8

// SessionStreamKeysMax is the number of stream keys one session's topology lists at most
// (ingest.stream_keys): its own session keys plus its channel's keys.
const SessionStreamKeysMax = 16

// ChannelErrorCodes are the Media API error codes of the channel routes besides the common ones.
var ChannelErrorCodes = []string{"channel_limit", "channel_standby_limit", "channel_name_taken", "stream_key_limit"}

// Fixed ingest ports (S25, section 9.4).
const (
	IngestPortWHIP  = 443
	IngestPortRTMP  = 1935
	IngestPortRTMPS = 1936
	IngestPortSRT   = 9000
)

// SRTStreamKeyPlaceholder stands for the key in a SRT URL listed without it (section 9.4).
const SRTStreamKeyPlaceholder = "{stream_key}"

// ErrChannelID is returned for a channel id that is not mch_ and 26 [0-9a-z].
var ErrChannelID = errors.New("mediacontracts: invalid channel id")

// ChannelIngestHostname returns <channel label>.ingest.<domain>, the label being the channel id
// without mch_ (always a plain DNS label).
func ChannelIngestHostname(channelID, domain string) (string, error) {
	if !ChannelIDPattern.MatchString(channelID) {
		return "", ErrChannelID
	}
	if !ValidHostname(domain) {
		return "", ErrEdgeDomain
	}
	return strings.TrimPrefix(channelID, "mch_") + ".ingest." + domain, nil
}

// ChannelIngestURLs are the stable URLs of a channel stream key (section 9.4).
type ChannelIngestURLs struct {
	WHIPURL       string `json:"whip_url"`
	RTMPServerURL string `json:"rtmp_server_url"`
	SRTURL        string `json:"srt_url"`
}

// ChannelIngestURLsFor returns a channel's stable URLs; key nil puts the placeholder in the SRT URL.
func ChannelIngestURLsFor(channelID, domain string, key *string) (ChannelIngestURLs, error) {
	host, err := ChannelIngestHostname(channelID, domain)
	if err != nil {
		return ChannelIngestURLs{}, err
	}
	secret := SRTStreamKeyPlaceholder
	if key != nil {
		secret = *key
	}
	return ChannelIngestURLs{
		WHIPURL:       "https://ingest." + domain + "/v1/channels/" + channelID + "/whip",
		RTMPServerURL: fmt.Sprintf("rtmp://%s:%d/live", host, IngestPortRTMP),
		SRTURL:        fmt.Sprintf("srt://%s:%d?streamid=#!::r=%s,m=publish,s=%s", host, IngestPortSRT, channelID, secret),
	}, nil
}

// ---- Ingest grants (section 9.4, S60) ----

const (
	// IngestGrantQueryParameter carries a grant on the ingest WHIP POST.
	IngestGrantQueryParameter = "grant"
	// IngestGrantTTLSeconds is the lifetime (exp - iat) of the grants Core mints.
	IngestGrantTTLSeconds = 30
	// IngestGrantMaxLifetimeSeconds is the longest lifetime an ingest node accepts for a grant.
	IngestGrantMaxLifetimeSeconds = 60
	// IngestGrantNoncesMax is the number of grant nonces an ingest node remembers at most.
	IngestGrantNoncesMax = 4096
	// ErrGrantInvalid: a token that verified but is not a grant for this node (401).
	ErrGrantInvalid = "grant_invalid"
	// ErrGrantUsed: the grant's nonce was spent already (401).
	ErrGrantUsed = "grant_used"
	// ErrGrantRequired: a channel key presented as a WHIP Bearer value (401): channel keys reach a
	// WHIP ingest node only through a grant.
	ErrGrantRequired = "grant_required"
	// ErrGrantRateLimited: the node's nonce memory is full (429 rate_limited).
	ErrGrantRateLimited = "rate_limited"
	// WorkerFeatureChannelIngest is the capacity report feature of a Worker whose ingest serves
	// channel sessions (S60, section 10).
	WorkerFeatureChannelIngest = "channel_ingest"
)

var streamKeyIDPatternGrant = regexp.MustCompile(`^msk_[0-9a-z]{26}$`)

// IngestGrantClaims builds the claims of an ingest grant: a publish token signed by the project's
// managed key, identity stream_key:<key id>, bound to the ingest node by meta = its node id, valid
// IngestGrantTTLSeconds. Mint it with MintToken.
func IngestGrantClaims(audience, kid, project, session, streamKeyID, nodeID string, iat int64, nonce string) TokenClaims {
	meta := nodeID
	return TokenClaims{Audience: audience, KeyID: kid, Project: project, Session: session, Role: RolePublish,
		Identity: StreamKeyIdentityPrefix + streamKeyID, Meta: &meta, IssuedAt: iat, Expires: iat + IngestGrantTTLSeconds, Nonce: nonce}
}

// IngestGrantNode is what an ingest node checks a grant against: its topology's stream keys, its
// own node id and its nonce memory.
type IngestGrantNode struct {
	StreamKeyIDs []string
	NodeID       string
	Nonces       *IngestGrantNonces
}

// CheckIngestGrant checks the claims of a token that verified (section 9.4): a managed key (mk-*),
// role exactly publish without tracks, a lifetime of at most IngestGrantMaxLifetimeSeconds,
// identity stream_key:<key id> naming one of node.StreamKeyIDs and meta equal to node.NodeID (else
// grant_invalid); then it spends the nonce atomically (grant_used when spent before, rate_limited
// when the memory is full). Call it before processing the offer: a grant whose offer then fails
// stays spent. It returns the stream key id the connection belongs to.
func CheckIngestGrant(claims TokenClaims, node IngestGrantNode, now int64) (string, error) {
	if !managedKeyIDPattern.MatchString(claims.KeyID) {
		return "", tokenError(ErrGrantInvalid, "not signed by a managed key")
	}
	if claims.Role != RolePublish || claims.Tracks != nil {
		return "", tokenError(ErrGrantInvalid, "role")
	}
	if claims.Expires-claims.IssuedAt > IngestGrantMaxLifetimeSeconds {
		return "", tokenError(ErrGrantInvalid, "lifetime")
	}
	keyID, ok := strings.CutPrefix(claims.Identity, StreamKeyIdentityPrefix)
	if !ok {
		return "", tokenError(ErrGrantInvalid, "identity")
	}
	if !streamKeyIDPatternGrant.MatchString(keyID) || !contains(node.StreamKeyIDs, keyID) {
		return "", tokenError(ErrGrantInvalid, "stream key not in the topology")
	}
	if claims.Meta == nil || *claims.Meta != node.NodeID {
		return "", tokenError(ErrGrantInvalid, "another ingest node")
	}
	if node.Nonces == nil {
		return "", tokenError(ErrGrantInvalid, "no nonce memory")
	}
	switch node.Nonces.Use(claims.Nonce, claims.Expires, now) {
	case "used":
		return "", tokenError(ErrGrantUsed, "")
	case "full":
		return "", tokenError(ErrGrantRateLimited, "grant memory full")
	}
	return keyID, nil
}

// IngestGrantNonces is the single-use memory of an ingest node: a nonce is kept until its exp plus
// the clock skew, at most max at once. Use checks and records in one step. Safe for concurrent use.
type IngestGrantNonces struct {
	mu     sync.Mutex
	max    int
	nonces map[string]int64
}

// NewIngestGrantNonces returns a memory of at most max nonces (IngestGrantNoncesMax when max <= 0).
func NewIngestGrantNonces(max int) *IngestGrantNonces {
	if max <= 0 {
		max = IngestGrantNoncesMax
	}
	return &IngestGrantNonces{max: max, nonces: map[string]int64{}}
}

// Use records nonce until exp + TokenClockSkewSeconds: "ok", "used" (still remembered) or "full"
// (refuse the request with 429 rate_limited; a live nonce is never evicted).
func (cache *IngestGrantNonces) Use(nonce string, exp, now int64) string {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	for seen, until := range cache.nonces {
		if now >= until {
			delete(cache.nonces, seen)
		}
	}
	if _, ok := cache.nonces[nonce]; ok {
		return "used"
	}
	if len(cache.nonces) >= cache.max {
		return "full"
	}
	cache.nonces[nonce] = exp + TokenClockSkewSeconds
	return "ok"
}

// ---- Media API channel resources (section 9.1) ----

// ChannelProtection is a channel template's protection: public or protected, no key provider.
type ChannelProtection struct {
	Mode        string  `json:"mode"`
	KeyProvider *string `json:"key_provider"` // always null
}

// ChannelTemplate is the session template of a channel resource (values in force).
type ChannelTemplate struct {
	Ladder          *TranscodeLadder  `json:"ladder"` // nil: the configured default ladder
	Recording       RecordingSettings `json:"recording"`
	Regions         *[]string         `json:"regions"`
	Protection      ChannelProtection `json:"protection"`
	StartGraceS     int64             `json:"start_grace_s"`
	IdleEndS        *int64            `json:"idle_end_s"`
	MaxParticipants *int64            `json:"max_participants"`
	Metadata        *string           `json:"metadata"`
}

// ChannelRecordingRequest is the recording of a template request.
type ChannelRecordingRequest struct {
	Enabled    bool   `json:"enabled"`
	DVRWindowS *int64 `json:"dvr_window_s,omitempty"`
}

// ChannelProtectionRequest is the protection of a template request.
type ChannelProtectionRequest struct {
	Mode string `json:"mode"`
}

// ChannelTemplateRequest is a session template in a create or update request; every field optional.
// IdleEndS: nil leaves it out; a request that sends null uses the 10-minute rule like an absent one.
type ChannelTemplateRequest struct {
	Ladder          *LadderRequest            `json:"ladder,omitempty"`
	Recording       *ChannelRecordingRequest  `json:"recording,omitempty"`
	Regions         []string                  `json:"regions,omitempty"`
	Protection      *ChannelProtectionRequest `json:"protection,omitempty"`
	StartGraceS     *int64                    `json:"start_grace_s,omitempty"`
	IdleEndS        *int64                    `json:"idle_end_s,omitempty"`
	MaxParticipants *int64                    `json:"max_participants,omitempty"`
	Metadata        *string                   `json:"metadata,omitempty"`
}

// CreateChannelRequest is the body of POST /v1/media/channels.
type CreateChannelRequest struct {
	ProjectID     string                  `json:"project_id"`
	Name          string                  `json:"name"`
	Template      *ChannelTemplateRequest `json:"template,omitempty"`
	IngestStandby *bool                   `json:"ingest_standby,omitempty"`
}

// UpdateChannelRequest is the body of PATCH /v1/media/channels/{channel_id}; a Template replaces the
// whole template.
type UpdateChannelRequest struct {
	Name          *string                 `json:"name,omitempty"`
	Template      *ChannelTemplateRequest `json:"template,omitempty"`
	IngestStandby *bool                   `json:"ingest_standby,omitempty"`
}

// ChannelStandbyError says why standby could not keep a session open (section 9.11).
type ChannelStandbyError struct {
	Error   string  `json:"error"`
	Detail  *string `json:"detail"`
	RetryAt string  `json:"retry_at"`
}

// MediaChannel is a broadcast channel resource (mch_…).
type MediaChannel struct {
	ID               string               `json:"id"`
	ProjectID        string               `json:"project_id"`
	Name             string               `json:"name"`
	Template         ChannelTemplate      `json:"template"`
	IngestStandby    bool                 `json:"ingest_standby"`
	CurrentSessionID *string              `json:"current_session_id"`
	StandbyError     *ChannelStandbyError `json:"standby_error"`
	CreatedAt        string               `json:"created_at"`
	UpdatedAt        string               `json:"updated_at"`
}

// MediaChannelList is the body of GET /v1/media/channels.
type MediaChannelList struct {
	Channels   []MediaChannel `json:"channels"`
	NextCursor *string        `json:"next_cursor"`
}

// ErrStreamKeyOwner is returned for a stream key that does not belong to exactly one of a session
// and a channel.
var ErrStreamKeyOwner = errors.New("mediacontracts: a stream key belongs to exactly one of a session and a channel")

var (
	mediaProjectIDPattern = regexp.MustCompile(`^mprj_[0-9a-z]{26}$`)
	mediaSessionIDPattern = regexp.MustCompile(`^msn_[0-9a-z]{26}$`)
)

// ValidateStreamKey checks the cross-field rules of a stream key resource: exactly one of SessionID
// and ChannelID, ids of the right form, and a ready ingest that names its WHIP URL.
func ValidateStreamKey(key StreamKey) error {
	if (key.SessionID == nil) == (key.ChannelID == nil) {
		return ErrStreamKeyOwner
	}
	if key.SessionID != nil && !mediaSessionIDPattern.MatchString(*key.SessionID) {
		return errors.New("mediacontracts: invalid session_id")
	}
	if key.ChannelID != nil && !ChannelIDPattern.MatchString(*key.ChannelID) {
		return ErrChannelID
	}
	if key.Ingest.Ready && (key.Ingest.WHIPURL == nil || key.Ingest.RetryAfterMS != nil) {
		return errors.New("mediacontracts: a ready ingest names its WHIP URL and carries no retry_after_ms")
	}
	return nil
}

func validChannelName(name string) bool {
	count := utf8.RuneCountInString(name)
	return utf8.ValidString(name) && count >= 1 && count <= 128
}

func validRegions(regions []string) bool {
	if len(regions) < 1 || len(regions) > 9 {
		return false
	}
	for _, region := range regions {
		if !contains(BroadRegions, region) {
			return false
		}
	}
	return true
}

// validateTemplateBounds checks the bounds shared by a template and a template request.
func validateTemplateBounds(dvr *int64, regions *[]string, maxParticipants *int64, metadata *string, startGrace, idleEnd *int64) error {
	switch {
	case dvr != nil && (*dvr < 0 || *dvr > 43_200):
		return errors.New("mediacontracts: dvr_window_s out of range")
	case regions != nil && !validRegions(*regions):
		return errors.New("mediacontracts: regions are 1 to 9 broad regions")
	case maxParticipants != nil && (*maxParticipants < 1 || *maxParticipants > 100_000):
		return errors.New("mediacontracts: max_participants out of range")
	case metadata != nil && len(*metadata) > 2_048:
		return errors.New("mediacontracts: metadata over 2,048 bytes")
	case startGrace != nil && (*startGrace < SessionStartGraceMinS || *startGrace > SessionStartGraceMaxS):
		return errors.New("mediacontracts: start_grace_s out of range")
	case idleEnd != nil && (*idleEnd < SessionIdleEndMinS || *idleEnd > SessionIdleEndMaxS):
		return errors.New("mediacontracts: idle_end_s out of range")
	}
	return nil
}

// ValidateMediaChannel checks a channel resource beyond its JSON shape, with the rules of the
// TypeScript mediaChannelSchema: ids, name, the template's protection, ladder and bounds, and
// standby_error.
func ValidateMediaChannel(channel MediaChannel) error {
	if !ChannelIDPattern.MatchString(channel.ID) {
		return ErrChannelID
	}
	if !mediaProjectIDPattern.MatchString(channel.ProjectID) {
		return errors.New("mediacontracts: invalid project id")
	}
	if channel.CurrentSessionID != nil && !mediaSessionIDPattern.MatchString(*channel.CurrentSessionID) {
		return errors.New("mediacontracts: invalid current_session_id")
	}
	if !validChannelName(channel.Name) {
		return errors.New("mediacontracts: channel name of 1 to 128 characters")
	}
	if channel.StandbyError != nil && (!apiErrorCodePattern.MatchString(channel.StandbyError.Error) || channel.StandbyError.RetryAt == "") {
		return errors.New("mediacontracts: invalid standby_error")
	}
	template := channel.Template
	if template.Protection.Mode != "public" && template.Protection.Mode != "protected" || template.Protection.KeyProvider != nil {
		return errors.New("mediacontracts: channel protection is public or protected, without a key provider")
	}
	dvr, grace := template.Recording.DVRWindowS, template.StartGraceS
	if err := validateTemplateBounds(&dvr, template.Regions, template.MaxParticipants, template.Metadata, &grace, template.IdleEndS); err != nil {
		return err
	}
	if template.Ladder != nil {
		return ValidateLadder(*template.Ladder)
	}
	return nil
}

// ValidateChannelTemplateRequest checks a template request beyond its JSON shape.
func ValidateChannelTemplateRequest(template ChannelTemplateRequest) error {
	if template.Protection != nil && template.Protection.Mode != "public" && template.Protection.Mode != "protected" {
		return errors.New("mediacontracts: channel protection is public or protected")
	}
	var dvr *int64
	if template.Recording != nil {
		dvr = template.Recording.DVRWindowS
	}
	var regions *[]string
	if template.Regions != nil {
		regions = &template.Regions
	}
	if err := validateTemplateBounds(dvr, regions, template.MaxParticipants, template.Metadata, template.StartGraceS, template.IdleEndS); err != nil {
		return err
	}
	if template.Ladder != nil {
		return ValidateLadderRequest(*template.Ladder)
	}
	return nil
}

// ValidateCreateChannelRequest checks the body of POST /v1/media/channels beyond its JSON shape.
func ValidateCreateChannelRequest(request CreateChannelRequest) error {
	if !mediaProjectIDPattern.MatchString(request.ProjectID) {
		return errors.New("mediacontracts: invalid project_id")
	}
	if !validChannelName(request.Name) {
		return errors.New("mediacontracts: channel name of 1 to 128 characters")
	}
	if request.Template != nil {
		return ValidateChannelTemplateRequest(*request.Template)
	}
	return nil
}

// ValidateUpdateChannelRequest checks the body of PATCH /v1/media/channels/{channel_id}.
func ValidateUpdateChannelRequest(request UpdateChannelRequest) error {
	if request.Name != nil && !validChannelName(*request.Name) {
		return errors.New("mediacontracts: channel name of 1 to 128 characters")
	}
	if request.Template != nil {
		return ValidateChannelTemplateRequest(*request.Template)
	}
	return nil
}
