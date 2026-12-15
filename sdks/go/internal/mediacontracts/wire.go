package mediacontracts

import (
	"bytes"
	"encoding/json"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Go shapes of the JSON messages frozen in docs/media-delivery.md. Field names and JSON types
// match the TypeScript schemas in src/wire.ts; nullable fields are pointers and are always
// written (null when absent), optional request fields carry omitempty.

// Schema versions and message types.
const (
	JoinSchema              = "media-join/v1"
	NodeRuntimeSchema       = "media-node-runtime/v1"
	CapacitySchema          = "media-capacity/v1"
	QoESchema               = "beam-media-qoe/v1"
	KeysSchema              = "beam-media-keys/v1"
	EdgeCertSchema          = "media-edge-cert/v1"
	EventsChannelLabel      = "beam.events.v1"
	TopologyUpdateType      = "media_topology_update"
	CapacityReportType      = "media_capacity_report"
	UsageReportType         = "media_usage_report"
	CertRequestType         = "media_cert_request"
	CertResultType          = "media_cert_result"
	SessionEventAckType     = "media_session_event_ack"
	CapacityReportAckType   = "media_capacity_report_ack"
	UsageReportAckType      = "media_usage_report_ack"
	CertRequestAckType      = "media_cert_request_ack"
	NodeOfferRequestType    = "media_node_offer_request"
	NodeOfferRequestAckType = "media_node_offer_request_ack"
	TrackSourcesHeader      = "Beam-Track-Sources"
	HLSTokenQueryParameter  = "token"
)

// WHEPReceiveSlotsMax is the receive slots every participant may hold on its WHEP connection,
// audio and video together (initial offer and renegotiations, section 8.5); a child relay's
// service-token connection may hold more (8.7). S63 does not change the SFU: a bot that must hear
// every voice asks for this many audio slots (D-B4); more audio publishers than this need a mixed
// program, which is not specified here.
const WHEPReceiveSlotsMax = 32

// Opus format parameters (section 8.5, S64). Publishers send OpusFmtpVoice for voice sources
// (microphone, screen_audio, custom); nodes answer a voice section with the publisher's own
// parameters, as before S64. Nodes answer a music section with OpusFmtpMusic (stereo, no DTX)
// whatever the offer says. WHEP audio receive slots are negotiated with OpusFmtpWHEPSlot on both
// sides (the receiver accepts stereo; it sends nothing, so no sprop-stereo).
const (
	OpusFmtpVoice    = "minptime=10;useinbandfec=1;usedtx=1"
	OpusFmtpMusic    = "minptime=10;useinbandfec=1;stereo=1;sprop-stereo=1"
	OpusFmtpWHEPSlot = "minptime=10;useinbandfec=1;stereo=1"
)

// WorkerFeatureMediaBots is the capacity report feature of S63-S65 (section 10, 17.4): the
// Worker's nodes accept the token claim kind and the source music, serve set_activities and carry
// participant kind and activities. With BEAM_MEDIA_BOTS_ENABLED Core places sfu, relay and
// transcode nodes only on Workers listing it.
const WorkerFeatureMediaBots = "media_bots"

// Features of S66-S69 (sections 10, 17.5), which Core announces in its capacity ack and a Worker
// lists only while it gets the announcement: usage_v2 (beam-media-usage/v2 with proofs, usage in
// topology views) and media_receipts (receipt grants and delivery receipts; only with usage_v2).
const (
	WorkerFeatureUsageV2       = "usage_v2"
	WorkerFeatureMediaReceipts = "media_receipts"
)

// WorkerFeatureNodeIncarnation is the feature of S74 (sections 9.9, 10): the Worker's nodes announce
// each process with the session event node_started. Negotiated as usage_v2 is: Core announces it in
// its capacity ack, the orchestrator forwards it only when it carries the event, and a Worker sends
// node_started and lists the feature only while its last ack announces it.
const WorkerFeatureNodeIncarnation = "node_incarnation"

// WorkerFeatureMediaRecord is the feature of S85 (sections 9.14, 10): the Worker runs
// record-sframe-v1 on its media.package role, and its vod packages, shields and edges serve SFrame
// recordings under /v1/rec/. Core places record nodes only on Workers listing it, and an SFrame
// recording's vod nodes too.
const WorkerFeatureMediaRecord = "media_record"

// OpusFmtpFor is the Opus fmtp a publisher sends for an audio section carrying source; the node
// answers music with it (S64).
func OpusFmtpFor(source string) string {
	if source == TrackSourceMusic {
		return OpusFmtpMusic
	}
	return OpusFmtpVoice
}

// Participant activities (S65), shown by apps as a consent badge: set with the event-channel
// command set_activities (the new set replaces the old one, at most ParticipantActivitiesMax
// unique values) and carried by the participant object, participant_updated and the webhook
// participant.updated.
const (
	ActivityRecording    = "recording"
	ActivityTranscribing = "transcribing"
	ActivityTranslating  = "translating"
	ActivityAssisting    = "assisting"
	// ParticipantActivitiesMax bounds a participant's activities.
	ParticipantActivitiesMax = 4
	// SetActivitiesMinIntervalMS: a participant's set_activities within this delay of its last
	// accepted one is answered rate_limited (S65).
	SetActivitiesMinIntervalMS = 1000
)

var (
	ParticipantActivities = []string{ActivityRecording, ActivityTranscribing, ActivityTranslating, ActivityAssisting}
	// BotOnlyActivities may be set only by a participant whose kind is bot; a human asking for one
	// gets error forbidden (S65).
	BotOnlyActivities = []string{ActivityRecording, ActivityTranscribing}
	// ErrParticipantKind is a participant kind other than human and bot (S63).
	ErrParticipantKind = errors.New("mediacontracts: participant kind is human or bot")
	// ErrActivities is an activity list that is not at most four unique known activities (S65).
	ErrActivities = errors.New("mediacontracts: activities are at most 4 unique values of recording, transcribing, translating, assisting")
)

// ValidateActivities checks an activity set: at most ParticipantActivitiesMax unique known values.
func ValidateActivities(activities []string) error {
	if len(activities) > ParticipantActivitiesMax {
		return ErrActivities
	}
	seen := map[string]bool{}
	for _, activity := range activities {
		if !contains(ParticipantActivities, activity) || seen[activity] {
			return ErrActivities
		}
		seen[activity] = true
	}
	return nil
}

// validParticipantKind accepts an absent kind (human) and the two kinds.
func validParticipantKind(kind string) bool { return kind == "" || contains(ParticipantKinds, kind) }

// SetActivitiesError is the origin sfu's decision on a set_activities command from the list and
// the sender's kind (S65): "invalid_command" for a list that is not 0 to 4 unique known
// activities, "forbidden" when a participant whose kind is not bot ("" = human) asks for
// recording or transcribing, "" otherwise. The node checks before it (a relay answers every
// command forbidden, naming itself) and after it (rate_limited within SetActivitiesMinIntervalMS
// of the last accepted command); a refused command leaves the set unchanged, an accepted one
// replaces it.
func SetActivitiesError(kind string, activities []string) string {
	if ValidateActivities(activities) != nil {
		return "invalid_command"
	}
	if kind != KindBot {
		for _, activity := range activities {
			if contains(BotOnlyActivities, activity) {
				return "forbidden"
			}
		}
	}
	return ""
}

// ---- Directory: POST /v1/media/join (section 8) ----

type RTTHint struct {
	Region string `json:"region"`
	RTTMS  int64  `json:"rtt_ms"`
}

type JoinClient struct {
	SDK      string `json:"sdk"`
	Platform string `json:"platform"` // browser | ios | android | server-go | server-python | server-node | cli | agent
}

type JoinRequest struct {
	SchemaVersion  string    `json:"schema_version"`
	Transport      string    `json:"transport"` // rtc | hls | record (S85) | auto
	RTTHints       []RTTHint `json:"rtt_hints,omitempty"`
	ExcludeNodeIDs []string  `json:"exclude_node_ids,omitempty"`
	// ExcludeEpoch is the topology_epoch of the join response the excluded nodes failed in (S56): the
	// directory ignores ExcludeNodeIDs once the session's epoch is past it (a node may be re-placed under its id).
	ExcludeEpoch *int64      `json:"exclude_epoch,omitempty"`
	Client       *JoinClient `json:"client,omitempty"`
	// ReceiptKey is the client's Ed25519 receipt public key, B64URL (S68): the directory binds it to
	// the admission and answers Receipts. A directory before S68 refuses it 400 unknown_field (field
	// receipt_key): the client joins again without it.
	ReceiptKey *string `json:"receipt_key,omitempty"`
}

type JoinEndpoint struct {
	NodeID string `json:"node_id"`
	Role   string `json:"role"`
	Region string `json:"region"`
	URL    string `json:"url"`
	Rank   int64  `json:"rank"`
}

type ICEServer struct {
	URLs       []string `json:"urls"`
	Username   *string  `json:"username"`
	Credential *string  `json:"credential"`
}

type JoinRTC struct {
	Publish    []JoinEndpoint `json:"publish"`
	Subscribe  []JoinEndpoint `json:"subscribe"`
	ICEServers []ICEServer    `json:"ice_servers"`
}

// RecordingMaxGenerations bounds the packager generations of one recording (section 9.5): Core
// starts a new recording after the 64th. A join response lists at most that many manifest keys.
const RecordingMaxGenerations = 64

// ManifestKey binds manifests: they carry this session_id (for a recording, the live session it
// was recorded from) and node_id (the packager), and verify with public_key. Generation is set
// for a recording only: the packager generation whose pages (under g<generation>/) the key signed.
type ManifestKey struct {
	NodeID     string `json:"node_id"`
	SessionID  string `json:"session_id"`
	PublicKey  string `json:"public_key"`
	Generation *int64 `json:"generation,omitempty"`
}

type JoinHLS struct {
	Edges         []JoinEndpoint `json:"edges"`
	ManifestKeys  []ManifestKey  `json:"manifest_keys"`
	ContentKeyURL *string        `json:"content_key_url"`
}

type JoinBeacon struct {
	URL        string `json:"url"`
	IntervalMS int64  `json:"interval_ms"`
}

type JoinResponse struct {
	SchemaVersion   string             `json:"schema_version"`
	SessionID       string             `json:"session_id"`
	ProjectID       *string            `json:"project_id"`
	DeliveryProfile string             `json:"delivery_profile"`
	Role            string             `json:"role"`
	Identity        string             `json:"identity"`
	TopologyEpoch   int64              `json:"topology_epoch"`
	ExpiresAtMS     int64              `json:"expires_at_ms"`
	Protection      TopologyProtection `json:"protection"`
	RTC             *JoinRTC           `json:"rtc"`
	HLS             *JoinHLS           `json:"hls"`
	Beacon          JoinBeacon         `json:"beacon"`
	// Receipts answers ReceiptKey (S68); nil when the directory issues no grant.
	Receipts *JoinReceipts `json:"receipts,omitempty"`
	// RecordingKey (S85): the recording key of a recorded e2ee session, for a publish or admin token;
	// its SDK seals every key epoch it installs to it (section 9.14). Nil otherwise.
	RecordingKey *JoinRecordingKey `json:"recording_key,omitempty"`
	// Record (S85): the join of an SFrame recording (transport record, section 9.14), with RTC and
	// HLS nil. Nil otherwise.
	Record *JoinRecord `json:"record,omitempty"`
}

// JoinReceipts is the receipt grant to give to nodes and how often to sign receipts (S68).
type JoinReceipts struct {
	Grant      string `json:"grant"`
	IntervalMS int64  `json:"interval_ms"`
}

// ReceiptGrantQueryParameter carries the receipt grant on the WHIP and WHEP POST and on the
// multivariant playlist; ReceiptConnectionHeader is the header of the 201 answer naming the
// connection to sign for (absent when the node bound no grant), S68.
const (
	ReceiptGrantQueryParameter = "receipt_grant"
	ReceiptConnectionHeader    = "Beam-Receipt-Connection"
)

// ReceiptPost is the body of POST <WHIP or WHEP resource>/receipt (section 8.5).
type ReceiptPost struct {
	Receipt string `json:"receipt"`
}

// HLSReceiptPost is the body of POST /v1/hls/<session_id>/receipt (section 12.4): a nil Receipt
// asks for the current connection only.
type HLSReceiptPost struct {
	Grant   string  `json:"grant"`
	Receipt *string `json:"receipt"`
}

// HLSReceiptAnswer is its 200 answer; Sequence is the last accepted receipt's, 0 when none.
type HLSReceiptAnswer struct {
	NodeID       string `json:"node_id"`
	ConnectionID string `json:"connection_id"`
	Sequence     int64  `json:"sequence"`
}

// ReceiptCommand sends one delivery receipt on the event channel (S68).
type ReceiptCommand struct {
	CommandHeader
	Receipt string `json:"receipt"`
}

// Validate checks the command's shape.
func (command ReceiptCommand) Validate() error { return validateReceiptText(command.Receipt) }

// APIError is the error body of every media HTTP route: {"error": code, "detail": text|null}.
// insufficient_credits (402) also carries credits_required and credits_available; unknown_field
// (400) carries Field, the first request key the route does not define (at most
// UnknownFieldMaxLength characters). A temporary refusal carries retry_after_ms, and the HTTP
// response a Retry-After header with the same delay in whole seconds (rounded up).
type APIError struct {
	Error            string   `json:"error"`
	Detail           *string  `json:"detail"`
	RetryAfterMS     *int64   `json:"retry_after_ms,omitempty"`
	CreditsRequired  *float64 `json:"credits_required,omitempty"`
	CreditsAvailable *float64 `json:"credits_available,omitempty"`
	Field            *string  `json:"field,omitempty"`
}

// UnknownFieldError is the code of a request naming a key its route does not define (400).
const (
	UnknownFieldError     = "unknown_field"
	UnknownFieldMaxLength = 128
)

// UnknownFieldName is the Field of an unknown_field error for a request key: the key, cut to
// UnknownFieldMaxLength UTF-16 units at a code point boundary (as the TypeScript helper); an
// empty key is reported as `""`.
func UnknownFieldName(key string) string {
	units := 0
	for index, point := range key {
		width := 1
		if point > 0xFFFF {
			width = 2
		}
		if units+width > UnknownFieldMaxLength {
			return key[:index]
		}
		units += width
	}
	if key == "" {
		return `""`
	}
	return key
}

var (
	apiErrorCodePattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)
	ackReasonPattern    = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)
	ackFeaturePattern   = regexp.MustCompile(`^[a-z0-9_.]{1,64}$`)
)

// ValidateAPIError applies mediaApiErrorSchema's rules beyond the Go type: a snake_case code, a
// detail of at most 1,024 bytes, credits_required and credits_available together and only on
// insufficient_credits, and field (1 to UnknownFieldMaxLength characters) exactly on unknown_field.
func ValidateAPIError(body APIError) error {
	if !apiErrorCodePattern.MatchString(body.Error) || (body.Detail != nil && len(*body.Detail) > 1024) ||
		(body.RetryAfterMS != nil && *body.RetryAfterMS < 0) {
		return ErrStrictJSON
	}
	credits := body.CreditsRequired != nil || body.CreditsAvailable != nil
	if credits && (body.Error != "insufficient_credits" || body.CreditsRequired == nil || body.CreditsAvailable == nil ||
		*body.CreditsRequired < 0 || *body.CreditsAvailable < 0) {
		return ErrStrictJSON
	}
	if (body.Error == UnknownFieldError) != (body.Field != nil) {
		return ErrStrictJSON
	}
	if body.Field != nil && (*body.Field == "" || utf16Length(*body.Field) > UnknownFieldMaxLength) {
		return ErrStrictJSON
	}
	return nil
}

func utf16Length(value string) int {
	units := 0
	for _, point := range value {
		units++
		if point > 0xFFFF {
			units++
		}
	}
	return units
}

// RetryAfterSeconds is the Retry-After header value of a refusal carrying retry_after_ms: whole
// seconds, rounded up, at least 1.
func RetryAfterSeconds(retryAfterMS int64) int64 {
	seconds := (retryAfterMS + 999) / 1000
	if seconds < 1 {
		return 1
	}
	return seconds
}

// ---- Node runtime announcement (section 6.4) ----

type NodeRuntime struct {
	SchemaVersion        string             `json:"schema_version"`
	Capability           string             `json:"capability"`
	NodeID               string             `json:"node_id"`
	WorkerID             string             `json:"worker_id"`
	NodeKey              string             `json:"node_key"`
	Endpoints            []TopologyEndpoint `json:"endpoints"`
	Hostname             *string            `json:"hostname"`
	TLSCertificateSHA256 *string            `json:"tls_certificate_sha256"`
	ExpiresAt            string             `json:"expires_at"`
	// Topology is the (epoch, revision) of the view the node enforces now (section 6.5); Core
	// counts a stream key as applied once the ingest node reports it (section 9.4). Optional.
	Topology *NodeTopologyVersion `json:"topology,omitempty"`
}

// NodeTopologyVersion is the (epoch, revision) of a topology view.
type NodeTopologyVersion struct {
	Epoch    int64 `json:"epoch"`
	Revision int64 `json:"revision"`
}

type NodeLoad struct {
	Publishers  int64   `json:"publishers"`
	Subscribers int64   `json:"subscribers"`
	IngressBPS  int64   `json:"ingress_bps"`
	EgressBPS   int64   `json:"egress_bps"`
	CPURatio    float64 `json:"cpu_ratio"`
}

// TopologyUpdate is media_topology_update (Runtime -> orchestrator -> Worker).
type TopologyUpdate struct {
	Type          string   `json:"type"`
	SchemaVersion string   `json:"schema_version"` // room-workload/v1
	Kind          string   `json:"kind"`           // room.media
	WorkloadID    string   `json:"workload_id"`
	UnitID        string   `json:"unit_id"`
	Epoch         int64    `json:"epoch"`
	Attempt       int64    `json:"attempt"`
	Topology      Topology `json:"topology"`
	SentAt        string   `json:"sent_at"`
}

// ---- Capacity report (section 10) ----

type PortRange struct {
	Min int64 `json:"min"`
	Max int64 `json:"max"`
}

type MediaPorts struct {
	HTTPS int64  `json:"https"`
	RTMP  *int64 `json:"rtmp"`
	RTMPS *int64 `json:"rtmps"`
	SRT   *int64 `json:"srt"`
}

type Bandwidth struct {
	DeclaredMbps int64  `json:"declared_mbps"`
	MeasuredMbps *int64 `json:"measured_mbps"`
	MeasuredAtMS *int64 `json:"measured_at_ms"`
}

type GPUEncoder struct {
	Vendor             string `json:"vendor"`
	Model              string `json:"model"`
	Encoder            string `json:"encoder"` // nvenc
	MaxEncoderSessions int64  `json:"max_encoder_sessions"`
}

type CacheCapacity struct {
	DiskBytes   int64 `json:"disk_bytes"`
	MemoryBytes int64 `json:"memory_bytes"`
}

type WorkerLoad struct {
	CPURatio        float64 `json:"cpu_ratio"`
	EgressMbps      int64   `json:"egress_mbps"`
	IngressMbps     int64   `json:"ingress_mbps"`
	Sessions        int64   `json:"sessions"`
	Subscribers     int64   `json:"subscribers"`
	EncoderSessions int64   `json:"encoder_sessions"`
	CacheUsedBytes  int64   `json:"cache_used_bytes"`
}

type WorkerCapacity struct {
	WorkerID     string         `json:"worker_id"`
	Roles        []string       `json:"roles"`
	RegionClaim  *string        `json:"region_claim"`
	PublicIPv4   *string        `json:"public_ipv4"`
	PublicIPv6   *string        `json:"public_ipv6"`
	UDPPortRange *PortRange     `json:"udp_port_range"`
	Ports        MediaPorts     `json:"ports"`
	Egress       Bandwidth      `json:"egress"`
	Ingress      Bandwidth      `json:"ingress"`
	GPU          *GPUEncoder    `json:"gpu"`
	Cache        *CacheCapacity `json:"cache"`
	Load         WorkerLoad     `json:"load"`
	EdgeHostname *string        `json:"edge_hostname"`
	// Certificates are the certificates the Worker serves now, one per host it holds (section 13):
	// SHA256 is the lowercase hex SHA-256 of the leaf (DER). Core counts a host ready only when it
	// is a valid certificate Core issued for the host's current assignment. Optional.
	Certificates []ServedCertificate `json:"certificates,omitempty"`
	// Features are contract features the Worker supports beyond its roles (section 10), unique, at
	// most 16, each ^[a-z0-9_.]{1,64}$; readers ignore unknown values. WorkerFeatureChannelIngest
	// (S60): Core places a channel session's ingest only on a Worker listing it. Optional.
	Features []string `json:"features,omitempty"`
}

// ServedCertificate is one certificate a Worker serves (section 13).
type ServedCertificate struct {
	Hostname string `json:"hostname"`
	SHA256   string `json:"sha256"`
}

// ServedCertificatesMax bounds WorkerCapacity.Certificates.
const ServedCertificatesMax = 64

type CapacityReport struct {
	Type               string           `json:"type"`
	SchemaVersion      string           `json:"schema_version"`
	OrchestratorHotkey string           `json:"orchestrator_hotkey"`
	ReportedAtMS       int64            `json:"reported_at_ms"`
	Workers            []WorkerCapacity `json:"workers"`
}

// ---- Acknowledgements of orchestrator -> Runtime media messages (section 16) ----

// MediaAckRetryableReasons are the refusal reasons the orchestrator treats as temporary (keep
// the message and send it again with backoff): Core's retry_later and the Runtime dispatcher's
// error replies while a media handler is not wired. Every other reason is final.
var MediaAckRetryableReasons = []string{"retry_later", "media_control_unavailable", "media_metering_unavailable",
	"media_usage_reports_unavailable", "event_failed"}

// MediaAckRetryable reports whether a refusal reason is temporary.
func MediaAckRetryable(reason string) bool { return contains(MediaAckRetryableReasons, reason) }

// MediaAck is the "<type>_ack" reply of media_capacity_report, media_usage_report,
// media_session_event, media_cert_request and media_node_offer_request: accepted (Duplicate:
// already stored) or refused with Reason. Workers (capacity ack only) is the number of Workers
// Core stored; EdgeDomain (capacity ack only, D-C3) is Core's edge domain, from which each Worker
// derives its edge host <label>.edge.<edge_domain>, absent when Core has none; HandledBy (cert
// ack only) names the service that answers with media_cert_result; Offer (node offer request ack
// only, set exactly when accepted) is the complete fresh room_workload_offer of the requested
// attempt.
type MediaAck struct {
	Type       string  `json:"type"`
	Accepted   bool    `json:"accepted"`
	Duplicate  *bool   `json:"duplicate,omitempty"`
	Reason     *string `json:"reason,omitempty"`
	Workers    *int64  `json:"workers,omitempty"`
	EdgeDomain *string `json:"edge_domain,omitempty"`
	// CertificatesRequired (capacity ack only, section 13): host names held by Workers of the
	// report for which Core has no valid certificate issued since the host was assigned; the
	// Worker holding one sends a new CSR with a new key even when its stored certificate looks valid.
	CertificatesRequired []string        `json:"certificates_required,omitempty"`
	HandledBy            *string         `json:"handled_by,omitempty"`
	Offer                json.RawMessage `json:"offer,omitempty"`
	// Features (capacity ack only, S69) are the features Core announces (usage_v2, media_receipts,
	// node_incarnation); readers ignore values they do not know. An orchestrator forwards only those it
	// carries itself.
	Features []string `json:"features,omitempty"`
}

// ValidateMediaAck applies the rules of mediaControlAckSchemas beyond the Go type: a known ack
// type; a refusal names a snake_case reason and is never a duplicate, an accepted ack names no
// reason; Workers and EdgeDomain (a domain of two or more labels) only on the capacity ack,
// HandledBy only on the cert request ack, Offer only on the node offer request ack (where
// ValidateMediaNodeOfferAck checks it against its request).
func ValidateMediaAck(ack MediaAck) error {
	const ackFeaturesMax = 16
	switch ack.Type {
	case CapacityReportAckType, UsageReportAckType, SessionEventAckType, CertRequestAckType, NodeOfferRequestAckType:
	default:
		return ErrStrictJSON
	}
	if ack.Accepted == (ack.Reason != nil) || (ack.Reason != nil && !ackReasonPattern.MatchString(*ack.Reason)) ||
		(!ack.Accepted && ack.Duplicate != nil && *ack.Duplicate) {
		return ErrStrictJSON
	}
	if ack.Type != CapacityReportAckType && (ack.Workers != nil || ack.EdgeDomain != nil || ack.CertificatesRequired != nil || ack.Features != nil) {
		return ErrStrictJSON
	}
	if ack.Features != nil && (len(ack.Features) == 0 || len(ack.Features) > ackFeaturesMax) {
		return ErrStrictJSON
	}
	for index, feature := range ack.Features {
		if !ackFeaturePattern.MatchString(feature) || contains(ack.Features[:index], feature) {
			return ErrStrictJSON
		}
	}
	if ack.CertificatesRequired != nil && (len(ack.CertificatesRequired) == 0 || len(ack.CertificatesRequired) > CertificatesRequiredMax) {
		return ErrStrictJSON
	}
	for _, hostname := range ack.CertificatesRequired {
		if !ValidHostname(hostname) {
			return ErrStrictJSON
		}
	}
	if ack.EdgeDomain != nil && (!ValidHostname(*ack.EdgeDomain) || !strings.Contains(*ack.EdgeDomain, ".")) {
		return ErrStrictJSON
	}
	if ack.Workers != nil && *ack.Workers < 0 {
		return ErrStrictJSON
	}
	if ack.Type != CertRequestAckType && ack.HandledBy != nil {
		return ErrStrictJSON
	}
	if ack.Type != NodeOfferRequestAckType && len(ack.Offer) != 0 {
		return ErrStrictJSON
	}
	return nil
}

// MediaNodeOfferRequestReasons are why an orchestrator asks for a fresh node offer.
var MediaNodeOfferRequestReasons = []string{"worker_reconnected", "worker_restarted", "orchestrator_restarted", "redelivery"}

// MediaNodeOfferRefusals are the final refusals of a media_node_offer_request (retry_later is
// the temporary one): the orchestrator drops the attempt and does not deliver it.
var MediaNodeOfferRefusals = []string{"invalid_payload", "unknown_workload", "workload_ended", "workload_retired", "stale_attempt",
	"orchestrator_binding_mismatch"}

// MediaNodeOfferRequest is media_node_offer_request (orchestrator -> Runtime, sections 6.4 and
// 16): before it delivers a node workload attempt to a Worker again (a Worker that reconnected or
// restarted, an orchestrator that restarted, any re-delivery of an attempt it delivered once),
// the orchestrator asks Core for a fresh offer of that same attempt instead of replaying the
// offer it holds. Core answers media_node_offer_request_ack with Offer: the attempt's offer with
// a new media_sequence_floor, a fresh service token, the current topology view and a fresh bucket
// grant, which replaces the held one.
type MediaNodeOfferRequest struct {
	Type          string  `json:"type"`
	SchemaVersion string  `json:"schema_version"`
	Kind          string  `json:"kind"`
	WorkloadID    string  `json:"workload_id"`
	UnitID        string  `json:"unit_id"`
	Epoch         int64   `json:"epoch"`
	Attempt       int64   `json:"attempt"`
	WorkerID      *string `json:"worker_id"`
	Reason        string  `json:"reason"`
	RequestedAt   string  `json:"requested_at"`
}

// ValidateMediaNodeOfferAck checks a media_node_offer_request_ack against its request: a refusal
// names its reason and carries no offer; an accepted ack carries the offer of the requested
// workload, unit, epoch and attempt (its full validation is the room-workload offer schema).
func ValidateMediaNodeOfferAck(ack MediaAck, request MediaNodeOfferRequest) error {
	if ack.Type != NodeOfferRequestAckType || ack.Duplicate != nil || ValidateMediaAck(ack) != nil {
		return ErrStrictJSON
	}
	if !ack.Accepted {
		if ack.Reason == nil || *ack.Reason == "" || len(ack.Offer) != 0 {
			return ErrStrictJSON
		}
		return nil
	}
	if ack.Reason != nil || len(ack.Offer) == 0 {
		return ErrStrictJSON
	}
	var head struct {
		Type       string `json:"type"`
		Kind       string `json:"kind"`
		WorkloadID string `json:"workload_id"`
		UnitID     string `json:"unit_id"`
		Epoch      int64  `json:"epoch"`
		Attempt    int64  `json:"attempt"`
	}
	if err := json.Unmarshal(ack.Offer, &head); err != nil {
		return err
	}
	if head.Type != "room_workload_offer" || head.Kind != "room.media" || head.WorkloadID != request.WorkloadID ||
		head.UnitID != request.UnitID || head.Epoch != request.Epoch || head.Attempt != request.Attempt {
		return ErrStrictJSON
	}
	return nil
}

// ---- Recordings in node details and Core-issued bucket access (sections 6.4, 9.5) ----

// NodeRecording is the recording of a package node's details. A recording package node (live)
// writes generation Generation (nil: 1) under <bucket_prefix>g<generation>/; a vod package node
// serves the recording and stitches generations 1 to Generations in order.
type NodeRecording struct {
	RecordingID  string `json:"recording_id"`
	BucketPrefix string `json:"bucket_prefix"`
	Generation   *int64 `json:"generation,omitempty"`
	Generations  *int64 `json:"generations,omitempty"`
}

// BucketAccess is bucket_access of a recording or vod package node's details (D-C5, S33): Core's
// least-privilege grant (BucketGrantFor: PUT on a writer's generation prefix, GET on a vod
// package's recording prefix) through a signer or a temporary credential (exactly one is set),
// lasting at least until the node's lease ends. The signer enforces Methods and Prefix.
type BucketAccess struct {
	Prefix     string            `json:"prefix"`
	Methods    []string          `json:"methods"` // PUT | GET
	Signer     *BucketSigner     `json:"signer"`
	Credential *BucketCredential `json:"credential"`
}

// RecordingFileSchema is the schema_version of recording.json.
const RecordingFileSchema = "beam-media-recording/v1"

// RecordingCheckpointDefaultS is the default checkpoint interval of a recording generation
// (Worker --media-recording-checkpoint-s, 60-3,600).
const RecordingCheckpointDefaultS = 300

// RecordingFile is recording.json of one generation (section 9.5), rewritten at every checkpoint
// (Complete false) and when the generation ends (Complete true).
type RecordingFile struct {
	SchemaVersion   string   `json:"schema_version"`
	RecordingID     string   `json:"recording_id"`
	SessionID       string   `json:"session_id"`
	Generation      int64    `json:"generation"`
	PackagerNodeID  string   `json:"packager_node_id"`
	PackagerNodeKey string   `json:"packager_node_key"`
	Complete        bool     `json:"complete"`
	DurationMS      int64    `json:"duration_ms"`
	Bytes           int64    `json:"bytes"`
	Renditions      []string `json:"renditions"`
	UpdatedAtMS     int64    `json:"updated_at_ms"`
}

// BucketSigner signs one object request at a time: POST BucketSignRequest to URL with
// Authorization: Bearer Token, get BucketSignResponse.
type BucketSigner struct {
	URL         string `json:"url"`
	Token       string `json:"token"`
	ExpiresAtMS int64  `json:"expires_at_ms"`
}

// BucketCredential is a temporary S3-compatible credential for the prefix (SigV4 with the
// session token).
type BucketCredential struct {
	Endpoint        string `json:"endpoint"`
	Bucket          string `json:"bucket"`
	Region          string `json:"region"`
	AccessKeyID     string `json:"access_key_id"`
	SecretAccessKey string `json:"secret_access_key"`
	SessionToken    string `json:"session_token"`
	ExpiresAtMS     int64  `json:"expires_at_ms"`
}

// BucketSignRequest is what a Worker POSTs to the signer: one object request under the prefix.
type BucketSignRequest struct {
	Method      string  `json:"method"` // PUT | GET
	Key         string  `json:"key"`
	ContentType *string `json:"content_type"`
	// ContentLength is the exact body size of a PUT, within BucketObjectMaxBytes of the key; null
	// for a GET. The signer presigns that length, so the store refuses a larger body.
	ContentLength *int64 `json:"content_length"`
}

// BucketSignResponse is the signer's answer: a presigned https URL, the headers to send with it
// and its expiry.
type BucketSignResponse struct {
	URL         string            `json:"url"`
	Headers     map[string]string `json:"headers"`
	ExpiresAtMS int64             `json:"expires_at_ms"`
}

// UsageReportMessage carries one signed usage report (Worker -> orchestrator -> Core).
type UsageReportMessage struct {
	Type          string         `json:"type"`
	SchemaVersion string         `json:"schema_version"`
	WorkloadID    string         `json:"workload_id"`
	NodeID        string         `json:"node_id"`
	Report        SignedEnvelope `json:"report"`
}

// ---- Certificates (section 13) ----

type CertRequest struct {
	Type          string `json:"type"`
	SchemaVersion string `json:"schema_version"`
	RequestID     string `json:"request_id"`
	WorkerID      string `json:"worker_id"`
	Hostname      string `json:"hostname"`
	CSRPEM        string `json:"csr_pem"`
	RequestedAtMS int64  `json:"requested_at_ms"`
}

type CertResult struct {
	Type           string  `json:"type"`
	SchemaVersion  string  `json:"schema_version"`
	RequestID      string  `json:"request_id"`
	WorkerID       string  `json:"worker_id"`
	Hostname       string  `json:"hostname"`
	Status         string  `json:"status"` // issued | refused
	CertificatePEM *string `json:"certificate_pem"`
	NotBeforeMS    *int64  `json:"not_before_ms"`
	NotAfterMS     *int64  `json:"not_after_ms"`
	RenewAfterMS   *int64  `json:"renew_after_ms"`
	Reason         *string `json:"reason"`
}

// ---- Key provider (section 7.6) and protected-mode content keys (section 12) ----

type EpochKey struct {
	Epoch   int64  `json:"epoch"`
	BaseKey string `json:"base_key"` // 32 lowercase hex characters
}

type MediaKeys struct {
	SchemaVersion  string     `json:"schema_version"`
	SessionID      string     `json:"session_id"`
	CipherSuite    int64      `json:"cipher_suite"`
	SenderIndex    int64      `json:"sender_index"`
	SenderSlot     int64      `json:"sender_slot"`
	CurrentEpoch   int64      `json:"current_epoch"`
	Keys           []EpochKey `json:"keys"`
	RefreshAfterMS int64      `json:"refresh_after_ms"`
}

type ClearKeyRequest struct {
	KIDs []string `json:"kids"`
	Type string   `json:"type"`
}

type ClearKey struct {
	KTY string `json:"kty"`
	KID string `json:"kid"`
	K   string `json:"k"`
}

type ClearKeyResponse struct {
	Keys []ClearKey `json:"keys"`
	Type string     `json:"type"`
}

type ContentKey struct {
	KeyID string `json:"key_id"` // 32 hex
	Key   string `json:"key"`    // 32 hex
	IV    string `json:"iv"`     // 32 hex, constant per key (cbcs)
}

// ---- QoE beacon (section 9) ----

type QoEErrorCount struct {
	Code  string `json:"code"`
	Count int64  `json:"count"`
}

type QoEBeacon struct {
	SchemaVersion string          `json:"schema_version"`
	SessionID     string          `json:"session_id"`
	NodeID        string          `json:"node_id"`
	Transport     string          `json:"transport"` // rtc | hls
	PeriodStartMS int64           `json:"period_start_ms"`
	PeriodEndMS   int64           `json:"period_end_ms"`
	BytesReceived int64           `json:"bytes_received"`
	MediaMS       int64           `json:"media_ms"`
	Stalls        int64           `json:"stalls"`
	StallMS       int64           `json:"stall_ms"`
	RTTMS         *int64          `json:"rtt_ms"`
	JitterMS      *int64          `json:"jitter_ms"`
	PacketLossPPM *int64          `json:"packet_loss_ppm"`
	LatencyMS     *int64          `json:"latency_ms"`
	FramesDecoded *int64          `json:"frames_decoded"`
	FramesDropped *int64          `json:"frames_dropped"`
	BitrateBPS    *int64          `json:"bitrate_bps"`
	RenditionID   *string         `json:"rendition_id"`
	EdgeSwitches  int64           `json:"edge_switches"`
	Errors        []QoEErrorCount `json:"errors"`
	Client        JoinClient      `json:"client"`
}

// ---- SFU data channel beam.events.v1 (section 8.4) ----

type Participant struct {
	ParticipantID string  `json:"participant_id"`
	Identity      string  `json:"identity"`
	Name          *string `json:"name"`
	Role          string  `json:"role"`
	Meta          *string `json:"meta"`
	JoinedAtMS    int64   `json:"joined_at_ms"`
	// Kind (S63) is the kind claim of the token that created the participant; nodes write it only
	// for a bot ("" = human).
	Kind string `json:"kind,omitempty"`
	// Activities (S65) is the participant's current set, written only when not empty.
	Activities []string `json:"activities,omitempty"`
}

// ParticipantKind is the participant's kind, KindHuman when absent (S63).
func (participant Participant) ParticipantKind() string {
	if participant.Kind == "" {
		return KindHuman
	}
	return participant.Kind
}

// ValidateParticipant checks the S63 and S65 fields of a participant object.
func ValidateParticipant(participant Participant) error {
	if !validParticipantKind(participant.Kind) {
		return ErrParticipantKind
	}
	return ValidateActivities(participant.Activities)
}

type SimulcastLayer struct {
	RID           string `json:"rid"`
	Spatial       int64  `json:"spatial"`
	Width         int64  `json:"width"`
	Height        int64  `json:"height"`
	MaxBitrateBPS int64  `json:"max_bitrate_bps"`
}

type Track struct {
	TrackID       string           `json:"track_id"`
	ParticipantID string           `json:"participant_id"`
	Kind          string           `json:"kind"`   // audio | video
	Source        string           `json:"source"` // microphone | camera | screen | screen_audio | custom | music
	Codec         string           `json:"codec"`  // opus | vp8 | vp9 | h264 | h265 | av1
	Muted         bool             `json:"muted"`
	Layers        []SimulcastLayer `json:"layers"`
	// State (optional, S54) is TrackDetached while the publisher reconnects within its grace
	// (section 8.6), with GraceUntilMS; absent (or TrackLive) otherwise, without GraceUntilMS.
	State        string `json:"state,omitempty"`
	GraceUntilMS *int64 `json:"grace_until_ms,omitempty"`
}

// Track states (S54): a detached track's publisher reconnects within the node's grace and the track
// carries no media until it is live again or unpublished.
const (
	TrackLive     = "live"
	TrackDetached = "detached"
)

// Detached reports a track whose publisher is in its reconnect grace (S54).
func (track Track) Detached() bool { return track.State == TrackDetached }

type Speaker struct {
	ParticipantID string `json:"participant_id"`
	TrackID       string `json:"track_id"`
	LevelDBov     int64  `json:"level_dbov"`
}

type Layer struct {
	Spatial  int64 `json:"spatial"`
	Temporal int64 `json:"temporal"`
}

// Server events of beam.events.v1. Every server message starts with the EventHeader fields
// (type, seq from 1 per channel, ts_ms); client commands carry type and id. Nullable fields
// are pointers and are always written.

type EventHeader struct {
	Type string `json:"type"`
	Seq  int64  `json:"seq"`
	TSMS int64  `json:"ts_ms"`
}

type WelcomeEvent struct {
	EventHeader
	ParticipantID    string        `json:"participant_id"`
	Identity         string        `json:"identity"`
	Role             string        `json:"role"`
	SessionID        string        `json:"session_id"`
	NodeID           string        `json:"node_id"`
	TopologyEpoch    int64         `json:"topology_epoch"`
	Participants     []Participant `json:"participants"`
	Tracks           []Track       `json:"tracks"`
	Listeners        int64         `json:"listeners"`
	SnapshotComplete bool          `json:"snapshot_complete"`
}

// Event channel limits (section 8.4).
const (
	EventMessageMaxBytes         = 262_144
	EventSnapshotMaxParticipants = 100
	EventSnapshotMaxTracks       = 200
)

// SnapshotEvent continues a welcome snapshot that did not fit one message.
type SnapshotEvent struct {
	EventHeader
	Participants []Participant `json:"participants"`
	Tracks       []Track       `json:"tracks"`
	Complete     bool          `json:"complete"`
}

// ListenerCountEvent gives the number of listeners (subscribe-only participants) of the session.
type ListenerCountEvent struct {
	EventHeader
	Listeners int64 `json:"listeners"`
}

type ParticipantEvent struct { // participant_joined, participant_updated
	EventHeader
	Participant Participant `json:"participant"`
}

type ParticipantLeftEvent struct {
	EventHeader
	ParticipantID string `json:"participant_id"`
	Reason        string `json:"reason"` // left | kicked | timeout | token_revoked | token_expired | moved
}

type TrackPublishedEvent struct {
	EventHeader
	Track Track `json:"track"`
}

type TrackUnpublishedEvent struct {
	EventHeader
	TrackID       string `json:"track_id"`
	ParticipantID string `json:"participant_id"`
}

type TrackMutedEvent struct {
	EventHeader
	TrackID       string `json:"track_id"`
	ParticipantID string `json:"participant_id"`
	Muted         bool   `json:"muted"`
}

// TrackStateEvent (track_state, S54): the track's publisher lost its connection (detached, until
// GraceUntilMS) or reconnected within the grace (live, GraceUntilMS null).
type TrackStateEvent struct {
	EventHeader
	TrackID       string `json:"track_id"`
	ParticipantID string `json:"participant_id"`
	State         string `json:"state"` // live | detached
	GraceUntilMS  *int64 `json:"grace_until_ms"`
}

// ErrTrackState is a track_state whose grace_until_ms is not set exactly when it is detached (S54).
var ErrTrackState = errors.New("mediacontracts: track_state grace_until_ms is set exactly when state is detached")

// Validate checks a track_state's state and that grace_until_ms is set exactly when detached (S54).
func (event TrackStateEvent) Validate() error {
	if (event.State != TrackLive && event.State != TrackDetached) || (event.State == TrackDetached) != (event.GraceUntilMS != nil) {
		return ErrTrackState
	}
	return nil
}

type ActiveSpeakersEvent struct {
	EventHeader
	Speakers   []Speaker `json:"speakers"`
	DominantID *string   `json:"dominant_id"`
}

type SlotAssignedEvent struct {
	EventHeader
	MID           string `json:"mid"`
	TrackID       string `json:"track_id"`
	ParticipantID string `json:"participant_id"`
}

type SlotReleasedEvent struct {
	EventHeader
	MID string `json:"mid"`
}

type LayerChangedEvent struct {
	EventHeader
	TrackID       string `json:"track_id"`
	ParticipantID string `json:"participant_id"`
	Layer         Layer  `json:"layer"`
	Reason        string `json:"reason"` // bandwidth | request | publisher
}

type MigrateEvent struct {
	EventHeader
	Reason  string `json:"reason"` // drain | epoch | rebalance
	AfterMS int64  `json:"after_ms"`
}

type ConnectionClosedEvent struct {
	EventHeader
	Reason string `json:"reason"` // replaced | kicked | token_revoked | draining | receipt_missing | receipt_mismatch (S68)
	// ConnectionID (S68) is the usage connection that ends, sent only to a connection that presented a
	// receipt grant; nil: this channel's.
	ConnectionID *string `json:"connection_id,omitempty"`
}

type KickedEvent struct {
	EventHeader
	Reason string `json:"reason"`
}

type AnswerEvent struct {
	EventHeader
	ID  string `json:"id"`
	SDP string `json:"sdp"`
}

type AckEvent struct {
	EventHeader
	ID string `json:"id"`
}

type ErrorEvent struct {
	EventHeader
	ID     *string `json:"id"`
	Code   string  `json:"code"`
	Detail *string `json:"detail"`
}

// Client commands of beam.events.v1.

type CommandHeader struct {
	Type string `json:"type"`
	ID   string `json:"id"`
}

type SubscribeCommand struct {
	CommandHeader
	TrackID     string  `json:"track_id"`
	MID         *string `json:"mid"`
	MaxSpatial  *int64  `json:"max_spatial"`
	MaxTemporal *int64  `json:"max_temporal"`
	Width       *int64  `json:"width"`
	Height      *int64  `json:"height"`
	RID         *string `json:"rid"` // relay mode only
}

type UnsubscribeCommand struct {
	CommandHeader
	TrackID string `json:"track_id"`
}

type MuteCommand struct {
	CommandHeader
	TrackID string `json:"track_id"`
	Muted   bool   `json:"muted"`
}

type MuteParticipantCommand struct {
	CommandHeader
	ParticipantID string  `json:"participant_id"`
	TrackID       *string `json:"track_id"`
}

type KickCommand struct {
	CommandHeader
	ParticipantID string  `json:"participant_id"`
	Reason        *string `json:"reason"`
}

type OfferCommand struct {
	CommandHeader
	SDP string `json:"sdp"`
}

// ListenerReportMax is the largest count one relay may report; counts are display only and a
// parent clamps each child's report to it (section 8.7).
const ListenerReportMax = 1_000_000

// ListenerReportCommand (relay mode only): the relay's listener total, its own listeners plus
// its relay children's latest reports, sent to its parent on change at most every 5 s (D-C7).
type ListenerReportCommand struct {
	CommandHeader
	Listeners int64 `json:"listeners"`
}

// SetActivitiesCommand (S65) replaces the sender's own activities (empty clears them); any role
// may send it. Nodes answer ack, or error with SetActivitiesError's code.
type SetActivitiesCommand struct {
	CommandHeader
	Activities []string `json:"activities"`
}

// Validate checks the command's shape: at most four unique known activities.
func (command SetActivitiesCommand) Validate() error { return ValidateActivities(command.Activities) }

// ICEResponse is GET /v1/rtc/<session_id>/ice on an sfu or relay node.
type ICEResponse struct {
	ICEServers  []ICEServer `json:"ice_servers"`
	ExpiresAtMS int64       `json:"expires_at_ms"`
}

// ---- Session events: node -> Core (section 9.9) ----

const (
	SessionEventType   = "media_session_event"
	SessionEventSchema = "media-session-event/v1"
)

// SessionEvent is media_session_event. Event holds one of the *Body types below (its "kind"
// selects which); decode it with DecodeSessionEventBody.
// SessionEventIDPattern is the event_id of a node event (section 9.9): ev-e<epoch>a<attempt>-<n>
// with the workload attempt's recovery epoch and attempt and a per-attempt part, at most 64
// characters; Core refuses a recording event of another attempt (stale_attempt).
var SessionEventIDPattern = regexp.MustCompile(`^ev-e[1-9][0-9]{0,8}a[1-9][0-9]{0,8}-[A-Za-z0-9_-]{1,40}$`)

// SessionEventID builds the event_id of a node event: ev-e<epoch>a<attempt>-<part>.
func SessionEventID(epoch, attempt int64, part string) string {
	return "ev-e" + strconv.FormatInt(epoch, 10) + "a" + strconv.FormatInt(attempt, 10) + "-" + part
}

type SessionEvent struct {
	Type          string          `json:"type"`
	SchemaVersion string          `json:"schema_version"`
	WorkloadID    string          `json:"workload_id"`
	NodeID        string          `json:"node_id"`
	SessionID     string          `json:"session_id"`
	EventID       string          `json:"event_id"`
	OccurredAtMS  int64           `json:"occurred_at_ms"`
	Event         json.RawMessage `json:"event"`
}

type ParticipantJoinedBody struct {
	Kind          string  `json:"kind"`
	ParticipantID string  `json:"participant_id"`
	Identity      string  `json:"identity"`
	Role          string  `json:"role"`
	TokenNonce    *string `json:"token_nonce"`
	Name          *string `json:"name"`
	Meta          *string `json:"meta"`
	// ParticipantKind (S63; Kind is the body's tag) is written only for a bot ("" = human).
	ParticipantKind string `json:"participant_kind,omitempty"`
}

type ParticipantLeftBody struct {
	Kind          string `json:"kind"`
	ParticipantID string `json:"participant_id"`
	Identity      string `json:"identity"`
	Reason        string `json:"reason"`
}

// ParticipantUpdatedBody reports a role or activities change.
type ParticipantUpdatedBody struct {
	Kind          string `json:"kind"`
	ParticipantID string `json:"participant_id"`
	Identity      string `json:"identity"`
	Role          string `json:"role"`
	// ParticipantKind as in ParticipantJoinedBody; Activities (S65) is the whole current set,
	// written only when not empty.
	ParticipantKind string   `json:"participant_kind,omitempty"`
	Activities      []string `json:"activities,omitempty"`
}

type TrackPublishedBody struct {
	Kind          string `json:"kind"`
	ParticipantID string `json:"participant_id"`
	Identity      string `json:"identity"`
	TrackID       string `json:"track_id"`
	TrackKind     string `json:"track_kind"`
	Source        string `json:"source"`
	Codec         string `json:"codec"` // opus | vp8 | vp9 | h264 | h265 | av1
}

type TrackUnpublishedBody struct {
	Kind          string `json:"kind"`
	ParticipantID string `json:"participant_id"`
	TrackID       string `json:"track_id"`
}

type KickBody struct {
	Kind          string  `json:"kind"`
	ParticipantID string  `json:"participant_id"`
	Identity      string  `json:"identity"`
	ByIdentity    string  `json:"by_identity"`
	TokenExp      int64   `json:"token_exp"`
	Reason        *string `json:"reason"`
}

type IngestConnectedBody struct {
	Kind        string  `json:"kind"`
	Protocol    string  `json:"protocol"`
	StreamKeyID *string `json:"stream_key_id"`
	TokenNonce  *string `json:"token_nonce"`
}

// IngestDisconnectReasons are the reasons of ingest_disconnected and the ingest.disconnected
// webhook (section 9.9). IngestSourceIncompatible: a source ladder session (S52) got a source it
// cannot copy (not H.264, a profile players cannot decode, above the ladder's caps, keyframes too
// far apart, no video).
var IngestDisconnectReasons = []string{"ended", "revoked", "timeout", "replaced", IngestSourceIncompatible}

const IngestSourceIncompatible = "source_incompatible"

type IngestDisconnectedBody struct {
	Kind        string  `json:"kind"`
	Protocol    string  `json:"protocol"`
	StreamKeyID *string `json:"stream_key_id"`
	Reason      string  `json:"reason"`
}

type RecordingStartedBody struct {
	Kind        string `json:"kind"`
	RecordingID string `json:"recording_id"`
}

type RecordingReadyBody struct {
	Kind         string `json:"kind"`
	RecordingID  string `json:"recording_id"`
	DurationMS   int64  `json:"duration_ms"`
	Bytes        int64  `json:"bytes"`
	ManifestPath string `json:"manifest_path"`
}

type RecordingFailedBody struct {
	Kind        string `json:"kind"`
	RecordingID string `json:"recording_id"`
	Reason      string `json:"reason"`
}

// NodeStartedBody is the first event of a node process (S74, section 9.9): IncarnationID is random
// per process (NodeIncarnationIDPattern, at least 128 bits) and never persisted. Core drops what
// earlier processes of the workload reported after the publisher reconnect grace (8.6).
type NodeStartedBody struct {
	Kind          string `json:"kind"`
	IncarnationID string `json:"incarnation_id"`
}

// NodeIncarnationIDPattern is node_started's incarnation_id (S74).
var NodeIncarnationIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{22,64}$`)

var sessionEventBodies = map[string]func() any{
	"participant_joined": func() any { return &ParticipantJoinedBody{} }, "participant_left": func() any { return &ParticipantLeftBody{} },
	"participant_updated": func() any { return &ParticipantUpdatedBody{} }, "track_published": func() any { return &TrackPublishedBody{} },
	"track_unpublished": func() any { return &TrackUnpublishedBody{} }, "kick": func() any { return &KickBody{} },
	"ingest_connected": func() any { return &IngestConnectedBody{} }, "ingest_disconnected": func() any { return &IngestDisconnectedBody{} },
	"recording_started": func() any { return &RecordingStartedBody{} }, "recording_ready": func() any { return &RecordingReadyBody{} },
	"recording_failed": func() any { return &RecordingFailedBody{} }, "node_started": func() any { return &NodeStartedBody{} },
}

// RecordingManifestPathPattern is recording_ready's manifest_path: <bucket_prefix>g<generation>/master.m3u8
// of a package node, or <bucket_prefix>g<generation>/recording.json of a record node (S85).
var RecordingManifestPathPattern = regexp.MustCompile(`^media/[A-Za-z0-9_/-]{1,512}/g([1-9]|[1-5][0-9]|6[0-4])/(master\.m3u8|recording\.json)$`)

// ValidateSessionEvent applies the rules of mediaSessionEventSchema that Go types do not carry:
// the type and schema version, the event_id format (SessionEventIDPattern), a body of a known kind
// that decodes strictly, recording_ready's manifest path <bucket_prefix>g<generation>/master.m3u8 and
// node_started's incarnation_id (NodeIncarnationIDPattern).
func ValidateSessionEvent(event SessionEvent) error {
	if event.Type != SessionEventType || event.SchemaVersion != SessionEventSchema || len(event.EventID) > 64 ||
		!SessionEventIDPattern.MatchString(event.EventID) {
		return ErrStrictJSON
	}
	body, err := DecodeSessionEventBody(event.Event)
	if err != nil {
		return err
	}
	if ready, ok := body.(*RecordingReadyBody); ok && !RecordingManifestPathPattern.MatchString(ready.ManifestPath) {
		return ErrStrictJSON
	}
	if disconnected, ok := body.(*IngestDisconnectedBody); ok && !contains(IngestDisconnectReasons, disconnected.Reason) {
		return ErrStrictJSON
	}
	if started, ok := body.(*NodeStartedBody); ok && !NodeIncarnationIDPattern.MatchString(started.IncarnationID) {
		return ErrStrictJSON
	}
	if joined, ok := body.(*ParticipantJoinedBody); ok && !validParticipantKind(joined.ParticipantKind) {
		return ErrParticipantKind
	}
	if updated, ok := body.(*ParticipantUpdatedBody); ok {
		if !validParticipantKind(updated.ParticipantKind) {
			return ErrParticipantKind
		}
		return ValidateActivities(updated.Activities)
	}
	return nil
}

// ValidateMediaNodeOfferRequest applies mediaNodeOfferRequestSchema's value rules.
func ValidateMediaNodeOfferRequest(request MediaNodeOfferRequest) error {
	if request.Type != NodeOfferRequestType || request.SchemaVersion != "room-workload/v1" || request.Kind != "room.media" ||
		request.WorkloadID == "" || len(request.WorkloadID) > 256 || request.UnitID == "" || len(request.UnitID) > 256 ||
		request.Epoch < 1 || request.Attempt < 1 || !contains(MediaNodeOfferRequestReasons, request.Reason) ||
		(request.WorkerID != nil && !printablePattern.MatchString(*request.WorkerID)) {
		return ErrStrictJSON
	}
	if _, err := time.Parse(time.RFC3339Nano, request.RequestedAt); err != nil {
		return err
	}
	return nil
}

// DecodeSessionEventBody strictly decodes an event body into its *Body type by its kind.
func DecodeSessionEventBody(raw json.RawMessage) (any, error) {
	var head struct {
		Kind string `json:"kind"`
	}
	if err := json.Unmarshal(raw, &head); err != nil {
		return nil, err
	}
	factory, ok := sessionEventBodies[head.Kind]
	if !ok {
		return nil, ErrStrictJSON
	}
	body := factory()
	return body, UnmarshalStrict(raw, body)
}

// ---- Webhooks (section 9.6) ----

// WebhookEvent is a webhook body; Data holds the data type of Type.
type WebhookEvent struct {
	ID        string          `json:"id"`
	Type      string          `json:"type"`
	CreatedAt string          `json:"created_at"`
	ProjectID string          `json:"project_id"`
	Data      json.RawMessage `json:"data"`
}

type SessionStartedData struct {
	SessionID       string `json:"session_id"`
	DeliveryProfile string `json:"delivery_profile"`
	StartedAt       string `json:"started_at"`
}
type SessionEndedData struct {
	SessionID string `json:"session_id"`
	EndedAt   string `json:"ended_at"`
	Reason    string `json:"reason"`
}
type ParticipantJoinedData struct {
	SessionID     string `json:"session_id"`
	ParticipantID string `json:"participant_id"`
	Identity      string `json:"identity"`
	Role          string `json:"role"`
	NodeID        string `json:"node_id"`
	// Kind (S63) is written only for a bot ("" = human).
	Kind string `json:"kind,omitempty"`
}

// ParticipantUpdatedData (participant.updated, S65): a participant's role or activities changed.
// Every field is written; Kind is always written, as "human" when empty (never "kind":""), and
// Activities is the whole current set and may be empty.
type ParticipantUpdatedData struct {
	SessionID     string   `json:"session_id"`
	ParticipantID string   `json:"participant_id"`
	Identity      string   `json:"identity"`
	Role          string   `json:"role"`
	Kind          string   `json:"kind"`
	Activities    []string `json:"activities"`
}

// MarshalJSON writes Kind as KindHuman when it is empty and Activities as [] when nil.
func (data ParticipantUpdatedData) MarshalJSON() ([]byte, error) {
	type plain ParticipantUpdatedData
	if data.Kind == "" {
		data.Kind = KindHuman
	}
	if data.Activities == nil {
		data.Activities = []string{}
	}
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(plain(data)); err != nil {
		return nil, err
	}
	return bytes.TrimRight(buffer.Bytes(), "\n"), nil
}

// ValidateWebhookData decodes a webhook's data strictly into its WebhookDataTypes type and applies
// the value rules Go types do not carry for the participant events (S63, S65): kind human or bot
// (absent only in participant.joined), activities as ValidateActivities.
func ValidateWebhookData(event WebhookEvent) error {
	factory := WebhookDataTypes[event.Type]
	if factory == nil {
		return ErrStrictJSON
	}
	data := factory()
	if err := UnmarshalStrict(event.Data, data); err != nil {
		return err
	}
	switch typed := data.(type) {
	case *ParticipantJoinedData:
		if !validParticipantKind(typed.Kind) {
			return ErrParticipantKind
		}
	case *ParticipantUpdatedData:
		if !contains(ParticipantKinds, typed.Kind) {
			return ErrParticipantKind
		}
		return ValidateActivities(typed.Activities)
	}
	return nil
}

type ParticipantLeftData struct {
	SessionID     string `json:"session_id"`
	ParticipantID string `json:"participant_id"`
	Identity      string `json:"identity"`
	Reason        string `json:"reason"`
}
type TrackPublishedData struct {
	SessionID     string `json:"session_id"`
	ParticipantID string `json:"participant_id"`
	Identity      string `json:"identity"`
	TrackID       string `json:"track_id"`
	Kind          string `json:"kind"`
	Source        string `json:"source"`
}
type TrackUnpublishedData struct {
	SessionID     string `json:"session_id"`
	ParticipantID string `json:"participant_id"`
	TrackID       string `json:"track_id"`
}
type IngestConnectedData struct {
	SessionID   string  `json:"session_id"`
	StreamKeyID *string `json:"stream_key_id"`
	Protocol    string  `json:"protocol"`
	NodeID      string  `json:"node_id"`
}
type IngestDisconnectedData struct {
	SessionID   string  `json:"session_id"`
	StreamKeyID *string `json:"stream_key_id"`
	Reason      string  `json:"reason"`
}
type RecordingStartedData struct {
	SessionID   string `json:"session_id"`
	RecordingID string `json:"recording_id"`
}
type RecordingReadyData struct {
	SessionID   string `json:"session_id"`
	RecordingID string `json:"recording_id"`
	DurationMS  int64  `json:"duration_ms"`
	Bytes       int64  `json:"bytes"`
}
type RecordingFailedData struct {
	SessionID   string `json:"session_id"`
	RecordingID string `json:"recording_id"`
	Reason      string `json:"reason"`
}
type RecordingDeletedData struct {
	SessionID   string `json:"session_id"`
	RecordingID string `json:"recording_id"`
}

// WebhookDataTypes maps a webhook type to a constructor of its data.
var WebhookDataTypes = map[string]func() any{
	"session.started": func() any { return &SessionStartedData{} }, "session.ended": func() any { return &SessionEndedData{} },
	"participant.joined": func() any { return &ParticipantJoinedData{} }, "participant.left": func() any { return &ParticipantLeftData{} },
	"participant.updated": func() any { return &ParticipantUpdatedData{} },
	"track.published":     func() any { return &TrackPublishedData{} }, "track.unpublished": func() any { return &TrackUnpublishedData{} },
	"ingest.connected": func() any { return &IngestConnectedData{} }, "ingest.disconnected": func() any { return &IngestDisconnectedData{} },
	"recording.started": func() any { return &RecordingStartedData{} }, "recording.ready": func() any { return &RecordingReadyData{} },
	"recording.failed": func() any { return &RecordingFailedData{} }, "recording.deleted": func() any { return &RecordingDeletedData{} },
}

// ---- Media API resources (section 9.1) ----

type MediaProject struct {
	ID            string  `json:"id"`
	Name          string  `json:"name"`
	TokenAudience string  `json:"token_audience"`
	RoomID        *string `json:"room_id"`
	CreatedAt     string  `json:"created_at"`
}

type SigningKey struct {
	KID       string  `json:"kid"`
	ProjectID string  `json:"project_id"`
	PublicKey string  `json:"public_key"`
	Label     *string `json:"label"`
	Managed   bool    `json:"managed"`
	Status    string  `json:"status"`
	CreatedAt string  `json:"created_at"`
	RevokedAt *string `json:"revoked_at"`
}

type SessionProtection struct {
	Mode        string  `json:"mode"`
	KeyProvider *string `json:"key_provider"`
}

type RecordingSettings struct {
	Enabled    bool  `json:"enabled"`
	DVRWindowS int64 `json:"dvr_window_s"`
}

// SessionRecordingSettings is the recording of a session resource: PublicKey and RecordingKeyID
// (S85) are set exactly for a recorded e2ee session (section 9.14).
type SessionRecordingSettings struct {
	Enabled        bool    `json:"enabled"`
	DVRWindowS     int64   `json:"dvr_window_s"`
	PublicKey      *string `json:"public_key,omitempty"`
	RecordingKeyID *string `json:"recording_key_id,omitempty"`
}

// SessionRecordingRequest is the recording of a create-session request: PublicKey (S85) is the
// X25519 recording key of a recorded e2ee session, refused on any other session.
type SessionRecordingRequest struct {
	Enabled    bool    `json:"enabled"`
	DVRWindowS *int64  `json:"dvr_window_s,omitempty"`
	PublicKey  *string `json:"public_key,omitempty"`
}

// SessionProtectionRequest is the protection of a create-session request.
type SessionProtectionRequest struct {
	Mode        string  `json:"mode"`
	KeyProvider *string `json:"key_provider,omitempty"`
}

// SessionFreeWindowMaxS is the longest free window a session may ask for (S72); the deployment's
// own cap (beam.media.free_window_max_s) is at most this.
const SessionFreeWindowMaxS = 86_400

// SessionBillingRequest is the billing of a create-session request (S72).
type SessionBillingRequest struct {
	FreeWindowS int64 `json:"free_window_s"`
}

// CreateSessionRequest is POST /v1/media/sessions (section 9.3).
type CreateSessionRequest struct {
	ProjectID       string                    `json:"project_id"`
	DeliveryProfile string                    `json:"delivery_profile"`
	Name            *string                   `json:"name,omitempty"`
	Protection      *SessionProtectionRequest `json:"protection,omitempty"`
	HLSOutput       *bool                     `json:"hls_output,omitempty"`
	Ladder          *LadderRequest            `json:"ladder,omitempty"`
	Recording       *SessionRecordingRequest  `json:"recording,omitempty"`
	Regions         []string                  `json:"regions,omitempty"`
	MaxParticipants *int64                    `json:"max_participants,omitempty"`
	Metadata        *string                   `json:"metadata,omitempty"`
	StartGraceS     *int64                    `json:"start_grace_s,omitempty"` // broadcast only
	IdleEndS        *int64                    `json:"idle_end_s,omitempty"`    // broadcast only (S55)
	Billing         *SessionBillingRequest    `json:"billing,omitempty"`
}

// ErrCreateSessionRequest reports a create-session request that breaks createSessionRequestSchema.
var ErrCreateSessionRequest = errors.New("mediacontracts: invalid create-session request")

// ValidateCreateSessionRequest applies createSessionRequestSchema's value rules beyond the JSON shape.
func ValidateCreateSessionRequest(request CreateSessionRequest) error {
	if !mediaProjectIDPattern.MatchString(request.ProjectID) ||
		!contains([]string{DeliveryInteractive, DeliveryStage, DeliveryBroadcast, DeliveryVOD}, request.DeliveryProfile) ||
		request.Name != nil && (*request.Name == "" || utf16Length(*request.Name) > 128) {
		return ErrCreateSessionRequest
	}
	if protection := request.Protection; protection != nil {
		if !contains([]string{"e2ee", "public", "protected"}, protection.Mode) ||
			protection.KeyProvider != nil && *protection.KeyProvider != "mls" && *protection.KeyProvider != "customer" {
			return ErrCreateSessionRequest
		}
	}
	if recording := request.Recording; recording != nil {
		if recording.DVRWindowS != nil && (*recording.DVRWindowS < 0 || *recording.DVRWindowS > 43_200) ||
			recording.PublicKey != nil && !ValidX25519Key(*recording.PublicKey) {
			return ErrCreateSessionRequest
		}
	}
	if request.Regions != nil && !validRegions(request.Regions) ||
		request.MaxParticipants != nil && (*request.MaxParticipants < 1 || *request.MaxParticipants > 100_000) ||
		request.Metadata != nil && utf16Length(*request.Metadata) > 2_048 {
		return ErrCreateSessionRequest
	}
	if request.StartGraceS != nil && (request.DeliveryProfile != DeliveryBroadcast || *request.StartGraceS < SessionStartGraceMinS || *request.StartGraceS > SessionStartGraceMaxS) ||
		request.IdleEndS != nil && (request.DeliveryProfile != DeliveryBroadcast || *request.IdleEndS < SessionIdleEndMinS || *request.IdleEndS > SessionIdleEndMaxS) {
		return ErrCreateSessionRequest
	}
	if request.Billing != nil && (request.Billing.FreeWindowS < 60 || request.Billing.FreeWindowS > SessionFreeWindowMaxS) {
		return ErrCreateSessionRequest
	}
	if request.Ladder != nil {
		return ValidateLadderRequest(*request.Ladder)
	}
	return nil
}

type MediaSession struct {
	ID              string                   `json:"id"`
	ProjectID       *string                  `json:"project_id"`
	Room            *TopologyRoom            `json:"room"`
	DeliveryProfile string                   `json:"delivery_profile"`
	Name            *string                  `json:"name"`
	Status          string                   `json:"status"`
	Protection      SessionProtection        `json:"protection"`
	HLSOutput       bool                     `json:"hls_output"`
	Ladder          *TranscodeLadder         `json:"ladder"`
	Recording       SessionRecordingSettings `json:"recording"`
	Regions         *[]string                `json:"regions"`
	MaxParticipants *int64                   `json:"max_participants"`
	Metadata        *string                  `json:"metadata"`
	TopologyEpoch   *int64                   `json:"topology_epoch"`
	StartGraceS     *int64                   `json:"start_grace_s"`        // broadcast only (section 9.3); null otherwise
	IdleEndS        *int64                   `json:"idle_end_s"`           // broadcast only (S55, section 9.3); null = the 10-minute rule
	ChannelID       *string                  `json:"channel_id,omitempty"` // the broadcast channel that opened it (S60); omitted otherwise
	CreatedAt       string                   `json:"created_at"`
	StartedAt       *string                  `json:"started_at"`
	EndedAt         *string                  `json:"ended_at"`
}

// ErrMediaSession reports a session resource that breaks the bounds of its schema.
var ErrMediaSession = errors.New("mediacontracts: invalid media session resource")

// ValidateMediaSession checks a session resource beyond its JSON shape: start_grace_s and idle_end_s
// in range, channel_id of the right form, dvr_window_s in range, and its recording key well formed.
func ValidateMediaSession(session MediaSession) error {
	recording := session.Recording
	if session.StartGraceS != nil && (*session.StartGraceS < SessionStartGraceMinS || *session.StartGraceS > SessionStartGraceMaxS) ||
		session.IdleEndS != nil && (*session.IdleEndS < SessionIdleEndMinS || *session.IdleEndS > SessionIdleEndMaxS) ||
		session.ChannelID != nil && !ChannelIDPattern.MatchString(*session.ChannelID) ||
		recording.DVRWindowS < 0 || recording.DVRWindowS > 43_200 ||
		recording.PublicKey != nil && !ValidX25519Key(*recording.PublicKey) ||
		recording.RecordingKeyID != nil && !RecordingKeyIDPattern.MatchString(*recording.RecordingKeyID) {
		return ErrMediaSession
	}
	return nil
}

// MediaSessionBilling is GET/POST /v1/media/sessions/{session_id}/billing (S72): the end of the
// session's free window, null when it has none. Usage before it is never charged.
type MediaSessionBilling struct {
	SessionID string  `json:"session_id"`
	FreeUntil *string `json:"free_until"`
}

// CertificatesRequiredMax is the most host names one capacity ack asks a fresh certificate for.
const CertificatesRequiredMax = 64

// CertRefusalReasons are the reasons of a refused media_cert_result (section 13); busy: the
// issuance queue is full, ask again within a minute.
var CertRefusalReasons = []string{"hostname_not_assigned", "csr_invalid", "worker_evicted", "ca_unavailable", "rate_limited", "busy"}

// IngestRetryAfterMaxMS is the longest wait a not-ready ingest answer asks for (section 9.4).
const IngestRetryAfterMaxMS = 60_000

// IngestURLs are a stream key's ingest URLs (section 9.4). Ready: the URLs are usable now (the
// ingest node runs, the key is in its topology, the ingest Worker's host has DNS and a valid
// certificate on that Worker). RetryAfterMS: when not ready and the key can still become usable, ask
// again after this many ms; nil otherwise (always nil when Ready). WHIPURL: a session key's ingest
// node WHIP URL on its Worker's edge host (S59; nil until the ingest is placed, changes on
// re-placement), or a channel key's stable WHIP URL on Core (S60).
type IngestURLs struct {
	WHIPURL        *string `json:"whip_url"`
	RTMPServerURL  *string `json:"rtmp_server_url"`
	RTMPSServerURL *string `json:"rtmps_server_url"`
	SRTURL         *string `json:"srt_url"`
	Ready          bool    `json:"ready"`
	RetryAfterMS   *int64  `json:"retry_after_ms"`
}

// StreamKey is a stream key resource: exactly one of SessionID (a session key) and ChannelID (a
// channel key, S60) is set (ValidateStreamKey).
type StreamKey struct {
	ID         string     `json:"id"`
	SessionID  *string    `json:"session_id"`
	ChannelID  *string    `json:"channel_id,omitempty"` // channel keys only (S60); omitted for a session key
	Label      *string    `json:"label"`
	Status     string     `json:"status"`
	CreatedAt  string     `json:"created_at"`
	RevokedAt  *string    `json:"revoked_at"`
	LastUsedAt *string    `json:"last_used_at"`
	Ingest     IngestURLs `json:"ingest"`
	Key        *string    `json:"key,omitempty"` // create and rotate responses only
}

type Recording struct {
	ID        string `json:"id"`
	SessionID string `json:"session_id"`
	Status    string `json:"status"`
	// Format (S85): "hls" for a recording a package node writes (section 9.5), "sframe" for one a
	// record node writes (section 9.14).
	Format string `json:"format"`
	// PublicKey and RecordingKeyID (S85): the recording key of an sframe recording; nil for hls.
	PublicKey      *string `json:"public_key,omitempty"`
	RecordingKeyID *string `json:"recording_key_id,omitempty"`
	StartedAt      string  `json:"started_at"`
	EndedAt        *string `json:"ended_at"`
	DurationMS     *int64  `json:"duration_ms"`
	Bytes          *int64  `json:"bytes"`
	CreatedAt      string  `json:"created_at"`
	// PurgedAt: when the recording's files were purged from its store (section 9.5); nil until then.
	PurgedAt *string `json:"purged_at"`
}

type WebhookEndpoint struct {
	ID        string   `json:"id"`
	ProjectID string   `json:"project_id"`
	URL       string   `json:"url"`
	Events    []string `json:"events"`
	Status    string   `json:"status"`
	CreatedAt string   `json:"created_at"`
	Secret    *string  `json:"secret,omitempty"` // create and rotate-secret responses only
}

type UsageRow struct {
	ProjectID   *string `json:"project_id"`
	SessionID   *string `json:"session_id"`
	Product     string  `json:"product"`
	Unit        string  `json:"unit"`
	Quantity    float64 `json:"quantity"`
	PeriodStart string  `json:"period_start"`
	PeriodEnd   string  `json:"period_end"`
}

// EvidenceLevels are the evidence levels of verified usage (docs/media-usage-ledger.md section 7.3), from
// the strongest; UsageDetailLedger is the value of ?detail= of the usage routes (section 9.5).
var EvidenceLevels = []string{"receipt", "admission", "legacy", "none"}

const UsageDetailLedger = "ledger"

// DetailedUsageRow is a usage row with ?detail=ledger: one per attribute set. Quantity is what is charged,
// split over evidence levels in Evidence; Unbilled is verified beside it and charged by nobody. An hour the
// cross-check settled has no attributes (an empty map) and nil levels.
type DetailedUsageRow struct {
	UsageRow
	SettledFrom string             `json:"settled_from"` // crosscheck | ledger
	Attributes  map[string]string  `json:"attributes"`
	Evidence    map[string]float64 `json:"evidence"`
	Unbilled    map[string]float64 `json:"unbilled"`
}

// UsageAnswerMaxRows is the most rows of one usage answer (section 9.5).
const UsageAnswerMaxRows = 10_000

// UsageAnswer is a usage answer without the detail.
type UsageAnswer struct {
	Usage []UsageRow `json:"usage"`
}

// DetailedUsageAnswer is a usage answer with ?detail=ledger: NextCursor (opaque) continues with ?cursor=,
// set exactly when Truncated.
type DetailedUsageAnswer struct {
	Usage      []DetailedUsageRow `json:"usage"`
	Truncated  bool               `json:"truncated"`
	NextCursor *string            `json:"next_cursor"`
}

// ValidateDetailedUsageAnswer applies the rules of the TypeScript detailedUsageAnswerSchema beyond the shape.
func ValidateDetailedUsageAnswer(answer DetailedUsageAnswer) error {
	if len(answer.Usage) > UsageAnswerMaxRows || answer.Truncated != (answer.NextCursor != nil) ||
		(answer.NextCursor != nil && (*answer.NextCursor == "" || len(*answer.NextCursor) > 1024)) {
		return ErrStrictJSON
	}
	for _, row := range answer.Usage {
		if err := ValidateDetailedUsageRow(row); err != nil {
			return err
		}
	}
	return nil
}

var usageAttributePattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)

// ValidateDetailedUsageRow applies the rules of the TypeScript detailedUsageRowSchema beyond the shape.
func ValidateDetailedUsageRow(row DetailedUsageRow) error {
	ledger := row.SettledFrom == "ledger"
	if (!ledger && row.SettledFrom != "crosscheck") || row.Attributes == nil || ledger != (row.Evidence != nil) || ledger != (row.Unbilled != nil) ||
		(!ledger && len(row.Attributes) > 0) || row.Quantity < 0 {
		return ErrStrictJSON
	}
	for name, value := range row.Attributes {
		if !usageAttributePattern.MatchString(name) || value == "" || len([]rune(value)) > 64 {
			return ErrStrictJSON
		}
	}
	for _, split := range []map[string]float64{row.Evidence, row.Unbilled} {
		for level, quantity := range split {
			if !contains(EvidenceLevels, level) || quantity < 0 {
				return ErrStrictJSON
			}
		}
	}
	return nil
}

// ---- Rooms (section 9.8) ----

type TokenAudience struct {
	Enabled bool     `json:"enabled"`
	MaxRole string   `json:"max_role"`
	KeyIDs  []string `json:"key_ids"`
}

type RoomChannelMediaSettings struct {
	RoomID             string            `json:"room_id"`
	ChannelID          string            `json:"channel_id"`
	ProjectID          string            `json:"project_id"`
	DeliveryProfile    string            `json:"delivery_profile"`
	Protection         SessionProtection `json:"protection"`
	ProtectionExplicit *bool             `json:"protection_explicit,omitempty"` // set by Core; absent from an older Core
	TokenAudience      TokenAudience     `json:"token_audience"`
	Recording          RecordingSettings `json:"recording"`
	HLSOutput          bool              `json:"hls_output"`
	Ladder             *TranscodeLadder  `json:"ladder"`
	Regions            *[]string         `json:"regions"`
	MaxParticipants    *int64            `json:"max_participants"`
	AuthorizationEpoch int64             `json:"authorization_epoch"`
	UpdatedAt          string            `json:"updated_at"`
}

type RegionViewers struct {
	Region  string `json:"region"`
	Viewers int64  `json:"viewers"`
}

type LiveQoE struct {
	StallRatioPPM    *int64 `json:"stall_ratio_ppm"`
	LatencyMSP50     *int64 `json:"latency_ms_p50"`
	LatencyMSP95     *int64 `json:"latency_ms_p95"`
	PacketLossPPMP50 *int64 `json:"packet_loss_ppm_p50"`
}

type ByteTotals struct {
	Ingress int64 `json:"ingress"`
	Egress  int64 `json:"egress"`
}

type NodeFailure struct {
	NodeID string `json:"node_id"`
	AtMS   int64  `json:"at_ms"`
	Reason string `json:"reason"`
}

type MediaLiveView struct {
	SessionID       string          `json:"session_id"`
	Status          string          `json:"status"`
	Topology        *Topology       `json:"topology"`
	Participants    int64           `json:"participants"`
	ViewersByRegion []RegionViewers `json:"viewers_by_region"`
	QoE             LiveQoE         `json:"qoe"`
	Bytes           ByteTotals      `json:"bytes"`
	Failures        []NodeFailure   `json:"failures"`
	UpdatedAtMS     int64           `json:"updated_at_ms"`
}

// Broadcast start grace (section 9.3, D-C8): default 24 h, from 10 min to 7 days.
const (
	SessionStartGraceDefaultS = 86_400
	SessionStartGraceMinS     = 600
	SessionStartGraceMaxS     = 604_800
)

// Broadcast idle end (section 9.3, S55): once a broadcast session has had a connection, how long it
// may stay without connections before the idle sweep ends it, from 10 min to 7 days; nil = the
// 10-minute rule (beam.media.session_idle_end_ms).
const (
	SessionIdleEndMinS = 600
	SessionIdleEndMaxS = 604_800
)

// MemberClientPattern is a member client label: the token identity becomes
// member:<member_id>/<client> (section 9.8).
var MemberClientPattern = regexp.MustCompile(`^[a-z0-9-]{1,32}$`)

// MemberClientMaxCount is the number of client identities member:<member_id>/<client> one member
// may hold in one session (section 9.8).
const MemberClientMaxCount = 8

type MemberTokenRequest struct {
	Role *string `json:"role,omitempty"`
	TTLS *int64  `json:"ttl_s,omitempty"`
	Name *string `json:"name,omitempty"`
	// Client is the member's client label (^[a-z0-9-]{1,32}$): the token identity becomes
	// member:<member_id>/<client>, its own participant.
	Client *string `json:"client,omitempty"`
}

// PlaybackTokenRequest is the body of the room playback-token route.
type PlaybackTokenRequest struct {
	Client *string `json:"client,omitempty"`
}

type MemberTokenResponse struct {
	Token        string `json:"token"`
	Role         string `json:"role"`
	SessionID    string `json:"session_id"`
	ProjectID    string `json:"project_id"`
	DirectoryURL string `json:"directory_url"`
	ExpiresAtMS  int64  `json:"expires_at_ms"`
}

type PlaybackTokenResponse struct {
	Token        string `json:"token"`
	RecordingID  string `json:"recording_id"`
	DirectoryURL string `json:"directory_url"`
	ExpiresAtMS  int64  `json:"expires_at_ms"`
}

// ---- Admin read APIs (section 9.10) ----

type AdminWorkerCapacity struct {
	WorkerID           string     `json:"worker_id"`
	OrchestratorHotkey string     `json:"orchestrator_hotkey"`
	Roles              []string   `json:"roles"`
	RegionClaim        *string    `json:"region_claim"`
	RegionVerified     *string    `json:"region_verified"`
	EgressMbpsVerified *int64     `json:"egress_mbps_verified"`
	Load               WorkerLoad `json:"load"`
	EdgeHostname       *string    `json:"edge_hostname"`
	// Features are those of the Worker's latest capacity report (section 10); absent: none.
	Features     []string `json:"features,omitempty"`
	ReportedAtMS int64    `json:"reported_at_ms"`
}

type AdminCapacityTotal struct {
	Role               string `json:"role"`
	Region             string `json:"region"`
	Workers            int64  `json:"workers"`
	EgressMbpsVerified int64  `json:"egress_mbps_verified"`
	EgressMbpsUsed     int64  `json:"egress_mbps_used"`
}

type AdminCapacity struct {
	Workers []AdminWorkerCapacity `json:"workers"`
	Totals  []AdminCapacityTotal  `json:"totals"`
}

type AdminSession struct {
	SessionID       string           `json:"session_id"`
	ProjectID       *string          `json:"project_id"`
	Room            *TopologyRoom    `json:"room"`
	DeliveryProfile string           `json:"delivery_profile"`
	TopologyEpoch   int64            `json:"topology_epoch"`
	NodesByRole     map[string]int64 `json:"nodes_by_role"`
	Participants    int64            `json:"participants"`
	Viewers         int64            `json:"viewers"`
	EgressBPS       int64            `json:"egress_bps"`
	StartedAt       *string          `json:"started_at"`
}

type AdminSessions struct {
	Sessions   []AdminSession `json:"sessions"`
	NextCursor *string        `json:"next_cursor"`
}

type AdminAudit struct {
	AuditID   string  `json:"audit_id"`
	WorkerID  string  `json:"worker_id"`
	NodeID    *string `json:"node_id"`
	SessionID *string `json:"session_id"`
	Role      string  `json:"role"`
	Check     string  `json:"check"` // availability | latency | segment_hash | frame_compare | relay_continuity
	Result    string  `json:"result"`
	Detail    *string `json:"detail"`
	AtMS      int64   `json:"at_ms"`
}

type AdminAudits struct {
	Audits     []AdminAudit `json:"audits"`
	NextCursor *string      `json:"next_cursor"`
}

type AdminPrismScore struct {
	WorkerID         string  `json:"worker_id"`
	Role             string  `json:"role"`
	DeliveredMinutes float64 `json:"delivered_minutes"`
	DeliveredBytes   int64   `json:"delivered_bytes"`
	QoS              float64 `json:"qos"`
	Penalties        float64 `json:"penalties"`
	Score            float64 `json:"score"`
}

type AdminPrism struct {
	WindowS int64             `json:"window_s"`
	Scores  []AdminPrismScore `json:"scores"`
}
