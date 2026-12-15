package media

import mc "github.com/Beam-Network/beam-sdk-public/sdks/go/internal/mediacontracts"

// Contract types, aliased from the vendored media contracts so they encode exactly as the
// media contract vectors pin them.
type (
	TokenClaims        = mc.TokenClaims
	TokenKey           = mc.TokenKey
	TokenDenyList      = mc.TokenDenyList
	TokenDenyNonce     = mc.TokenDenyNonce
	TokenDenyIdentity  = mc.TokenDenyIdentity
	TokenVerifier      = mc.TokenVerifier
	TokenVerifyContext = mc.TokenVerifyContext
	TokenError         = mc.TokenError

	JoinRequest   = mc.JoinRequest
	JoinResponse  = mc.JoinResponse
	JoinClient    = mc.JoinClient
	JoinEndpoint  = mc.JoinEndpoint
	JoinRTC       = mc.JoinRTC
	JoinHLS       = mc.JoinHLS
	JoinBeacon    = mc.JoinBeacon
	ManifestKey   = mc.ManifestKey
	RTTHint       = mc.RTTHint
	ICEServer     = mc.ICEServer
	ICEResponse   = mc.ICEResponse
	QoEBeacon     = mc.QoEBeacon
	QoEErrorCount = mc.QoEErrorCount
	APIError      = mc.APIError

	MediaKeys = mc.MediaKeys
	EpochKey  = mc.EpochKey

	Topology           = mc.Topology
	TopologyProtection = mc.TopologyProtection
	TopologyRoom       = mc.TopologyRoom
	TranscodeLadder    = mc.TranscodeLadder
	VideoRendition     = mc.VideoRendition
	AudioRendition     = mc.AudioRendition
	// LadderRequest is a ladder in a create-session request (spec 9.3): exactly one of Source
	// (the keyword "source") and Ladder; its zero value is an error (ErrLadderRequest).
	LadderRequest = mc.LadderRequest

	// Broadcast channels (spec 9.11, S60): a recurring live whose stream keys keep stable ingest
	// URLs across sessions. A template request's fields are optional (broadcast defaults of 9.3);
	// an UpdateChannelRequest's Template replaces the whole template.
	MediaChannel             = mc.MediaChannel
	ChannelTemplate          = mc.ChannelTemplate
	ChannelProtection        = mc.ChannelProtection
	ChannelStandbyError      = mc.ChannelStandbyError
	ChannelTemplateRequest   = mc.ChannelTemplateRequest
	ChannelRecordingRequest  = mc.ChannelRecordingRequest
	ChannelProtectionRequest = mc.ChannelProtectionRequest
	CreateChannelRequest     = mc.CreateChannelRequest
	UpdateChannelRequest     = mc.UpdateChannelRequest
	// ChannelIngestURLs are a channel key's stable WHIP, RTMP and SRT URLs (spec 9.4).
	ChannelIngestURLs = mc.ChannelIngestURLs

	MediaProject      = mc.MediaProject
	SigningKey        = mc.SigningKey
	MediaSession      = mc.MediaSession
	SessionProtection = mc.SessionProtection
	RecordingSettings = mc.RecordingSettings
	// SessionRecordingSettings is a session resource's recording: PublicKey and RecordingKeyID (S85) are set exactly for a
	// recorded e2ee session.
	SessionRecordingSettings = mc.SessionRecordingSettings
	StreamKey                = mc.StreamKey
	IngestURLs               = mc.IngestURLs
	Recording                = mc.Recording
	WebhookEndpoint          = mc.WebhookEndpoint
	UsageRow                 = mc.UsageRow
	MediaLiveView            = mc.MediaLiveView
	ContentKey               = mc.ContentKey
	ClearKeyRequest          = mc.ClearKeyRequest
	ClearKeyResponse         = mc.ClearKeyResponse

	// Room media (spec 9.8): settings of a channel, and the member and playback token routes
	// (Client names one of the member's clients: identity member:<member_id>/<client>).
	RoomChannelMediaSettings = mc.RoomChannelMediaSettings
	MemberTokenRequest       = mc.MemberTokenRequest
	MemberTokenResponse      = mc.MemberTokenResponse
	PlaybackTokenRequest     = mc.PlaybackTokenRequest
	PlaybackTokenResponse    = mc.PlaybackTokenResponse

	Participant    = mc.Participant
	Track          = mc.Track
	SimulcastLayer = mc.SimulcastLayer
	Speaker        = mc.Speaker
	Layer          = mc.Layer

	WebhookEvent           = mc.WebhookEvent
	SessionStartedData     = mc.SessionStartedData
	SessionEndedData       = mc.SessionEndedData
	ParticipantJoinedData  = mc.ParticipantJoinedData
	ParticipantLeftData    = mc.ParticipantLeftData
	TrackPublishedData     = mc.TrackPublishedData
	TrackUnpublishedData   = mc.TrackUnpublishedData
	IngestConnectedData    = mc.IngestConnectedData
	IngestDisconnectedData = mc.IngestDisconnectedData
	RecordingStartedData   = mc.RecordingStartedData
	RecordingReadyData     = mc.RecordingReadyData
	RecordingFailedData    = mc.RecordingFailedData
	RecordingDeletedData   = mc.RecordingDeletedData

	SFrameSender   = mc.SFrameSender
	SFrameReceiver = mc.SFrameReceiver
	// SFrameSessionReceivers is the receive state of one session key context (spec 7.5): one
	// bounded receiver per codec, shared by every receive slot and kept across reconnects.
	SFrameSessionReceivers = mc.SFrameSessionReceivers

	// Event channel beam.events.v1 (spec 8.4).
	EventHeader            = mc.EventHeader
	WelcomeEvent           = mc.WelcomeEvent
	SnapshotEvent          = mc.SnapshotEvent
	ListenerCountEvent     = mc.ListenerCountEvent
	ParticipantEvent       = mc.ParticipantEvent
	ParticipantLeftEvent   = mc.ParticipantLeftEvent
	TrackPublishedEvent    = mc.TrackPublishedEvent
	TrackUnpublishedEvent  = mc.TrackUnpublishedEvent
	TrackMutedEvent        = mc.TrackMutedEvent
	TrackStateEvent        = mc.TrackStateEvent
	ActiveSpeakersEvent    = mc.ActiveSpeakersEvent
	SlotAssignedEvent      = mc.SlotAssignedEvent
	SlotReleasedEvent      = mc.SlotReleasedEvent
	LayerChangedEvent      = mc.LayerChangedEvent
	MigrateEvent           = mc.MigrateEvent
	ConnectionClosedEvent  = mc.ConnectionClosedEvent
	KickedEvent            = mc.KickedEvent
	AnswerEvent            = mc.AnswerEvent
	AckEvent               = mc.AckEvent
	ErrorEvent             = mc.ErrorEvent
	CommandHeader          = mc.CommandHeader
	SubscribeCommand       = mc.SubscribeCommand
	UnsubscribeCommand     = mc.UnsubscribeCommand
	MuteCommand            = mc.MuteCommand
	MuteParticipantCommand = mc.MuteParticipantCommand
	KickCommand            = mc.KickCommand
	OfferCommand           = mc.OfferCommand
	// SetActivitiesCommand (S65) replaces the sender's own activities.
	SetActivitiesCommand = mc.SetActivitiesCommand

	// Delivery receipts (spec 11.7, S68).
	JoinReceipts   = mc.JoinReceipts
	ReceiptGrant   = mc.ReceiptGrant
	Receipt        = mc.Receipt
	ReceiptBinding = mc.ReceiptBinding
	ReceiptCommand = mc.ReceiptCommand
	ReceiptPost    = mc.ReceiptPost
)

// Roles, prefixes and limits of beam-media-token/v1.
const (
	RoleSubscribe = mc.RoleSubscribe
	RolePublish   = mc.RolePublish
	RoleAdmin     = mc.RoleAdmin

	DefaultTokenAudience    = mc.DefaultTokenAudience
	TokenMaxLifetimeSeconds = mc.TokenMaxLifetimeSeconds

	JoinSchema         = mc.JoinSchema
	KeysSchema         = mc.KeysSchema
	QoESchema          = mc.QoESchema
	EventsChannelLabel = mc.EventsChannelLabel
	TrackSourcesHeader = mc.TrackSourcesHeader

	// Receipts (spec 8.5, S68): the query parameter of the grant and the header naming the connection.
	ReceiptGrantQueryParameter = mc.ReceiptGrantQueryParameter
	ReceiptConnectionHeader    = mc.ReceiptConnectionHeader

	SFrameScheme      = mc.SFrameScheme
	SFrameCipherSuite = mc.SFrameCipherSuite
	SFrameCodecOpus   = mc.SFrameCodecOpus
	SFrameCodecVP8    = mc.SFrameCodecVP8

	// SFrameSenderSwitchDelayMS and SFramePreviousEpochGraceMS are fixed by the contract (7.5).
	SFrameSenderSwitchDelayMS  = 1000
	SFramePreviousEpochGraceMS = 5000
	EventMessageMaxBytes       = mc.EventMessageMaxBytes

	// Receiver bounds (spec 7.5): live KIDs, tombstones of evicted KIDs, removed epochs remembered.
	SFrameReceiverMaxKIDs       = mc.SFrameReceiverMaxKIDs
	SFrameReceiverMaxTombstones = mc.SFrameReceiverMaxTombstones
	SFrameReceiverRemovedEpochs = mc.SFrameReceiverRemovedEpochs

	// Broadcast start grace (spec 9.3), seconds.
	SessionStartGraceDefaultS = mc.SessionStartGraceDefaultS
	SessionStartGraceMinS     = mc.SessionStartGraceMinS
	SessionStartGraceMaxS     = mc.SessionStartGraceMaxS

	// Broadcast idle end (spec 9.3, S55), seconds.
	SessionIdleEndMinS = mc.SessionIdleEndMinS
	SessionIdleEndMaxS = mc.SessionIdleEndMaxS

	// Stream keys (spec 9.4, S60): active keys of one channel, and keys one session's topology
	// lists (its own plus its channel's); beyond either, create and rotate fail with 409
	// stream_key_limit.
	ChannelStreamKeysMax = mc.ChannelStreamKeysMax
	SessionStreamKeysMax = mc.SessionStreamKeysMax

	// MemberClientMaxCount is how many client identities one member may hold in a session (9.8).
	MemberClientMaxCount = mc.MemberClientMaxCount

	// Source ladders (spec 6.1, 12.3, S52): the passthrough rendition id and the request keyword.
	SourceRenditionID   = mc.SourceRenditionID
	SourceLadderKeyword = mc.SourceLadderKeyword
	// IngestSourceIncompatible is the ingest.disconnected reason of a source the source ladder
	// cannot copy (not H.264, above the caps, keyframes too far apart, no video; spec 12.3).
	IngestSourceIncompatible = mc.IngestSourceIncompatible
)

// Delivery receipts (spec 11.7, S68) and the media bytes they sign (spec 11.5, S66).
var (
	ParseReceiptGrant = mc.ParseReceiptGrant
	SignReceipt       = mc.SignReceipt
	ParseReceipt      = mc.ParseReceipt
	RTPPacketBytes    = mc.RTPPacketBytes
	// ValidConnectionID reports whether a node's Beam-Receipt-Connection names a connection.
	ValidConnectionID = mc.UsageConnectionIDPattern.MatchString
)

// Source ladder helpers (spec 6.1, S52).
var (
	// SourceLadder returns the default source ladder (the keyword "source" resolved).
	SourceLadder = mc.SourceLadder
	// IsSourceLadder reports whether a ladder copies the publisher's video (passthrough).
	IsSourceLadder = mc.IsSourceLadder
	// LadderNeedsEncoder reports whether a ladder's transcode needs a GPU encoder (NVENC): it
	// encodes video and is not a CPU ladder (S75: at most two H.264 renditions of at most 720p30).
	LadderNeedsEncoder = mc.LadderNeedsEncoder
	// EncodedRenditions counts the renditions billed as transcode rendition minutes (spec 14).
	EncodedRenditions     = mc.EncodedRenditions
	ValidateLadder        = mc.ValidateLadder
	ValidateLadderRequest = mc.ValidateLadderRequest
	ErrLadderRequest      = mc.ErrLadderRequest
)

// Broadcast channels (spec 9.2, 9.11, S60).
var (
	// ChannelErrorCodes are the Media API codes of the channel routes besides the common ones:
	// channel_limit, channel_standby_limit (409: ingest_standby would exceed the project's standby
	// cap), channel_name_taken and stream_key_limit.
	ChannelErrorCodes = mc.ChannelErrorCodes
	// ChannelIngestHostname is <channel label>.ingest.<domain>, the RTMP and SRT name of a channel.
	ChannelIngestHostname = mc.ChannelIngestHostname
	// ChannelIngestURLsFor builds a channel's stable URLs for an edge domain.
	ChannelIngestURLsFor           = mc.ChannelIngestURLsFor
	ChannelIDPattern               = mc.ChannelIDPattern
	ValidateMediaChannel           = mc.ValidateMediaChannel
	ValidateCreateChannelRequest   = mc.ValidateCreateChannelRequest
	ValidateUpdateChannelRequest   = mc.ValidateUpdateChannelRequest
	ValidateChannelTemplateRequest = mc.ValidateChannelTemplateRequest
	ValidateStreamKey              = mc.ValidateStreamKey
)

// Channel error codes (spec 9.2, S60).
const (
	ErrCodeChannelLimit        = "channel_limit"
	ErrCodeChannelStandbyLimit = "channel_standby_limit"
	ErrCodeChannelNameTaken    = "channel_name_taken"
	ErrCodeStreamKeyLimit      = "stream_key_limit"
)

// SourceLadderRequest asks for the default source ladder (`ladder: "source"`, broadcast sessions
// only): the transcode node copies the publisher's H.264 video, so the broadcast needs no GPU.
func SourceLadderRequest() *LadderRequest {
	return &LadderRequest{Source: true}
}

// LadderRequestOf asks for a ladder object (an encoded ladder, or a source ladder with other caps).
func LadderRequestOf(ladder TranscodeLadder) *LadderRequest {
	return &LadderRequest{Ladder: &ladder}
}

// Contract functions re-exported for server code.
var (
	MintToken            = mc.MintToken
	VerifyToken          = mc.VerifyToken
	NewTokenVerifier     = mc.NewTokenVerifier
	AuthorizeToken       = mc.AuthorizeToken
	RoleIncludes         = mc.RoleIncludes
	TokenErrorCode       = mc.TokenErrorCode
	ParseTokenUnverified = mc.ParseTokenUnverified
	NewSFrameSender      = mc.NewSFrameSender
	NewSFrameReceiver    = mc.NewSFrameReceiver
	// NewSFrameSessionReceivers returns the receivers of one session key context (spec 7.5).
	NewSFrameSessionReceivers = mc.NewSFrameSessionReceivers
	DeriveCustomerBaseKey     = mc.DeriveCustomerBaseKey
	SFrameKID                 = mc.SFrameKID
	SplitSFrameKID            = mc.SplitSFrameKID
	SFrameClearPrefixLength   = mc.SFrameClearPrefixLength
	MarshalWire               = mc.MarshalWire
	UnmarshalStrict           = mc.UnmarshalStrict
	B64URL                    = mc.B64URL
	DecodeB64URL              = mc.DecodeB64URL
)

// SFrame errors (7.5): frames failing with these are dropped silently by receivers.
var (
	ErrSFrameNoKey          = mc.ErrSFrameNoKey
	ErrSFrameReplay         = mc.ErrSFrameReplay
	ErrSFrameAuthentication = mc.ErrSFrameAuthentication
	// ErrSFrameKIDLimit: the receiver's live KIDs and tombstones are full (spec 7.5); counted in
	// QoE beacons as sframe_kid_limit.
	ErrSFrameKIDLimit = mc.ErrSFrameKIDLimit
)

// Members-only admission (spec 7.6, S39): MembersOnlyRefused tells whether an identity is
// refused by an e2ee session with MLS keys (e2ee_members_only).
var (
	MembersOnlyRefused  = mc.MembersOnlyRefused
	MemberClientPattern = mc.MemberClientPattern
)

// Track states (S54): a detached track's publisher reconnects within the node's grace; it carries
// no media until it is live again or unpublished.
const (
	TrackLive     = mc.TrackLive
	TrackDetached = mc.TrackDetached
)

// Bots (S63–S65): participant kinds, the music source, Opus parameters, receive slots and
// participant activities.
const (
	KindHuman        = mc.KindHuman
	KindBot          = mc.KindBot
	TrackSourceMusic = mc.TrackSourceMusic

	OpusFmtpVoice    = mc.OpusFmtpVoice
	OpusFmtpMusic    = mc.OpusFmtpMusic
	OpusFmtpWHEPSlot = mc.OpusFmtpWHEPSlot

	WHEPReceiveSlotsMax = mc.WHEPReceiveSlotsMax

	ActivityRecording          = mc.ActivityRecording
	ActivityTranscribing       = mc.ActivityTranscribing
	ActivityTranslating        = mc.ActivityTranslating
	ActivityAssisting          = mc.ActivityAssisting
	ParticipantActivitiesMax   = mc.ParticipantActivitiesMax
	SetActivitiesMinIntervalMS = mc.SetActivitiesMinIntervalMS
)

// Bot helpers (S63–S65).
var (
	ParticipantKinds      = mc.ParticipantKinds
	ParticipantKindOf     = mc.ParticipantKindOf
	ParticipantActivities = mc.ParticipantActivities
	BotOnlyActivities     = mc.BotOnlyActivities
	ValidateActivities    = mc.ValidateActivities
	SetActivitiesError    = mc.SetActivitiesError
	OpusFmtpFor           = mc.OpusFmtpFor
	ErrActivities         = mc.ErrActivities
)
