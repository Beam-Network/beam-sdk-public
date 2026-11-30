package participant

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
)

// TokenSource returns a valid media token. It is called on connect and on every reconnect
// (tokens are short-lived): fetch a fresh one from your backend there.
type TokenSource func(ctx context.Context) (string, error)

// StaticToken always returns token (enough for a session shorter than the token's lifetime).
func StaticToken(token string) TokenSource {
	return func(context.Context) (string, error) { return token, nil }
}

// Handlers receive the session's events and media. Every handler is optional; they run on
// the participant's goroutines and must not block for long.
type Handlers struct {
	// OnConnected fires after the welcome snapshot is complete (also after a reconnect).
	OnConnected          func(self media.Participant)
	OnParticipantJoined  func(media.Participant)
	OnParticipantLeft    func(participant media.Participant, reason string)
	OnParticipantUpdated func(media.Participant)
	OnTrackPublished     func(media.Participant, media.Track)
	OnTrackUnpublished   func(media.Participant, media.Track)
	OnTrackMuted         func(participant media.Participant, track media.Track, muted bool)
	// OnTrackState: the track's publisher lost its connection (track.State detached, until
	// track.GraceUntilMS) or reconnected within the grace (live), S54.
	OnTrackState          func(participant media.Participant, track media.Track)
	OnListenerCount       func(listeners int64)
	OnActiveSpeakers      func(speakers []ActiveSpeaker, dominant *media.Participant)
	OnLayerChanged        func(track media.Track, layer media.Layer, reason string)
	OnKicked              func(reason string)
	OnReconnecting        func(reason string)
	OnDisconnected        func(err error)
	OnEncodedFrame        func(EncodedFrame)
	OnAudioFrame          func(AudioFrame)
	OnVideoFrame          func(VideoFrame)
	OnSubscriptionFailure func(track media.Track, err error)
	// OnPublicationFailed fires when a publication could not be recovered (ICE restart and
	// re-publication on other nodes failed); the publication is closed.
	OnPublicationFailed func(publication *Publication, err error)
}

// ActiveSpeaker is one entry of active_speakers with its participant resolved.
type ActiveSpeaker struct {
	Participant media.Participant
	TrackID     string
	// LevelDBov is the RFC 6464 level (0 loudest, 127 silence).
	LevelDBov int64
}

// Config configures Connect.
type Config struct {
	// DirectoryURL is the edge directory base URL (config BEAM_MEDIA_DIRECTORY_URL).
	DirectoryURL string
	Token        TokenSource
	// Region is a broad region hint for the directory (optional).
	RTTHints []media.RTTHint

	// AudioSlots and VideoSlots are the receive slots of the WHEP offer (default 8 and 3).
	// A publish-only bot may set both to -1 (no slot; the event channel stays).
	AudioSlots, VideoSlots int

	// KeyProvider is required for e2ee sessions with key_provider "customer" (server
	// participants never hold MLS state; e2ee sessions with key_provider "mls" admit members only).
	KeyProvider KeyProvider

	// Codecs enables raw media (PCM, I420); without them only encoded frames are available.
	Codecs Codecs
	// DecodeAudio and DecodeVideo decode received tracks with Codecs and call OnAudioFrame and
	// OnVideoFrame (default: decode when OnAudioFrame / OnVideoFrame is set).
	DecodeAudio, DecodeVideo *bool

	Handlers Handlers

	// ICEServers are added to those of the join response and the node (optional).
	ICEServers []media.ICEServer
	// AutoReconnect re-joins the directory after a migrate event or a failed connection
	// (default true).
	AutoReconnect *bool
	// SendBeacons sends QoE beacons at the join response's interval (default true).
	SendBeacons *bool

	HTTPClient *http.Client
	Logger     *slog.Logger
	// ConnectTimeout bounds opening the connection once the directory answered with endpoints
	// (default 20 s).
	ConnectTimeout time.Duration
	// JoinMaxWait is the longest a join keeps asking the directory again while it answers
	// topology_pending, no_capacity or rate_limited (the first participant of a new session waits
	// for its nodes), honouring retry_after_ms (default 30 s; negative: no retry).
	JoinMaxWait time.Duration
}

func boolValue(value *bool, fallback bool) bool {
	if value == nil {
		return fallback
	}
	return *value
}

func (config *Config) defaults() {
	if config.AudioSlots == 0 {
		config.AudioSlots = 8
	}
	if config.VideoSlots == 0 {
		config.VideoSlots = 3
	}
	if config.AudioSlots < 0 {
		config.AudioSlots = 0
	}
	if config.VideoSlots < 0 {
		config.VideoSlots = 0
	}
	if config.HTTPClient == nil {
		config.HTTPClient = &http.Client{Timeout: 20 * time.Second}
	}
	if config.Logger == nil {
		config.Logger = slog.Default()
	}
	if config.ConnectTimeout == 0 {
		config.ConnectTimeout = 20 * time.Second
	}
	if config.JoinMaxWait == 0 {
		config.JoinMaxWait = 30 * time.Second
	}
}
