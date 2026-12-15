package media

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// DefaultBaseURL is the public API the Media API lives on.
const DefaultBaseURL = "https://beamcore.b1m.ai"

// RequestError is a failed Media API, directory or node call: the media error body
// {"error", "detail"} of spec 9.2 with its HTTP status.
type RequestError struct {
	// Status is the HTTP status, 0 when no response arrived.
	Status int
	// Code is the body's error code (invalid_request, not_found, token_expired, …).
	Code   string
	Detail *string
	// RetryAfter is retry_after_ms of 429/503 bodies, else the Retry-After header, else 0.
	RetryAfter       time.Duration
	CreditsRequired  *float64
	CreditsAvailable *float64
	// Field is set on 400 unknown_field (spec 9.2): the first request key the route does not
	// define, as a dotted path (client.foo, rtt_hints.0.x).
	Field *string
}

func (err *RequestError) Error() string {
	if err.Detail != nil && *err.Detail != "" {
		return fmt.Sprintf("media: %s (%d): %s", err.Code, err.Status, *err.Detail)
	}
	return fmt.Sprintf("media: %s (%d)", err.Code, err.Status)
}

// ErrorCode returns the media error code of err, or "".
func ErrorCode(err error) string {
	var request *RequestError
	if errors.As(err, &request) {
		return request.Code
	}
	return TokenErrorCode(err)
}

// ClientOptions configures a Client.
type ClientOptions struct {
	// APIKey is a Beam API key (sent as x-api-key).
	APIKey string
	// BaseURL is the public API (default DefaultBaseURL).
	BaseURL string
	// DirectoryURL is the edge directory (config BEAM_MEDIA_DIRECTORY_URL), required by Join.
	DirectoryURL string
	// HTTPClient defaults to a client with a 30 s timeout.
	HTTPClient *http.Client
}

// Client calls the Media API (spec 9.2) with an API key, and the media-token routes
// (directory join, ClearKey licences, beacons) with a media token.
type Client struct {
	apiKey       string
	baseURL      string
	directoryURL string
	http         *http.Client
}

// NewClient returns a Media API client.
func NewClient(options ClientOptions) (*Client, error) {
	if options.APIKey == "" {
		return nil, errors.New("media: APIKey is required")
	}
	client := &Client{apiKey: options.APIKey, baseURL: strings.TrimRight(options.BaseURL, "/"),
		directoryURL: strings.TrimRight(options.DirectoryURL, "/"), http: options.HTTPClient}
	if client.baseURL == "" {
		client.baseURL = DefaultBaseURL
	}
	if client.http == nil {
		client.http = &http.Client{Timeout: 30 * time.Second}
	}
	return client, nil
}

// ---- request bodies (shapes of packages/media-contracts/src/wire.ts) ----

type CreateProjectRequest struct {
	Name string `json:"name"`
}

type UpdateProjectRequest struct {
	Name          *string `json:"name,omitempty"`
	TokenAudience *string `json:"token_audience,omitempty"`
}

type AddSigningKeyRequest struct {
	PublicKey string  `json:"public_key"`
	KID       *string `json:"kid,omitempty"`
	Label     *string `json:"label,omitempty"`
}

type ManagedTokenRequest struct {
	SessionID string   `json:"session_id"`
	Role      string   `json:"role"`
	Identity  string   `json:"identity"`
	Name      *string  `json:"name,omitempty"`
	Tracks    []string `json:"tracks,omitempty"`
	Region    *string  `json:"region,omitempty"`
	Meta      *string  `json:"meta,omitempty"`
	TTLS      *int64   `json:"ttl_s,omitempty"`
}

type ManagedToken struct {
	Token     string `json:"token"`
	ExpiresAt string `json:"expires_at"`
}

type ProtectionRequest struct {
	Mode        string  `json:"mode"`
	KeyProvider *string `json:"key_provider,omitempty"`
}

type RecordingRequest struct {
	Enabled    bool   `json:"enabled"`
	DVRWindowS *int64 `json:"dvr_window_s,omitempty"`
	// PublicKey (S85, spec 9.14): the X25519 recording key (32 bytes, B64URL) of a recorded e2ee interactive or stage
	// session. Required there, refused on any other session; such a session takes no DVRWindowS.
	PublicKey *string `json:"public_key,omitempty"`
}

// CreateSessionRequest is the create-session body of spec 9.3.
type CreateSessionRequest struct {
	ProjectID       string             `json:"project_id"`
	DeliveryProfile string             `json:"delivery_profile"` // interactive | stage | broadcast
	Name            *string            `json:"name,omitempty"`
	Protection      *ProtectionRequest `json:"protection,omitempty"`
	HLSOutput       *bool              `json:"hls_output,omitempty"`
	// Ladder (spec 9.3, S52): nil for the default ladder, SourceLadderRequest() for a broadcast
	// without a GPU (the publisher's H.264 copied as one rendition), or LadderRequestOf(ladder).
	// Never send a zero LadderRequest: it fails to encode (ErrLadderRequest).
	Ladder          *LadderRequest    `json:"ladder,omitempty"`
	Recording       *RecordingRequest `json:"recording,omitempty"`
	Regions         []string          `json:"regions,omitempty"`
	MaxParticipants *int64            `json:"max_participants,omitempty"`
	Metadata        *string           `json:"metadata,omitempty"`
	// StartGraceS (broadcast only, spec 9.3): how long a scheduled broadcast that never connected
	// survives the idle sweep, SessionStartGraceMinS to SessionStartGraceMaxS (default
	// SessionStartGraceDefaultS). Core refuses it for other profiles.
	StartGraceS *int64 `json:"start_grace_s,omitempty"`
	// IdleEndS (broadcast only, spec 9.3, S55): once the broadcast had a connection, how long it
	// survives without connections, so a paused encoder keeps the session, its stream keys and
	// ingest URLs; SessionIdleEndMinS to SessionIdleEndMaxS, nil for Core's 10-minute rule. Core
	// refuses it for other profiles. The session resource shows it as MediaSession.IdleEndS.
	IdleEndS *int64 `json:"idle_end_s,omitempty"`
}

// DenyRequest revokes one token (Nonce, Exp) or an identity until Until (unix seconds).
type DenyRequest struct {
	Nonce    *string `json:"nonce,omitempty"`
	Exp      *int64  `json:"exp,omitempty"`
	Identity *string `json:"identity,omitempty"`
	Until    *int64  `json:"until,omitempty"`
}

// KickRequest kicks a participant (ParticipantID) or an identity.
type KickRequest struct {
	ParticipantID *string `json:"participant_id,omitempty"`
	Identity      *string `json:"identity,omitempty"`
	Reason        *string `json:"reason,omitempty"`
}

type StreamKeyRequest struct {
	Label *string `json:"label,omitempty"`
}

type WebhookRequest struct {
	URL    string   `json:"url"`
	Events []string `json:"events"`
}

// ListSessionsOptions filters GET /v1/media/sessions.
type ListSessionsOptions struct {
	ProjectID string
	// ChannelID lists the sessions a broadcast channel opened (spec 9.2, S60).
	ChannelID string
	Status    string // idle | live | ended
	Cursor    string
	Limit     int
}

// ListChannelsOptions filters GET /v1/media/channels.
type ListChannelsOptions struct {
	ProjectID string
	Cursor    string
	Limit     int
}

// UsageQuery filters GET /v1/media/usage (From, To: ISO 8601).
type UsageQuery struct {
	ProjectID string
	From      string
	To        string
}

// SessionParticipant is a participant of GET /v1/media/sessions/{id}/participants.
type SessionParticipant struct {
	Participant
	ConnectedNodeID string `json:"connected_node_id"`
}

type ProjectPage struct {
	Projects   []MediaProject `json:"projects"`
	NextCursor *string        `json:"next_cursor"`
}

type SessionPage struct {
	Sessions   []MediaSession `json:"sessions"`
	NextCursor *string        `json:"next_cursor"`
}

// ChannelPage is a page of GET /v1/media/channels.
type ChannelPage struct {
	Channels   []MediaChannel `json:"channels"`
	NextCursor *string        `json:"next_cursor"`
}

// ---- projects and keys ----

func (client *Client) CreateProject(ctx context.Context, request CreateProjectRequest) (MediaProject, error) {
	var out MediaProject
	return out, client.do(ctx, http.MethodPost, "/v1/media/projects", nil, request, &out)
}

func (client *Client) ListProjects(ctx context.Context, cursor string, limit int) (ProjectPage, error) {
	var out ProjectPage
	return out, client.do(ctx, http.MethodGet, "/v1/media/projects", page(cursor, limit), nil, &out)
}

func (client *Client) GetProject(ctx context.Context, projectID string) (MediaProject, error) {
	var out MediaProject
	return out, client.do(ctx, http.MethodGet, "/v1/media/projects/"+url.PathEscape(projectID), nil, nil, &out)
}

// UpdateProject renames a project or changes its token audience (applies from the next topology revision).
func (client *Client) UpdateProject(ctx context.Context, projectID string, request UpdateProjectRequest) (MediaProject, error) {
	var out MediaProject
	return out, client.do(ctx, http.MethodPatch, "/v1/media/projects/"+url.PathEscape(projectID), nil, request, &out)
}

// DeleteProject deletes a project and ends its sessions.
func (client *Client) DeleteProject(ctx context.Context, projectID string) error {
	return client.do(ctx, http.MethodDelete, "/v1/media/projects/"+url.PathEscape(projectID), nil, nil, nil)
}

// AddSigningKey registers a customer public key (kid may not start beam-svc- or mk-).
func (client *Client) AddSigningKey(ctx context.Context, projectID string, request AddSigningKeyRequest) (SigningKey, error) {
	var out SigningKey
	return out, client.do(ctx, http.MethodPost, projectPath(projectID, "keys"), nil, request, &out)
}

// RotateManagedKey rotates the project's Core-managed key (mk-…).
func (client *Client) RotateManagedKey(ctx context.Context, projectID string, label *string) (SigningKey, error) {
	body := struct {
		Managed bool    `json:"managed"`
		Label   *string `json:"label,omitempty"`
	}{Managed: true, Label: label}
	var out SigningKey
	return out, client.do(ctx, http.MethodPost, projectPath(projectID, "keys"), nil, body, &out)
}

func (client *Client) ListSigningKeys(ctx context.Context, projectID string) ([]SigningKey, error) {
	var out struct {
		Keys []SigningKey `json:"keys"`
	}
	return out.Keys, client.do(ctx, http.MethodGet, projectPath(projectID, "keys"), nil, nil, &out)
}

// RevokeSigningKey revokes a key; it leaves the next topology revision.
func (client *Client) RevokeSigningKey(ctx context.Context, projectID, kid string) error {
	return client.do(ctx, http.MethodDelete, projectPath(projectID, "keys/"+url.PathEscape(kid)), nil, nil, nil)
}

// CreateManagedToken mints a token with the project's managed key (backends without their own key).
func (client *Client) CreateManagedToken(ctx context.Context, projectID string, request ManagedTokenRequest) (ManagedToken, error) {
	var out ManagedToken
	return out, client.do(ctx, http.MethodPost, projectPath(projectID, "tokens"), nil, request, &out)
}

// ---- sessions ----

func (client *Client) CreateSession(ctx context.Context, request CreateSessionRequest) (MediaSession, error) {
	var out MediaSession
	return out, client.do(ctx, http.MethodPost, "/v1/media/sessions", nil, request, &out)
}

func (client *Client) ListSessions(ctx context.Context, options ListSessionsOptions) (SessionPage, error) {
	query := page(options.Cursor, options.Limit)
	if options.ProjectID != "" {
		query.Set("project_id", options.ProjectID)
	}
	if options.ChannelID != "" {
		query.Set("channel_id", options.ChannelID)
	}
	if options.Status != "" {
		query.Set("status", options.Status)
	}
	var out SessionPage
	return out, client.do(ctx, http.MethodGet, "/v1/media/sessions", query, nil, &out)
}

func (client *Client) GetSession(ctx context.Context, sessionID string) (MediaSession, error) {
	var out MediaSession
	return out, client.do(ctx, http.MethodGet, sessionPath(sessionID, ""), nil, nil, &out)
}

// EndSession ends a session (nodes drain, session.ended fires).
func (client *Client) EndSession(ctx context.Context, sessionID string) error {
	return client.do(ctx, http.MethodDelete, sessionPath(sessionID, ""), nil, nil, nil)
}

// GetTopology returns the session's current media-topology/v1 document.
func (client *Client) GetTopology(ctx context.Context, sessionID string) (Topology, error) {
	var out Topology
	return out, client.do(ctx, http.MethodGet, sessionPath(sessionID, "topology"), nil, nil, &out)
}

func (client *Client) ListParticipants(ctx context.Context, sessionID string) ([]SessionParticipant, error) {
	var out struct {
		Participants []SessionParticipant `json:"participants"`
	}
	return out.Participants, client.do(ctx, http.MethodGet, sessionPath(sessionID, "participants"), nil, nil, &out)
}

func (client *Client) GetLiveView(ctx context.Context, sessionID string) (MediaLiveView, error) {
	var out MediaLiveView
	return out, client.do(ctx, http.MethodGet, sessionPath(sessionID, "live"), nil, nil, &out)
}

// DenyToken revokes one token until its expiry.
func (client *Client) DenyToken(ctx context.Context, sessionID, nonce string, exp int64) error {
	return client.do(ctx, http.MethodPost, sessionPath(sessionID, "deny"), nil, DenyRequest{Nonce: &nonce, Exp: &exp}, nil)
}

// DenyIdentity refuses every token of an identity until until (unix seconds).
func (client *Client) DenyIdentity(ctx context.Context, sessionID, identity string, until int64) error {
	return client.do(ctx, http.MethodPost, sessionPath(sessionID, "deny"), nil, DenyRequest{Identity: &identity, Until: &until}, nil)
}

// Kick kicks a participant or an identity; Core denies the identity until the kicked token's expiry.
func (client *Client) Kick(ctx context.Context, sessionID string, request KickRequest) error {
	if (request.ParticipantID == nil) == (request.Identity == nil) {
		return errors.New("media: kick names exactly one of ParticipantID and Identity")
	}
	return client.do(ctx, http.MethodPost, sessionPath(sessionID, "kick"), nil, request, nil)
}

// ---- stream keys ----

// CreateStreamKey returns the key with Key set: it is shown only here and on rotation.
func (client *Client) CreateStreamKey(ctx context.Context, sessionID string, request StreamKeyRequest) (StreamKey, error) {
	var out StreamKey
	return out, client.do(ctx, http.MethodPost, sessionPath(sessionID, "stream-keys"), nil, request, &out)
}

func (client *Client) ListStreamKeys(ctx context.Context, sessionID string) ([]StreamKey, error) {
	var out struct {
		StreamKeys []StreamKey `json:"stream_keys"`
	}
	return out.StreamKeys, client.do(ctx, http.MethodGet, sessionPath(sessionID, "stream-keys"), nil, nil, &out)
}

// DefaultIngestReadyTimeout bounds WaitIngestReady when its context has no deadline (as the Node
// server SDK's waitForIngestReady).
const DefaultIngestReadyTimeout = 120 * time.Second

// Reasons of an IngestInactiveError: why a stream key's ingest cannot become ready by waiting.
const (
	// IngestInactiveRevoked: the key is revoked (or was rotated away).
	IngestInactiveRevoked = "revoked"
	// IngestInactiveSessionEnded: the session key's session has ended.
	IngestInactiveSessionEnded = "session_ended"
	// IngestInactiveNoSession: the channel key's channel has no open session (spec 9.4, S60).
	// Publish over the channel WHIP URL (it opens one), call OpenChannelSession, or set
	// IngestStandby, then wait again.
	IngestInactiveNoSession = "no_session"
)

// ErrCodeIngestInactive is the RequestError code of an IngestInactiveError.
const ErrCodeIngestInactive = "ingest_inactive"

// IngestInactiveError ends WaitIngestReady and WaitChannelIngestReady at once, as an outcome
// distinct from a timeout: Core answered ready false with retry_after_ms null, so waiting does not
// help (spec 9.4). errors.As finds it; it also unwraps to a RequestError 409 ingest_inactive.
type IngestInactiveError struct {
	// Reason is IngestInactiveRevoked, IngestInactiveSessionEnded or IngestInactiveNoSession.
	Reason string
	// StreamKey is the key as Core last listed it.
	StreamKey StreamKey
	request   *RequestError
}

func (err *IngestInactiveError) Error() string { return err.request.Error() }

// Unwrap returns the RequestError (409 ingest_inactive) the error stands for.
func (err *IngestInactiveError) Unwrap() error { return err.request }

func ingestInactive(key StreamKey) *IngestInactiveError {
	reason, detail := IngestInactiveSessionEnded, "stream key "+key.ID+" cannot become ready: its session has ended"
	switch {
	case key.Status == "revoked":
		reason, detail = IngestInactiveRevoked, "stream key "+key.ID+" is revoked"
	case key.ChannelID != nil:
		reason, detail = IngestInactiveNoSession, "channel "+*key.ChannelID+" has no open session: publish over its WHIP URL, open one (OpenChannelSession) or set ingest_standby"
	}
	return &IngestInactiveError{Reason: reason, StreamKey: key,
		request: &RequestError{Status: http.StatusConflict, Code: ErrCodeIngestInactive, Detail: &detail}}
}

// WaitIngestReady waits until a session stream key's ingest URLs are usable (ingest.ready, spec
// 9.4): the session's ingest node runs on a Worker, its topology lists the key, and the Worker's
// edge host is ready. It asks again after each retry_after_ms until ctx ends, or for
// DefaultIngestReadyTimeout when ctx has no deadline; a wait that runs out is a RequestError
// ingest_not_ready (503). When Core answers not ready with retry_after_ms null (the key is revoked
// or the session ended) it returns at once with an *IngestInactiveError, a distinct outcome; a key
// that is gone is not_found (404). Connect an encoder or a WHIP publisher only after it returns.
func (client *Client) WaitIngestReady(ctx context.Context, sessionID, streamKeyID string) (StreamKey, error) {
	return client.waitIngestReady(ctx, "session "+sessionID, streamKeyID, func(ctx context.Context) ([]StreamKey, error) {
		return client.ListStreamKeys(ctx, sessionID)
	})
}

// WaitChannelIngestReady is WaitIngestReady for a channel stream key (spec 9.4, S60): ready once
// the channel has an open session on which the key is ready and its RTMP/SRT name points at that
// session's ingest Worker. A channel with no open session ends the wait at once with an
// *IngestInactiveError of reason IngestInactiveNoSession. A WHIP publisher on the channel URL needs
// no wait (Core waits for the ingest itself); RTMP and SRT encoders must not resolve the channel
// name before the key was ready once (a resolver may cache the negative answer).
func (client *Client) WaitChannelIngestReady(ctx context.Context, channelID, streamKeyID string) (StreamKey, error) {
	return client.waitIngestReady(ctx, "channel "+channelID, streamKeyID, func(ctx context.Context) ([]StreamKey, error) {
		return client.ListChannelStreamKeys(ctx, channelID)
	})
}

func (client *Client) waitIngestReady(ctx context.Context, owner, streamKeyID string, list func(context.Context) ([]StreamKey, error)) (StreamKey, error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, DefaultIngestReadyTimeout)
		defer cancel()
	}
	for {
		keys, err := list(ctx)
		if err != nil {
			return StreamKey{}, err
		}
		var key *StreamKey
		for index := range keys {
			if keys[index].ID == streamKeyID {
				key = &keys[index]
			}
		}
		if key == nil {
			detail := "stream key " + streamKeyID + " is not a key of " + owner
			return StreamKey{}, &RequestError{Status: http.StatusNotFound, Code: "not_found", Detail: &detail}
		}
		if key.Ingest.Ready {
			return *key, nil
		}
		if key.Ingest.RetryAfterMS == nil {
			return *key, ingestInactive(*key)
		}
		retryAfter := time.Duration(*key.Ingest.RetryAfterMS) * time.Millisecond
		if deadline, _ := ctx.Deadline(); time.Until(deadline) < retryAfter {
			detail := "the ingest of " + owner + " was not ready in time"
			return *key, &RequestError{Status: http.StatusServiceUnavailable, Code: "ingest_not_ready", Detail: &detail, RetryAfter: retryAfter}
		}
		timer := time.NewTimer(retryAfter)
		select {
		case <-ctx.Done():
			timer.Stop()
			return *key, ctx.Err()
		case <-timer.C:
		}
	}
}

// RotateStreamKey issues a new key; the old one is refused at once.
func (client *Client) RotateStreamKey(ctx context.Context, sessionID, streamKeyID string) (StreamKey, error) {
	var out StreamKey
	return out, client.do(ctx, http.MethodPost, sessionPath(sessionID, "stream-keys/"+url.PathEscape(streamKeyID)+"/rotate"), nil, nil, &out)
}

func (client *Client) RevokeStreamKey(ctx context.Context, sessionID, streamKeyID string) error {
	return client.do(ctx, http.MethodDelete, sessionPath(sessionID, "stream-keys/"+url.PathEscape(streamKeyID)), nil, nil, nil)
}

// ---- broadcast channels (spec 9.11, S60) ----

// CreateChannel creates a broadcast channel. With IngestStandby true Core opens its session at
// once: a credit refusal (402 insufficient_credits, 503 price_book_unavailable) fails the request
// and creates nothing; beyond the project's standby cap it is 409 channel_standby_limit.
func (client *Client) CreateChannel(ctx context.Context, request CreateChannelRequest) (MediaChannel, error) {
	if err := ValidateCreateChannelRequest(request); err != nil {
		return MediaChannel{}, invalidRequest(err)
	}
	var out MediaChannel
	return out, client.do(ctx, http.MethodPost, "/v1/media/channels", nil, request, &out)
}

func (client *Client) ListChannels(ctx context.Context, options ListChannelsOptions) (ChannelPage, error) {
	query := page(options.Cursor, options.Limit)
	if options.ProjectID != "" {
		query.Set("project_id", options.ProjectID)
	}
	var out ChannelPage
	return out, client.do(ctx, http.MethodGet, "/v1/media/channels", query, nil, &out)
}

// GetChannel returns a channel; StandbyError is set while standby could not open a session (the
// refusal Core got and when it tries again).
func (client *Client) GetChannel(ctx context.Context, channelID string) (MediaChannel, error) {
	var out MediaChannel
	return out, client.do(ctx, http.MethodGet, channelPath(channelID, ""), nil, nil, &out)
}

// UpdateChannel renames a channel, replaces its whole template (it applies to the next session the
// channel opens) or turns standby on or off. Turning standby on opens the session synchronously,
// as CreateChannel does, and changes nothing when refused; any update retries a failed standby
// at once.
func (client *Client) UpdateChannel(ctx context.Context, channelID string, request UpdateChannelRequest) (MediaChannel, error) {
	if err := ValidateUpdateChannelRequest(request); err != nil {
		return MediaChannel{}, invalidRequest(err)
	}
	var out MediaChannel
	return out, client.do(ctx, http.MethodPatch, channelPath(channelID, ""), nil, request, &out)
}

// DeleteChannel revokes the channel's keys, ends its current session (session.ended reason
// deleted) and removes its ingest name.
func (client *Client) DeleteChannel(ctx context.Context, channelID string) error {
	return client.do(ctx, http.MethodDelete, channelPath(channelID, ""), nil, nil, nil)
}

// OpenChannelSession opens the channel's session from its template, or returns the current one;
// created tells which (201 or 200). Use it before RTMP or SRT encoders connect to a channel
// without standby.
func (client *Client) OpenChannelSession(ctx context.Context, channelID string) (session MediaSession, created bool, err error) {
	status, err := client.doStatus(ctx, http.MethodPost, channelPath(channelID, "session"), nil, struct{}{}, &session)
	return session, status == http.StatusCreated, err
}

// CreateChannelStreamKey returns a channel key with Key set (shown only here and on rotation):
// it publishes into every session of the channel through the stable URLs of Ingest.
func (client *Client) CreateChannelStreamKey(ctx context.Context, channelID string, request StreamKeyRequest) (StreamKey, error) {
	var out StreamKey
	return out, client.do(ctx, http.MethodPost, channelPath(channelID, "stream-keys"), nil, request, &out)
}

func (client *Client) ListChannelStreamKeys(ctx context.Context, channelID string) ([]StreamKey, error) {
	var out struct {
		StreamKeys []StreamKey `json:"stream_keys"`
	}
	return out.StreamKeys, client.do(ctx, http.MethodGet, channelPath(channelID, "stream-keys"), nil, nil, &out)
}

// RotateChannelStreamKey issues a new key; the old one is refused at once on every session of
// the channel. Rotate channel keys regularly when encoders use RTMP, RTMPS or SRT, which hand the
// key to the ingest Worker.
func (client *Client) RotateChannelStreamKey(ctx context.Context, channelID, streamKeyID string) (StreamKey, error) {
	var out StreamKey
	return out, client.do(ctx, http.MethodPost, channelPath(channelID, "stream-keys/"+url.PathEscape(streamKeyID)+"/rotate"), nil, nil, &out)
}

// RevokeChannelStreamKey revokes a channel key on every session of the channel.
func (client *Client) RevokeChannelStreamKey(ctx context.Context, channelID, streamKeyID string) error {
	return client.do(ctx, http.MethodDelete, channelPath(channelID, "stream-keys/"+url.PathEscape(streamKeyID)), nil, nil, nil)
}

func invalidRequest(err error) *RequestError {
	detail := strings.TrimPrefix(err.Error(), "mediacontracts: ")
	return &RequestError{Code: "invalid_request", Detail: &detail}
}

// ---- recordings and usage ----

func (client *Client) ListRecordings(ctx context.Context, sessionID string) ([]Recording, error) {
	var out struct {
		Recordings []Recording `json:"recordings"`
	}
	return out.Recordings, client.do(ctx, http.MethodGet, sessionPath(sessionID, "recordings"), nil, nil, &out)
}

func (client *Client) GetRecording(ctx context.Context, recordingID string) (Recording, error) {
	var out Recording
	return out, client.do(ctx, http.MethodGet, "/v1/media/recordings/"+url.PathEscape(recordingID), nil, nil, &out)
}

func (client *Client) DeleteRecording(ctx context.Context, recordingID string) error {
	return client.do(ctx, http.MethodDelete, "/v1/media/recordings/"+url.PathEscape(recordingID), nil, nil, nil)
}

func (client *Client) GetSessionUsage(ctx context.Context, sessionID string) ([]UsageRow, error) {
	var out struct {
		Usage []UsageRow `json:"usage"`
	}
	return out.Usage, client.do(ctx, http.MethodGet, sessionPath(sessionID, "usage"), nil, nil, &out)
}

func (client *Client) GetUsage(ctx context.Context, query UsageQuery) ([]UsageRow, error) {
	values := url.Values{"project_id": {query.ProjectID}}
	if query.From != "" {
		values.Set("from", query.From)
	}
	if query.To != "" {
		values.Set("to", query.To)
	}
	var out struct {
		Usage []UsageRow `json:"usage"`
	}
	return out.Usage, client.do(ctx, http.MethodGet, "/v1/media/usage", values, nil, &out)
}

// ---- webhooks ----

// CreateWebhook returns the endpoint with Secret set: store it to verify deliveries.
func (client *Client) CreateWebhook(ctx context.Context, projectID string, request WebhookRequest) (WebhookEndpoint, error) {
	var out WebhookEndpoint
	return out, client.do(ctx, http.MethodPost, projectPath(projectID, "webhooks"), nil, request, &out)
}

func (client *Client) ListWebhooks(ctx context.Context, projectID string) ([]WebhookEndpoint, error) {
	var out struct {
		Webhooks []WebhookEndpoint `json:"webhooks"`
	}
	return out.Webhooks, client.do(ctx, http.MethodGet, projectPath(projectID, "webhooks"), nil, nil, &out)
}

func (client *Client) DeleteWebhook(ctx context.Context, projectID, webhookID string) error {
	return client.do(ctx, http.MethodDelete, projectPath(projectID, "webhooks/"+url.PathEscape(webhookID)), nil, nil, nil)
}

// RotateWebhookSecret returns the endpoint with its new Secret; both secrets sign for 24 h.
func (client *Client) RotateWebhookSecret(ctx context.Context, projectID, webhookID string) (WebhookEndpoint, error) {
	var out WebhookEndpoint
	return out, client.do(ctx, http.MethodPost, projectPath(projectID, "webhooks/"+url.PathEscape(webhookID)+"/rotate-secret"), nil, nil, &out)
}

// ---- protected mode ----

// GetContentKeys returns a protected session's content keys (for a customer ClearKey server).
func (client *Client) GetContentKeys(ctx context.Context, sessionID string) ([]ContentKey, error) {
	var out struct {
		Keys []ContentKey `json:"keys"`
	}
	return out.Keys, client.do(ctx, http.MethodGet, sessionPath(sessionID, "content-keys"), nil, nil, &out)
}

// RequestClearKeyLicense asks for a ClearKey licence with a media token; licenseURL is the
// join response's hls.content_key_url ("" uses the public API route).
func (client *Client) RequestClearKeyLicense(ctx context.Context, mediaToken, licenseURL string, request ClearKeyRequest) (ClearKeyResponse, error) {
	if licenseURL == "" {
		licenseURL = client.baseURL + "/v1/media/content-keys"
	}
	var out ClearKeyResponse
	return out, doJSON(ctx, client.http, http.MethodPost, licenseURL, bearer(mediaToken), request, &out, true)
}

// ---- media-token routes ----

// Join asks the edge directory for endpoints with a media token (spec 8.1).
func (client *Client) Join(ctx context.Context, mediaToken string, request JoinRequest) (JoinResponse, error) {
	return Join(ctx, client.http, client.directoryURL, mediaToken, request)
}

// SendBeacon posts one QoE beacon; beaconURL is the join response's beacon.url.
func (client *Client) SendBeacon(ctx context.Context, mediaToken, beaconURL string, beacon QoEBeacon) error {
	return SendBeacon(ctx, client.http, beaconURL, mediaToken, beacon)
}

// ---- transport ----

func projectPath(projectID, rest string) string {
	return "/v1/media/projects/" + url.PathEscape(projectID) + "/" + rest
}

func channelPath(channelID, rest string) string {
	path := "/v1/media/channels/" + url.PathEscape(channelID)
	if rest != "" {
		path += "/" + rest
	}
	return path
}

func sessionPath(sessionID, rest string) string {
	path := "/v1/media/sessions/" + url.PathEscape(sessionID)
	if rest != "" {
		path += "/" + rest
	}
	return path
}

func page(cursor string, limit int) url.Values {
	values := url.Values{}
	if cursor != "" {
		values.Set("cursor", cursor)
	}
	if limit > 0 {
		values.Set("limit", strconv.Itoa(limit))
	}
	return values
}

func bearer(token string) http.Header {
	return http.Header{"Authorization": {"Bearer " + token}}
}

func (client *Client) do(ctx context.Context, method, path string, query url.Values, body, out any) error {
	_, err := client.doStatus(ctx, method, path, query, body, out)
	return err
}

// doStatus is do that also returns the HTTP status of the answer (0 without one).
func (client *Client) doStatus(ctx context.Context, method, path string, query url.Values, body, out any) (int, error) {
	target := client.baseURL + path
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	return doJSONStatus(ctx, client.http, method, target, http.Header{"X-Api-Key": {client.apiKey}}, body, out, false)
}

// doJSON sends one JSON request. Contract messages produced by Core or nodes (strict) decode
// with UnmarshalStrict; Media API resources refuse unknown fields.
func doJSON(ctx context.Context, httpClient *http.Client, method, target string, header http.Header, body, out any, strict bool) error {
	_, err := doJSONStatus(ctx, httpClient, method, target, header, body, out, strict)
	return err
}

func doJSONStatus(ctx context.Context, httpClient *http.Client, method, target string, header http.Header, body, out any, strict bool) (int, error) {
	var reader io.Reader
	if body != nil {
		encoded, err := MarshalWire(body)
		if err != nil {
			return 0, err
		}
		reader = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(ctx, method, target, reader)
	if err != nil {
		return 0, err
	}
	for name, values := range header {
		request.Header[name] = values
	}
	request.Header.Set("Accept", "application/json")
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := httpClient.Do(request)
	if err != nil {
		detail := err.Error()
		return 0, &RequestError{Code: "network_error", Detail: &detail}
	}
	defer response.Body.Close()
	status := response.StatusCode
	data, err := io.ReadAll(io.LimitReader(response.Body, 16<<20))
	if err != nil {
		return status, err
	}
	if status < 200 || status > 299 {
		return status, requestError(response, data)
	}
	if out == nil {
		return status, nil
	}
	if strict {
		if err := UnmarshalStrict(data, out); err != nil {
			detail := err.Error()
			return status, &RequestError{Status: status, Code: "invalid_response", Detail: &detail}
		}
		return status, nil
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(out); err != nil {
		detail := err.Error()
		return status, &RequestError{Status: status, Code: "invalid_response", Detail: &detail}
	}
	return status, nil
}

func requestError(response *http.Response, data []byte) error {
	var body struct {
		Error            string   `json:"error"`
		Detail           *string  `json:"detail"`
		RetryAfterMS     *int64   `json:"retry_after_ms"`
		CreditsRequired  *float64 `json:"credits_required"`
		CreditsAvailable *float64 `json:"credits_available"`
		Field            *string  `json:"field"`
	}
	_ = json.Unmarshal(data, &body)
	err := &RequestError{Status: response.StatusCode, Code: body.Error, Detail: body.Detail,
		CreditsRequired: body.CreditsRequired, CreditsAvailable: body.CreditsAvailable, Field: body.Field}
	if err.Code == "" {
		err.Code = "http_" + strconv.Itoa(response.StatusCode)
	}
	if body.RetryAfterMS != nil {
		err.RetryAfter = time.Duration(*body.RetryAfterMS) * time.Millisecond
	} else if seconds, parseErr := strconv.Atoi(response.Header.Get("Retry-After")); parseErr == nil {
		err.RetryAfter = time.Duration(seconds) * time.Second
	}
	return err
}
