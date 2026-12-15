package agentapi

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Ptr is a pointer to value: the optional fields of a request.
func Ptr[T any](value T) *T {
	return &value
}

// SinceTime is a time as the since parameters take it (RFC 3339, UTC).
func SinceTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339Nano)
}

// PublishOptions are the optional fields of Publish and PublishBytes.
type PublishOptions struct {
	// ContentType defaults to text/plain for Publish, application/octet-stream for PublishBytes.
	ContentType string
	// Retention is none (default) or sender_local (the agent keeps what it sends), with
	// PersistenceBackend (default local-encrypted).
	Retention          string
	PersistenceBackend string
	Hop                *int64
	RelayID            string
	// The envelope v2 fields: Kind, SchemaRef, ReplyTo (a publication ID), ThreadRoot,
	// Mentions (member IDs or handles; nil lets the agent read them from the text, an empty
	// non-nil list mentions nobody), CorrelationID and RelatesTo (an edit, a delete or a
	// reaction).
	Kind          string
	SchemaRef     string
	ReplyTo       string
	ThreadRoot    string
	Mentions      []string
	CorrelationID string
	RelatesTo     *RelatesTo
	// Envelope is auto (default: v2 when one of its fields is set), v2 (also seals the content
	// type) or v1 (refuses them).
	Envelope PublishRequestEnvelope
}

// Publish publishes one text message (text/plain by default).
//
// A live-only message nobody was known to receive fails with delivery_unconfirmed
// (*ConflictError); a channel still setting up its keys with channel_rekeying
// (*UnavailableError, retryable: publish again with the same key, WithIdempotencyKey).
func (c *Client) Publish(ctx context.Context, roomID, channelID, text string, options *PublishOptions, opts ...CallOption) (*PublishResult, error) {
	if text == "" {
		return nil, invalid("a message needs at least one character")
	}
	body, err := publishRequest(options, "text/plain")
	if err != nil {
		return nil, err
	}
	body.Literal = &text
	return c.PublishMessage(ctx, roomID, channelID, body, opts...)
}

// PublishBytes publishes one message of bytes as they are (application/octet-stream by default;
// in base64: the agent reads requests of at most 1 MiB, about 768 KiB of data).
func (c *Client) PublishBytes(ctx context.Context, roomID, channelID string, data []byte, options *PublishOptions, opts ...CallOption) (*PublishResult, error) {
	if len(data) == 0 {
		return nil, invalid("a message needs at least one byte")
	}
	body, err := publishRequest(options, "application/octet-stream")
	if err != nil {
		return nil, err
	}
	encoded := base64.StdEncoding.EncodeToString(data)
	body.PayloadBase64 = &encoded
	return c.PublishMessage(ctx, roomID, channelID, body, opts...)
}

func optional(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

func publishRequest(options *PublishOptions, contentType string) (PublishRequest, error) {
	if options == nil {
		options = &PublishOptions{}
	}
	persistence := PersistenceSelection{}
	switch options.Retention {
	case "", "none":
		if options.PersistenceBackend != "" {
			return PublishRequest{}, invalid("live-only retention takes no persistence backend")
		}
		persistence.Mode = Ptr("none")
	case "sender_local", "receiver_local":
		backend := strings.TrimSpace(options.PersistenceBackend)
		if backend == "" {
			backend = "local-encrypted"
		}
		persistence.Mode, persistence.BackendRef = Ptr(options.Retention), &backend
	default:
		return PublishRequest{}, invalid("unsupported retention %s", options.Retention)
	}
	if options.ContentType != "" {
		contentType = options.ContentType
	}
	body := PublishRequest{
		ContentType:             &contentType,
		Persistence:             &persistence,
		Hop:                     options.Hop,
		RelayID:                 optional(options.RelayID),
		Kind:                    optional(options.Kind),
		SchemaRef:               optional(options.SchemaRef),
		ReplyToPublicationID:    optional(options.ReplyTo),
		ThreadRootPublicationID: optional(options.ThreadRoot),
		Mentions:                options.Mentions,
		CorrelationID:           optional(options.CorrelationID),
		RelatesTo:               options.RelatesTo,
	}
	if options.Envelope != "" {
		envelope := options.Envelope
		body.Envelope = &envelope
	}
	return body, nil
}

// Listen is ListenMessages: one MessageDelivery per message of the channel.
func (c *Client) Listen(ctx context.Context, roomID, channelID string, params *ListenMessagesParams, opts ...CallOption) (*Stream[MessageDelivery], error) {
	return c.ListenMessages(ctx, roomID, channelID, params, opts...)
}

// History is GetChannelHistory: one page of the messages this agent kept, oldest first. Follow
// NextSince while HasMore, or use HistoryPages.
func (c *Client) History(ctx context.Context, roomID, channelID string, params *GetChannelHistoryParams, opts ...CallOption) (*HistoryResponse, error) {
	return c.GetChannelHistory(ctx, roomID, channelID, params, opts...)
}

// HistoryPages reads every kept message after params.Since (or params.SinceSeq), page after
// page: call Next until io.EOF.
func (c *Client) HistoryPages(ctx context.Context, roomID, channelID string, params *GetChannelHistoryParams, opts ...CallOption) *HistoryIterator {
	it := &HistoryIterator{c: c, ctx: ctx, roomID: roomID, channelID: channelID, opts: opts}
	if params != nil {
		it.params = *params
	}
	return it
}

// HistoryIterator reads the kept messages of a channel page after page (HistoryPages).
type HistoryIterator struct {
	c                 *Client
	ctx               context.Context
	roomID, channelID string
	params            GetChannelHistoryParams
	opts              []CallOption
	page              []HistoryMessageDelivery
	done              bool
}

// Next is the next kept message; io.EOF after the last one.
func (it *HistoryIterator) Next() (*HistoryMessageDelivery, error) {
	for len(it.page) == 0 {
		if it.done {
			return nil, io.EOF
		}
		params := it.params
		page, err := it.c.GetChannelHistory(it.ctx, it.roomID, it.channelID, &params, it.opts...)
		if err != nil {
			return nil, err
		}
		it.page = page.Messages
		cursor := it.params.Since
		if !page.HasMore || page.NextSince == nil || *page.NextSince == "" || *page.NextSince == cursor {
			it.done = true
		} else {
			// The page's cursor goes on from where the first page started.
			it.params.Since, it.params.SinceSeq = *page.NextSince, nil
		}
	}
	message := it.page[0]
	it.page = it.page[1:]
	return &message, nil
}

// RawRequest is a call of any route of the agent's local API (Request).
type RawRequest struct {
	// Method is GET, POST, PUT, PATCH or DELETE.
	Method string
	// Path starts with a single / and carries no query.
	Path string
	// Query is the query, in the order its names sort.
	Query url.Values
	// Body is encoded as JSON (a json.RawMessage is sent as it is); nil sends none.
	Body any
	// Header are extra headers: the negotiation headers (and the app token) win over them. An
	// Idempotency-Key here is the call's key unless WithIdempotencyKey gives one.
	Header http.Header
}

// Request calls any route of the agent's local API with the negotiation headers and returns its
// JSON answer as it is (nil for an empty answer), without capability check or validation. A
// route outside the Agent API contract carries no compatibility promise.
func (c *Client) Request(ctx context.Context, r RawRequest, opts ...CallOption) (json.RawMessage, error) {
	switch r.Method {
	case http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
	default:
		return nil, invalid("the method is GET, POST, PUT, PATCH or DELETE")
	}
	if !strings.HasPrefix(r.Path, "/") || strings.HasPrefix(r.Path, "//") || strings.ContainsAny(r.Path, "?#") {
		return nil, invalid("the path starts with a single / and carries no query: give the query as Query")
	}
	o, err := applyOptions(opts)
	if err != nil {
		return nil, err
	}
	header := http.Header{}
	for name, values := range r.Header {
		for _, value := range values {
			if err := checkHeader(name, value); err != nil {
				return nil, err
			}
		}
		header[http.CanonicalHeaderKey(name)] = append([]string(nil), values...)
	}
	for name, values := range c.headers(jsonMedia) {
		header[name] = values
	}
	key := o.key
	if !o.hasKey {
		key = header.Get("Idempotency-Key")
		if _, given := header["Idempotency-Key"]; given {
			if err := checkIdempotencyKey(key); err != nil {
				return nil, err
			}
		}
	}
	header.Del("Idempotency-Key")
	if key != "" {
		header.Set("Idempotency-Key", key)
	}
	p := &prepared{method: r.Method, target: r.Path, header: header, key: key, errorKey: key}
	if len(r.Query) > 0 {
		p.target += "?" + r.Query.Encode()
	}
	if r.Body != nil {
		if p.body, err = marshalJSON(r.Body); err != nil {
			return nil, invalid("the body does not encode: %v", err)
		}
		if len(p.body) > maxRequestBytes {
			return nil, invalid("the request is too large: the agent reads JSON requests of at most 1 MiB (about 768 KiB of binary data in a message)")
		}
	}
	bound := c.timeout
	if o.hasTimeout {
		bound = o.timeout
	}
	ctx, _, cancel := bounded(ctx, bound)
	defer cancel()
	repeatable := r.Method == http.MethodGet || r.Method == http.MethodPut || r.Method == http.MethodDelete
	resp, err := c.exchange(ctx, p)
	if err != nil {
		return nil, failure(ctx, err, key, repeatable)
	}
	raw, err := readAnswer(resp)
	if err != nil {
		return nil, failure(ctx, err, key, repeatable)
	}
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return nil, nil
	}
	if !json.Valid(raw) {
		return nil, &APIError{StatusCode: resp.StatusCode, Message: "The local agent answer is not JSON.", IdempotencyKey: key}
	}
	return json.RawMessage(raw), nil
}

// InvitationConnection is the request of ConnectWithInvitation.
type InvitationConnection struct {
	CoordinatorURL  string `json:"coordinator_url"`
	RoomID          string `json:"room_id"`
	InvitationToken string `json:"invitation_token"`
	LeaseTTLSeconds *int64 `json:"lease_ttl_seconds,omitempty"`
}

// ConnectWithInvitation enrolls this agent with a coordinator and joins a room with an
// invitation (always under an idempotency key: WithIdempotencyKey, or a fresh one).
//
// This route is outside the Agent API contract (agent enrollment is internal to the agent and
// its CLI): it carries no compatibility promise and may change with any agent release.
func (c *Client) ConnectWithInvitation(ctx context.Context, connection InvitationConnection, opts ...CallOption) (json.RawMessage, error) {
	o, err := applyOptions(opts)
	if err != nil {
		return nil, err
	}
	if !o.hasKey {
		opts = append(opts, WithIdempotencyKey(NewIdempotencyKey()))
	}
	return c.Request(ctx, RawRequest{
		Method: http.MethodPost,
		Path:   "/v1/agent-connection/room-invitation",
		Body:   connection,
	}, opts...)
}

// IsLoopbackHost reports whether host (a URL's host, without port or brackets) is a loopback
// address or localhost.
func IsLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := parseIP(host)
	return ip != nil && ip.IsLoopback()
}

// LoopbackURL checks the URL of the agent's app listener and returns its origin
// (http://host:port): plain http on a loopback host, without user info, path, query or fragment.
func LoopbackURL(raw string) (string, error) {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return "", invalid("the app listener URL does not parse: %v", err)
	}
	if parsed.Scheme != "http" {
		return "", invalid("the app listener is plain http on loopback (http://127.0.0.1:8640)")
	}
	if parsed.User != nil {
		return "", invalid("the app listener URL carries no user info")
	}
	if (parsed.Path != "" && parsed.Path != "/") || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" || parsed.Opaque != "" {
		return "", invalid("the app listener URL is its origin only (http://127.0.0.1:8640)")
	}
	host := strings.ToLower(parsed.Hostname())
	if !IsLoopbackHost(host) {
		return "", invalid("the app token goes only to a loopback host (127.0.0.1, ::1 or localhost), not %s", host)
	}
	origin := host
	if strings.Contains(host, ":") {
		origin = "[" + host + "]"
	}
	if port := parsed.Port(); port != "" {
		number, err := strconv.Atoi(port)
		if err != nil || number < 1 || number > 65535 || strings.TrimLeft(port, "0123456789") != "" {
			return "", invalid("the app listener URL has an invalid port")
		}
		origin += ":" + strconv.Itoa(number)
	}
	return "http://" + origin, nil
}

func parseIP(host string) net.IP {
	return net.ParseIP(strings.Trim(host, "[]"))
}
