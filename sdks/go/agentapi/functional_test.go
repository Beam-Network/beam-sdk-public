package agentapi

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const (
	room    = "btr_room_r"
	channel = "btr_channel_c"
	member  = "btr_member_m"
	token   = "app-token-secret-1"
)

// full is a sample of a schema with every field, and the fields given.
func full(t *testing.T, schema string, fields map[string]any) map[string]any {
	t.Helper()
	spec := contract(t)
	node := spec.Schemas.Get(schema)
	if node == nil {
		t.Fatalf("no schema %s", schema)
	}
	out, _ := sample(spec, node, 0, true).(map[string]any)
	for name, value := range fields {
		if value == nil {
			delete(out, name)
			continue
		}
		out[name] = value
	}
	return out
}

// delivery is a message delivery of a schema, with its text as payload.
func delivery(t *testing.T, schema, publicationID, text string, fields map[string]any) map[string]any {
	t.Helper()
	values := map[string]any{
		"publication_id": publicationID,
		"payload":        base64Text(text),
		"publisher":      map[string]any{"member_id": "btr_member_grace", "display_name": "Grace", "is_room_owner": false},
	}
	for name, value := range fields {
		values[name] = value
	}
	out := full(t, schema, values)
	for _, name := range []string{"content_verified", "source", "envelope_version", "mentions_source"} {
		if _, given := fields[name]; !given {
			delete(out, name)
		}
	}
	return out
}

func base64Text(text string) string {
	data, _ := json.Marshal([]byte(text))
	var out string
	json.Unmarshal(data, &out)
	return out
}

// ndjson writes lines as an NDJSON stream.
func ndjson(w http.ResponseWriter, header map[string]string, lines ...any) {
	w.Header().Set("Content-Type", ndjsonMedia)
	w.Header().Set("Beam-Stream-Ready", "true")
	for name, value := range header {
		w.Header().Set(name, value)
	}
	w.WriteHeader(200)
	for _, line := range lines {
		data, _ := json.Marshal(line)
		w.Write(append(data, '\n'))
	}
	w.(http.Flusher).Flush()
}

// cut closes the connection without an answer.
func cut(w http.ResponseWriter) {
	conn, _, err := w.(http.Hijacker).Hijack()
	if err == nil {
		conn.Close()
	}
}

func TestBeamClientNamesTheApplicationAndABadNameIsRefused(t *testing.T) {
	fake := newFakeAgent(t, nil, nil)
	client := fake.client(t, Options{ClientName: "acme-notes/1.4.2"})
	if _, err := client.GetStatus(background()); err != nil {
		t.Fatal(err)
	}
	header := fake.last().Header
	if header.Get("Beam-Client") != "acme-notes/1.4.2" || header.Get("Beam-Local-API-Min") != "14" || header.Get("Beam-Local-API-Max") != "14" {
		t.Errorf("sent %v", header)
	}
	if header.Get("Beam-CLI-Version") != "" {
		t.Error("sent Beam-CLI-Version")
	}
	if _, err := New(Options{SocketPath: fake.socket, ClientName: "no version"}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("a bad name: %v", err)
	}
}

func TestTheHostOfASocketCallIsTheAgent(t *testing.T) {
	var host atomic.Value
	fake := newFakeAgent(t, nil, func(w http.ResponseWriter, r *http.Request, s seen) bool {
		host.Store(r.Host)
		return false
	})
	if _, err := fake.client(t, Options{}).GetStatus(background()); err != nil {
		t.Fatal(err)
	}
	if host.Load() != "beam-agent" {
		t.Errorf("Host %v", host.Load())
	}
}

func TestAnErrorKeepsTheCodeRetryabilityDetailsAndRetryAfter(t *testing.T) {
	later := time.Now().Add(30 * time.Second).UTC().Format(http.TimeFormat)
	fake := newFakeAgent(t, allCapabilities(), func(w http.ResponseWriter, r *http.Request, s seen) bool {
		switch {
		case strings.HasSuffix(s.Path, "/publish"):
			w.Header().Set("Retry-After", "7")
			writeError(w, 503, "channel_rekeying", "re-keying", map[string]any{"retryable": true, "details": map[string]any{"phase": "rekeying"}})
		case strings.HasSuffix(s.Path, "/whispers/"+member):
			writeError(w, 409, "message_idempotency_conflict", "other", map[string]any{"retryable": false})
		case s.Path == "/v1/rooms/"+room:
			w.Header().Set("Retry-After", later)
			writeError(w, 503, "daemon_stopping", "stopping", nil)
		case strings.HasSuffix(s.Path, "/keep"):
			writeError(w, 403, "app_token_scope_denied", "no", map[string]any{"details": map[string]any{"required_scope": "rooms:write"}})
		case strings.HasSuffix(s.Path, "/memberships"):
			writeError(w, 429, "resource_exhausted", "slow down", map[string]any{"details": map[string]any{"retry_after_seconds": 2.5}})
		default:
			return false
		}
		return true
	})
	client := fake.client(t, Options{})
	_, err := client.Publish(background(), room, channel, "hi", nil, WithIdempotencyKey("pub-1"))
	var unavailable *UnavailableError
	if !errors.As(err, &unavailable) {
		t.Fatalf("rekeying: %v", err)
	}
	if unavailable.Code != "channel_rekeying" || !unavailable.Retryable || unavailable.RetryAfter != 7*time.Second || unavailable.StatusCode != 503 {
		t.Errorf("rekeying: %+v", unavailable.APIError)
	}
	if unavailable.Details["phase"] != "rekeying" || unavailable.IdempotencyKey != "pub-1" {
		t.Errorf("rekeying: %+v", unavailable.APIError)
	}
	_, err = client.Whisper(background(), room, member, WhisperRequest{Text: Ptr("psst")})
	var conflict *ConflictError
	if !errors.As(err, &conflict) || conflict.Retryable {
		t.Errorf("conflict: %v", err)
	}
	_, err = client.GetRoom(background(), room)
	if !errors.As(err, &unavailable) || unavailable.RetryAfter < 28*time.Second || unavailable.RetryAfter > 31*time.Second {
		t.Errorf("stopping: %v", err)
	}
	if unavailable.IdempotencyKey != "" {
		t.Error("a read carries no key")
	}
	_, err = client.GetRoomKeep(background(), room)
	var denied *PermissionDeniedError
	if !errors.As(err, &denied) || denied.RequiredScope() != "rooms:write" {
		t.Errorf("denied: %v", err)
	}
	_, err = client.ListMemberships(background(), room)
	var limited *RateLimitError
	if !errors.As(err, &limited) || limited.RetryAfter != 2500*time.Millisecond || !limited.Retryable {
		t.Errorf("rate limit: %v", err)
	}
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Code != "resource_exhausted" {
		t.Errorf("an APIError under the typed error: %v", err)
	}
}

func TestEachErrorCodeAndStatusHasItsType(t *testing.T) {
	cases := []struct {
		status int
		code   string
		want   any
	}{
		{400, "invalid_argument", &BadRequestError{}},
		{422, "", &BadRequestError{}},
		{401, "app_token_invalid", &AuthenticationError{}},
		{402, "insufficient_credits", &InsufficientCreditsError{}},
		{403, "organization_blocked", &PermissionDeniedError{}},
		{404, "room_not_found", &NotFoundError{}},
		{409, "idempotency_conflict", &ConflictError{}},
		{410, "expired", &ExpiredError{}},
		{429, "", &RateLimitError{}},
		{503, "unavailable", &UnavailableError{}},
		{426, "protocol_incompatible", &UnsupportedError{}},
		{501, "", &UnsupportedError{}},
		{500, "internal", &ServerError{}},
		{502, "", &ServerError{}},
		// The code wins over the status.
		{400, "room_not_found", &NotFoundError{}},
	}
	for _, c := range cases {
		body, _ := json.Marshal(map[string]any{"error": map[string]any{"code": c.code, "message": "m"}})
		err := agentError(c.status, body, 0, false)
		if got, want := fmt.Sprintf("%T", err), fmt.Sprintf("%T", c.want); got != want {
			t.Errorf("%d %s: %s, want %s", c.status, c.code, got, want)
		}
		if asAPIError(err) == nil || asAPIError(err).StatusCode != c.status {
			t.Errorf("%d %s: no APIError under it", c.status, c.code)
		}
	}
	if err := agentError(418, []byte("teapot"), 0, false); fmt.Sprintf("%T", err) != "*agentapi.APIError" {
		t.Errorf("an unknown status: %T", err)
	}
}

func TestBillingRefusalsTheAgentPassesThroughKeepTheirClass(t *testing.T) {
	fake := newFakeAgent(t, nil, func(w http.ResponseWriter, r *http.Request, s seen) bool {
		writeError(w, 402, "insufficient_credits", "top up", nil)
		return true
	})
	_, err := fake.client(t, Options{}).CreateRoom(background(), CreateRoomRequest{APIKey: "k"})
	var credits *InsufficientCreditsError
	if !errors.As(err, &credits) {
		t.Errorf("402: %v", err)
	}
}

func TestAChangeCarriesTheCallersKeyOrAFreshOne(t *testing.T) {
	fake := newFakeAgent(t, nil, func(w http.ResponseWriter, r *http.Request, s seen) bool {
		writeJSON(w, 200, full(t, "WhisperResult", map[string]any{"publication_id": "btr_pub_w"}))
		return true
	})
	client := fake.client(t, Options{})
	if _, err := client.Whisper(background(), room, member, WhisperRequest{Text: Ptr("psst"), ContentType: Ptr("text/plain")}, WithIdempotencyKey("whisper-1")); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Whisper(background(), room, member, WhisperRequest{PayloadBase64: Ptr("AQID")}); err != nil {
		t.Fatal(err)
	}
	requests := fake.requests()
	if requests[0].Header.Get("Idempotency-Key") != "whisper-1" {
		t.Errorf("key %q", requests[0].Header.Get("Idempotency-Key"))
	}
	if !regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`).MatchString(requests[1].Header.Get("Idempotency-Key")) {
		t.Errorf("a fresh key %q", requests[1].Header.Get("Idempotency-Key"))
	}
	if string(requests[0].Body) != `{"text":"psst","content_type":"text/plain"}` || string(requests[1].Body) != `{"payload_base64":"AQID"}` {
		t.Errorf("sent %s and %s", requests[0].Body, requests[1].Body)
	}
	for _, key := range []string{strings.Repeat("k", 256), "has space", ""} {
		if _, err := client.Whisper(background(), room, member, WhisperRequest{Text: Ptr("x")}, WithIdempotencyKey(key)); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("key %q: %v", key, err)
		}
	}
	if _, err := client.GetRoom(background(), room, WithIdempotencyKey("k")); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("a key on a read: %v", err)
	}
	if _, err := client.PublishBytes(background(), room, channel, make([]byte, 900<<10), nil); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("a message over 1 MiB: %v", err)
	}
	if len(fake.requests()) != 2 {
		t.Errorf("refused locally, yet sent: %v", fake.paths())
	}
}

func TestAPathSegmentIsOneIDAndIsEncoded(t *testing.T) {
	fake := newFakeAgent(t, allCapabilities(), func(w http.ResponseWriter, r *http.Request, s seen) bool {
		if s.Path == "/v1/status" {
			return false
		}
		writeJSON(w, 200, map[string]any{})
		return true
	})
	client := fake.client(t, Options{})
	for _, id := range []string{"", " ", "a/b", ".", "..", " .. "} {
		if _, err := client.GetRoom(background(), id); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("room %q: %v", id, err)
		}
	}
	for _, key := range []string{"", ".", ".."} {
		if _, err := client.GetStateKey(background(), room, "notes", key); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("key %q: %v", key, err)
		}
	}
	fake.reset()
	client.GetRoom(background(), "  btr_room_r ")
	if path := fake.last().Path; path != "/v1/rooms/btr_room_r" {
		t.Errorf("a trimmed ID: %s", path)
	}
	client.GetStateKey(background(), room, "notes", " docs/a b ")
	if path := fake.last().Path; path != "/v1/rooms/btr_room_r/states/notes/keys/%20docs%2Fa%20b%20" {
		t.Errorf("a state key travels as it is: %s", path)
	}
}

func TestHistoryPagesFollowNextSince(t *testing.T) {
	fake := newFakeAgent(t, nil, func(w http.ResponseWriter, r *http.Request, s seen) bool {
		if s.Query.Get("since") == "btr_pub_2" {
			writeJSON(w, 200, full(t, "HistoryResponse", map[string]any{
				"messages": []any{delivery(t, "HistoryMessageDelivery", "btr_pub_3", "three", nil)},
				"has_more": false, "next_since": nil,
			}))
			return true
		}
		writeJSON(w, 200, full(t, "HistoryResponse", map[string]any{
			"messages": []any{
				delivery(t, "HistoryMessageDelivery", "btr_pub_1", "one", nil),
				delivery(t, "HistoryMessageDelivery", "btr_pub_2", "two", nil),
			},
			"has_more": true, "next_since": "btr_pub_2",
		}))
		return true
	})
	client := fake.client(t, Options{})
	page, err := client.History(background(), room, channel, &GetChannelHistoryParams{Limit: Ptr(int64(2))})
	if err != nil {
		t.Fatal(err)
	}
	data, err := page.Messages[0].Data()
	if err != nil || string(data) != "one" || page.Messages[0].Publisher == nil || *page.Messages[0].Publisher.DisplayName != "Grace" {
		t.Errorf("the first message: %q, %v", data, err)
	}
	if query := fake.last().Query.Encode(); query != "limit=2" {
		t.Errorf("query %s", query)
	}
	pages := client.HistoryPages(background(), room, channel, nil)
	var seenIDs []string
	for {
		message, err := pages.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		seenIDs = append(seenIDs, message.PublicationID)
	}
	if strings.Join(seenIDs, ",") != "btr_pub_1,btr_pub_2,btr_pub_3" {
		t.Errorf("pages read %v", seenIDs)
	}
	if _, err := pages.Next(); err != io.EOF {
		t.Errorf("after the end: %v", err)
	}
}

func TestAListenExposesItsHeadersAndTheAgentEndingItIsNotAnError(t *testing.T) {
	fake := newFakeAgent(t, nil, func(w http.ResponseWriter, r *http.Request, s seen) bool {
		ndjson(w, map[string]string{"Beam-Listen-Retained": "true", "Beam-Listen-History": "true"},
			delivery(t, "MessageDelivery", "btr_pub_1", "kept", map[string]any{"transport": "local-history"}),
			delivery(t, "MessageDelivery", "btr_pub_2", "live", nil))
		return true
	})
	client := fake.client(t, Options{})
	stream, err := client.Listen(background(), room, channel, &ListenMessagesParams{History: Ptr(true), Since: "btr_pub_0"})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if !stream.Ready || !stream.Retained || !stream.History {
		t.Errorf("headers: ready %v retained %v history %v", stream.Ready, stream.Retained, stream.History)
	}
	var texts []string
	for {
		message, err := stream.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		data, _ := message.Data()
		texts = append(texts, string(data))
	}
	if strings.Join(texts, ",") != "kept,live" || !stream.EndedByAgent() {
		t.Errorf("read %v, ended by agent %v", texts, stream.EndedByAgent())
	}
	sent := fake.last()
	if sent.Query.Encode() != "history=true&since=btr_pub_0" || sent.Header.Get("Accept") != "application/x-ndjson, application/json" {
		t.Errorf("sent %s, Accept %s", sent.Query.Encode(), sent.Header.Get("Accept"))
	}
}

func TestListenWhispersYieldsEachWhisperWithItsSender(t *testing.T) {
	fake := newFakeAgent(t, nil, func(w http.ResponseWriter, r *http.Request, s seen) bool {
		ndjson(w, nil, delivery(t, "WhisperMessage", "btr_pub_w", "psst", map[string]any{"member_id": "btr_member_grace"}))
		return true
	})
	stream, err := fake.client(t, Options{}).ListenWhispers(background(), room, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	whisper, err := stream.Next()
	if err != nil {
		t.Fatal(err)
	}
	data, _ := whisper.Data()
	if whisper.MemberID != "btr_member_grace" || string(data) != "psst" {
		t.Errorf("read %s %q", whisper.MemberID, data)
	}
	if _, err := stream.Next(); err != io.EOF {
		t.Errorf("the end: %v", err)
	}
}

func TestStreamEventsEndsWithWhereToResume(t *testing.T) {
	fake := newFakeAgent(t, allCapabilities(), func(w http.ResponseWriter, r *http.Request, s seen) bool {
		if s.Path == "/v1/status" {
			return false
		}
		message := delivery(t, "MessageDelivery", "btr_pub_1", "hi", nil)
		ndjson(w, nil,
			full(t, "Event", map[string]any{"type": "message", "event_id": "e1", "room_id": room, "message": message}),
			map[string]any{"type": "stream.ended", "at": "2026-12-12T09:30:01Z", "reason": "lagging", "resume_since": "e1"},
			full(t, "Event", map[string]any{"type": "message", "event_id": "e2"}))
		return true
	})
	stream, err := fake.client(t, Options{}).StreamEvents(background(), &StreamEventsParams{Mentions: "me"})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	event, err := stream.Next()
	if err != nil || *event.EventID != "e1" {
		t.Fatalf("the first event: %v", err)
	}
	if data, _ := event.Message.Data(); string(data) != "hi" {
		t.Errorf("its message: %q", data)
	}
	_, err = stream.Next()
	var ended *StreamEndedError
	if !errors.As(err, &ended) || ended.Code != "lagging" || ended.ResumeSince != "e1" || !ended.Retryable {
		t.Fatalf("stream.ended: %v", err)
	}
	if _, err := stream.Next(); err != io.EOF {
		t.Errorf("after stream.ended: %v", err)
	}
}

func TestAnInboxReadLongPollsPastTheClientTimeoutAndAcks(t *testing.T) {
	fake := newFakeAgent(t, allCapabilities(), func(w http.ResponseWriter, r *http.Request, s seen) bool {
		switch {
		case s.Path == "/v1/status":
			return false
		case s.Path == "/v1/inbox":
			time.Sleep(400 * time.Millisecond)
			writeJSON(w, 200, full(t, "EventInboxBatch", map[string]any{"events": json.RawMessage("null"), "next_ack": "e9"}))
		default:
			writeJSON(w, 200, full(t, "EventInboxAck", nil))
		}
		return true
	})
	client := fake.client(t, Options{Timeout: 200 * time.Millisecond})
	batch, err := client.ReadEventInbox(background(), &ReadEventInboxParams{Consumer: " triage ", Wait: "1s"})
	if err != nil {
		t.Fatal(err)
	}
	if len(batch.Events) != 0 || *batch.NextAck != "e9" {
		t.Errorf("batch %+v", batch)
	}
	if sent := fake.last(); sent.Query.Get("wait") != "1s" || sent.Query.Get("consumer") != "triage" {
		t.Errorf("sent %v", sent.Query)
	}
	if _, err := client.AckEventInbox(background(), "triage", EventInboxAckRequest{EventID: *batch.NextAck}); err != nil {
		t.Fatal(err)
	}
	if body := string(fake.last().Body); body != `{"event_id":"e9"}` {
		t.Errorf("ack %s", body)
	}
	sent := len(fake.requests())
	if ack, err := client.AckEventInbox(background(), "triage", EventInboxAckRequest{}); ack != nil || err != nil {
		t.Errorf("an ack without an event: %v, %v", ack, err)
	}
	if len(fake.requests()) != sent {
		t.Error("an ack without an event sent something")
	}
	for _, params := range []*ReadEventInboxParams{nil, {Consumer: " "}, {Consumer: "a/b"}, {Consumer: "triage", Limit: Ptr(int64(0))}, {Consumer: "triage", Wait: "soon"}, {Consumer: "triage", Wait: "-1s"}} {
		if _, err := client.ReadEventInbox(background(), params); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%+v: %v", params, err)
		}
	}
}

func TestAnExperimentalOperationIsRefusedAndTheStatusReadAgainWhenMissing(t *testing.T) {
	served := []string{"btr.rooms"}
	var mu atomicStrings
	mu.set(served)
	fake := newFakeAgent(t, nil, func(w http.ResponseWriter, r *http.Request, s seen) bool {
		if s.Path == "/v1/status" {
			writeJSON(w, 200, statusAnswer(mu.get()))
		} else {
			writeJSON(w, 200, full(t, "RoomKeepStatus", map[string]any{"room_id": room}))
		}
		return true
	})
	client := fake.client(t, Options{})
	_, err := client.GetRoomKeep(background(), room)
	var missing *CapabilityUnavailableError
	if !errors.As(err, &missing) || missing.Capability != "btr.room.keep" || missing.Operation != "GetRoomKeep" {
		t.Fatalf("missing: %v", err)
	}
	mu.set(append(served, "btr.room.keep"))
	if _, err := client.GetRoomKeep(background(), room); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(fake.paths(), ", "); got != "GET /v1/status, GET /v1/status, GET /v1/rooms/btr_room_r/keep" {
		t.Errorf("sent %s", got)
	}
	if ok, err := client.HasCapability(background(), "btr.room.keep"); !ok || err != nil {
		t.Errorf("HasCapability: %v, %v", ok, err)
	}
	capabilities, err := client.Capabilities(background(), true)
	if err != nil || strings.Join(capabilities, ",") != "btr.room.keep,btr.rooms" {
		t.Errorf("Capabilities: %v, %v", capabilities, err)
	}
}

type atomicStrings struct{ value atomic.Value }

func (a *atomicStrings) set(values []string) { a.value.Store(append([]string(nil), values...)) }
func (a *atomicStrings) get() []string       { return a.value.Load().([]string) }

func TestA503MakesTheClientReadTheCapabilitiesAgain(t *testing.T) {
	var calls atomic.Int32
	fake := newFakeAgent(t, allCapabilities(), func(w http.ResponseWriter, r *http.Request, s seen) bool {
		if s.Path == "/v1/status" {
			return false
		}
		if calls.Add(1) == 1 {
			writeJSON(w, 200, full(t, "RoomKeepStatus", map[string]any{"room_id": room}))
		} else {
			writeError(w, 503, "btr_capability_unavailable", "no", nil)
		}
		return true
	})
	client := fake.client(t, Options{})
	if _, err := client.GetRoomKeep(background(), room); err != nil {
		t.Fatal(err)
	}
	for index := 0; index < 2; index++ {
		var unsupported *UnsupportedError
		if _, err := client.GetRoomKeep(background(), room); !errors.As(err, &unsupported) {
			t.Errorf("after a 503: %v", err)
		}
	}
	reads := 0
	for _, path := range fake.paths() {
		if path == "GET /v1/status" {
			reads++
		}
	}
	if reads != 2 {
		t.Errorf("the status read %d times", reads)
	}
}

func TestAnAppTokenReachesTheLoopbackListenerAndNeverShows(t *testing.T) {
	t.Setenv("HTTP_PROXY", "http://proxy.invalid:3128")
	t.Setenv("ALL_PROXY", "http://proxy.invalid:3128")
	var host atomic.Value
	fake := &fakeAgent{t: t, handle: func(w http.ResponseWriter, r *http.Request, s seen) bool {
		host.Store(r.Host)
		if s.Path == "/v1/status" {
			writeError(w, 403, "app_token_scope_denied", "status:read", nil)
		} else {
			writeJSON(w, 200, full(t, "RoomKeepStatus", map[string]any{"room_id": room}))
		}
		return true
	}}
	server := httptest.NewServer(http.HandlerFunc(fake.serve))
	defer server.Close()
	fake.url = server.URL
	client := fake.client(t, Options{AppToken: token})
	if _, err := client.GetRoomKeep(background(), room); err != nil {
		t.Fatal(err)
	}
	if got := fake.last().Header.Get("Authorization"); got != "Bearer "+token {
		t.Errorf("Authorization %q", got)
	}
	if host.Load() != strings.TrimPrefix(server.URL, "http://") {
		t.Errorf("Host %v", host.Load())
	}
	if strings.Contains(client.String(), token) || strings.Contains(fmt.Sprintf("%v", client), token) {
		t.Error("the client shows its token")
	}
	// The status is unreadable: the experimental call was sent, and the next is sent without a read.
	if _, err := client.GetRoomKeep(background(), room); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(fake.paths(), ", "); got != "GET /v1/status, GET /v1/rooms/btr_room_r/keep, GET /v1/rooms/btr_room_r/keep" {
		t.Errorf("sent %s", got)
	}
	server.Close()
	_, err := client.GetRoom(background(), room)
	var down *LocalAgentUnavailableError
	if !errors.As(err, &down) || strings.Contains(err.Error(), token) {
		t.Errorf("the listener gone: %v", err)
	}
}

func TestHasCapabilityDoesNotGuessWhenAnAppTokenCannotReadTheStatus(t *testing.T) {
	fake := newFakeTCPAgent(t, nil, func(w http.ResponseWriter, r *http.Request, s seen) bool {
		writeError(w, 403, "app_token_scope_denied", "status:read", nil)
		return true
	})
	_, err := fake.client(t, Options{AppToken: token}).HasCapability(background(), "made.up")
	var denied *PermissionDeniedError
	if !errors.As(err, &denied) {
		t.Errorf("HasCapability: %v", err)
	}
}

func TestWithoutAnAppTokenAnUnreadableStatusIsAnError(t *testing.T) {
	fake := newFakeAgent(t, nil, func(w http.ResponseWriter, r *http.Request, s seen) bool {
		writeError(w, 403, "permission_denied", "no", nil)
		return true
	})
	_, err := fake.client(t, Options{}).GetRoomKeep(background(), room)
	var denied *PermissionDeniedError
	if !errors.As(err, &denied) || len(fake.requests()) != 1 {
		t.Errorf("%v after %v", err, fake.paths())
	}
}

func TestLocalhostMustResolveToLoopbackBeforeTheTokenIsSent(t *testing.T) {
	client, err := New(Options{URL: "http://localhost:8640", AppToken: token})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	client.lookup = func(context.Context, string) ([]net.IPAddr, error) {
		return []net.IPAddr{{IP: net.ParseIP("127.0.0.1")}, {IP: net.ParseIP("192.0.2.7")}}, nil
	}
	_, err = client.GetRoom(background(), room)
	var away *LocalAgentUnavailableError
	if !errors.As(err, &away) || !strings.Contains(err.Error(), "outside loopback") {
		t.Errorf("an address outside loopback: %v", err)
	}
	client.lookup = func(context.Context, string) ([]net.IPAddr, error) {
		return nil, errors.New("no such host")
	}
	_, err = client.GetRoom(background(), room)
	if !errors.As(err, &away) || !strings.Contains(err.Error(), "does not resolve") || strings.Contains(err.Error(), token) {
		t.Errorf("localhost unresolved: %v", err)
	}
}

func TestLocalhostDialsEachAddressItResolvesToInTurn(t *testing.T) {
	// The listener is on 127.0.0.1 only, while localhost resolves to ::1 first (as on Linux).
	fake := newFakeTCPAgent(t, nil, nil)
	port := fake.url[strings.LastIndex(fake.url, ":")+1:]
	client, err := New(Options{URL: "http://localhost:" + port, AppToken: token})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	client.lookup = func(context.Context, string) ([]net.IPAddr, error) {
		return []net.IPAddr{{IP: net.ParseIP("::1")}, {IP: net.ParseIP("127.0.0.1")}}, nil
	}
	if _, err := client.GetStatus(background()); err != nil {
		t.Fatalf("::1 first, the listener on 127.0.0.1: %v", err)
	}
	if got := fake.last().Header.Get("Authorization"); got != "Bearer "+token {
		t.Errorf("Authorization %q", got)
	}
	client.lookup = func(context.Context, string) ([]net.IPAddr, error) {
		return []net.IPAddr{{IP: net.ParseIP("::1")}}, nil
	}
	_, err = client.GetStatus(background())
	var down *LocalAgentUnavailableError
	if !errors.As(err, &down) || !strings.Contains(err.Error(), "app listener") || strings.Contains(err.Error(), "BEAM_AGENT_SOCKET") {
		t.Errorf("no listener on the addresses checked: %v", err)
	}
}

func TestTheAppListenerMustBePlainHTTPOnALoopbackHost(t *testing.T) {
	for _, raw := range []string{
		"https://127.0.0.1:8640",
		"http://10.0.0.5:8640",
		"http://agent.example:8640",
		"http://user:pass@127.0.0.1:8640",
		"http://127.0.0.1:8640/v1",
		"http://127.0.0.1:8640?x=1",
		"http://127.0.0.1:8640#top",
		"http://127.0.0.1:99999",
		"http://[::ffff:10.0.0.1]:8640",
	} {
		if _, err := New(Options{URL: raw, AppToken: token}); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: %v", raw, err)
		}
	}
	for raw, origin := range map[string]string{
		"http://127.0.0.1:8640":        "http://127.0.0.1:8640",
		"http://[::1]:8640":            "http://[::1]:8640",
		"http://LOCALHOST:8640":        "http://localhost:8640",
		"http://127.1.2.3:8640/":       "http://127.1.2.3:8640",
		"http://[::ffff:127.0.0.1]:80": "http://[::ffff:127.0.0.1]:80",
	} {
		got, err := LoopbackURL(raw)
		if err != nil || got != origin {
			t.Errorf("%s: %s, %v", raw, got, err)
		}
	}
	if _, err := New(Options{URL: "http://127.0.0.1:8640"}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("a URL without a token: %v", err)
	}
	if _, err := New(Options{URL: "http://127.0.0.1:8640", AppToken: "has space"}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("a token that is not visible ASCII: %v", err)
	}
}

func TestOptionsThatCannotGoTogetherAreRefused(t *testing.T) {
	for _, options := range []Options{
		{URL: "http://127.0.0.1:8640", AppToken: token, Transport: http.DefaultTransport},
		{URL: "http://127.0.0.1:8640", AppToken: token, SocketPath: "/tmp/agent.sock"},
		{AppToken: token},
	} {
		if _, err := New(options); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%+v: %v", options, err)
		}
	}
}

func TestTheSocketDefaultsToTheEnvironmentThenTheHome(t *testing.T) {
	t.Setenv(SocketEnv, "/run/beam/agent.sock")
	if got := DefaultSocketPath(); got != "/run/beam/agent.sock" {
		t.Errorf("from the environment: %s", got)
	}
	t.Setenv(SocketEnv, "")
	home, _ := os.UserHomeDir()
	if got := DefaultSocketPath(); got != filepath.Join(home, ".beam", "agent.sock") {
		t.Errorf("by default: %s", got)
	}
}

func TestReadInboxObjectStreamsTheBytesOfARange(t *testing.T) {
	fake := newFakeAgent(t, nil, func(w http.ResponseWriter, r *http.Request, s seen) bool {
		first := byte(0)
		if s.Header.Get("Range") == "bytes=0-3" {
			first = 1
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Range", "bytes 0-3/10")
		w.WriteHeader(206)
		w.Write([]byte{first, 2, 3, 4})
		return true
	})
	download, err := fake.client(t, Options{}).ReadInboxObject(background(), room, "btr_transfer_1", &ReadInboxObjectParams{Range: "bytes=0-3"})
	if err != nil {
		t.Fatal(err)
	}
	if download.StatusCode != 206 || download.Header.Get("Content-Range") != "bytes 0-3/10" {
		t.Errorf("answer %d %v", download.StatusCode, download.Header)
	}
	data, err := download.Bytes()
	if err != nil || string(data) != "\x01\x02\x03\x04" {
		t.Errorf("read %v, %v", data, err)
	}
	if accept := fake.last().Header.Get("Accept"); accept != "application/octet-stream, application/json" {
		t.Errorf("Accept %s", accept)
	}
}

func TestRequestCallsAnyRouteAndNamesTheKeyOfAFailedChange(t *testing.T) {
	fake := newFakeAgent(t, nil, func(w http.ResponseWriter, r *http.Request, s seen) bool {
		switch s.Path {
		case "/v1/custom":
			cut(w)
		case "/v1/empty":
			w.WriteHeader(204)
		default:
			writeJSON(w, 200, map[string]any{"network": "ok"})
		}
		return true
	})
	client := fake.client(t, Options{})
	answer, err := client.Request(background(), RawRequest{Method: "GET", Path: "/v1/network", Query: url.Values{"verbose": {"true"}}})
	if err != nil || string(answer) != `{"network":"ok"}` {
		t.Errorf("answer %s, %v", answer, err)
	}
	if sent := fake.last(); sent.Path != "/v1/network" || sent.Query.Encode() != "verbose=true" {
		t.Errorf("sent %s?%s", sent.Path, sent.Query.Encode())
	}
	if answer, err := client.Request(background(), RawRequest{Method: "DELETE", Path: "/v1/empty"}); answer != nil || err != nil {
		t.Errorf("an empty answer: %s, %v", answer, err)
	}
	_, err = client.Request(background(), RawRequest{Method: "POST", Path: "/v1/custom"}, WithIdempotencyKey("raw-1"))
	var unavailable *UnavailableError
	if !errors.As(err, &unavailable) || unavailable.IdempotencyKey != "raw-1" || !unavailable.Retryable {
		t.Errorf("a keyed change cut: %v", err)
	}
	_, err = client.Request(background(), RawRequest{Method: "POST", Path: "/v1/custom"})
	if !errors.As(err, &unavailable) || unavailable.Retryable {
		t.Errorf("a change without a key cut: %v", err)
	}
	for _, path := range []string{"v1/network", "/v1/network?x=1", "//evil.example/v1/network", "/v1/a#b"} {
		if _, err := client.Request(background(), RawRequest{Method: "GET", Path: path}); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: %v", path, err)
		}
	}
	if _, err := client.Request(background(), RawRequest{Method: "TRACE", Path: "/v1/network"}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("TRACE: %v", err)
	}
}

func TestConnectWithInvitationIsAlwaysKeyed(t *testing.T) {
	fake := newFakeAgent(t, nil, nil)
	client := fake.client(t, Options{})
	if _, err := client.ConnectWithInvitation(background(), InvitationConnection{CoordinatorURL: "https://coordinator.example", RoomID: room, InvitationToken: "inv"}); err != nil {
		t.Fatal(err)
	}
	sent := fake.last()
	if sent.Method != "POST" || sent.Path != "/v1/agent-connection/room-invitation" || sent.Header.Get("Idempotency-Key") == "" {
		t.Errorf("sent %s %s %v", sent.Method, sent.Path, sent.Header)
	}
	if string(sent.Body) != `{"coordinator_url":"https://coordinator.example","room_id":"btr_room_r","invitation_token":"inv"}` {
		t.Errorf("body %s", sent.Body)
	}
	client.ConnectWithInvitation(background(), InvitationConnection{RoomID: room, LeaseTTLSeconds: Ptr(int64(60))}, WithIdempotencyKey("join-1"))
	if sent := fake.last(); sent.Header.Get("Idempotency-Key") != "join-1" || !strings.Contains(string(sent.Body), `"lease_ttl_seconds":60`) {
		t.Errorf("sent %v %s", sent.Header, sent.Body)
	}
}

func TestABrokenConnectionIsRetryableUnderAKeyAndNotForAChangeWithoutOne(t *testing.T) {
	fake := newFakeAgent(t, allCapabilities(), func(w http.ResponseWriter, r *http.Request, s seen) bool {
		if s.Path == "/v1/status" {
			return false
		}
		cut(w)
		return true
	})
	client := fake.client(t, Options{})
	retryable := func(what string, err error, want bool, key string) {
		t.Helper()
		var unavailable *UnavailableError
		if !errors.As(err, &unavailable) || unavailable.Retryable != want || unavailable.IdempotencyKey != key || unavailable.StatusCode != 0 {
			t.Errorf("%s: %v", what, err)
			return
		}
		if !want && !strings.Contains(unavailable.Message, "no idempotency key") {
			t.Errorf("%s: %s", what, unavailable.Message)
		}
	}
	_, err := client.Publish(background(), room, channel, "hi", nil, WithIdempotencyKey("pub-2"))
	retryable("a keyed publish", err, true, "pub-2")
	_, err = client.GetRoom(background(), room)
	retryable("a read", err, true, "")
	_, err = client.RefreshRoom(background(), room)
	retryable("a change without a key", err, false, "")
	_, err = client.KeepRoom(background(), room)
	retryable("a PUT", err, true, "")
	_, err = client.PublishObject(background(), room, channel, PublishObjectRequest{File: Ptr("/tmp/report.pdf"), IdempotencyKey: Ptr("obj-1")})
	retryable("an object publish keyed in its body", err, true, "obj-1")
}

func TestACallTimesOutWithItsKeyAndAStreamTimeoutBoundsOnlyItsOpening(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	fake := newFakeAgent(t, nil, func(w http.ResponseWriter, r *http.Request, s seen) bool {
		if strings.HasSuffix(s.Path, "/publish") || s.Query.Get("history") == "true" {
			select {
			case <-release:
			case <-r.Context().Done():
			}
			return true
		}
		ndjson(w, nil)
		time.Sleep(400 * time.Millisecond)
		data, _ := json.Marshal(delivery(t, "MessageDelivery", "btr_pub_late", "late", nil))
		w.Write(append(data, '\n'))
		return true
	})
	client := fake.client(t, Options{Timeout: 200 * time.Millisecond})
	_, err := client.Publish(background(), room, channel, "hi", nil, WithIdempotencyKey("pub-3"))
	var late *TimeoutError
	if !errors.As(err, &late) || late.IdempotencyKey != "pub-3" || !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("a publish too late: %v", err)
	}
	if _, err := client.Publish(background(), room, channel, "hi", nil, WithTimeout(-1)); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("a negative timeout: %v", err)
	}
	if _, err := client.Listen(background(), room, channel, &ListenMessagesParams{History: Ptr(true)}); !errors.As(err, &late) {
		t.Errorf("a stream that does not open: %v", err)
	}
	stream, err := client.Listen(background(), room, channel, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	message, err := stream.Next()
	if err != nil || message.PublicationID != "btr_pub_late" {
		t.Errorf("the stream outlives the call's timeout: %v", err)
	}
}

func TestTheCallersContextEndsACallAndAStream(t *testing.T) {
	fake := newFakeAgent(t, nil, func(w http.ResponseWriter, r *http.Request, s seen) bool {
		if strings.HasSuffix(s.Path, "/listen") {
			ndjson(w, nil)
		}
		<-r.Context().Done()
		return true
	})
	client := fake.client(t, Options{})
	ctx, cancel := context.WithTimeout(background(), 100*time.Millisecond)
	defer cancel()
	_, err := client.GetRoom(ctx, room)
	var timeout *TimeoutError
	if !errors.As(err, &timeout) {
		t.Errorf("the context's deadline: %v", err)
	}
	ctx, cancel = context.WithCancel(background())
	stream, err := client.Listen(ctx, room, channel, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	time.AfterFunc(50*time.Millisecond, cancel)
	within(t, 5*time.Second, func() {
		if _, err := stream.Next(); !errors.Is(err, context.Canceled) {
			t.Errorf("a stream whose context ended: %v", err)
		}
	})
}

func TestARouteAnOlderAgentDoesNotKnowIsUnsupported(t *testing.T) {
	fake := newFakeAgent(t, nil, func(w http.ResponseWriter, r *http.Request, s seen) bool {
		code := 404
		if strings.HasSuffix(s.Path, "/memberships") {
			code = 405
		}
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(code)
		w.Write([]byte("404 page not found"))
		return true
	})
	client := fake.client(t, Options{})
	var unsupported *UnsupportedError
	if _, err := client.ListMemberships(background(), room); !errors.As(err, &unsupported) {
		t.Errorf("405: %v", err)
	}
	if _, err := client.GetRoom(background(), room); !errors.As(err, &unsupported) {
		t.Errorf("404: %v", err)
	}
}

func TestNothingAnsweringOnTheSocketIsLocalAgentUnavailable(t *testing.T) {
	dir, err := os.MkdirTemp("", "beam-agent-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	client, err := New(Options{SocketPath: filepath.Join(dir, "missing.sock")})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	_, err = client.GetStatus(background())
	var missing *LocalAgentUnavailableError
	if !errors.As(err, &missing) || !strings.HasSuffix(missing.Address, "missing.sock") {
		t.Errorf("no agent: %v", err)
	}
}

func TestAStreamLineOffTheContractIsAnAPIError(t *testing.T) {
	lines := [][]byte{[]byte(`{"publication_id": "btr_pub_1"}`), []byte(`not json`), []byte(`[1]`)}
	var index atomic.Int32
	fake := newFakeAgent(t, nil, func(w http.ResponseWriter, r *http.Request, s seen) bool {
		w.WriteHeader(200)
		w.Write(append(lines[index.Add(1)-1], '\n'))
		return true
	})
	client := fake.client(t, Options{})
	for _, want := range []string{"does not match the contract", "not JSON", "not an object"} {
		stream, err := client.Listen(background(), room, channel, nil)
		if err != nil {
			t.Fatal(err)
		}
		_, err = stream.Next()
		var apiErr *APIError
		if !errors.As(err, &apiErr) || !strings.Contains(apiErr.Message, want) {
			t.Errorf("%s: %v", want, err)
		}
		if _, err := stream.Next(); err != io.EOF {
			t.Errorf("after an error: %v", err)
		}
		stream.Close()
	}
}

func TestClosingAListenClosesItsConnection(t *testing.T) {
	closed := make(chan struct{})
	fake := newFakeAgent(t, nil, func(w http.ResponseWriter, r *http.Request, s seen) bool {
		ndjson(w, nil, delivery(t, "MessageDelivery", "btr_pub_1", "one", nil), delivery(t, "MessageDelivery", "btr_pub_2", "two", nil))
		for {
			select {
			case <-r.Context().Done():
				close(closed)
				return true
			case <-time.After(50 * time.Millisecond):
				w.Write([]byte("\n"))
				w.(http.Flusher).Flush()
			}
		}
	})
	stream, err := fake.client(t, Options{}).Listen(background(), room, channel, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Next(); err != nil {
		t.Fatal(err)
	}
	stream.Close()
	if _, err := stream.Next(); err != io.EOF {
		t.Errorf("after Close: %v", err)
	}
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("the agent's connection stayed open")
	}
}

func TestCloseStopsANextThatWaits(t *testing.T) {
	fake := newFakeAgent(t, nil, func(w http.ResponseWriter, r *http.Request, s seen) bool {
		ndjson(w, nil)
		<-r.Context().Done()
		return true
	})
	stream, err := fake.client(t, Options{}).Listen(background(), room, channel, nil)
	if err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(50*time.Millisecond, func() { stream.Close() })
	within(t, 5*time.Second, func() {
		if _, err := stream.Next(); err != io.EOF {
			t.Errorf("a Next stopped by Close: %v", err)
		}
	})
}

func TestRequestHonoursTheClientTimeoutAndSendsItsJSONBody(t *testing.T) {
	fake := newFakeAgent(t, nil, func(w http.ResponseWriter, r *http.Request, s seen) bool {
		if s.Path == "/v1/slow" {
			<-r.Context().Done()
			return true
		}
		writeJSON(w, 200, map[string]any{"ok": true})
		return true
	})
	client := fake.client(t, Options{Timeout: 200 * time.Millisecond})
	var timeout *TimeoutError
	if _, err := client.Request(background(), RawRequest{Method: "GET", Path: "/v1/slow"}); !errors.As(err, &timeout) {
		t.Errorf("a slow route: %v", err)
	}
	if _, err := client.Request(background(), RawRequest{Method: "POST", Path: "/v1/custom", Body: map[string]any{"a": 1}}); err != nil {
		t.Fatal(err)
	}
	if sent := fake.last(); sent.Header.Get("Content-Type") != "application/json" || string(sent.Body) != `{"a":1}` {
		t.Errorf("sent %v %s", sent.Header, sent.Body)
	}
}

func TestAPersistenceBackendNeedsARetention(t *testing.T) {
	fake := newFakeAgent(t, nil, nil)
	client := fake.client(t, Options{})
	if _, err := client.Listen(background(), room, channel, &ListenMessagesParams{PersistenceBackend: "local-encrypted"}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("a backend without retention: %v", err)
	}
	if _, err := client.Listen(background(), room, channel, &ListenMessagesParams{Retention: "forever"}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("an unknown retention: %v", err)
	}
	if len(fake.requests()) != 0 {
		t.Errorf("sent %v", fake.paths())
	}
	stream, err := client.Listen(background(), room, channel, &ListenMessagesParams{Retention: ListenMessagesRetentionReceiverLocal})
	if err != nil {
		t.Fatal(err)
	}
	stream.Close()
	if query := fake.last().Query.Encode(); query != "persistence_backend=local-encrypted&retention=receiver_local" {
		t.Errorf("sent %s", query)
	}
}

// echo answers a room stream: "hello " first, then what it reads upper-cased until the client
// ends its side, then it ends its own.
func echo(conn net.Conn, rw *bufio.ReadWriter) {
	rw.WriteString("hello ")
	rw.Flush()
	buffer := make([]byte, 1024)
	for {
		n, err := rw.Read(buffer)
		if n > 0 {
			rw.Write([]byte(strings.ToUpper(string(buffer[:n]))))
			rw.Flush()
		}
		if err != nil {
			return
		}
	}
}

func TestARetryAfterPastTheLongestDurationIsTheLongestDuration(t *testing.T) {
	now := time.Now()
	longest := time.Duration(math.MaxInt64)
	for value, want := range map[string]time.Duration{
		"7":                             7 * time.Second,
		"0.5":                           500 * time.Millisecond,
		"99999999999":                   longest,
		strings.Repeat("9", 400):        longest,
		"Fri, 31 Dec 9999 23:59:59 GMT": longest,
		"Mon, 01 Jan 2001 00:00:00 GMT": 0,
	} {
		got, ok := retryAfterHeader(value, now)
		if !ok || got != want {
			t.Errorf("Retry-After %.20s: %v, %v", value, got, ok)
		}
	}
	body, _ := json.Marshal(map[string]any{"error": map[string]any{"code": "resource_exhausted", "message": "m", "details": map[string]any{"retry_after_seconds": 1e300}}})
	if err := asAPIError(agentError(429, body, 0, false)); err == nil || err.RetryAfter != longest {
		t.Errorf("retry_after_seconds 1e300: %v", err)
	}
	fake := newFakeAgent(t, nil, func(w http.ResponseWriter, r *http.Request, s seen) bool {
		w.Header().Set("Retry-After", "99999999999")
		writeError(w, 429, "resource_exhausted", "slow down", nil)
		return true
	})
	_, err := fake.client(t, Options{}).GetRoom(background(), room)
	var limited *RateLimitError
	if !errors.As(err, &limited) || limited.RetryAfter <= 0 {
		t.Errorf("a far Retry-After: %v", err)
	}
}

func TestAHeaderTheTransportWouldNotSendIsRefusedBeforeAnythingIsSent(t *testing.T) {
	fake := newFakeAgent(t, nil, nil)
	client := fake.client(t, Options{})
	for _, header := range []http.Header{
		{"X-Trace": {"a\nb"}},
		{"X-Trace": {"a\r\nX-Injected: 1"}},
		{"X-Trace": {"a\x00b"}},
		{"Bad Name": {"v"}},
		{"": {"v"}},
	} {
		_, err := client.Request(background(), RawRequest{Method: "GET", Path: "/v1/network", Header: header})
		var unavailable *UnavailableError
		if !errors.Is(err, ErrInvalidArgument) || errors.As(err, &unavailable) {
			t.Errorf("%q: %v", header, err)
		}
		if err != nil && strings.Contains(err.Error(), "Injected") {
			t.Errorf("the error quotes the value: %v", err)
		}
	}
	_, err := client.ReadInboxObject(background(), room, "btr_transfer_1", &ReadInboxObjectParams{Range: "bytes=0-1\r\nX-Injected: 1"})
	if !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("a Range holding a line break: %v", err)
	}
	if len(fake.requests()) != 0 {
		t.Errorf("sent %v", fake.paths())
	}
	if _, err := client.Request(background(), RawRequest{Method: "GET", Path: "/v1/network", Header: http.Header{"X-Trace": {"a\tb é"}}}); err != nil {
		t.Errorf("a tab and a non-ASCII byte: %v", err)
	}
}

func TestARequiredListOrMapLeftNilIsSentEmpty(t *testing.T) {
	fake := newFakeAgent(t, allCapabilities(), func(w http.ResponseWriter, r *http.Request, s seen) bool {
		if s.Path == "/v1/status" {
			return false
		}
		writeJSON(w, 200, full(t, "GrantResult", nil))
		return true
	})
	client := fake.client(t, Options{})
	if _, err := client.PutGrant(background(), room, channel, PutGrantRequest{}); err != nil {
		t.Fatal(err)
	}
	var body map[string]json.RawMessage
	json.Unmarshal(fake.last().Body, &body)
	if string(body["actions"]) != "[]" {
		t.Errorf("actions sent as %s", body["actions"])
	}
}
