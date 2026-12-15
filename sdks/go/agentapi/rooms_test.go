package agentapi

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"
)

func TestOpenRoomStreamHandsOverTheConnectionBothWays(t *testing.T) {
	fake := newFakeAgent(t, allCapabilities(), func(w http.ResponseWriter, r *http.Request, s seen) bool {
		if s.Path != "/v1/rooms/"+room+"/streams" {
			return false
		}
		switchProtocols(t, w, map[string]string{
			"Beam-Stream-Id":      "7",
			"Beam-Stream-Member":  "btr_member_grace",
			"Beam-Stream-Channel": "btr_channel_s",
			"Beam-Stream-Lane":    "sync/v1",
			"Beam-Stream-Carrier": "peer-stream/v1",
		}, echo)
		return true
	})
	client := fake.client(t, Options{Timeout: 50 * time.Millisecond})
	stream, err := client.OpenRoomStream(background(), room, StreamOpenRequest{MemberID: "btr_member_grace", Lane: "sync/v1"})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	got := []string{stream.StreamID, stream.MemberID, stream.ChannelID, stream.Lane, stream.Carrier}
	if strings.Join(got, " ") != "7 btr_member_grace btr_channel_s sync/v1 peer-stream/v1" {
		t.Errorf("stream %v", got)
	}
	sent := fake.last()
	if sent.Header.Get("Connection") != "Upgrade" || sent.Header.Get("Upgrade") != RoomStreamProtocol {
		t.Errorf("sent %v", sent.Header)
	}
	if string(sent.Body) != `{"member_id":"btr_member_grace","lane":"sync/v1"}` {
		t.Errorf("body %s", sent.Body)
	}
	// The timeout bounded the wait for the switch, not the stream's life.
	time.Sleep(80 * time.Millisecond)
	if _, err := stream.Write([]byte("abc")); err != nil {
		t.Fatal(err)
	}
	if err := stream.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	within(t, 5*time.Second, func() {
		received, err := io.ReadAll(stream)
		if err != nil || string(received) != "hello ABC" {
			t.Errorf("received %q, %v", received, err)
		}
	})
	stream.Close()
	if _, err := stream.Write([]byte("x")); err == nil {
		t.Error("a write after Close")
	}
}

func TestARoomStreamEndsWithItsContext(t *testing.T) {
	fake := newFakeAgent(t, allCapabilities(), func(w http.ResponseWriter, r *http.Request, s seen) bool {
		if s.Path != "/v1/rooms/"+room+"/ports/connect" {
			return false
		}
		switchProtocols(t, w, nil, func(conn net.Conn, rw *bufio.ReadWriter) {
			io.Copy(io.Discard, rw)
		})
		return true
	})
	ctx, cancel := contextWithCancel()
	stream, err := fake.client(t, Options{}).ConnectRoomPort(ctx, room, PortConnectRequest{MemberID: "btr_member_grace", Name: "web"})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	time.AfterFunc(50*time.Millisecond, cancel)
	within(t, 5*time.Second, func() {
		buffer := make([]byte, 8)
		if _, err := stream.Read(buffer); err != io.EOF {
			t.Errorf("a stream whose context ended: %v", err)
		}
	})
}

func TestAcceptRoomStreamIsNilWhenNothingCameAndTheWaitExtendsTheTimeout(t *testing.T) {
	fake := newFakeAgent(t, allCapabilities(), func(w http.ResponseWriter, r *http.Request, s seen) bool {
		if s.Path == "/v1/status" {
			return false
		}
		time.Sleep(120 * time.Millisecond)
		w.WriteHeader(204)
		return true
	})
	client := fake.client(t, Options{Timeout: 60 * time.Millisecond})
	stream, err := client.AcceptRoomStream(background(), room, "sl_1", &AcceptRoomStreamParams{WaitSeconds: Ptr(int64(1))})
	if err != nil || stream != nil {
		t.Errorf("nothing came: %v, %v", stream, err)
	}
	if query := fake.last().Query.Encode(); query != "wait_seconds=1" {
		t.Errorf("sent %s", query)
	}
	if _, err := client.AcceptRoomStream(background(), room, "sl_1", &AcceptRoomStreamParams{WaitSeconds: Ptr(int64(-1))}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("a negative wait: %v", err)
	}
}

func TestCallMethodAnswersItsResultOrAStreamOfItsEvents(t *testing.T) {
	event := func(kind string, extra map[string]any) map[string]any {
		out := map[string]any{"type": kind, "request_id": "req-1"}
		for name, value := range extra {
			out[name] = value
		}
		return out
	}
	fake := newFakeAgent(t, allCapabilities(), func(w http.ResponseWriter, r *http.Request, s seen) bool {
		if s.Path != "/v1/rooms/"+room+"/requests" {
			return false
		}
		var body map[string]any
		json.Unmarshal(s.Body, &body)
		if body["stream"] == true {
			if s.Header.Get("Accept") != "application/x-ndjson, application/json" {
				t.Errorf("Accept %s", s.Header.Get("Accept"))
			}
			ndjson(w, nil, event("accepted", nil), event("part", map[string]any{"seq": 1}), event("final", map[string]any{"payload": map[string]any{"n": 2}}))
			return true
		}
		if s.Header.Get("Accept") != "application/json" {
			t.Errorf("Accept %s", s.Header.Get("Accept"))
		}
		time.Sleep(120 * time.Millisecond)
		writeJSON(w, 200, full(t, "CallResult", map[string]any{"request_id": "req-1", "parts": []any{}, "final": event("final", map[string]any{"payload": map[string]any{"n": 2}})}))
		return true
	})
	client := fake.client(t, Options{Timeout: 60 * time.Millisecond})
	// The call's deadline (timeout_ms) comes on top of the client's timeout.
	result, err := client.CallMethod(background(), room, CallInput{Method: "embed/v1", TargetMemberID: Ptr("m"), TimeoutMS: Ptr(int64(500))})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Parts) != 0 || result.Final == nil || string(result.Final.Payload) != `{"n":2}` {
		t.Errorf("result %+v", result)
	}
	stream, err := client.CallMethodStream(background(), room, CallInput{Method: "embed/v1", TargetMemberID: Ptr("m")})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	var kinds []string
	for {
		event, err := stream.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		kinds = append(kinds, string(event.Type))
	}
	if strings.Join(kinds, ",") != "accepted,part,final" {
		t.Errorf("events %v", kinds)
	}
	if _, err := client.CallMethod(background(), room, CallInput{Method: "embed/v1", Stream: Ptr(true)}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("a stream asked of CallMethod: %v", err)
	}
}

func TestIncomingRequestsStreamAndAreAnsweredWithTheirClaim(t *testing.T) {
	fake := newFakeAgent(t, allCapabilities(), func(w http.ResponseWriter, r *http.Request, s seen) bool {
		switch s.Path {
		case "/v1/rooms/" + room + "/requests/incoming":
			if s.Query.Get("stream") != "true" || s.Query.Get("method") != "rank" {
				t.Errorf("query %v", s.Query)
			}
			incoming := map[string]any{
				"room_id": room, "request_id": "req-3", "caller_member_id": "btr_member_grace", "method": "rank",
				"deadline": "2026-12-13T10:00:00Z", "received_at": "2026-12-13T09:59:00Z", "payload": []int{3, 1, 2}, "claim_token": "ct_1",
			}
			ndjson(w, nil, map[string]any{"type": "request", "request": incoming}, map[string]any{"type": "cancel", "request_id": "r0"})
		case "/v1/rooms/" + room + "/requests/req-3/respond":
			if string(s.Body) != `{"type":"final","payload":[1,2,3],"claim_token":"ct_1"}` {
				t.Errorf("respond %s", s.Body)
			}
			writeJSON(w, 200, full(t, "RespondResult", map[string]any{"ended": true}))
		default:
			return false
		}
		return true
	})
	client := fake.client(t, Options{})
	stream, err := client.IncomingRequestsStream(background(), room, &IncomingRequestsParams{Method: "rank"})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	answered := 0
	for {
		event, err := stream.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if event.Type != IncomingEventTypeRequest || event.Request == nil {
			continue
		}
		var payload []int
		json.Unmarshal(event.Request.Payload, &payload)
		sort.Ints(payload)
		sorted, _ := json.Marshal(payload)
		done, err := client.RespondRequest(background(), room, event.Request.RequestID, RespondInput{
			Type: Ptr(RespondInputTypeFinal), Payload: sorted, ClaimToken: *event.Request.ClaimToken,
		})
		if err != nil || !done.Ended {
			t.Errorf("respond: %v", err)
		}
		answered++
	}
	if answered != 1 {
		t.Errorf("%d requests answered", answered)
	}
	if _, err := client.IncomingRequests(background(), room, &IncomingRequestsParams{Stream: Ptr(true)}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("a stream asked of IncomingRequests: %v", err)
	}
}

func TestAStateKeyIsOneSegmentAndAWriteWaitsPastTheTimeout(t *testing.T) {
	fake := newFakeAgent(t, allCapabilities(), func(w http.ResponseWriter, r *http.Request, s seen) bool {
		if s.Path != "/v1/rooms/"+room+"/states/notes/keys/docs%2Fa%20b" {
			return false
		}
		if s.Method == "PUT" {
			if string(s.Body) != `{"value":{"title":"A"},"if_absent":true,"wait_ms":400}` {
				t.Errorf("body %s", s.Body)
			}
			time.Sleep(120 * time.Millisecond)
			writeJSON(w, 200, full(t, "StateWriteResult", map[string]any{"outcome": "applied"}))
		} else {
			writeJSON(w, 200, full(t, "StateEntryResult", nil))
		}
		return true
	})
	client := fake.client(t, Options{Timeout: 60 * time.Millisecond})
	write, err := client.SetStateKey(background(), room, "notes", "docs/a b", StateSetInput{
		Value: json.RawMessage(`{"title":"A"}`), IfAbsent: Ptr(true), WaitMS: Ptr(int64(400)),
	})
	if err != nil {
		t.Fatal(err)
	}
	if write.Outcome != "applied" {
		t.Errorf("outcome %s", write.Outcome)
	}
	if _, err := client.GetStateKey(background(), room, "notes", "docs/a b"); err != nil {
		t.Fatal(err)
	}
	if _, err := client.GetStateKey(background(), room, "notes", ".."); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("key ..: %v", err)
	}
	if _, err := client.GetState(background(), room, "a/b"); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("state a/b: %v", err)
	}
}

func TestPublishSendsEnvelopeV2AndProvenanceReadsTheKeeper(t *testing.T) {
	fake := newFakeAgent(t, allCapabilities(), func(w http.ResponseWriter, r *http.Request, s seen) bool {
		switch {
		case strings.HasSuffix(s.Path, "/publish"):
			writeJSON(w, 200, full(t, "PublishResult", map[string]any{"channel_seq": 12}))
		case strings.HasSuffix(s.Path, "/listen"):
			ndjson(w, nil,
				// An agent before the keeper leaves content_verified out.
				delivery(t, "MessageDelivery", "btr_pub_1", "hi", nil),
				delivery(t, "MessageDelivery", "btr_pub_2", "hi", map[string]any{"content_verified": true, "envelope_version": 2}),
				delivery(t, "MessageDelivery", "btr_pub_3", "hi", map[string]any{
					"content_verified": false, "source": map[string]any{"kind": "keeper", "member_id": "btr_member_keeper"},
				}))
		default:
			return false
		}
		return true
	})
	client := fake.client(t, Options{})
	result, err := client.Publish(background(), room, channel, "@grace done", &PublishOptions{
		Kind: "task.done", SchemaRef: "acme/task@1", ReplyTo: "btr_pub_1", ThreadRoot: "btr_pub_0",
		Mentions: []string{"grace"}, CorrelationID: "c-1",
		RelatesTo: &RelatesTo{Type: "reaction", PublicationID: "btr_pub_1", Key: Ptr("+1")},
		Envelope:  PublishRequestEnvelopeV2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.ChannelSeq == nil || *result.ChannelSeq != 12 {
		t.Errorf("channel_seq %v", result.ChannelSeq)
	}
	var body map[string]any
	json.Unmarshal(fake.last().Body, &body)
	want := map[string]any{
		"literal": "@grace done", "content_type": "text/plain", "persistence": map[string]any{"mode": "none"},
		"kind": "task.done", "schema_ref": "acme/task@1", "reply_to_publication_id": "btr_pub_1",
		"thread_root_publication_id": "btr_pub_0", "mentions": []any{"grace"}, "correlation_id": "c-1",
		"relates_to": map[string]any{"type": "reaction", "publication_id": "btr_pub_1", "key": "+1"}, "envelope": "v2",
	}
	if !reflect.DeepEqual(body, want) {
		t.Errorf("sent %v", body)
	}
	client.Publish(background(), room, channel, "nobody", &PublishOptions{Mentions: []string{}})
	if !strings.Contains(string(fake.last().Body), `"mentions":[]`) {
		t.Errorf("an empty mention list is sent: %s", fake.last().Body)
	}
	stream, err := client.Listen(background(), room, channel, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	type read struct {
		verified   string
		keeper     string
		version    int64
		unverified bool
	}
	var got []read
	for {
		message, err := stream.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		p := message.Provenance()
		verified := "unsaid"
		if p.Verified != nil {
			verified = map[bool]string{true: "true", false: "false"}[*p.Verified]
		}
		got = append(got, read{verified, p.KeeperMemberID, p.EnvelopeVersion, p.Unverified()})
	}
	want2 := []read{{"unsaid", "", 1, false}, {"true", "", 2, false}, {"false", "btr_member_keeper", 1, true}}
	if !reflect.DeepEqual(got, want2) {
		t.Errorf("provenance %+v", got)
	}
}
