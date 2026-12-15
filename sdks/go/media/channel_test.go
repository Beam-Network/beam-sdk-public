package media

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

// Spec 9.2, 9.4 and 9.11 (S60): broadcast channels and channel stream keys.

const (
	testChannelID = "mch_0123456789abcdefghijklmnop"
	testProjectID = "mprj_0123456789abcdefghijklmnop"
	testSessionID = "msn_0123456789abcdefghijklmnop"
	testKeyID     = "msk_0123456789abcdefghijklmnop"
)

type recordedCall struct {
	method, path, query string
	body                map[string]any
}

type cannedAnswer struct {
	status int
	body   any
}

func fakeAPI(t *testing.T, answers map[string][]cannedAnswer) (*Client, *[]recordedCall) {
	t.Helper()
	var calls []recordedCall
	served := map[string]int{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call := recordedCall{method: r.Method, path: r.URL.Path, query: r.URL.RawQuery}
		if data, _ := io.ReadAll(r.Body); len(data) > 0 {
			if err := json.Unmarshal(data, &call.body); err != nil {
				t.Errorf("body: %v", err)
			}
		}
		calls = append(calls, call)
		route := r.Method + " " + r.URL.Path
		list, ok := answers[route]
		if !ok {
			t.Errorf("unexpected %s", route)
			http.Error(w, `{"error":"not_found","detail":null}`, http.StatusNotFound)
			return
		}
		answer := list[min(served[route], len(list)-1)]
		served[route]++
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(answer.status)
		if answer.body != nil {
			data, err := MarshalWire(answer.body)
			if err != nil {
				t.Errorf("answer: %v", err)
			}
			_, _ = w.Write(data)
		}
	}))
	t.Cleanup(server.Close)
	client, err := NewClient(ClientOptions{APIKey: "bk_test", BaseURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	return client, &calls
}

func testChannel(standbyError *ChannelStandbyError) MediaChannel {
	session := testSessionID
	return MediaChannel{ID: testChannelID, ProjectID: testProjectID, Name: "Main stage",
		Template:      ChannelTemplate{Recording: RecordingSettings{DVRWindowS: 7200}, Protection: ChannelProtection{Mode: "public"}, StartGraceS: 86400},
		IngestStandby: true, CurrentSessionID: &session, StandbyError: standbyError,
		CreatedAt: "2027-01-01T00:00:00Z", UpdatedAt: "2027-01-01T00:00:00Z"}
}

func testChannelSession() MediaSession {
	project, channel, grace := testProjectID, testChannelID, int64(86400)
	return MediaSession{ID: testSessionID, ProjectID: &project, DeliveryProfile: "broadcast", Status: "idle",
		Protection: SessionProtection{Mode: "public"}, HLSOutput: true, Recording: SessionRecordingSettings{DVRWindowS: 7200},
		StartGraceS: &grace, ChannelID: &channel, CreatedAt: "2027-01-01T00:00:00Z"}
}

func testChannelKey(ready bool, retryAfterMS *int64, status string) StreamKey {
	urls, _ := ChannelIngestURLsFor(testChannelID, "example.net", nil)
	channel := testChannelID
	return StreamKey{ID: testKeyID, ChannelID: &channel, Status: status, CreatedAt: "2027-01-01T00:00:00Z",
		Ingest: IngestURLs{WHIPURL: &urls.WHIPURL, RTMPServerURL: &urls.RTMPServerURL, SRTURL: &urls.SRTURL, Ready: ready, RetryAfterMS: retryAfterMS}}
}

func TestChannelRoutes(t *testing.T) {
	detail := "no credits"
	client, calls := fakeAPI(t, map[string][]cannedAnswer{
		"POST /v1/media/channels":                               {{http.StatusCreated, testChannel(nil)}},
		"GET /v1/media/channels":                                {{http.StatusOK, map[string]any{"channels": []MediaChannel{testChannel(nil)}, "next_cursor": nil}}},
		"GET /v1/media/channels/" + testChannelID:               {{http.StatusOK, testChannel(&ChannelStandbyError{Error: "insufficient_credits", Detail: &detail, RetryAt: "2027-01-01T00:01:00Z"})}},
		"PATCH /v1/media/channels/" + testChannelID:             {{http.StatusOK, testChannel(nil)}},
		"DELETE /v1/media/channels/" + testChannelID:            {{http.StatusNoContent, nil}},
		"GET /v1/media/sessions":                                {{http.StatusOK, map[string]any{"sessions": []MediaSession{testChannelSession()}, "next_cursor": nil}}},
		"POST /v1/media/channels/" + testChannelID + "/session": {{http.StatusCreated, testChannelSession()}, {http.StatusOK, testChannelSession()}},
	})
	ctx := context.Background()
	standby, idleEnd := true, int64(604800)
	if _, err := client.CreateChannel(ctx, CreateChannelRequest{ProjectID: testProjectID, Name: "Main stage", IngestStandby: &standby,
		Template: &ChannelTemplateRequest{Ladder: SourceLadderRequest(), IdleEndS: &idleEnd}}); err != nil {
		t.Fatal(err)
	}
	body := (*calls)[0].body
	template := body["template"].(map[string]any)
	if body["ingest_standby"] != true || template["ladder"] != "source" || template["idle_end_s"] != float64(604800) {
		t.Fatalf("create body = %v", body)
	}
	if page, err := client.ListChannels(ctx, ListChannelsOptions{ProjectID: testProjectID, Limit: 10}); err != nil || len(page.Channels) != 1 {
		t.Fatalf("list: %v %v", page, err)
	}
	if (*calls)[1].query != "limit=10&project_id="+testProjectID {
		t.Fatalf("list query = %q", (*calls)[1].query)
	}
	channel, err := client.GetChannel(ctx, testChannelID)
	if err != nil || channel.StandbyError == nil || channel.StandbyError.Error != "insufficient_credits" {
		t.Fatalf("get: %+v %v", channel, err)
	}
	name := "Renamed"
	if _, err := client.UpdateChannel(ctx, testChannelID, UpdateChannelRequest{Name: &name}); err != nil {
		t.Fatal(err)
	}
	if err := client.DeleteChannel(ctx, testChannelID); err != nil {
		t.Fatal(err)
	}
	if _, err := client.ListSessions(ctx, ListSessionsOptions{ChannelID: testChannelID}); err != nil {
		t.Fatal(err)
	}
	if (*calls)[5].query != "channel_id="+testChannelID {
		t.Fatalf("sessions query = %q", (*calls)[5].query)
	}
	session, created, err := client.OpenChannelSession(ctx, testChannelID)
	if err != nil || !created || session.ChannelID == nil || *session.ChannelID != testChannelID {
		t.Fatalf("open: %v %v %v", session, created, err)
	}
	if _, created, err = client.OpenChannelSession(ctx, testChannelID); err != nil || created {
		t.Fatalf("reuse: created=%v %v", created, err)
	}
	if (*calls)[6].body == nil {
		t.Fatal("open sent no JSON body")
	}

	// Local refusals never reach Core.
	before := len(*calls)
	for _, request := range []CreateChannelRequest{
		{ProjectID: "nope", Name: "x"},
		{ProjectID: testProjectID, Name: ""},
		{ProjectID: testProjectID, Name: "x", Template: &ChannelTemplateRequest{Protection: &ChannelProtectionRequest{Mode: "e2ee"}}},
	} {
		if _, err := client.CreateChannel(ctx, request); ErrorCode(err) != "invalid_request" {
			t.Fatalf("%+v: err = %v", request, err)
		}
	}
	if len(*calls) != before {
		t.Fatal("an invalid request reached Core")
	}
}

func TestChannelStreamKeysAndReadiness(t *testing.T) {
	wait := int64(10)
	client, calls := fakeAPI(t, map[string][]cannedAnswer{
		"POST /v1/media/channels/" + testChannelID + "/stream-keys": {{http.StatusCreated, testChannelKey(false, &wait, "active")}},
		"GET /v1/media/channels/" + testChannelID + "/stream-keys": {
			{http.StatusOK, map[string]any{"stream_keys": []StreamKey{testChannelKey(false, &wait, "active")}}},
			{http.StatusOK, map[string]any{"stream_keys": []StreamKey{testChannelKey(true, nil, "active")}}},
		},
		"POST /v1/media/channels/" + testChannelID + "/stream-keys/" + testKeyID + "/rotate": {{http.StatusOK, testChannelKey(false, &wait, "active")}},
		"DELETE /v1/media/channels/" + testChannelID + "/stream-keys/" + testKeyID:           {{http.StatusNoContent, nil}},
	})
	ctx := context.Background()
	key, err := client.CreateChannelStreamKey(ctx, testChannelID, StreamKeyRequest{})
	if err != nil || key.ChannelID == nil || key.SessionID != nil {
		t.Fatalf("create: %+v %v", key, err)
	}
	key, err = client.WaitChannelIngestReady(ctx, testChannelID, testKeyID)
	if err != nil || !key.Ingest.Ready {
		t.Fatalf("wait: %+v %v", key, err)
	}
	if _, err := client.RotateChannelStreamKey(ctx, testChannelID, testKeyID); err != nil {
		t.Fatal(err)
	}
	if err := client.RevokeChannelStreamKey(ctx, testChannelID, testKeyID); err != nil {
		t.Fatal(err)
	}
	if len(*calls) != 5 {
		t.Fatalf("calls = %d", len(*calls))
	}
}

// Spec 9.4: a channel key whose channel has no open session is not ready with retry_after_ms null;
// the wait ends at once with the no_session reason, not after the timeout.
func TestWaitChannelIngestReadyNoSession(t *testing.T) {
	client, calls := fakeAPI(t, map[string][]cannedAnswer{
		"GET /v1/media/channels/" + testChannelID + "/stream-keys": {{http.StatusOK, map[string]any{"stream_keys": []StreamKey{testChannelKey(false, nil, "active")}}}},
	})
	_, err := client.WaitChannelIngestReady(context.Background(), testChannelID, testKeyID)
	var inactive *IngestInactiveError
	if !errors.As(err, &inactive) || inactive.Reason != IngestInactiveNoSession || ErrorCode(err) != ErrCodeIngestInactive {
		t.Fatalf("err = %v, want ingest_inactive no_session", err)
	}
	if len(*calls) != 1 {
		t.Fatalf("calls = %d, want 1", len(*calls))
	}
}
