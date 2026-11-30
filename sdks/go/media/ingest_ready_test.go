package media

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

const (
	readySession = "msn_test0000000000000000000000"
	readyKey     = "msk_0123456789abcdefghijklmnop"
)

func streamKeyBody(ready bool, retryAfterMS *int64, status string) map[string]any {
	return map[string]any{"stream_keys": []any{map[string]any{
		"id": readyKey, "session_id": readySession, "label": nil, "status": status, "created_at": "2027-01-01T00:00:00Z",
		"revoked_at": nil, "last_used_at": nil,
		"ingest": map[string]any{
			"whip_url":         "https://0123456789abcdefghijklmnop.ingest.example.net/v1/ingest/" + readySession + "/whip",
			"rtmp_server_url":  "rtmp://0123456789abcdefghijklmnop.ingest.example.net:1935/live",
			"rtmps_server_url": nil, "srt_url": nil, "ready": ready, "retry_after_ms": retryAfterMS,
		},
	}}}
}

func serve(t *testing.T, answers ...map[string]any) (*Client, *int) {
	t.Helper()
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/media/sessions/"+readySession+"/stream-keys" {
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		answer := answers[min(calls, len(answers)-1)]
		calls++
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(answer)
	}))
	t.Cleanup(server.Close)
	client, err := NewClient(ClientOptions{APIKey: "bk_test", BaseURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	return client, &calls
}

// A key created right after its session is not usable until the ingest host has its
// DNS record and certificate; WaitIngestReady polls after each retry_after_ms until it is.
func TestWaitIngestReadyPollsUntilReady(t *testing.T) {
	wait := int64(10)
	client, calls := serve(t, streamKeyBody(false, &wait, "active"), streamKeyBody(false, &wait, "active"), streamKeyBody(true, nil, "active"))
	key, err := client.WaitIngestReady(context.Background(), readySession, readyKey)
	if err != nil {
		t.Fatal(err)
	}
	if !key.Ingest.Ready || *calls != 3 {
		t.Fatalf("ready=%v after %d calls", key.Ingest.Ready, *calls)
	}
}

func TestWaitIngestReadyStopsOnNeverReady(t *testing.T) {
	client, _ := serve(t, streamKeyBody(false, nil, "revoked"))
	_, err := client.WaitIngestReady(context.Background(), readySession, readyKey)
	// Spec 9.4: retry_after_ms null ends the wait at once, as an outcome distinct from a timeout.
	var inactive *IngestInactiveError
	if !errors.As(err, &inactive) || inactive.Reason != IngestInactiveRevoked || inactive.StreamKey.ID != readyKey {
		t.Fatalf("err = %v, want an IngestInactiveError (revoked)", err)
	}
	var requestError *RequestError
	if !errors.As(err, &requestError) || requestError.Code != ErrCodeIngestInactive || requestError.Status != http.StatusConflict || ErrorCode(err) != ErrCodeIngestInactive {
		t.Fatalf("err = %v, want ingest_inactive 409", err)
	}
	client, _ = serve(t, streamKeyBody(false, nil, "active"))
	if _, err = client.WaitIngestReady(context.Background(), readySession, readyKey); !errors.As(err, &inactive) || inactive.Reason != IngestInactiveSessionEnded {
		t.Fatalf("err = %v, want an IngestInactiveError (session ended)", err)
	}
	_, err = client.WaitIngestReady(context.Background(), readySession, "msk_zzzzzzzzzzzzzzzzzzzzzzzzzz")
	if !errors.As(err, &requestError) || requestError.Code != "not_found" {
		t.Fatalf("err = %v, want not_found", err)
	}
}

// Without a context deadline the wait is bounded, and a deadline
// shorter than the next retry_after_ms ends it with ingest_not_ready instead of polling forever.
func TestWaitIngestReadyIsBounded(t *testing.T) {
	wait := int64(60_000)
	client, calls := serve(t, streamKeyBody(false, &wait, "active"))
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := client.WaitIngestReady(ctx, readySession, readyKey)
	var requestError *RequestError
	if !errors.As(err, &requestError) || requestError.Code != "ingest_not_ready" || requestError.Status != http.StatusServiceUnavailable {
		t.Fatalf("err = %v, want ingest_not_ready 503", err)
	}
	if *calls != 1 {
		t.Fatalf("calls = %d", *calls)
	}
	if DefaultIngestReadyTimeout != 120*time.Second {
		t.Fatal("default bound must match the Node SDK's 120 s")
	}
}
