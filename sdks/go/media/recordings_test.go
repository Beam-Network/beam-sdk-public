package media

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"
)

const testRecordingID = "mrec_0123456789abcdefghijklmnop"

func testRecording(status string, purgedAt any) map[string]any {
	return map[string]any{
		"id": testRecordingID, "session_id": testSessionID, "status": status, "started_at": "2027-01-01T00:00:00Z",
		"ended_at": "2027-01-01T00:10:00Z", "duration_ms": 600000, "bytes": 52428800, "created_at": "2027-01-01T00:00:00Z",
		"purged_at": purgedAt,
	}
}

// Spec 9.5: a recording carries purged_at, null until its files are purged from its store, and
// DELETE answers 204 once they are, else 202 with the recording.
func TestRecordingsPurgedAt(t *testing.T) {
	deletes := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/media/sessions/"+testSessionID+"/recordings":
			_ = json.NewEncoder(w).Encode(map[string]any{"recordings": []any{
				testRecording("ready", nil), testRecording("deleted", "2027-01-02T00:00:00Z"),
			}})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/media/recordings/"+testRecordingID:
			_ = json.NewEncoder(w).Encode(testRecording("deleted", "2027-01-02T00:00:00Z"))
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/media/recordings/"+testRecordingID:
			deletes++
			if deletes == 1 {
				w.WriteHeader(http.StatusAccepted)
				_ = json.NewEncoder(w).Encode(testRecording("deleted", nil))
				return
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		}
	}))
	t.Cleanup(server.Close)
	client, err := NewClient(ClientOptions{APIKey: "bk_test", BaseURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	recordings, err := client.ListRecordings(ctx, testSessionID)
	if err != nil {
		t.Fatal(err)
	}
	if len(recordings) != 2 || recordings[0].PurgedAt != nil || recordings[1].PurgedAt == nil ||
		*recordings[1].PurgedAt != "2027-01-02T00:00:00Z" {
		t.Fatalf("recordings = %+v, want purged_at null then 2027-01-02T00:00:00Z", recordings)
	}
	recording, err := client.GetRecording(ctx, testRecordingID)
	if err != nil {
		t.Fatal(err)
	}
	if recording.PurgedAt == nil || *recording.PurgedAt != "2027-01-02T00:00:00Z" {
		t.Fatalf("purged_at = %v, want 2027-01-02T00:00:00Z", recording.PurgedAt)
	}
	for attempt := 1; attempt <= 2; attempt++ {
		if err := client.DeleteRecording(ctx, testRecordingID); err != nil {
			t.Fatalf("delete %d: %v", attempt, err)
		}
	}
}

// Spec 9.6: recording.deleted fires once a deleted recording's files are purged.
func TestRecordingDeletedWebhook(t *testing.T) {
	const secret = "whsec_mGwJ96AVFwQHM8xyYs4SE79k6NYKyesqfiCOT7XkmmM="
	const id = "evt_01hz8k3m4n5p6q7r8s9t0v1w2z"
	now := time.Unix(1798761600, 0)
	deliver := func(eventType string, data map[string]any) (VerifiedWebhook, error) {
		body, err := json.Marshal(map[string]any{
			"id": id, "type": eventType, "created_at": "2027-01-01T00:00:00Z",
			"project_id": "mprj_0123456789abcdefghijklmnop", "data": data,
		})
		if err != nil {
			t.Fatal(err)
		}
		signature, err := SignWebhook(secret, id, now.Unix(), body)
		if err != nil {
			t.Fatal(err)
		}
		header := http.Header{}
		header.Set("webhook-id", id)
		header.Set("webhook-timestamp", strconv.FormatInt(now.Unix(), 10))
		header.Set("webhook-signature", signature)
		return VerifyWebhook([]string{secret}, header, body, now)
	}
	deleted := map[string]any{"session_id": testSessionID, "recording_id": testRecordingID}
	event, err := deliver("recording.deleted", deleted)
	if err != nil {
		t.Fatal(err)
	}
	data, ok := event.Data.(*RecordingDeletedData)
	if !ok || data.SessionID != testSessionID || data.RecordingID != testRecordingID {
		t.Fatalf("data = %#v, want *RecordingDeletedData of %s", event.Data, testRecordingID)
	}
	for _, refused := range []struct {
		eventType string
		data      map[string]any
	}{
		{"recording.deleted", map[string]any{"session_id": testSessionID, "recording_id": testRecordingID, "reason": "purged"}},
		{"recording.purged", deleted},
	} {
		if _, err := deliver(refused.eventType, refused.data); !errors.Is(err, ErrWebhookBody) {
			t.Fatalf("%s %v: err = %v, want ErrWebhookBody", refused.eventType, refused.data, err)
		}
	}
}
