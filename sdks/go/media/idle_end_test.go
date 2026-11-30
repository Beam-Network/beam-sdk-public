package media

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

// Spec 9.3 (S55): CreateSessionRequest.IdleEndS keeps a paused broadcast's session for that long
// without connections; the session resource carries it as MediaSession.IdleEndS.
func TestCreateSessionIdleEnd(t *testing.T) {
	var bodies []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/media/sessions" {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		}
		data, _ := io.ReadAll(r.Body)
		var body map[string]any
		if err := json.Unmarshal(data, &body); err != nil {
			t.Fatal(err)
		}
		bodies = append(bodies, body)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id": "msn_0123456789abcdefghijklmnop", "project_id": "mprj_0123456789abcdefghijklmnop", "room": nil,
			"delivery_profile": "broadcast", "name": nil, "status": "idle", "protection": map[string]any{"mode": "public", "key_provider": nil},
			"hls_output": true, "ladder": nil, "recording": map[string]any{"enabled": false, "dvr_window_s": 7200}, "regions": nil,
			"max_participants": nil, "metadata": nil, "topology_epoch": nil, "start_grace_s": 86400, "idle_end_s": body["idle_end_s"],
			"created_at": "2027-01-01T00:00:00Z", "started_at": nil, "ended_at": nil,
		})
	}))
	t.Cleanup(server.Close)
	client, err := NewClient(ClientOptions{APIKey: "bk_test", BaseURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	idleEnd := int64(SessionIdleEndMaxS)
	session, err := client.CreateSession(context.Background(), CreateSessionRequest{ProjectID: "mprj_0123456789abcdefghijklmnop",
		DeliveryProfile: "broadcast", IdleEndS: &idleEnd})
	if err != nil {
		t.Fatal(err)
	}
	if bodies[0]["idle_end_s"] != float64(604800) {
		t.Fatalf("request = %v, want idle_end_s 604800", bodies[0])
	}
	if session.IdleEndS == nil || *session.IdleEndS != 604800 {
		t.Fatalf("session idle_end_s = %v, want 604800", session.IdleEndS)
	}
	session, err = client.CreateSession(context.Background(), CreateSessionRequest{ProjectID: "mprj_0123456789abcdefghijklmnop",
		DeliveryProfile: "broadcast"})
	if err != nil {
		t.Fatal(err)
	}
	if _, sent := bodies[1]["idle_end_s"]; sent {
		t.Fatalf("idle_end_s sent when unset: %v", bodies[1])
	}
	if session.IdleEndS != nil {
		t.Fatalf("session idle_end_s = %v, want null", *session.IdleEndS)
	}
	if SessionIdleEndMinS != 600 || SessionIdleEndMaxS != 604800 {
		t.Fatalf("bounds = %d..%d", SessionIdleEndMinS, SessionIdleEndMaxS)
	}
}
