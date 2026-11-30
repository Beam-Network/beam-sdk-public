package bot

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
)

func TestTranscriptOrderAndText(t *testing.T) {
	name := "Ann"
	var transcript Transcript
	transcript.Add(Entry{Identity: "bob", StartMS: 65_000, EndMS: 66_000, Text: "Second."})
	transcript.Add(Entry{Identity: "ann", Name: &name, StartMS: 1_000, EndMS: 2_000, Text: "First."})
	transcript.Add(Entry{Identity: "ann", StartMS: 3_000, Text: "  "})
	if got := transcript.Text(); got != "[00:01] Ann: First.\n[01:05] bob: Second.\n" {
		t.Fatalf("text %q", got)
	}
	if len(transcript.BySpeaker()["ann"]) != 1 {
		t.Fatal("by speaker")
	}
}

// Deliveries are signed like Media API webhooks and retried until a 2xx.
func TestDeliverySignedWithRetries(t *testing.T) {
	var attempts atomic.Int32
	var ids []string
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body, _ := io.ReadAll(request.Body)
		if err := media.VerifyWebhookSignature(testSecret, request.Header.Get("webhook-id"), request.Header.Get("webhook-timestamp"),
			request.Header.Get("webhook-signature"), body, time.Now().Unix()); err != nil {
			http.Error(writer, err.Error(), 400)
			return
		}
		var event struct {
			ID, Type, Bot string
			SessionID     string          `json:"session_id"`
			Data          json.RawMessage `json:"data"`
		}
		_ = json.Unmarshal(body, &event)
		ids = append(ids, event.ID)
		if event.ID != request.Header.Get("webhook-id") || event.Type != EventCaption || event.SessionID != "msn_1" || event.Bot != "notes" {
			http.Error(writer, "bad body", 400)
			return
		}
		if attempts.Add(1) < 3 {
			http.Error(writer, "busy", 503)
			return
		}
		writer.WriteHeader(204)
	}))
	defer server.Close()
	delivery := &Delivery{URL: server.URL, Secret: testSecret, Bot: "notes", SessionID: "msn_1", Retries: []time.Duration{time.Millisecond, time.Millisecond}}
	if err := delivery.Send(context.Background(), EventCaption, Caption{Identity: "ann", Text: "hi", Final: true}); err != nil {
		t.Fatal(err)
	}
	if attempts.Load() != 3 || ids[0] != ids[2] || !strings.HasPrefix(ids[0], "evt_") {
		t.Fatalf("%d attempts, ids %v (one id per event)", attempts.Load(), ids)
	}
	delivery.Retries = []time.Duration{time.Millisecond}
	delivery.Secret = otherSecret // refused with 400: not retried
	attempts.Store(0)
	if err := delivery.Send(context.Background(), EventCaption, nil); err == nil || attempts.Load() != 0 || len(ids) != 3 {
		t.Fatalf("refused delivery: %v", err)
	}
}

func TestSummarizeInParts(t *testing.T) {
	var requests []string
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		var body struct{ Messages []ChatMessage }
		_ = json.NewDecoder(request.Body).Decode(&body)
		requests = append(requests, body.Messages[1].Content)
		_, _ = writer.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"notes ` + string(rune('A'+len(requests)-1)) + `"}}]}`))
	}))
	defer server.Close()
	var transcript Transcript
	for i := range 10 {
		transcript.Add(Entry{Identity: "ann", StartMS: int64(i) * 1000, Text: strings.Repeat("word ", 10)})
	}
	summary, err := Summarize(context.Background(), &Chat{Endpoint: Endpoint{BaseURL: server.URL}}, &transcript, "", 200)
	if err != nil || len(requests) < 3 || summary != "notes "+string(rune('A'+len(requests)-1)) || !strings.Contains(requests[len(requests)-1], "notes A") {
		t.Fatalf("summary %q after %d requests: %v", summary, len(requests), err)
	}
}
