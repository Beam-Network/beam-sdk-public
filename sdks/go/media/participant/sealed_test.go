package participant

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
)

func TestSealedKeyURLWaitsThenOpens(t *testing.T) {
	sealKey := make([]byte, 32)
	sealKey[0] = 7
	const session = "msn_test0000000000000000000000"
	public, err := media.SealPublicKey(sealKey)
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := media.SealKeys(public, session, media.SealedEpochs{CurrentEpoch: 4, SealedAtMS: time.Now().UnixMilli(),
		Keys: []media.EpochKey{{Epoch: 4, BaseKey: "00112233445566778899aabbccddeeff"},
			{Epoch: 3, BaseKey: "ffeeddccbbaa99887766554433221100"}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(request.Body).Decode(&body)
		if request.Header.Get("Authorization") != "Bearer tok" || body["sealed"] != true || body["session_id"] != session {
			http.Error(writer, `{"error":{"code":"unauthorized"}}`, http.StatusUnauthorized)
			return
		}
		switch calls.Add(1) {
		case 1:
			writer.WriteHeader(http.StatusConflict)
			_, _ = writer.Write([]byte(`{"error":{"code":"keys_pending","message":"not yet"}}`))
			return
		case 2:
			// Slow down: asked again too.
			http.Error(writer, `{"error":{"code":"rate_limited"}}`, http.StatusTooManyRequests)
			return
		}
		_ = json.NewEncoder(writer).Encode(media.SealedKeys{SchemaVersion: media.SealedKeysSchema, SessionID: session,
			SenderIndex: 0, SenderSlot: 9, RefreshAfterMS: 2000, Sealed: sealed})
	}))
	defer server.Close()
	token := func(context.Context) (string, error) { return "tok", nil }
	provider := SealedKeyURL(server.URL, token, sealKey, nil)
	started := time.Now()
	document, err := provider.FetchKeys(context.Background(), session, nil)
	if err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 3 || time.Since(started) < 2*time.Second {
		t.Fatalf("asked %d times in %s", calls.Load(), time.Since(started))
	}
	if err := ValidateKeys(document, session); err != nil || document.CurrentEpoch != 4 || document.SenderSlot != 9 || len(document.Keys) != 2 {
		t.Fatalf("%+v %v", document, err)
	}

	// Another seal key: refused, never a document.
	other := make([]byte, 32)
	other[5] = 1
	if _, err := SealedKeyURL(server.URL, token, other, nil).FetchKeys(context.Background(), session, nil); err == nil ||
		!strings.Contains(err.Error(), "does not open") {
		t.Fatalf("other seal key: %v", err)
	}
}

func TestSealedKeyURLGivesUp(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusConflict)
		_, _ = writer.Write([]byte(`{"error":{"code":"keys_pending"}}`))
	}))
	defer server.Close()
	previous := SealedKeysWait
	SealedKeysWait = 1500 * time.Millisecond
	defer func() { SealedKeysWait = previous }()
	token := func(context.Context) (string, error) { return "tok", nil }
	_, err := SealedKeyURL(server.URL, token, make([]byte, 32), nil).FetchKeys(context.Background(), "msn_a", nil)
	if err == nil || !strings.Contains(err.Error(), "nobody sealed") {
		t.Fatalf("%v", err)
	}
	// Another refusal is not waited on.
	refusing := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		http.Error(writer, `{"error":{"code":"keys_in_browsers"}}`, http.StatusConflict)
	}))
	defer refusing.Close()
	if _, err := SealedKeyURL(refusing.URL, token, make([]byte, 32), nil).FetchKeys(context.Background(), "msn_a", nil); err == nil ||
		!strings.Contains(err.Error(), "409") {
		t.Fatalf("%v", err)
	}
	if _, err := SealedKeyURL(refusing.URL, token, make([]byte, 31), nil).FetchKeys(context.Background(), "msn_a", nil); err == nil {
		t.Fatal("short seal key accepted")
	}
}
