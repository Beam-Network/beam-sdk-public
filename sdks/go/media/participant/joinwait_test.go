package participant

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
)

func TestFirstJoinerWaitsOutTopologyPending(t *testing.T) {
	var calls atomic.Int32
	directory := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if calls.Add(1) <= 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"topology_pending","detail":null,"retry_after_ms":50}`))
			return
		}
		// The directory answers at last (a broadcast join of the contract vectors, valid/42):
		// it has no WebRTC endpoint, so connect stops right after the join with its own error.
		_, _ = w.Write([]byte(broadcastJoin))
	}))
	defer directory.Close()
	participant := &Participant{log: slog.New(slog.DiscardHandler), config: Config{DirectoryURL: directory.URL,
		Token: StaticToken("bmt1.test"), HTTPClient: directory.Client(), ConnectTimeout: 5 * time.Second,
		JoinMaxWait: 10 * time.Second}}
	err := participant.connect(context.Background())
	if err == nil || !strings.Contains(err.Error(), "no WebRTC endpoint") {
		t.Fatalf("connect: %v, want the join to succeed on the third ask", err)
	}
	if calls.Load() != 3 {
		t.Fatalf("%d joins, want 3", calls.Load())
	}
}

const broadcastJoin = `{"schema_version": "media-join/v1", "session_id": "msn_test0000000000000000000000", "project_id": "mprj_test0000000000000000000000", "delivery_profile": "broadcast", "role": "subscribe", "identity": "user-42", "topology_epoch": 2, "expires_at_ms": 1798761900000, "protection": {"mode": "public", "frame_scheme": null, "key_provider": null, "segment_encryption": null}, "rtc": null, "hls": {"edges": [{"node_id": "edge-weur-1", "role": "edge", "region": "weur", "url": "https://worker-edge-1.edge.example.net/v1/hls/msn_test0000000000000000000000/master.m3u8", "rank": 1}], "manifest_keys": [{"node_id": "package-1", "session_id": "msn_test0000000000000000000000", "public_key": "MMsOZpF_QBdgLnDCnHGnbtxKTDypdnpXyHLrOulBiTM"}], "content_key_url": null}, "beacon": {"url": "https://directory.example.net/v1/media/beacons", "interval_ms": 10000}}`

func TestJoinWaitIsBounded(t *testing.T) {
	var calls atomic.Int32
	directory := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if request.Header.Get("Authorization") == "Bearer bmt1.ended" {
			w.WriteHeader(http.StatusGone)
			_, _ = w.Write([]byte(`{"error":"session_ended","detail":null}`))
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"topology_pending","detail":null,"retry_after_ms":10}`))
	}))
	defer directory.Close()
	connect := func(token string, wait time.Duration) (error, time.Duration) {
		calls.Store(0)
		participant := &Participant{log: slog.New(slog.DiscardHandler), config: Config{DirectoryURL: directory.URL,
			Token: StaticToken(token), HTTPClient: directory.Client(), ConnectTimeout: 5 * time.Second, JoinMaxWait: wait}}
		started := time.Now()
		err := participant.connect(context.Background())
		return err, time.Since(started)
	}
	err, elapsed := connect("bmt1.test", 1200*time.Millisecond)
	if media.ErrorCode(err) != "topology_pending" || calls.Load() < 2 || elapsed > 3*time.Second {
		t.Fatalf("bounded wait: %v after %d joins in %v", err, calls.Load(), elapsed)
	}
	if err, _ := connect("bmt1.test", -1); media.ErrorCode(err) != "topology_pending" || calls.Load() != 1 {
		t.Fatalf("no wait: %v after %d joins", err, calls.Load())
	}
	if err, _ := connect("bmt1.ended", 10*time.Second); media.ErrorCode(err) != "session_ended" || calls.Load() != 1 {
		t.Fatalf("session_ended retried: %v after %d joins", err, calls.Load())
	}
}

func TestJoinRetryDelay(t *testing.T) {
	zero := func() float64 { return 0 }
	cases := []struct {
		attempt    int
		retryAfter time.Duration
		want       time.Duration
	}{
		{0, 0, 500 * time.Millisecond},
		{1, 0, time.Second},
		{0, 1500 * time.Millisecond, 1500 * time.Millisecond}, // the server's delay is a floor
		{3, 1500 * time.Millisecond, 4 * time.Second},         // never shortened
		{20, 0, 10 * time.Second},
	}
	for _, c := range cases {
		if got := joinRetryDelay(c.attempt, c.retryAfter, zero); got != c.want {
			t.Fatalf("joinRetryDelay(%d, %v) = %v, want %v", c.attempt, c.retryAfter, got, c.want)
		}
	}
	if got := joinRetryDelay(0, 2*time.Second, func() float64 { return 1 }); got != 2400*time.Millisecond {
		t.Fatalf("jitter: %v", got)
	}
}

// publishJoin is valid/3 of the contract vectors: a publish join with a WHIP endpoint.
const publishJoin = `{"schema_version": "media-join/v1", "session_id": "msn_test0000000000000000000000", "project_id": "mprj_test0000000000000000000000", "delivery_profile": "interactive", "role": "publish", "identity": "user-42", "topology_epoch": 3, "expires_at_ms": 1798761900000, "protection": {"mode": "e2ee", "frame_scheme": "beam-sframe-v1", "key_provider": "customer", "segment_encryption": null}, "rtc": {"publish": [{"node_id": "sfu-1", "role": "sfu", "region": "weur", "url": "https://worker-sfu-1.edge.example.net/v1/rtc/msn_test0000000000000000000000/whip", "rank": 1}], "subscribe": [{"node_id": "sfu-1", "role": "sfu", "region": "weur", "url": "https://worker-sfu-1.edge.example.net/v1/rtc/msn_test0000000000000000000000/whep", "rank": 1}], "ice_servers": []}, "hls": null, "beacon": {"url": "https://directory.example.net/v1/media/beacons", "interval_ms": 10000}}`

// A publication's re-join (failed publish connection, stage promotion) waits out topology_pending like
// the first join.
func TestPublishRejoinWaitsOutTopologyPending(t *testing.T) {
	var calls atomic.Int32
	directory := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if calls.Add(1) <= 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"topology_pending","detail":null,"retry_after_ms":50}`))
			return
		}
		_, _ = w.Write([]byte(publishJoin))
	}))
	defer directory.Close()
	participant := &Participant{log: slog.New(slog.DiscardHandler), config: Config{DirectoryURL: directory.URL,
		Token: StaticToken("bmt1.test"), HTTPClient: directory.Client(), ConnectTimeout: 5 * time.Second,
		JoinMaxWait: 10 * time.Second}}
	target, err := participant.publishTarget(context.Background(), true)
	endpoint, epoch, token := target.endpoint, target.epoch, target.token
	if err != nil || endpoint.NodeID != "sfu-1" || epoch != 3 || token != "bmt1.test" || calls.Load() != 3 {
		t.Fatalf("publishTarget: %v %+v %d after %d joins", err, endpoint, epoch, calls.Load())
	}
}

// A caller that cancels while the join waits gets context.Canceled, not the directory's last refusal.
func TestJoinWaitCancelledByTheCaller(t *testing.T) {
	directory := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"topology_pending","detail":null,"retry_after_ms":5000}`))
	}))
	defer directory.Close()
	participant := &Participant{log: slog.New(slog.DiscardHandler), config: Config{DirectoryURL: directory.URL,
		Token: StaticToken("bmt1.test"), HTTPClient: directory.Client(), ConnectTimeout: 5 * time.Second,
		JoinMaxWait: 30 * time.Second}}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(200 * time.Millisecond)
		cancel()
	}()
	started := time.Now()
	err := participant.connect(ctx)
	if !errors.Is(err, context.Canceled) || time.Since(started) > 3*time.Second {
		t.Fatalf("cancelled join: %v after %v", err, time.Since(started))
	}
}
