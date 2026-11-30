package participant

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"
)

// Exclusions carry the epoch they failed in (exclude_epoch, S56) and are dropped once a join answers a
// greater epoch.
func TestReconnectJoinsExcludeTheFailedPlacementOnly(t *testing.T) {
	var mu sync.Mutex
	var bodies []map[string]any
	directory := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(request.Body).Decode(&body)
		mu.Lock()
		bodies = append(bodies, body)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"topology_pending","detail":null,"retry_after_ms":1000}`))
	}))
	defer directory.Close()
	participant := &Participant{log: slog.New(slog.DiscardHandler), config: Config{DirectoryURL: directory.URL,
		Token: StaticToken("bmt1.test"), HTTPClient: directory.Client(), ConnectTimeout: 5 * time.Second}}

	// The subscriber of the join at epoch 3 failed: the reconnect excludes sfu-1 with that epoch.
	participant.excludeNode("sfu-1", 3)
	if err := participant.connect(context.Background()); err == nil {
		t.Fatal("connect succeeded against topology_pending")
	}
	mu.Lock()
	first := bodies[len(bodies)-1]
	mu.Unlock()
	if !slices.Equal(first["exclude_node_ids"].([]any), []any{"sfu-1"}) || first["exclude_epoch"] != float64(3) {
		t.Fatalf("re-join body: %v", first)
	}

	// A join answered epoch 5 (the node was re-placed): the exclusion is gone.
	participant.observeEpoch(5)
	if err := participant.connect(context.Background()); err == nil {
		t.Fatal("connect succeeded against topology_pending")
	}
	mu.Lock()
	second := bodies[len(bodies)-1]
	mu.Unlock()
	if _, ok := second["exclude_node_ids"]; ok {
		t.Fatalf("exclusion kept after a newer epoch: %v", second)
	}
	if _, ok := second["exclude_epoch"]; ok {
		t.Fatalf("exclude_epoch without exclusions: %v", second)
	}
}

func TestNodeExclusions(t *testing.T) {
	now := time.Now()
	var exclusions nodeExclusions
	exclusions.add("relay-a", 4, now)
	exclusions.add("relay-b", 3, now) // failed in an older view: that placement is gone already
	nodes, epoch := exclusions.request(now)
	if !slices.Equal(nodes, []string{"relay-a"}) || epoch == nil || *epoch != 4 {
		t.Fatalf("request: %v %v", nodes, epoch)
	}
	exclusions.observe(4)
	if nodes, _ := exclusions.request(now); len(nodes) != 1 {
		t.Fatalf("same epoch dropped the exclusion: %v", nodes)
	}
	exclusions.add("relay-c", 6, now)
	nodes, epoch = exclusions.request(now)
	if !slices.Equal(nodes, []string{"relay-c"}) || *epoch != 6 {
		t.Fatalf("newer failure: %v %v", nodes, *epoch)
	}
	if nodes, epoch := exclusions.request(now.Add(exclusionTTL + time.Second)); len(nodes) != 0 || epoch != nil {
		t.Fatalf("expired exclusion kept: %v %v", nodes, epoch)
	}
}
