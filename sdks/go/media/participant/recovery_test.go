package participant

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/pion/webrtc/v4"
)

// A node still serving the participant's connected event connection is not excluded; a node that failed for
// both is.
func TestFailedPublishExcludesOnlyANodeNoConnectionStillUses(t *testing.T) {
	cases := []struct {
		name         string
		subNode      string
		subEpoch     int64
		subConnected bool
		node         string
		epoch        int64
		served       bool
	}{
		{"healthy event connection on the recovered placement", "sfu-1", 5, true, "sfu-1", 5, true},
		{"the event connection failed too (the node is gone)", "sfu-1", 5, false, "sfu-1", 5, false},
		{"the event connection is on a relay", "relay-1", 5, true, "sfu-1", 5, false},
		{"the publish connection came from an older placement", "sfu-1", 5, true, "sfu-1", 3, false},
	}
	for _, item := range cases {
		if got := eventConnectionServes(item.subNode, item.subEpoch, item.subConnected, item.node, item.epoch); got != item.served {
			t.Errorf("%s: served = %v, want %v", item.name, got, item.served)
		}
	}
	// Without an event connection nothing serves the node: a failed publish excludes it.
	if (&Participant{}).servesEvents("sfu-1", 5) {
		t.Fatal("a participant without an event connection keeps the failed node")
	}
}

// The ICE restart PATCH names no ICE session (RFC 9725 section 4.4: If-Match "*"), so a node never takes a
// trickle of the restart's candidates for the restart itself.
func TestRestartICESendsIfMatchStar(t *testing.T) {
	var mu sync.Mutex
	var ifMatch string
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		mu.Lock()
		ifMatch = request.Header.Get("If-Match")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/trickle-ice-sdpfrag")
		_, _ = w.Write([]byte("a=ice-ufrag:node2\r\na=ice-pwd:nodepassword0000000000000\r\na=end-of-candidates\r\n"))
	}))
	defer node.Close()
	offerer, _ := loopbackPair(t)
	_ = restartICE(context.Background(), node.Client(), offerer, node.URL+"/v1/rtc/msn_x/whip/r_1", "bmt1.test")
	mu.Lock()
	defer mu.Unlock()
	if ifMatch != "*" {
		t.Fatalf("restart If-Match = %q, want *", ifMatch)
	}
}

// loopbackPair negotiates two local peer connections (a data channel), so one has a remote description.
func loopbackPair(t *testing.T) (*webrtc.PeerConnection, *webrtc.PeerConnection) {
	t.Helper()
	offerer, err := webrtc.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	answerer, err := webrtc.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = offerer.Close()
		_ = answerer.Close()
	})
	if _, err := offerer.CreateDataChannel("events", nil); err != nil {
		t.Fatal(err)
	}
	offer, err := offerer.CreateOffer(nil)
	if err != nil {
		t.Fatal(err)
	}
	gathered := webrtc.GatheringCompletePromise(offerer)
	if err := offerer.SetLocalDescription(offer); err != nil {
		t.Fatal(err)
	}
	<-gathered
	if err := answerer.SetRemoteDescription(*offerer.LocalDescription()); err != nil {
		t.Fatal(err)
	}
	answer, err := answerer.CreateAnswer(nil)
	if err != nil {
		t.Fatal(err)
	}
	answered := webrtc.GatheringCompletePromise(answerer)
	if err := answerer.SetLocalDescription(answer); err != nil {
		t.Fatal(err)
	}
	<-answered
	if err := offerer.SetRemoteDescription(*answerer.LocalDescription()); err != nil {
		t.Fatal(err)
	}
	return offerer, answerer
}
