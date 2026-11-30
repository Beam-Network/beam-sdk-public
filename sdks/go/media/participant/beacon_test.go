package participant

import (
	"testing"
	"time"

	"github.com/pion/webrtc/v4"
)

func totalsOf(bytes uint64, packets, lost int64) func() receiveTotals {
	return func() receiveTotals { return receiveTotals{bytes: bytes, packets: packets, lost: lost} }
}

func unread(t *testing.T) func() receiveTotals {
	return func() receiveTotals {
		t.Fatal("statistics read without a connected subscriber")
		return receiveTotals{}
	}
}

// A participant that receives nothing is connected for the whole period.
func TestBeaconPeriodOfAPublishOnlyParticipant(t *testing.T) {
	start := time.Unix(1_000, 0)
	period, sub := beaconPeriod{start: start}, &subscriber{}
	for tick := 1; tick <= 2; tick++ {
		now := start.Add(time.Duration(tick) * 10 * time.Second)
		delta, ok := period.next(now, sub, true, totalsOf(0, 0, 0))
		if !ok || now.Sub(delta.start) != 10*time.Second || delta.bytes != 0 {
			t.Fatalf("tick %d: ok %v, delta %+v", tick, ok, delta)
		}
	}
}

// An ICE restart keeps the connection and its statistics: after it, only what is new is reported.
func TestBeaconPeriodKeepsItsBaselineThroughAnICERestart(t *testing.T) {
	start := time.Unix(1_000, 0)
	period, sub := beaconPeriod{start: start}, &subscriber{}
	if delta, _ := period.next(start.Add(10*time.Second), sub, true, totalsOf(900_000_000, 1_000_000, 100)); delta.bytes != 900_000_000 {
		t.Fatalf("first period: %+v", delta)
	}
	for tick := 2; tick <= 3; tick++ {
		if _, ok := period.next(start.Add(time.Duration(tick)*10*time.Second), sub, false, unread(t)); ok {
			t.Fatal("a beacon while the connection is down")
		}
	}
	now := start.Add(40 * time.Second)
	delta, ok := period.next(now, sub, true, totalsOf(901_000_000, 1_001_000, 101))
	if !ok || delta.bytes != 1_000_000 || delta.packets != 1_000 || delta.lost != 1 {
		t.Fatalf("after the restart: %+v", delta)
	}
	if connected := now.Sub(delta.start); connected != 10*time.Second {
		t.Fatalf("connected %v: the time it was down is not reported", connected)
	}
}

// A new connection counts from 0, and the time without a subscriber is not connected time.
func TestBeaconPeriodOfANewConnection(t *testing.T) {
	start := time.Unix(1_000, 0)
	period := beaconPeriod{start: start}
	period.next(start.Add(10*time.Second), &subscriber{}, true, totalsOf(5_000_000, 5_000, 50))
	for tick := 2; tick <= 5; tick++ {
		if _, ok := period.next(start.Add(time.Duration(tick)*10*time.Second), nil, false, unread(t)); ok {
			t.Fatal("a beacon without a subscriber")
		}
	}
	now := start.Add(60 * time.Second)
	delta, ok := period.next(now, &subscriber{}, true, totalsOf(6_000_000, 6_000, 10))
	if !ok || delta.bytes != 6_000_000 || delta.packets != 6_000 || delta.lost != 10 {
		t.Fatalf("new connection: %+v", delta)
	}
	if connected := now.Sub(delta.start); connected != 10*time.Second {
		t.Fatalf("connected %v, want the last period only", connected)
	}
}

// RTP headers count, as in the Python SDK.
func TestReadTotals(t *testing.T) {
	totals := readTotals(webrtc.StatsReport{
		"audio": webrtc.InboundRTPStreamStats{BytesReceived: 1_000, HeaderBytesReceived: 120, PacketsReceived: 10, PacketsLost: 1, Jitter: 0.002},
		"video": webrtc.InboundRTPStreamStats{BytesReceived: 9_000, HeaderBytesReceived: 160, PacketsReceived: 8, PacketsLost: 2, Jitter: 0.001},
		"pair":  webrtc.ICECandidatePairStats{Nominated: true, CurrentRoundTripTime: 0.05},
	})
	if totals.bytes != 10_280 || totals.packets != 18 || totals.lost != 3 || totals.jitter != 0.002 || totals.roundTripMS == nil || *totals.roundTripMS != 50 {
		t.Fatalf("totals %+v", totals)
	}
}
