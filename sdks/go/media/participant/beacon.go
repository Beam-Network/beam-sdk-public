package participant

import (
	"context"
	"time"

	"github.com/pion/webrtc/v4"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
)

// receiveTotals are the receive statistics of one connection, from its start.
type receiveTotals struct {
	bytes         uint64
	packets, lost int64
	jitter        float64
	roundTripMS   *int64
}

func readTotals(report webrtc.StatsReport) receiveTotals {
	var totals receiveTotals
	for _, stat := range report {
		switch typed := stat.(type) {
		case webrtc.InboundRTPStreamStats:
			// The bytes of the RTP packets with their headers (not their retransmissions), as the Python SDK counts.
			totals.bytes += typed.BytesReceived + typed.HeaderBytesReceived
			totals.packets += int64(typed.PacketsReceived)
			totals.lost += int64(typed.PacketsLost)
			totals.jitter = max(totals.jitter, typed.Jitter)
		case webrtc.ICECandidatePairStats:
			if typed.Nominated && typed.CurrentRoundTripTime > 0 {
				value := int64(typed.CurrentRoundTripTime * 1000)
				totals.roundTripMS = &value
			}
		}
	}
	return totals
}

// beaconPeriod cuts a participant's connected time and receive statistics into beacon periods.
type beaconPeriod struct {
	start   time.Time
	counted *subscriber
	last    receiveTotals
}

// periodDelta is what one beacon reports.
type periodDelta struct {
	start         time.Time
	bytes         int64
	packets, lost int64
	totals        receiveTotals
}

// next ends a period at now. Without a connected subscriber (nil, or its connection is down) there is
// nothing to report and the next period starts now. A silent participant or one that only publishes is
// connected too: its beacon covers the period whatever it received.
func (period *beaconPeriod) next(now time.Time, sub *subscriber, connected bool, read func() receiveTotals) (periodDelta, bool) {
	if sub == nil || !connected {
		period.start = now
		return periodDelta{}, false
	}
	if period.counted != sub {
		// The statistics restart with each connection, not when one recovers (ICE restart).
		period.counted, period.last = sub, receiveTotals{}
	}
	totals := read()
	delta := periodDelta{start: period.start, packets: totals.packets - period.last.packets, lost: totals.lost - period.last.lost, totals: totals}
	if totals.bytes >= period.last.bytes {
		delta.bytes = int64(totals.bytes - period.last.bytes)
	}
	period.start, period.last = now, totals
	return delta, true
}

// beaconLoop sends one QoE beacon per beacon.interval_ms of the join response (spec 9.7):
// bytes and frames received, loss, jitter and RTT of the receive connection.
func (participant *Participant) beaconLoop() {
	var lastDecoded, lastDropped, lastDecrypt, lastKIDLimit, lastReplay, lastICE, lastReconnects int64
	beacons := beaconPeriod{start: time.Now()}
	for {
		participant.mu.Lock()
		interval := time.Duration(participant.join.Beacon.IntervalMS) * time.Millisecond
		participant.mu.Unlock()
		if interval < 5*time.Second {
			interval = 10 * time.Second
		}
		select {
		case <-participant.ctx.Done():
			return
		case <-time.After(interval):
		}
		participant.mu.Lock()
		sub, join, token := participant.sub, participant.join, participant.token
		participant.mu.Unlock()
		now := time.Now()
		connected := sub != nil && join.Beacon.URL != "" && sub.pc.ConnectionState() == webrtc.PeerConnectionStateConnected
		delta, ok := beacons.next(now, sub, connected, func() receiveTotals { return readTotals(sub.pc.GetStats()) })
		if !ok {
			continue
		}
		period := now.Sub(delta.start)
		beacon := media.QoEBeacon{SchemaVersion: media.QoESchema, SessionID: join.SessionID, NodeID: sub.node.NodeID,
			Transport: "rtc", PeriodStartMS: delta.start.UnixMilli(), PeriodEndMS: now.UnixMilli(),
			BytesReceived: delta.bytes, RTTMS: delta.totals.roundTripMS, Client: media.DefaultClient()}
		beacon.MediaMS = period.Milliseconds()
		if delta.bytes > 0 {
			bitrate := delta.bytes * 8 * 1000 / max(1, period.Milliseconds())
			beacon.BitrateBPS = &bitrate
		}
		if total := delta.packets + delta.lost; total > 0 && delta.lost >= 0 {
			ppm := delta.lost * 1_000_000 / total
			beacon.PacketLossPPM = &ppm
		}
		if jitter := delta.totals.jitter; jitter > 0 {
			value := int64(jitter * 1000)
			beacon.JitterMS = &value
		}
		decoded, dropped := participant.counters.framesDecoded.Load(), participant.counters.framesDropped.Load()
		decodedDelta, droppedDelta := decoded-lastDecoded, dropped-lastDropped
		beacon.FramesDecoded, beacon.FramesDropped = &decodedDelta, &droppedDelta
		lastDecoded, lastDropped = decoded, dropped
		reconnects := participant.reconnects.Load()
		beacon.EdgeSwitches = reconnects - lastReconnects
		lastReconnects = reconnects
		decrypt, ice := participant.counters.decryptFailed.Load(), participant.counters.iceFailed.Load()
		beacon.Errors = []media.QoEErrorCount{}
		if count := decrypt - lastDecrypt; count > 0 {
			beacon.Errors = append(beacon.Errors, media.QoEErrorCount{Code: "sframe_decrypt_failed", Count: count})
		}
		if count := participant.counters.kidLimit.Load(); count-lastKIDLimit > 0 {
			beacon.Errors = append(beacon.Errors, media.QoEErrorCount{Code: "sframe_kid_limit", Count: count - lastKIDLimit})
			lastKIDLimit = count
		}
		if count := participant.counters.replay.Load(); count-lastReplay > 0 {
			beacon.Errors = append(beacon.Errors, media.QoEErrorCount{Code: "sframe_replay", Count: count - lastReplay})
			lastReplay = count
		}
		if count := ice - lastICE; count > 0 {
			beacon.Errors = append(beacon.Errors, media.QoEErrorCount{Code: "ice_failed", Count: count})
		}
		lastDecrypt, lastICE = decrypt, ice
		ctx, cancel := context.WithTimeout(participant.ctx, 5*time.Second)
		if err := media.SendBeacon(ctx, participant.config.HTTPClient, join.Beacon.URL, token, beacon); err != nil {
			participant.log.Debug("participant: beacon failed", "error", err)
		}
		cancel()
	}
}
