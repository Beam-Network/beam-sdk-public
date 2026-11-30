package participant

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/rtp/codecs"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media/samplebuilder"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
)

// frameCounters feed the QoE beacons.
type frameCounters struct {
	framesDecoded  atomic.Int64
	framesDropped  atomic.Int64
	decryptFailed  atomic.Int64
	kidLimit       atomic.Int64
	replay         atomic.Int64
	iceFailed      atomic.Int64
	framesReceived atomic.Int64
}

// subscriber is the WHEP connection: receive slots and the beam.events.v1 channel (spec 8.5).
type subscriber struct {
	participant *Participant
	node        media.JoinEndpoint
	epoch       int64 // topology_epoch of the join it came from (S56 exclusions)
	token       string
	pc          *webrtc.PeerConnection
	events      *webrtc.DataChannel
	resource    string
	receipts    *connectionReceipts // nil: the node bound no grant
	welcomed    chan struct{}
	welcomeOnce sync.Once

	mu     sync.Mutex
	remote map[string]*webrtc.TrackRemote // mid -> track
	slots  map[string]*slotState
	lastPL map[string]time.Time
	closed bool
}

// slotState is what one receive slot needs for the track it carries now. Its decoders are
// used and closed under mu, so a close from another goroutine never frees a decoder in use.
type slotState struct {
	mu       sync.Mutex
	released bool
	trackID  string
	codec    string
	// sframe is the key manager's receiver for codec (spec 7.5): one per session key context and
	// codec, shared by every slot and kept across rotations and reconnects, so no replay window is
	// ever reopened.
	sframe *media.SFrameReceiver
	audio  AudioDecoder
	video  VideoDecoder
}

func (participant *Participant) openSubscriber(ctx context.Context, node media.JoinEndpoint, token string) (*subscriber, error) {
	participant.mu.Lock()
	join, api := participant.join, participant.api
	participant.mu.Unlock()
	ice, err := media.FetchICE(ctx, participant.config.HTTPClient, node.URL, join.SessionID, token)
	if err != nil {
		participant.log.Warn("participant: node ICE servers unavailable, STUN only", "node", node.NodeID, "error", err)
		if code := media.ErrorCode(err); len(code) > 6 && code[:6] == "token_" {
			return nil, err
		}
	}
	var stun []media.ICEServer
	if join.RTC != nil {
		stun = join.RTC.ICEServers
	}
	pc, meter, err := api.newPeerConnection(webrtc.Configuration{ICEServers: iceServers(stun, ice.ICEServers, participant.config.ICEServers)})
	if err != nil {
		return nil, err
	}
	sub := &subscriber{participant: participant, node: node, token: token, pc: pc, welcomed: make(chan struct{}),
		remote: map[string]*webrtc.TrackRemote{}, slots: map[string]*slotState{}, lastPL: map[string]time.Time{}}
	clock := &connectedClock{}
	ordered := true
	sub.events, err = pc.CreateDataChannel(media.EventsChannelLabel, &webrtc.DataChannelInit{Ordered: &ordered})
	if err != nil {
		_ = pc.Close()
		return nil, err
	}
	sub.events.OnMessage(func(message webrtc.DataChannelMessage) {
		if message.IsString {
			participant.handleEvent(sub, message.Data)
		}
	})
	sub.events.OnClose(func() {
		if sub.isCurrent() {
			participant.triggerReconnect("event channel closed", reconnectFailed)
		}
	})
	for index := 0; index < participant.config.AudioSlots; index++ {
		if _, err := pc.AddTransceiverFromKind(webrtc.RTPCodecTypeAudio, webrtc.RTPTransceiverInit{Direction: webrtc.RTPTransceiverDirectionRecvonly}); err != nil {
			_ = pc.Close()
			return nil, err
		}
	}
	for index := 0; index < participant.config.VideoSlots; index++ {
		if _, err := pc.AddTransceiverFromKind(webrtc.RTPCodecTypeVideo, webrtc.RTPTransceiverInit{Direction: webrtc.RTPTransceiverDirectionRecvonly}); err != nil {
			_ = pc.Close()
			return nil, err
		}
	}
	pc.OnTrack(func(track *webrtc.TrackRemote, receiver *webrtc.RTPReceiver) {
		mid := ""
		for _, transceiver := range pc.GetTransceivers() {
			if transceiver.Receiver() == receiver {
				mid = transceiver.Mid()
			}
		}
		sub.mu.Lock()
		sub.remote[mid] = track
		sub.mu.Unlock()
		go sub.readLoop(track, receiver, mid)
	})
	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		// Pion calls this on goroutines of their own: the state now, not the one of a late call.
		clock.set(pc.ConnectionState() == webrtc.PeerConnectionStateConnected, time.Now())
		if state == webrtc.PeerConnectionStateFailed && sub.isCurrent() {
			participant.counters.iceFailed.Add(1)
			participant.triggerReconnect("ice failed", reconnectICEFailed)
		}
	})
	offer, err := pc.CreateOffer(nil)
	if err != nil {
		_ = pc.Close()
		return nil, err
	}
	gathered := webrtc.GatheringCompletePromise(pc)
	if err := pc.SetLocalDescription(offer); err != nil {
		_ = pc.Close()
		return nil, err
	}
	select {
	case <-gathered:
	case <-ctx.Done():
		_ = pc.Close()
		return nil, ctx.Err()
	}
	grant := participant.receiptKey.grantOf(join, token)
	answer, err := postSDP(ctx, participant.config.HTTPClient, node.URL, token, pc.LocalDescription().SDP, nil, grant)
	if err != nil {
		_ = pc.Close()
		return nil, err
	}
	sub.resource = answer.resource
	sub.receipts = participant.bindReceipts(grant, node, answer.connection, answer.resource, token, clock, &meter.received, true)
	if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: answer.sdp}); err != nil {
		sub.close(true)
		return nil, err
	}
	return sub, nil
}

func (sub *subscriber) isCurrent() bool {
	sub.participant.mu.Lock()
	defer sub.participant.mu.Unlock()
	return sub.participant.sub == sub
}

func (sub *subscriber) markWelcomed() {
	sub.welcomeOnce.Do(func() { close(sub.welcomed) })
}

func (sub *subscriber) close(deleteRemote bool) {
	sub.mu.Lock()
	if sub.closed {
		sub.mu.Unlock()
		return
	}
	sub.closed = true
	slots := sub.slots
	sub.slots = map[string]*slotState{}
	sub.mu.Unlock()
	sub.receipts.close()
	if deleteRemote {
		deleteResource(sub.participant.config.HTTPClient, sub.resource, sub.token)
	}
	_ = sub.pc.Close()
	// The SFrame receivers belong to the session's key manager and outlive this connection.
	for _, slot := range slots {
		slot.release()
	}
}

func (slot *slotState) release() {
	slot.mu.Lock()
	defer slot.mu.Unlock()
	if slot.released {
		return
	}
	slot.released = true
	if slot.audio != nil {
		_ = slot.audio.Close()
	}
	if slot.video != nil {
		_ = slot.video.Close()
	}
}

// requestKeyframe sends a PLI for the track on a slot, at most once per second.
func (sub *subscriber) requestKeyframe(mid string) {
	sub.mu.Lock()
	track := sub.remote[mid]
	last := sub.lastPL[mid]
	if track == nil || track.Kind() != webrtc.RTPCodecTypeVideo || time.Since(last) < time.Second {
		sub.mu.Unlock()
		return
	}
	sub.lastPL[mid] = time.Now()
	sub.mu.Unlock()
	_ = sub.pc.WriteRTCP([]rtcp.Packet{&rtcp.PictureLossIndication{MediaSSRC: uint32(track.SSRC())}})
}

func depacketizer(codec string) rtp.Depacketizer {
	switch codec {
	case "vp8":
		return &codecs.VP8Packet{}
	case "vp9":
		return &codecs.VP9Packet{}
	case "h264":
		return &codecs.H264Packet{}
	case "av1":
		return &codecs.AV1Depacketizer{}
	}
	return nil
}

func headerExtensionID(receiver *webrtc.RTPReceiver, uri string) uint8 {
	for _, ext := range receiver.GetParameters().HeaderExtensions {
		if ext.URI == uri {
			return uint8(ext.ID)
		}
	}
	return 0
}

// readLoop turns the RTP of one receive slot into frames.
func (sub *subscriber) readLoop(track *webrtc.TrackRemote, receiver *webrtc.RTPReceiver, mid string) {
	codec := codecName(track.Codec().MimeType)
	var builder *samplebuilder.SampleBuilder
	if track.Kind() == webrtc.RTPCodecTypeVideo {
		unpack := depacketizer(codec)
		if unpack == nil {
			sub.participant.log.Warn("participant: unsupported video codec", "codec", codec)
			return
		}
		builder = samplebuilder.New(256, unpack, track.Codec().ClockRate, samplebuilder.WithMaxTimeDelay(time.Second))
	}
	levelID := headerExtensionID(receiver, extAudioLevel)
	for {
		packet, _, err := track.ReadRTP()
		if err != nil {
			return
		}
		if builder == nil {
			level := -1
			if levelID != 0 {
				if ext := packet.GetExtension(levelID); len(ext) > 0 {
					level = int(ext[0] & 0x7f)
				}
			}
			if len(packet.Payload) > 0 {
				sub.deliver(mid, codec, packet.Payload, false, packet.Timestamp, level)
			}
			continue
		}
		builder.Push(packet)
		for sample := builder.Pop(); sample != nil; sample = builder.Pop() {
			if len(sample.Data) == 0 {
				continue
			}
			if sample.PrevDroppedPackets > 0 {
				sub.participant.counters.framesDropped.Add(1)
				sub.requestKeyframe(mid)
			}
			sub.deliver(mid, codec, sample.Data, false, sample.PacketTimestamp, -1)
		}
	}
}

func isKeyframe(codec string, frame []byte) bool {
	switch codec {
	case "vp8":
		return len(frame) > 0 && frame[0]&0x01 == 0
	}
	return false
}

// deliver decrypts a frame (e2ee), hands it to OnEncodedFrame and decodes it when asked.
func (sub *subscriber) deliver(mid, codec string, frame []byte, _ bool, timestamp uint32, level int) {
	participant := sub.participant
	participant.counters.framesReceived.Add(1)
	info, ok := participant.state.slot(mid)
	if !ok {
		return
	}
	participant.mu.Lock()
	keys := participant.keys
	participant.mu.Unlock()
	sub.mu.Lock()
	if sub.closed {
		sub.mu.Unlock()
		return
	}
	slot := sub.slots[mid]
	if slot == nil || slot.trackID != info.Track.TrackID || slot.codec != codec {
		if slot != nil {
			slot.release()
		}
		slot = &slotState{trackID: info.Track.TrackID, codec: codec}
		if keys != nil {
			slot.sframe = keys.receiver(codec) // nil for a codec beam-sframe-v1 does not allow
		}
		sub.slots[mid] = slot
	}
	sub.mu.Unlock()
	if keys != nil {
		if slot.sframe == nil {
			return // e2ee sessions carry Opus and VP8 only (spec 7.4)
		}
		plain, _, _, err := slot.sframe.Unprotect(frame)
		if err != nil {
			if errors.Is(err, media.ErrSFrameKIDLimit) {
				participant.counters.kidLimit.Add(1) // spec 7.5, 9.7: sframe_kid_limit
				return
			}
			if errors.Is(err, media.ErrSFrameReplay) {
				// A frame seen already (the session's receivers outlive connections, so the overlap
				// of an old and a new connection during a reconnect delivers some frames twice):
				// counted on its own, never as a decrypt failure.
				participant.counters.replay.Add(1)
				return
			}
			participant.counters.decryptFailed.Add(1)
			if errors.Is(err, media.ErrSFrameNoKey) {
				keys.poke()
			}
			return // spec 7.5: other failures discard the frame silently
		}
		frame = plain
	}
	now := time.Now()
	handlers := participant.config.Handlers
	keyframe := isKeyframe(codec, frame)
	if handlers.OnEncodedFrame != nil {
		handlers.OnEncodedFrame(EncodedFrame{TrackInfo: info, Codec: codec, Data: frame, Keyframe: keyframe,
			RTPTimestamp: timestamp, ReceivedAt: now, AudioLevel: level})
	}
	if codec == "opus" && handlers.OnAudioFrame != nil && boolValue(participant.config.DecodeAudio, true) {
		pcm, sampleRate, channels, ok := slot.decodeAudio(participant, frame)
		if ok {
			participant.counters.framesDecoded.Add(1)
			handlers.OnAudioFrame(AudioFrame{TrackInfo: info, Samples: pcm, SampleRate: sampleRate, Channels: channels,
				RTPTimestamp: timestamp, ReceivedAt: now})
		}
		return
	}
	if info.Track.Kind == "video" && handlers.OnVideoFrame != nil && boolValue(participant.config.DecodeVideo, true) {
		image, created, err := slot.decodeVideo(participant, codec, frame)
		if created && !keyframe {
			sub.requestKeyframe(mid)
		}
		if err != nil {
			participant.counters.framesDropped.Add(1)
			sub.requestKeyframe(mid)
			return
		}
		if image != nil {
			participant.counters.framesDecoded.Add(1)
			handlers.OnVideoFrame(VideoFrame{TrackInfo: info, Image: image, RTPTimestamp: timestamp, ReceivedAt: now})
		}
	}
}

// decodeAudio decodes one Opus frame with the slot's decoder (created on first use).
func (slot *slotState) decodeAudio(participant *Participant, frame []byte) ([]int16, int, int, bool) {
	slot.mu.Lock()
	defer slot.mu.Unlock()
	if slot.released {
		return nil, 0, 0, false
	}
	if slot.audio == nil {
		if participant.config.Codecs.NewAudioDecoder == nil {
			return nil, 0, 0, false
		}
		decoder, err := participant.config.Codecs.NewAudioDecoder(2)
		if err != nil {
			participant.log.Warn("participant: audio decoder", "error", err)
			return nil, 0, 0, false
		}
		slot.audio = decoder
	}
	pcm, err := slot.audio.Decode(frame)
	if err != nil || len(pcm) == 0 {
		return nil, 0, 0, false
	}
	return pcm, slot.audio.SampleRate(), slot.audio.Channels(), true
}

// decodeVideo decodes one frame; created reports a decoder made for this frame.
func (slot *slotState) decodeVideo(participant *Participant, codec string, frame []byte) (*I420Frame, bool, error) {
	slot.mu.Lock()
	defer slot.mu.Unlock()
	if slot.released {
		return nil, false, nil
	}
	created := false
	if slot.video == nil {
		if participant.config.Codecs.NewVideoDecoder == nil {
			return nil, false, nil
		}
		decoder, err := participant.config.Codecs.NewVideoDecoder(codec)
		if err != nil {
			return nil, false, nil
		}
		slot.video, created = decoder, true
	}
	image, err := slot.video.Decode(frame)
	return image, created, err
}
