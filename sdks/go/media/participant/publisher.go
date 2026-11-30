package participant

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
	pionmedia "github.com/pion/webrtc/v4/pkg/media"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
)

// ErrNoSendKey is returned by writes in an e2ee session before a key epoch is usable.
var ErrNoSendKey = errors.New("participant: no SFrame key to send with yet")

// AudioOptions configures a published audio track.
type AudioOptions struct {
	// Source is microphone (default), screen_audio, custom or music (S64: the WHIP offer then
	// asks for stereo Opus without DTX).
	Source string
	// SampleRate and Channels of the PCM given to WritePCM (default 48,000 Hz mono).
	SampleRate, Channels int
	// Encoder tunes the encoder of WritePCM (Codecs.NewAudioEncoderWithOptions); nil keeps
	// Codecs.NewAudioEncoder. Music: MusicEncoderOptions with Channels 2.
	Encoder *AudioEncoderOptions
}

// VideoOptions configures a published video track.
type VideoOptions struct {
	// Source is camera (default), screen or custom.
	Source string
	// Layers are simulcast RIDs, lowest first (e2ee sessions: "q", "h", "f", spec 8.5); empty
	// publishes one layer.
	Layers []string
	// Encoder is used by WriteI420 (raw video); the full size is the last layer's.
	Encoder VideoEncoderSettings
}

// PublishOptions is one WHIP resource: a group of tracks (camera and microphone, or screen
// and screen audio, or a custom track), spec 8.5.
type PublishOptions struct {
	Audio *AudioOptions
	Video *VideoOptions
}

// Publication is a published group of tracks. It survives reconnects: the same tracks are
// published again on the new origin.
type Publication struct {
	participant *Participant
	Audio       *AudioTrack
	Video       *VideoTrack

	mu         sync.Mutex
	pc         *webrtc.PeerConnection
	resource   string
	token      string
	node       media.JoinEndpoint
	epoch      int64               // topology_epoch of the join node came from (S56 exclusions)
	receipts   *connectionReceipts // nil: the node bound no grant
	closed     bool
	failure    error
	recovering atomic.Bool
}

// Err is why the publication ended on its own (nil while it runs or after Close).
func (publication *Publication) Err() error {
	publication.mu.Lock()
	defer publication.mu.Unlock()
	return publication.failure
}

// AudioTrack is an outbound Opus track.
type AudioTrack struct {
	publication *Publication
	source      string
	local       *webrtc.TrackLocalStaticRTP
	sframe      *media.SFrameSender
	levelID     atomic.Uint32
	sampleRate  int
	channels    int
	options     *AudioEncoderOptions

	mu        sync.Mutex
	sequence  uint16
	timestamp uint32
	encoder   AudioEncoder
	pending   []int16
}

// VideoTrack is an outbound VP8 track with one or more simulcast layers.
type VideoTrack struct {
	publication *Publication
	source      string
	rids        []string
	layers      map[string]*webrtc.TrackLocalStaticSample
	sframe      *media.SFrameSender
	settings    VideoEncoderSettings
	wantKey     atomic.Bool
	onKeyframe  atomic.Value // func(rid string)

	mu       sync.Mutex
	encoders map[string]VideoEncoder
}

func random16() uint16 {
	var buffer [2]byte
	_, _ = rand.Read(buffer[:])
	return binary.BigEndian.Uint16(buffer[:])
}

func random32() uint32 {
	var buffer [4]byte
	_, _ = rand.Read(buffer[:])
	return binary.BigEndian.Uint32(buffer[:])
}

// Publish opens a WHIP resource for a group of tracks. The token must have the publish (or
// admin) role: a promoted stage listener gets a new publish token for the same identity from
// the backend, which the TokenSource then returns (spec 8.5).
func (participant *Participant) Publish(ctx context.Context, options PublishOptions) (*Publication, error) {
	if participant.closed.Load() {
		return nil, ErrClosed
	}
	if options.Audio == nil && options.Video == nil {
		return nil, errors.New("participant: publish at least one track")
	}
	participant.mu.Lock()
	keys := participant.keys
	participant.mu.Unlock()
	publication := &Publication{participant: participant}
	if options.Audio != nil {
		track, err := newAudioTrack(publication, *options.Audio, keys)
		if err != nil {
			return nil, err
		}
		publication.Audio = track
	}
	if options.Video != nil {
		track, err := newVideoTrack(publication, *options.Video, keys)
		if err != nil {
			return nil, err
		}
		publication.Video = track
	}
	if err := publication.connect(ctx, false); err != nil {
		return nil, err
	}
	participant.mu.Lock()
	participant.publications = append(participant.publications, publication)
	participant.mu.Unlock()
	return publication, nil
}

func newAudioTrack(publication *Publication, options AudioOptions, keys *keyManager) (*AudioTrack, error) {
	if options.Source == "" {
		options.Source = "microphone"
	}
	if options.SampleRate == 0 {
		options.SampleRate = 48000
	}
	if options.Channels == 0 {
		options.Channels = 1
	}
	local, err := webrtc.NewTrackLocalStaticRTP(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2},
		"audio-"+options.Source, "beam-"+options.Source)
	if err != nil {
		return nil, err
	}
	if options.Encoder != nil {
		resolved, err := options.Encoder.Resolve(options.Channels)
		if err != nil {
			return nil, err
		}
		options.Encoder = &resolved
	}
	track := &AudioTrack{publication: publication, source: options.Source, local: local, sampleRate: options.SampleRate,
		channels: options.Channels, options: options.Encoder, sequence: random16(), timestamp: random32()}
	if keys != nil {
		if track.sframe, err = keys.newSender(media.SFrameCodecOpus, options.Source); err != nil {
			return nil, err
		}
	}
	return track, nil
}

func newVideoTrack(publication *Publication, options VideoOptions, keys *keyManager) (*VideoTrack, error) {
	if options.Source == "" {
		options.Source = "camera"
	}
	rids := options.Layers
	if len(rids) == 0 {
		rids = []string{""}
	}
	track := &VideoTrack{publication: publication, source: options.Source, rids: rids,
		layers: map[string]*webrtc.TrackLocalStaticSample{}, settings: options.Encoder, encoders: map[string]VideoEncoder{}}
	for _, rid := range rids {
		var opts []func(*webrtc.TrackLocalStaticRTP)
		if rid != "" {
			opts = append(opts, webrtc.WithRTPStreamID(rid))
		}
		local, err := webrtc.NewTrackLocalStaticSample(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000},
			"video-"+options.Source, "beam-"+options.Source, opts...)
		if err != nil {
			return nil, err
		}
		track.layers[rid] = local
	}
	if keys != nil {
		var err error
		if track.sframe, err = keys.newSender(media.SFrameCodecVP8, options.Source); err != nil {
			return nil, err
		}
	}
	return track, nil
}

// publishTarget is where a publication goes, with what.
type publishTarget struct {
	endpoint media.JoinEndpoint
	epoch    int64
	token    string
	grant    *receiptGrant
}

// publishTarget returns a WHIP endpoint and the token to use, re-joining when the current
// join gives no publish endpoint (for example after a stage promotion) or when rejoin is set
// (recovery: the join leaves out the nodes that failed).
func (participant *Participant) publishTarget(ctx context.Context, rejoin bool) (publishTarget, error) {
	tokenCtx, cancel := context.WithTimeout(ctx, participant.config.ConnectTimeout)
	token, err := participant.config.Token(tokenCtx)
	cancel()
	if err != nil {
		return publishTarget{}, err
	}
	participant.mu.Lock()
	join, current := participant.join, participant.token
	participant.mu.Unlock()
	if rejoin || token != current || join.RTC == nil || len(join.RTC.Publish) == 0 {
		// Same wait as the first join: a re-placed origin answers topology_pending for a while.
		token, join, err = participant.joinDirectory(ctx)
		if err != nil {
			return publishTarget{}, err
		}
		participant.observeEpoch(join.TopologyEpoch)
	}
	if !media.RoleIncludes(join.Role, media.RolePublish) {
		return publishTarget{}, &media.RequestError{Status: http.StatusForbidden, Code: "token_role_forbidden"}
	}
	if join.RTC == nil || len(join.RTC.Publish) == 0 {
		return publishTarget{}, errors.New("participant: the join response has no publish endpoint")
	}
	return publishTarget{endpoint: join.RTC.Publish[0], epoch: join.TopologyEpoch, token: token, grant: participant.receiptKey.grantOf(join, token)}, nil
}

// publishAPI is the Pion API of a WHIP resource: media.OpusFmtpFor its audio source, voice or
// music (stereo, no DTX, S64).
func (participant *Participant) publishAPI(music bool) (*mediaAPI, error) {
	participant.mu.Lock()
	defer participant.mu.Unlock()
	target, fmtp := &participant.voiceAPI, media.OpusFmtpVoice
	if music {
		target, fmtp = &participant.musicAPI, media.OpusFmtpMusic
	}
	if *target == nil {
		api, err := newAPI(participant.e2ee, fmtp)
		if err != nil {
			return nil, err
		}
		*target = api
	}
	return *target, nil
}

// connect opens the WHIP peer connection of the publication (rejoin: a new join first).
func (publication *Publication) connect(ctx context.Context, rejoin bool) error {
	participant := publication.participant
	// The join (with its topology_pending wait) is bounded by JoinMaxWait, the connection after
	// it by ConnectTimeout.
	target, err := participant.publishTarget(ctx, rejoin)
	if err != nil {
		return err
	}
	endpoint, epoch, token := target.endpoint, target.epoch, target.token
	ctx, cancel := context.WithTimeout(ctx, participant.config.ConnectTimeout)
	defer cancel()
	api, err := participant.publishAPI(publication.Audio != nil && publication.Audio.source == media.TrackSourceMusic)
	if err != nil {
		return err
	}
	participant.mu.Lock()
	join := participant.join
	participant.mu.Unlock()
	ice, err := media.FetchICE(ctx, participant.config.HTTPClient, endpoint.URL, join.SessionID, token)
	if err != nil {
		participant.log.Warn("participant: publish node ICE servers unavailable, STUN only", "error", err)
	}
	var stun []media.ICEServer
	if join.RTC != nil {
		stun = join.RTC.ICEServers
	}
	pc, meter, err := api.newPeerConnection(webrtc.Configuration{ICEServers: iceServers(stun, ice.ICEServers, participant.config.ICEServers)})
	if err != nil {
		return err
	}
	clock := &connectedClock{}
	sendonly := webrtc.RTPTransceiverInit{Direction: webrtc.RTPTransceiverDirectionSendonly}
	var sources []string
	var audioSender *webrtc.RTPSender
	var audio, video *webrtc.RTPTransceiver
	if publication.Audio != nil {
		if audio, err = pc.AddTransceiverFromTrack(publication.Audio.local, sendonly); err != nil {
			_ = pc.Close()
			return err
		}
		audioSender = audio.Sender()
		go drainRTCP(audioSender, nil)
	}
	if publication.Video != nil {
		first := publication.Video.layers[publication.Video.rids[0]]
		if video, err = pc.AddTransceiverFromTrack(first, sendonly); err != nil {
			_ = pc.Close()
			return err
		}
		for _, rid := range publication.Video.rids[1:] {
			if err := video.Sender().AddEncoding(publication.Video.layers[rid]); err != nil {
				_ = pc.Close()
				return err
			}
		}
		go drainRTCP(video.Sender(), publication.Video.keyframeRequested)
	}
	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		clock.set(pc.ConnectionState() == webrtc.PeerConnectionStateConnected, time.Now())
		publication.mu.Lock()
		current := publication.pc == pc && !publication.closed
		publication.mu.Unlock()
		if state == webrtc.PeerConnectionStateFailed && current {
			participant.counters.iceFailed.Add(1)
			go publication.recover()
		}
	})
	offer, err := pc.CreateOffer(nil)
	if err != nil {
		_ = pc.Close()
		return err
	}
	gathered := webrtc.GatheringCompletePromise(pc)
	if err := pc.SetLocalDescription(offer); err != nil {
		_ = pc.Close()
		return err
	}
	select {
	case <-gathered:
	case <-ctx.Done():
		_ = pc.Close()
		return ctx.Err()
	}
	if audio != nil {
		sources = append(sources, audio.Mid()+"="+publication.Audio.source)
	}
	if video != nil {
		sources = append(sources, video.Mid()+"="+publication.Video.source)
	}
	header := http.Header{media.TrackSourcesHeader: {strings.Join(sources, ",")}}
	answer, err := postSDP(ctx, participant.config.HTTPClient, endpoint.URL, token, pc.LocalDescription().SDP, header, target.grant)
	if err != nil {
		_ = pc.Close()
		return err
	}
	resource := answer.resource
	if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: answer.sdp}); err != nil {
		_ = pc.Close()
		deleteResource(participant.config.HTTPClient, resource, token)
		return err
	}
	if audioSender != nil {
		for _, ext := range audioSender.GetParameters().HeaderExtensions {
			if ext.URI == extAudioLevel {
				publication.Audio.levelID.Store(uint32(ext.ID))
			}
		}
	}
	receipts := participant.bindReceipts(target.grant, endpoint, answer.connection, resource, token, clock, &meter.sent, false)
	publication.mu.Lock()
	old, oldResource, oldToken := publication.pc, publication.resource, publication.token
	oldReceipts := publication.receipts
	publication.receipts = receipts
	publication.pc, publication.resource, publication.token, publication.node, publication.epoch = pc, resource, token, endpoint, epoch
	publication.mu.Unlock()
	oldReceipts.close()
	if old != nil {
		_ = old.Close()
		deleteResource(participant.config.HTTPClient, oldResource, oldToken)
	}
	if publication.Video != nil {
		publication.Video.wantKey.Store(true)
	}
	return nil
}

func drainRTCP(sender *webrtc.RTPSender, onKeyframe func(ssrc uint32)) {
	for {
		packets, _, err := sender.ReadRTCP()
		if err != nil {
			return
		}
		if onKeyframe == nil {
			continue
		}
		for _, packet := range packets {
			switch typed := packet.(type) {
			case *rtcp.PictureLossIndication:
				onKeyframe(typed.MediaSSRC)
			case *rtcp.FullIntraRequest:
				onKeyframe(typed.MediaSSRC)
			}
		}
	}
}

// recover handles a failed publish connection (spec 8.6): one ICE restart with the same token
// on the WHIP resource, recovered only once connected again; else the failed node is excluded
// and the same tracks are published again through a new join (other nodes first). When that
// fails too, the publication is closed and OnPublicationFailed fires. The tracks keep their
// SFrame encryptors and counters.
func (publication *Publication) recover() {
	if !publication.recovering.CompareAndSwap(false, true) {
		return
	}
	defer publication.recovering.Store(false)
	participant := publication.participant
	publication.mu.Lock()
	pc, resource, token, node, epoch, closed := publication.pc, publication.resource, publication.token, publication.node, publication.epoch,
		publication.closed
	publication.mu.Unlock()
	if closed || pc == nil {
		return
	}
	if !boolValue(participant.config.AutoReconnect, true) {
		publication.fail(errors.New("participant: publish connection failed"))
		return
	}
	err := restartAndWait(participant.ctx, participant.config.ConnectTimeout, participant.config.HTTPClient, pc, resource, token)
	if err == nil {
		participant.log.Info("participant: publish ICE restarted", "node", node.NodeID)
		return
	}
	participant.log.Warn("participant: publish ICE restart failed, publishing again", "node", node.NodeID, "error", err)
	if !participant.servesEvents(node.NodeID, epoch) {
		participant.excludeNode(node.NodeID, epoch)
	}
	publication.reopen(err)
}

// republish opens a publication its node closed for its receipts (spec 11.7) again: no ICE restart (the
// resource is gone), and the node, which answered, is not excluded.
func (publication *Publication) republish() {
	if !publication.recovering.CompareAndSwap(false, true) {
		return
	}
	defer publication.recovering.Store(false)
	if !boolValue(publication.participant.config.AutoReconnect, true) {
		publication.fail(errors.New("participant: publication closed for its receipts"))
		return
	}
	publication.reopen(nil)
}

// reopen publishes the same tracks through a new join, backing off, and fails the publication at last.
func (publication *Publication) reopen(err error) {
	participant := publication.participant
	backoff := 500 * time.Millisecond
	for attempt := 0; attempt < 9; attempt++ {
		publication.mu.Lock()
		closed := publication.closed
		publication.mu.Unlock()
		if closed || participant.closed.Load() {
			return
		}
		if err = publication.connect(participant.ctx, true); err == nil {
			return
		}
		participant.log.Warn("participant: republish failed", "attempt", attempt+1, "error", err)
		select {
		case <-participant.ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff < 10*time.Second {
			backoff *= 2
		}
	}
	publication.fail(fmt.Errorf("participant: publication not recovered: %w", err))
}

// fail closes a publication that could not be recovered and reports it.
func (publication *Publication) fail(err error) {
	publication.mu.Lock()
	if publication.closed {
		publication.mu.Unlock()
		return
	}
	publication.failure = err
	publication.mu.Unlock()
	participant := publication.participant
	participant.log.Error("participant: publication failed", "error", err)
	publication.close(false)
	participant.mu.Lock()
	for index, candidate := range participant.publications {
		if candidate == publication {
			participant.publications = append(participant.publications[:index], participant.publications[index+1:]...)
			break
		}
	}
	participant.mu.Unlock()
	if handler := participant.config.Handlers.OnPublicationFailed; handler != nil {
		handler(publication, err)
	}
}

// Close unpublishes the group (WHIP DELETE).
func (publication *Publication) Close() error {
	publication.mu.Lock()
	receipts := publication.receipts
	publication.mu.Unlock()
	receipts.finish()
	publication.close(true)
	participant := publication.participant
	participant.mu.Lock()
	for index, candidate := range participant.publications {
		if candidate == publication {
			participant.publications = append(participant.publications[:index], participant.publications[index+1:]...)
			break
		}
	}
	participant.mu.Unlock()
	return nil
}

func (publication *Publication) close(deleteRemote bool) {
	publication.mu.Lock()
	if publication.closed {
		publication.mu.Unlock()
		return
	}
	publication.closed = true
	pc, resource, token := publication.pc, publication.resource, publication.token
	receipts := publication.receipts
	publication.mu.Unlock()
	receipts.close()
	if pc != nil {
		_ = pc.Close()
	}
	if deleteRemote {
		deleteResource(publication.participant.config.HTTPClient, resource, token)
	}
	if publication.Audio != nil {
		publication.Audio.mu.Lock()
		if publication.Audio.encoder != nil {
			_ = publication.Audio.encoder.Close()
		}
		publication.Audio.mu.Unlock()
	}
	if publication.Video != nil {
		publication.Video.mu.Lock()
		for _, encoder := range publication.Video.encoders {
			_ = encoder.Close()
		}
		publication.Video.mu.Unlock()
	}
}

func (publication *Publication) sendKey() (uint64, []byte, error) {
	participant := publication.participant
	participant.mu.Lock()
	keys := participant.keys
	participant.mu.Unlock()
	if keys == nil {
		return 0, nil, nil
	}
	epoch, key, ok := keys.sendKey()
	if !ok {
		return 0, nil, ErrNoSendKey
	}
	return epoch, key, nil
}

// ---- audio ----

// WriteOpus sends one encoded Opus frame of duration; level is its RFC 6464 audio level
// (0 loudest … 127 silence) or -1. In e2ee sessions the frame is SFrame-protected first.
func (track *AudioTrack) WriteOpus(frame []byte, duration time.Duration, level int) error {
	if len(frame) == 0 {
		return errors.New("participant: empty Opus frame")
	}
	if track.sframe != nil {
		epoch, key, err := track.publication.sendKey()
		if err != nil {
			return err
		}
		if frame, err = track.sframe.Protect(epoch, key, frame); err != nil {
			return err
		}
	}
	track.mu.Lock()
	packet := &rtp.Packet{Header: rtp.Header{Version: 2, SequenceNumber: track.sequence, Timestamp: track.timestamp}, Payload: frame}
	track.sequence++
	track.timestamp += uint32(duration * 48000 / time.Second)
	track.mu.Unlock()
	if id := track.levelID.Load(); id != 0 && level >= 0 {
		_ = packet.Header.SetExtension(uint8(id), []byte{byte(level) & 0x7f})
	}
	return track.local.WriteRTP(packet)
}

// SkipTime advances the RTP timestamp by a pause in sending (the track sent nothing for
// gap), so receivers keep real time after silence that was not sent; PCM waiting for a full
// encoder frame is dropped.
func (track *AudioTrack) SkipTime(gap time.Duration) {
	if gap <= 0 {
		return
	}
	track.mu.Lock()
	track.timestamp += uint32(gap * 48000 / time.Second)
	track.pending = nil
	track.mu.Unlock()
}

// WritePCM sends interleaved 16-bit PCM at the track's sample rate and channels; it is
// buffered into encoder frames (20 ms), encoded with Config.Codecs and sent.
func (track *AudioTrack) WritePCM(samples []int16) error {
	track.mu.Lock()
	if track.encoder == nil {
		codecs := track.publication.participant.config.Codecs
		var encoder AudioEncoder
		var err error
		switch {
		case track.options != nil && codecs.NewAudioEncoderWithOptions != nil:
			encoder, err = codecs.NewAudioEncoderWithOptions(track.sampleRate, track.channels, *track.options)
		case track.options == nil && codecs.NewAudioEncoder != nil:
			encoder, err = codecs.NewAudioEncoder(track.sampleRate, track.channels)
		default:
			track.mu.Unlock()
			return ErrNoCodec
		}
		if err != nil {
			track.mu.Unlock()
			return err
		}
		track.encoder = encoder
	}
	encoder := track.encoder
	track.pending = append(track.pending, samples...)
	size := encoder.FrameSamples() * encoder.Channels()
	var frames [][]int16
	for len(track.pending) >= size {
		frames = append(frames, append([]int16{}, track.pending[:size]...))
		track.pending = track.pending[size:]
	}
	track.mu.Unlock()
	duration := time.Duration(encoder.FrameSamples()) * time.Second / time.Duration(encoder.SampleRate())
	for _, pcm := range frames {
		encoded, err := encoder.Encode(pcm)
		if err != nil {
			return err
		}
		if err := track.WriteOpus(encoded, duration, AudioLevel(pcm)); err != nil {
			return err
		}
	}
	return nil
}

// AudioLevel is the RFC 6464 level of PCM: -dBov of its RMS, 0 (loudest) to 127 (silence).
func AudioLevel(pcm []int16) int {
	if len(pcm) == 0 {
		return 127
	}
	var sum float64
	for _, sample := range pcm {
		value := float64(sample) / 32768
		sum += value * value
	}
	rms := math.Sqrt(sum / float64(len(pcm)))
	if rms <= 0 {
		return 127
	}
	level := int(math.Round(-20 * math.Log10(rms)))
	return max(0, min(127, level))
}

// ---- video ----

// OnKeyframeRequest registers a callback for PLI/FIR from the node (rid of the layer, "" for
// a single layer); encoded publishers must send a key frame next.
func (track *VideoTrack) OnKeyframeRequest(handler func(rid string)) {
	track.onKeyframe.Store(handler)
}

func (track *VideoTrack) keyframeRequested(ssrc uint32) {
	track.wantKey.Store(true)
	handler, _ := track.onKeyframe.Load().(func(string))
	if handler == nil {
		return
	}
	rid := ""
	track.publication.mu.Lock()
	pc := track.publication.pc
	track.publication.mu.Unlock()
	if pc != nil {
		for _, transceiver := range pc.GetTransceivers() {
			if sender := transceiver.Sender(); sender != nil {
				for _, encoding := range sender.GetParameters().Encodings {
					if uint32(encoding.SSRC) == ssrc {
						rid = encoding.RID
					}
				}
			}
		}
	}
	handler(rid)
}

// Layers are the simulcast RIDs of the track ("" for a single layer).
func (track *VideoTrack) Layers() []string { return append([]string{}, track.rids...) }

// WriteVP8 sends one encoded VP8 frame on a layer ("" for a single-layer track).
func (track *VideoTrack) WriteVP8(rid string, frame []byte, duration time.Duration) error {
	layer, ok := track.layers[rid]
	if !ok {
		return fmt.Errorf("participant: no layer %q", rid)
	}
	if track.sframe != nil {
		epoch, key, err := track.publication.sendKey()
		if err != nil {
			return err
		}
		if frame, err = track.sframe.Protect(epoch, key, frame); err != nil {
			return err
		}
	}
	return layer.WriteSample(pionmedia.Sample{Data: frame, Duration: duration})
}

// WriteI420 encodes a picture with Config.Codecs and sends it on every layer (lower layers
// are downscaled by 2 per layer, as browsers do for q/h/f).
func (track *VideoTrack) WriteI420(frame *I420Frame, duration time.Duration) error {
	factory := track.publication.participant.config.Codecs.NewVideoEncoder
	if factory == nil {
		return ErrNoCodec
	}
	forceKey := track.wantKey.Swap(false)
	for index, rid := range track.rids {
		scale := 1 << (len(track.rids) - 1 - index)
		picture := frame
		if scale > 1 {
			picture = downscaleI420(frame, scale)
		}
		track.mu.Lock()
		encoder := track.encoders[rid]
		if encoder == nil {
			settings := track.settings
			settings.Width, settings.Height = picture.Width, picture.Height
			if settings.FPS == 0 {
				settings.FPS = 30
			}
			if settings.BitrateBPS == 0 {
				settings.BitrateBPS = 1_500_000
			}
			settings.BitrateBPS /= scale * scale
			var err error
			if encoder, err = factory(settings); err != nil {
				track.mu.Unlock()
				return err
			}
			track.encoders[rid] = encoder
		}
		track.mu.Unlock()
		data, _, err := encoder.Encode(picture, forceKey)
		if err != nil {
			return err
		}
		if len(data) == 0 {
			continue
		}
		if err := track.WriteVP8(rid, data, duration); err != nil {
			return err
		}
	}
	return nil
}

// downscaleI420 averages scale×scale blocks (even output sizes).
func downscaleI420(frame *I420Frame, scale int) *I420Frame {
	width, height := max(2, (frame.Width/scale)&^1), max(2, (frame.Height/scale)&^1)
	out := NewI420Frame(width, height)
	box := func(src []byte, srcStride, srcW, srcH int, dst []byte, dstStride, dstW, dstH int) {
		for y := 0; y < dstH; y++ {
			for x := 0; x < dstW; x++ {
				sum, count := 0, 0
				for dy := 0; dy < scale; dy++ {
					sy := y*scale + dy
					if sy >= srcH {
						break
					}
					for dx := 0; dx < scale; dx++ {
						sx := x*scale + dx
						if sx >= srcW {
							break
						}
						sum += int(src[sy*srcStride+sx])
						count++
					}
				}
				if count > 0 {
					dst[y*dstStride+x] = byte(sum / count)
				}
			}
		}
	}
	box(frame.Y, frame.StrideY, frame.Width, frame.Height, out.Y, out.StrideY, width, height)
	chromaW, chromaH := (frame.Width+1)/2, (frame.Height+1)/2
	box(frame.U, frame.StrideU, chromaW, chromaH, out.U, out.StrideU, (width+1)/2, (height+1)/2)
	box(frame.V, frame.StrideV, chromaW, chromaH, out.V, out.StrideV, (width+1)/2, (height+1)/2)
	return out
}
