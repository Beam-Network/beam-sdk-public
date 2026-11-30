package participant

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/webrtc/v4"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
)

// ErrClosed is returned by calls on a closed participant.
var ErrClosed = errors.New("participant: closed")

// ErrReplaced is the disconnect cause when another connection of the same identity took over.
var ErrReplaced = errors.New("participant: replaced by a new connection of the same identity")

// SubscriptionFilter selects tracks and the layer to receive.
type SubscriptionFilter struct {
	// Kinds limits to audio and/or video (empty: both).
	Kinds []string
	// Sources limits to microphone, camera, screen, screen_audio, custom, music (empty: all).
	Sources []string
	// MaxSpatial, MaxTemporal, Width and Height steer the layer the node forwards (optional).
	MaxSpatial, MaxTemporal *int64
	Width, Height           *int64
}

func (filter SubscriptionFilter) matches(track media.Track) bool {
	return (len(filter.Kinds) == 0 || contains(filter.Kinds, track.Kind)) &&
		(len(filter.Sources) == 0 || contains(filter.Sources, track.Source))
}

func contains(values []string, value string) bool {
	for _, candidate := range values {
		if candidate == value {
			return true
		}
	}
	return false
}

// Participant is a server-side participant of a call or stage (spec D14): it joins through the
// directory with a media token, receives over one WHEP connection with the beam.events.v1
// channel and publishes over WHIP, with SFrame when the session is e2ee.
type Participant struct {
	config Config
	log    *slog.Logger
	ctx    context.Context
	cancel context.CancelFunc

	mu           sync.Mutex
	join         media.JoinResponse
	token        string
	api          *mediaAPI // the WHEP connection's (stereo receive slots)
	voiceAPI     *mediaAPI // WHIP voice and video publications, built on first use
	musicAPI     *mediaAPI // stereo Opus offers of music publications (S64), built on first use
	e2ee         bool
	sub          *subscriber
	publications []*Publication
	keys         *keyManager
	excluded     nodeExclusions // failed placements (S56)

	state stateStore

	subsMu      sync.Mutex
	byIdentity  map[string]SubscriptionFilter
	all         *SubscriptionFilter
	byTrack     map[string]SubscriptionFilter
	requested   map[string]bool
	commandSeq  atomic.Uint64
	pendingMu   sync.Mutex
	pending     map[string]chan commandResult
	renegotiate sync.Mutex

	reconnecting atomic.Bool
	closed       atomic.Bool
	done         chan struct{}
	doneErr      error
	reconnects   atomic.Int64
	counters     frameCounters

	receiptKey      *receiptKey // nil: joins without one (S68)
	receiptCounters receiptCounters
}

type commandResult struct {
	answer *media.AnswerEvent
	err    error
}

// CommandError is an error event answering a client command (spec 8.4).
type CommandError struct {
	Code   string
	Detail *string
}

func (err *CommandError) Error() string {
	if err.Detail != nil {
		return "participant: " + err.Code + ": " + *err.Detail
	}
	return "participant: " + err.Code
}

// Connect joins the session of the token and opens the receive connection. It returns once
// the welcome snapshot is complete. Close it when done.
func Connect(ctx context.Context, config Config) (*Participant, error) {
	if config.Token == nil {
		return nil, errors.New("participant: Config.Token is required")
	}
	config.defaults()
	runCtx, cancel := context.WithCancel(context.Background())
	participant := &Participant{config: config, log: config.Logger, ctx: runCtx, cancel: cancel,
		byIdentity: map[string]SubscriptionFilter{}, byTrack: map[string]SubscriptionFilter{},
		requested: map[string]bool{}, pending: map[string]chan commandResult{}, done: make(chan struct{}), receiptKey: newReceiptKey()}
	participant.state.reset()
	if err := participant.connect(ctx); err != nil {
		cancel()
		participant.teardown()
		return nil, err
	}
	if boolValue(config.SendBeacons, true) {
		go participant.beaconLoop()
	}
	return participant, nil
}

// joinWaitCodes are the directory's answers while the session's nodes are being placed or grown
// (spec 8.2, 8.3): a join asks again after retry_after_ms.
var joinWaitCodes = map[string]bool{"topology_pending": true, "no_capacity": true, "rate_limited": true}

// joinRetryDelay is the wait before join attempt attempt+1 after a wait code (same rule as the web
// SDK): retry_after_ms is a floor, never shortened; the delay doubles from 500 ms up to 10 s so a
// client waiting out topology_pending does not spend its token's join budget; up to 20 % jitter
// spreads clients that started together. random returns a value in [0, 1).
func joinRetryDelay(attempt int, retryAfter time.Duration, random func() float64) time.Duration {
	backoff := min(10*time.Second, 500*time.Millisecond<<min(max(0, attempt), 5))
	base := max(backoff, retryAfter)
	return base + time.Duration(random()*float64(base)*0.2)
}

// joinDirectory asks the directory for the session's endpoints, again after retry_after_ms while
// it answers a wait code, until JoinMaxWait has passed (a negative or zero wait: one ask).
func (participant *Participant) joinDirectory(ctx context.Context) (string, media.JoinResponse, error) {
	maxWait := max(0, participant.config.JoinMaxWait)
	ctx, cancel := context.WithTimeout(ctx, maxWait+participant.config.ConnectTimeout)
	defer cancel()
	deadline := time.Now().Add(maxWait)
	for attempt := 0; ; attempt++ {
		token, err := participant.config.Token(ctx)
		if err != nil {
			return "", media.JoinResponse{}, fmt.Errorf("participant: token: %w", err)
		}
		excluded, excludeEpoch := participant.excludedNodes()
		client := media.DefaultClient()
		request := media.JoinRequest{Transport: "rtc", RTTHints: participant.config.RTTHints, ExcludeNodeIDs: excluded, ExcludeEpoch: excludeEpoch,
			Client: &client}
		if _, refused := receiptKeyRefused.Load(participant.config.DirectoryURL); !refused && participant.receiptKey != nil {
			request.ReceiptKey = &participant.receiptKey.public
		}
		join, err := media.Join(ctx, participant.config.HTTPClient, participant.config.DirectoryURL, token, request)
		if err == nil {
			return token, join, nil
		}
		if ctx.Err() != nil {
			// The caller cancelled (or the wait ran out) during the request.
			return "", media.JoinResponse{}, fmt.Errorf("participant: join: %w", ctx.Err())
		}
		var refusal *media.RequestError
		if errors.As(err, &refusal) && request.ReceiptKey != nil && refusal.Code == "unknown_field" &&
			refusal.Field != nil && *refusal.Field == "receipt_key" {
			// A directory from before S68: again at once without the key, and never with it.
			receiptKeyRefused.Store(participant.config.DirectoryURL, true)
			attempt--
			continue
		}
		if !errors.As(err, &refusal) || !joinWaitCodes[refusal.Code] || participant.closed.Load() {
			return "", media.JoinResponse{}, err
		}
		delay := joinRetryDelay(attempt, refusal.RetryAfter, rand.Float64)
		if time.Now().Add(delay).After(deadline) {
			return "", media.JoinResponse{}, err
		}
		participant.log.Info("participant: the directory asked to wait", "code", refusal.Code, "wait", delay)
		select {
		case <-ctx.Done():
			return "", media.JoinResponse{}, fmt.Errorf("participant: join: %w (the directory answered %s)", ctx.Err(), refusal.Code)
		case <-time.After(delay):
		}
	}
}

// connect joins the directory (waiting out topology_pending up to JoinMaxWait) and opens the WHEP
// connection within ConnectTimeout, trying endpoints in rank order.
func (participant *Participant) connect(ctx context.Context) error {
	token, join, err := participant.joinDirectory(ctx)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, participant.config.ConnectTimeout)
	defer cancel()
	participant.observeEpoch(join.TopologyEpoch)
	if join.RTC == nil || len(join.RTC.Subscribe) == 0 {
		return errors.New("participant: the join response has no WebRTC endpoint (broadcast sessions are played over HLS)")
	}
	e2ee := join.Protection.Mode == "e2ee"
	participant.mu.Lock()
	sameProtection := participant.api != nil && (participant.keys != nil) == e2ee
	participant.mu.Unlock()
	if !sameProtection {
		api, err := newAPI(e2ee, media.OpusFmtpWHEPSlot)
		if err != nil {
			return err
		}
		participant.mu.Lock()
		participant.api, participant.voiceAPI, participant.musicAPI, participant.e2ee = api, nil, nil, e2ee
		participant.mu.Unlock()
	}
	if e2ee {
		if join.Protection.KeyProvider != nil && *join.Protection.KeyProvider == "mls" {
			return errors.New("participant: the session uses MLS keys (room members only); use key_provider customer")
		}
		if participant.config.KeyProvider == nil {
			return errors.New("participant: the session is e2ee: Config.KeyProvider is required")
		}
		participant.mu.Lock()
		keys := participant.keys
		participant.mu.Unlock()
		if keys == nil {
			keys = newKeyManager(participant.config.KeyProvider, join.SessionID, participant.log)
			if err := keys.fetch(ctx); err != nil {
				return fmt.Errorf("participant: media keys: %w", err)
			}
			participant.mu.Lock()
			participant.keys = keys
			participant.mu.Unlock()
			go keys.run(participant.ctx)
		}
	}
	participant.mu.Lock()
	participant.join, participant.token = join, token
	participant.mu.Unlock()

	var lastErr error
	for _, endpoint := range join.RTC.Subscribe {
		sub, err := participant.openSubscriber(ctx, endpoint, token)
		if err == nil {
			sub.epoch = join.TopologyEpoch
			participant.mu.Lock()
			participant.sub = sub
			participant.mu.Unlock()
			select {
			case <-sub.welcomed:
				// The welcome may arrive before the subscriber is current: subscribe now.
				participant.ensureSubscriptions()
				return nil
			case <-ctx.Done():
				sub.close(false)
				return fmt.Errorf("participant: no welcome from %s: %w", endpoint.NodeID, ctx.Err())
			}
		}
		lastErr = err
		participant.log.Warn("participant: endpoint failed", "node", endpoint.NodeID, "error", err)
		code := media.ErrorCode(err)
		if code != "session_full" && code != "draining" {
			// A full or draining node did not fail: it is only skipped for this attempt.
			participant.excludeNode(endpoint.NodeID, join.TopologyEpoch)
		}
		if code != "session_full" && code != "draining" && code != "topology_expired" && code != "network_error" {
			if _, isRequest := err.(*media.RequestError); isRequest {
				return err
			}
		}
	}
	return lastErr
}

// excludeNode leaves a node that failed in a join of topology_epoch epoch out of the next joins
// (spec 8.6, S56). Nodes are excluded only on failure, never on migrate or draining (the directory
// skips draining nodes itself).
func (participant *Participant) excludeNode(nodeID string, epoch int64) {
	participant.mu.Lock()
	defer participant.mu.Unlock()
	participant.excluded.add(nodeID, epoch, time.Now())
}

// servesEvents reports whether the participant's event (WHEP) connection is connected to the placement
// nodeID at epoch. A publish connection failing there says nothing about the node: excluding it at the
// current epoch would leave the publication no origin (topology_pending) until Core re-places a node that
// did not fail.
func (participant *Participant) servesEvents(nodeID string, epoch int64) bool {
	participant.mu.Lock()
	sub := participant.sub
	participant.mu.Unlock()
	if sub == nil {
		return false
	}
	return eventConnectionServes(sub.node.NodeID, sub.epoch, sub.pc.ConnectionState() == webrtc.PeerConnectionStateConnected,
		nodeID, epoch)
}

// eventConnectionServes is servesEvents' rule: the same node at the same epoch, connected.
func eventConnectionServes(subNode string, subEpoch int64, subConnected bool, nodeID string, epoch int64) bool {
	return subConnected && subNode == nodeID && subEpoch == epoch
}

// observeEpoch drops exclusions older than a join's topology_epoch: the directory ignored them.
func (participant *Participant) observeEpoch(epoch int64) {
	participant.mu.Lock()
	defer participant.mu.Unlock()
	participant.excluded.observe(epoch)
}

// excludedNodes lists the nodes still excluded (at most 32, the join limit) and the epoch they failed
// in (exclude_epoch; nil when none).
func (participant *Participant) excludedNodes() ([]string, *int64) {
	participant.mu.Lock()
	defer participant.mu.Unlock()
	return participant.excluded.request(time.Now())
}

// Self is this participant as the node announced it (zero before the welcome).
func (participant *Participant) Self() media.Participant {
	return participant.state.self()
}

// Join is the current directory join response.
func (participant *Participant) Join() media.JoinResponse {
	participant.mu.Lock()
	defer participant.mu.Unlock()
	return participant.join
}

// Participants lists the announced participants (listeners are counted, not announced).
func (participant *Participant) Participants() []media.Participant {
	return participant.state.participants()
}

// Tracks lists the published tracks of the session.
func (participant *Participant) Tracks() []media.Track {
	return participant.state.tracks()
}

// ParticipantByIdentity finds an announced participant.
func (participant *Participant) ParticipantByIdentity(identity string) (media.Participant, bool) {
	return participant.state.byIdentity(identity)
}

// Done is closed when the participant is closed or disconnected for good; Err tells why.
func (participant *Participant) Done() <-chan struct{} { return participant.done }

// Err is the cause of the end (nil after Close).
func (participant *Participant) Err() error {
	select {
	case <-participant.done:
		return participant.doneErr
	default:
		return nil
	}
}

// Close leaves the session: it ends every publication and the receive connection.
func (participant *Participant) Close() error {
	if !participant.closed.Load() {
		participant.signLast()
	}
	participant.finish(nil)
	return nil
}

func (participant *Participant) finish(cause error) {
	if !participant.closed.CompareAndSwap(false, true) {
		return
	}
	participant.doneErr = cause
	participant.cancel()
	participant.teardown()
	close(participant.done)
	if cause != nil && participant.config.Handlers.OnDisconnected != nil {
		participant.config.Handlers.OnDisconnected(cause)
	}
}

func (participant *Participant) teardown() {
	participant.mu.Lock()
	sub, publications, keys := participant.sub, participant.publications, participant.keys
	participant.sub, participant.publications = nil, nil
	participant.mu.Unlock()
	for _, publication := range publications {
		publication.close(true)
	}
	if sub != nil {
		sub.close(true)
	}
	if keys != nil {
		keys.close()
	}
	participant.failPending(ErrClosed)
}

// ---- subscriptions ----

// SubscribeIdentity receives the tracks of an identity (now and later) that match filter.
func (participant *Participant) SubscribeIdentity(identity string, filter SubscriptionFilter) {
	participant.subsMu.Lock()
	participant.byIdentity[identity] = filter
	participant.subsMu.Unlock()
	participant.ensureSubscriptions()
}

// UnsubscribeIdentity stops receiving an identity's tracks.
func (participant *Participant) UnsubscribeIdentity(identity string) {
	participant.subsMu.Lock()
	delete(participant.byIdentity, identity)
	participant.subsMu.Unlock()
	for _, track := range participant.state.tracks() {
		if owner, ok := participant.state.participant(track.ParticipantID); ok && owner.Identity == identity {
			participant.unsubscribeTrack(track.TrackID)
		}
	}
}

// SubscribeAll receives every track (now and later) that matches filter.
func (participant *Participant) SubscribeAll(filter SubscriptionFilter) {
	participant.subsMu.Lock()
	participant.all = &filter
	participant.subsMu.Unlock()
	participant.ensureSubscriptions()
}

// SubscribeTrack receives one track.
func (participant *Participant) SubscribeTrack(trackID string, filter SubscriptionFilter) {
	participant.subsMu.Lock()
	participant.byTrack[trackID] = filter
	participant.subsMu.Unlock()
	participant.ensureSubscriptions()
}

// UnsubscribeTrack stops receiving one track.
func (participant *Participant) UnsubscribeTrack(trackID string) {
	participant.subsMu.Lock()
	delete(participant.byTrack, trackID)
	participant.subsMu.Unlock()
	participant.unsubscribeTrack(trackID)
}

func (participant *Participant) unsubscribeTrack(trackID string) {
	participant.subsMu.Lock()
	was := participant.requested[trackID]
	delete(participant.requested, trackID)
	participant.subsMu.Unlock()
	if !was {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(participant.ctx, 10*time.Second)
		defer cancel()
		_, err := participant.command(ctx, media.UnsubscribeCommand{CommandHeader: media.CommandHeader{Type: "unsubscribe"}, TrackID: trackID})
		if err != nil {
			participant.log.Debug("participant: unsubscribe failed", "track", trackID, "error", err)
		}
	}()
}

// wanted reports whether a track should be received and with which filter.
func (participant *Participant) wanted(track media.Track) (SubscriptionFilter, bool) {
	self := participant.state.self()
	if track.ParticipantID == self.ParticipantID {
		return SubscriptionFilter{}, false
	}
	participant.subsMu.Lock()
	defer participant.subsMu.Unlock()
	if filter, ok := participant.byTrack[track.TrackID]; ok {
		return filter, true
	}
	if owner, ok := participant.state.participant(track.ParticipantID); ok {
		if filter, ok := participant.byIdentity[owner.Identity]; ok && filter.matches(track) {
			return filter, true
		}
	}
	if participant.all != nil && participant.all.matches(track) {
		return *participant.all, true
	}
	return SubscriptionFilter{}, false
}

// ensureSubscriptions sends subscribe for every wanted track not yet requested.
func (participant *Participant) ensureSubscriptions() {
	participant.mu.Lock()
	ready := participant.sub != nil
	participant.mu.Unlock()
	if !ready || !participant.state.welcomed() {
		return
	}
	for _, track := range participant.state.tracks() {
		filter, ok := participant.wanted(track)
		if !ok {
			continue
		}
		participant.subsMu.Lock()
		already := participant.requested[track.TrackID]
		participant.requested[track.TrackID] = true
		participant.subsMu.Unlock()
		if !already {
			go participant.subscribe(track, filter)
		}
	}
}

func (participant *Participant) subscribe(track media.Track, filter SubscriptionFilter) {
	command := media.SubscribeCommand{CommandHeader: media.CommandHeader{Type: "subscribe"}, TrackID: track.TrackID,
		MaxSpatial: filter.MaxSpatial, MaxTemporal: filter.MaxTemporal, Width: filter.Width, Height: filter.Height}
	for attempt := 0; attempt < 2; attempt++ {
		ctx, cancel := context.WithTimeout(participant.ctx, 15*time.Second)
		_, err := participant.command(ctx, command)
		cancel()
		if err == nil {
			return
		}
		var commandErr *CommandError
		if attempt == 0 && errors.As(err, &commandErr) && commandErr.Code == "no_slot" {
			if err := participant.addSlots(track.Kind, 2); err == nil {
				continue
			} else {
				participant.log.Warn("participant: adding receive slots failed", "error", err)
			}
		}
		participant.subsMu.Lock()
		delete(participant.requested, track.TrackID)
		participant.subsMu.Unlock()
		if participant.closed.Load() {
			return
		}
		participant.log.Warn("participant: subscribe failed", "track", track.TrackID, "error", err)
		if handler := participant.config.Handlers.OnSubscriptionFailure; handler != nil {
			handler(track, err)
		}
		return
	}
}

// addSlots renegotiates the WHEP connection over the event channel with more receive slots.
func (participant *Participant) addSlots(kind string, count int) error {
	participant.renegotiate.Lock()
	defer participant.renegotiate.Unlock()
	participant.mu.Lock()
	sub := participant.sub
	participant.mu.Unlock()
	if sub == nil {
		return ErrClosed
	}
	codecType := webrtc.RTPCodecTypeAudio
	if kind == "video" {
		codecType = webrtc.RTPCodecTypeVideo
	}
	for index := 0; index < count; index++ {
		if _, err := sub.pc.AddTransceiverFromKind(codecType, webrtc.RTPTransceiverInit{Direction: webrtc.RTPTransceiverDirectionRecvonly}); err != nil {
			return err
		}
	}
	offer, err := sub.pc.CreateOffer(nil)
	if err != nil {
		return err
	}
	gathered := webrtc.GatheringCompletePromise(sub.pc)
	if err := sub.pc.SetLocalDescription(offer); err != nil {
		return err
	}
	<-gathered
	ctx, cancel := context.WithTimeout(participant.ctx, 15*time.Second)
	defer cancel()
	result, err := participant.command(ctx, media.OfferCommand{CommandHeader: media.CommandHeader{Type: "offer"}, SDP: sub.pc.LocalDescription().SDP})
	if err != nil {
		return err
	}
	if result.answer == nil {
		return errors.New("participant: the node acknowledged the offer without an answer")
	}
	return sub.pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: result.answer.SDP})
}

// ---- admin and publisher commands ----

// Kick removes a participant (admin tokens); Core then denies its identity until its token expires.
func (participant *Participant) Kick(ctx context.Context, participantID string, reason *string) error {
	_, err := participant.command(ctx, media.KickCommand{CommandHeader: media.CommandHeader{Type: "kick"}, ParticipantID: participantID, Reason: reason})
	return err
}

// MuteParticipant mutes another participant's track (admin tokens); trackID nil mutes all.
func (participant *Participant) MuteParticipant(ctx context.Context, participantID string, trackID *string) error {
	_, err := participant.command(ctx, media.MuteParticipantCommand{CommandHeader: media.CommandHeader{Type: "mute_participant"},
		ParticipantID: participantID, TrackID: trackID})
	return err
}

// MuteTrack mutes or unmutes one of this participant's own tracks by source.
func (participant *Participant) MuteTrack(ctx context.Context, source string, muted bool) error {
	self := participant.state.self()
	for _, track := range participant.state.tracks() {
		if track.ParticipantID == self.ParticipantID && track.Source == source {
			_, err := participant.command(ctx, media.MuteCommand{CommandHeader: media.CommandHeader{Type: "mute"}, TrackID: track.TrackID, Muted: muted})
			return err
		}
	}
	return fmt.Errorf("participant: no published %s track", source)
}

// command sends a client command and waits for its ack, answer or error.
func (participant *Participant) command(ctx context.Context, command any) (commandResult, error) {
	participant.mu.Lock()
	sub := participant.sub
	participant.mu.Unlock()
	if sub == nil || participant.closed.Load() {
		return commandResult{}, ErrClosed
	}
	id := "c-" + strconv.FormatUint(participant.commandSeq.Add(1), 10)
	data, err := withCommandID(command, id)
	if err != nil {
		return commandResult{}, err
	}
	reply := make(chan commandResult, 1)
	participant.pendingMu.Lock()
	participant.pending[id] = reply
	participant.pendingMu.Unlock()
	defer func() {
		participant.pendingMu.Lock()
		delete(participant.pending, id)
		participant.pendingMu.Unlock()
	}()
	if err := sub.events.SendText(string(data)); err != nil {
		return commandResult{}, err
	}
	select {
	case result := <-reply:
		return result, result.err
	case <-ctx.Done():
		return commandResult{}, ctx.Err()
	}
}

func withCommandID(command any, id string) ([]byte, error) {
	switch typed := command.(type) {
	case media.SubscribeCommand:
		typed.ID = id
		return media.MarshalWire(typed)
	case media.UnsubscribeCommand:
		typed.ID = id
		return media.MarshalWire(typed)
	case media.MuteCommand:
		typed.ID = id
		return media.MarshalWire(typed)
	case media.MuteParticipantCommand:
		typed.ID = id
		return media.MarshalWire(typed)
	case media.KickCommand:
		typed.ID = id
		return media.MarshalWire(typed)
	case media.OfferCommand:
		typed.ID = id
		return media.MarshalWire(typed)
	case media.ReceiptCommand:
		typed.ID = id
		return media.MarshalWire(typed)
	case media.SetActivitiesCommand:
		typed.ID = id
		return media.MarshalWire(typed)
	}
	return nil, fmt.Errorf("participant: unknown command %T", command)
}

func (participant *Participant) resolve(id string, result commandResult) {
	participant.pendingMu.Lock()
	reply, ok := participant.pending[id]
	participant.pendingMu.Unlock()
	if ok {
		select {
		case reply <- result:
		default:
		}
	}
}

func (participant *Participant) failPending(err error) {
	participant.pendingMu.Lock()
	defer participant.pendingMu.Unlock()
	for _, reply := range participant.pending {
		select {
		case reply <- commandResult{err: err}:
		default:
		}
	}
}

// ---- events ----

// handleEvent applies one server message of beam.events.v1 (spec 8.4).
func (participant *Participant) handleEvent(sub *subscriber, data []byte) {
	if len(data) > media.EventMessageMaxBytes {
		participant.log.Warn("participant: oversized event dropped", "bytes", len(data))
		return
	}
	var head struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(data, &head); err != nil {
		return
	}
	handlers := participant.config.Handlers
	decode := func(target any) bool {
		if err := media.UnmarshalStrict(data, target); err != nil {
			participant.log.Warn("participant: invalid event", "type", head.Type, "error", err)
			return false
		}
		return true
	}
	switch head.Type {
	case "welcome":
		var event media.WelcomeEvent
		if !decode(&event) {
			return
		}
		participant.state.welcome(event)
		participant.mu.Lock()
		participant.join.TopologyEpoch = event.TopologyEpoch
		participant.mu.Unlock()
		if event.SnapshotComplete {
			participant.snapshotDone(sub)
		}
	case "snapshot":
		var event media.SnapshotEvent
		if !decode(&event) {
			return
		}
		participant.state.snapshot(event)
		if event.Complete {
			participant.snapshotDone(sub)
		}
	case "listener_count":
		var event media.ListenerCountEvent
		if decode(&event) && handlers.OnListenerCount != nil {
			handlers.OnListenerCount(event.Listeners)
		}
	case "participant_joined":
		var event media.ParticipantEvent
		if !decode(&event) {
			return
		}
		participant.state.putParticipant(event.Participant)
		if handlers.OnParticipantJoined != nil {
			handlers.OnParticipantJoined(event.Participant)
		}
		participant.ensureSubscriptions()
	case "participant_updated":
		var event media.ParticipantEvent
		if !decode(&event) {
			return
		}
		participant.state.putParticipant(event.Participant)
		if handlers.OnParticipantUpdated != nil {
			handlers.OnParticipantUpdated(event.Participant)
		}
	case "participant_left":
		var event media.ParticipantLeftEvent
		if !decode(&event) {
			return
		}
		left, tracks := participant.state.removeParticipant(event.ParticipantID)
		participant.subsMu.Lock()
		for _, track := range tracks {
			delete(participant.requested, track.TrackID)
		}
		participant.subsMu.Unlock()
		participant.mu.Lock()
		keys := participant.keys
		participant.mu.Unlock()
		if keys != nil {
			keys.poke() // spec 7.5: re-fetch keys after every participant_left
		}
		if handlers.OnParticipantLeft != nil {
			handlers.OnParticipantLeft(left, event.Reason)
		}
	case "track_published":
		var event media.TrackPublishedEvent
		if !decode(&event) {
			return
		}
		participant.state.putTrack(event.Track)
		if handlers.OnTrackPublished != nil {
			owner, _ := participant.state.participant(event.Track.ParticipantID)
			handlers.OnTrackPublished(owner, event.Track)
		}
		participant.ensureSubscriptions()
	case "track_unpublished":
		var event media.TrackUnpublishedEvent
		if !decode(&event) {
			return
		}
		track, _ := participant.state.removeTrack(event.TrackID)
		participant.subsMu.Lock()
		delete(participant.requested, event.TrackID)
		participant.subsMu.Unlock()
		if handlers.OnTrackUnpublished != nil {
			owner, _ := participant.state.participant(event.ParticipantID)
			handlers.OnTrackUnpublished(owner, track)
		}
	case "track_muted":
		var event media.TrackMutedEvent
		if !decode(&event) {
			return
		}
		track := participant.state.muteTrack(event.TrackID, event.Muted)
		if handlers.OnTrackMuted != nil {
			owner, _ := participant.state.participant(event.ParticipantID)
			handlers.OnTrackMuted(owner, track, event.Muted)
		}
	case "track_state":
		var event media.TrackStateEvent
		if !decode(&event) {
			return
		}
		if err := event.Validate(); err != nil {
			participant.log.Warn("participant: invalid event", "type", head.Type, "error", err)
			return
		}
		track := participant.state.setTrackState(event)
		if track.TrackID != "" && handlers.OnTrackState != nil {
			owner, _ := participant.state.participant(event.ParticipantID)
			handlers.OnTrackState(owner, track)
		}
	case "active_speakers":
		var event media.ActiveSpeakersEvent
		if !decode(&event) || handlers.OnActiveSpeakers == nil {
			return
		}
		speakers := make([]ActiveSpeaker, 0, len(event.Speakers))
		for _, speaker := range event.Speakers {
			owner, _ := participant.state.participant(speaker.ParticipantID)
			speakers = append(speakers, ActiveSpeaker{Participant: owner, TrackID: speaker.TrackID, LevelDBov: speaker.LevelDBov})
		}
		var dominant *media.Participant
		if event.DominantID != nil {
			if owner, ok := participant.state.participant(*event.DominantID); ok {
				dominant = &owner
			}
		}
		handlers.OnActiveSpeakers(speakers, dominant)
	case "slot_assigned":
		var event media.SlotAssignedEvent
		if decode(&event) {
			participant.state.assignSlot(event.MID, event.TrackID)
			sub.requestKeyframe(event.MID)
		}
	case "slot_released":
		var event media.SlotReleasedEvent
		if decode(&event) {
			participant.state.releaseSlot(event.MID)
		}
	case "layer_changed":
		var event media.LayerChangedEvent
		if decode(&event) && handlers.OnLayerChanged != nil {
			track, _ := participant.state.track(event.TrackID)
			handlers.OnLayerChanged(track, event.Layer, event.Reason)
		}
	case "migrate":
		var event media.MigrateEvent
		if decode(&event) {
			delay := time.Duration(event.AfterMS) * time.Millisecond
			// Re-join within after_ms: wait half of it so the move completes in time.
			time.AfterFunc(delay/2, func() { participant.triggerReconnect("migrate: "+event.Reason, reconnectMoved) })
		}
	case "kicked":
		var event media.KickedEvent
		if decode(&event) {
			if handlers.OnKicked != nil {
				handlers.OnKicked(event.Reason)
			}
			go participant.finish(fmt.Errorf("participant: kicked: %s", event.Reason))
		}
	case "connection_closed":
		var event media.ConnectionClosedEvent
		if !decode(&event) {
			return
		}
		if participant.closedElsewhere(sub, event.ConnectionID) {
			return
		}
		switch event.Reason {
		case "replaced":
			go participant.finish(ErrReplaced)
		case "draining":
			participant.triggerReconnect("draining", reconnectMoved)
		case "receipt_missing", "receipt_mismatch":
			// The node ended the event connection for its receipts; it did not fail.
			participant.triggerReconnect(event.Reason, reconnectMoved)
		default:
			go participant.finish(fmt.Errorf("participant: connection closed: %s", event.Reason))
		}
	case "answer":
		var event media.AnswerEvent
		if decode(&event) {
			participant.resolve(event.ID, commandResult{answer: &event})
		}
	case "ack":
		var event media.AckEvent
		if decode(&event) {
			participant.resolve(event.ID, commandResult{})
		}
	case "error":
		var event media.ErrorEvent
		if decode(&event) && event.ID != nil {
			participant.resolve(*event.ID, commandResult{err: &CommandError{Code: event.Code, Detail: event.Detail}})
		} else if event.ID == nil {
			participant.log.Warn("participant: node error", "code", event.Code)
		}
	default:
		participant.log.Debug("participant: unknown event", "type", head.Type)
	}
}

func (participant *Participant) snapshotDone(sub *subscriber) {
	participant.state.markWelcomed()
	sub.markWelcomed()
	if handler := participant.config.Handlers.OnConnected; handler != nil {
		handler(participant.state.self())
	}
	participant.ensureSubscriptions()
}

// ---- reconnect ----

// reconnectKind is why the receive connection must be rebuilt.
type reconnectKind int

const (
	// reconnectICEFailed: ICE failed; try an ICE restart (same token) before re-joining, and
	// exclude the node when the restart fails.
	reconnectICEFailed reconnectKind = iota
	// reconnectFailed: the connection or its event channel ended; re-join without that node.
	reconnectFailed
	// reconnectMoved: migrate or draining; re-join, no exclusion.
	reconnectMoved
)

func (participant *Participant) triggerReconnect(reason string, kind reconnectKind) {
	if participant.closed.Load() || !boolValue(participant.config.AutoReconnect, true) {
		if !participant.closed.Load() {
			go participant.finish(fmt.Errorf("participant: disconnected: %s", reason))
		}
		return
	}
	if !participant.reconnecting.CompareAndSwap(false, true) {
		return
	}
	go participant.reconnect(reason, kind)
}

// reconnect follows spec 8.6 for the receive connection: an ICE restart with the same token
// first when ICE failed, else a new join (without the failed node) and a new WHEP connection,
// then the subscriptions again. Publications are not touched: each recovers on its own when its
// connection fails.
func (participant *Participant) reconnect(reason string, kind reconnectKind) {
	defer participant.reconnecting.Store(false)
	participant.mu.Lock()
	old := participant.sub
	participant.mu.Unlock()
	if kind == reconnectICEFailed && old != nil {
		// One ICE restart per failure episode; recovered only once connected again.
		participant.renegotiate.Lock()
		err := restartAndWait(participant.ctx, participant.config.ConnectTimeout, participant.config.HTTPClient, old.pc, old.resource, old.token)
		participant.renegotiate.Unlock()
		if err == nil {
			participant.log.Info("participant: ICE restarted", "node", old.node.NodeID)
			return
		}
		participant.log.Warn("participant: ICE restart failed, joining again", "node", old.node.NodeID, "error", err)
	}
	participant.reconnects.Add(1)
	participant.log.Info("participant: reconnecting", "reason", reason)
	if handler := participant.config.Handlers.OnReconnecting; handler != nil {
		handler(reason)
	}
	participant.mu.Lock()
	if participant.sub == old {
		participant.sub = nil
	}
	participant.mu.Unlock()
	if old != nil {
		if kind != reconnectMoved {
			participant.excludeNode(old.node.NodeID, old.epoch)
		}
		old.close(kind == reconnectMoved)
	}
	participant.failPending(errors.New("participant: reconnecting"))
	participant.subsMu.Lock()
	participant.requested = map[string]bool{}
	participant.subsMu.Unlock()
	participant.state.reset()

	backoff := 500 * time.Millisecond
	for attempt := 0; ; attempt++ {
		if participant.closed.Load() {
			return
		}
		err := participant.connect(participant.ctx)
		if err == nil {
			return
		}
		participant.log.Warn("participant: reconnect failed", "attempt", attempt+1, "error", err)
		code := media.ErrorCode(err)
		if code == "session_ended" || code == "session_not_found" || code == "token_revoked" || code == "e2ee_members_only" || attempt >= 8 {
			participant.finish(fmt.Errorf("participant: reconnect: %w", err))
			return
		}
		select {
		case <-participant.ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff < 10*time.Second {
			backoff *= 2
		}
	}
}
