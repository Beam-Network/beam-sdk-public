package participant

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/interceptor"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
)

// Delivery receipts (spec 11.7, S68): the participant joins with an Ed25519 key of its own, gives
// the directory's grant to nodes beside its token, and signs every interval, for each connection
// whose node bound the grant, how long it was connected and the media bytes it received (a
// publication: sent). Without a grant nothing is signed. Receipts run beside the media: one at a
// time per connection, bounded, and a failure is counted and forgotten. Keys, grants and receipts
// are never logged.

const (
	receiptMinInterval = 5 * time.Second
	receiptTimeout     = 10 * time.Second
	// receiptFinalWait is the longest the last receipt holds the DELETE back.
	receiptFinalWait = 300 * time.Millisecond
	// receiptSample is how often a connection's bytes are read: time in which media arrived is connected.
	receiptSample = 5 * time.Second
)

// receiptKeyRefused holds the directories from before S68: receipt_key is not sent to them again by
// this process (spec 8.1).
var receiptKeyRefused sync.Map

// receiptKey is the participant's receipt key: in memory only, kept across its re-joins.
type receiptKey struct {
	private ed25519.PrivateKey
	public  string
}

// newReceiptKey returns nil when no key can be generated: the participant joins without one.
func newReceiptKey() *receiptKey {
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil
	}
	return &receiptKey{private: private, public: base64.RawURLEncoding.EncodeToString(public)}
}

// receiptGrant is the grant of a join, usable with this participant's key.
type receiptGrant struct {
	value, session, nonce string
	interval              time.Duration
}

// grantOf returns the grant of a join made with token, or nil: the directory offers none, it is not
// for this key, or it names another token than the one the connection presents.
func (key *receiptKey) grantOf(join media.JoinResponse, token string) *receiptGrant {
	if key == nil || join.Receipts == nil {
		return nil
	}
	grant, err := media.ParseReceiptGrant(join.Receipts.Grant)
	if err != nil || grant.Key != key.public || grant.Session != join.SessionID {
		return nil
	}
	claims, _, _, err := media.ParseTokenUnverified(token)
	if err != nil || claims.Nonce != grant.Nonce {
		return nil
	}
	interval := time.Duration(join.Receipts.IntervalMS) * time.Millisecond
	return &receiptGrant{value: join.Receipts.Grant, session: grant.Session, nonce: grant.Nonce, interval: max(receiptMinInterval, interval)}
}

// withReceiptGrant is the endpoint of a POST with the grant: a query parameter, which nodes from
// before S68 ignore. The node's Location never carries it.
func withReceiptGrant(endpoint string, grant *receiptGrant) string {
	if grant == nil {
		return endpoint
	}
	parsed, err := url.Parse(endpoint)
	if err != nil {
		return endpoint
	}
	query := parsed.Query()
	query.Set(media.ReceiptGrantQueryParameter, grant.value)
	parsed.RawQuery = query.Encode()
	return parsed.String()
}

// connectedClock adds up the time a connection was connected, on the monotonic clock. Time in which
// media arrived is connected whatever the state says (spec 11.7).
type connectedClock struct {
	mu        sync.Mutex
	total     time.Duration
	since     time.Time
	connected bool
	first     time.Time // zero: never connected
	mark      time.Time // the last sample, and the total at it
	markTotal time.Duration
}

func (clock *connectedClock) set(connected bool, now time.Time) {
	clock.mu.Lock()
	defer clock.mu.Unlock()
	if connected == clock.connected {
		return
	}
	if connected && clock.first.IsZero() {
		clock.first, clock.mark = now, now
	}
	if clock.connected {
		clock.total += max(0, now.Sub(clock.since))
	}
	clock.connected, clock.since = connected, now
}

// started reports whether the connection was ever connected.
func (clock *connectedClock) started() bool {
	clock.mu.Lock()
	defer clock.mu.Unlock()
	return !clock.first.IsZero()
}

// sample is a reading of the bytes: arrived, media came since the last one, so that time was connected.
func (clock *connectedClock) sample(arrived bool, now time.Time) {
	clock.mu.Lock()
	defer clock.mu.Unlock()
	if clock.first.IsZero() {
		return
	}
	if arrived {
		clock.total += max(0, now.Sub(clock.mark)-(clock.sum(now)-clock.markTotal))
	}
	clock.mark, clock.markTotal = now, clock.sum(now)
}

func (clock *connectedClock) sum(now time.Time) time.Duration {
	if clock.connected {
		return clock.total + max(0, now.Sub(clock.since))
	}
	return clock.total
}

func (clock *connectedClock) totalMS(now time.Time) int64 {
	clock.mu.Lock()
	defer clock.mu.Unlock()
	return clock.sum(now).Milliseconds()
}

// connectionMeter counts the media bytes of one peer connection as the contract does (spec 11.5):
// RTP header, CSRCs, header extensions and payload before SRTP, of each packet the first time, without
// padding. It sits above every other interceptor: a packet the NACK responder sends again does not
// pass here.
type connectionMeter struct {
	interceptor.NoOp
	received, sent atomic.Int64
}

// rtpMediaBytes are the media bytes of one packet received the first time (0: padding only, RTX, FEC).
func rtpMediaBytes(packet []byte, stream string, repeat bool) int64 {
	mediaBytes, _, _ := media.RTPPacketBytes(packet, stream, repeat)
	return mediaBytes
}

func (meter *connectionMeter) BindRemoteStream(info *interceptor.StreamInfo, reader interceptor.RTPReader) interceptor.RTPReader {
	stream := mediaStreamKind(info.MimeType)
	var seen sequenceWindow
	return interceptor.RTPReaderFunc(func(buffer []byte, attributes interceptor.Attributes) (int, interceptor.Attributes, error) {
		size, attributes, err := reader.Read(buffer, attributes)
		if err == nil && size >= 12 {
			repeat := seen.repeat(uint16(buffer[2])<<8 | uint16(buffer[3]))
			meter.received.Add(rtpMediaBytes(buffer[:size], stream, repeat))
		}
		return size, attributes, err
	})
}

func (meter *connectionMeter) BindLocalStream(info *interceptor.StreamInfo, writer interceptor.RTPWriter) interceptor.RTPWriter {
	counted := mediaStreamKind(info.MimeType) == "media"
	return interceptor.RTPWriterFunc(func(header *rtp.Header, payload []byte, attributes interceptor.Attributes) (int, error) {
		size, err := writer.Write(header, payload, attributes)
		// 0: dropped, the connection is not ready yet.
		if err == nil && size > 0 && counted && len(payload) > 0 {
			meter.sent.Add(int64(header.MarshalSize() + len(payload)))
		}
		return size, err
	})
}

func mediaStreamKind(mimeType string) string {
	switch lower := strings.ToLower(mimeType); {
	case strings.HasSuffix(lower, "/rtx"):
		return "rtx"
	case strings.Contains(lower, "fec"):
		return "fec"
	}
	return "media"
}

// sequenceWindow tells the sequence numbers received again (a retransmission without RTX), over the
// last 1,024.
type sequenceWindow struct {
	started bool
	highest uint16
	seen    [1024 / 64]uint64
}

func (window *sequenceWindow) repeat(sequence uint16) bool {
	const size = 1024
	if !window.started {
		window.started, window.highest = true, sequence
	}
	ahead := sequence - window.highest
	if ahead != 0 && ahead < 1<<15 {
		for step := uint16(1); step <= min(ahead, size); step++ {
			index := (window.highest + step) % size
			window.seen[index/64] &^= 1 << (index % 64)
		}
		window.highest = sequence
	} else if window.highest-sequence >= size {
		return true // older than the window: it was counted, or comes too late to matter
	}
	index := sequence % size
	bit := uint64(1) << (index % 64)
	again := window.seen[index/64]&bit != 0
	window.seen[index/64] |= bit
	return again
}

// meterFactory hands each peer connection of an API its meter.
type meterFactory struct {
	mu     sync.Mutex
	meters map[string]*connectionMeter
}

func (factory *meterFactory) NewInterceptor(id string) (interceptor.Interceptor, error) {
	meter := &connectionMeter{}
	factory.mu.Lock()
	defer factory.mu.Unlock()
	factory.meters[id] = meter
	return meter, nil
}

// take returns the meter of a peer connection of this API and forgets it.
func (factory *meterFactory) take(pc *webrtc.PeerConnection) *connectionMeter {
	factory.mu.Lock()
	defer factory.mu.Unlock()
	meter := factory.meters[pc.ID()]
	delete(factory.meters, pc.ID())
	if meter == nil {
		meter = &connectionMeter{}
	}
	return meter
}

// mediaAPI is a Pion API whose connections are metered.
type mediaAPI struct {
	*webrtc.API
	meters *meterFactory
}

// newPeerConnection opens a connection with its meter.
func (api *mediaAPI) newPeerConnection(configuration webrtc.Configuration) (*webrtc.PeerConnection, *connectionMeter, error) {
	pc, err := api.NewPeerConnection(configuration)
	if err != nil {
		return nil, nil, err
	}
	return pc, api.meters.take(pc), nil
}

// receiptCounters are what happened to a participant's receipts.
type receiptCounters struct{ accepted, failed atomic.Int64 }

// connectionReceipts signs for one connection whose node bound the grant. Its totals run from the
// connection's start, through ICE restarts; another connection has others.
type connectionReceipts struct {
	key      *receiptKey
	counters *receiptCounters
	binding  media.ReceiptBinding
	interval time.Duration
	clock    *connectedClock
	bytes    func() int64
	// inbound: the connection receives media (a publication's holes are ICE's alone, spec 11.5).
	inbound bool
	// send delivers a receipt; an error carries the node's code.
	send func(ctx context.Context, receipt string) error

	mu       sync.Mutex
	sequence int64
	lastSent time.Time
	lastRead int64
	// turn is held while a receipt is on its way: one at a time.
	turn chan struct{}
	stop chan struct{}
	once sync.Once
}

func newConnectionReceipts(key *receiptKey, counters *receiptCounters, binding media.ReceiptBinding, interval time.Duration,
	clock *connectedClock, bytes func() int64, send func(context.Context, string) error) *connectionReceipts {
	return &connectionReceipts{key: key, counters: counters, binding: binding, interval: interval, clock: clock, bytes: bytes, send: send,
		lastSent: time.Now(), turn: make(chan struct{}, 1), stop: make(chan struct{})}
}

// run samples the connection and signs every interval until ctx or the connection ends.
func (receipts *connectionReceipts) run(ctx context.Context) {
	ticker := time.NewTicker(receiptSample)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-receipts.stop:
			return
		case <-ticker.C:
			receipts.sign(ctx, time.Now(), false)
		}
	}
}

// sign samples the connection and, when the interval has passed (last: when 5 s have), sends a receipt
// of the totals at now. Nothing is signed before the connection was connected: the node may not know it.
func (receipts *connectionReceipts) sign(ctx context.Context, now time.Time, last bool) {
	select {
	case receipts.turn <- struct{}{}:
		defer func() { <-receipts.turn }()
	default:
		return
	}
	receipts.mu.Lock()
	count := receipts.bytes()
	receipts.clock.sample(receipts.inbound && count > receipts.lastRead, now)
	receipts.lastRead = count
	// The interval less half a sample: a turn does not wait for one more because its ticker was early.
	due := max(receiptMinInterval, receipts.interval-receiptSample/2)
	if last {
		due = receiptMinInterval
	}
	if receipts.stopped() || !receipts.clock.started() || now.Sub(receipts.lastSent) < due {
		receipts.mu.Unlock()
		return
	}
	receipts.sequence++
	receipts.lastSent = now
	receipt := media.Receipt{Session: receipts.binding.Session, Node: receipts.binding.Node, Connection: receipts.binding.Connection,
		Nonce: receipts.binding.Nonce, Sequence: receipts.sequence, ConnectedMS: receipts.clock.totalMS(now), MediaBytes: count}
	receipts.mu.Unlock()
	value, err := media.SignReceipt(receipt, receipts.key.private)
	if err == nil {
		ctx, cancel := context.WithTimeout(ctx, receiptTimeout)
		err = receipts.send(ctx, value)
		cancel()
	}
	if err != nil {
		receipts.counters.failed.Add(1)
		switch receiptErrorCode(err) {
		case "receipt_unbound", "resource_gone":
			// Not receipt-bound, or it ended. Anything else, a node that does not know the connection yet
			// included, is tried again at the next interval.
			receipts.close()
		}
		return
	}
	receipts.counters.accepted.Add(1)
}

// finish signs the last totals before the connection is closed, for a moment at most.
func (receipts *connectionReceipts) finish() {
	if receipts == nil || receipts.stopped() {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), receiptFinalWait)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		receipts.sign(ctx, time.Now(), true)
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}
}

func (receipts *connectionReceipts) stopped() bool {
	select {
	case <-receipts.stop:
		return true
	default:
		return false
	}
}

func (receipts *connectionReceipts) close() {
	if receipts != nil {
		receipts.once.Do(func() { close(receipts.stop) })
	}
}

func receiptErrorCode(err error) string {
	var command *CommandError
	if errors.As(err, &command) {
		return command.Code
	}
	return media.ErrorCode(err)
}

// postReceipt is POST <resource>/receipt, authorised as the resource's PATCH (spec 8.5).
func postReceipt(ctx context.Context, client *http.Client, resource, token, receipt string) error {
	parsed, err := url.Parse(resource)
	if err != nil || resource == "" {
		return errors.New("participant: no resource to send a receipt to")
	}
	parsed.Path += "/receipt"
	body, err := media.MarshalWire(media.ReceiptPost{Receipt: receipt})
	if err != nil {
		return err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, parsed.String(), bytes.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Content-Type", "application/json")
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	data, err := io.ReadAll(io.LimitReader(response.Body, 64<<10))
	if err != nil {
		return err
	}
	if response.StatusCode < 200 || response.StatusCode > 299 {
		return nodeError(response, data)
	}
	return nil
}

// bindReceipts starts signing for a connection: its node answered connectionID to grant.
func (participant *Participant) bindReceipts(grant *receiptGrant, node media.JoinEndpoint, connectionID, resource, token string,
	clock *connectedClock, count *atomic.Int64, inbound bool) *connectionReceipts {
	if grant == nil || !media.ValidConnectionID(connectionID) {
		return nil
	}
	receipts := newConnectionReceipts(participant.receiptKey, &participant.receiptCounters,
		media.ReceiptBinding{Session: grant.session, Node: node.NodeID, Connection: connectionID, Nonce: grant.nonce},
		grant.interval, clock, count.Load, func(ctx context.Context, receipt string) error {
			return participant.sendReceipt(ctx, node, resource, token, receipt)
		})
	receipts.inbound = inbound
	go receipts.run(participant.ctx)
	return receipts
}

// sendReceipt delivers a receipt over the event channel when the participant has one open on that
// node (the same placement: a node re-placed under its id is another host), else to the resource.
func (participant *Participant) sendReceipt(ctx context.Context, node media.JoinEndpoint, resource, token, receipt string) error {
	participant.mu.Lock()
	sub := participant.sub
	participant.mu.Unlock()
	if sub != nil && sub.node.NodeID == node.NodeID && sameBase(sub.node.URL, node.URL) && sub.events.ReadyState() == webrtc.DataChannelStateOpen {
		_, err := participant.command(ctx, media.ReceiptCommand{CommandHeader: media.CommandHeader{Type: "receipt"}, Receipt: receipt})
		return err
	}
	return postReceipt(ctx, participant.config.HTTPClient, resource, token, receipt)
}

func sameBase(left, right string) bool {
	a, errA := media.NodeBaseURL(left)
	b, errB := media.NodeBaseURL(right)
	return errA == nil && errB == nil && a == b
}

// signLast sends the last receipt of every connection before the participant leaves, together and
// for a moment at most.
func (participant *Participant) signLast() {
	participant.mu.Lock()
	var all []*connectionReceipts
	if participant.sub != nil {
		all = append(all, participant.sub.receipts)
	}
	publications := append([]*Publication{}, participant.publications...)
	participant.mu.Unlock()
	for _, publication := range publications {
		publication.mu.Lock()
		all = append(all, publication.receipts)
		publication.mu.Unlock()
	}
	var wait sync.WaitGroup
	for _, receipts := range all {
		if receipts == nil {
			continue
		}
		wait.Add(1)
		go func() {
			defer wait.Done()
			receipts.finish()
		}()
	}
	wait.Wait()
}

// closedElsewhere handles a connection_closed that names another connection than the event channel's
// (spec 8.4): the publication it names is opened again, alone; a connection replaced since is ignored.
// Without an id, or with its own, it is the event connection.
func (participant *Participant) closedElsewhere(sub *subscriber, connectionID *string) bool {
	own := sub.receipts != nil
	if connectionID == nil || (own && sub.receipts.binding.Connection == *connectionID) {
		return false
	}
	participant.mu.Lock()
	publications := append([]*Publication{}, participant.publications...)
	participant.mu.Unlock()
	for _, publication := range publications {
		publication.mu.Lock()
		named := publication.receipts != nil && publication.receipts.binding.Connection == *connectionID
		publication.mu.Unlock()
		if named {
			go publication.republish()
			return true
		}
	}
	// Holding no receipts for the event connection, its id is not known here: it may be this one.
	return own
}
