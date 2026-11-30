package participant

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pion/interceptor"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"

	mc "github.com/Beam-Network/beam-sdk-public/sdks/go/internal/mediacontracts"
	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
)

const testSession = "msn_test0000000000000000000000"

var testBinding = media.ReceiptBinding{Session: testSession, Node: "sfu-1", Connection: "c_5Wq0mYb1kT3xZ8aR", Nonce: "n0nce-subscribe-0001"}

func loadVectors(t *testing.T, name string, out any) {
	t.Helper()
	data, err := os.ReadFile("../../internal/mediacontracts/testdata/vectors/" + name)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, out); err != nil {
		t.Fatal(err)
	}
}

func TestReceiptSignVectors(t *testing.T) {
	var file struct {
		Keys struct {
			Client struct {
				Seed string `json:"seed"`
			} `json:"client"`
		} `json:"keys"`
		Sign []struct {
			Name    string        `json:"name"`
			Receipt media.Receipt `json:"receipt"`
			Value   string        `json:"value"`
		} `json:"sign"`
	}
	loadVectors(t, "beam-media-receipt-v1.json", &file)
	seed, _ := hex.DecodeString(file.Keys.Client.Seed)
	private := ed25519.NewKeyFromSeed(seed)
	for _, vector := range file.Sign {
		if value, err := media.SignReceipt(vector.Receipt, private); err != nil || value != vector.Value {
			t.Fatalf("%s: %v %s", vector.Name, err, value)
		}
	}
}

// The meter counts what the contract calls media bytes: header, CSRCs, extensions and payload of a
// packet received the first time, no padding, no RTX, no FEC.
func TestMeterCountsMediaBytes(t *testing.T) {
	var file struct {
		RTPPackets []struct {
			Name, Packet, Stream string
			Repeat               bool
			Expect               *struct {
				MediaBytes int64 `json:"media_bytes"`
			}
		} `json:"rtp_packets"`
	}
	loadVectors(t, "media-usage-definitions-v1.json", &file)
	mimes := map[string]string{"media": webrtc.MimeTypeVP8, "rtx": "video/rtx", "fec": "video/ulpfec"}
	for _, vector := range file.RTPPackets {
		if vector.Stream == "rtx_recovered" {
			continue // at a node's ingress only: to a client an RTX packet is overhead
		}
		packet, _ := hex.DecodeString(vector.Packet)
		meter := &connectionMeter{}
		reader := meter.BindRemoteStream(&interceptor.StreamInfo{MimeType: mimes[vector.Stream]},
			interceptor.RTPReaderFunc(func(buffer []byte, attributes interceptor.Attributes) (int, interceptor.Attributes, error) {
				return copy(buffer, packet), attributes, nil
			}))
		buffer := make([]byte, 1500)
		if vector.Repeat {
			_, _, _ = reader.Read(buffer, nil)
			meter.received.Store(0)
		}
		_, _, _ = reader.Read(buffer, nil)
		want := int64(0)
		if vector.Expect != nil {
			want = vector.Expect.MediaBytes
		}
		if got := meter.received.Load(); got != want {
			t.Errorf("%s: %d media bytes, want %d", vector.Name, got, want)
		}
	}
	meter := &connectionMeter{}
	writer := meter.BindLocalStream(&interceptor.StreamInfo{MimeType: webrtc.MimeTypeOpus},
		interceptor.RTPWriterFunc(func(header *rtp.Header, payload []byte, _ interceptor.Attributes) (int, error) {
			return header.MarshalSize() + len(payload), nil
		}))
	header := &rtp.Header{Version: 2}
	if err := header.SetExtension(1, []byte{9}); err != nil {
		t.Fatal(err)
	}
	_, _ = writer.Write(header, make([]byte, 100), nil)
	if got := meter.sent.Load(); got != int64(header.MarshalSize()+100) || header.MarshalSize() <= 12 {
		t.Fatalf("sent %d", got)
	}
}

func TestSequenceWindow(t *testing.T) {
	var window sequenceWindow
	for _, step := range []struct {
		sequence uint16
		repeat   bool
	}{{65534, false}, {65535, false}, {1, false}, {0, false}, {0, true}, {65535, true}, {1, true}, {900, false}, {2, false}, {2, true},
		{3000, false}, {1, true}, {2990, false}} {
		if got := window.repeat(step.sequence); got != step.repeat {
			t.Fatalf("%d: repeat %v", step.sequence, got)
		}
	}
}

// node is the receipt side of a node, at the test's clock.
type receiptHarness struct {
	receipts *connectionReceipts
	node     *mc.ReceiptConnection
	clock    *connectedClock
	start    time.Time
	bytes    int64
	sent     []media.Receipt
	fail     error
}

func newReceiptHarness(t *testing.T) *receiptHarness {
	t.Helper()
	key := newReceiptKey()
	h := &receiptHarness{clock: &connectedClock{}, start: time.Now()}
	h.node = mc.NewReceiptConnection(testBinding, key.public, 0)
	h.receipts = newConnectionReceipts(key, &receiptCounters{}, testBinding, 20*time.Second, h.clock, func() int64 { return h.bytes },
		func(_ context.Context, value string) error {
			receipt, err := media.ParseReceipt(value)
			if err != nil {
				return err
			}
			h.sent = append(h.sent, receipt)
			if h.fail != nil {
				return h.fail
			}
			_, err = h.node.Accept(value, h.receipts.lastSent.Sub(h.start).Milliseconds(), receipt.ConnectedMS, receipt.MediaBytes)
			return err
		})
	h.receipts.lastSent = h.start
	return h
}

func (h *receiptHarness) at(offset time.Duration) time.Time { return h.start.Add(offset) }

func (h *receiptHarness) sign(offset time.Duration) {
	h.receipts.sign(context.Background(), h.at(offset), false)
}

// Totals are cumulative, an ICE outage leaves a hole, and a node that enforces receipts never refuses
// a participant that signs once a minute.
func TestReceiptsOfAConnection(t *testing.T) {
	h := newReceiptHarness(t)
	h.clock.set(true, h.at(0))
	for minute := 1; minute <= 4; minute++ {
		if minute == 3 {
			h.clock.set(false, h.at(130*time.Second))
			h.clock.set(true, h.at(141500*time.Millisecond)) // the ICE restart keeps the connection
		}
		h.bytes = int64(minute) * 5_000_000
		h.sign(time.Duration(minute) * time.Minute)
		if refusal := h.node.Refusal(int64(minute) * 60_000); refusal != "" {
			t.Fatalf("minute %d: %s", minute, refusal)
		}
	}
	want := []media.Receipt{}
	for index, connected := range []int64{60_000, 120_000, 168_500, 228_500} {
		want = append(want, media.Receipt{Session: testBinding.Session, Node: testBinding.Node, Connection: testBinding.Connection,
			Nonce: testBinding.Nonce, Sequence: int64(index + 1), ConnectedMS: connected, MediaBytes: int64(index+1) * 5_000_000})
	}
	for index := range want {
		if h.sent[index] != want[index] {
			t.Fatalf("receipt %d: %+v, want %+v", index, h.sent[index], want[index])
		}
	}
	if h.receipts.counters.accepted.Load() != 4 || h.receipts.counters.failed.Load() != 0 {
		t.Fatalf("counters %+v", h.receipts.counters)
	}
}

func TestReceiptsAreBoundedAndNeverBlock(t *testing.T) {
	h := newReceiptHarness(t)
	h.clock.set(true, h.at(0))
	h.sign(3 * time.Second) // not twice in 5 s
	if len(h.sent) != 0 {
		t.Fatal("a receipt within 5 s")
	}
	release := make(chan struct{})
	inFlight := make(chan struct{})
	h.receipts.send = func(context.Context, string) error {
		close(inFlight)
		<-release
		return nil
	}
	go h.sign(20 * time.Second)
	<-inFlight
	h.sign(40 * time.Second) // one at a time: returns at once
	started := time.Now()
	h.receipts.lastSent = h.at(-time.Hour)
	h.receipts.finish() // the last receipt of a leave holds it for a moment at most
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("finish took %v", elapsed)
	}
	close(release)
}

func TestReceiptsStopWhereTheNodeKnowsNoConnection(t *testing.T) {
	h := newReceiptHarness(t)
	h.clock.set(true, h.at(0))
	h.fail = &CommandError{Code: "rate_limited"}
	h.sign(20 * time.Second)
	h.fail = &media.RequestError{Status: 404, Code: "receipt_unbound"}
	h.sign(40 * time.Second)
	h.fail = nil
	h.sign(60 * time.Second)
	if len(h.sent) != 2 || h.receipts.counters.failed.Load() != 2 || !h.receipts.stopped() {
		t.Fatalf("%d sent, %d failed", len(h.sent), h.receipts.counters.failed.Load())
	}
}

// Nothing is signed before the connection was connected; a node that does not know it yet, or a receipt it
// refused, is tried again at the next interval.
func TestReceiptsWaitForTheConnectionAndTryAgain(t *testing.T) {
	h := newReceiptHarness(t)
	h.sign(40 * time.Second)
	if len(h.sent) != 0 {
		t.Fatal("signed before the connection")
	}
	h.clock.set(true, h.at(41*time.Second))
	for index, code := range []string{"receipt_connection", "receipt_invalid", "network_error", "receipt_connection"} {
		h.fail = &media.RequestError{Code: code}
		h.sign(time.Duration(60+20*index) * time.Second)
	}
	if len(h.sent) != 4 || h.receipts.stopped() || h.sent[3].Sequence != 4 {
		t.Fatalf("%d sent", len(h.sent))
	}
}

// Time with media arriving is connected whatever the state says (A2); a publication's holes are ICE's alone.
func TestConnectedTimeWithMediaArriving(t *testing.T) {
	for _, inbound := range []bool{true, false} {
		h := newReceiptHarness(t)
		h.receipts.inbound = inbound
		h.clock.set(true, h.at(0))
		h.bytes = 1_000
		h.sign(10 * time.Second)
		h.clock.set(false, h.at(12*time.Second))
		h.bytes = 2_000 // consent withheld, media arrives
		h.sign(15 * time.Second)
		h.sign(20 * time.Second) // nothing arrives: a hole
		want := int64(12_000)
		if inbound {
			want = 15_000
		}
		if len(h.sent) != 1 || h.sent[0].ConnectedMS != want {
			t.Fatalf("inbound %v: %+v", inbound, h.sent)
		}
	}
}

// The receipts of a node re-placed under its id go to its resource, not to the channel of the old placement.
func TestSameBase(t *testing.T) {
	for _, c := range []struct {
		left, right string
		same        bool
	}{{"https://a.example/v1/rtc/s/whep", "https://a.example/v1/rtc/s/whip", true}, {"https://a.example/x", "https://b.example/x", false},
		{"https://a.example:8443/x", "https://a.example/x", false}, {"", "", false}} {
		if got := sameBase(c.left, c.right); got != c.same {
			t.Fatalf("%s %s: %v", c.left, c.right, got)
		}
	}
}

// A join refused for receipt_key is repeated at once without it, and the directory is not sent it again.
func TestJoinWithoutReceiptKeyOnAnOlderDirectory(t *testing.T) {
	var mu sync.Mutex
	var keys []bool
	directory := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(request.Body).Decode(&body)
		_, with := body["receipt_key"]
		mu.Lock()
		keys = append(keys, with)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if with {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"unknown_field","detail":null,"field":"receipt_key"}`))
			return
		}
		_, _ = w.Write([]byte(publishJoin))
	}))
	defer directory.Close()
	participant := &Participant{log: slog.New(slog.DiscardHandler), receiptKey: newReceiptKey(), config: Config{DirectoryURL: directory.URL,
		Token: StaticToken("bmt1.test"), HTTPClient: directory.Client(), ConnectTimeout: 5 * time.Second}}
	for range 2 {
		if _, join, err := participant.joinDirectory(context.Background()); err != nil || join.Receipts != nil {
			t.Fatalf("join: %v", err)
		}
	}
	if len(keys) != 3 || !keys[0] || keys[1] || keys[2] {
		t.Fatalf("receipt_key sent: %v", keys)
	}
	if participant.receiptKey.grantOf(media.JoinResponse{}, "bmt1.test") != nil {
		t.Fatal("a grant without receipts")
	}
}

// A failed POST is logged with its endpoint: never with the grant.
func TestPostSDPErrorHidesTheGrant(t *testing.T) {
	_, err := postSDP(context.Background(), &http.Client{}, "http://127.0.0.1:1/v1/rtc/x/whep", "bmt1.secret", "v=0", nil,
		&receiptGrant{value: "brg1.secret.secret"})
	if err == nil || strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "receipt_grant") {
		t.Fatalf("error: %v", err)
	}
}

// testNode is a directory and an SFU that bind grants, with Pion on the node side.
type testNode struct {
	t        *testing.T
	server   *httptest.Server
	grantKey ed25519.PrivateKey
	tokens   ed25519.PrivateKey

	mu       sync.Mutex
	joins    []media.JoinRequest
	bound    map[string]*mc.ReceiptConnection
	accepted map[string][]media.Receipt
	by       map[string]int
	channels []*webrtc.DataChannel
	seq      map[*webrtc.DataChannel]int64
	sent     int64 // media bytes sent to the subscriber
	received int64 // media bytes received from the publisher
	pcs      []*webrtc.PeerConnection
	next     int
}

func newTestNode(t *testing.T) *testNode {
	_, grantKey, _ := ed25519.GenerateKey(nil)
	_, tokens, _ := ed25519.GenerateKey(nil)
	node := &testNode{t: t, grantKey: grantKey, tokens: tokens, bound: map[string]*mc.ReceiptConnection{}, accepted: map[string][]media.Receipt{},
		by: map[string]int{}, seq: map[*webrtc.DataChannel]int64{}}
	node.server = httptest.NewServer(http.HandlerFunc(node.serve))
	t.Cleanup(func() {
		node.server.Close()
		node.mu.Lock()
		defer node.mu.Unlock()
		for _, pc := range node.pcs {
			_ = pc.Close()
		}
	})
	return node
}

func (node *testNode) token() string {
	now := time.Now().Unix()
	token, err := mc.MintToken(mc.TokenClaims{Audience: "beam-media", KeyID: "test-key", Project: "mprj_test0000000000000000000000", Session: testSession,
		Role: "publish", Identity: "bot-1", IssuedAt: now, Expires: now + 3600, Nonce: "n0nce-participant-01"}, node.tokens)
	if err != nil {
		node.t.Fatal(err)
	}
	return token
}

func (node *testNode) serve(w http.ResponseWriter, request *http.Request) {
	body, _ := io.ReadAll(request.Body)
	token := strings.TrimPrefix(request.Header.Get("Authorization"), "Bearer ")
	answer := func(status int, value any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(value)
	}
	switch path := request.URL.Path; {
	case path == "/v1/media/join":
		var join media.JoinRequest
		_ = json.Unmarshal(body, &join)
		node.mu.Lock()
		node.joins = append(node.joins, join)
		node.mu.Unlock()
		claims, _, _, _ := mc.ParseTokenUnverified(token)
		var response media.JoinResponse
		_ = json.Unmarshal([]byte(publishJoin), &response)
		response.Identity, response.Protection = claims.Identity, media.JoinResponse{}.Protection
		response.Protection.Mode = "public"
		endpoint := func(kind string) []media.JoinEndpoint {
			return []media.JoinEndpoint{{NodeID: "sfu-1", Role: "sfu", Region: "weur", URL: node.server.URL + "/v1/rtc/" + testSession + "/" + kind, Rank: 1}}
		}
		response.RTC.Publish, response.RTC.Subscribe = endpoint("whip"), endpoint("whep")
		response.Beacon.URL = node.server.URL + "/beacons"
		if join.ReceiptKey != nil {
			grant, err := mc.MintReceiptGrant(mc.ReceiptGrantFor(claims, "rgk-1", *join.ReceiptKey), node.grantKey)
			if err != nil {
				node.t.Error(err)
			}
			response.Receipts = &media.JoinReceipts{Grant: grant, IntervalMS: 5_000}
		}
		encoded, err := media.MarshalWire(response)
		if err != nil {
			node.t.Error(err)
		}
		_, _ = w.Write(encoded)
	case strings.HasSuffix(path, "/ice"):
		answer(404, map[string]any{"error": "not_found", "detail": nil})
	case strings.HasSuffix(path, "/whep") || strings.HasSuffix(path, "/whip"):
		node.open(w, request, token, string(body))
	case strings.HasSuffix(path, "/receipt"):
		var post media.ReceiptPost
		_ = json.Unmarshal(body, &post)
		if code := node.accept(post.Receipt, "http"); code != "" {
			answer(409, map[string]any{"error": code, "detail": nil})
			return
		}
		w.WriteHeader(204)
	default:
		w.WriteHeader(204)
	}
}

func (node *testNode) accept(value, by string) string {
	receipt, err := media.ParseReceipt(value)
	if err != nil {
		return "receipt_invalid"
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	connection := node.bound[receipt.Connection]
	if connection == nil {
		return "receipt_connection"
	}
	if _, err := connection.Accept(value, time.Now().UnixMilli(), 0, 0); err != nil {
		return mc.ReceiptWireError(err)
	}
	node.accepted[receipt.Connection] = append(node.accepted[receipt.Connection], receipt)
	node.by[by]++
	return ""
}

func (node *testNode) send(channel *webrtc.DataChannel, message map[string]any) {
	node.mu.Lock()
	node.seq[channel]++
	message["seq"], message["ts_ms"] = node.seq[channel], time.Now().UnixMilli()
	node.mu.Unlock()
	data, _ := json.Marshal(message)
	_ = channel.SendText(string(data))
}

func (node *testNode) open(w http.ResponseWriter, request *http.Request, token, offer string) {
	claims, _, _, _ := mc.ParseTokenUnverified(token)
	api, err := newAPI(false, media.OpusFmtpVoice)
	if err != nil {
		node.t.Error(err)
		return
	}
	pc, meter, err := api.newPeerConnection(webrtc.Configuration{})
	if err != nil {
		node.t.Error(err)
		return
	}
	whep := strings.HasSuffix(request.URL.Path, "/whep")
	node.mu.Lock()
	node.pcs = append(node.pcs, pc)
	node.next++
	connection := "c_" + strings.Repeat("0", 16) + string(rune('a'+node.next))
	node.mu.Unlock()
	if grants := request.URL.Query()["receipt_grant"]; len(grants) == 1 {
		grant, err := mc.VerifyReceiptGrant(grants[0], mc.ReceiptGrantContext{Keys: []mc.ReceiptGrantKey{{KeyID: "rgk-1",
			PublicKey: base64.RawURLEncoding.EncodeToString(node.grantKey.Public().(ed25519.PublicKey))}},
			Session: claims.Session, Nonce: claims.Nonce, Identity: claims.Identity, Role: claims.Role, Kind: "human", Now: time.Now().Unix()})
		if err != nil {
			node.t.Errorf("grant: %v", err)
		}
		node.mu.Lock()
		node.bound[connection] = mc.NewReceiptConnection(media.ReceiptBinding{Session: testSession, Node: "sfu-1", Connection: connection, Nonce: grant.Nonce},
			grant.Key, time.Now().UnixMilli())
		node.mu.Unlock()
		w.Header().Set(media.ReceiptConnectionHeader, connection)
	}
	var local *webrtc.TrackLocalStaticRTP
	if whep {
		pc.OnDataChannel(func(channel *webrtc.DataChannel) {
			channel.OnOpen(func() {
				node.mu.Lock()
				node.channels = append(node.channels, channel)
				node.mu.Unlock()
				node.send(channel, map[string]any{"type": "welcome", "participant_id": "p_0000000000000000000001", "identity": claims.Identity,
					"role": claims.Role, "session_id": testSession, "node_id": "sfu-1", "topology_epoch": 3, "participants": []any{}, "tracks": []any{},
					"listeners": 0, "snapshot_complete": true})
			})
			channel.OnMessage(func(message webrtc.DataChannelMessage) {
				var command map[string]any
				_ = json.Unmarshal(message.Data, &command)
				if command["type"] == "receipt" {
					if code := node.accept(command["receipt"].(string), "channel"); code != "" {
						node.send(channel, map[string]any{"type": "error", "id": command["id"], "code": code, "detail": nil})
						return
					}
				}
				node.send(channel, map[string]any{"type": "ack", "id": command["id"]})
			})
		})
		local, _ = webrtc.NewTrackLocalStaticRTP(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2}, "a", "a")
	} else {
		pc.OnTrack(func(track *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
			for {
				if _, _, err := track.ReadRTP(); err != nil {
					return
				}
				node.mu.Lock()
				node.received = meter.received.Load()
				node.mu.Unlock()
			}
		})
	}
	if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: offer}); err != nil {
		node.t.Error(err)
		return
	}
	if local != nil {
		if _, err := pc.AddTrack(local); err != nil {
			node.t.Error(err)
		}
	}
	description, _ := pc.CreateAnswer(nil)
	gathered := webrtc.GatheringCompletePromise(pc)
	_ = pc.SetLocalDescription(description)
	<-gathered
	if local != nil {
		go func() {
			for pc.ConnectionState() != webrtc.PeerConnectionStateConnected {
				if pc.ConnectionState() == webrtc.PeerConnectionStateClosed {
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
			for sequence := uint16(1); sequence <= 100; sequence++ {
				_ = local.WriteRTP(&rtp.Packet{Header: rtp.Header{Version: 2, SequenceNumber: sequence, Timestamp: uint32(sequence) * 960}, Payload: bytes.Repeat([]byte{7}, 100)})
				time.Sleep(10 * time.Millisecond)
			}
			node.mu.Lock()
			node.sent = meter.sent.Load()
			node.mu.Unlock()
		}()
	}
	w.Header().Set("Location", request.URL.Path+"/r_"+connection)
	w.WriteHeader(http.StatusCreated)
	_, _ = w.Write([]byte(pc.LocalDescription().SDP))
}

func eventually(t *testing.T, what string, limit time.Duration, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for !check() {
		if time.Now().After(deadline) {
			t.Fatalf("not in time: %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// End to end on Pion: the participant signs for its WHEP connection what it received and for its
// WHIP connection what it sent, to the byte, over the event channel; re-joins on receipt_missing with
// the same key; and logs no secret.
func TestParticipantReceiptsEndToEnd(t *testing.T) {

	node := newTestNode(t)
	var logs lockedBuffer
	token := node.token()
	connected := make(chan struct{}, 8)
	participant, err := Connect(context.Background(), Config{DirectoryURL: node.server.URL, Token: StaticToken(token), HTTPClient: node.server.Client(),
		AudioSlots: 1, VideoSlots: -1, Logger: slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Handlers: Handlers{OnConnected: func(media.Participant) { connected <- struct{}{} }, OnEncodedFrame: func(EncodedFrame) {}}})
	if err != nil {
		t.Fatal(err)
	}
	defer participant.Close()
	<-connected
	publication, err := participant.Publish(context.Background(), PublishOptions{Audio: &AudioOptions{}})
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for range 1000 {
			if publication.pc.ConnectionState() == webrtc.PeerConnectionStateConnected {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		for range 60 {
			_ = publication.Audio.WriteOpus(bytes.Repeat([]byte{5}, 80), 20*time.Millisecond, 30)
			time.Sleep(10 * time.Millisecond)
		}
	}()
	byBytes := func() (whep, whip *media.Receipt) {
		node.mu.Lock()
		defer node.mu.Unlock()
		for _, receipts := range node.accepted {
			for index := range receipts {
				receipt := receipts[index]
				if node.sent > 0 && receipt.MediaBytes == node.sent {
					whep = &receipt
				}
				if node.received > 0 && receipt.MediaBytes == node.received {
					whip = &receipt
				}
			}
		}
		return whep, whip
	}
	eventually(t, "receipts that agree with the node to the byte", 15*time.Second, func() bool {
		whep, whip := byBytes()
		return whep != nil && whip != nil && whep.Connection != whip.Connection
	})
	whep, whip := byBytes()
	if whep.ConnectedMS < 500 || whip.ConnectedMS < 500 || whep.Node != "sfu-1" || whep.Nonce != "n0nce-participant-01" {
		t.Fatalf("receipts %+v %+v", whep, whip)
	}
	if !participant.sub.receipts.inbound || publication.receipts.inbound {
		t.Fatal("media arrives on the WHEP connection only")
	}
	// (Never fails holding the node's lock: its cleanup takes it.)
	node.mu.Lock()
	byChannel, byHTTP := node.by["channel"], node.by["http"]
	channel, pc := node.channels[0], node.pcs[0]
	node.mu.Unlock()
	if byChannel < 2 || byHTTP != 0 {
		t.Fatalf("receipts came by the channel %d times, by HTTP %d", byChannel, byHTTP)
	}

	// A publication its node closed: opened again alone, with a new join that excludes nothing. A connection
	// the participant does not have is ignored.
	closed := map[string]any{"type": "connection_closed", "reason": "receipt_missing", "connection_id": whip.Connection}
	node.send(channel, closed)
	node.send(channel, map[string]any{"type": "connection_closed", "reason": "receipt_missing", "connection_id": "c_unknown000000000000"})
	eventually(t, "the publication opened again", 10*time.Second, func() bool {
		node.mu.Lock()
		defer node.mu.Unlock()
		return len(node.bound) == 3
	})
	node.send(channel, closed) // replaced since: nothing
	time.Sleep(300 * time.Millisecond)
	node.mu.Lock()
	bound, channels, joins := len(node.bound), len(node.channels), append([]media.JoinRequest{}, node.joins...)
	node.mu.Unlock()
	if bound != 3 || channels != 1 || len(joins) != 2 || len(joins[1].ExcludeNodeIDs) != 0 {
		t.Fatalf("after a refused publication: %d bound, %d channels, %d joins", bound, channels, len(joins))
	}
	select {
	case <-connected:
		t.Fatal("the event connection was replaced")
	default:
	}

	node.send(channel, map[string]any{"type": "connection_closed", "reason": "receipt_missing", "connection_id": whep.Connection})
	time.Sleep(50 * time.Millisecond)
	_ = pc.Close()
	select {
	case <-connected:
	case <-time.After(15 * time.Second):
		t.Fatal("no reconnect after receipt_missing")
	}
	node.mu.Lock()
	first, last := node.joins[0], node.joins[len(node.joins)-1]
	count := len(node.bound)
	node.mu.Unlock()
	if len(last.ExcludeNodeIDs) != 0 || first.ReceiptKey == nil || last.ReceiptKey == nil || *first.ReceiptKey != *last.ReceiptKey {
		t.Fatalf("re-join %+v", last)
	}
	if count != 4 {
		t.Fatalf("%d receipt-bound connections", count)
	}
	for _, secret := range []string{"brg1.", "bmr1.", token, *first.ReceiptKey} {
		if strings.Contains(logs.String(), secret) {
			t.Fatalf("a secret in the logs: %.12s", secret)
		}
	}
}

// Without AutoReconnect a publication its node refused fails, and the participant goes on.
func TestRefusedPublicationWithoutAutoReconnect(t *testing.T) {
	node := newTestNode(t)
	never := false
	failed := make(chan error, 1)
	participant, err := Connect(context.Background(), Config{DirectoryURL: node.server.URL, Token: StaticToken(node.token()), HTTPClient: node.server.Client(),
		AudioSlots: 1, VideoSlots: -1, AutoReconnect: &never, Logger: slog.New(slog.DiscardHandler),
		Handlers: Handlers{OnPublicationFailed: func(_ *Publication, err error) { failed <- err }}})
	if err != nil {
		t.Fatal(err)
	}
	defer participant.Close()
	publication, err := participant.Publish(context.Background(), PublishOptions{Audio: &AudioOptions{}})
	if err != nil {
		t.Fatal(err)
	}
	node.mu.Lock()
	channel := node.channels[0]
	node.mu.Unlock()
	node.send(channel, map[string]any{"type": "connection_closed", "reason": "receipt_missing", "connection_id": publication.receipts.binding.Connection})
	select {
	case <-failed:
	case <-time.After(5 * time.Second):
		t.Fatal("the publication did not fail")
	}
	if participant.closed.Load() {
		t.Fatal("the participant ended with its publication")
	}
}

// An id that names no publication is the event connection's own when the participant holds no receipts for it.
func TestClosedElsewhere(t *testing.T) {
	publication := &Publication{closed: true, receipts: &connectionReceipts{binding: media.ReceiptBinding{Connection: "c_2"}}}
	participant := &Participant{publications: []*Publication{publication}}
	publication.participant = participant
	bound, unbound := &subscriber{receipts: &connectionReceipts{binding: media.ReceiptBinding{Connection: "c_1"}}}, &subscriber{}
	one, two, other := "c_1", "c_2", "c_9"
	for _, c := range []struct {
		sub       *subscriber
		id        *string
		elsewhere bool
	}{{bound, nil, false}, {bound, &one, false}, {bound, &two, true}, {bound, &other, true}, {unbound, nil, false}, {unbound, &two, true}, {unbound, &other, false}} {
		if got := participant.closedElsewhere(c.sub, c.id); got != c.elsewhere {
			t.Fatalf("bound %v, id %v: %v", c.sub == bound, c.id, got)
		}
	}
}

// Receipts go to the resource when the participant has no event channel on that node.
func TestReceiptsPostToTheResource(t *testing.T) {
	var path, auth, body string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		data, _ := io.ReadAll(request.Body)
		path, auth, body = request.URL.Path, request.Header.Get("Authorization"), string(data)
		w.WriteHeader(204)
	}))
	defer server.Close()
	// An event channel on the same node id at another Worker: that placement does not know the connection.
	participant := &Participant{config: Config{HTTPClient: server.Client()},
		sub: &subscriber{node: media.JoinEndpoint{NodeID: "sfu-1", URL: "https://other.example/v1/rtc/s/whep"}}}
	err := participant.sendReceipt(context.Background(), media.JoinEndpoint{NodeID: "sfu-1", URL: server.URL}, server.URL+"/v1/rtc/s/whip/r_1", "bmt1.t", "bmr1.x")
	if err != nil || path != "/v1/rtc/s/whip/r_1/receipt" || auth != "Bearer bmt1.t" || body != `{"receipt":"bmr1.x"}` {
		t.Fatalf("%v %s %s %s", err, path, auth, body)
	}
	if code := receiptErrorCode(errors.Join(&media.RequestError{Code: "receipt_unbound"})); code != "receipt_unbound" {
		t.Fatal(code)
	}
}

type lockedBuffer struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (b *lockedBuffer) Write(data []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.Write(data)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.String()
}
