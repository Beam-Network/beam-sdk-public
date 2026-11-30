package bot

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
	"github.com/Beam-Network/beam-sdk-public/sdks/go/media/participant"
)

// A token URL gives no kind up front: Start reads it from the first (cached) token, without a
// second fetch; listening to everyone asks 32 audio slots.
func TestKindResolvedFromTokenURL(t *testing.T) {
	signer, _ := testSigner(t)
	token, err := MintBotToken(signer, media.MintOptions{Session: "msn_test", Role: media.RolePublish, Identity: "notes"})
	if err != nil {
		t.Fatal(err)
	}
	fetches := 0
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		fetches++
		_ = json.NewEncoder(writer).Encode(map[string]string{"token": token})
	}))
	defer server.Close()
	source, kind, err := NewTokenSource(TokenConfig{URL: server.URL, Identity: "notes"})
	if err != nil || kind != "" {
		t.Fatalf("kind %q before a fetch, %v", kind, err)
	}
	b := New(Config{Token: source, Listen: ListenAll()})
	resolved, err := b.resolveKind(context.Background())
	if err != nil || resolved != KindBot {
		t.Fatalf("resolved %q, %v", resolved, err)
	}
	if audio, _ := SlotsFor(b.config.Listen); audio != 32 {
		t.Fatalf("audio slots %d", audio)
	}
	_, _ = source(context.Background()) // what Connect does next
	if fetches != 1 {
		t.Fatalf("%d fetches, want 1 (cached)", fetches)
	}
}

func TestSlotsForIdentitySources(t *testing.T) {
	three := ParseListen("ann,bob,cy")
	if audio, video := SlotsFor(three.WithKinds("audio", "video")); audio != 12 || video != 3 {
		t.Fatalf("3 identities × 4 audio sources: %d, %d", audio, video)
	}
	if audio, _ := SlotsFor(Listen{Identities: make([]string, 9)}.WithKinds("audio")); audio != 32 {
		t.Fatalf("9 identities × 4 audio sources capped at 32: %d", audio)
	}
	if audio, _ := SlotsFor(Listen{Identities: make([]string, 10), Filter: participant.SubscriptionFilter{Sources: []string{"microphone", "screen_audio", "camera"}}}); audio != 20 {
		t.Fatalf("10 identities × 2 audio sources: %d", audio)
	}
	if audio, video := SlotsFor(three.WithKinds("video")); audio != -1 || video != 3 {
		t.Fatalf("video only: %d, %d", audio, video)
	}
}

func TestOthersPresentCountsListeners(t *testing.T) {
	for _, c := range []struct {
		humans    int
		listeners int64
		self      bool
		want      int
	}{{0, 0, false, 0}, {0, 3, false, 3}, {1, 2, false, 3}, {0, 1, true, 0}, {2, 1, true, 2}, {0, 0, true, 0}} {
		if got := othersPresent(c.humans, c.listeners, c.self); got != c.want {
			t.Fatalf("othersPresent(%d, %d, %v) = %d, want %d", c.humans, c.listeners, c.self, got, c.want)
		}
	}
}

type fakeTrack struct {
	writes [][]int16
	skips  []time.Duration
}

func (track *fakeTrack) WritePCM(samples []int16) error {
	track.writes = append(track.writes, samples)
	return nil
}
func (track *fakeTrack) SkipTime(gap time.Duration) { track.skips = append(track.skips, gap) }

func TestPacerMusicSilenceVoiceGaps(t *testing.T) {
	// Music: encoded silence every period while nothing plays (no application DTX).
	music := &fakeTrack{}
	musicPacer := &pacer{mixer: NewMixer(48000, 2), track: music, frame: 1920, continuous: true}
	for range 3 {
		_ = musicPacer.tick()
	}
	if len(music.writes) != 3 || len(music.skips) != 0 || music.writes[0][0] != 0 || len(music.writes[0]) != 1920 {
		t.Fatalf("music: %d writes, %d skips", len(music.writes), len(music.skips))
	}
	// Voice: nothing while silent, then the RTP timestamp jumps by the silence.
	voice := &fakeTrack{}
	mixer := NewMixer(48000, 1)
	voicePacer := &pacer{mixer: mixer, track: voice, frame: 960}
	for range 5 {
		_ = voicePacer.tick()
	}
	voicePacer.lost(300 * time.Millisecond)
	mixer.Input("voice", InputOptions{}).Write(constant(500, 960))
	_ = voicePacer.tick()
	if len(voice.writes) != 1 || len(voice.skips) != 1 || voice.skips[0] != 400*time.Millisecond {
		t.Fatalf("voice: %d writes, skips %v", len(voice.writes), voice.skips)
	}
}

func TestAudioOutCloseStopsPlayers(t *testing.T) {
	out := newAudioOut(New(Config{}), MusicProfile(0), nil)
	opened := make(chan context.Context, 1)
	blocking := Item{ID: "live", Open: func(ctx context.Context, _, _ int) (PCMSource, error) {
		opened <- ctx
		return &blockingSource{ctx: ctx}, nil
	}}
	player := out.Player("music", InputOptions{})
	player.Enqueue(blocking)
	player.Enqueue(blocking)
	ctx := <-opened
	out.Close()
	select {
	case <-ctx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("Close left the source running")
	}
	waitFor(t, "stopped", func() bool { return !player.Playing() })
	if len(player.State().Queue) != 0 {
		t.Fatal("queue kept")
	}
	// The voice player is created once, safely from several goroutines.
	done := make(chan *Player, 2)
	out2 := newAudioOut(New(Config{}), VoiceProfile(), nil)
	go func() { done <- out2.Voice() }()
	go func() { done <- out2.Voice() }()
	if <-done != <-done {
		t.Fatal("two voice players")
	}
}

// blockingSource is a live source: it blocks until its context ends (ffmpeg killed).
type blockingSource struct{ ctx context.Context }

func (source *blockingSource) Read([]int16) (int, error) {
	<-source.ctx.Done()
	return 0, source.ctx.Err()
}
func (source *blockingSource) Close() error { return nil }

// readOggPages returns each page's granule position and checks its CRC.
func readOggPages(t *testing.T, data []byte) []uint64 {
	t.Helper()
	var granules []uint64
	for len(data) > 0 {
		if !bytes.HasPrefix(data, []byte("OggS")) {
			t.Fatal("not an Ogg page")
		}
		segments := int(data[26])
		size := 27 + segments
		for _, lacing := range data[27 : 27+segments] {
			size += int(lacing)
		}
		page := append([]byte{}, data[:size]...)
		crc := binary.LittleEndian.Uint32(page[22:])
		binary.LittleEndian.PutUint32(page[22:], 0)
		if oggCRC(page) != crc {
			t.Fatal("bad page CRC")
		}
		granules = append(granules, binary.LittleEndian.Uint64(page[6:]))
		data = data[size:]
	}
	return granules
}

func TestOggGranulesFromRTPTimestamps(t *testing.T) {
	var out bytes.Buffer
	writer, err := NewOggOpusWriter(&out)
	if err != nil {
		t.Fatal(err)
	}
	frame := []byte{0xfc, 0x01, 0x02} // CELT 20 ms, stereo
	base := uint32(0xffffff00)        // the RTP timestamp wraps during the stream
	for _, ts := range []uint32{base, base + 960, base + 960 + 48000, base + 960 + 48000 + 960} {
		if err := writer.Write(frame, false, ts); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	granules := readOggPages(t, out.Bytes())
	want := []uint64{0, 0, 312 + 960, 312 + 1920, 312 + 49920, 312 + 50880}
	if len(granules) != len(want) {
		t.Fatalf("granules %v", granules)
	}
	for i := range want {
		if granules[i] != want[i] {
			t.Fatalf("granules %v, want %v (the 1 s gap kept)", granules, want)
		}
	}
	if OpusSamples([]byte{0x18}) != 2880 || OpusSamples([]byte{0xfd}) != 1920 || OpusSamples([]byte{0xfb, 0x03}) != 2880 {
		t.Fatal("OpusSamples")
	}
	if _, err := exec.LookPath("ffprobe"); err == nil {
		path := filepath.Join(t.TempDir(), "a.ogg")
		_ = os.WriteFile(path, out.Bytes(), 0o644)
		probe, err := exec.Command("ffprobe", "-v", "error", "-show_entries", "stream=codec_name,channels", "-of", "csv=p=0", path).Output()
		if err != nil || strings.TrimSpace(string(probe)) != "opus,2" {
			t.Fatalf("ffprobe: %q %v", probe, err)
		}
	}
}

func TestRecorderConsentAndFinish(t *testing.T) {
	b := New(Config{})
	consent := NewConsent(b)
	rec, err := NewRecorder(b, RecorderConfig{Directory: t.TempDir(), Consent: consent})
	if err != nil {
		t.Fatal(err)
	}
	audio := encodedFrame("audio", time.Now(), false)
	audio.Codec = "opus"
	rec.Frame(audio)
	if len(rec.writers) != 0 {
		t.Fatal("recorded before consent was settled")
	}
	consent.settle()
	rec.Frame(audio)
	if len(rec.writers) != 1 {
		t.Fatal("not recording once granted")
	}
	names, err := rec.Finish("msn_1")
	if err != nil || len(names) != 2 {
		t.Fatalf("finish %v %v", names, err)
	}
	audio.Track.TrackID = "t_late"
	rec.Frame(audio)
	rec.Event("participant_left", "ann", "", "")
	if len(rec.writers) != 0 || len(rec.man.Events) != 0 {
		t.Fatal("frames or events kept after Finish")
	}
	// Refused: never granted.
	refused := NewConsent(New(Config{}), ActivityRecording)
	refused.refused = true
	refused.settle()
	if refused.Granted() {
		t.Fatal("refused consent granted")
	}
}

func TestConsentUpdatesUnderLock(t *testing.T) {
	consent := NewConsent(New(Config{}), ActivityTranscribing)
	done := make(chan error, 2)
	go func() { done <- consent.Start(context.Background(), ActivityRecording) }()
	go func() { done <- consent.Start(context.Background(), ActivityAssisting) }()
	_, _ = <-done, <-done
	if got := consent.Activities(); len(got) != 3 {
		t.Fatalf("concurrent starts lost one: %v", got)
	}
	_ = consent.Stop(context.Background(), ActivityTranscribing)
	if err := consent.Start(context.Background(), "dancing"); err == nil || len(consent.Activities()) != 2 {
		t.Fatalf("invalid activity: %v %v", err, consent.Activities())
	}
}

func TestControlRobustness(t *testing.T) {
	control, _ := newTestControl(t)
	calls := 0
	control.Router.Handle("slow", func(ctx context.Context, _ Command) (any, error) {
		calls++
		if calls == 1 {
			return nil, ctx.Err()
		}
		return "done", nil
	})
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if result := control.run(canceled, Command{ID: "cmd_slow", Name: "slow"}); result.OK || result.Error.Code != "canceled" {
		t.Fatalf("canceled run %+v", result)
	}
	if result := control.run(context.Background(), Command{ID: "cmd_slow", Name: "slow"}); !result.OK || calls != 2 {
		t.Fatalf("a canceled command was cached: %+v", result)
	}
	// Start binds the address before returning: a busy address fails loudly.
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	control.config.Addr = busy.Addr().String()
	if err := control.Start(New(Config{})); err == nil {
		t.Fatal("busy control address accepted")
	}
}

func TestHostPolicy(t *testing.T) {
	lookup := func(_ context.Context, host string) ([]net.IP, error) {
		switch host {
		case "cdn.example.com":
			return []net.IP{net.IPv4(93, 184, 216, 34)}, nil // a public address, built so no literal ships
		case "internal.example.com":
			return []net.IP{net.ParseIP("10.0.0.5")}, nil
		}
		return nil, errors.New("no such host")
	}
	policy := HostPolicy{LookupIP: lookup}
	for input, ok := range map[string]bool{
		"https://cdn.example.com/a.mp3": true, "https://internal.example.com/a.mp3": false, "http://127.0.0.1:8080/x": false,
		"http://[::1]/x": false, "http://169.254.169.254/latest": false, "rtmp://" + net.IPv4(100, 64, 1, 2).String() + "/live": false, "https://nowhere.test/": false,
	} {
		if err := policy.Check(context.Background(), input); (err == nil) != ok {
			t.Fatalf("%s: %v", input, err)
		}
	}
	allow := HostPolicy{Allow: []string{"example.com"}, Deny: []string{"bad.example.com"}, AllowPrivate: true}
	for input, ok := range map[string]bool{"https://cdn.example.com/a": true, "https://bad.example.com/a": false,
		"https://example.org/a": false, "https://notexample.com/a": false} {
		if err := allow.Check(context.Background(), input); (err == nil) != ok {
			t.Fatalf("allow list %s: %v", input, err)
		}
	}
	router := NewRouter()
	RegisterPlayer(router, NewPlayer(NewMixer(48000, 2), "music", InputOptions{}), PlayerCommandOptions{Hosts: policy})
	if result := router.Dispatch(context.Background(), Command{ID: "c", Name: CommandPlay, Args: json.RawMessage(`{"url":"http://127.0.0.1/a.mp3"}`)}); result.OK || result.Error.Code != "forbidden" {
		t.Fatalf("play of a loopback URL: %+v", result)
	}
}

func TestDeliveryLimitAndUploadURL(t *testing.T) {
	// Deliveries need a secret unless explicitly unsigned.
	if err := (&Delivery{URL: "http://127.0.0.1:1"}).Send(context.Background(), EventCaption, nil); !errors.Is(err, ErrNoDeliverySecret) {
		t.Fatalf("unsigned delivery: %v", err)
	}
	// Limit cuts on characters, never inside a UTF-8 sequence.
	turns := NewTurns(TurnsConfig{MaxAnswerChars: 10})
	if got := turns.Limit("日本語のテキストはとても長いです"); got != "日本語のテキストはと…" {
		t.Fatalf("limit %q", got)
	}
	// A presigned URL keeps its query.
	if got, _ := uploadURL("https://bucket.example/rec/42/?X-Sig=abc&exp=1", "a.ogg"); got != "https://bucket.example/rec/42/a.ogg?X-Sig=abc&exp=1" {
		t.Fatalf("upload URL %s", got)
	}
}

func TestTTSStreamIdleTimeout(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		_, _ = writer.Write(make([]byte, 4800))
		writer.(http.Flusher).Flush()
		select { // then stalls
		case <-request.Context().Done():
		case <-release:
		}
	}))
	defer server.Close()
	defer close(release)
	tts := &TTS{Endpoint: Endpoint{BaseURL: server.URL}, IdleTimeout: 100 * time.Millisecond}
	source, err := tts.SpeechItem("s", "hi").Open(context.Background(), 48000, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	started := time.Now()
	buffer := make([]int16, 100000)
	for {
		if _, err := source.Read(buffer); err != nil {
			break
		}
		if time.Since(started) > 3*time.Second {
			t.Fatal("a stalled speech stream never ended")
		}
	}
}
