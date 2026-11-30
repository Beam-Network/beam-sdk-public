package bot

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// The source policy settings are loaded like every kit setting (environment, or action config).
func TestHostPolicyFromLoadedSettings(t *testing.T) {
	t.Setenv("BEAM_BOT_SOURCE_ALLOW_HOSTS", "cdn.example.com, radio.example")
	t.Setenv("BEAM_BOT_SOURCE_DENY_HOSTS", "bad.cdn.example.com")
	t.Setenv("BEAM_BOT_SOURCE_ALLOW_PRIVATE", "true")
	policy := HostPolicyFromSettings(LoadSettings(nil, nil))
	if strings.Join(policy.Allow, "|") != "cdn.example.com|radio.example" || strings.Join(policy.Deny, "|") != "bad.cdn.example.com" || !policy.AllowPrivate {
		t.Fatalf("policy from the environment %+v", policy)
	}
	if policy.Check(context.Background(), "https://bad.cdn.example.com/a.mp3") == nil || policy.Check(context.Background(), "https://other.example/a.mp3") == nil {
		t.Fatal("the loaded lists are not applied")
	}
	fromConfig := HostPolicyFromSettings(LoadSettings(map[string]any{"config": map[string]any{
		"sourceAllowHosts": "a.example", "sourceDenyHosts": "b.example", "sourceAllowPrivate": "false"}}, nil))
	if strings.Join(fromConfig.Allow, "") != "a.example" || strings.Join(fromConfig.Deny, "") != "b.example" || fromConfig.AllowPrivate {
		t.Fatalf("policy from the action config %+v", fromConfig)
	}
}

func TestHealthCarriesNoSessionID(t *testing.T) {
	recorder := httptest.NewRecorder()
	New(Config{}).Mux().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	var body map[string]any
	_ = json.Unmarshal(recorder.Body.Bytes(), &body)
	if recorder.Code != 503 || body["state"] != StateStarting || body["participants"] != float64(0) || len(body) != 3 {
		t.Fatalf("health %d %v", recorder.Code, body)
	}
}

func TestInferenceKeyGoesToItsOwnURL(t *testing.T) {
	_, chat, _ := AIFromSettings(LoadSettings(map[string]any{"config": map[string]any{"inferenceUrl": "https://inference.example/v1"},
		"secrets": map[string]any{"BEAM_INFERENCE_API_KEY": "beam-key", "BEAM_BOT_LLM_API_KEY": "other-key"}}, nil))
	if chat == nil || chat.BaseURL != "https://inference.example/v1" || chat.APIKey != "beam-key" {
		t.Fatalf("inference chat %+v", chat)
	}
	_, chat, _ = AIFromSettings(LoadSettings(map[string]any{"config": map[string]any{"inferenceUrl": "https://inference.example/v1",
		"llmUrl": "https://llm.example/v1"}, "secrets": map[string]any{"BEAM_INFERENCE_API_KEY": "beam-key", "BEAM_BOT_LLM_API_KEY": "other-key"}}, nil))
	if chat.BaseURL != "https://llm.example/v1" || chat.APIKey != "other-key" {
		t.Fatalf("llm chat %+v", chat)
	}
}

// bot.recording data: {format, bytes, duration_ms, location, track_id?, identity?}, the location
// without the presigned query.
func TestRecordingData(t *testing.T) {
	data, _ := json.Marshal(NewRecordingData("https://bucket.example/r/clip.ogg?X-Amz-Signature=abc", 4, "ogg", 60_000, "", "ann"))
	if string(data) != `{"format":"ogg","bytes":4,"duration_ms":60000,"location":"https://bucket.example/r/clip.ogg","identity":"ann"}` {
		t.Fatalf("recording data %s", data)
	}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) { _, _ = io.Copy(io.Discard, request.Body) }))
	defer server.Close()
	b := New(Config{})
	dir := t.TempDir()
	rec, err := NewRecorder(b, RecorderConfig{Directory: dir})
	if err != nil {
		t.Fatal(err)
	}
	frame := encodedFrame("audio", time.Now(), false)
	frame.Codec, frame.Data, frame.Track.Source = "opus", []byte{0xfc, 1, 2}, "microphone"
	for i, ts := range []uint32{1000, 1960, 1000 + 48000} { // 1 s with a gap
		frame.RTPTimestamp = ts
		frame.ReceivedAt = time.Now().Add(time.Duration(i) * time.Second)
		rec.Frame(frame)
	}
	names, err := rec.Finish("msn_1")
	if err != nil {
		t.Fatal(err)
	}
	uploaded, err := Uploader{BaseURL: server.URL + "/r/?sig=1"}.UploadFiles(context.Background(), dir, names)
	if err != nil || len(uploaded) != 2 || strings.Contains(uploaded[0].Location, "sig") {
		t.Fatalf("uploaded %+v %v", uploaded, err)
	}
	recordings := rec.Recordings(uploaded)
	if len(recordings) != 1 || recordings[0].Format != "ogg" || recordings[0].DurationMS != 1020 || recordings[0].Identity != "ann" ||
		recordings[0].TrackID != "t_1" || recordings[0].Bytes <= 0 || !strings.HasPrefix(recordings[0].Location, server.URL+"/r/ann-") {
		t.Fatalf("recordings %+v", recordings)
	}
}

func TestDeliveryRetriesOnlyTransientAnswers(t *testing.T) {
	for status, attempts := range map[int]int32{302: 1, 404: 1, 408: 2, 429: 2, 503: 2} {
		var count int32
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
			count++
			if status == 302 {
				writer.Header().Set("Location", "/elsewhere")
			}
			writer.WriteHeader(status)
		}))
		client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		delivery := &Delivery{URL: server.URL, Secret: testSecret, Retries: []time.Duration{time.Millisecond}, HTTPClient: client}
		_ = delivery.Send(context.Background(), EventSummary, SummaryData("notes"))
		server.Close()
		if count != attempts {
			t.Fatalf("HTTP %d: %d attempts, want %d", status, count, attempts)
		}
	}
	var transcript Transcript
	transcript.Add(Entry{Identity: "ann", Text: "hi"})
	if data, _ := json.Marshal(TranscriptData(&transcript)); !strings.HasPrefix(string(data), `{"entries":[{"participant_id":"","identity":"ann"`) {
		t.Fatalf("transcript data %s", data)
	}
}

func TestPlayAndSayArguments(t *testing.T) {
	router := NewRouter()
	RegisterPlayer(router, NewPlayer(NewMixer(48000, 2), "music", InputOptions{}), PlayerCommandOptions{Hosts: HostPolicy{AllowPrivate: true}})
	for _, url := range []string{"ftp://host.example/a.mp3", "file:///etc/passwd", "gopher://x/", "https:///nohost"} {
		result := router.Dispatch(context.Background(), Command{ID: "c", Name: CommandPlay, Args: json.RawMessage(`{"url":"` + url + `"}`)})
		if result.OK || result.Error.Code != "invalid_args" {
			t.Fatalf("play %s: %+v", url, result)
		}
	}
	out := newAudioOut(New(Config{}), VoiceProfile(), nil)
	RegisterSay(router, out, &TTS{Endpoint: Endpoint{BaseURL: "http://127.0.0.1:1"}})
	say := func(text string) Result {
		args, _ := json.Marshal(map[string]string{"text": text})
		return router.Dispatch(context.Background(), Command{ID: "s" + text[:1], Name: CommandSay, Args: args})
	}
	if result := say(strings.Repeat("é", 4000)); !result.OK {
		t.Fatalf("4,000 characters refused: %+v", result)
	}
	out.Voice().Stop()
	if result := say(strings.Repeat("é", 4001)); result.OK {
		t.Fatal("4,001 characters accepted")
	}
}

func TestOggEmptyStreamEndsWithoutSegment(t *testing.T) {
	var out bytes.Buffer
	writer, _ := NewOggOpusWriter(&out)
	_ = writer.Close()
	data := out.Bytes()
	granules := readOggPages(t, data)
	last := data[len(data)-27:]
	if len(granules) != 3 || last[5] != 0x04 || last[26] != 0 {
		t.Fatalf("pages %v, last header %x", granules, last)
	}
}

// A paused voice player does not read its speech stream: the idle deadline must not end it.
func TestSpeechNotTimedWhilePaused(t *testing.T) {
	second := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		_, _ = writer.Write(make([]byte, 4800))
		writer.(http.Flusher).Flush()
		<-second
		_, _ = writer.Write(make([]byte, 4800))
	}))
	defer server.Close()
	tts := &TTS{Endpoint: Endpoint{BaseURL: server.URL}, IdleTimeout: 50 * time.Millisecond}
	source, err := tts.SpeechItem("s", "hi").Open(context.Background(), 24000, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	buffer := make([]int16, 2400)
	if n, err := source.Read(buffer); err != nil || n == 0 {
		t.Fatalf("first read %d %v", n, err)
	}
	time.Sleep(200 * time.Millisecond) // paused: nothing reads
	close(second)
	total := 0
	for {
		n, err := source.Read(buffer)
		total += n
		if err != nil {
			if err != io.EOF {
				t.Fatalf("the stream ended while paused: %v", err)
			}
			break
		}
	}
	if total < 2400 {
		t.Fatalf("read %d samples after the pause", total)
	}
}
