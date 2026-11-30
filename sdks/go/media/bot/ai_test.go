package bot

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestSTTJSONAndStreaming(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/v1/audio/transcriptions" || request.Header.Get("Authorization") != "Bearer sk-test" {
			http.Error(writer, "bad route", 404)
			return
		}
		file, header, err := request.FormFile("file")
		if err != nil || header.Filename != "speech.wav" || request.FormValue("model") != "whisper-small" || request.FormValue("language") != "fr" {
			http.Error(writer, "bad form", 400)
			return
		}
		data, _ := io.ReadAll(file)
		if string(data[:4]) != "RIFF" || binary.LittleEndian.Uint32(data[24:]) != 16000 {
			http.Error(writer, "not a 16 kHz WAV", 400)
			return
		}
		if request.FormValue("stream") == "true" {
			writer.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(writer, "data: {\"type\":\"transcript.text.delta\",\"delta\":\"bon\"}\n\n")
			fmt.Fprint(writer, "data: {\"type\":\"transcript.text.delta\",\"delta\":\"jour\"}\n\n")
			fmt.Fprint(writer, "data: {\"type\":\"transcript.text.done\",\"text\":\"bonjour\"}\n\n")
			return
		}
		writer.Header().Set("Content-Type", "application/json")
		fmt.Fprint(writer, `{"text":" bonjour "}`)
	}))
	defer server.Close()
	stt := &STT{Endpoint: Endpoint{BaseURL: server.URL + "/v1/", Model: "whisper-small", APIKey: "sk-test"}, Language: "fr"}
	pcm := sine(16000, 1, 200, 0.5, 4000)
	if text, err := stt.Transcribe(context.Background(), pcm, 16000, 1, nil); err != nil || text != "bonjour" {
		t.Fatalf("json: %q %v", text, err)
	}
	stt.Stream = true
	var deltas []string
	text, err := stt.Transcribe(context.Background(), pcm, 16000, 1, func(delta string) { deltas = append(deltas, delta) })
	if err != nil || text != "bonjour" || strings.Join(deltas, "|") != "bon|jour" {
		t.Fatalf("stream: %q %v %v", text, deltas, err)
	}
	stt.APIKey = "wrong"
	var aiErr *AIError
	if _, err := stt.Transcribe(context.Background(), pcm, 16000, 1, nil); !errors.As(err, &aiErr) || aiErr.Status != 404 {
		t.Fatalf("error %v", err)
	}
}

// The model streams a tool call in pieces; Run executes it and asks again with the result.
func TestChatStreamingWithTools(t *testing.T) {
	round := 0
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		var body struct {
			Model    string           `json:"model"`
			Stream   bool             `json:"stream"`
			Messages []ChatMessage    `json:"messages"`
			Tools    []map[string]any `json:"tools"`
		}
		if err := json.NewDecoder(request.Body).Decode(&body); err != nil || !body.Stream || len(body.Tools) != 1 || body.Model != "beam/small" {
			http.Error(writer, "bad request", 400)
			return
		}
		writer.Header().Set("Content-Type", "text/event-stream")
		round++
		if round == 1 {
			for _, chunk := range []string{
				`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"play","arguments":""}}]}}]}`,
				`{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"url\":"}}]}}]}`,
				`{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"https://m.example/a.mp3\"}"}}]}}]}`,
			} {
				fmt.Fprintf(writer, "data: %s\n\n", chunk)
			}
			fmt.Fprint(writer, "data: [DONE]\n\n")
			return
		}
		last := body.Messages[len(body.Messages)-1]
		if last.Role != "tool" || last.ToolCallID != "call_1" || last.Content != "playing" {
			http.Error(writer, "no tool result", 400)
			return
		}
		fmt.Fprint(writer, "data: {\"choices\":[{\"delta\":{\"content\":\"Now \"}}]}\n\n")
		fmt.Fprint(writer, "data: {\"choices\":[{\"delta\":{\"content\":\"playing.\"}}]}\n\n")
		fmt.Fprint(writer, "data: [DONE]\n\n")
	}))
	defer server.Close()
	chat := &Chat{Endpoint: Endpoint{BaseURL: server.URL, Model: "beam/small"}}
	var played string
	tool := Tool{Name: "play", Description: "Play a song", Parameters: json.RawMessage(`{"type":"object","properties":{"url":{"type":"string"}}}`),
		Handle: func(_ context.Context, arguments json.RawMessage) (string, error) {
			var args struct{ URL string }
			if err := json.Unmarshal(arguments, &args); err != nil {
				return "", err
			}
			played = args.URL
			return "playing", nil
		}}
	var text strings.Builder
	final, added, err := chat.Run(context.Background(), ChatRequest{Messages: []ChatMessage{{Role: "user", Content: "play a"}}, Tools: []Tool{tool}},
		func(delta string) { text.WriteString(delta) }, 0)
	if err != nil {
		t.Fatal(err)
	}
	if played != "https://m.example/a.mp3" || final.Content != "Now playing." || text.String() != "Now playing." || len(added) != 3 {
		t.Fatalf("played %q, final %+v, streamed %q, %d added", played, final, text.String(), len(added))
	}
}

func TestTTSStreamsResampledSpeech(t *testing.T) {
	speech := sine(24000, 1, 300, 0.25, 6000)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		var body map[string]string
		_ = json.NewDecoder(request.Body).Decode(&body)
		if request.URL.Path != "/audio/speech" || body["response_format"] != "pcm" || body["voice"] != "af_heart" || body["input"] != "Hello" {
			http.Error(writer, "bad request", 400)
			return
		}
		data := make([]byte, len(speech)*2)
		for i, sample := range speech {
			binary.LittleEndian.PutUint16(data[2*i:], uint16(sample))
		}
		// Chunks of odd sizes, flushed: samples split across reads.
		for i := 0; i < len(data); i += 777 {
			_, _ = writer.Write(data[i:min(len(data), i+777)])
			writer.(http.Flusher).Flush()
		}
	}))
	defer server.Close()
	tts := &TTS{Endpoint: Endpoint{BaseURL: server.URL, Model: "kokoro"}, Voice: "af_heart"}
	pcm, rate, err := tts.Synthesize(context.Background(), "Hello")
	if err != nil || rate != 24000 || len(pcm) != len(speech) || pcm[100] != speech[100] {
		t.Fatalf("synthesize: %d samples at %d, %v", len(pcm), rate, err)
	}
	source, err := tts.SpeechItem("s1", "Hello").Open(context.Background(), 48000, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	var out []int16
	buffer := make([]int16, 1000)
	for {
		n, err := source.Read(buffer)
		out = append(out, buffer[:n]...)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if frames := len(out) / 2; frames < 2*len(speech)-4 || frames > 2*len(speech) {
		t.Fatalf("%d frames at 48 kHz from %d at 24 kHz", frames, len(speech))
	}
	if f := zeroCrossings(everyOther(out), 48000); f < 290 || f > 310 {
		t.Fatalf("tone at %.1f Hz", f)
	}
}

func everyOther(samples []int16) []int16 {
	out := make([]int16, 0, len(samples)/2)
	for i := 0; i < len(samples); i += 2 {
		out = append(out, samples[i])
	}
	return out
}
