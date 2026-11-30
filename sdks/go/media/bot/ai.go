package bot

// Brick ai: OpenAI-compatible clients over plain net/http (no vendor SDK): streaming speech to
// text, chat with tools, and text to speech. Base URLs are configuration: the Beam Inference
// API for chat (BEAM_INFERENCE_URL), self-hosted servers (faster-whisper, vLLM, llama.cpp,
// Piper, Kokoro, …) or a provider.

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"strings"
	"sync"
	"time"
)

// Endpoint is an OpenAI-compatible base URL (…/v1), a model and an optional API key.
type Endpoint struct {
	BaseURL string
	Model   string
	APIKey  string
	// HTTPClient defaults to a client without timeout (streams are bounded by the context).
	HTTPClient *http.Client
}

func (endpoint Endpoint) client() *http.Client {
	if endpoint.HTTPClient != nil {
		return endpoint.HTTPClient
	}
	return http.DefaultClient
}

func (endpoint Endpoint) post(ctx context.Context, route, contentType string, body io.Reader) (*http.Response, error) {
	if endpoint.BaseURL == "" {
		return nil, fmt.Errorf("bot: no base URL for %s", route)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(endpoint.BaseURL, "/")+route, body)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Content-Type", contentType)
	if endpoint.APIKey != "" {
		request.Header.Set("Authorization", "Bearer "+endpoint.APIKey)
	}
	response, err := endpoint.client().Do(request)
	if err != nil {
		return nil, err
	}
	if response.StatusCode/100 != 2 {
		data, _ := io.ReadAll(io.LimitReader(response.Body, 2048))
		response.Body.Close()
		return nil, &AIError{Route: route, Status: response.StatusCode, Body: strings.TrimSpace(string(data))}
	}
	return response, nil
}

// AIError is a non-2xx answer of an AI endpoint.
type AIError struct {
	Route  string
	Status int
	Body   string
}

func (err *AIError) Error() string {
	return fmt.Sprintf("bot: %s answered %d: %s", err.Route, err.Status, err.Body)
}

// sseEvents calls handle with the data of each server-sent event until [DONE] or the end.
func sseEvents(body io.Reader, handle func(data []byte) error) error {
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 64<<10), 4<<20)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if data == "[DONE]" {
			return nil
		}
		if data == "" {
			continue
		}
		if err := handle([]byte(data)); err != nil {
			return err
		}
	}
	return scanner.Err()
}

// ---- speech to text ----

// STT transcribes speech with POST /audio/transcriptions (multipart WAV).
type STT struct {
	Endpoint
	// Language is a hint (ISO 639-1), optional.
	Language string
	// Stream asks for server-sent transcript.text.delta events (OpenAI streaming
	// transcription); servers that ignore it answer JSON, which works as well.
	Stream bool
}

// Transcribe returns the text of mono or stereo PCM; onDelta (optional) receives partial text
// as a streaming server produces it.
func (stt *STT) Transcribe(ctx context.Context, pcm []int16, sampleRate, channels int, onDelta func(delta string)) (string, error) {
	ctx, cancel := withDefaultTimeout(ctx)
	defer cancel()
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	model := stt.Model
	if model == "" {
		model = "whisper-1"
	}
	_ = form.WriteField("model", model)
	_ = form.WriteField("response_format", "json")
	if stt.Language != "" {
		_ = form.WriteField("language", stt.Language)
	}
	if stt.Stream {
		_ = form.WriteField("stream", "true")
	}
	part, err := form.CreateFormFile("file", "speech.wav")
	if err != nil {
		return "", err
	}
	if _, err := part.Write(EncodeWAV(pcm, sampleRate, channels)); err != nil {
		return "", err
	}
	if err := form.Close(); err != nil {
		return "", err
	}
	response, err := stt.post(ctx, "/audio/transcriptions", form.FormDataContentType(), &body)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	if strings.HasPrefix(response.Header.Get("Content-Type"), "text/event-stream") {
		var text strings.Builder
		var final string
		err := sseEvents(response.Body, func(data []byte) error {
			var event struct {
				Type  string `json:"type"`
				Delta string `json:"delta"`
				Text  string `json:"text"`
			}
			if err := json.Unmarshal(data, &event); err != nil {
				return err
			}
			switch event.Type {
			case "transcript.text.delta":
				text.WriteString(event.Delta)
				if onDelta != nil {
					onDelta(event.Delta)
				}
			case "transcript.text.done":
				final = event.Text
			}
			return nil
		})
		if final == "" {
			final = text.String()
		}
		return strings.TrimSpace(final), err
	}
	var answer struct {
		Text string `json:"text"`
	}
	if err := json.NewDecoder(response.Body).Decode(&answer); err != nil {
		return "", err
	}
	text := strings.TrimSpace(answer.Text)
	if onDelta != nil && text != "" {
		onDelta(text)
	}
	return text, nil
}

// ---- chat ----

// ChatMessage is one message of a chat (OpenAI shape).
type ChatMessage struct {
	Role       string     `json:"role"`
	Content    string     `json:"content"`
	Name       string     `json:"name,omitempty"`
	ToolCalls  []ToolCall `json:"tool_calls,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
}

// ToolCall is a function call asked by the model.
type ToolCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

// Tool is a function the model may call; Parameters is a JSON schema.
type Tool struct {
	Name        string
	Description string
	Parameters  json.RawMessage
	// Handle runs the call and returns the result given back to the model.
	Handle func(ctx context.Context, arguments json.RawMessage) (string, error)
}

func (tool Tool) wire() map[string]any {
	parameters := tool.Parameters
	if len(parameters) == 0 {
		parameters = json.RawMessage(`{"type":"object","properties":{}}`)
	}
	return map[string]any{"type": "function", "function": map[string]any{"name": tool.Name, "description": tool.Description,
		"parameters": parameters}}
}

// ChatRequest is one completion request.
type ChatRequest struct {
	Messages    []ChatMessage
	Tools       []Tool
	Temperature *float64
	MaxTokens   int
}

// Chat completes conversations with POST /chat/completions.
type Chat struct {
	Endpoint
}

// Complete returns the assistant's message; with onDelta it streams (stream: true) and calls
// onDelta with each text delta. Tool calls are returned, not run (see Run).
func (chat *Chat) Complete(ctx context.Context, request ChatRequest, onDelta func(delta string)) (ChatMessage, error) {
	ctx, cancel := withDefaultTimeout(ctx)
	defer cancel()
	body := map[string]any{"model": chat.Model, "messages": request.Messages}
	if request.Temperature != nil {
		body["temperature"] = *request.Temperature
	}
	if request.MaxTokens > 0 {
		body["max_tokens"] = request.MaxTokens
	}
	if len(request.Tools) > 0 {
		tools := make([]map[string]any, 0, len(request.Tools))
		for _, tool := range request.Tools {
			tools = append(tools, tool.wire())
		}
		body["tools"] = tools
	}
	stream := onDelta != nil
	if stream {
		body["stream"] = true
	}
	data, err := json.Marshal(body)
	if err != nil {
		return ChatMessage{}, err
	}
	response, err := chat.post(ctx, "/chat/completions", "application/json", bytes.NewReader(data))
	if err != nil {
		return ChatMessage{}, err
	}
	defer response.Body.Close()
	if !stream || !strings.HasPrefix(response.Header.Get("Content-Type"), "text/event-stream") {
		var answer struct {
			Choices []struct {
				Message ChatMessage `json:"message"`
			} `json:"choices"`
		}
		if err := json.NewDecoder(response.Body).Decode(&answer); err != nil {
			return ChatMessage{}, err
		}
		if len(answer.Choices) == 0 {
			return ChatMessage{}, errors.New("bot: the chat answer has no choice")
		}
		message := answer.Choices[0].Message
		if stream && message.Content != "" {
			onDelta(message.Content)
		}
		return message, nil
	}
	message := ChatMessage{Role: "assistant"}
	var content strings.Builder
	calls := map[int]*ToolCall{}
	var order []int
	err = sseEvents(response.Body, func(data []byte) error {
		var chunk struct {
			Choices []struct {
				Delta struct {
					Content   string `json:"content"`
					ToolCalls []struct {
						Index    int    `json:"index"`
						ID       string `json:"id"`
						Type     string `json:"type"`
						Function struct {
							Name      string `json:"name"`
							Arguments string `json:"arguments"`
						} `json:"function"`
					} `json:"tool_calls"`
				} `json:"delta"`
			} `json:"choices"`
		}
		if err := json.Unmarshal(data, &chunk); err != nil {
			return err
		}
		for _, choice := range chunk.Choices {
			if choice.Delta.Content != "" {
				content.WriteString(choice.Delta.Content)
				onDelta(choice.Delta.Content)
			}
			for _, delta := range choice.Delta.ToolCalls {
				call, ok := calls[delta.Index]
				if !ok {
					call = &ToolCall{Type: "function"}
					calls[delta.Index] = call
					order = append(order, delta.Index)
				}
				if delta.ID != "" {
					call.ID = delta.ID
				}
				if delta.Function.Name != "" {
					call.Function.Name += delta.Function.Name
				}
				call.Function.Arguments += delta.Function.Arguments
			}
		}
		return nil
	})
	message.Content = content.String()
	for _, index := range order {
		message.ToolCalls = append(message.ToolCalls, *calls[index])
	}
	return message, err
}

// Run completes a request and runs the tool calls the model asks for (with the request's
// Tools), feeding results back, for at most maxRounds rounds (default 4). It returns the final
// assistant message and the messages added to the conversation.
func (chat *Chat) Run(ctx context.Context, request ChatRequest, onDelta func(delta string), maxRounds int) (ChatMessage, []ChatMessage, error) {
	if maxRounds <= 0 {
		maxRounds = 4
	}
	tools := map[string]Tool{}
	for _, tool := range request.Tools {
		tools[tool.Name] = tool
	}
	var added []ChatMessage
	for round := 0; round < maxRounds; round++ {
		message, err := chat.Complete(ctx, request, onDelta)
		if err != nil {
			return ChatMessage{}, added, err
		}
		added = append(added, message)
		request.Messages = append(request.Messages, message)
		if len(message.ToolCalls) == 0 {
			return message, added, nil
		}
		for _, call := range message.ToolCalls {
			result := ""
			tool, ok := tools[call.Function.Name]
			switch {
			case !ok || tool.Handle == nil:
				result = `{"error":"unknown tool"}`
			default:
				output, err := tool.Handle(ctx, json.RawMessage(call.Function.Arguments))
				if err != nil {
					data, _ := json.Marshal(map[string]string{"error": err.Error()})
					output = string(data)
				}
				result = output
			}
			reply := ChatMessage{Role: "tool", ToolCallID: call.ID, Content: result}
			added = append(added, reply)
			request.Messages = append(request.Messages, reply)
		}
	}
	return ChatMessage{}, added, errors.New("bot: the model kept calling tools")
}

// ---- text to speech ----

// TTS synthesizes speech with POST /audio/speech and response_format pcm (s16le mono at
// SampleRate, 24 kHz by the OpenAI convention).
type TTS struct {
	Endpoint
	Voice string
	// SampleRate of the returned PCM (default 24,000).
	SampleRate int
	// IdleTimeout ends a speech stream whose server sends nothing for this long while it is
	// read (default 30 s); a paused player does not read and is not timed.
	IdleTimeout time.Duration
}

// maxSpeechBytes bounds one synthesized utterance (about 11 minutes at 24 kHz).
const maxSpeechBytes = 64 << 20

func (tts *TTS) idle() time.Duration {
	if tts.IdleTimeout <= 0 {
		return 30 * time.Second
	}
	return tts.IdleTimeout
}

func (tts *TTS) rate() int {
	if tts.SampleRate == 0 {
		return 24000
	}
	return tts.SampleRate
}

func (tts *TTS) open(ctx context.Context, text string) (io.ReadCloser, error) {
	model, voice := tts.Model, tts.Voice
	if model == "" {
		model = "tts-1"
	}
	if voice == "" {
		voice = "alloy"
	}
	data, err := json.Marshal(map[string]string{"model": model, "voice": voice, "input": text, "response_format": "pcm"})
	if err != nil {
		return nil, err
	}
	response, err := tts.post(ctx, "/audio/speech", "application/json", bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	return response.Body, nil
}

// Synthesize returns the whole utterance: mono PCM and its sample rate.
func (tts *TTS) Synthesize(ctx context.Context, text string) ([]int16, int, error) {
	ctx, cancel := withDefaultTimeout(ctx)
	defer cancel()
	body, err := tts.open(ctx, text)
	if err != nil {
		return nil, 0, err
	}
	defer body.Close()
	data, err := io.ReadAll(io.LimitReader(body, maxSpeechBytes+1))
	if err != nil {
		return nil, 0, err
	}
	if len(data) > maxSpeechBytes {
		return nil, 0, errors.New("bot: synthesized speech exceeds 64 MiB")
	}
	samples := make([]int16, len(data)/2)
	for i := range samples {
		samples[i] = int16(binary.LittleEndian.Uint16(data[2*i:]))
	}
	return samples, tts.rate(), nil
}

// SpeechItem is a player item that streams the synthesized speech as it arrives (the first
// words play before the whole sentence is synthesized).
func (tts *TTS) SpeechItem(id, text string) Item {
	return Item{ID: id, Title: text, Open: func(ctx context.Context, sampleRate, channels int) (PCMSource, error) {
		ctx, cancel := context.WithCancel(ctx)
		idle := tts.idle()
		timer := time.AfterFunc(idle, cancel) // bounds the wait for the answer's headers
		body, err := tts.open(ctx, text)
		timer.Stop()
		if err != nil {
			cancel()
			return nil, err
		}
		return &speechStream{body: body, resampler: NewResampler(tts.rate(), 1, sampleRate, channels),
			idle: idle, timer: timer, cancel: cancel}, nil
	}}
}

type speechStream struct {
	mu        sync.Mutex
	body      io.ReadCloser
	idle      time.Duration
	timer     *time.Timer // cancels the request when the stream stalls
	cancel    context.CancelFunc
	read      int
	resampler *Resampler
	odd       []byte
	ready     []int16
	eof       bool
}

func (stream *speechStream) Read(out []int16) (int, error) {
	stream.mu.Lock()
	defer stream.mu.Unlock()
	for len(stream.ready) == 0 {
		if stream.eof {
			return 0, io.EOF
		}
		raw := make([]byte, 9600)
		copy(raw, stream.odd)
		// The idle deadline runs only while waiting for the server: a paused player does not
		// read, and must not lose its speech for it.
		stream.timer.Reset(stream.idle)
		n, err := stream.body.Read(raw[len(stream.odd):])
		stream.timer.Stop()
		if n > 0 {
			stream.read += n
			if stream.read > maxSpeechBytes {
				return 0, errors.New("bot: synthesized speech exceeds 64 MiB")
			}
		}
		n += len(stream.odd)
		whole := n / 2
		stream.odd = append([]byte{}, raw[whole*2:n]...)
		pcm := make([]int16, whole)
		for i := range pcm {
			pcm[i] = int16(binary.LittleEndian.Uint16(raw[2*i:]))
		}
		stream.ready = append(stream.ready, stream.resampler.Process(pcm)...)
		if errors.Is(err, io.EOF) {
			stream.eof = true
		} else if err != nil {
			return 0, err
		}
	}
	n := copy(out, stream.ready)
	stream.ready = stream.ready[n:]
	return n, nil
}

func (stream *speechStream) Close() error {
	stream.timer.Stop()
	stream.cancel()
	return stream.body.Close()
}

// ---- settings ----

// AIFromSettings builds the clients from BEAM_BOT_STT_URL/_MODEL (secret BEAM_BOT_STT_API_KEY),
// BEAM_BOT_LLM_URL/_MODEL (secret BEAM_BOT_LLM_API_KEY), else BEAM_INFERENCE_URL (the Beam
// Inference API, secret BEAM_INFERENCE_API_KEY), BEAM_BOT_TTS_URL/_MODEL/_VOICE (secret BEAM_BOT_TTS_API_KEY) and
// BEAM_BOT_LANGUAGE. A client without base URL is nil.
func AIFromSettings(settings Settings) (stt *STT, chat *Chat, tts *TTS) {
	if url := settings.Get("BEAM_BOT_STT_URL", ""); url != "" {
		stt = &STT{Endpoint: Endpoint{BaseURL: url, Model: settings.Get("BEAM_BOT_STT_MODEL", "whisper-1"),
			APIKey: settings.Secret("BEAM_BOT_STT_API_KEY")}, Language: settings.Get("BEAM_BOT_LANGUAGE", "")}
	}
	// Each API key goes only to its own URL.
	if url := settings.Get("BEAM_BOT_LLM_URL", ""); url != "" {
		chat = &Chat{Endpoint: Endpoint{BaseURL: url, Model: settings.Get("BEAM_BOT_LLM_MODEL", ""), APIKey: settings.Secret("BEAM_BOT_LLM_API_KEY")}}
	} else if url := settings.Get("BEAM_INFERENCE_URL", ""); url != "" {
		chat = &Chat{Endpoint: Endpoint{BaseURL: url, Model: settings.Get("BEAM_BOT_LLM_MODEL", ""), APIKey: settings.Secret("BEAM_INFERENCE_API_KEY")}}
	}
	if url := settings.Get("BEAM_BOT_TTS_URL", ""); url != "" {
		tts = &TTS{Endpoint: Endpoint{BaseURL: url, Model: settings.Get("BEAM_BOT_TTS_MODEL", "tts-1"), APIKey: settings.Secret("BEAM_BOT_TTS_API_KEY")},
			Voice: settings.Get("BEAM_BOT_TTS_VOICE", "alloy")}
	}
	return stt, chat, tts
}

// requestTimeout bounds one non-streaming AI call when the caller gave no deadline.
const requestTimeout = 2 * time.Minute

func withDefaultTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, requestTimeout)
}
