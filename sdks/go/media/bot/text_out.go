package bot

// Brick text_out: transcript store (per speaker, timestamps), live caption events, a summary
// helper, and delivery to the customer (signed webhook POST with retries).

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
)

// Entry is one transcribed utterance; times are milliseconds since the bot's clock origin.
type Entry struct {
	ParticipantID string  `json:"participant_id"`
	Identity      string  `json:"identity"`
	Name          *string `json:"name"`
	StartMS       int64   `json:"start_ms"`
	EndMS         int64   `json:"end_ms"`
	Text          string  `json:"text"`
	Language      string  `json:"language,omitempty"`
	// Translation is set by translating bots.
	Translation string `json:"translation,omitempty"`
}

// Speaker name for display.
func (entry Entry) Speaker() string {
	if entry.Name != nil && *entry.Name != "" {
		return *entry.Name
	}
	return entry.Identity
}

// EntryOf builds an entry from an utterance and its text.
func EntryOf(utterance Utterance, text string) Entry {
	return Entry{ParticipantID: utterance.Participant.ParticipantID, Identity: utterance.Participant.Identity,
		Name: utterance.Participant.Name, StartMS: utterance.StartMS, EndMS: utterance.EndMS, Text: text}
}

// Transcript stores entries in time order.
type Transcript struct {
	mu      sync.Mutex
	entries []Entry
}

// Add stores an entry (empty text is ignored).
func (transcript *Transcript) Add(entry Entry) {
	if strings.TrimSpace(entry.Text) == "" {
		return
	}
	transcript.mu.Lock()
	transcript.entries = append(transcript.entries, entry)
	transcript.mu.Unlock()
}

// Entries returns the entries ordered by start time.
func (transcript *Transcript) Entries() []Entry {
	transcript.mu.Lock()
	defer transcript.mu.Unlock()
	out := append([]Entry{}, transcript.entries...)
	sort.SliceStable(out, func(i, j int) bool { return out[i].StartMS < out[j].StartMS })
	return out
}

// BySpeaker groups the entries per identity.
func (transcript *Transcript) BySpeaker() map[string][]Entry {
	out := map[string][]Entry{}
	for _, entry := range transcript.Entries() {
		out[entry.Identity] = append(out[entry.Identity], entry)
	}
	return out
}

// Text renders "[mm:ss] Speaker: text" lines.
func (transcript *Transcript) Text() string {
	var builder strings.Builder
	for _, entry := range transcript.Entries() {
		seconds := entry.StartMS / 1000
		fmt.Fprintf(&builder, "[%02d:%02d] %s: %s\n", seconds/60, seconds%60, entry.Speaker(), entry.Text)
	}
	return builder.String()
}

// Caption is a live caption event: partial (Final false) while someone speaks, final once the
// utterance is transcribed.
type Caption struct {
	ParticipantID string  `json:"participant_id"`
	Identity      string  `json:"identity"`
	Name          *string `json:"name"`
	StartMS       int64   `json:"start_ms"`
	EndMS         int64   `json:"end_ms"`
	Text          string  `json:"text"`
	Final         bool    `json:"final"`
	Language      string  `json:"language,omitempty"`
}

// Captions fans caption events out to subscribers (the customer delivery, a local UI, logs).
type Captions struct {
	mu          sync.Mutex
	subscribers []func(Caption)
}

// Subscribe adds a subscriber.
func (captions *Captions) Subscribe(subscriber func(Caption)) {
	captions.mu.Lock()
	captions.subscribers = append(captions.subscribers, subscriber)
	captions.mu.Unlock()
}

// Publish sends a caption to every subscriber.
func (captions *Captions) Publish(caption Caption) {
	captions.mu.Lock()
	subscribers := append([]func(Caption){}, captions.subscribers...)
	captions.mu.Unlock()
	for _, subscriber := range subscribers {
		subscriber(caption)
	}
}

// DefaultSummaryPrompt asks for meeting notes.
const DefaultSummaryPrompt = "You write concise meeting notes from a call transcript: a short summary, the decisions, " +
	"and the action items with their owners. Use the transcript's language. Do not invent anything."

// Summarize asks chat for a summary of the transcript. Long transcripts are summarized in
// parts (maxChars each, default 24,000) and the parts summarized again.
func Summarize(ctx context.Context, chat *Chat, transcript *Transcript, prompt string, maxChars int) (string, error) {
	if chat == nil {
		return "", errors.New("bot: no chat model to summarize with")
	}
	if prompt == "" {
		prompt = DefaultSummaryPrompt
	}
	if maxChars <= 0 {
		maxChars = 24000
	}
	text := transcript.Text()
	if strings.TrimSpace(text) == "" {
		return "", nil
	}
	ask := func(content string) (string, error) {
		message, err := chat.Complete(ctx, ChatRequest{Messages: []ChatMessage{{Role: "system", Content: prompt},
			{Role: "user", Content: content}}}, nil)
		return strings.TrimSpace(message.Content), err
	}
	if len(text) <= maxChars {
		return ask(text)
	}
	var parts []string
	for len(text) > 0 {
		cut := min(maxChars, len(text))
		if cut < len(text) {
			if index := strings.LastIndex(text[:cut], "\n"); index > 0 {
				cut = index + 1
			}
		}
		summary, err := ask(text[:cut])
		if err != nil {
			return "", err
		}
		parts = append(parts, summary)
		text = text[cut:]
	}
	return ask("Notes of consecutive parts of one call:\n\n" + strings.Join(parts, "\n\n---\n\n"))
}

// Event types the kit delivers to the customer (the same in the Python kit).
const (
	EventCaption    = "bot.caption"
	EventTranscript = "bot.transcript"
	EventSummary    = "bot.summary"
	EventRecording  = "bot.recording"
)

// TranscriptData is the data of a bot.transcript delivery: {"entries": [entry, …]}.
func TranscriptData(transcript *Transcript) map[string]any {
	return map[string]any{"entries": transcript.Entries()}
}

// SummaryData is the data of a bot.summary delivery: {"summary": "<text>"}.
func SummaryData(summary string) map[string]any { return map[string]any{"summary": summary} }

// Delivery POSTs events to the customer's endpoint, signed like Media API webhooks (Standard
// Webhooks: webhook-id, webhook-timestamp, webhook-signature over "<id>.<timestamp>.<body>"
// with a whsec_ secret), body {"id", "type", "created_at", "session_id", "bot", "data"}. A 2xx
// acknowledges; network errors, 408, 429 and 5xx are retried after Retries (same id, signed
// again), other answers are final.
type Delivery struct {
	URL string
	// Secret signs every delivery (whsec_…). Send refuses to deliver without it unless
	// Unsigned is set.
	Secret   string
	Unsigned bool
	// Bot and SessionID are copied into every body.
	Bot, SessionID string
	// Retries are the waits between attempts (default 2 s, 10 s, 1 min).
	Retries    []time.Duration
	HTTPClient *http.Client
	// Now is the clock (tests).
	Now func() time.Time
}

// ErrNoDeliverySecret refuses unsigned deliveries (set BEAM_BOT_DELIVERY_SECRET, or
// Delivery.Unsigned to send them anyway).
var ErrNoDeliverySecret = errors.New("bot: delivery needs a whsec_ secret (BEAM_BOT_DELIVERY_SECRET)")

// DeliveryFromSettings reads BEAM_BOT_DELIVERY_URL and the secret BEAM_BOT_DELIVERY_SECRET; nil
// when no URL is set.
func DeliveryFromSettings(settings Settings) *Delivery {
	url := settings.Get("BEAM_BOT_DELIVERY_URL", "")
	if url == "" {
		return nil
	}
	return &Delivery{URL: url, Secret: settings.Secret("BEAM_BOT_DELIVERY_SECRET"), Bot: settings.Get("BEAM_BOT_IDENTITY", "bot")}
}

// NewEventID returns an event id (evt_ and 26 random base32 characters).
func NewEventID(prefix string) string {
	const alphabet = "0123456789abcdefghjkmnpqrstvwxyz"
	buffer := make([]byte, 26)
	_, _ = rand.Read(buffer)
	for i := range buffer {
		buffer[i] = alphabet[int(buffer[i])%len(alphabet)]
	}
	return prefix + string(buffer)
}

// SignedHeaders returns the Standard Webhooks headers of body (signed with secret when set).
func SignedHeaders(secret, id string, timestamp int64, body []byte) (http.Header, error) {
	header := http.Header{"Content-Type": {"application/json"}, "Webhook-Id": {id},
		"Webhook-Timestamp": {strconv.FormatInt(timestamp, 10)}}
	if secret != "" {
		signature, err := media.SignWebhook(secret, id, timestamp, body)
		if err != nil {
			return nil, err
		}
		header.Set("Webhook-Signature", signature)
	}
	return header, nil
}

// Send delivers one event, retrying until a 2xx, a 4xx other than 408/429 (refused), the
// retries run out or ctx ends.
func (delivery *Delivery) Send(ctx context.Context, eventType string, data any) error {
	if delivery.Secret == "" && !delivery.Unsigned {
		return ErrNoDeliverySecret
	}
	now := time.Now
	if delivery.Now != nil {
		now = delivery.Now
	}
	id := NewEventID("evt_")
	body, err := json.Marshal(map[string]any{"id": id, "type": eventType, "created_at": now().UTC().Format(time.RFC3339Nano),
		"session_id": delivery.SessionID, "bot": delivery.Bot, "data": data})
	if err != nil {
		return err
	}
	retries := delivery.Retries
	if retries == nil {
		retries = []time.Duration{2 * time.Second, 10 * time.Second, time.Minute}
	}
	client := delivery.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	var last error
	for attempt := 0; ; attempt++ {
		header, err := SignedHeaders(delivery.Secret, id, now().Unix(), body)
		if err != nil {
			return err
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, delivery.URL, bytes.NewReader(body))
		if err != nil {
			return err
		}
		request.Header = header
		response, err := client.Do(request)
		if err == nil {
			response.Body.Close()
			if response.StatusCode/100 == 2 {
				return nil
			}
			last = fmt.Errorf("bot: delivery of %s answered %d", eventType, response.StatusCode)
			// Network errors, 408, 429 and 5xx are retried; other answers are final.
			if response.StatusCode/100 != 5 && response.StatusCode != 408 && response.StatusCode != 429 {
				return last
			}
		} else {
			last = err
		}
		if attempt >= len(retries) {
			return last
		}
		select {
		case <-ctx.Done():
			return errors.Join(last, ctx.Err())
		case <-time.After(retries[attempt]):
		}
	}
}

// Go delivers in the background and logs a final failure.
func (delivery *Delivery) Go(ctx context.Context, eventType string, data any, log func(msg string, args ...any)) {
	go func() {
		if err := delivery.Send(ctx, eventType, data); err != nil && log != nil {
			log("bot: delivery failed", "type", eventType, "error", err)
		}
	}()
}
