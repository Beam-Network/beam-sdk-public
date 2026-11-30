package bot

// Brick turns: who to answer (always, wake names, addressed only), one answer at a time,
// barge-in stop and a maximum answer length.

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"
)

// Answer modes.
const (
	// AnswerAlways answers every utterance.
	AnswerAlways = "always"
	// AnswerName answers utterances that contain one of the bot's names (wake words).
	AnswerName = "name"
	// AnswerAddressed answers utterances that start by calling the bot ("Beam, …", "hey Beam …").
	AnswerAddressed = "addressed"
)

// TurnsConfig configures Turns.
type TurnsConfig struct {
	// Mode is always, name or addressed (default addressed).
	Mode string
	// Names are the bot's names and wake words (case-insensitive).
	Names []string
	// BargeIn is how long someone must speak over the bot to stop its answer (default 400 ms;
	// negative: never).
	BargeIn time.Duration
	// MaxAnswerChars cuts answers at a sentence end below this length (default 600).
	MaxAnswerChars int
	// MaxAnswer bounds an answer's duration (default 60 s).
	MaxAnswer time.Duration
	// OnBargeIn runs when an answer is interrupted (AudioOut.CancelSpeech).
	OnBargeIn func()
}

// Turns decides which utterances the bot answers and runs one answer at a time.
type Turns struct {
	config TurnsConfig

	mu     sync.Mutex
	cancel context.CancelFunc
	turn   uint64
}

// NewTurns returns Turns with config.
func NewTurns(config TurnsConfig) *Turns {
	if config.Mode == "" {
		config.Mode = AnswerAddressed
	}
	if config.BargeIn == 0 {
		config.BargeIn = 400 * time.Millisecond
	}
	if config.MaxAnswerChars == 0 {
		config.MaxAnswerChars = 600
	}
	if config.MaxAnswer == 0 {
		config.MaxAnswer = time.Minute
	}
	return &Turns{config: config}
}

var greetings = map[string]bool{"hey": true, "hi": true, "hello": true, "ok": true, "okay": true, "yo": true, "dear": true}

func words(text string) []string {
	return strings.FieldsFunc(strings.ToLower(text), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '\'' })
}

// ShouldAnswer reports whether the bot answers text, and the text to answer (without the
// address when the utterance starts with it).
func (turns *Turns) ShouldAnswer(text string) (bool, string) {
	text = strings.TrimSpace(text)
	if text == "" {
		return false, ""
	}
	switch turns.config.Mode {
	case AnswerAlways:
		return true, text
	case AnswerName:
		all := " " + strings.Join(words(text), " ") + " "
		for _, name := range turns.config.Names {
			if phrase := strings.Join(words(name), " "); phrase != "" && strings.Contains(all, " "+phrase+" ") {
				return true, text
			}
		}
		return false, ""
	}
	// addressed: optional greeting, then a name, at the start.
	tokens := words(text)
	start := 0
	if len(tokens) > 0 && greetings[tokens[0]] {
		start = 1
	}
	// The longest name first: "Beam Bot, …" is addressed to "Beam Bot", not "Beam".
	names := append([]string{}, turns.config.Names...)
	sort.SliceStable(names, func(i, j int) bool { return len(words(names[i])) > len(words(names[j])) })
	for _, name := range names {
		phrase := words(name)
		if len(phrase) == 0 || len(tokens) < start+len(phrase) {
			continue
		}
		match := true
		for i, word := range phrase {
			if tokens[start+i] != word {
				match = false
				break
			}
		}
		if match {
			return true, stripAddress(text, start+len(phrase))
		}
	}
	return false, ""
}

// stripAddress removes the first count words (and the punctuation after them) from text.
func stripAddress(text string, count int) string {
	rest := text
	for range count {
		rest = strings.TrimLeftFunc(rest, func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) })
		index := strings.IndexFunc(rest, func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '\'' })
		if index < 0 {
			return ""
		}
		rest = rest[index:]
	}
	return strings.TrimSpace(strings.TrimLeft(rest, " ,.:;!?-"))
}

// Begin starts an answer: it returns a context canceled on barge-in, on MaxAnswer or by the
// next Begin (one answer at a time; the newest wins), and done to call when the answer ends.
func (turns *Turns) Begin(ctx context.Context) (answer context.Context, done func()) {
	turns.mu.Lock()
	defer turns.mu.Unlock()
	if turns.cancel != nil {
		turns.cancel()
	}
	answer, cancel := context.WithTimeout(ctx, turns.config.MaxAnswer)
	turns.turn++
	turn := turns.turn
	turns.cancel = cancel
	return answer, func() {
		turns.mu.Lock()
		if turns.turn == turn {
			turns.cancel = nil
		}
		turns.mu.Unlock()
		cancel()
	}
}

// Answering reports whether an answer is in progress.
func (turns *Turns) Answering() bool {
	turns.mu.Lock()
	defer turns.mu.Unlock()
	return turns.cancel != nil
}

// UserSpeaking reports that a human has been speaking for speakingFor (from segmentation
// partials or OnSpeaking); past BargeIn it stops the answer in progress and returns true.
func (turns *Turns) UserSpeaking(speakingFor time.Duration) bool {
	if turns.config.BargeIn < 0 || speakingFor < turns.config.BargeIn {
		return false
	}
	return turns.Interrupt()
}

// Interrupt stops the answer in progress (barge-in) and returns whether there was one.
func (turns *Turns) Interrupt() bool {
	turns.mu.Lock()
	cancel := turns.cancel
	turns.cancel = nil
	turns.mu.Unlock()
	if cancel == nil {
		return false
	}
	cancel()
	if turns.config.OnBargeIn != nil {
		turns.config.OnBargeIn()
	}
	return true
}

// Limit cuts an answer to MaxAnswerChars characters (runes) at the last sentence end (or
// word) below it.
func (turns *Turns) Limit(answer string) string {
	answer = strings.TrimSpace(answer)
	limit := turns.config.MaxAnswerChars
	runes := []rune(answer)
	if len(runes) <= limit {
		return answer
	}
	cut := string(runes[:limit])
	if index := strings.LastIndexAny(cut, ".!?。！？"); index > len(cut)/3 {
		_, size := utf8.DecodeRuneInString(cut[index:])
		return cut[:index+size]
	}
	if index := strings.LastIndex(cut, " "); index > 0 {
		return cut[:index] + "…"
	}
	return cut + "…"
}

// Sentences splits streamed text into sentences as they complete, so speech can start before
// the whole answer is written: feed deltas, get finished sentences; Flush returns the rest.
type Sentences struct{ pending strings.Builder }

// Feed adds a delta and returns the sentences it completes.
func (sentences *Sentences) Feed(delta string) []string {
	sentences.pending.WriteString(delta)
	text := sentences.pending.String()
	var out []string
	last := 0
	for i, r := range text {
		if (r == '.' || r == '!' || r == '?' || r == '\n') && (i+1 == len(text) || text[i+1] == ' ' || text[i+1] == '\n') {
			if i+1 == len(text) {
				break // the next delta may continue it ("3." then "5")
			}
			if sentence := strings.TrimSpace(text[last : i+1]); sentence != "" {
				out = append(out, sentence)
			}
			last = i + 1
		}
	}
	sentences.pending.Reset()
	sentences.pending.WriteString(text[last:])
	return out
}

// Flush returns what remains.
func (sentences *Sentences) Flush() string {
	rest := strings.TrimSpace(sentences.pending.String())
	sentences.pending.Reset()
	return rest
}
