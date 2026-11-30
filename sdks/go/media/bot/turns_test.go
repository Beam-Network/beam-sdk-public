package bot

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestTurnsWhoToAnswer(t *testing.T) {
	addressed := NewTurns(TurnsConfig{Names: []string{"Beam", "Beam Bot"}})
	for text, want := range map[string]string{
		"Beam, what time is it?":   "what time is it?",
		"hey beam what's next":     "what's next",
		"Beam Bot: play some jazz": "play some jazz",
		"I think Beam is great":    "",
		"Beamer please":            "",
		"   ":                      "",
	} {
		ok, rest := addressed.ShouldAnswer(text)
		if ok != (want != "") || rest != want {
			t.Fatalf("addressed %q: %v %q, want %q", text, ok, rest, want)
		}
	}
	named := NewTurns(TurnsConfig{Mode: AnswerName, Names: []string{"beam"}})
	if ok, _ := named.ShouldAnswer("I think Beam is great"); !ok {
		t.Fatal("name mode missed the name")
	}
	if ok, _ := named.ShouldAnswer("the beamer is on"); ok {
		t.Fatal("name mode matched inside a word")
	}
	if ok, rest := NewTurns(TurnsConfig{Mode: AnswerAlways}).ShouldAnswer("hello there"); !ok || rest != "hello there" {
		t.Fatal("always mode")
	}
}

func TestTurnsOneAnswerAndBargeIn(t *testing.T) {
	interrupted := 0
	turns := NewTurns(TurnsConfig{BargeIn: 300 * time.Millisecond, OnBargeIn: func() { interrupted++ }})
	first, doneFirst := turns.Begin(context.Background())
	second, doneSecond := turns.Begin(context.Background())
	if first.Err() == nil || second.Err() != nil {
		t.Fatal("a new answer must replace the previous one")
	}
	doneFirst() // the old answer ending does not end the new one
	if !turns.Answering() {
		t.Fatal("the current answer was dropped")
	}
	if turns.UserSpeaking(100 * time.Millisecond) {
		t.Fatal("barge-in before the delay")
	}
	if !turns.UserSpeaking(400*time.Millisecond) || second.Err() == nil || interrupted != 1 || turns.Answering() {
		t.Fatal("barge-in did not stop the answer")
	}
	doneSecond()
	if turns.Interrupt() {
		t.Fatal("nothing to interrupt")
	}
}

func TestTurnsLimitAndSentences(t *testing.T) {
	turns := NewTurns(TurnsConfig{MaxAnswerChars: 40})
	if got := turns.Limit("First sentence here. Second one is far too long to keep."); got != "First sentence here." {
		t.Fatalf("limit %q", got)
	}
	if got := turns.Limit("short"); got != "short" {
		t.Fatalf("limit %q", got)
	}
	var sentences Sentences
	var out []string
	for _, delta := range []string{"Pi is 3", ".14. It is", " irrational! Next"} {
		out = append(out, sentences.Feed(delta)...)
	}
	if strings.Join(out, "|") != "Pi is 3.14.|It is irrational!" || sentences.Flush() != "Next" {
		t.Fatalf("sentences %q", out)
	}
}
