package bot

import (
	"math"
	"testing"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
	"github.com/Beam-Network/beam-sdk-public/sdks/go/media/participant"
)

func TestSlotsForBots(t *testing.T) {
	cases := []struct {
		listen       Listen
		kind         string
		audio, video int
	}{
		{Listen{}, KindBot, -1, -1},
		{ListenAll(), KindBot, 32, -1},
		{ListenAll(), KindHuman, 32, -1}, // every participant may hold 32 slots (S63)
		{ParseListen("ann, bob"), KindHuman, 2, -1},
		{Listen{Identities: make([]string, 40)}, KindBot, 32, -1},
		{Listen{All: true, Filter: recordAll()}, KindBot, 29, 3}, // 32 audio and video together
	}
	for _, c := range cases {
		audio, video := SlotsFor(c.listen)
		if audio != c.audio || video != c.video {
			t.Fatalf("SlotsFor(%+v, %q) = %d, %d; want %d, %d", c.listen, c.kind, audio, video, c.audio, c.video)
		}
	}
	if !ParseListen("none").Empty() || !ParseListen("*").All {
		t.Fatal("ParseListen")
	}
}

func TestSlotsFitOneTotalAcrossKinds(t *testing.T) {
	recorder := ParseListen("all").WithKinds("audio", "video") // examples/server-recorder
	audio, video := SlotsFor(recorder)
	if audio+video > MaxReceiveSlots || audio != MaxReceiveSlots-DefaultVideoSlots || video != DefaultVideoSlots {
		t.Fatalf("recorder slots %d audio + %d video, want %d in all", audio, video, MaxReceiveSlots)
	}
	if audio, video := SlotsFor(Listen{Identities: make([]string, 40)}.WithKinds("audio", "video")); audio+video != MaxReceiveSlots {
		t.Fatalf("40 identities with video: %d + %d", audio, video)
	}
	cases := []struct{ audio, video, wantAudio, wantVideo int }{
		{32, 3, 29, 3},   // an override that does not fit: audio gives way
		{8, 3, 8, 3},     // fits: unchanged
		{32, -1, 32, -1}, // no video
		{-1, 40, -1, 32}, // video alone is capped too
		{5, 32, -1, 32},  // nothing left for audio
		{0, 0, 0, 0},     // the participant's defaults (8 + 3) fit
	}
	for _, c := range cases {
		if audio, video := FitSlots(c.audio, c.video); audio != c.wantAudio || video != c.wantVideo {
			t.Fatalf("FitSlots(%d, %d) = %d, %d; want %d, %d", c.audio, c.video, audio, video, c.wantAudio, c.wantVideo)
		}
	}
}

func recordAll() participant.SubscriptionFilter {
	return participant.SubscriptionFilter{Kinds: []string{"audio", "video"}}
}

func sine(rate, channels int, frequency float64, seconds float64, amplitude float64) []int16 {
	frames := int(float64(rate) * seconds)
	out := make([]int16, frames*channels)
	for i := range frames {
		value := int16(amplitude * math.Sin(2*math.Pi*frequency*float64(i)/float64(rate)))
		for c := range channels {
			out[i*channels+c] = value
		}
	}
	return out
}

// zeroCrossings estimates a tone's frequency.
func zeroCrossings(samples []int16, rate int) float64 {
	crossings := 0
	for i := 1; i < len(samples); i++ {
		if (samples[i-1] < 0) != (samples[i] < 0) {
			crossings++
		}
	}
	return float64(crossings) / 2 / (float64(len(samples)) / float64(rate))
}

func TestResampler(t *testing.T) {
	// 48 kHz stereo to 16 kHz mono (box filter), fed in 20 ms chunks.
	input := sine(48000, 2, 440, 1, 10000)
	resampler := NewResampler(48000, 2, 16000, 1)
	var out []int16
	for i := 0; i < len(input); i += 960 * 2 {
		out = append(out, resampler.Process(input[i:min(len(input), i+960*2)])...)
	}
	if len(out) != 16000 {
		t.Fatalf("%d samples, want 16000", len(out))
	}
	if f := zeroCrossings(out, 16000); math.Abs(f-440) > 5 {
		t.Fatalf("tone at %.1f Hz, want 440", f)
	}
	// 24 kHz mono (TTS) to 48 kHz stereo: linear, chunked like whole.
	tts := sine(24000, 1, 300, 0.5, 8000)
	whole := NewResampler(24000, 1, 48000, 2).Process(tts)
	chunked := NewResampler(24000, 1, 48000, 2)
	var parts []int16
	for i := 0; i < len(tts); i += 333 {
		parts = append(parts, chunked.Process(tts[i:min(len(tts), i+333)])...)
	}
	if len(whole) != len(parts) || math.Abs(float64(len(whole)/2)-24000) > 2 {
		t.Fatalf("whole %d, chunked %d samples", len(whole), len(parts))
	}
	for i := range whole {
		if whole[i] != parts[i] {
			t.Fatalf("chunked output differs at %d", i)
		}
	}
	// The same channel count keeps the stereo image.
	stereo := make([]int16, 4800*2)
	for i := 0; i < 4800; i++ {
		stereo[2*i] = 10000
	}
	kept := NewResampler(48000, 2, 24000, 2).Process(stereo)
	if kept[0] != 10000 || kept[1] != 0 {
		t.Fatalf("stereo image lost: %v", kept[:2])
	}
}

func TestOnHumansSpeaking(t *testing.T) {
	b := New(Config{})
	var changes []bool
	b.OnHumansSpeaking(func(speaking bool) { changes = append(changes, speaking) })
	handlers := mergeHandlers(b.handlers...)
	ann := participant.ActiveSpeaker{Participant: media.Participant{ParticipantID: "p_ann"}, LevelDBov: 30}
	silent := participant.ActiveSpeaker{Participant: media.Participant{ParticipantID: "p_bob"}, LevelDBov: 127}
	otherBot := participant.ActiveSpeaker{Participant: media.Participant{ParticipantID: "p_bot", Kind: media.KindBot}, LevelDBov: 10}
	handlers.OnActiveSpeakers([]participant.ActiveSpeaker{otherBot}, nil) // bots never duck the music
	handlers.OnActiveSpeakers([]participant.ActiveSpeaker{ann}, nil)
	handlers.OnActiveSpeakers([]participant.ActiveSpeaker{ann, silent}, nil) // no change
	handlers.OnActiveSpeakers([]participant.ActiveSpeaker{silent}, nil)
	handlers.OnActiveSpeakers(nil, nil)
	if len(changes) != 2 || !changes[0] || changes[1] {
		t.Fatalf("changes %v", changes)
	}
}
