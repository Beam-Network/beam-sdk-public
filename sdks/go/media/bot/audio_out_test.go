package bot

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media/participant"
)

func constant(value int16, count int) []int16 {
	out := make([]int16, count)
	for i := range out {
		out[i] = value
	}
	return out
}

func TestMixerVolumesAndClipping(t *testing.T) {
	mixer := NewMixer(48000, 1)
	mixer.SetDucking(Ducking{Gain: 1}) // no ducking here
	mixer.Input("a", InputOptions{}).Write(constant(1000, 960))
	b := mixer.Input("b", InputOptions{Volume: 0.5})
	b.Write(constant(2000, 960))
	frame, active := mixer.Mix(960)
	if !active || frame[0] != 2000 || frame[959] != 2000 {
		t.Fatalf("mix %d (active %v), want 1000 + 0.5 × 2000", frame[0], active)
	}
	mixer.Input("a", InputOptions{}).Write(constant(30000, 960))
	b.SetVolume(1)
	b.Write(constant(30000, 960))
	if frame, _ := mixer.Mix(960); frame[0] != 32767 {
		t.Fatalf("clipping: %d", frame[0])
	}
	if _, active := mixer.Mix(960); active {
		t.Fatal("empty inputs reported active")
	}
	// A paused input keeps its PCM.
	b.Write(constant(100, 960))
	b.SetPaused(true)
	if frame, _ := mixer.Mix(960); frame[0] != 0 || b.Buffered() != 20*time.Millisecond {
		t.Fatal("paused input played")
	}
}

func TestDuckingWhileTalking(t *testing.T) {
	mixer := NewMixer(48000, 1)
	mixer.SetDucking(Ducking{Gain: 0.25, Attack: 100 * time.Millisecond, Release: 400 * time.Millisecond})
	music := mixer.Input("music", InputOptions{Duck: true})
	voice := mixer.Input("voice", InputOptions{Talk: true})
	frames := func(count int, talk bool) []int16 {
		var last []int16
		for range count {
			music.Write(constant(8000, 960))
			if talk {
				voice.Write(constant(4000, 960))
			}
			last, _ = mixer.Mix(960)
		}
		return last
	}
	if frame := frames(5, false); frame[959] != 8000 {
		t.Fatalf("music alone %d", frame[959])
	}
	frames(5, true) // attack: 100 ms = 5 frames
	if gain := mixer.DuckGain(); math.Abs(gain-0.25) > 1e-9 {
		t.Fatalf("ducked gain %.3f after the attack", gain)
	}
	if frame := frames(1, true); frame[959] != 2000+4000 {
		t.Fatalf("ducked mix %d, want 0.25 × 8000 + 4000", frame[959])
	}
	frames(10, false) // half the release
	if gain := mixer.DuckGain(); math.Abs(gain-0.625) > 1e-9 {
		t.Fatalf("gain %.3f half way through the release", gain)
	}
	frames(10, false)
	if gain := mixer.DuckGain(); gain != 1 {
		t.Fatalf("gain %.3f after the release", gain)
	}
	// Someone in the call speaking ducks the music too.
	mixer.SetSpeaking(true)
	frames(5, false)
	if gain := mixer.DuckGain(); math.Abs(gain-0.25) > 1e-9 {
		t.Fatalf("gain %.3f while a participant speaks", gain)
	}
	// Ramps are per sample: no step inside a frame.
	mixer.SetSpeaking(false)
	frame := frames(1, false)
	for i := 1; i < len(frame); i++ {
		if frame[i] < frame[i-1] {
			t.Fatal("release ramp is not monotonic")
		}
	}
}

func waitFor(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// drain mixes until the player's input is empty, collecting the first sample of each frame.
func drain(mixer *Mixer, frames int) []int16 {
	var firsts []int16
	for range frames {
		frame, active := mixer.Mix(960)
		if active {
			firsts = append(firsts, frame[0])
		}
		time.Sleep(time.Millisecond)
	}
	return firsts
}

func TestPlayerQueueSkipStopAndBargeIn(t *testing.T) {
	mixer := NewMixer(48000, 1)
	player := NewPlayer(mixer, "music", InputOptions{})
	var ended []string
	player.OnEnd(func(item Item, err error) { ended = append(ended, item.ID) })
	player.Enqueue(PCMItem("one", "One", constant(100, 960*2), 48000, 1))
	player.Enqueue(PCMItem("two", "Two", constant(200, 960*2), 48000, 1))
	if state := player.State(); state.Current == nil || state.Current.ID != "one" || len(state.Queue) != 1 {
		t.Fatalf("state %+v", state)
	}
	waitFor(t, "first item buffered", func() bool { return player.Input().Buffered() == 40*time.Millisecond })
	if got := drain(mixer, 2); len(got) != 2 || got[0] != 100 {
		t.Fatalf("first item frames %v", got)
	}
	waitFor(t, "second item", func() bool { return player.Input().Buffered() == 40*time.Millisecond })
	if got := drain(mixer, 1); got[0] != 200 {
		t.Fatalf("second item %v", got)
	}
	player.Skip()
	waitFor(t, "idle", func() bool {
		select {
		case <-player.Idle():
			return true
		default:
			return false
		}
	})
	if len(ended) != 2 || ended[0] != "one" || ended[1] != "two" {
		t.Fatalf("ended %v", ended)
	}
	// Barge-in: Stop drops the queue and the buffered speech at once.
	player.Enqueue(PCMItem("long", "", constant(300, 48000), 48000, 1))
	player.Enqueue(PCMItem("next", "", constant(300, 48000), 48000, 1))
	waitFor(t, "buffered", func() bool { return player.Input().Buffered() > 0 })
	player.Stop()
	if player.Input().Buffered() != 0 || len(player.State().Queue) != 0 {
		t.Fatal("stop kept audio")
	}
	waitFor(t, "stopped", func() bool { return !player.Playing() })
}

func TestPlayerPauseResume(t *testing.T) {
	mixer := NewMixer(48000, 1)
	player := NewPlayer(mixer, "music", InputOptions{})
	player.Enqueue(PCMItem("one", "", constant(100, 960*3), 48000, 1))
	waitFor(t, "buffered", func() bool { return player.Input().Buffered() == 60*time.Millisecond })
	player.Pause()
	if got := drain(mixer, 2); len(got) != 0 || !player.State().Paused {
		t.Fatalf("paused player played %v", got)
	}
	player.Resume()
	if got := drain(mixer, 3); len(got) != 3 {
		t.Fatalf("resumed %v", got)
	}
	_ = context.Background()
}

func TestProfiles(t *testing.T) {
	music := MusicProfile(0)
	if err := music.Validate(); err != nil {
		t.Fatal(err)
	}
	options := music.AudioOptions()
	if options.Source != "music" || options.Channels != 2 || options.SampleRate != 48000 || options.Encoder.Application != participant.OpusApplicationAudio ||
		options.Encoder.DTX || options.Encoder.BitrateBPS != 128000 {
		t.Fatalf("music publication %+v / %+v", options, *options.Encoder)
	}
	if err := MusicProfile(96000).Validate(); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []Profile{MusicProfile(64000), MusicProfile(160000), {Name: "music", Source: "music", Channels: 1, Encoder: participant.MusicEncoderOptions(0)},
		{Name: "music", Source: "music", Channels: 2, Encoder: participant.AudioEncoderOptions{Application: "audio", BitrateBPS: 128000, DTX: true}}} {
		if bad.Validate() == nil {
			t.Fatalf("accepted %+v", bad)
		}
	}
	voice := VoiceProfile()
	if voice.Validate() != nil || voice.AudioOptions().Source != "microphone" || voice.Channels != 1 || voice.Encoder.Application != participant.OpusApplicationVoIP {
		t.Fatalf("voice %+v", voice)
	}
}
