//go:build cgo

package opus

import (
	"math"
	"testing"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media/participant"
)

func settingsOf(t *testing.T, sampleRate, channels int, options participant.AudioEncoderOptions) participant.AudioEncoderOptions {
	t.Helper()
	encoder, err := NewEncoderWithOptions(sampleRate, channels, options)
	if err != nil {
		t.Fatal(err)
	}
	defer encoder.Close()
	settings, err := encoder.(*Encoder).Settings()
	if err != nil {
		t.Fatal(err)
	}
	return settings
}

func TestDefaultEncoderUnchanged(t *testing.T) {
	encoder, err := NewEncoder(48000, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer encoder.Close()
	got, err := encoder.(*Encoder).Settings()
	if err != nil {
		t.Fatal(err)
	}
	want := participant.AudioEncoderOptions{Application: participant.OpusApplicationVoIP, BitrateBPS: 64000}
	if got != want {
		t.Fatalf("default encoder %+v, want %+v", got, want)
	}
	if mono := settingsOf(t, 48000, 1, participant.AudioEncoderOptions{}); mono.BitrateBPS != 32000 || mono.DisableFEC || mono.DTX {
		t.Fatalf("mono default %+v", mono)
	}
}

func TestMusicEncoderOptions(t *testing.T) {
	got := settingsOf(t, 48000, 2, participant.MusicEncoderOptions(0))
	want := participant.AudioEncoderOptions{Application: participant.OpusApplicationAudio, BitrateBPS: 128000, DisableFEC: true, Music: true}
	if got != want {
		t.Fatalf("music encoder %+v, want %+v", got, want)
	}
	if got := settingsOf(t, 48000, 2, participant.MusicEncoderOptions(96000)); got.BitrateBPS != 96000 || got.DTX {
		t.Fatalf("music 96k %+v", got)
	}
	if got := settingsOf(t, 48000, 1, participant.AudioEncoderOptions{DTX: true}); !got.DTX {
		t.Fatalf("DTX not applied: %+v", got)
	}
}

func TestEncoderOptionsRejected(t *testing.T) {
	if _, err := NewEncoderWithOptions(48000, 2, participant.AudioEncoderOptions{Application: "lowdelay"}); err == nil {
		t.Fatal("unknown application accepted")
	}
	if _, err := NewEncoderWithOptions(48000, 2, participant.AudioEncoderOptions{BitrateBPS: 1000}); err == nil {
		t.Fatal("bitrate below the Opus range accepted")
	}
}

func TestMusicStereoRoundTrip(t *testing.T) {
	encoder, err := NewEncoderWithOptions(48000, 2, participant.MusicEncoderOptions(0))
	if err != nil {
		t.Fatal(err)
	}
	defer encoder.Close()
	decoder, err := NewDecoder(2)
	if err != nil {
		t.Fatal(err)
	}
	defer decoder.Close()
	// Left 440 Hz, right silent: the decoded right channel must stay much quieter (true stereo).
	var left, right float64
	for frame := 0; frame < 25; frame++ {
		pcm := make([]int16, 960*2)
		for i := 0; i < 960; i++ {
			pcm[2*i] = int16(12000 * math.Sin(2*math.Pi*440*float64(frame*960+i)/48000))
		}
		data, err := encoder.Encode(pcm)
		if err != nil {
			t.Fatal(err)
		}
		if data[0]&0x04 == 0 {
			t.Fatal("the Opus TOC byte says mono")
		}
		out, err := decoder.Decode(data)
		if err != nil {
			t.Fatal(err)
		}
		if frame < 5 {
			continue
		}
		for i := 0; i+1 < len(out); i += 2 {
			left += math.Abs(float64(out[i]))
			right += math.Abs(float64(out[i+1]))
		}
	}
	if right*4 > left {
		t.Fatalf("stereo image lost: left %.0f right %.0f", left, right)
	}
}
