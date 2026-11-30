//go:build cgo

package bot

import (
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media/participant"
	"github.com/Beam-Network/beam-sdk-public/sdks/go/media/participant/codec/opus"
)

// Real Opus frames with a 1 s gap in RTP time: ffmpeg decodes the file and its duration keeps
// the gap (0.5 s of audio + 1 s gap + 0.5 s of audio).
func TestOggOpusDecodesWithGap(t *testing.T) {
	if _, err := exec.LookPath("ffprobe"); err != nil {
		t.Skip("ffprobe not installed")
	}
	encoder, err := opus.NewEncoderWithOptions(48000, 2, participant.MusicEncoderOptions(0))
	if err != nil {
		t.Fatal(err)
	}
	defer encoder.Close()
	path := filepath.Join(t.TempDir(), "gap.ogg")
	writer, err := NewOggOpusFile(path)
	if err != nil {
		t.Fatal(err)
	}
	tone := sine(48000, 2, 440, 1, 8000)
	timestamp := uint32(123456)
	for i := 0; i < 50; i++ {
		if i == 25 {
			timestamp += 48000 // one second without packets
		}
		frame, err := encoder.Encode(tone[i*1920 : (i+1)*1920])
		if err != nil {
			t.Fatal(err)
		}
		if err := writer.Write(frame, false, timestamp); err != nil {
			t.Fatal(err)
		}
		timestamp += 960
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	out, err := exec.Command("ffprobe", "-v", "error", "-show_entries", "format=duration", "-of", "csv=p=0", path).Output()
	if err != nil {
		t.Fatal(err)
	}
	duration, err := strconv.ParseFloat(strings.TrimSpace(string(out)), 64)
	if err != nil || duration < 1.95 || duration > 2.01 {
		t.Fatalf("duration %q, want about 2 s", out)
	}
	if err := exec.Command("ffmpeg", "-v", "error", "-xerror", "-i", path, "-f", "null", "-").Run(); err != nil {
		t.Fatalf("ffmpeg cannot decode the file: %v", err)
	}
}
