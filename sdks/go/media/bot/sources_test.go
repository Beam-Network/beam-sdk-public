package bot

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestDetectSourceKind(t *testing.T) {
	for input, kind := range map[string]string{
		"/music/song.mp3": SourceFile, "song.flac": SourceFile, "file:///music/a.ogg": SourceFile, `C:\music\a.mp3`: SourceFile,
		"https://cdn.example/a.mp3": SourceURL, "https://cdn.example/live/index.M3U8?token=1": SourceHLS,
		"rtmp://ingest.example/live/key": SourceRTMP, "rtmps://ingest.example/live/key": SourceRTMP,
	} {
		if got := DetectSourceKind(input); got != kind {
			t.Fatalf("%s: %s, want %s", input, got, kind)
		}
	}
}

func TestFFmpegArgs(t *testing.T) {
	args, err := MediaSource{Input: "https://cdn.example/live.m3u8", Seek: 1500 * time.Millisecond}.ffmpegArgs(48000, 2)
	if err != nil {
		t.Fatal(err)
	}
	line := strings.Join(args, " ")
	for _, want := range []string{"-protocol_whitelist http,https,tcp,tls,crypto,hls", "-ss 1.500 -i https://cdn.example/live.m3u8",
		"-f s16le", "-ac 2 -ar 48000 pipe:1", "-vn"} {
		if !strings.Contains(line, want) {
			t.Fatalf("args %q lack %q", line, want)
		}
	}
	file, _ := MediaSource{Input: "file:///tmp/a.mp3"}.ffmpegArgs(16000, 1)
	if !slices.Contains(file, "/tmp/a.mp3") || !strings.Contains(strings.Join(file, " "), "-protocol_whitelist file ") {
		t.Fatalf("file args %v", file)
	}
	if _, err := (MediaSource{Input: "rtmp://x/live/k", Seek: time.Second}).ffmpegArgs(48000, 2); err == nil {
		t.Fatal("seek on live RTMP accepted")
	}
	rtmp, _ := MediaSource{Input: "rtmp://x/live/k"}.ffmpegArgs(48000, 2)
	if !strings.Contains(strings.Join(rtmp, " "), "-protocol_whitelist rtmp,rtmps,tcp,tls") {
		t.Fatalf("rtmp args %v", rtmp)
	}
}

// Decodes a real file through ffmpeg (skipped when ffmpeg is not installed).
func TestFFmpegDecodesFileAndSeeks(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not installed")
	}
	path := filepath.Join(t.TempDir(), "tone.wav")
	if err := os.WriteFile(path, EncodeWAV(sine(16000, 1, 440, 1, 8000), 16000, 1), 0o644); err != nil {
		t.Fatal(err)
	}
	read := func(stream *FFmpegStream) []int16 {
		var all []int16
		buffer := make([]int16, 3001) // odd size: frames are never split
		for {
			n, err := stream.Read(buffer)
			all = append(all, buffer[:n]...)
			if errors.Is(err, io.EOF) {
				return all
			}
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	stream, err := OpenSource(context.Background(), MediaSource{Input: path}, 48000, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	pcm := read(stream)
	if frames := len(pcm) / 2; frames < 47000 || frames > 49000 || len(pcm)%2 != 0 {
		t.Fatalf("decoded %d samples, want 1 s of 48 kHz stereo", len(pcm))
	}
	if stream.Position() < 990*time.Millisecond {
		t.Fatalf("position %v", stream.Position())
	}
	if err := stream.Seek(context.Background(), 500*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if rest := read(stream); len(rest)/2 > 26000 || len(rest)/2 < 22000 {
		t.Fatalf("after seek %d frames, want about 0.5 s", len(rest)/2)
	}
	missing, err := OpenSource(context.Background(), MediaSource{Input: filepath.Join(t.TempDir(), "missing.mp3")}, 48000, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer missing.Close()
	if _, err := missing.Read(make([]int16, 10)); err == nil || errors.Is(err, io.EOF) || !strings.Contains(err.Error(), "ffmpeg") {
		t.Fatalf("a missing file reads as %v, want the ffmpeg error", err)
	}
}
