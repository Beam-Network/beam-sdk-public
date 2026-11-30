package bot

import (
	"bytes"
	"encoding/binary"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
	"github.com/Beam-Network/beam-sdk-public/sdks/go/media/participant"
)

func encodedFrame(kind string, at time.Time, keyframe bool) participant.EncodedFrame {
	return participant.EncodedFrame{TrackInfo: participant.TrackInfo{Participant: media.Participant{Identity: "ann"},
		Track: media.Track{TrackID: "t_1", Kind: kind, Source: "camera"}}, Codec: "vp8", Data: []byte{1, 2, 3}, Keyframe: keyframe, ReceivedAt: at}
}

func TestRollingBuffers(t *testing.T) {
	start := time.Unix(1000, 0)
	audio := &FrameBuffer{Window: time.Second}
	for i := range 100 { // 2 s of 20 ms frames
		audio.Push(encodedFrame("audio", start.Add(time.Duration(i)*20*time.Millisecond), false))
	}
	frames := audio.Snapshot()
	if len(frames) != 51 || frames[0].ReceivedAt != start.Add(980*time.Millisecond) {
		t.Fatalf("audio window: %d frames from %v", len(frames), frames[0].ReceivedAt.Sub(start))
	}
	// Video keeps back to the key frame before the window, so a clip decodes.
	video := &FrameBuffer{Window: time.Second}
	for i := range 60 { // 2 s at 30 fps, key frames every 0.5 s
		video.Push(encodedFrame("video", start.Add(time.Duration(i)*time.Second/30), i%15 == 0))
	}
	frames = video.Snapshot()
	if !frames[0].Keyframe || frames[0].ReceivedAt.After(start.Add(time.Second-time.Second/30)) || len(frames) > 45 {
		t.Fatalf("video window starts at %v (key %v), %d frames", frames[0].ReceivedAt.Sub(start), frames[0].Keyframe, len(frames))
	}
	mixed := &PCMBuffer{SampleRate: 16000, Channels: 1, Window: 2 * time.Second}
	for i := range 300 {
		mixed.Write(constant(int16(i), 160)) // 10 ms each
	}
	pcm := mixed.Snapshot()
	if len(pcm) != 32000 || pcm[len(pcm)-1] != 299 || pcm[0] != 100 {
		t.Fatalf("pcm window: %d samples, first %d", len(pcm), pcm[0])
	}
}

type seekBuffer struct {
	bytes.Buffer
	data []byte
	pos  int
}

func (buffer *seekBuffer) Write(p []byte) (int, error) {
	if need := buffer.pos + len(p); need > len(buffer.data) {
		buffer.data = append(buffer.data, make([]byte, need-len(buffer.data))...)
	}
	copy(buffer.data[buffer.pos:], p)
	buffer.pos += len(p)
	return len(p), nil
}

func (buffer *seekBuffer) Seek(offset int64, whence int) (int64, error) {
	buffer.pos = int(offset)
	return offset, nil
}

func TestWriters(t *testing.T) {
	wav := EncodeWAV([]int16{1, -1, 2, -2}, 48000, 2)
	if string(wav[:4]) != "RIFF" || string(wav[8:16]) != "WAVEfmt " || binary.LittleEndian.Uint32(wav[40:]) != 8 || len(wav) != 52 {
		t.Fatalf("wav header %v", wav[:44])
	}
	var ivfOut seekBuffer
	ivf := NewIVFWriter(&ivfOut)
	keyframe := []byte{0x10, 0x02, 0x00, 0x9d, 0x01, 0x2a, 0x80, 0x02, 0xe0, 0x01, 0xff}
	_ = ivf.Write([]byte{0x11, 0, 0, 0, 0, 0, 0, 0, 0, 0}, false, 0) // before a key frame: skipped
	_ = ivf.Write(keyframe, true, 9000)
	_ = ivf.Write([]byte{0x11, 0, 0, 0, 0, 0, 0, 0, 0, 0}, false, 12000)
	if err := ivf.Close(); err != nil {
		t.Fatal(err)
	}
	data := ivfOut.data
	if string(data[:4]) != "DKIF" || binary.LittleEndian.Uint16(data[12:]) != 640 || binary.LittleEndian.Uint16(data[14:]) != 480 ||
		binary.LittleEndian.Uint32(data[24:]) != 2 || binary.LittleEndian.Uint64(data[32+4+12+len(keyframe):]) != 3000 {
		t.Fatalf("ivf %x", data[:48])
	}
	var ogg bytes.Buffer
	writer, err := NewOggOpusWriter(&ogg)
	if err != nil {
		t.Fatal(err)
	}
	_ = writer.Write([]byte{0xfc, 0xff, 0xfe}, false, 960)
	_ = writer.Close()
	if !bytes.HasPrefix(ogg.Bytes(), []byte("OggS")) || !bytes.Contains(ogg.Bytes(), []byte("OpusHead")) {
		t.Fatal("not an Ogg Opus stream")
	}
}

func TestUploaderPut(t *testing.T) {
	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "a.ogg"), []byte("audio"), 0o644)
	_ = os.WriteFile(filepath.Join(dir, "manifest.json"), []byte("{}"), 0o644)
	got := map[string]string{}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body, _ := io.ReadAll(request.Body)
		if request.Method != http.MethodPut || request.Header.Get("Authorization") != "Bearer up" || request.ContentLength != int64(len(body)) {
			http.Error(writer, "bad", 400)
			return
		}
		got[request.URL.Path] = string(body)
	}))
	defer server.Close()
	uploader := Uploader{BaseURL: server.URL + "/rec/42/", Authorization: "Bearer up"}
	if err := uploader.Upload(t.Context(), dir, []string{"a.ogg", "manifest.json"}); err != nil {
		t.Fatal(err)
	}
	if got["/rec/42/a.ogg"] != "audio" || got["/rec/42/manifest.json"] != "{}" {
		t.Fatalf("uploaded %v", got)
	}
	uploader.Authorization = "wrong"
	if err := uploader.Upload(t.Context(), dir, []string{"a.ogg"}); err == nil {
		t.Fatal("HTTP 400 accepted")
	}
}
