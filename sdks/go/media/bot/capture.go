package bot

// Brick capture: rolling buffers of the last N seconds per track and mixed, Ogg Opus, WAV and
// IVF writers, a session recorder with its manifest, and upload to a PUT URL.

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
	"github.com/Beam-Network/beam-sdk-public/sdks/go/media/participant"
)

// ---- writers ----

// TrackWriter stores one track's encoded frames in a playable container.
type TrackWriter interface {
	Write(frame []byte, keyframe bool, rtpTimestamp uint32) error
	Close() error
}

// OggOpusWriter writes Opus frames as Ogg Opus (RFC 7845), one packet per page. Granule
// positions come from the RTP timestamps (48 kHz), so gaps in the stream (DTX, mute, loss)
// keep their real duration and tracks of one call stay aligned.
type OggOpusWriter struct {
	out      io.Writer
	closer   io.Closer
	serial   uint32
	sequence uint32
	started  bool
	first    uint32 // RTP timestamp of the first frame
	last     uint32
	position uint64 // samples since the first frame's start
	pending  []byte // the last packet, written on the next Write or with end of stream on Close
	granule  uint64
}

// oggPreSkip is the Opus encoder delay at 48 kHz signalled in OpusHead.
const oggPreSkip = 312

// NewOggOpusFile creates an Ogg Opus file.
func NewOggOpusFile(path string) (*OggOpusWriter, error) {
	file, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	writer, err := NewOggOpusWriter(file)
	if err != nil {
		file.Close()
		return nil, err
	}
	writer.closer = file
	return writer, nil
}

// NewOggOpusWriter writes Ogg Opus (stereo, 48 kHz) to any writer.
func NewOggOpusWriter(out io.Writer) (*OggOpusWriter, error) {
	var serial [4]byte
	_, _ = rand.Read(serial[:])
	writer := &OggOpusWriter{out: out, serial: binary.LittleEndian.Uint32(serial[:])}
	head := make([]byte, 19)
	copy(head, "OpusHead")
	head[8], head[9] = 1, 2 // version, channels
	binary.LittleEndian.PutUint16(head[10:], oggPreSkip)
	binary.LittleEndian.PutUint32(head[12:], 48000)
	if err := writer.page(head, 0x02, 0); err != nil {
		return nil, err
	}
	vendor := "beam-network-sdk"
	tags := make([]byte, 8+4+len(vendor)+4)
	copy(tags, "OpusTags")
	binary.LittleEndian.PutUint32(tags[8:], uint32(len(vendor)))
	copy(tags[12:], vendor)
	if err := writer.page(tags, 0, 0); err != nil {
		return nil, err
	}
	return writer, nil
}

// Write adds one Opus frame received with rtpTimestamp.
func (ogg *OggOpusWriter) Write(frame []byte, _ bool, timestamp uint32) error {
	if len(frame) == 0 {
		return nil
	}
	if !ogg.started {
		ogg.started, ogg.first, ogg.last = true, timestamp, timestamp
	}
	if delta := timestamp - ogg.last; delta < 1<<31 { // later frame (wraps handled); earlier ones keep the position
		ogg.position += uint64(delta)
		ogg.last = timestamp
	}
	if ogg.pending != nil {
		if err := ogg.page(ogg.pending, 0, ogg.granule); err != nil {
			return err
		}
	}
	end := oggPreSkip + ogg.position + uint64(OpusSamples(frame))
	ogg.granule = max(ogg.granule, end)
	ogg.pending = append([]byte{}, frame...)
	return nil
}

// Close writes the last page (end of stream) and closes the file.
func (ogg *OggOpusWriter) Close() error {
	var err error
	if ogg.pending != nil {
		err = ogg.page(ogg.pending, 0x04, ogg.granule)
		ogg.pending = nil
	} else {
		err = ogg.page(nil, 0x04, ogg.granule)
	}
	if ogg.closer != nil {
		err = errors.Join(err, ogg.closer.Close())
		ogg.closer = nil
	}
	return err
}

// page writes one Ogg page holding one packet.
func (ogg *OggOpusWriter) page(packet []byte, headerType byte, granule uint64) error {
	var lacing []byte // a nil packet gives a page without segment (end of an empty stream)
	for remaining := len(packet); packet != nil; remaining -= 255 {
		if remaining < 255 {
			lacing = append(lacing, byte(remaining))
			break
		}
		lacing = append(lacing, 255)
	}
	if len(lacing) > 255 {
		return errors.New("bot: Opus packet too large for one Ogg page")
	}
	page := make([]byte, 27+len(lacing)+len(packet))
	copy(page, "OggS")
	page[5] = headerType
	binary.LittleEndian.PutUint64(page[6:], granule)
	binary.LittleEndian.PutUint32(page[14:], ogg.serial)
	binary.LittleEndian.PutUint32(page[18:], ogg.sequence)
	page[26] = byte(len(lacing))
	copy(page[27:], lacing)
	copy(page[27+len(lacing):], packet)
	binary.LittleEndian.PutUint32(page[22:], oggCRC(page))
	ogg.sequence++
	_, err := ogg.out.Write(page)
	return err
}

var oggCRCTable = func() (table [256]uint32) {
	for i := range table {
		value := uint32(i) << 24
		for range 8 {
			if value&0x80000000 != 0 {
				value = value<<1 ^ 0x04c11db7
			} else {
				value <<= 1
			}
		}
		table[i] = value
	}
	return table
}()

func oggCRC(page []byte) uint32 {
	var crc uint32
	for _, b := range page {
		crc = crc<<8 ^ oggCRCTable[byte(crc>>24)^b]
	}
	return crc
}

// OpusSamples is the duration of an Opus packet in 48 kHz samples, from its TOC byte (RFC 6716 3.1).
func OpusSamples(packet []byte) int {
	if len(packet) == 0 {
		return 0
	}
	config := packet[0] >> 3
	var frame int // samples per frame at 48 kHz
	switch {
	case config < 12: // SILK: 10, 20, 40, 60 ms
		frame = []int{480, 960, 1920, 2880}[config%4]
	case config < 16: // hybrid: 10, 20 ms
		frame = []int{480, 960}[config%2]
	default: // CELT: 2.5, 5, 10, 20 ms
		frame = []int{120, 240, 480, 960}[config%4]
	}
	switch packet[0] & 0x03 {
	case 0:
		return frame
	case 1, 2:
		return 2 * frame
	}
	if len(packet) < 2 {
		return 0
	}
	return int(packet[1]&0x3f) * frame
}

// IVFWriter writes VP8 frames as IVF (timebase 1/90000), starting at the first key frame.
type IVFWriter struct {
	out     io.WriteSeeker
	closer  io.Closer
	frames  uint32
	started bool
	first   uint32
}

// NewIVFFile creates an IVF file.
func NewIVFFile(path string) (*IVFWriter, error) {
	file, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	return &IVFWriter{out: file, closer: file}, nil
}

// NewIVFWriter writes IVF to a seekable writer (the frame count is patched on Close).
func NewIVFWriter(out io.WriteSeeker) *IVFWriter { return &IVFWriter{out: out} }

func (ivf *IVFWriter) header(width, height uint16) error {
	header := make([]byte, 32)
	copy(header[0:4], "DKIF")
	binary.LittleEndian.PutUint16(header[6:], 32)
	copy(header[8:12], "VP80")
	binary.LittleEndian.PutUint16(header[12:], width)
	binary.LittleEndian.PutUint16(header[14:], height)
	binary.LittleEndian.PutUint32(header[16:], 90000)
	binary.LittleEndian.PutUint32(header[20:], 1)
	_, err := ivf.out.Write(header)
	return err
}

// Write adds one VP8 frame (frames before the first key frame are skipped).
func (ivf *IVFWriter) Write(frame []byte, keyframe bool, timestamp uint32) error {
	if !ivf.started {
		if !keyframe || len(frame) < 10 {
			return nil // a decoder needs a key frame first
		}
		width := binary.LittleEndian.Uint16(frame[6:]) & 0x3fff
		height := binary.LittleEndian.Uint16(frame[8:]) & 0x3fff
		if err := ivf.header(width, height); err != nil {
			return err
		}
		ivf.started, ivf.first = true, timestamp
	}
	record := make([]byte, 12)
	binary.LittleEndian.PutUint32(record[0:], uint32(len(frame)))
	binary.LittleEndian.PutUint64(record[4:], uint64(timestamp-ivf.first))
	if _, err := ivf.out.Write(append(record, frame...)); err != nil {
		return err
	}
	ivf.frames++
	return nil
}

// Frames is the number of frames written.
func (ivf *IVFWriter) Frames() uint32 { return ivf.frames }

// Close patches the frame count and closes the file.
func (ivf *IVFWriter) Close() error {
	var err error
	if ivf.started {
		count := make([]byte, 4)
		binary.LittleEndian.PutUint32(count, ivf.frames)
		if _, err = ivf.out.Seek(24, io.SeekStart); err == nil {
			_, err = ivf.out.Write(count)
		}
	}
	if ivf.closer != nil {
		err = errors.Join(err, ivf.closer.Close())
	}
	return err
}

// EncodeWAV returns a 16-bit PCM WAV file.
func EncodeWAV(samples []int16, sampleRate, channels int) []byte {
	var buffer bytes.Buffer
	_ = WriteWAV(&buffer, samples, sampleRate, channels)
	return buffer.Bytes()
}

// WriteWAV writes a 16-bit PCM WAV file.
func WriteWAV(out io.Writer, samples []int16, sampleRate, channels int) error {
	size := uint32(len(samples) * 2)
	header := make([]byte, 44)
	copy(header[0:], "RIFF")
	binary.LittleEndian.PutUint32(header[4:], 36+size)
	copy(header[8:], "WAVEfmt ")
	binary.LittleEndian.PutUint32(header[16:], 16)
	binary.LittleEndian.PutUint16(header[20:], 1)
	binary.LittleEndian.PutUint16(header[22:], uint16(channels))
	binary.LittleEndian.PutUint32(header[24:], uint32(sampleRate))
	binary.LittleEndian.PutUint32(header[28:], uint32(sampleRate*channels*2))
	binary.LittleEndian.PutUint16(header[32:], uint16(channels*2))
	binary.LittleEndian.PutUint16(header[34:], 16)
	copy(header[36:], "data")
	binary.LittleEndian.PutUint32(header[40:], size)
	if _, err := out.Write(header); err != nil {
		return err
	}
	return binary.Write(out, binary.LittleEndian, samples)
}

// ---- rolling buffers ----

// FrameBuffer keeps the last Window of one track's encoded frames (by arrival time). For video
// it keeps back to a key frame so a clip starts decodable.
type FrameBuffer struct {
	Window time.Duration

	mu     sync.Mutex
	frames []participant.EncodedFrame
}

// Push adds a frame and drops frames older than the window.
func (buffer *FrameBuffer) Push(frame participant.EncodedFrame) {
	frame.Data = append([]byte{}, frame.Data...)
	buffer.mu.Lock()
	defer buffer.mu.Unlock()
	buffer.frames = append(buffer.frames, frame)
	cutoff := frame.ReceivedAt.Add(-buffer.Window)
	drop := 0
	for drop < len(buffer.frames) && buffer.frames[drop].ReceivedAt.Before(cutoff) {
		drop++
	}
	if drop > 0 && frame.Track.Kind == "video" {
		// Keep from the last key frame at or before the cutoff point.
		for drop > 0 && !buffer.frames[drop].Keyframe {
			drop--
		}
	}
	if drop > 0 {
		buffer.frames = append([]participant.EncodedFrame{}, buffer.frames[drop:]...)
	}
}

// Snapshot returns the buffered frames, oldest first.
func (buffer *FrameBuffer) Snapshot() []participant.EncodedFrame {
	buffer.mu.Lock()
	defer buffer.mu.Unlock()
	return append([]participant.EncodedFrame{}, buffer.frames...)
}

// PCMBuffer keeps the last Window of interleaved PCM (the mixed audio of a call).
type PCMBuffer struct {
	SampleRate, Channels int
	Window               time.Duration

	mu      sync.Mutex
	samples []int16
}

// Write appends PCM and drops what is older than the window.
func (buffer *PCMBuffer) Write(samples []int16) {
	buffer.mu.Lock()
	defer buffer.mu.Unlock()
	buffer.samples = append(buffer.samples, samples...)
	limit := int(buffer.Window.Seconds()*float64(buffer.SampleRate)) * buffer.Channels
	if len(buffer.samples) > limit {
		// Copy when the slack grows, so the backing array stays near the window size.
		if cap(buffer.samples) > 2*limit+1 {
			buffer.samples = append(make([]int16, 0, limit+limit/2), buffer.samples[len(buffer.samples)-limit:]...)
		} else {
			buffer.samples = buffer.samples[len(buffer.samples)-limit:]
		}
	}
}

// Snapshot returns the buffered PCM.
func (buffer *PCMBuffer) Snapshot() []int16 {
	buffer.mu.Lock()
	defer buffer.mu.Unlock()
	return append([]int16{}, buffer.samples...)
}

// ---- recorder ----

// Manifest describes a recording: one entry per track file, and the session timeline.
type Manifest struct {
	SessionID string          `json:"session_id"`
	StartedAt time.Time       `json:"started_at"`
	EndedAt   time.Time       `json:"ended_at"`
	Tracks    []ManifestTrack `json:"tracks"`
	Events    []ManifestEvent `json:"events"`
}

// ManifestTrack is one recorded track file.
type ManifestTrack struct {
	File          string    `json:"file"`
	TrackID       string    `json:"track_id"`
	ParticipantID string    `json:"participant_id"`
	Identity      string    `json:"identity"`
	Name          *string   `json:"name"`
	Kind          string    `json:"kind"`
	Source        string    `json:"source"`
	Codec         string    `json:"codec"`
	FirstFrameAt  time.Time `json:"first_frame_at"`
	Frames        int64     `json:"frames"`
	// DurationMS is the track's span from its RTP timestamps (gaps included).
	DurationMS int64 `json:"duration_ms"`

	firstTS, lastTS uint32
	lastSamples     int64 // duration of the last frame, in clock units
}

// ManifestEvent is one timeline event (participant_joined, track_published, dominant_speaker…).
type ManifestEvent struct {
	At       time.Time `json:"at"`
	Type     string    `json:"type"`
	Identity string    `json:"identity,omitempty"`
	TrackID  string    `json:"track_id,omitempty"`
	Detail   string    `json:"detail,omitempty"`
}

// RecorderConfig configures a Recorder.
type RecorderConfig struct {
	// Directory receives the files (created).
	Directory string
	// Window, when set, keeps a rolling buffer of every track (Clip) besides the files.
	Window time.Duration
	// NoFiles keeps only the rolling buffers (a "last N seconds" clip bot).
	NoFiles bool
	// Consent, when set, gates capture: frames are dropped until its activities are granted
	// (the recording badge is shown), and for good when they are refused.
	Consent *Consent
}

// Recorder stores every received track as it arrives (Opus to Ogg, VP8 to IVF; SFrame is
// already removed by the participant) with a manifest of participants, tracks and dominant
// speakers. Attach it to a bot with Listen including the tracks to record.
type Recorder struct {
	config   RecorderConfig
	log      *slog.Logger
	mu       sync.Mutex
	writers  map[string]TrackWriter
	tracks   map[string]*ManifestTrack
	buffers  map[string]*FrameBuffer
	failed   map[string]bool
	man      Manifest
	dominant string
	finished bool // frames and events after Finish are ignored
}

var unsafeName = regexp.MustCompile(`[^A-Za-z0-9_.-]+`)

// NewRecorder attaches a recorder to a bot (before Start).
func NewRecorder(bot *Bot, config RecorderConfig) (*Recorder, error) {
	if config.Directory == "" {
		config.Directory = "recording"
	}
	if err := os.MkdirAll(config.Directory, 0o755); err != nil {
		return nil, err
	}
	rec := &Recorder{config: config, log: bot.log, writers: map[string]TrackWriter{}, tracks: map[string]*ManifestTrack{},
		buffers: map[string]*FrameBuffer{}, failed: map[string]bool{}, man: Manifest{StartedAt: time.Now().UTC(), Events: []ManifestEvent{}}}
	bot.Handle(participant.Handlers{
		OnEncodedFrame:      rec.Frame,
		OnParticipantJoined: func(p media.Participant) { rec.Event("participant_joined", p.Identity, "", "") },
		OnParticipantLeft:   func(p media.Participant, reason string) { rec.Event("participant_left", p.Identity, "", reason) },
		OnTrackPublished: func(p media.Participant, t media.Track) {
			rec.Event("track_published", p.Identity, t.TrackID, t.Source)
		},
		OnTrackUnpublished: func(p media.Participant, t media.Track) { rec.Event("track_unpublished", p.Identity, t.TrackID, "") },
		OnActiveSpeakers: func(_ []participant.ActiveSpeaker, speaker *media.Participant) {
			if speaker == nil {
				return
			}
			rec.mu.Lock()
			changed := speaker.Identity != rec.dominant
			rec.dominant = speaker.Identity
			rec.mu.Unlock()
			if changed {
				rec.Event("dominant_speaker", speaker.Identity, "", "")
			}
		},
	})
	return rec, nil
}

// Event adds a timeline event.
func (rec *Recorder) Event(kind, identity, trackID, detail string) {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if rec.finished {
		return
	}
	rec.man.Events = append(rec.man.Events, ManifestEvent{At: time.Now().UTC(), Type: kind, Identity: identity, TrackID: trackID, Detail: detail})
}

// Frame stores one received frame.
func (rec *Recorder) Frame(frame participant.EncodedFrame) {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if rec.finished || (rec.config.Consent != nil && !rec.config.Consent.Granted()) {
		return
	}
	id := frame.Track.TrackID
	if rec.config.Window > 0 {
		buffer, ok := rec.buffers[id]
		if !ok {
			buffer = &FrameBuffer{Window: rec.config.Window}
			rec.buffers[id] = buffer
		}
		buffer.Push(frame)
	}
	if rec.config.NoFiles || rec.failed[id] {
		return
	}
	writer, ok := rec.writers[id]
	if !ok {
		file := trackFileName(frame)
		var err error
		switch frame.Codec {
		case "opus":
			writer, err = NewOggOpusFile(filepath.Join(rec.config.Directory, file))
		case "vp8":
			writer, err = NewIVFFile(filepath.Join(rec.config.Directory, file))
		default:
			rec.log.Warn("bot: codec not recorded", "codec", frame.Codec, "track", id)
			rec.failed[id] = true
			return
		}
		if err != nil {
			rec.log.Error("bot: cannot create the track file", "error", err)
			rec.failed[id] = true
			return
		}
		rec.writers[id] = writer
		rec.tracks[id] = &ManifestTrack{File: file, TrackID: id, ParticipantID: frame.Participant.ParticipantID, Identity: frame.Participant.Identity,
			Name: frame.Participant.Name, Kind: frame.Track.Kind, Source: frame.Track.Source, Codec: frame.Codec, FirstFrameAt: frame.ReceivedAt.UTC()}
	}
	if err := writer.Write(frame.Data, frame.Keyframe, frame.RTPTimestamp); err != nil {
		rec.log.Warn("bot: write failed", "track", id, "error", err)
		return
	}
	track := rec.tracks[id]
	if track.Frames == 0 {
		track.firstTS = frame.RTPTimestamp
	}
	if delta := frame.RTPTimestamp - track.lastTS; track.Frames == 0 || delta < 1<<31 {
		track.lastTS = frame.RTPTimestamp
		if frame.Codec == "opus" {
			track.lastSamples = int64(OpusSamples(frame.Data))
		}
	}
	track.Frames++
	clock := int64(90000)
	if frame.Codec == "opus" {
		clock = 48000
	}
	track.DurationMS = (int64(track.lastTS-track.firstTS) + track.lastSamples) * 1000 / clock
}

func trackFileName(frame participant.EncodedFrame) string {
	base := unsafeName.ReplaceAllString(frame.Participant.Identity+"-"+frame.Track.Source+"-"+frame.Track.TrackID, "_")
	if frame.Codec == "vp8" {
		return base + ".ivf"
	}
	return base + ".ogg"
}

// Clip writes the rolling buffers (the last Window of every track) to dir as Ogg and IVF
// files and returns their names.
func (rec *Recorder) Clip(dir string) ([]string, error) {
	rec.mu.Lock()
	buffers := map[string][]participant.EncodedFrame{}
	for id, buffer := range rec.buffers {
		buffers[id] = buffer.Snapshot()
	}
	rec.mu.Unlock()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	var names []string
	var errs []error
	for _, frames := range buffers {
		if len(frames) == 0 {
			continue
		}
		name := "clip-" + trackFileName(frames[0])
		var writer TrackWriter
		var err error
		switch frames[0].Codec {
		case "opus":
			writer, err = NewOggOpusFile(filepath.Join(dir, name))
		case "vp8":
			writer, err = NewIVFFile(filepath.Join(dir, name))
		default:
			continue
		}
		if err != nil {
			errs = append(errs, err)
			continue
		}
		for _, frame := range frames {
			if err := writer.Write(frame.Data, frame.Keyframe, frame.RTPTimestamp); err != nil {
				errs = append(errs, err)
				break
			}
		}
		errs = append(errs, writer.Close())
		names = append(names, name)
	}
	return names, errors.Join(errs...)
}

// Finish closes the files, writes manifest.json and returns every file name.
func (rec *Recorder) Finish(sessionID string) ([]string, error) {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	rec.finished = true
	var names []string
	var errs []error
	for id, writer := range rec.writers {
		errs = append(errs, writer.Close())
		names = append(names, rec.tracks[id].File)
		rec.man.Tracks = append(rec.man.Tracks, *rec.tracks[id])
	}
	rec.writers = map[string]TrackWriter{}
	if rec.man.Tracks == nil {
		rec.man.Tracks = []ManifestTrack{}
	}
	rec.man.SessionID, rec.man.EndedAt = sessionID, time.Now().UTC()
	data, err := json.MarshalIndent(rec.man, "", "  ")
	if err != nil {
		return nil, err
	}
	errs = append(errs, os.WriteFile(filepath.Join(rec.config.Directory, "manifest.json"), data, 0o644))
	return append(names, "manifest.json"), errors.Join(errs...)
}

// Directory is where the files are written.
func (rec *Recorder) Directory() string { return rec.config.Directory }

// ---- upload ----

// uploadURL appends name to the base URL's path and keeps its query (a presigned URL's
// signature parameters).
func uploadURL(base, name string) (string, error) {
	parsed, err := url.Parse(base)
	if err != nil {
		return "", err
	}
	parsed.Path = strings.TrimRight(parsed.Path, "/") + "/" + name
	parsed.RawPath = ""
	return parsed.String(), nil
}

// Uploader PUTs files under a base URL (a presigned prefix, an upload service of yours, a
// bucket gateway): no storage vendor is built in.
type Uploader struct {
	BaseURL       string
	Authorization string
	HTTPClient    *http.Client
}

// Uploaded is one file stored by an Uploader.
type Uploaded struct {
	Name string
	// Location is the URL without its query (a presigned URL's signature stays in the bot).
	Location string
	Bytes    int64
}

// Upload PUTs each file of dir named in names to <BaseURL>/<name>.
func (uploader Uploader) Upload(ctx context.Context, dir string, names []string) error {
	_, err := uploader.UploadFiles(ctx, dir, names)
	return err
}

// UploadFiles PUTs each file and returns where each one went.
func (uploader Uploader) UploadFiles(ctx context.Context, dir string, names []string) ([]Uploaded, error) {
	client := uploader.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Minute}
	}
	var out []Uploaded
	for _, name := range names {
		size, err := uploader.put(ctx, client, filepath.Join(dir, name), name)
		if err != nil {
			return out, err
		}
		target, _ := uploadURL(uploader.BaseURL, name)
		out = append(out, Uploaded{Name: name, Location: withoutQuery(target), Bytes: size})
	}
	return out, nil
}

func withoutQuery(raw string) string {
	parsed, err := url.Parse(raw)
	if err != nil {
		return raw
	}
	parsed.RawQuery, parsed.ForceQuery, parsed.Fragment = "", false, ""
	return parsed.String()
}

// RecordingData is the data of a bot.recording delivery (shared with the Python kit): a
// capture uploaded to Location.
type RecordingData struct {
	// Format is the container: ogg, ivf, wav or json.
	Format     string `json:"format"`
	Bytes      int64  `json:"bytes"`
	DurationMS int64  `json:"duration_ms"`
	Location   string `json:"location"`
	TrackID    string `json:"track_id,omitempty"`
	Identity   string `json:"identity,omitempty"`
}

// NewRecordingData describes a capture uploaded to a URL (its query is dropped).
func NewRecordingData(uploadedURL string, bytes int64, format string, durationMS int64, trackID, identity string) RecordingData {
	return RecordingData{Format: format, Bytes: bytes, DurationMS: durationMS, Location: withoutQuery(uploadedURL),
		TrackID: trackID, Identity: identity}
}

// Recordings describes the uploaded track files of a finished recording (the manifest is left
// out): one bot.recording each.
func (rec *Recorder) Recordings(uploaded []Uploaded) []RecordingData {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	byFile := map[string]ManifestTrack{}
	for _, track := range rec.man.Tracks {
		byFile[track.File] = track
	}
	var out []RecordingData
	for _, file := range uploaded {
		track, ok := byFile[file.Name]
		if !ok {
			continue
		}
		out = append(out, RecordingData{Format: strings.TrimPrefix(filepath.Ext(file.Name), "."), Bytes: file.Bytes,
			DurationMS: track.DurationMS, Location: file.Location, TrackID: track.TrackID, Identity: track.Identity})
	}
	return out
}

func (uploader Uploader) put(ctx context.Context, client *http.Client, path, name string) (int64, error) {
	file, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return 0, err
	}
	target, err := uploadURL(uploader.BaseURL, name)
	if err != nil {
		return 0, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPut, target, file)
	if err != nil {
		return 0, err
	}
	request.ContentLength = info.Size()
	if uploader.Authorization != "" {
		request.Header.Set("Authorization", uploader.Authorization)
	}
	response, err := client.Do(request)
	if err != nil {
		return 0, err
	}
	response.Body.Close()
	if response.StatusCode/100 != 2 {
		return 0, fmt.Errorf("bot: upload %s: HTTP %d", name, response.StatusCode)
	}
	return info.Size(), nil
}
