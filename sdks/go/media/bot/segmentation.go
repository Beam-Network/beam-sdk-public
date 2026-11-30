package bot

// Brick segmentation: voice activity to utterances {participant, start_ms, end_ms, pcm}, a
// speaker timeline and partial-speech events (from examples/server-ai-backends).

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
	"github.com/Beam-Network/beam-sdk-public/sdks/go/media/participant"
)

// VAD decides whether a chunk of PCM is speech.
type VAD interface {
	Speech(samples []int16, sampleRate, channels int) bool
}

// EnergyVAD is an RMS threshold detector (0–1, default 0.012): cheap, good enough for clean
// call audio (browsers already apply noise suppression).
type EnergyVAD struct{ Threshold float64 }

// Speech reports whether the chunk's RMS reaches the threshold.
func (vad EnergyVAD) Speech(samples []int16, _, _ int) bool {
	threshold := vad.Threshold
	if threshold == 0 {
		threshold = 0.012
	}
	return rms(samples) >= threshold
}

// Utterance is one speaker's speech between silences; times are milliseconds since the bot's
// clock origin (Bot.StartedAt).
type Utterance struct {
	Speaker
	StartMS, EndMS int64
	Samples        []int16
	SampleRate     int
	Channels       int
}

// Duration is the utterance's audio length.
func (utterance Utterance) Duration() time.Duration {
	return time.Duration(utterance.EndMS-utterance.StartMS) * time.Millisecond
}

// Partial is speech in progress: the audio so far, for live captions and barge-in.
type Partial struct {
	Speaker
	StartMS, NowMS int64
	Samples        []int16
	SampleRate     int
	Channels       int
}

// SegmenterConfig configures a Segmenter.
type SegmenterConfig struct {
	// VAD defaults to EnergyVAD{}.
	VAD VAD
	// Silence ends an utterance (default 700 ms); Min drops shorter speech (default 300 ms);
	// Max cuts long speech (default 15 s).
	Silence, Min, Max time.Duration
	// PartialEvery emits OnPartial while someone speaks (default 1 s; negative: never).
	PartialEvery time.Duration
	OnUtterance  func(Utterance)
	OnPartial    func(Partial)
	// OnSpeaking reports speech start and end per speaker (ducking, barge-in).
	OnSpeaking func(speaker Speaker, speaking bool, atMS int64)
	// Timeline records the speaker segments when set.
	Timeline *Timeline
}

// Segmenter cuts each speaker's stream into utterances. Feed it Chunks (AudioInConfig.OnChunk),
// run Run (or call Tick) so speech ends on time when a DTX stream stops sending, and add its
// Handlers to the bot (Bot.Handle) so a muted, detached or unpublished track ends its speech at
// once.
type Segmenter struct {
	config SegmenterConfig
	origin time.Time

	mu       sync.Mutex
	speakers map[string]*speechState
}

type speechState struct {
	speaker              Speaker
	sampleRate, channels int
	speaking             bool
	startMS, lastLoudMS  int64
	lastPartialMS        int64
	nextMS               int64 // stream clock: end of the last chunk
	buffer               []int16
}

// NewSegmenter returns a segmenter whose times are milliseconds since origin (Bot.StartedAt).
func NewSegmenter(origin time.Time, config SegmenterConfig) *Segmenter {
	if config.VAD == nil {
		config.VAD = EnergyVAD{}
	}
	if config.Silence == 0 {
		config.Silence = 700 * time.Millisecond
	}
	if config.Min == 0 {
		config.Min = 300 * time.Millisecond
	}
	if config.Max == 0 {
		config.Max = 15 * time.Second
	}
	if config.PartialEvery == 0 {
		config.PartialEvery = time.Second
	}
	return &Segmenter{config: config, origin: origin, speakers: map[string]*speechState{}}
}

// Feed adds one chunk of a speaker. A chunk's time is taken from the stream's sample count,
// re-anchored on its arrival time after a gap (DTX, mute).
func (segmenter *Segmenter) Feed(chunk Chunk) {
	if chunk.SampleRate == 0 || chunk.Channels == 0 || len(chunk.Samples) == 0 {
		return
	}
	var events []func()
	segmenter.mu.Lock()
	key := chunk.Track.TrackID
	state, ok := segmenter.speakers[key]
	if !ok {
		state = &speechState{speaker: chunk.Speaker, sampleRate: chunk.SampleRate, channels: chunk.Channels}
		segmenter.speakers[key] = state
	}
	duration := chunk.Duration().Milliseconds()
	arrivedEnd := chunk.At.Sub(segmenter.origin).Milliseconds()
	start := state.nextMS
	if !ok || arrivedEnd-duration-start > 200 || start > arrivedEnd+1000 {
		start = arrivedEnd - duration
	}
	end := start + duration
	state.nextMS = end
	loud := segmenter.config.VAD.Speech(chunk.Samples, chunk.SampleRate, chunk.Channels)
	switch {
	case !state.speaking && loud:
		state.speaking, state.startMS, state.lastLoudMS, state.lastPartialMS = true, start, end, start
		state.buffer = append([]int16{}, chunk.Samples...)
		speaker := state.speaker
		if handler := segmenter.config.OnSpeaking; handler != nil {
			events = append(events, func() { handler(speaker, true, start) })
		}
	case state.speaking:
		state.buffer = append(state.buffer, chunk.Samples...)
		if loud {
			state.lastLoudMS = end
		}
		events = append(events, segmenter.check(state, end)...)
	}
	segmenter.mu.Unlock()
	for _, event := range events {
		event()
	}
}

// Tick ends the speech of speakers silent (or not sending) for Silence at now.
func (segmenter *Segmenter) Tick(now time.Time) {
	nowMS := now.Sub(segmenter.origin).Milliseconds()
	var events []func()
	segmenter.mu.Lock()
	for _, state := range segmenter.speakers {
		if state.speaking && nowMS-state.lastLoudMS >= segmenter.config.Silence.Milliseconds() {
			events = append(events, segmenter.end(state, state.lastLoudMS)...)
		}
	}
	segmenter.mu.Unlock()
	for _, event := range events {
		event()
	}
}

// Run ticks every 100 ms until ctx ends, then flushes.
func (segmenter *Segmenter) Run(ctx context.Context) {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			segmenter.Flush()
			return
		case now := <-ticker.C:
			segmenter.Tick(now)
		}
	}
}

// Flush ends every speech in progress (on stop).
func (segmenter *Segmenter) Flush() {
	var events []func()
	segmenter.mu.Lock()
	for _, state := range segmenter.speakers {
		if state.speaking {
			events = append(events, segmenter.end(state, state.nextMS)...)
		}
	}
	segmenter.mu.Unlock()
	for _, event := range events {
		event()
	}
}

// EndTrack ends the speech in progress of a track at the end of its last chunk and drops the
// track's state (it starts anew if it sends again): the publisher muted or unpublished it, or
// lost its connection.
func (segmenter *Segmenter) EndTrack(trackID string) {
	var events []func()
	segmenter.mu.Lock()
	if state, ok := segmenter.speakers[trackID]; ok {
		if state.speaking {
			events = segmenter.end(state, state.nextMS)
		}
		delete(segmenter.speakers, trackID)
	}
	segmenter.mu.Unlock()
	for _, event := range events {
		event()
	}
}

// Handlers end a track's speech when it stops sending: muted, detached while its publisher
// reconnects (S54), unpublished, or its participant left. Add them with Bot.Handle before Start.
func (segmenter *Segmenter) Handlers() participant.Handlers {
	return participant.Handlers{
		OnTrackMuted: func(_ media.Participant, track media.Track, muted bool) {
			if muted {
				segmenter.EndTrack(track.TrackID)
			}
		},
		OnTrackState: func(_ media.Participant, track media.Track) {
			if track.Detached() {
				segmenter.EndTrack(track.TrackID)
			}
		},
		OnTrackUnpublished: func(_ media.Participant, track media.Track) { segmenter.EndTrack(track.TrackID) },
		OnParticipantLeft: func(left media.Participant, _ string) {
			segmenter.mu.Lock()
			var tracks []string
			for trackID, state := range segmenter.speakers {
				if state.speaker.Participant.ParticipantID == left.ParticipantID {
					tracks = append(tracks, trackID)
				}
			}
			segmenter.mu.Unlock()
			for _, trackID := range tracks {
				segmenter.EndTrack(trackID)
			}
		},
	}
}

// Forget drops a speaker's state (track unpublished), without emitting its speech.
func (segmenter *Segmenter) Forget(trackID string) {
	segmenter.mu.Lock()
	delete(segmenter.speakers, trackID)
	segmenter.mu.Unlock()
}

// check ends or cuts speech, or emits a partial; called with the lock held.
func (segmenter *Segmenter) check(state *speechState, nowMS int64) []func() {
	config := segmenter.config
	if nowMS-state.lastLoudMS >= config.Silence.Milliseconds() {
		return segmenter.end(state, state.lastLoudMS)
	}
	if nowMS-state.startMS >= config.Max.Milliseconds() {
		return segmenter.end(state, nowMS)
	}
	if config.OnPartial != nil && config.PartialEvery > 0 && nowMS-state.lastPartialMS >= config.PartialEvery.Milliseconds() {
		state.lastPartialMS = nowMS
		partial := Partial{Speaker: state.speaker, StartMS: state.startMS, NowMS: nowMS, Samples: append([]int16{}, state.buffer...),
			SampleRate: state.sampleRate, Channels: state.channels}
		return []func(){func() { config.OnPartial(partial) }}
	}
	return nil
}

// end closes the speech at endMS; called with the lock held.
func (segmenter *Segmenter) end(state *speechState, endMS int64) []func() {
	config := segmenter.config
	state.speaking = false
	samples := state.buffer
	state.buffer = nil
	// Keep the audio up to the last loud chunk plus a short tail.
	keep := int((endMS-state.startMS+150)*int64(state.sampleRate)/1000) * state.channels
	if keep < len(samples) && keep > 0 {
		samples = samples[:keep]
	}
	var events []func()
	speaker, startMS := state.speaker, state.startMS
	if handler := config.OnSpeaking; handler != nil {
		events = append(events, func() { handler(speaker, false, endMS) })
	}
	if endMS-startMS < config.Min.Milliseconds() {
		return events
	}
	if config.Timeline != nil {
		config.Timeline.Add(Segment{ParticipantID: speaker.Participant.ParticipantID, Identity: speaker.Participant.Identity,
			StartMS: startMS, EndMS: endMS})
	}
	if config.OnUtterance != nil {
		utterance := Utterance{Speaker: speaker, StartMS: startMS, EndMS: endMS, Samples: samples, SampleRate: state.sampleRate, Channels: state.channels}
		events = append(events, func() { config.OnUtterance(utterance) })
	}
	return events
}

// Segment is one speaker turn of the timeline.
type Segment struct {
	ParticipantID string `json:"participant_id"`
	Identity      string `json:"identity"`
	StartMS       int64  `json:"start_ms"`
	EndMS         int64  `json:"end_ms"`
}

// Timeline is who spoke when.
type Timeline struct {
	mu       sync.Mutex
	segments []Segment
}

// Add records a segment.
func (timeline *Timeline) Add(segment Segment) {
	timeline.mu.Lock()
	timeline.segments = append(timeline.segments, segment)
	timeline.mu.Unlock()
}

// Segments returns the segments ordered by start.
func (timeline *Timeline) Segments() []Segment {
	timeline.mu.Lock()
	defer timeline.mu.Unlock()
	out := append([]Segment{}, timeline.segments...)
	sort.SliceStable(out, func(i, j int) bool { return out[i].StartMS < out[j].StartMS })
	return out
}

// SpeakingAt returns the identities speaking at ms.
func (timeline *Timeline) SpeakingAt(ms int64) []string {
	var out []string
	for _, segment := range timeline.Segments() {
		if segment.StartMS <= ms && ms < segment.EndMS {
			out = append(out, segment.Identity)
		}
	}
	return out
}

// TalkTime sums each identity's speaking time.
func (timeline *Timeline) TalkTime() map[string]time.Duration {
	out := map[string]time.Duration{}
	for _, segment := range timeline.Segments() {
		out[segment.Identity] += time.Duration(segment.EndMS-segment.StartMS) * time.Millisecond
	}
	return out
}
