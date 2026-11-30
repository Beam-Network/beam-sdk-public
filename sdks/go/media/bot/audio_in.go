package bot

// Brick audio_in: per-speaker PCM with participant info, listen all or identities, slot sizing
// (D-B4), resampling and a local mix of every speaker.

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
	"github.com/Beam-Network/beam-sdk-public/sdks/go/media/participant"
)

// Receive slots (D-B4, S63): every participant may hold MaxReceiveSlots receive slots on its WHEP
// connection, audio and video together, whatever its kind (the SFU refuses a larger offer with
// 400); a bot asks what it needs up to that. More voices than its audio slots need the mixed
// program (not in this kit).
const (
	MaxReceiveSlots = media.WHEPReceiveSlotsMax
	// MaxAudioSlots is the most audio slots a bot asks: all of them when it receives no video.
	MaxAudioSlots     = MaxReceiveSlots
	DefaultVideoSlots = 3
)

// Listen is whom a bot receives: everyone, or listed identities, with a track filter.
type Listen struct {
	All        bool
	Identities []string
	// Filter limits kinds and sources (default: audio from microphones). A recorder sets
	// Kinds audio and video and every source.
	Filter participant.SubscriptionFilter
}

// ListenAll receives every participant's microphone.
func ListenAll() Listen { return Listen{All: true} }

// ParseListen reads "all" (or "*") or comma-separated identities; "" and "none" listen to nobody.
func ParseListen(value string) Listen {
	value = strings.TrimSpace(value)
	switch value {
	case "", "none":
		return Listen{}
	case "all", "*":
		return Listen{All: true}
	}
	var identities []string
	for _, identity := range strings.Split(value, ",") {
		if identity = strings.TrimSpace(identity); identity != "" {
			identities = append(identities, identity)
		}
	}
	return Listen{Identities: identities}
}

// WithKinds receives these kinds (audio, video) from every source: a recorder takes
// ListenAll().WithKinds("audio", "video").
func (listen Listen) WithKinds(kinds ...string) Listen {
	listen.Filter.Kinds, listen.Filter.Sources = kinds, nil
	return listen
}

// Empty reports whether the bot receives nothing (publish-only).
func (listen Listen) Empty() bool { return !listen.All && len(listen.Identities) == 0 }

func (listen Listen) filter() participant.SubscriptionFilter {
	filter := listen.Filter
	if len(filter.Kinds) == 0 && len(filter.Sources) == 0 {
		filter.Kinds, filter.Sources = []string{"audio"}, []string{"microphone"}
	}
	return filter
}

func (listen Listen) wantsVideo() bool {
	filter := listen.filter()
	if len(filter.Kinds) == 0 {
		return true
	}
	for _, kind := range filter.Kinds {
		if kind == "video" {
			return true
		}
	}
	return false
}

func (listen Listen) subscribe(p *participant.Participant) {
	filter := listen.filter()
	if listen.All {
		p.SubscribeAll(filter)
		return
	}
	for _, identity := range listen.Identities {
		p.SubscribeIdentity(identity, filter)
	}
}

// audioSources are the audio track sources (S64 adds music).
var audioSources = []string{"microphone", "screen_audio", "custom", media.TrackSourceMusic}

// audioSourcesPerIdentity is how many audio tracks one identity may send that the filter keeps.
func (listen Listen) audioSourcesPerIdentity() int {
	filter := listen.filter()
	if len(filter.Kinds) > 0 && !slices.Contains(filter.Kinds, "audio") {
		return 0
	}
	if len(filter.Sources) == 0 {
		return len(audioSources)
	}
	count := 0
	for _, source := range filter.Sources {
		if slices.Contains(audioSources, source) {
			count++
		}
	}
	return count
}

// SlotsFor sizes the receive slots of a bot (D-B4): no slot for a publish-only bot; video slots
// (DefaultVideoSlots) only when video is wanted; listening to everyone asks every slot the video
// leaves (MaxReceiveSlots counts audio and video together: 29 audio next to 3 video); listing
// identities asks one slot per audio source the filter keeps for each identity (identities ×
// sources), at most that, whatever the token's kind. -1 means no slot of that kind.
func SlotsFor(listen Listen) (audio, video int) {
	if listen.Empty() {
		return -1, -1
	}
	video = -1
	if listen.wantsVideo() {
		video = DefaultVideoSlots
	}
	limit := MaxReceiveSlots - max(0, video)
	switch perIdentity := listen.audioSourcesPerIdentity(); {
	case perIdentity == 0:
		audio = -1
	case listen.All:
		audio = limit
	default:
		audio = max(1, min(len(listen.Identities)*perIdentity, limit))
	}
	return audio, video
}

// FitSlots keeps audio and video slots (-1 or 0: none of that kind) within the MaxReceiveSlots
// of one WHEP connection: video is kept up to the cap and audio gets what is left (-1 when
// nothing is). It returns its inputs when they fit.
func FitSlots(audio, video int) (int, int) {
	videoCount := min(max(0, video), MaxReceiveSlots)
	if video > 0 {
		video = videoCount
	}
	if audio > 0 && audio+videoCount > MaxReceiveSlots {
		audio = MaxReceiveSlots - videoCount
		if audio == 0 {
			audio = -1
		}
	}
	return audio, video
}

// OnHumansSpeaking calls handler when other human participants start or stop speaking, from
// the node's active speakers (no audio slot needed): ducking music under speech. The bot
// itself and other bots are ignored. Call it before Start.
func (bot *Bot) OnHumansSpeaking(handler func(speaking bool)) {
	var mu sync.Mutex
	last := false
	bot.Handle(participant.Handlers{OnActiveSpeakers: func(speakers []participant.ActiveSpeaker, _ *media.Participant) {
		p := bot.Participant()
		speaking := false
		for _, speaker := range speakers {
			id := speaker.Participant.ParticipantID
			if participant.IsBot(speaker.Participant) || p != nil && id == p.Self().ParticipantID {
				continue
			}
			if speaker.LevelDBov < 127 {
				speaking = true
			}
		}
		mu.Lock()
		changed := speaking != last
		last = speaking
		mu.Unlock()
		if changed {
			handler(speaking)
		}
	}})
}

// Speaker is the participant and track a chunk of PCM comes from.
type Speaker struct {
	Participant media.Participant
	Track       media.Track
	// Kind is human or bot (S63).
	Kind string
}

// Chunk is PCM of one speaker, converted to the AudioIn's rate and channels.
type Chunk struct {
	Speaker
	Samples    []int16
	SampleRate int
	Channels   int
	// At is when the frame arrived.
	At time.Time
}

// Duration is the chunk's length.
func (chunk Chunk) Duration() time.Duration {
	if chunk.SampleRate == 0 || chunk.Channels == 0 {
		return 0
	}
	return time.Duration(len(chunk.Samples)/chunk.Channels) * time.Second / time.Duration(chunk.SampleRate)
}

// AudioInConfig configures an AudioIn.
type AudioInConfig struct {
	// SampleRate and Channels of the delivered PCM (default 16,000 Hz mono, what speech models take).
	SampleRate, Channels int
	// IncludeBots also delivers other bots' audio (default: humans only).
	IncludeBots bool
	// OnChunk receives each speaker's PCM (on the participant's goroutines: do not block).
	OnChunk func(Chunk)
	// OnMix receives the local mix of every speaker every MixInterval (nil: no mix).
	OnMix func(samples []int16, at time.Time)
	// MixInterval is the mix period (default 20 ms).
	MixInterval time.Duration
}

// AudioIn decodes and converts the audio the bot receives. It needs Config.Codecs with an
// Opus decoder (participant.Codecs.NewAudioDecoder).
type AudioIn struct {
	bot    *Bot
	config AudioInConfig

	mu         sync.Mutex
	resamplers map[string]*Resampler
	mixer      *Mixer
	stop       chan struct{}
}

// NewAudioIn attaches an AudioIn to a bot (before Start).
func NewAudioIn(bot *Bot, config AudioInConfig) *AudioIn {
	if config.SampleRate == 0 {
		config.SampleRate = 16000
	}
	if config.Channels == 0 {
		config.Channels = 1
	}
	if config.MixInterval == 0 {
		config.MixInterval = 20 * time.Millisecond
	}
	in := &AudioIn{bot: bot, config: config, resamplers: map[string]*Resampler{}, stop: make(chan struct{})}
	if config.OnMix != nil {
		in.mixer = NewMixer(config.SampleRate, config.Channels)
	}
	bot.Handle(participant.Handlers{
		OnAudioFrame: in.frame,
		OnTrackUnpublished: func(_ media.Participant, track media.Track) {
			in.mu.Lock()
			delete(in.resamplers, track.TrackID)
			in.mu.Unlock()
			if in.mixer != nil {
				in.mixer.Remove(track.TrackID)
			}
		},
	})
	if in.mixer != nil {
		go in.mixLoop()
		bot.OnStop(func(context.Context) { in.Close() })
	}
	return in
}

// Close stops the mix.
func (in *AudioIn) Close() {
	in.mu.Lock()
	defer in.mu.Unlock()
	select {
	case <-in.stop:
	default:
		close(in.stop)
	}
}

func (in *AudioIn) frame(frame participant.AudioFrame) {
	kind := media.KindHuman
	if participant.IsBot(frame.Participant) {
		kind = media.KindBot
	}
	if kind == media.KindBot && !in.config.IncludeBots {
		return
	}
	in.mu.Lock()
	resampler, ok := in.resamplers[frame.Track.TrackID]
	if !ok || resampler.InRate != frame.SampleRate || resampler.InChannels != frame.Channels {
		resampler = NewResampler(frame.SampleRate, frame.Channels, in.config.SampleRate, in.config.Channels)
		in.resamplers[frame.Track.TrackID] = resampler
	}
	in.mu.Unlock()
	samples := resampler.Process(frame.Samples)
	if len(samples) == 0 {
		return
	}
	chunk := Chunk{Speaker: Speaker{Participant: frame.Participant, Track: frame.Track, Kind: kind}, Samples: samples,
		SampleRate: in.config.SampleRate, Channels: in.config.Channels, At: frame.ReceivedAt}
	if in.mixer != nil {
		in.mixer.Input(frame.Track.TrackID, InputOptions{MaxBuffer: 200 * time.Millisecond}).Write(samples)
	}
	if in.config.OnChunk != nil {
		in.config.OnChunk(chunk)
	}
}

func (in *AudioIn) mixLoop() {
	frame := in.config.SampleRate * int(in.config.MixInterval/time.Millisecond) / 1000 * in.config.Channels
	ticker := time.NewTicker(in.config.MixInterval)
	defer ticker.Stop()
	for {
		select {
		case <-in.stop:
			return
		case now := <-ticker.C:
			samples, active := in.mixer.Mix(frame)
			if active {
				in.config.OnMix(samples, now)
			}
		}
	}
}

// ---- resampling ----

// Resampler converts interleaved PCM between rates and channel counts: with the same channel
// count each channel is resampled on its own, otherwise channels are averaged (down-mix) and
// duplicated (up-mix). Integer down-sampling ratios use a box filter (48 to 16 kHz), other
// ratios linear interpolation. It keeps state between calls, so a stream can be fed in chunks
// of any size.
type Resampler struct {
	InRate, InChannels, OutRate, OutChannels int

	work     int         // channels resampled: InChannels when equal to OutChannels, else 1
	position float64     // next output position in input frames, relative to the pending frames
	pending  [][]float64 // per working channel
	boxSum   []float64
	boxCount int
}

// NewResampler returns a resampler from inRate/inChannels to outRate/outChannels.
func NewResampler(inRate, inChannels, outRate, outChannels int) *Resampler {
	r := &Resampler{InRate: inRate, InChannels: max(1, inChannels), OutRate: outRate, OutChannels: max(1, outChannels), work: 1}
	if r.InChannels == r.OutChannels {
		r.work = r.InChannels
	}
	r.pending, r.boxSum = make([][]float64, r.work), make([]float64, r.work)
	return r
}

// Process converts one chunk (a new slice).
func (r *Resampler) Process(samples []int16) []int16 {
	frames := len(samples) / r.InChannels
	input := make([][]float64, r.work)
	for c := range input {
		input[c] = make([]float64, frames)
	}
	for i := range frames {
		if r.work == r.InChannels {
			for c := 0; c < r.InChannels; c++ {
				input[c][i] = float64(samples[i*r.InChannels+c])
			}
			continue
		}
		var sum float64
		for c := 0; c < r.InChannels; c++ {
			sum += float64(samples[i*r.InChannels+c])
		}
		input[0][i] = sum / float64(r.InChannels)
	}
	output := make([][]float64, r.work)
	switch {
	case r.InRate == r.OutRate:
		output = input
	case r.InRate > r.OutRate && r.InRate%r.OutRate == 0:
		ratio := r.InRate / r.OutRate
		for i := range frames {
			for c := range r.work {
				r.boxSum[c] += input[c][i]
			}
			r.boxCount++
			if r.boxCount == ratio {
				for c := range r.work {
					output[c] = append(output[c], r.boxSum[c]/float64(ratio))
					r.boxSum[c] = 0
				}
				r.boxCount = 0
			}
		}
	default:
		step := float64(r.InRate) / float64(r.OutRate)
		for c := range r.work {
			r.pending[c] = append(r.pending[c], input[c]...)
		}
		available := len(r.pending[0])
		position := r.position
		for position+1 < float64(available) {
			index := int(position)
			fraction := position - float64(index)
			for c := range r.work {
				output[c] = append(output[c], r.pending[c][index]*(1-fraction)+r.pending[c][index+1]*fraction)
			}
			position += step
		}
		drop := min(int(position), available)
		for c := range r.work {
			r.pending[c] = r.pending[c][drop:]
		}
		r.position = position - float64(drop)
	}
	count := len(output[0])
	result := make([]int16, count*r.OutChannels)
	for i := range count {
		for c := 0; c < r.OutChannels; c++ {
			source := 0
			if r.work > 1 {
				source = c
			}
			result[i*r.OutChannels+c] = clamp16(output[source][i])
		}
	}
	return result
}

func clamp16(value float64) int16 {
	if value > 32767 {
		return 32767
	}
	if value < -32768 {
		return -32768
	}
	if value >= 0 {
		return int16(value + 0.5)
	}
	return int16(value - 0.5)
}
