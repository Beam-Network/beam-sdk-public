package bot

// Brick audio_out: publications with the profiles voice and music (S64), a mixer of several
// sources with per-source volume, ducking, players with a queue, and cancel on barge-in.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"time"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
	"github.com/Beam-Network/beam-sdk-public/sdks/go/media/participant"
)

// ---- profiles ----

// Profile is how a bot publishes audio: track source, channels and Opus encoder settings.
type Profile struct {
	// Name is voice or music.
	Name string
	// Source is the track source: microphone for voice, music for music (S64).
	Source   string
	Channels int
	Encoder  participant.AudioEncoderOptions
}

// Profile names, the same in the Python kit.
const (
	ProfileVoice = "voice"
	ProfileMusic = "music"
)

// OutputSampleRate is the rate of everything a bot publishes.
const OutputSampleRate = 48000

// VoiceProfile is speech: mono microphone, Opus VoIP at 32 kbit/s with FEC (today's defaults).
func VoiceProfile() Profile {
	return Profile{Name: ProfileVoice, Source: "microphone", Channels: 1, Encoder: participant.VoiceEncoderOptions()}
}

// MusicProfile is music (S64): stereo, source music, Opus application audio at bitrateBPS
// (96,000 to 128,000; 0 means 128,000), no DTX. Nodes never count it as an active speaker and
// browsers play it in stereo.
func MusicProfile(bitrateBPS int) Profile {
	return Profile{Name: ProfileMusic, Source: media.TrackSourceMusic, Channels: 2, Encoder: participant.MusicEncoderOptions(bitrateBPS)}
}

// Validate checks a profile; music keeps the S64 settings.
func (profile Profile) Validate() error {
	if profile.Channels != 1 && profile.Channels != 2 {
		return errors.New("bot: a profile has 1 or 2 channels")
	}
	if _, err := profile.Encoder.Resolve(profile.Channels); err != nil {
		return err
	}
	if profile.Source == media.TrackSourceMusic {
		bitrate := profile.Encoder.BitrateBPS
		if profile.Channels != 2 || profile.Encoder.Application != participant.OpusApplicationAudio || profile.Encoder.DTX ||
			bitrate < participant.MusicMinBitrateBPS || bitrate > participant.MusicMaxBitrateBPS {
			return errors.New("bot: music is stereo, Opus application audio at 96–128 kbit/s, without DTX (S64)")
		}
	}
	return nil
}

// AudioOptions is the participant publication of the profile.
func (profile Profile) AudioOptions() participant.AudioOptions {
	encoder := profile.Encoder
	return participant.AudioOptions{Source: profile.Source, SampleRate: OutputSampleRate, Channels: profile.Channels, Encoder: &encoder}
}

// ---- mixer ----

// Ducking lowers the inputs marked Duck while someone in the call speaks (Mixer.SetSpeaking)
// or an input marked Talk (the bot's voice) is audible.
type Ducking struct {
	// Gain applied to ducked inputs (0–1; default 0.25, about −12 dB). 1 disables ducking.
	Gain float64
	// Attack is how fast the gain falls, Release how fast it comes back (default 100 ms, 600 ms).
	Attack, Release time.Duration
	// Threshold is the RMS (0–1) above which a Talk input counts as audible (default 0.01).
	Threshold float64
}

func (ducking Ducking) withDefaults() Ducking {
	if ducking.Gain == 0 {
		ducking.Gain = 0.25
	}
	if ducking.Attack == 0 {
		ducking.Attack = 100 * time.Millisecond
	}
	if ducking.Release == 0 {
		ducking.Release = 600 * time.Millisecond
	}
	if ducking.Threshold == 0 {
		ducking.Threshold = 0.01
	}
	return ducking
}

// InputOptions configure a mixer input.
type InputOptions struct {
	// Volume is the input's gain (0–2; default 1).
	Volume float64
	// Duck lowers this input while someone talks (music under speech).
	Duck bool
	// Talk marks the bot's own voice: while it is audible, Duck inputs are lowered.
	Talk bool
	// MaxBuffer bounds the queued PCM (default 2 s); the oldest samples are dropped beyond it,
	// so live inputs keep a bounded delay.
	MaxBuffer time.Duration
}

// Mixer sums several PCM inputs into one stream at one rate and channel count, with per-input
// volume, ducking and clipping. Inputs are written (push) and the mixer is read frame by frame
// (Mix); a missing input contributes silence.
type Mixer struct {
	SampleRate, Channels int

	mu       sync.Mutex
	inputs   map[string]*MixerInput
	order    []string
	ducking  Ducking
	speaking bool
	gain     float64 // current gain of Duck inputs
}

// MixerInput is one source of a Mixer.
type MixerInput struct {
	mixer   *Mixer
	name    string
	options InputOptions
	buffer  []int16
	paused  bool
	drained chan struct{} // signalled when Mix consumes samples
}

// NewMixer returns a mixer of interleaved PCM at sampleRate and channels.
func NewMixer(sampleRate, channels int) *Mixer {
	return &Mixer{SampleRate: sampleRate, Channels: channels, inputs: map[string]*MixerInput{}, ducking: Ducking{}.withDefaults(), gain: 1}
}

// SetDucking changes the ducking settings.
func (mixer *Mixer) SetDucking(ducking Ducking) {
	mixer.mu.Lock()
	mixer.ducking = ducking.withDefaults()
	mixer.mu.Unlock()
}

// SetSpeaking tells the mixer whether someone in the call speaks (from segmentation or the
// node's active speakers): Duck inputs are lowered meanwhile.
func (mixer *Mixer) SetSpeaking(speaking bool) {
	mixer.mu.Lock()
	mixer.speaking = speaking
	mixer.mu.Unlock()
}

// DuckGain is the gain currently applied to Duck inputs.
func (mixer *Mixer) DuckGain() float64 {
	mixer.mu.Lock()
	defer mixer.mu.Unlock()
	return mixer.gain
}

// Input returns the input called name, creating it with options.
func (mixer *Mixer) Input(name string, options InputOptions) *MixerInput {
	mixer.mu.Lock()
	defer mixer.mu.Unlock()
	if input, ok := mixer.inputs[name]; ok {
		return input
	}
	if options.Volume == 0 {
		options.Volume = 1
	}
	if options.MaxBuffer == 0 {
		options.MaxBuffer = 2 * time.Second
	}
	input := &MixerInput{mixer: mixer, name: name, options: options, drained: make(chan struct{}, 1)}
	mixer.inputs[name] = input
	mixer.order = append(mixer.order, name)
	return input
}

// Remove drops an input.
func (mixer *Mixer) Remove(name string) {
	mixer.mu.Lock()
	defer mixer.mu.Unlock()
	delete(mixer.inputs, name)
	for i, candidate := range mixer.order {
		if candidate == name {
			mixer.order = append(mixer.order[:i], mixer.order[i+1:]...)
			break
		}
	}
}

// Write queues interleaved PCM in the mixer's format.
func (input *MixerInput) Write(samples []int16) { input.write(nil, samples) }

// write queues PCM unless ctx has ended (checked under the lock, so a canceled feeder never
// writes after the Clear that follows its cancel).
func (input *MixerInput) write(ctx context.Context, samples []int16) {
	mixer := input.mixer
	mixer.mu.Lock()
	defer mixer.mu.Unlock()
	if ctx != nil && ctx.Err() != nil {
		return
	}
	input.buffer = append(input.buffer, samples...)
	limit := int(input.options.MaxBuffer.Seconds()*float64(mixer.SampleRate)) * mixer.Channels
	if limit > 0 && len(input.buffer) > limit {
		input.buffer = append([]int16{}, input.buffer[len(input.buffer)-limit:]...)
	}
}

// SetVolume sets the input's gain (0–2).
func (input *MixerInput) SetVolume(volume float64) {
	input.mixer.mu.Lock()
	input.options.Volume = math.Max(0, math.Min(2, volume))
	input.mixer.mu.Unlock()
}

// Volume is the input's gain.
func (input *MixerInput) Volume() float64 {
	input.mixer.mu.Lock()
	defer input.mixer.mu.Unlock()
	return input.options.Volume
}

// SetPaused holds the input's queued PCM without playing it.
func (input *MixerInput) SetPaused(paused bool) {
	input.mixer.mu.Lock()
	input.paused = paused
	input.mixer.mu.Unlock()
}

// Clear drops the queued PCM (skip, barge-in).
func (input *MixerInput) Clear() {
	input.mixer.mu.Lock()
	input.buffer = nil
	input.mixer.mu.Unlock()
}

// Buffered is how much PCM is queued.
func (input *MixerInput) Buffered() time.Duration {
	mixer := input.mixer
	mixer.mu.Lock()
	defer mixer.mu.Unlock()
	return time.Duration(len(input.buffer)/mixer.Channels) * time.Second / time.Duration(mixer.SampleRate)
}

// waitBelow blocks while more than limit is queued (back-pressure for feeders).
func (input *MixerInput) waitBelow(ctx context.Context, limit time.Duration) error {
	for input.Buffered() > limit {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-input.drained:
		case <-time.After(20 * time.Millisecond):
		}
	}
	return nil
}

// Mix returns the next frame of samples (interleaved, frame = samples per channel × channels)
// and whether any input contributed audio.
func (mixer *Mixer) Mix(frame int) ([]int16, bool) {
	mixer.mu.Lock()
	defer mixer.mu.Unlock()
	frameDuration := time.Duration(frame/mixer.Channels) * time.Second / time.Duration(mixer.SampleRate)
	talking := mixer.speaking
	chunks := make(map[string][]int16, len(mixer.inputs))
	active := false
	for _, name := range mixer.order {
		input := mixer.inputs[name]
		if input.paused || len(input.buffer) == 0 {
			continue
		}
		take := min(frame, len(input.buffer))
		chunk := input.buffer[:take]
		input.buffer = input.buffer[take:]
		if len(input.buffer) == 0 {
			input.buffer = nil
		}
		select {
		case input.drained <- struct{}{}:
		default:
		}
		chunks[name] = chunk
		active = true
		if input.options.Talk && rms(chunk) >= mixer.ducking.Threshold {
			talking = true
		}
	}
	// The ducked gain ramps from its value at the frame start to the target, sample by sample.
	start := mixer.gain
	target := 1.0
	if talking {
		target = mixer.ducking.Gain
	}
	end := start
	if target < start {
		end = math.Max(target, start-(1-mixer.ducking.Gain)*float64(frameDuration)/float64(mixer.ducking.Attack))
	} else if target > start {
		end = math.Min(target, start+(1-mixer.ducking.Gain)*float64(frameDuration)/float64(mixer.ducking.Release))
	}
	if math.Abs(end-target) < 1e-9 {
		end = target
	}
	mixer.gain = end
	sums := make([]float64, frame)
	for _, name := range mixer.order {
		chunk, ok := chunks[name]
		if !ok {
			continue
		}
		input := mixer.inputs[name]
		for i, sample := range chunk {
			gain := input.options.Volume
			if input.options.Duck {
				gain *= start + (end-start)*float64(i/mixer.Channels)/float64(max(1, frame/mixer.Channels))
			}
			sums[i] += float64(sample) * gain
		}
	}
	out := make([]int16, frame)
	for i, value := range sums {
		out[i] = clamp16(value)
	}
	return out, active
}

func rms(samples []int16) float64 {
	if len(samples) == 0 {
		return 0
	}
	var sum float64
	for _, sample := range samples {
		value := float64(sample) / 32768
		sum += value * value
	}
	return math.Sqrt(sum / float64(len(samples)))
}

// ---- player ----

// PCMSource is a stream of interleaved 16-bit PCM in the format it was opened for.
type PCMSource interface {
	// Read fills samples and returns how many it wrote; io.EOF ends the stream.
	Read(samples []int16) (int, error)
	Close() error
}

// Item is one entry of a player's queue; Open is called when the item starts.
type Item struct {
	ID    string
	Title string
	Open  func(ctx context.Context, sampleRate, channels int) (PCMSource, error)
}

// PCMItem plays PCM already in memory (for example synthesized speech) in the player's format.
func PCMItem(id, title string, samples []int16, sampleRate, channels int) Item {
	return Item{ID: id, Title: title, Open: func(_ context.Context, outRate, outChannels int) (PCMSource, error) {
		if sampleRate != outRate || channels != outChannels {
			samples = NewResampler(sampleRate, channels, outRate, outChannels).Process(samples)
		}
		return &sliceSource{samples: samples}, nil
	}}
}

type sliceSource struct{ samples []int16 }

func (source *sliceSource) Read(out []int16) (int, error) {
	if len(source.samples) == 0 {
		return 0, io.EOF
	}
	n := copy(out, source.samples)
	source.samples = source.samples[n:]
	return n, nil
}

func (source *sliceSource) Close() error { return nil }

// PlayerState is a snapshot of a player.
type PlayerState struct {
	Current *Item
	Queue   []Item
	Paused  bool
	Volume  float64
}

// Player plays a queue of items into one mixer input: play, pause, resume, skip, stop, volume.
type Player struct {
	input *MixerInput
	log   func(msg string, args ...any)
	base  context.Context // items run under it: AudioOut.Close cancels it (ffmpeg stops)

	mu      sync.Mutex
	queue   []Item
	current *Item
	cancel  context.CancelFunc
	paused  bool
	idle    chan struct{} // closed when nothing plays
	onEnd   func(item Item, err error)
}

// NewPlayer returns a player feeding the mixer input called name.
func NewPlayer(mixer *Mixer, name string, options InputOptions) *Player {
	idle := make(chan struct{})
	close(idle)
	return &Player{input: mixer.Input(name, options), idle: idle, log: func(string, ...any) {}, base: context.Background()}
}

// OnEnd is called when an item ends (err nil at the end of its stream, else why it stopped).
func (player *Player) OnEnd(handler func(item Item, err error)) {
	player.mu.Lock()
	player.onEnd = handler
	player.mu.Unlock()
}

// Input is the player's mixer input.
func (player *Player) Input() *MixerInput { return player.input }

// Enqueue adds an item; it starts at once when nothing plays.
func (player *Player) Enqueue(item Item) {
	player.mu.Lock()
	player.queue = append(player.queue, item)
	start := player.current == nil
	player.mu.Unlock()
	if start {
		player.next()
	}
}

// PlayNow replaces the current item (the queue is kept).
func (player *Player) PlayNow(item Item) {
	player.mu.Lock()
	player.queue = append([]Item{item}, player.queue...)
	player.mu.Unlock()
	player.Skip()
}

// Pause holds playback; Resume continues where it stopped.
func (player *Player) Pause() {
	player.mu.Lock()
	player.paused = true
	player.mu.Unlock()
	player.input.SetPaused(true)
}

// Resume continues a paused player.
func (player *Player) Resume() {
	player.mu.Lock()
	player.paused = false
	player.mu.Unlock()
	player.input.SetPaused(false)
}

// Skip ends the current item and starts the next one.
func (player *Player) Skip() {
	player.mu.Lock()
	cancel := player.cancel
	player.mu.Unlock()
	if cancel != nil {
		cancel() // the feeder ends and starts the next item
	}
	player.input.Clear()
	if cancel == nil {
		player.next()
	}
}

// Stop clears the queue and the current item (barge-in on the bot's voice).
func (player *Player) Stop() {
	player.mu.Lock()
	player.queue = nil
	cancel := player.cancel
	player.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	player.input.Clear()
}

// SetVolume sets the player's volume (0–2, 1 is unchanged).
func (player *Player) SetVolume(volume float64) { player.input.SetVolume(volume) }

// State returns the current item, the queue, paused and volume.
func (player *Player) State() PlayerState {
	player.mu.Lock()
	defer player.mu.Unlock()
	state := PlayerState{Queue: append([]Item{}, player.queue...), Paused: player.paused, Volume: player.input.Volume()}
	if player.current != nil {
		current := *player.current
		state.Current = &current
	}
	return state
}

// Playing reports whether an item is playing or queued audio remains.
func (player *Player) Playing() bool {
	player.mu.Lock()
	current := player.current != nil
	player.mu.Unlock()
	return current || player.input.Buffered() > 0
}

// Idle is closed when nothing plays (to wait for the end of a sentence).
func (player *Player) Idle() <-chan struct{} {
	player.mu.Lock()
	defer player.mu.Unlock()
	return player.idle
}

func (player *Player) next() {
	player.mu.Lock()
	if player.current != nil || len(player.queue) == 0 {
		if player.current == nil {
			select {
			case <-player.idle:
			default:
				close(player.idle)
			}
		}
		player.mu.Unlock()
		return
	}
	item := player.queue[0]
	player.queue = player.queue[1:]
	player.current = &item
	ctx, cancel := context.WithCancel(player.base)
	player.cancel = cancel
	select {
	case <-player.idle:
		player.idle = make(chan struct{})
	default:
	}
	player.mu.Unlock()
	go player.feed(ctx, item)
}

// feed decodes an item into the mixer input, at most half a second ahead of playback.
func (player *Player) feed(ctx context.Context, item Item) {
	mixer := player.input.mixer
	err := func() error {
		source, err := item.Open(ctx, mixer.SampleRate, mixer.Channels)
		if err != nil {
			return err
		}
		defer source.Close()
		buffer := make([]int16, mixer.SampleRate/50*mixer.Channels*5) // 100 ms
		for {
			if err := player.input.waitBelow(ctx, 500*time.Millisecond); err != nil {
				return err
			}
			n, err := source.Read(buffer)
			if n > 0 {
				player.input.write(ctx, append([]int16{}, buffer[:n]...))
			}
			if errors.Is(err, io.EOF) {
				return nil
			}
			if err != nil {
				return err
			}
		}
	}()
	if err == nil {
		// Let the queued tail play out before the item counts as ended.
		for player.input.Buffered() > 0 && ctx.Err() == nil {
			time.Sleep(20 * time.Millisecond)
		}
	}
	player.mu.Lock()
	player.current, player.cancel = nil, nil
	onEnd := player.onEnd
	player.mu.Unlock()
	if ctx.Err() != nil && err == nil {
		err = ctx.Err()
	}
	if onEnd != nil {
		onEnd(item, err)
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		player.log("bot: player item failed", "item", item.ID, "error", err)
	}
	player.next()
}

// ---- publication ----

// AudioOut is a published audio track fed by a mixer: players and pushed PCM are mixed, paced
// in 20 ms frames, encoded with the profile's settings and sent. A music track sends encoded
// silence while nothing plays (no application-level DTX: its RTP timestamps follow real time);
// a voice track sends nothing while silent and advances its RTP timestamp by the gap.
type AudioOut struct {
	Profile Profile
	Mixer   *Mixer

	bot         *Bot
	publication *participant.Publication
	ctx         context.Context
	cancel      context.CancelFunc
	stop        chan struct{}
	once        sync.Once
	voiceOnce   sync.Once
	voice       *Player
	mu          sync.Mutex
	players     []*Player
}

// PublishAudio publishes a track with a profile (voice or music). It needs Config.Codecs with
// NewAudioEncoderWithOptions (opus.NewEncoderWithOptions) and a publish token.
func (bot *Bot) PublishAudio(ctx context.Context, profile Profile) (*AudioOut, error) {
	if err := profile.Validate(); err != nil {
		return nil, err
	}
	p := bot.Participant()
	if p == nil {
		return nil, errors.New("bot: PublishAudio before Start")
	}
	if bot.config.Codecs.NewAudioEncoderWithOptions == nil {
		return nil, fmt.Errorf("bot: profile %s needs Codecs.NewAudioEncoderWithOptions (opus.NewEncoderWithOptions)", profile.Name)
	}
	options := profile.AudioOptions()
	publication, err := p.Publish(ctx, participant.PublishOptions{Audio: &options})
	if err != nil {
		return nil, err
	}
	out := newAudioOut(bot, profile, publication)
	go out.pace(publication.Audio)
	bot.OnStop(func(context.Context) { out.Close() })
	return out, nil
}

func newAudioOut(bot *Bot, profile Profile, publication *participant.Publication) *AudioOut {
	ctx, cancel := context.WithCancel(context.Background())
	return &AudioOut{Profile: profile, Mixer: NewMixer(OutputSampleRate, profile.Channels), bot: bot, publication: publication,
		ctx: ctx, cancel: cancel, stop: make(chan struct{})}
}

// Player returns a player on a new mixer input (for example "music" with Duck, or "voice"
// with Talk). Close stops it.
func (out *AudioOut) Player(name string, options InputOptions) *Player {
	player := NewPlayer(out.Mixer, name, options)
	player.log = out.bot.log.Warn
	player.base = out.ctx
	out.mu.Lock()
	out.players = append(out.players, player)
	out.mu.Unlock()
	return player
}

// Voice is the bot's speech player (input "voice", Talk: it ducks music while audible).
func (out *AudioOut) Voice() *Player {
	out.voiceOnce.Do(func() { out.voice = out.Player("voice", InputOptions{Talk: true}) })
	return out.voice
}

// CancelSpeech stops the bot's voice at once (barge-in); music continues.
func (out *AudioOut) CancelSpeech() { out.Voice().Stop() }

// Publication is the participant publication.
func (out *AudioOut) Publication() *participant.Publication { return out.publication }

// Close stops the players (their ffmpeg processes end), the pacing and the publication.
func (out *AudioOut) Close() {
	out.once.Do(func() {
		out.cancel()
		out.mu.Lock()
		players := append([]*Player{}, out.players...)
		out.mu.Unlock()
		for _, player := range players {
			player.Stop()
		}
		close(out.stop)
		if out.publication != nil {
			_ = out.publication.Close()
		}
	})
}

// pcmTrack is what the pacer sends to (participant.AudioTrack).
type pcmTrack interface {
	WritePCM(samples []int16) error
	SkipTime(gap time.Duration)
}

// pacer turns mixer frames into track writes: continuous tracks (music) send silence frames
// while the mixer is empty, others send nothing and account the gap in RTP time.
type pacer struct {
	mixer      *Mixer
	track      pcmTrack
	frame      int
	continuous bool
	gap        time.Duration
}

const pacePeriod = 20 * time.Millisecond

// tick sends one period.
func (pacer *pacer) tick() error {
	samples, active := pacer.mixer.Mix(pacer.frame)
	if !active && !pacer.continuous {
		pacer.gap += pacePeriod
		return nil
	}
	if pacer.gap > 0 {
		pacer.track.SkipTime(pacer.gap)
		pacer.gap = 0
	}
	return pacer.track.WritePCM(samples)
}

// lost accounts time the schedule could not send (the process was paused).
func (pacer *pacer) lost(duration time.Duration) { pacer.gap += duration }

// pace runs the pacer on a fixed 20 ms schedule (no drift).
func (out *AudioOut) pace(track pcmTrack) {
	pacer := &pacer{mixer: out.Mixer, track: track, frame: OutputSampleRate / 50 * out.Profile.Channels,
		continuous: out.Profile.Source == media.TrackSourceMusic}
	next := time.Now()
	for {
		next = next.Add(pacePeriod)
		wait := time.Until(next)
		if wait < -200*time.Millisecond {
			pacer.lost(-wait) // too late (machine paused): keep RTP time, restart the schedule
			next, wait = time.Now(), 0
		}
		select {
		case <-out.stop:
			return
		case <-time.After(wait):
		}
		if err := pacer.tick(); err != nil && !errors.Is(err, participant.ErrNoSendKey) {
			out.bot.log.Debug("bot: audio frame not sent", "error", err)
		}
	}
}
