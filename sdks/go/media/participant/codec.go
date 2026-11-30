package participant

import (
	"errors"
	"time"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
)

// I420Frame is a raw video picture in planar YUV 4:2:0.
type I420Frame struct {
	Width, Height             int
	Y, U, V                   []byte
	StrideY, StrideU, StrideV int
}

// NewI420Frame allocates a frame with tight strides.
func NewI420Frame(width, height int) *I420Frame {
	chromaWidth, chromaHeight := (width+1)/2, (height+1)/2
	return &I420Frame{Width: width, Height: height, Y: make([]byte, width*height),
		U: make([]byte, chromaWidth*chromaHeight), V: make([]byte, chromaWidth*chromaHeight),
		StrideY: width, StrideU: chromaWidth, StrideV: chromaWidth}
}

// AudioDecoder turns encoded audio frames (Opus) into interleaved 16-bit PCM.
type AudioDecoder interface {
	Decode(frame []byte) ([]int16, error)
	SampleRate() int
	Channels() int
	Close() error
}

// AudioEncoder turns interleaved 16-bit PCM of FrameSamples samples per channel into one
// encoded frame (Opus).
type AudioEncoder interface {
	Encode(pcm []int16) ([]byte, error)
	SampleRate() int
	Channels() int
	// FrameSamples is the number of samples per channel of one frame (960 for 20 ms at 48 kHz).
	FrameSamples() int
	Close() error
}

// Opus applications of AudioEncoderOptions.Application.
const (
	// OpusApplicationVoIP favours speech intelligibility (the default of NewAudioEncoder).
	OpusApplicationVoIP = "voip"
	// OpusApplicationAudio favours fidelity to the input: music and mixed content.
	OpusApplicationAudio = "audio"
)

// AudioEncoderOptions tune an Opus encoder beyond its sample rate and channels. The zero value
// keeps the defaults of Codecs.NewAudioEncoder (VoIP, 32 kbit/s per channel, in-band FEC, no DTX).
type AudioEncoderOptions struct {
	// Application is OpusApplicationVoIP (default) or OpusApplicationAudio.
	Application string
	// BitrateBPS is the target bitrate of the whole stream (default 32,000 per channel).
	BitrateBPS int
	// DisableFEC turns in-band forward error correction off (default on).
	DisableFEC bool
	// DTX enables discontinuous transmission (silence sent as tiny frames). Off by default; keep
	// it off for music (S64: music tracks are negotiated without usedtx).
	DTX bool
	// Music hints the encoder that the signal is music (OPUS_SIGNAL_MUSIC).
	Music bool
}

// VoiceEncoderOptions are the encoder settings of a voice track (today's defaults).
func VoiceEncoderOptions() AudioEncoderOptions {
	return AudioEncoderOptions{Application: OpusApplicationVoIP}
}

// MusicEncoderOptions are the encoder settings of a music track (spec S64): application audio,
// bitrateBPS between 96 and 128 kbit/s (0 means 128 kbit/s), no DTX, no FEC, music signal. Publish
// it in stereo with source "music".
func MusicEncoderOptions(bitrateBPS int) AudioEncoderOptions {
	if bitrateBPS == 0 {
		bitrateBPS = MusicMaxBitrateBPS
	}
	return AudioEncoderOptions{Application: OpusApplicationAudio, BitrateBPS: bitrateBPS, DisableFEC: true, Music: true}
}

// Bitrate bounds of a music track (S64).
const (
	MusicMinBitrateBPS = 96_000
	MusicMaxBitrateBPS = 128_000
)

// Resolve fills the defaults for channels and checks the options: the result has an explicit
// application and bitrate (6 kbit/s to 510 kbit/s, the Opus range).
func (options AudioEncoderOptions) Resolve(channels int) (AudioEncoderOptions, error) {
	switch options.Application {
	case "":
		options.Application = OpusApplicationVoIP
	case OpusApplicationVoIP, OpusApplicationAudio:
	default:
		return options, errors.New("participant: Opus application is voip or audio")
	}
	if channels < 1 {
		channels = 1
	}
	if options.BitrateBPS == 0 {
		options.BitrateBPS = 32_000 * channels
	}
	if options.BitrateBPS < 6_000 || options.BitrateBPS > 510_000 {
		return options, errors.New("participant: Opus bitrate is 6,000 to 510,000 bit/s")
	}
	return options, nil
}

// VideoDecoder turns encoded frames into pictures; it returns nil when a frame gives no picture.
type VideoDecoder interface {
	Decode(frame []byte) (*I420Frame, error)
	Close() error
}

// VideoEncoder turns pictures into encoded frames (VP8).
type VideoEncoder interface {
	Encode(frame *I420Frame, forceKeyframe bool) (data []byte, keyframe bool, err error)
	Close() error
}

// VideoEncoderSettings configures a VideoEncoder.
type VideoEncoderSettings struct {
	Width, Height int
	FPS           int
	BitrateBPS    int
}

// Codecs creates the raw media codecs. The participant module is pure Go and handles encoded
// frames; raw PCM and I420 need codecs, for example the cgo bindings of libopus and libvpx in
// .../participant/codec/opus and .../participant/codec/vp8:
//
//	participant.Codecs{
//		NewAudioDecoder: opus.NewDecoder, NewAudioEncoder: opus.NewEncoder,
//		NewAudioEncoderWithOptions: opus.NewEncoderWithOptions,
//		NewVideoDecoder: vp8.NewDecoder, NewVideoEncoder: vp8.NewEncoder,
//	}
type Codecs struct {
	// NewAudioDecoder returns an Opus decoder (48 kHz).
	NewAudioDecoder func(channels int) (AudioDecoder, error)
	// NewAudioEncoder returns an Opus encoder.
	NewAudioEncoder func(sampleRate, channels int) (AudioEncoder, error)
	// NewAudioEncoderWithOptions returns an Opus encoder with options (AudioOptions.Encoder,
	// for example the music profile); opus.NewEncoderWithOptions.
	NewAudioEncoderWithOptions func(sampleRate, channels int, options AudioEncoderOptions) (AudioEncoder, error)
	// NewVideoDecoder returns a decoder for a codec name of the event channel (vp8, …).
	NewVideoDecoder func(codec string) (VideoDecoder, error)
	// NewVideoEncoder returns a VP8 encoder.
	NewVideoEncoder func(settings VideoEncoderSettings) (VideoEncoder, error)
}

// ErrNoCodec is returned when raw media is used without the matching codec in Config.Codecs.
var ErrNoCodec = errors.New("participant: no codec configured for raw media (Config.Codecs)")

// TrackInfo names the remote participant and track a frame belongs to.
type TrackInfo struct {
	Participant media.Participant
	Track       media.Track
	// MID is the receive slot that carries the track.
	MID string
}

// EncodedFrame is one received frame, SFrame-decrypted when the session is e2ee.
type EncodedFrame struct {
	TrackInfo
	// Codec is opus, vp8, vp9, h264, h265 or av1.
	Codec        string
	Data         []byte
	Keyframe     bool
	RTPTimestamp uint32
	ReceivedAt   time.Time
	// AudioLevel is the RFC 6464 level of audio frames (0 loudest, 127 silence), -1 when absent.
	AudioLevel int
}

// AudioFrame is decoded interleaved PCM of one remote audio track.
type AudioFrame struct {
	TrackInfo
	Samples      []int16
	SampleRate   int
	Channels     int
	RTPTimestamp uint32
	ReceivedAt   time.Time
}

// VideoFrame is a decoded picture of one remote video track.
type VideoFrame struct {
	TrackInfo
	Image        *I420Frame
	RTPTimestamp uint32
	ReceivedAt   time.Time
}
