//go:build cgo

// Package opus binds libopus (BSD-3-Clause) for raw audio of server participants: 16-bit PCM
// to Opus frames and back. It needs cgo and the libopus headers (Debian/Ubuntu libopus-dev,
// Homebrew opus); set CGO_CFLAGS / CGO_LDFLAGS for other install paths.
package opus

/*
#cgo darwin CFLAGS: -I/opt/homebrew/include -I/usr/local/include
#cgo darwin LDFLAGS: -L/opt/homebrew/lib -L/usr/local/lib
#cgo LDFLAGS: -lopus
#include <opus/opus.h>

static int beam_opus_set_bitrate(OpusEncoder *encoder, opus_int32 bitrate) {
	return opus_encoder_ctl(encoder, OPUS_SET_BITRATE(bitrate));
}

static int beam_opus_set_fec(OpusEncoder *encoder, opus_int32 on) {
	return opus_encoder_ctl(encoder, OPUS_SET_INBAND_FEC(on));
}

static int beam_opus_set_dtx(OpusEncoder *encoder, opus_int32 on) {
	return opus_encoder_ctl(encoder, OPUS_SET_DTX(on));
}

static int beam_opus_set_signal(OpusEncoder *encoder, opus_int32 signal) {
	return opus_encoder_ctl(encoder, OPUS_SET_SIGNAL(signal));
}

static int beam_opus_get_bitrate(OpusEncoder *encoder, opus_int32 *value) {
	return opus_encoder_ctl(encoder, OPUS_GET_BITRATE(value));
}

static int beam_opus_get_fec(OpusEncoder *encoder, opus_int32 *value) {
	return opus_encoder_ctl(encoder, OPUS_GET_INBAND_FEC(value));
}

static int beam_opus_get_dtx(OpusEncoder *encoder, opus_int32 *value) {
	return opus_encoder_ctl(encoder, OPUS_GET_DTX(value));
}

static int beam_opus_get_application(OpusEncoder *encoder, opus_int32 *value) {
	return opus_encoder_ctl(encoder, OPUS_GET_APPLICATION(value));
}

static int beam_opus_get_signal(OpusEncoder *encoder, opus_int32 *value) {
	return opus_encoder_ctl(encoder, OPUS_GET_SIGNAL(value));
}
*/
import "C"

import (
	"errors"
	"fmt"
	"unsafe"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media/participant"
)

// maxFrameSamples is 120 ms at 48 kHz, the longest Opus frame.
const maxFrameSamples = 5760

func opusError(code C.int) error {
	return fmt.Errorf("opus: %s", C.GoString(C.opus_strerror(code)))
}

// Decoder decodes Opus to interleaved PCM at 48 kHz.
type Decoder struct {
	decoder  *C.OpusDecoder
	channels int
	pcm      []int16
}

// NewDecoder returns a 48 kHz decoder with 1 or 2 output channels (participant.Codecs).
func NewDecoder(channels int) (participant.AudioDecoder, error) {
	if channels != 1 && channels != 2 {
		return nil, errors.New("opus: 1 or 2 channels")
	}
	var code C.int
	decoder := C.opus_decoder_create(48000, C.int(channels), &code)
	if code != C.OPUS_OK {
		return nil, opusError(code)
	}
	return &Decoder{decoder: decoder, channels: channels, pcm: make([]int16, maxFrameSamples*channels)}, nil
}

func (decoder *Decoder) SampleRate() int { return 48000 }
func (decoder *Decoder) Channels() int   { return decoder.channels }

// Decode returns the PCM of one frame (a new slice).
func (decoder *Decoder) Decode(frame []byte) ([]int16, error) {
	if decoder.decoder == nil {
		return nil, errors.New("opus: decoder closed")
	}
	if len(frame) == 0 {
		return nil, errors.New("opus: empty frame")
	}
	samples := C.opus_decode(decoder.decoder, (*C.uchar)(unsafe.Pointer(&frame[0])), C.opus_int32(len(frame)),
		(*C.opus_int16)(unsafe.Pointer(&decoder.pcm[0])), maxFrameSamples, 0)
	if samples < 0 {
		return nil, opusError(samples)
	}
	return append([]int16{}, decoder.pcm[:int(samples)*decoder.channels]...), nil
}

func (decoder *Decoder) Close() error {
	if decoder.decoder != nil {
		C.opus_decoder_destroy(decoder.decoder)
		decoder.decoder = nil
	}
	return nil
}

// Encoder encodes 20 ms frames of interleaved PCM.
type Encoder struct {
	encoder    *C.OpusEncoder
	sampleRate int
	channels   int
	options    participant.AudioEncoderOptions
	out        []byte
}

// EncoderOptions tune an encoder (application, bitrate, FEC, DTX, music signal); see
// participant.VoiceEncoderOptions and participant.MusicEncoderOptions.
type EncoderOptions = participant.AudioEncoderOptions

// NewEncoder returns a VoIP encoder for 8, 12, 16, 24 or 48 kHz PCM with 1 or 2 channels
// (participant.Codecs). The bitrate is 32 kbit/s per channel with in-band FEC, DTX off.
func NewEncoder(sampleRate, channels int) (participant.AudioEncoder, error) {
	return NewEncoderWithOptions(sampleRate, channels, participant.AudioEncoderOptions{})
}

// NewEncoderWithOptions returns an encoder with options (participant.Codecs
// NewAudioEncoderWithOptions); the zero options give NewEncoder's VoIP defaults. The music
// profile is MusicEncoderOptions in stereo: application audio, 96–128 kbit/s, no DTX.
func NewEncoderWithOptions(sampleRate, channels int, options participant.AudioEncoderOptions) (participant.AudioEncoder, error) {
	switch sampleRate {
	case 8000, 12000, 16000, 24000, 48000:
	default:
		return nil, fmt.Errorf("opus: unsupported sample rate %d (resample to 48 kHz)", sampleRate)
	}
	if channels != 1 && channels != 2 {
		return nil, errors.New("opus: 1 or 2 channels")
	}
	options, err := options.Resolve(channels)
	if err != nil {
		return nil, err
	}
	application := C.int(C.OPUS_APPLICATION_VOIP)
	if options.Application == participant.OpusApplicationAudio {
		application = C.OPUS_APPLICATION_AUDIO
	}
	var code C.int
	encoder := C.opus_encoder_create(C.opus_int32(sampleRate), C.int(channels), application, &code)
	if code != C.OPUS_OK {
		return nil, opusError(code)
	}
	fec, dtx, signal := C.opus_int32(1), C.opus_int32(0), C.opus_int32(C.OPUS_AUTO)
	if options.DisableFEC {
		fec = 0
	}
	if options.DTX {
		dtx = 1
	}
	if options.Music {
		signal = C.OPUS_SIGNAL_MUSIC
	}
	for _, result := range []C.int{
		C.beam_opus_set_bitrate(encoder, C.opus_int32(options.BitrateBPS)),
		C.beam_opus_set_fec(encoder, fec),
		C.beam_opus_set_dtx(encoder, dtx),
		C.beam_opus_set_signal(encoder, signal),
	} {
		if result != C.OPUS_OK {
			C.opus_encoder_destroy(encoder)
			return nil, opusError(result)
		}
	}
	return &Encoder{encoder: encoder, sampleRate: sampleRate, channels: channels, options: options, out: make([]byte, 4000)}, nil
}

// Settings reads back the encoder's application ("voip" or "audio"), bitrate, FEC, DTX and
// music signal from libopus.
func (encoder *Encoder) Settings() (participant.AudioEncoderOptions, error) {
	if encoder.encoder == nil {
		return participant.AudioEncoderOptions{}, errors.New("opus: encoder closed")
	}
	var application, bitrate, fec, dtx, signal C.opus_int32
	for _, result := range []C.int{
		C.beam_opus_get_application(encoder.encoder, &application),
		C.beam_opus_get_bitrate(encoder.encoder, &bitrate),
		C.beam_opus_get_fec(encoder.encoder, &fec),
		C.beam_opus_get_dtx(encoder.encoder, &dtx),
		C.beam_opus_get_signal(encoder.encoder, &signal),
	} {
		if result != C.OPUS_OK {
			return participant.AudioEncoderOptions{}, opusError(result)
		}
	}
	settings := participant.AudioEncoderOptions{Application: participant.OpusApplicationVoIP, BitrateBPS: int(bitrate),
		DisableFEC: fec == 0, DTX: dtx != 0, Music: signal == C.OPUS_SIGNAL_MUSIC}
	if application == C.OPUS_APPLICATION_AUDIO {
		settings.Application = participant.OpusApplicationAudio
	}
	return settings, nil
}

func (encoder *Encoder) SampleRate() int   { return encoder.sampleRate }
func (encoder *Encoder) Channels() int     { return encoder.channels }
func (encoder *Encoder) FrameSamples() int { return encoder.sampleRate / 50 }

// Encode encodes exactly FrameSamples()*Channels() samples.
func (encoder *Encoder) Encode(pcm []int16) ([]byte, error) {
	if encoder.encoder == nil {
		return nil, errors.New("opus: encoder closed")
	}
	if len(pcm) != encoder.FrameSamples()*encoder.channels {
		return nil, fmt.Errorf("opus: a frame is %d samples", encoder.FrameSamples()*encoder.channels)
	}
	size := C.opus_encode(encoder.encoder, (*C.opus_int16)(unsafe.Pointer(&pcm[0])), C.int(encoder.FrameSamples()),
		(*C.uchar)(unsafe.Pointer(&encoder.out[0])), C.opus_int32(len(encoder.out)))
	if size < 0 {
		return nil, opusError(size)
	}
	return append([]byte{}, encoder.out[:size]...), nil
}

func (encoder *Encoder) Close() error {
	if encoder.encoder != nil {
		C.opus_encoder_destroy(encoder.encoder)
		encoder.encoder = nil
	}
	return nil
}
