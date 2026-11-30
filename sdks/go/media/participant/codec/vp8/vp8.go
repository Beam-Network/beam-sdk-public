//go:build cgo

// Package vp8 binds libvpx (BSD-3-Clause) for raw video of server participants: I420 to VP8
// frames and back. It needs cgo and the libvpx headers (Debian/Ubuntu libvpx-dev, Homebrew
// libvpx); set CGO_CFLAGS / CGO_LDFLAGS for other install paths.
package vp8

/*
#cgo darwin CFLAGS: -I/opt/homebrew/include -I/usr/local/include
#cgo darwin LDFLAGS: -L/opt/homebrew/lib -L/usr/local/lib
#cgo LDFLAGS: -lvpx
#include <stdlib.h>
#include <string.h>
#include <vpx/vpx_decoder.h>
#include <vpx/vpx_encoder.h>
#include <vpx/vp8dx.h>
#include <vpx/vp8cx.h>

static vpx_codec_err_t beam_vp8_decoder_init(vpx_codec_ctx_t *ctx) {
	return vpx_codec_dec_init(ctx, vpx_codec_vp8_dx(), NULL, 0);
}

static vpx_codec_err_t beam_vp8_encoder_init(vpx_codec_ctx_t *ctx, unsigned int width, unsigned int height,
		int fps, unsigned int kbps) {
	vpx_codec_enc_cfg_t cfg;
	vpx_codec_err_t err = vpx_codec_enc_config_default(vpx_codec_vp8_cx(), &cfg, 0);
	if (err != VPX_CODEC_OK) return err;
	cfg.g_w = width;
	cfg.g_h = height;
	cfg.g_timebase.num = 1;
	cfg.g_timebase.den = fps;
	cfg.rc_target_bitrate = kbps;
	cfg.rc_end_usage = VPX_CBR;
	cfg.g_lag_in_frames = 0;
	cfg.g_error_resilient = VPX_ERROR_RESILIENT_DEFAULT;
	cfg.kf_mode = VPX_KF_AUTO;
	cfg.kf_max_dist = fps * 2;
	cfg.rc_min_quantizer = 4;
	cfg.rc_max_quantizer = 56;
	cfg.g_threads = 2;
	err = vpx_codec_enc_init(ctx, vpx_codec_vp8_cx(), &cfg, 0);
	if (err != VPX_CODEC_OK) return err;
	vpx_codec_control(ctx, VP8E_SET_CPUUSED, 8);
	vpx_codec_control(ctx, VP8E_SET_STATIC_THRESHOLD, 1);
	return VPX_CODEC_OK;
}

static void beam_copy_plane(unsigned char *dst, int dst_stride, const unsigned char *src, int src_stride, int width, int height) {
	for (int y = 0; y < height; y++) memcpy(dst + y * dst_stride, src + y * src_stride, width);
}

static int beam_packet_is_frame(const vpx_codec_cx_pkt_t *pkt) { return pkt->kind == VPX_CODEC_CX_FRAME_PKT; }
static const void *beam_packet_data(const vpx_codec_cx_pkt_t *pkt) { return pkt->data.frame.buf; }
static size_t beam_packet_size(const vpx_codec_cx_pkt_t *pkt) { return pkt->data.frame.sz; }
static int beam_packet_key(const vpx_codec_cx_pkt_t *pkt) { return (pkt->data.frame.flags & VPX_FRAME_IS_KEY) != 0; }
*/
import "C"

import (
	"errors"
	"fmt"
	"unsafe"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media/participant"
)

func vpxError(ctx *C.vpx_codec_ctx_t, code C.vpx_codec_err_t) error {
	return fmt.Errorf("vp8: %s", C.GoString(C.vpx_codec_err_to_string(code)))
}

// Decoder decodes VP8 frames to I420 pictures.
type Decoder struct {
	ctx  C.vpx_codec_ctx_t
	open bool
}

// NewDecoder returns a VP8 decoder (participant.Codecs); other codecs are refused.
func NewDecoder(codec string) (participant.VideoDecoder, error) {
	if codec != "vp8" {
		return nil, fmt.Errorf("vp8: cannot decode %s", codec)
	}
	decoder := &Decoder{}
	if code := C.beam_vp8_decoder_init(&decoder.ctx); code != C.VPX_CODEC_OK {
		return nil, vpxError(&decoder.ctx, code)
	}
	decoder.open = true
	return decoder, nil
}

// Decode returns the picture of a frame (nil when the frame gives none).
func (decoder *Decoder) Decode(frame []byte) (*participant.I420Frame, error) {
	if !decoder.open {
		return nil, errors.New("vp8: decoder closed")
	}
	if len(frame) == 0 {
		return nil, errors.New("vp8: empty frame")
	}
	if code := C.vpx_codec_decode(&decoder.ctx, (*C.uint8_t)(unsafe.Pointer(&frame[0])), C.uint(len(frame)), nil, 0); code != C.VPX_CODEC_OK {
		return nil, vpxError(&decoder.ctx, code)
	}
	var iterator C.vpx_codec_iter_t
	var out *participant.I420Frame
	for image := C.vpx_codec_get_frame(&decoder.ctx, &iterator); image != nil; image = C.vpx_codec_get_frame(&decoder.ctx, &iterator) {
		width, height := int(image.d_w), int(image.d_h)
		out = participant.NewI420Frame(width, height)
		chromaW, chromaH := (width+1)/2, (height+1)/2
		C.beam_copy_plane((*C.uchar)(unsafe.Pointer(&out.Y[0])), C.int(out.StrideY), image.planes[0], image.stride[0], C.int(width), C.int(height))
		C.beam_copy_plane((*C.uchar)(unsafe.Pointer(&out.U[0])), C.int(out.StrideU), image.planes[1], image.stride[1], C.int(chromaW), C.int(chromaH))
		C.beam_copy_plane((*C.uchar)(unsafe.Pointer(&out.V[0])), C.int(out.StrideV), image.planes[2], image.stride[2], C.int(chromaW), C.int(chromaH))
	}
	return out, nil
}

func (decoder *Decoder) Close() error {
	if decoder.open {
		C.vpx_codec_destroy(&decoder.ctx)
		decoder.open = false
	}
	return nil
}

// Encoder encodes I420 pictures to VP8 (real time, CBR, key frame at least every 2 s).
type Encoder struct {
	ctx      C.vpx_codec_ctx_t
	image    *C.vpx_image_t
	settings participant.VideoEncoderSettings
	pts      C.vpx_codec_pts_t
	open     bool
}

// NewEncoder returns a VP8 encoder for one size (participant.Codecs).
func NewEncoder(settings participant.VideoEncoderSettings) (participant.VideoEncoder, error) {
	if settings.Width < 16 || settings.Height < 16 || settings.Width%2 != 0 || settings.Height%2 != 0 {
		return nil, errors.New("vp8: even width and height of at least 16")
	}
	if settings.FPS <= 0 {
		settings.FPS = 30
	}
	if settings.BitrateBPS <= 0 {
		settings.BitrateBPS = 1_000_000
	}
	encoder := &Encoder{settings: settings}
	if code := C.beam_vp8_encoder_init(&encoder.ctx, C.uint(settings.Width), C.uint(settings.Height), C.int(settings.FPS),
		C.uint(settings.BitrateBPS/1000)); code != C.VPX_CODEC_OK {
		return nil, vpxError(&encoder.ctx, code)
	}
	encoder.image = C.vpx_img_alloc(nil, C.VPX_IMG_FMT_I420, C.uint(settings.Width), C.uint(settings.Height), 16)
	if encoder.image == nil {
		C.vpx_codec_destroy(&encoder.ctx)
		return nil, errors.New("vp8: cannot allocate the image")
	}
	encoder.open = true
	return encoder, nil
}

// Encode encodes a picture of the encoder's size; it returns the frame and whether it is a key frame.
func (encoder *Encoder) Encode(frame *participant.I420Frame, forceKeyframe bool) ([]byte, bool, error) {
	if !encoder.open {
		return nil, false, errors.New("vp8: encoder closed")
	}
	if frame.Width != encoder.settings.Width || frame.Height != encoder.settings.Height {
		return nil, false, fmt.Errorf("vp8: the encoder is %dx%d", encoder.settings.Width, encoder.settings.Height)
	}
	width, height := frame.Width, frame.Height
	chromaW, chromaH := (width+1)/2, (height+1)/2
	image := encoder.image
	C.beam_copy_plane(image.planes[0], image.stride[0], (*C.uchar)(unsafe.Pointer(&frame.Y[0])), C.int(frame.StrideY), C.int(width), C.int(height))
	C.beam_copy_plane(image.planes[1], image.stride[1], (*C.uchar)(unsafe.Pointer(&frame.U[0])), C.int(frame.StrideU), C.int(chromaW), C.int(chromaH))
	C.beam_copy_plane(image.planes[2], image.stride[2], (*C.uchar)(unsafe.Pointer(&frame.V[0])), C.int(frame.StrideV), C.int(chromaW), C.int(chromaH))
	var flags C.vpx_enc_frame_flags_t
	if forceKeyframe {
		flags = C.VPX_EFLAG_FORCE_KF
	}
	if code := C.vpx_codec_encode(&encoder.ctx, image, encoder.pts, 1, flags, C.VPX_DL_REALTIME); code != C.VPX_CODEC_OK {
		return nil, false, vpxError(&encoder.ctx, code)
	}
	encoder.pts++
	var iterator C.vpx_codec_iter_t
	var out []byte
	key := false
	for packet := C.vpx_codec_get_cx_data(&encoder.ctx, &iterator); packet != nil; packet = C.vpx_codec_get_cx_data(&encoder.ctx, &iterator) {
		if C.beam_packet_is_frame(packet) == 0 {
			continue
		}
		out = append(out, C.GoBytes(C.beam_packet_data(packet), C.int(C.beam_packet_size(packet)))...)
		key = key || C.beam_packet_key(packet) != 0
	}
	return out, key, nil
}

func (encoder *Encoder) Close() error {
	if encoder.open {
		C.vpx_img_free(encoder.image)
		C.vpx_codec_destroy(&encoder.ctx)
		encoder.open = false
	}
	return nil
}
