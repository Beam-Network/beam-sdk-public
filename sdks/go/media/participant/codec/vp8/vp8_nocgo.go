//go:build !cgo

// Package vp8 binds libvpx; this build has no cgo, so the codecs are unavailable.
package vp8

import (
	"errors"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media/participant"
)

// ErrNoCGO is returned when the package is built without cgo.
var ErrNoCGO = errors.New("vp8: built without cgo (CGO_ENABLED=0): raw video is unavailable")

func NewDecoder(string) (participant.VideoDecoder, error) { return nil, ErrNoCGO }
func NewEncoder(participant.VideoEncoderSettings) (participant.VideoEncoder, error) {
	return nil, ErrNoCGO
}
