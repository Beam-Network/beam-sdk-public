//go:build !cgo

// Package opus binds libopus; this build has no cgo, so the codecs are unavailable.
package opus

import (
	"errors"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media/participant"
)

// ErrNoCGO is returned when the package is built without cgo.
var ErrNoCGO = errors.New("opus: built without cgo (CGO_ENABLED=0): raw audio is unavailable")

// EncoderOptions tune an encoder; see participant.AudioEncoderOptions.
type EncoderOptions = participant.AudioEncoderOptions

func NewDecoder(int) (participant.AudioDecoder, error)      { return nil, ErrNoCGO }
func NewEncoder(int, int) (participant.AudioEncoder, error) { return nil, ErrNoCGO }

func NewEncoderWithOptions(int, int, participant.AudioEncoderOptions) (participant.AudioEncoder, error) {
	return nil, ErrNoCGO
}
