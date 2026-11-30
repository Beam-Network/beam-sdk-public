package participant

import (
	"log/slog"
	"testing"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
)

// track_state (S54) updates Tracks(): a detached track carries its grace end, a live one none, and
// OnTrackState sees the updated track; an event that breaks the contract changes nothing.
func TestTrackStateUpdatesTracks(t *testing.T) {
	var seen []media.Track
	participant := &Participant{log: slog.New(slog.DiscardHandler), config: Config{Handlers: Handlers{
		OnTrackState: func(_ media.Participant, track media.Track) { seen = append(seen, track) },
	}}}
	participant.state.reset()
	participant.state.putTrack(media.Track{TrackID: "t_cam", ParticipantID: "p_1", Kind: "video", Source: "camera", Codec: "vp8",
		Layers: []media.SimulcastLayer{}})
	track := func() media.Track {
		for _, entry := range participant.Tracks() {
			if entry.TrackID == "t_cam" {
				return entry
			}
		}
		t.Fatal("t_cam missing")
		return media.Track{}
	}

	participant.handleEvent(nil, []byte(`{"type":"track_state","seq":1,"ts_ms":1,"track_id":"t_cam","participant_id":"p_1","state":"detached","grace_until_ms":1798761630000}`))
	if got := track(); !got.Detached() || got.GraceUntilMS == nil || *got.GraceUntilMS != 1798761630000 {
		t.Fatalf("track %+v, want detached until 1798761630000", got)
	}
	participant.handleEvent(nil, []byte(`{"type":"track_state","seq":2,"ts_ms":2,"track_id":"t_cam","participant_id":"p_1","state":"detached","grace_until_ms":null}`))
	if got := track(); got.GraceUntilMS == nil {
		t.Fatal("a track_state that breaks the contract was applied")
	}
	participant.handleEvent(nil, []byte(`{"type":"track_state","seq":3,"ts_ms":3,"track_id":"t_cam","participant_id":"p_1","state":"live","grace_until_ms":null}`))
	if got := track(); got.Detached() || got.GraceUntilMS != nil {
		t.Fatalf("track %+v still detached", got)
	}
	if len(seen) != 2 || !seen[0].Detached() || seen[1].Detached() {
		t.Fatalf("OnTrackState saw %+v", seen)
	}
}
