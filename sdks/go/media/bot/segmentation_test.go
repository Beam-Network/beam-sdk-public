package bot

import (
	"testing"
	"time"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
)

type segmentFeed struct {
	t         *testing.T
	segmenter *Segmenter
	origin    time.Time
	at        time.Duration
	speaker   Speaker
}

// feed sends duration of tone (loud) or silence in 20 ms chunks at 16 kHz mono.
func (feed *segmentFeed) feed(duration time.Duration, loud bool) {
	for elapsed := time.Duration(0); elapsed < duration; elapsed += 20 * time.Millisecond {
		samples := make([]int16, 320)
		if loud {
			samples = sine(16000, 1, 200, 0.02, 8000)
		}
		feed.at += 20 * time.Millisecond
		feed.segmenter.Feed(Chunk{Speaker: feed.speaker, Samples: samples, SampleRate: 16000, Channels: 1, At: feed.origin.Add(feed.at)})
	}
}

func newFeed(t *testing.T, config SegmenterConfig) *segmentFeed {
	origin := time.Unix(1_800_000_000, 0)
	speaker := Speaker{Participant: media.Participant{ParticipantID: "p_ann", Identity: "ann"}, Track: media.Track{TrackID: "t_ann"}, Kind: KindHuman}
	return &segmentFeed{t: t, segmenter: NewSegmenter(origin, config), origin: origin, speaker: speaker}
}

func TestSegmentationUtterances(t *testing.T) {
	var utterances []Utterance
	var partials []Partial
	var speaking []bool
	timeline := &Timeline{}
	feed := newFeed(t, SegmenterConfig{Timeline: timeline,
		OnUtterance: func(u Utterance) { utterances = append(utterances, u) },
		OnPartial:   func(p Partial) { partials = append(partials, p) },
		OnSpeaking:  func(_ Speaker, on bool, _ int64) { speaking = append(speaking, on) }})
	feed.feed(500*time.Millisecond, false)
	feed.feed(2*time.Second, true)        // speech 500–2500 ms
	feed.feed(time.Second, false)         // ends after 700 ms of silence
	feed.feed(100*time.Millisecond, true) // a blip shorter than Min
	feed.feed(time.Second, false)
	if len(utterances) != 1 {
		t.Fatalf("%d utterances, want 1", len(utterances))
	}
	u := utterances[0]
	if u.StartMS != 500 || u.EndMS != 2500 || u.Participant.Identity != "ann" {
		t.Fatalf("utterance %s %d–%d ms, want ann 500–2500", u.Participant.Identity, u.StartMS, u.EndMS)
	}
	if got := len(u.Samples); got < 2*16000 || got > 2*16000+16000/5 {
		t.Fatalf("utterance has %d samples", got)
	}
	if len(partials) == 0 || partials[0].StartMS != 500 {
		t.Fatalf("partials %+v", partials)
	}
	if len(speaking) != 4 || !speaking[0] || speaking[1] || !speaking[2] || speaking[3] {
		t.Fatalf("speaking events %v", speaking)
	}
	if segments := timeline.Segments(); len(segments) != 1 || timeline.TalkTime()["ann"] != 2*time.Second {
		t.Fatalf("timeline %+v", segments)
	}
	if who := timeline.SpeakingAt(1000); len(who) != 1 || who[0] != "ann" {
		t.Fatalf("speaking at 1 s: %v", who)
	}
}

func TestSegmentationMaxAndTick(t *testing.T) {
	var utterances []Utterance
	feed := newFeed(t, SegmenterConfig{Max: time.Second, OnUtterance: func(u Utterance) { utterances = append(utterances, u) }})
	feed.feed(2500*time.Millisecond, true)
	if len(utterances) != 2 || utterances[0].Duration() != time.Second {
		t.Fatalf("max cut: %d utterances", len(utterances))
	}
	// The stream stops (DTX or mute): Tick ends the speech in wall time.
	feed.segmenter.Tick(feed.origin.Add(feed.at + 300*time.Millisecond))
	if len(utterances) != 2 {
		t.Fatal("ended before the silence delay")
	}
	feed.segmenter.Tick(feed.origin.Add(feed.at + 800*time.Millisecond))
	if len(utterances) != 3 || utterances[2].EndMS != feed.at.Milliseconds() {
		t.Fatalf("tick: %d utterances", len(utterances))
	}
}

// A publisher that stops sending (DTX, fully muted, no packets during silence) ends its utterance:
// at once on mute, detach, unpublish or leave, and on Tick otherwise.
func TestSegmentationEndsWhenTheTrackStopsSending(t *testing.T) {
	var utterances []Utterance
	feed := newFeed(t, SegmenterConfig{OnUtterance: func(u Utterance) { utterances = append(utterances, u) }})
	handlers := feed.segmenter.Handlers()
	ann := feed.speaker.Participant
	track := feed.speaker.Track

	feed.feed(time.Second, true)
	handlers.OnTrackMuted(ann, track, false) // unmuted: nothing ends
	if len(utterances) != 0 {
		t.Fatal("ended on unmute")
	}
	handlers.OnTrackMuted(ann, track, true)
	if len(utterances) != 1 || utterances[0].EndMS != feed.at.Milliseconds() {
		t.Fatalf("mute: %d utterances", len(utterances))
	}

	feed.feed(time.Second, true)
	detached := track
	detached.State = media.TrackDetached
	handlers.OnTrackState(ann, detached)
	if len(utterances) != 2 {
		t.Fatalf("detach: %d utterances", len(utterances))
	}

	feed.feed(time.Second, true)
	handlers.OnTrackUnpublished(ann, track)
	if len(utterances) != 3 {
		t.Fatalf("unpublish: %d utterances", len(utterances))
	}

	feed.feed(time.Second, true)
	handlers.OnParticipantLeft(media.Participant{ParticipantID: "p_bob"}, "left") // someone else
	if len(utterances) != 3 {
		t.Fatal("another participant's leave ended ann's speech")
	}
	handlers.OnParticipantLeft(ann, "left")
	if len(utterances) != 4 {
		t.Fatalf("leave: %d utterances", len(utterances))
	}
	feed.segmenter.Tick(feed.origin.Add(feed.at + time.Hour))
	if len(utterances) != 4 {
		t.Fatal("an ended track was ended twice")
	}
}
