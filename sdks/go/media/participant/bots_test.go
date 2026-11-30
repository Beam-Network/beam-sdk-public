package participant

import (
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/pion/webrtc/v4"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
)

// Participant objects carry kind and activities (S63, S65) through the strict decoding.
func TestParticipantKindAndActivitiesFromEvents(t *testing.T) {
	var joined, updated []media.Participant
	participant := &Participant{log: slog.New(slog.DiscardHandler), config: Config{Handlers: Handlers{
		OnParticipantJoined:  func(member media.Participant) { joined = append(joined, member) },
		OnParticipantUpdated: func(member media.Participant) { updated = append(updated, member) },
	}}}
	participant.state.reset()
	participant.handleEvent(nil, []byte(`{"type":"participant_joined","seq":1,"ts_ms":1,"participant":{"participant_id":"p_bot","identity":"notes","name":"Notes <bot>","role":"subscribe","meta":null,"joined_at_ms":5,"kind":"bot"}}`))
	participant.handleEvent(nil, []byte(`{"type":"participant_joined","seq":2,"ts_ms":2,"participant":{"participant_id":"p_ann","identity":"ann","name":null,"role":"publish","meta":null,"joined_at_ms":6}}`))
	if len(joined) != 2 || !IsBot(joined[0]) || IsBot(joined[1]) || *joined[0].Name != "Notes <bot>" {
		t.Fatalf("joined events %+v", joined)
	}
	participant.handleEvent(nil, []byte(`{"type":"participant_updated","seq":3,"ts_ms":3,"participant":{"participant_id":"p_bot","identity":"notes","name":null,"role":"subscribe","meta":null,"joined_at_ms":5,"kind":"bot","activities":["recording","transcribing"]}}`))
	if len(updated) != 1 || strings.Join(updated[0].Activities, ",") != "recording,transcribing" {
		t.Fatalf("updated %+v", updated)
	}
	if member, ok := participant.ParticipantByIdentity("notes"); !ok || len(member.Activities) != 2 {
		t.Fatalf("state %+v", member)
	}
}

func TestSetActivitiesCommand(t *testing.T) {
	data, err := withCommandID(media.SetActivitiesCommand{CommandHeader: media.CommandHeader{Type: "set_activities"}, Activities: []string{"recording"}}, "c-7")
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != `{"type":"set_activities","id":"c-7","activities":["recording"]}` {
		t.Fatalf("wire %s", data)
	}
	if !IsForbidden(&CommandError{Code: "forbidden"}) || IsForbidden(&CommandError{Code: "not_found"}) || !IsRateLimited(&CommandError{Code: "rate_limited"}) {
		t.Fatal("command error codes")
	}
	if (&Participant{}).SetActivities(context.Background(), []string{"dancing"}) == nil {
		t.Fatal("unknown activity accepted")
	}
}

// A music publication offers stereo Opus (S64); voice publications keep the voice fmtp.
func TestMusicOfferIsStereo(t *testing.T) {
	offer := func(fmtp string) string {
		api, err := newAPI(false, fmtp)
		if err != nil {
			t.Fatal(err)
		}
		pc, err := api.NewPeerConnection(webrtc.Configuration{})
		if err != nil {
			t.Fatal(err)
		}
		defer pc.Close()
		track, err := webrtc.NewTrackLocalStaticRTP(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2}, "a", "s")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pc.AddTransceiverFromTrack(track, webrtc.RTPTransceiverInit{Direction: webrtc.RTPTransceiverDirectionSendonly}); err != nil {
			t.Fatal(err)
		}
		sdp, err := pc.CreateOffer(nil)
		if err != nil {
			t.Fatal(err)
		}
		return sdp.SDP
	}
	if music := offer(media.OpusFmtpFor(media.TrackSourceMusic)); !strings.Contains(music, "stereo=1;sprop-stereo=1") || strings.Contains(music, "usedtx") {
		t.Fatalf("music offer:\n%s", music)
	}
	if voice := offer(media.OpusFmtpFor("microphone")); strings.Contains(voice, "stereo=1") || !strings.Contains(voice, "usedtx=1") {
		t.Fatalf("voice offer:\n%s", voice)
	}
	// WHEP receive slots accept stereo (any slot may carry music) without claiming to send it.
	if whep := offer(media.OpusFmtpWHEPSlot); !strings.Contains(whep, "useinbandfec=1;stereo=1") || strings.Contains(whep, "sprop-stereo") {
		t.Fatalf("WHEP offer:\n%s", whep)
	}
}

func TestEncoderOptionsResolve(t *testing.T) {
	voice, err := VoiceEncoderOptions().Resolve(1)
	if err != nil || voice.Application != OpusApplicationVoIP || voice.BitrateBPS != 32000 || voice.DTX || voice.DisableFEC {
		t.Fatalf("voice %+v %v", voice, err)
	}
	music, err := MusicEncoderOptions(0).Resolve(2)
	if err != nil || music.Application != OpusApplicationAudio || music.BitrateBPS != 128000 || music.DTX {
		t.Fatalf("music %+v %v", music, err)
	}
	if _, err := (AudioEncoderOptions{Application: "restricted-lowdelay"}).Resolve(1); err == nil {
		t.Fatal("unknown application accepted")
	}
}
