package participant

import (
	"strings"

	"github.com/pion/interceptor"
	"github.com/pion/webrtc/v4"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
)

// RTP header extension URIs of spec 7.4.
const (
	extDependencyDescriptor = "https://aomediacodec.github.io/av1-rtp-spec/#dependency-descriptor-rtp-header-extension"
	extAudioLevel           = "urn:ietf:params:rtp-hdrext:ssrc-audio-level"
	extAbsSendTime          = "http://www.webrtc.org/experiments/rtp-hdrext/abs-send-time"
)

var videoFeedback = []webrtc.RTCPFeedback{{Type: "goog-remb"}, {Type: "ccm", Parameter: "fir"},
	{Type: "nack"}, {Type: "nack", Parameter: "pli"}, {Type: "transport-cc"}}

type codecSpec struct {
	capability webrtc.RTPCodecCapability
	payload    webrtc.PayloadType
	kind       webrtc.RTPCodecType
}

// newAPI builds a Pion API for one session. e2ee sessions negotiate Opus and VP8 only
// (spec 7.4); public sessions also receive VP9, H.264 and AV1 (encoded frames only). opusFmtp
// is the Opus fmtp of the connection's offer: media.OpusFmtpWHEPSlot for the WHEP connection
// (stereo slots, so any slot can carry music), media.OpusFmtpFor(source) for a WHIP resource.
func newAPI(e2ee bool, opusFmtp string) (*mediaAPI, error) {
	engine := &webrtc.MediaEngine{}
	codecs := []codecSpec{
		{webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2,
			SDPFmtpLine: opusFmtp}, 111, webrtc.RTPCodecTypeAudio},
		{webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000, RTCPFeedback: videoFeedback}, 96, webrtc.RTPCodecTypeVideo},
	}
	if !e2ee {
		codecs = append(codecs,
			codecSpec{webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP9, ClockRate: 90000, SDPFmtpLine: "profile-id=0",
				RTCPFeedback: videoFeedback}, 98, webrtc.RTPCodecTypeVideo},
			codecSpec{webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeH264, ClockRate: 90000,
				SDPFmtpLine: "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f", RTCPFeedback: videoFeedback}, 102, webrtc.RTPCodecTypeVideo},
			codecSpec{webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeAV1, ClockRate: 90000, RTCPFeedback: videoFeedback}, 45, webrtc.RTPCodecTypeVideo},
		)
	}
	for _, codec := range codecs {
		if err := engine.RegisterCodec(webrtc.RTPCodecParameters{RTPCodecCapability: codec.capability, PayloadType: codec.payload}, codec.kind); err != nil {
			return nil, err
		}
	}
	for _, ext := range []struct {
		uri  string
		kind webrtc.RTPCodecType
	}{
		{extAudioLevel, webrtc.RTPCodecTypeAudio},
		{extAbsSendTime, webrtc.RTPCodecTypeAudio},
		{extAbsSendTime, webrtc.RTPCodecTypeVideo},
		{extDependencyDescriptor, webrtc.RTPCodecTypeVideo},
	} {
		if err := engine.RegisterHeaderExtension(webrtc.RTPHeaderExtensionCapability{URI: ext.uri}, ext.kind); err != nil {
			return nil, err
		}
	}
	// MID, RID and repaired RID for simulcast; TWCC, NACK and RTCP reports by the defaults.
	if err := webrtc.ConfigureSimulcastExtensionHeaders(engine); err != nil {
		return nil, err
	}
	registry := &interceptor.Registry{}
	if err := webrtc.RegisterDefaultInterceptors(engine, registry); err != nil {
		return nil, err
	}
	// Last, so above the others: it counts each packet the first time only.
	meters := &meterFactory{meters: map[string]*connectionMeter{}}
	registry.Add(meters)
	return &mediaAPI{API: webrtc.NewAPI(webrtc.WithMediaEngine(engine), webrtc.WithInterceptorRegistry(registry)), meters: meters}, nil
}

// iceServers merges the join response's STUN servers, the node's TURN servers and extras.
func iceServers(lists ...[]media.ICEServer) []webrtc.ICEServer {
	var out []webrtc.ICEServer
	for _, list := range lists {
		for _, server := range list {
			entry := webrtc.ICEServer{URLs: server.URLs}
			if server.Username != nil {
				entry.Username = *server.Username
			}
			if server.Credential != nil {
				entry.Credential = *server.Credential
			}
			out = append(out, entry)
		}
	}
	return out
}

// codecName maps a MIME type to the codec names of the event channel.
func codecName(mimeType string) string {
	_, name, found := strings.Cut(strings.ToLower(mimeType), "/")
	if !found {
		return strings.ToLower(mimeType)
	}
	return name
}
