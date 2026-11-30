package participant

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/pion/sdp/v3"
	"github.com/pion/webrtc/v4"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
)

// sdpAnswer is what a node answers to an offer: the SDP, the resource URL and, when it bound the
// receipt grant (S68), the connection to sign for.
type sdpAnswer struct {
	sdp, resource, connection string
}

// postSDP sends a WHIP or WHEP offer (spec 8.5), with the receipt grant when there is one.
func postSDP(ctx context.Context, client *http.Client, endpoint, token, offer string, header http.Header, grant *receiptGrant) (sdpAnswer, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, withReceiptGrant(endpoint, grant), strings.NewReader(offer))
	if err != nil {
		return sdpAnswer{}, err
	}
	for name, values := range header {
		request.Header[name] = values
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Content-Type", "application/sdp")
	request.Header.Set("Accept", "application/sdp")
	response, err := client.Do(request)
	if err != nil {
		var failure *url.Error
		if errors.As(err, &failure) {
			failure.URL = endpoint // the error is logged: never with the grant
		}
		detail := err.Error()
		return sdpAnswer{}, &media.RequestError{Code: "network_error", Detail: &detail}
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, 256<<10))
	if err != nil {
		return sdpAnswer{}, err
	}
	if response.StatusCode != http.StatusCreated && response.StatusCode != http.StatusOK {
		return sdpAnswer{}, nodeError(response, body)
	}
	location := response.Header.Get("Location")
	if location != "" {
		if base, parseErr := url.Parse(endpoint); parseErr == nil {
			if resolved, refErr := base.Parse(location); refErr == nil {
				location = resolved.String()
			}
		}
	}
	return sdpAnswer{sdp: string(body), resource: location, connection: response.Header.Get(media.ReceiptConnectionHeader)}, nil
}

// deleteResource ends a WHIP or WHEP resource; errors are ignored (the node times it out).
func deleteResource(client *http.Client, resource, token string) {
	if resource == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodDelete, resource, nil)
	if err != nil {
		return
	}
	request.Header.Set("Authorization", "Bearer "+token)
	if response, err := client.Do(request); err == nil {
		_, _ = io.Copy(io.Discard, response.Body)
		response.Body.Close()
	}
}

// nodeError reads the node's media error body {"error", "detail"} (spec 8.5).
func nodeError(response *http.Response, body []byte) error {
	var parsed media.APIError
	_ = json.Unmarshal(body, &parsed)
	err := &media.RequestError{Status: response.StatusCode, Code: parsed.Error, Detail: parsed.Detail, Field: parsed.Field}
	if err.Code == "" {
		err.Code = "http_" + strconv.Itoa(response.StatusCode)
	}
	if parsed.RetryAfterMS != nil {
		err.RetryAfter = time.Duration(*parsed.RetryAfterMS) * time.Millisecond
	}
	return err
}

// restartICE restarts ICE on a WHIP or WHEP connection with the same token (spec 8.6, RFC 9725
// section 4.3): a new local offer with new ICE credentials, PATCH of its ICE fragment
// (application/trickle-ice-sdpfrag) to the resource, then the node's fragment applied to the
// current remote description.
func restartICE(ctx context.Context, client *http.Client, pc *webrtc.PeerConnection, resource, token string) error {
	if resource == "" || pc.RemoteDescription() == nil {
		return errors.New("participant: no resource to restart ICE on")
	}
	offer, err := pc.CreateOffer(&webrtc.OfferOptions{ICERestart: true})
	if err != nil {
		return err
	}
	gathered := webrtc.GatheringCompletePromise(pc)
	if err := pc.SetLocalDescription(offer); err != nil {
		return err
	}
	select {
	case <-gathered:
	case <-ctx.Done():
		return ctx.Err()
	}
	fragment, err := iceFragment(pc.LocalDescription().SDP)
	if err != nil {
		return err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPatch, resource, strings.NewReader(fragment))
	if err != nil {
		return err
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Content-Type", "application/trickle-ice-sdpfrag")
	// RFC 9725 section 4.4: a restart names no ICE session (If-Match "*"); a trickle names the current one.
	request.Header.Set("If-Match", "*")
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, 64<<10))
	if err != nil {
		return err
	}
	if response.StatusCode != http.StatusOK {
		return nodeError(response, body)
	}
	answer, err := applyICEFragment(pc.RemoteDescription().SDP, string(body))
	if err != nil {
		return err
	}
	return pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: answer})
}

func attributeValue(attributes []sdp.Attribute, key string) string {
	for _, attribute := range attributes {
		if attribute.Key == key {
			return attribute.Value
		}
	}
	return ""
}

// iceFragment is the SDP fragment of RFC 8840 for a bundled offer: credentials, the first media
// section's m= line and mid, its candidates and end-of-candidates.
func iceFragment(offer string) (string, error) {
	var description sdp.SessionDescription
	if err := description.UnmarshalString(offer); err != nil {
		return "", err
	}
	if len(description.MediaDescriptions) == 0 {
		return "", errors.New("participant: offer without media")
	}
	first := description.MediaDescriptions[0]
	ufrag, pwd := attributeValue(first.Attributes, "ice-ufrag"), attributeValue(first.Attributes, "ice-pwd")
	if ufrag == "" {
		ufrag, pwd = attributeValue(description.Attributes, "ice-ufrag"), attributeValue(description.Attributes, "ice-pwd")
	}
	if ufrag == "" || pwd == "" {
		return "", errors.New("participant: offer without ICE credentials")
	}
	var out strings.Builder
	fmt.Fprintf(&out, "a=ice-ufrag:%s\r\na=ice-pwd:%s\r\n", ufrag, pwd)
	fmt.Fprintf(&out, "m=%s 9 %s %s\r\n", first.MediaName.Media, strings.Join(first.MediaName.Protos, "/"), strings.Join(first.MediaName.Formats, " "))
	if mid := attributeValue(first.Attributes, "mid"); mid != "" {
		fmt.Fprintf(&out, "a=mid:%s\r\n", mid)
	}
	for _, attribute := range first.Attributes {
		if attribute.Key == "candidate" {
			fmt.Fprintf(&out, "a=candidate:%s\r\n", attribute.Value)
		}
	}
	out.WriteString("a=end-of-candidates\r\n")
	return out.String(), nil
}

// applyICEFragment puts the node's new credentials and candidates into the remote description.
func applyICEFragment(remote, fragment string) (string, error) {
	var ufrag, pwd string
	var candidates []string
	for _, line := range strings.Split(strings.ReplaceAll(fragment, "\r\n", "\n"), "\n") {
		switch {
		case strings.HasPrefix(line, "a=ice-ufrag:"):
			ufrag = strings.TrimPrefix(line, "a=ice-ufrag:")
		case strings.HasPrefix(line, "a=ice-pwd:"):
			pwd = strings.TrimPrefix(line, "a=ice-pwd:")
		case strings.HasPrefix(line, "a=candidate:"):
			candidates = append(candidates, strings.TrimPrefix(line, "a=candidate:"))
		}
	}
	if ufrag == "" || pwd == "" {
		return "", errors.New("participant: the node's ICE fragment has no credentials")
	}
	var description sdp.SessionDescription
	if err := description.UnmarshalString(remote); err != nil {
		return "", err
	}
	replace := func(attributes []sdp.Attribute, withCandidates bool) []sdp.Attribute {
		out := make([]sdp.Attribute, 0, len(attributes)+len(candidates)+1)
		for _, attribute := range attributes {
			switch attribute.Key {
			case "candidate", "end-of-candidates":
				continue
			case "ice-ufrag":
				attribute.Value = ufrag
			case "ice-pwd":
				attribute.Value = pwd
			}
			out = append(out, attribute)
		}
		if withCandidates {
			for _, candidate := range candidates {
				out = append(out, sdp.Attribute{Key: "candidate", Value: candidate})
			}
			out = append(out, sdp.Attribute{Key: "end-of-candidates"})
		}
		return out
	}
	description.Attributes = replace(description.Attributes, false)
	for index, media := range description.MediaDescriptions {
		media.Attributes = replace(media.Attributes, index == 0)
	}
	out, err := description.Marshal()
	return string(out), err
}

// waitConnected waits until the peer connection is connected again after an ICE restart: a 200
// to the PATCH only means the node accepted the new credentials.
func waitConnected(ctx context.Context, pc *webrtc.PeerConnection) error {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		switch pc.ConnectionState() {
		case webrtc.PeerConnectionStateConnected:
			return nil
		case webrtc.PeerConnectionStateClosed:
			return errors.New("participant: connection closed during the ICE restart")
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("participant: not connected after the ICE restart: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

// restartAndWait is one ICE restart of a failure episode: PATCH, then connected within timeout.
func restartAndWait(parent context.Context, timeout time.Duration, client *http.Client, pc *webrtc.PeerConnection, resource, token string) error {
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	if err := restartICE(ctx, client, pc, resource, token); err != nil {
		return err
	}
	return waitConnected(ctx, pc)
}
