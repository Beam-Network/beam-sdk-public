package media

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
)

// Join asks the edge directory for the session's endpoints (POST /v1/media/join, spec 8.1).
// An empty SchemaVersion, Transport or Client is filled with media-join/v1, auto and this SDK.
// Errors are *RequestError with the codes of spec 8.3 (topology_pending, no_capacity, …).
func Join(ctx context.Context, httpClient *http.Client, directoryURL, mediaToken string, request JoinRequest) (JoinResponse, error) {
	if directoryURL == "" {
		return JoinResponse{}, errors.New("media: the directory URL is required (BEAM_MEDIA_DIRECTORY_URL)")
	}
	if request.SchemaVersion == "" {
		request.SchemaVersion = JoinSchema
	}
	if request.Transport == "" {
		request.Transport = "auto"
	}
	if request.Client == nil {
		client := DefaultClient()
		request.Client = &client
	}
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	var out JoinResponse
	err := doJSON(ctx, httpClient, http.MethodPost, strings.TrimRight(directoryURL, "/")+"/v1/media/join", bearer(mediaToken), request, &out, true)
	return out, err
}

// NodeBaseURL returns scheme://host[:port] of an endpoint URL.
func NodeBaseURL(endpointURL string) (string, error) {
	parsed, err := url.Parse(endpointURL)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return "", errors.New("media: invalid endpoint URL")
	}
	return parsed.Scheme + "://" + parsed.Host, nil
}

// FetchICE asks the chosen sfu or relay for its STUN/TURN servers with short-lived TURN
// credentials (GET /v1/rtc/<session_id>/ice, spec 8.5). Clients call it before the offer.
func FetchICE(ctx context.Context, httpClient *http.Client, endpointURL, sessionID, mediaToken string) (ICEResponse, error) {
	base, err := NodeBaseURL(endpointURL)
	if err != nil {
		return ICEResponse{}, err
	}
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	var out ICEResponse
	err = doJSON(ctx, httpClient, http.MethodGet, base+"/v1/rtc/"+url.PathEscape(sessionID)+"/ice", bearer(mediaToken), nil, &out, true)
	return out, err
}

// SendBeacon posts one QoE beacon (spec 9.7) to the join response's beacon URL.
func SendBeacon(ctx context.Context, httpClient *http.Client, beaconURL, mediaToken string, beacon QoEBeacon) error {
	if beacon.SchemaVersion == "" {
		beacon.SchemaVersion = QoESchema
	}
	if beacon.Client.SDK == "" {
		beacon.Client = DefaultClient()
	}
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	return doJSON(ctx, httpClient, http.MethodPost, beaconURL, bearer(mediaToken), beacon, nil, true)
}
