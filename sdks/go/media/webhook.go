package media

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	mc "github.com/Beam-Network/beam-sdk-public/sdks/go/internal/mediacontracts"
)

// Webhook verification errors. A delivery that fails verification must be refused (4xx).
var (
	ErrWebhookHeaders   = errors.New("webhook: webhook-id, webhook-timestamp and webhook-signature are required")
	ErrWebhookSecret    = mc.ErrWebhookSecret
	ErrWebhookTimestamp = mc.ErrWebhookTimestamp
	ErrWebhookSignature = mc.ErrWebhookSignature
	ErrWebhookBody      = errors.New("webhook: the body is not a media webhook body")
)

// SignWebhook returns the webhook-signature value ("v1,<base64>") of one whsec_ secret for a
// message id, unix timestamp and raw body (Standard Webhooks, spec 9.6). Bots sign their own
// deliveries and command requests with it.
func SignWebhook(secret, messageID string, timestamp int64, body []byte) (string, error) {
	return mc.SignWebhook(secret, messageID, timestamp, body)
}

// VerifyWebhookSignature checks the webhook-id, webhook-timestamp and webhook-signature
// headers of a raw body against one secret at now (unix seconds), without decoding the body:
// for signed messages that are not Media API webhooks (bot commands, for example).
func VerifyWebhookSignature(secret, messageID, timestamp, signature string, body []byte, now int64) error {
	return mc.VerifyWebhook(secret, messageID, timestamp, signature, body, now)
}

// VerifiedWebhook is a delivery that passed verification.
type VerifiedWebhook struct {
	WebhookEvent
	// Data is a pointer to the data type of the event (for example *ParticipantJoinedData).
	Data any
}

// VerifyWebhook checks a Standard Webhooks delivery (spec 9.6) against one or more endpoint
// secrets (several during a rotation) at now, then decodes its body and data strictly.
// Deduplicate deliveries by ID: delivery is at least once.
func VerifyWebhook(secrets []string, header http.Header, body []byte, now time.Time) (VerifiedWebhook, error) {
	id, timestamp, signature := header.Get("webhook-id"), header.Get("webhook-timestamp"), header.Get("webhook-signature")
	if id == "" || timestamp == "" || signature == "" {
		return VerifiedWebhook{}, ErrWebhookHeaders
	}
	if len(secrets) == 0 {
		return VerifiedWebhook{}, ErrWebhookSecret
	}
	var failure error
	verified := false
	for _, secret := range secrets {
		err := mc.VerifyWebhook(secret, id, timestamp, signature, body, now.Unix())
		if err == nil {
			verified = true
			break
		}
		if errors.Is(err, mc.ErrWebhookTimestamp) {
			return VerifiedWebhook{}, err
		}
		failure = err
	}
	if !verified {
		return VerifiedWebhook{}, failure
	}
	var event WebhookEvent
	if err := UnmarshalStrict(body, &event); err != nil {
		return VerifiedWebhook{}, fmt.Errorf("%w: %v", ErrWebhookBody, err)
	}
	if event.ID != id {
		return VerifiedWebhook{}, fmt.Errorf("%w: the body id is not the webhook-id header", ErrWebhookBody)
	}
	factory, ok := mc.WebhookDataTypes[event.Type]
	if !ok {
		return VerifiedWebhook{}, fmt.Errorf("%w: unknown type %q", ErrWebhookBody, event.Type)
	}
	data := factory()
	if err := UnmarshalStrict(event.Data, data); err != nil {
		return VerifiedWebhook{}, fmt.Errorf("%w: data of %s: %v", ErrWebhookBody, event.Type, err)
	}
	return VerifiedWebhook{WebhookEvent: event, Data: data}, nil
}

// WebhookHandler verifies each delivery and calls handle: 204 on success, 400 when the
// delivery is refused, 500 when handle fails (Core retries the delivery).
func WebhookHandler(secrets []string, handle func(*http.Request, VerifiedWebhook) error) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodPost {
			http.Error(writer, "POST only", http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(io.LimitReader(request.Body, 1<<20))
		if err != nil {
			http.Error(writer, "cannot read body", http.StatusBadRequest)
			return
		}
		event, err := VerifyWebhook(secrets, request.Header, body, time.Now())
		if err != nil {
			http.Error(writer, err.Error(), http.StatusBadRequest)
			return
		}
		if err := handle(request, event); err != nil {
			http.Error(writer, "handler failed", http.StatusInternalServerError)
			return
		}
		writer.WriteHeader(http.StatusNoContent)
	})
}
