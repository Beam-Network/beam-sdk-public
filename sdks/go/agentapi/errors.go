package agentapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// ErrInvalidArgument is wrapped by the errors of calls refused before anything was sent: an ID
// that is not one path segment, a malformed idempotency key, a body over 1 MiB, …
var ErrInvalidArgument = errors.New("agentapi: invalid argument")

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidArgument, fmt.Sprintf(format, args...))
}

// APIError is an error of the local agent's Agent API: an error answer
// ({"error": {"code", "message", "retryable", "details"}}), a connection that broke before the
// answer, or an answer off the contract. The typed errors (BadRequestError, NotFoundError, …)
// wrap it: errors.As finds it under each of them. Branch on Code, never on Message.
type APIError struct {
	// StatusCode is the HTTP status: 0 when no answer came (a broken connection), 200 for an
	// error that ends a stream.
	StatusCode int
	// Code is the agent's error code (room_not_found, channel_rekeying, …), or "".
	Code string
	// Message is the agent's message.
	Message string
	// Retryable reports whether the same call may succeed later (for a change: under the same
	// IdempotencyKey).
	Retryable bool
	// Details are the error's other fields (nil when it has none).
	Details map[string]any
	// RetryAfter is how long to wait before retrying (Retry-After, or details'
	// retry_after_seconds), at most the longest Duration; 0 when the agent did not say.
	RetryAfter time.Duration
	// IdempotencyKey is the Idempotency-Key the failed change carried (or the key its body
	// named), to send the same change again; "" for a call that carries none.
	IdempotencyKey string
	// Body is the answer's body as it came.
	Body string
}

func (e *APIError) Error() string {
	code := ""
	if e.Code != "" {
		code = " " + e.Code
	}
	return fmt.Sprintf("agentapi: Agent API%s (HTTP %d): %s", code, e.StatusCode, e.Message)
}

// BadRequestError is 400, 413 or 422: invalid_argument, invalid_request, invalid_payload, …
type BadRequestError struct{ APIError }

// AuthenticationError is 401: with an app token, app_token_required, app_token_invalid,
// app_token_expired.
type AuthenticationError struct{ APIError }

// InsufficientCreditsError is 402: insufficient_credits, passed through from the coordinator
// (creating a room is billed); Details carries the amounts when the coordinator gave them.
type InsufficientCreditsError struct{ APIError }

// PermissionDeniedError is 403: permission_denied, organization_blocked,
// billing_account_not_linked; with an app token app_token_scope_denied (RequiredScope names the
// scope), app_token_room_denied, app_token_route_not_allowed.
type PermissionDeniedError struct{ APIError }

// NotFoundError is 404: not_found, room_not_found, …
type NotFoundError struct{ APIError }

// ConflictError is 409: conflict, idempotency_conflict, message_idempotency_conflict,
// delivery_unconfirmed, channel_retention_off, …
type ConflictError struct{ APIError }

// ExpiredError is 410: expired.
type ExpiredError struct{ APIError }

// RateLimitError is 429: resource_exhausted; RetryAfter says when to retry.
type RateLimitError struct{ APIError }

// UnavailableError is 503 or 504, or a connection that broke before the answer (StatusCode 0):
// unavailable, channel_rekeying, daemon_stopping, …
type UnavailableError struct{ APIError }

// UnsupportedError is 426 or 501, or a bare 404 or 405 from the agent (a route it does not know:
// update it): protocol_incompatible, btr_protocol_incompatible, btr_capability_unavailable.
type UnsupportedError struct{ APIError }

// ServerError is 500 and the other 5xx: internal.
type ServerError struct{ APIError }

func (e *BadRequestError) Unwrap() error          { return &e.APIError }
func (e *AuthenticationError) Unwrap() error      { return &e.APIError }
func (e *InsufficientCreditsError) Unwrap() error { return &e.APIError }
func (e *PermissionDeniedError) Unwrap() error    { return &e.APIError }
func (e *NotFoundError) Unwrap() error            { return &e.APIError }
func (e *ConflictError) Unwrap() error            { return &e.APIError }
func (e *ExpiredError) Unwrap() error             { return &e.APIError }
func (e *RateLimitError) Unwrap() error           { return &e.APIError }
func (e *UnavailableError) Unwrap() error         { return &e.APIError }
func (e *UnsupportedError) Unwrap() error         { return &e.APIError }
func (e *ServerError) Unwrap() error              { return &e.APIError }

// RequiredScope is the app token scope the call needs (details.required_scope), or "".
func (e *PermissionDeniedError) RequiredScope() string {
	scope, _ := e.Details["required_scope"].(string)
	return scope
}

// CapabilityUnavailableError reports that the agent's status does not list the capability an
// experimental operation needs: nothing was sent. errors.As also finds it as an
// *UnsupportedError and an *APIError (code capability_unavailable).
type CapabilityUnavailableError struct {
	UnsupportedError
	// Capability is the capability the operation needs.
	Capability string
	// Operation is the Client method.
	Operation string
}

func (e *CapabilityUnavailableError) Unwrap() error { return &e.UnsupportedError }

func newCapabilityUnavailable(capability, operation string) *CapabilityUnavailableError {
	return &CapabilityUnavailableError{
		UnsupportedError: UnsupportedError{APIError{
			Code:    "capability_unavailable",
			Message: fmt.Sprintf("The local Beam agent does not serve %s (%s): update the agent or enable the feature.", capability, operation),
		}},
		Capability: capability,
		Operation:  operation,
	}
}

// StreamEndedError reports that the agent ended the event stream because it dropped events
// (Code: lagging, replay_failed). Open the stream again with since set to ResumeSince.
type StreamEndedError struct {
	APIError
	// ResumeSince is the last event written, or "".
	ResumeSince string
}

func (e *StreamEndedError) Unwrap() error { return &e.APIError }

func newStreamEnded(line map[string]json.RawMessage) *StreamEndedError {
	var reason, resume string
	_ = json.Unmarshal(line["reason"], &reason)
	_ = json.Unmarshal(line["resume_since"], &resume)
	details := map[string]any{}
	for key, value := range line {
		var decoded any
		if json.Unmarshal(value, &decoded) == nil {
			details[key] = decoded
		}
	}
	shown := reason
	if shown == "" {
		shown = "no reason"
	}
	return &StreamEndedError{
		APIError: APIError{
			StatusCode: 200,
			Code:       reason,
			Message:    fmt.Sprintf("The local Beam agent ended the event stream (%s).", shown),
			Retryable:  true,
			Details:    details,
		},
		ResumeSince: resume,
	}
}

// LocalAgentUnavailableError reports that nothing answers on the agent's socket (or its app
// listener): the agent is not running, or Address is not its socket.
type LocalAgentUnavailableError struct {
	// Address is the socket path or the app listener's URL.
	Address string
	message string
	// Err is the failure to connect.
	Err error
}

func (e *LocalAgentUnavailableError) Error() string {
	if e.message != "" {
		return "agentapi: " + e.message
	}
	if strings.HasPrefix(e.Address, "http://") {
		return fmt.Sprintf("agentapi: no Beam agent app listener answers on %s: start the agent (beam agent start) with its app listener, or check the URL", e.Address)
	}
	return fmt.Sprintf("agentapi: no Beam agent answers on %s: start it (beam agent start), or point BEAM_AGENT_SOCKET at its socket", e.Address)
}

func (e *LocalAgentUnavailableError) Unwrap() error { return e.Err }

// TimeoutError reports that the agent did not answer within the call's timeout (or before the
// context's deadline). errors.Is(err, context.DeadlineExceeded) holds.
type TimeoutError struct {
	// IdempotencyKey is the key of the change, to send it again; "" for a call without one.
	IdempotencyKey string
	// Err is context.DeadlineExceeded.
	Err error
}

func (e *TimeoutError) Error() string {
	return "agentapi: the local Beam agent did not answer in time"
}

func (e *TimeoutError) Unwrap() error { return e.Err }

// Timeout reports true, as net.Error does for a timeout.
func (e *TimeoutError) Timeout() bool { return true }

type errorClass int

const (
	classAPI errorClass = iota
	classBadRequest
	classAuthentication
	classInsufficientCredits
	classPermissionDenied
	classNotFound
	classConflict
	classExpired
	classRateLimit
	classUnavailable
	classUnsupported
	classServer
)

var classesByCode = map[string]errorClass{
	"invalid_argument":                      classBadRequest,
	"invalid_request":                       classBadRequest,
	"unauthenticated":                       classAuthentication,
	"api_key_invalid":                       classAuthentication,
	"app_token_required":                    classAuthentication,
	"app_token_invalid":                     classAuthentication,
	"app_token_expired":                     classAuthentication,
	"insufficient_credits":                  classInsufficientCredits,
	"permission_denied":                     classPermissionDenied,
	"organization_blocked":                  classPermissionDenied,
	"billing_account_not_linked":            classPermissionDenied,
	"permission_required":                   classPermissionDenied,
	"app_token_scope_denied":                classPermissionDenied,
	"app_token_room_denied":                 classPermissionDenied,
	"app_token_route_not_allowed":           classPermissionDenied,
	"not_found":                             classNotFound,
	"room_not_found":                        classNotFound,
	"conflict":                              classConflict,
	"idempotency_conflict":                  classConflict,
	"stale_authorization_epoch":             classConflict,
	"stale_channel_revision":                classConflict,
	"replayed":                              classConflict,
	"message_idempotency_conflict":          classConflict,
	"expired":                               classExpired,
	"resource_exhausted":                    classRateLimit,
	"unavailable":                           classUnavailable,
	"protocol_incompatible":                 classUnsupported,
	"btr_protocol_incompatible":             classUnsupported,
	"btr_capability_unavailable":            classUnsupported,
	"btr_persistence_protocol_incompatible": classUnsupported,
	"internal":                              classServer,
}

var classesByStatus = map[int]errorClass{
	400: classBadRequest,
	401: classAuthentication,
	402: classInsufficientCredits,
	403: classPermissionDenied,
	404: classNotFound,
	409: classConflict,
	410: classExpired,
	413: classBadRequest,
	422: classBadRequest,
	426: classUnsupported,
	429: classRateLimit,
	501: classUnsupported,
	503: classUnavailable,
	504: classUnavailable,
}

func (class errorClass) wrap(base APIError) error {
	switch class {
	case classBadRequest:
		return &BadRequestError{base}
	case classAuthentication:
		return &AuthenticationError{base}
	case classInsufficientCredits:
		return &InsufficientCreditsError{base}
	case classPermissionDenied:
		return &PermissionDeniedError{base}
	case classNotFound:
		return &NotFoundError{base}
	case classConflict:
		return &ConflictError{base}
	case classExpired:
		return &ExpiredError{base}
	case classRateLimit:
		return &RateLimitError{base}
	case classUnavailable:
		return &UnavailableError{base}
	case classUnsupported:
		return &UnsupportedError{base}
	case classServer:
		return &ServerError{base}
	}
	b := base
	return &b
}

func defaultRetryable(status int) bool {
	return status == 429 || status == 503 || status == 504
}

// agentError is the error of an error answer: its type follows the code, then the status.
func agentError(status int, raw []byte, retryAfter time.Duration, hasRetryAfter bool) error {
	var payload any
	isObject := false
	if json.Unmarshal(raw, &payload) == nil {
		_, isObject = payload.(map[string]any)
	}
	base := APIError{StatusCode: status, Retryable: defaultRetryable(status), Body: string(raw)}
	if object, ok := payload.(map[string]any); ok {
		if nested, ok := object["error"].(map[string]any); ok {
			base.Code, _ = nested["code"].(string)
			base.Message, _ = nested["message"].(string)
			if retryable, ok := nested["retryable"].(bool); ok {
				base.Retryable = retryable
			}
			if details, ok := nested["details"].(map[string]any); ok {
				base.Details = details
			}
		}
	}
	if !hasRetryAfter && base.Details != nil {
		if seconds, ok := base.Details["retry_after_seconds"].(float64); ok && seconds >= 0 && !math.IsInf(seconds, 0) && !math.IsNaN(seconds) {
			retryAfter, hasRetryAfter = secondsDuration(seconds), true
		}
	}
	if hasRetryAfter {
		base.RetryAfter = retryAfter
	}
	// The agent answers every route it serves with a JSON error; a bare 404 or 405 comes from its
	// router: an agent too old to serve the route (or method) at all.
	unserved := (status == 404 || status == 405) && !isObject
	if base.Message == "" {
		switch {
		case base.Code != "":
			base.Message = base.Code
		case unserved:
			base.Message = "The local Beam agent does not serve this route; update the agent."
		default:
			base.Message = fmt.Sprintf("HTTP %d", status)
		}
	}
	class, known := classesByCode[base.Code]
	switch {
	case known && base.Code != "":
	case unserved:
		class = classUnsupported
	default:
		var ok bool
		if class, ok = classesByStatus[status]; !ok {
			class = classAPI
			if status >= 500 {
				class = classServer
			}
		}
	}
	return class.wrap(base)
}

var delaySeconds = regexp.MustCompile(`^[0-9]+(\.[0-9]*)?$`)

// retryAfterHeader reads a Retry-After header: delay seconds, or an HTTP date (from now).
func retryAfterHeader(value string, now time.Time) (time.Duration, bool) {
	text := strings.TrimSpace(value)
	if text == "" {
		return 0, false
	}
	if delaySeconds.MatchString(text) {
		// Digits only: a value past float64's range reads as +Inf, the longest wait.
		seconds, _ := strconv.ParseFloat(text, 64)
		return secondsDuration(seconds), true
	}
	at, err := http.ParseTime(text)
	if err != nil {
		return 0, false
	}
	return secondsDuration(math.Ceil(at.Sub(now).Seconds())), true
}

// secondsDuration is a number of seconds as a Duration: 0 for a negative number, at most the
// longest Duration (a wait past it does not wrap around to a negative one).
func secondsDuration(seconds float64) time.Duration {
	if math.IsNaN(seconds) || seconds <= 0 {
		return 0
	}
	nanoseconds := seconds * float64(time.Second)
	// float64(math.MaxInt64) is 2^63: any product below it converts without overflow.
	if nanoseconds >= float64(math.MaxInt64) {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(nanoseconds)
}

// asAPIError is the *APIError under err, or nil.
func asAPIError(err error) *APIError {
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		return apiErr
	}
	return nil
}
