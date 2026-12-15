package agentapi

import "sort"

// Operation describes one operation of the contract (operations_gen.go).
type Operation struct {
	// ID is the operationId.
	ID string
	// Func is the Client method that calls it.
	Func string
	// Method and Path are the HTTP method and the path template ({name} for each path
	// parameter).
	Method, Path string
	// Stability is stable, or experimental: served only while GET /v1/status lists Capability.
	Stability string
	// Capability is the capability the operation belongs to ("" for the status itself).
	Capability string
	// Idempotent reports that the operation takes an Idempotency-Key.
	Idempotent bool
	// Stream reports that the answer is an NDJSON stream of Response lines.
	Stream bool
	// Upgrade reports that the success answer is 101 Switching Protocols: the connection
	// becomes a byte stream.
	Upgrade bool
	// Media is the media type of the success answer (sent as Accept), "" for none.
	Media string
	// PathParams, Query and Headers are the parameters the contract documents.
	PathParams, Query, Headers []string
	// Body is the Go type of the request body ("" when the operation takes none), and
	// BodyRequired whether it must be sent ({} when no field applies).
	Body         string
	BodyRequired bool
	// Response is the Go type the method returns (binary: an ObjectDownload; "" for nothing);
	// with Unwrap, the type of that field of the answer's one-field envelope.
	Response string
	// ResponseSchema is the answer's schema as the agent sends it.
	ResponseSchema string
	// Unwrap is the field of a one-field answer envelope the client returns instead of the
	// envelope.
	Unwrap string
	// StreamLine is the Go type of the NDJSON line the operation answers when asked for a
	// stream (its Stream method).
	StreamLine string
	// Status are the success statuses.
	Status []int

	answer        string
	line          string
	requiredQuery []string
}

// Operations are the contract's operations, by operationId.
func Operations() []Operation {
	out := make([]Operation, 0, len(operations))
	for _, operation := range operations {
		out = append(out, *operation)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// LookupOperation is the operation with this operationId.
func LookupOperation(id string) (Operation, bool) {
	operation, ok := operations[id]
	if !ok {
		return Operation{}, false
	}
	return *operation, true
}

func (o *Operation) experimental() bool {
	return o.Stability == "experimental"
}

// repeatable reports a call that may be sent again after a broken connection without a key.
func (o *Operation) repeatable() bool {
	return o.Method == "GET" || o.Method == "PUT" || o.Method == "DELETE" || o.ID == "ackEventInbox"
}

func (o *Operation) allows204() bool {
	for _, status := range o.Status {
		if status == 204 {
			return true
		}
	}
	return false
}
