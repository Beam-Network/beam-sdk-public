package mediacontracts

import (
	"crypto/ed25519"
	"errors"
	"regexp"
	"strings"
	"unicode/utf8"
)

// Delivery receipts (docs/media-delivery.md section 11.7, S68): receipt grants ("brg1."), signed by
// the directory, that bind a client's Ed25519 receipt key to its admission, and the receipts
// ("bmr1.") the client signs per connection. Neither is a credential: a grant counts only beside the
// token it names, a receipt only for the one connection it names.

const (
	ReceiptGrantPrefix = "brg1."
	ReceiptPrefix      = "bmr1."
	ReceiptSchema      = "beam-media-receipt/v1"

	ReceiptGrantMaxLength = 1024
	ReceiptMaxLength      = 640

	// ReceiptIntervalMS is how often a client signs (receipts.interval_ms of the join response).
	ReceiptIntervalMS = 20_000
	// ReceiptMinIntervalMS: a node takes at most one receipt of a connection in this time (accepted
	// ones count, refused ones do not).
	ReceiptMinIntervalMS = 5_000
	// ReceiptMissingAfterMS: without an accepted receipt that agrees over the whole connection for this long, a receipt-bound connection is
	// refused where receipts are enforced.
	ReceiptMissingAfterMS = 120_000
	// A receipt is compared with what the node counted over at least ReceiptMismatchWindowMS: it
	// disagrees above one fifth (20 %) and the floor below.
	ReceiptMismatchWindowMS    = 60_000
	ReceiptMismatchBytes       = 2_000_000
	ReceiptMismatchConnectedMS = 10_000
	ReceiptMismatchDivisor     = 5
)

// Errors of receipt grants. A node ignores a grant it refuses and serves the client without receipts.
var (
	ErrReceiptGrantMalformed  = errors.New("receipt_grant_malformed")
	ErrReceiptGrantKeyUnknown = errors.New("receipt_grant_key_unknown")
	ErrReceiptGrantSignature  = errors.New("receipt_grant_signature_invalid")
	ErrReceiptGrantMismatch   = errors.New("receipt_grant_mismatch")
	ErrReceiptGrantExpired    = errors.New("receipt_grant_expired")
)

// Errors of receipts; ReceiptWireError is the code a node answers.
var (
	ErrReceiptMalformed   = errors.New("receipt_malformed")
	ErrReceiptConnection  = errors.New("receipt_connection")
	ErrReceiptStale       = errors.New("receipt_stale")
	ErrReceiptRateLimited = errors.New("rate_limited")
	ErrReceiptSignature   = errors.New("receipt_signature_invalid")
)

// ReceiptWireError is what a node answers for a refused receipt (event channel error, HTTP body).
func ReceiptWireError(err error) string {
	switch {
	case errors.Is(err, ErrReceiptConnection):
		return "receipt_connection"
	case errors.Is(err, ErrReceiptRateLimited):
		return "rate_limited"
	default:
		return "receipt_invalid"
	}
}

var (
	receiptGrantTextPattern = regexp.MustCompile(`^brg1\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]{86}$`)
	receiptTextPattern      = regexp.MustCompile(`^bmr1\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]{86}$`)
	// UsageConnectionIDPattern is the connection id of beam-media-usage/v2: "c_" and at least 96
	// random bits, never reused by a node workload.
	UsageConnectionIDPattern = regexp.MustCompile(`^c_[A-Za-z0-9_-]{16,40}$`)
)

func validateReceiptText(value string) error {
	if len(value) > ReceiptMaxLength || !receiptTextPattern.MatchString(value) {
		return ErrReceiptMalformed
	}
	return nil
}

func validateReceiptGrantText(value string) error {
	if len(value) > ReceiptGrantMaxLength || !receiptGrantTextPattern.MatchString(value) {
		return ErrReceiptGrantMalformed
	}
	return nil
}

// ValidateReceiptKey checks the receipt_key of a join request: B64URL of 32 bytes.
func ValidateReceiptKey(key string) error {
	if decoded, err := DecodeB64URL(key); err != nil || len(decoded) != ed25519.PublicKeySize {
		return errors.New("invalid receipt_key")
	}
	return nil
}

// ValidateJoinReceipts checks the form of a join response's receipts, when it has any.
func ValidateJoinReceipts(join JoinResponse) error {
	if join.Receipts == nil {
		return nil
	}
	if join.Receipts.IntervalMS < ReceiptMinIntervalMS || join.Receipts.IntervalMS > 60_000 {
		return errors.New("receipts.interval_ms out of range")
	}
	return validateReceiptGrantText(join.Receipts.Grant)
}

// ValidateHLSReceiptPost checks the body of POST /v1/hls/<session_id>/receipt.
func ValidateHLSReceiptPost(post HLSReceiptPost) error {
	if err := validateReceiptGrantText(post.Grant); err != nil || post.Receipt == nil {
		return err
	}
	return validateReceiptText(*post.Receipt)
}

// splitSigned reads <prefix>B64URL(payload).B64URL(signature): the signed text, the payload and the
// signature.
func splitSigned(value, prefix string, maxLength int) (signed string, payload, signature []byte, ok bool) {
	if len(value) > maxLength || !strings.HasPrefix(value, prefix) {
		return "", nil, nil, false
	}
	parts := strings.Split(value[len(prefix):], ".")
	if len(parts) != 2 {
		return "", nil, nil, false
	}
	payload, err := DecodeB64URL(parts[0])
	if err != nil || len(payload) == 0 || !utf8.Valid(payload) {
		return "", nil, nil, false
	}
	signature, err = DecodeB64URL(parts[1])
	if err != nil || len(signature) != ed25519.SignatureSize {
		return "", nil, nil, false
	}
	return prefix + parts[0], payload, signature, true
}

func signText(signed string, key ed25519.PrivateKey) string {
	return signed + "." + B64URL(ed25519.Sign(key, []byte(signed)))
}

// ReceiptGrant is the payload of a receipt grant, in canonical field order.
type ReceiptGrant struct {
	KeyID    string `json:"kid"`
	Session  string `json:"session"`
	Nonce    string `json:"nonce"`
	Identity string `json:"identity"`
	Role     string `json:"role"`
	Kind     string `json:"kind"` // human | bot
	IssuedAt int64  `json:"iat"`  // the token's iat and exp, unix seconds
	Expires  int64  `json:"exp"`
	Key      string `json:"key"` // the client's Ed25519 receipt public key, B64URL
}

func validReceiptGrant(grant ReceiptGrant) bool {
	key, err := DecodeB64URL(grant.Key)
	return err == nil && len(key) == ed25519.PublicKeySize && ReceiptGrantKeyIDPattern.MatchString(grant.KeyID) &&
		tokenIDPattern.MatchString(grant.Session) && tokenNoncePattern.MatchString(grant.Nonce) && tokenIdentityPattern.MatchString(grant.Identity) &&
		(grant.Role == RoleSubscribe || grant.Role == RolePublish || grant.Role == RoleAdmin) && contains(ParticipantKinds, grant.Kind) &&
		grant.IssuedAt >= 0 && grant.Expires > grant.IssuedAt && grant.Expires-grant.IssuedAt <= TokenMaxLifetimeSeconds && grant.Expires <= MaxTokenInteger
}

// ReceiptGrantFor is the grant of a verified token and the client's receipt key.
func ReceiptGrantFor(claims TokenClaims, keyID, receiptKey string) ReceiptGrant {
	return ReceiptGrant{KeyID: keyID, Session: claims.Session, Nonce: claims.Nonce, Identity: claims.Identity, Role: claims.Role,
		Kind: ParticipantKindOf(claims), IssuedAt: claims.IssuedAt, Expires: claims.Expires, Key: receiptKey}
}

// MintReceiptGrant signs a grant with the directory's grant key.
func MintReceiptGrant(grant ReceiptGrant, key ed25519.PrivateKey) (string, error) {
	if !validReceiptGrant(grant) {
		return "", ErrReceiptGrantMalformed
	}
	payload, err := MarshalWire(grant)
	if err != nil {
		return "", err
	}
	return signText(ReceiptGrantPrefix+B64URL(payload), key), nil
}

// ParseReceiptGrant checks the form of a grant only (a node finds the nonce of a receipt POST with it).
func ParseReceiptGrant(value string) (ReceiptGrant, error) {
	var grant ReceiptGrant
	_, payload, _, ok := splitSigned(value, ReceiptGrantPrefix, ReceiptGrantMaxLength)
	if !ok || UnmarshalStrict(payload, &grant) != nil || !validReceiptGrant(grant) {
		return ReceiptGrant{}, ErrReceiptGrantMalformed
	}
	// One form only: the canonical one the directory writes.
	if canonical, err := MarshalWire(grant); err != nil || string(canonical) != string(payload) {
		return ReceiptGrant{}, ErrReceiptGrantMalformed
	}
	return grant, nil
}

// ReceiptGrantContext is what a grant is checked against: the grant keys of the node's view and what
// the token presented beside it says. Now is unix seconds; a negative Now skips the expiry (a grant
// presented again for a connection already admitted).
type ReceiptGrantContext struct {
	Keys     []ReceiptGrantKey
	Session  string
	Nonce    string
	Identity string
	Role     string
	Kind     string
	Now      int64
}

// VerifyReceiptGrant verifies a grant beside a verified token.
func VerifyReceiptGrant(value string, context ReceiptGrantContext) (ReceiptGrant, error) {
	grant, err := ParseReceiptGrant(value)
	if err != nil {
		return ReceiptGrant{}, err
	}
	var public []byte
	for _, key := range context.Keys {
		if key.KeyID == grant.KeyID {
			public, _ = DecodeB64URL(key.PublicKey)
			break
		}
	}
	if len(public) != ed25519.PublicKeySize {
		return ReceiptGrant{}, ErrReceiptGrantKeyUnknown
	}
	signed, _, signature, _ := splitSigned(value, ReceiptGrantPrefix, ReceiptGrantMaxLength)
	if !ed25519.Verify(public, []byte(signed), signature) {
		return ReceiptGrant{}, ErrReceiptGrantSignature
	}
	if grant.Session != context.Session || grant.Nonce != context.Nonce || grant.Identity != context.Identity || grant.Role != context.Role || grant.Kind != context.Kind {
		return ReceiptGrant{}, ErrReceiptGrantMismatch
	}
	if context.Now >= 0 && (context.Now+TokenClockSkewSeconds < grant.IssuedAt || context.Now-TokenClockSkewSeconds >= grant.Expires) {
		return ReceiptGrant{}, ErrReceiptGrantExpired
	}
	return grant, nil
}

// Receipt is what a client signs for one connection: totals since the connection started, never
// reset (section 11.7). Canonical field order.
type Receipt struct {
	Session     string `json:"session"`
	Node        string `json:"node"`
	Connection  string `json:"connection"`
	Nonce       string `json:"nonce"`
	Sequence    int64  `json:"sequence"` // from 1, increasing
	ConnectedMS int64  `json:"connected_ms"`
	MediaBytes  int64  `json:"media_bytes"`
}

func validReceipt(receipt Receipt) bool {
	inRange := func(value, min int64) bool { return value >= min && value <= maxSafe }
	return tokenIDPattern.MatchString(receipt.Session) && nodeIDPattern.MatchString(receipt.Node) &&
		UsageConnectionIDPattern.MatchString(receipt.Connection) && tokenNoncePattern.MatchString(receipt.Nonce) &&
		inRange(receipt.Sequence, 1) && inRange(receipt.ConnectedMS, 0) && inRange(receipt.MediaBytes, 0)
}

// ReceiptSigningInput is the text a receipt's signature covers: "bmr1." B64URL(canonical payload).
func ReceiptSigningInput(receipt Receipt) (string, error) {
	if !validReceipt(receipt) {
		return "", ErrReceiptMalformed
	}
	payload, err := MarshalWire(receipt)
	if err != nil {
		return "", err
	}
	return ReceiptPrefix + B64URL(payload), nil
}

// SignReceipt signs a receipt with the client's receipt key.
func SignReceipt(receipt Receipt, key ed25519.PrivateKey) (string, error) {
	signed, err := ReceiptSigningInput(receipt)
	if err != nil {
		return "", err
	}
	return signText(signed, key), nil
}

// ParseReceipt checks the form of a receipt only.
func ParseReceipt(value string) (Receipt, error) {
	var receipt Receipt
	_, payload, _, ok := splitSigned(value, ReceiptPrefix, ReceiptMaxLength)
	if !ok || UnmarshalStrict(payload, &receipt) != nil || !validReceipt(receipt) {
		return Receipt{}, ErrReceiptMalformed
	}
	if canonical, err := MarshalWire(receipt); err != nil || string(canonical) != string(payload) {
		return Receipt{}, ErrReceiptMalformed
	}
	return receipt, nil
}

// ReceiptBinding is the connection a receipt is for.
type ReceiptBinding struct {
	Session    string `json:"session"`
	Node       string `json:"node"`
	Connection string `json:"connection"`
	Nonce      string `json:"nonce"`
}

func (binding ReceiptBinding) matches(receipt Receipt) bool {
	return receipt.Session == binding.Session && receipt.Node == binding.Node && receipt.Connection == binding.Connection && receipt.Nonce == binding.Nonce
}

// VerifyReceipt checks form, binding, then the signature with the key of the connection's grant
// (B64URL). Nodes use ReceiptConnection; Core checks the receipts of reports with this.
func VerifyReceipt(value, key string, binding ReceiptBinding) (Receipt, error) {
	receipt, err := ParseReceipt(value)
	if err != nil {
		return Receipt{}, err
	}
	if !binding.matches(receipt) {
		return Receipt{}, ErrReceiptConnection
	}
	public, err := DecodeB64URL(key)
	signed, _, signature, _ := splitSigned(value, ReceiptPrefix, ReceiptMaxLength)
	if err != nil || len(public) != ed25519.PublicKeySize || !ed25519.Verify(public, []byte(signed), signature) {
		return Receipt{}, ErrReceiptSignature
	}
	return receipt, nil
}

// ReceiptPoint is one accepted receipt beside the node's own totals at that moment.
type ReceiptPoint struct {
	AtMS               int64
	ReceiptConnectedMS int64
	ReceiptBytes       int64
	NodeConnectedMS    int64
	NodeBytes          int64
}

// ReceiptDisagrees reports a disagreement: more than 20 % and the floor below what the node counted
// over the window.
func ReceiptDisagrees(reference, point ReceiptPoint) bool {
	below := func(node, receipt, floor int64) bool {
		return node-receipt > floor && ReceiptMismatchDivisor*(node-receipt) > node
	}
	return below(point.NodeBytes-reference.NodeBytes, point.ReceiptBytes-reference.ReceiptBytes, ReceiptMismatchBytes) ||
		below(point.NodeConnectedMS-reference.NodeConnectedMS, point.ReceiptConnectedMS-reference.ReceiptConnectedMS, ReceiptMismatchConnectedMS)
}

// ReceiptConnection is a node's receipt state of one receipt-bound connection: what it accepts, the
// latest receipt for the report, and when it stops serving where receipts are enforced. Checks that
// cost a signature come last. Not safe for concurrent use.
type ReceiptConnection struct {
	binding   ReceiptBinding
	key       string
	startMS   int64
	value     string
	receipt   Receipt
	atMS      int64
	points    []ReceiptPoint
	disagrees bool
	// renewedMS is when the last receipt that agrees over the whole connection came: what renews the 120 s.
	renewedMS int64
}

// NewReceiptConnection starts the state of a connection whose grant names key, at its first connected
// instant.
func NewReceiptConnection(binding ReceiptBinding, key string, startMS int64) *ReceiptConnection {
	return &ReceiptConnection{binding: binding, key: key, startMS: startMS, points: []ReceiptPoint{{AtMS: startMS}}, renewedMS: startMS}
}

// Latest is the latest accepted receipt and when it came (the row's receipt); "" when none.
func (c *ReceiptConnection) Latest() (value string, receivedMS int64) { return c.value, c.atMS }

// Sequence is the last accepted receipt's sequence, 0 when none.
func (c *ReceiptConnection) Sequence() int64 { return c.receipt.Sequence }

// Accept takes a receipt at nowMS, with the node's own totals of the connection. duplicate: the last
// one again, a no-op.
func (c *ReceiptConnection) Accept(value string, nowMS, nodeConnectedMS, nodeMediaBytes int64) (duplicate bool, err error) {
	if c.value != "" && value == c.value {
		return true, nil
	}
	receipt, err := ParseReceipt(value)
	if err != nil {
		return false, err
	}
	if !c.binding.matches(receipt) {
		return false, ErrReceiptConnection
	}
	if c.value != "" {
		if receipt.Sequence <= c.receipt.Sequence || receipt.ConnectedMS < c.receipt.ConnectedMS || receipt.MediaBytes < c.receipt.MediaBytes {
			return false, ErrReceiptStale
		}
		if nowMS-c.atMS < ReceiptMinIntervalMS {
			return false, ErrReceiptRateLimited
		}
	}
	if _, err := VerifyReceipt(value, c.key, c.binding); err != nil {
		return false, err
	}
	c.value, c.receipt, c.atMS = value, receipt, nowMS
	point := ReceiptPoint{AtMS: nowMS, ReceiptConnectedMS: receipt.ConnectedMS, ReceiptBytes: receipt.MediaBytes,
		NodeConnectedMS: nodeConnectedMS, NodeBytes: nodeMediaBytes}
	// Only a receipt that agrees over the whole connection renews the 120 s. In the first 60 s this is the
	// judgement due at 60 s, taken with the same totals: nothing depends on it before.
	if !ReceiptDisagrees(ReceiptPoint{AtMS: c.startMS}, point) {
		c.renewedMS = nowMS
	}
	// The reference is the newest point at least a window old; without one it is too early to compare.
	for len(c.points) > 1 && c.points[1].AtMS <= nowMS-ReceiptMismatchWindowMS {
		c.points = c.points[1:]
	}
	// Over the window, and over the whole connection: a low bitrate never reaches the floor in one window.
	c.disagrees = c.points[0].AtMS <= nowMS-ReceiptMismatchWindowMS &&
		(ReceiptDisagrees(c.points[0], point) || ReceiptDisagrees(ReceiptPoint{AtMS: c.startMS}, point))
	c.points = append(c.points, point)
	return false, nil
}

// Refusal is why the connection must be refused at nowMS where receipts are enforced:
// "receipt_missing", "receipt_mismatch", or "".
func (c *ReceiptConnection) Refusal(nowMS int64) string {
	if c.disagrees {
		return "receipt_mismatch"
	}
	if nowMS-c.renewedMS > ReceiptMissingAfterMS {
		return "receipt_missing"
	}
	return ""
}

// RTCStreamBytes are the RTP statistics of one stream of a WebRTC client.
type RTCStreamBytes struct {
	Bytes              int64 `json:"bytes"`
	HeaderBytes        int64 `json:"header_bytes,omitempty"`
	RetransmittedBytes int64 `json:"retransmitted_bytes,omitempty"`
	FECBytes           int64 `json:"fec_bytes,omitempty"`
}

// RTCClientMediaBytes are the media bytes of a WebRTC client's connection, summed over its streams
// (section 11.7): payload and headers, without retransmissions and FEC.
func RTCClientMediaBytes(streams []RTCStreamBytes) int64 {
	var total int64
	for _, stream := range streams {
		if bytes := stream.Bytes + stream.HeaderBytes - stream.RetransmittedBytes - stream.FECBytes; bytes > 0 {
			total += bytes
		}
	}
	return total
}

// RTCStreamReading is one reading of a stream's statistics.
type RTCStreamReading struct {
	ID string `json:"id"`
	RTCStreamBytes
}

// RTCClientMediaTotal is a client's running total for one connection: each stream adds what it grew
// since its last reading, so a stream that disappears from the statistics (a renegotiation, a new SSRC)
// keeps its part, one whose bytes counter restarts adds its new value, and the total never goes down.
// Not safe for concurrent use.
type RTCClientMediaTotal struct {
	streams map[string]rtcStreamTotal
	total   int64
}

type rtcStreamTotal struct{ bytes, media int64 }

// Update takes one reading of the statistics and returns the total.
func (t *RTCClientMediaTotal) Update(streams []RTCStreamReading) int64 {
	if t.streams == nil {
		t.streams = map[string]rtcStreamTotal{}
	}
	for _, stream := range streams {
		media := RTCClientMediaBytes([]RTCStreamBytes{stream.RTCStreamBytes})
		last, known := t.streams[stream.ID]
		switch {
		case !known || stream.Bytes < last.bytes:
			t.total += media
		case media > last.media:
			t.total += media - last.media
		}
		t.streams[stream.ID] = rtcStreamTotal{bytes: stream.Bytes, media: media}
	}
	return t.total
}
