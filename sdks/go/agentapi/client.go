package agentapi

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// SocketEnv names the environment variable that overrides the agent's socket path.
	SocketEnv = "BEAM_AGENT_SOCKET"
	// DefaultTimeout is how long a call waits for the agent's answer by default.
	DefaultTimeout = 120 * time.Second
	// RoomStreamProtocol is the protocol a room stream or a port connection switches to
	// (Upgrade).
	RoomStreamProtocol = "beam-room-stream/1"
	// RPCDefaultWait is a call's own deadline when its timeout_ms is left out.
	RPCDefaultWait = 30 * time.Second
	// StateDefaultWait is how long a state write waits for its outcome when its wait_ms is left
	// out.
	StateDefaultWait = 30 * time.Second

	maxAnswerBytes         = 64 << 20
	maxRequestBytes        = 1 << 20
	maxIdempotencyKeyBytes = 255
	socketHost             = "http://beam-agent"
	jsonMedia              = "application/json"
	ndjsonMedia            = "application/x-ndjson"
)

var clientNamePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._+-]{0,63}/[A-Za-z0-9][A-Za-z0-9._+-]{0,63}$`)

// errCallTimeout is the cause of a call's context when its own timeout ran out.
var errCallTimeout = errors.New("agentapi: the call's timeout ran out")

// DefaultSocketPath is the agent socket the Beam CLI uses: BEAM_AGENT_SOCKET, or
// ~/.beam/agent.sock.
func DefaultSocketPath() string {
	if configured := strings.TrimSpace(os.Getenv(SocketEnv)); configured != "" {
		return configured
	}
	home, err := os.UserHomeDir()
	if err != nil {
		home = ""
	}
	return filepath.Join(home, ".beam", "agent.sock")
}

// Options configure a Client.
type Options struct {
	// SocketPath is the agent's Unix socket (default BEAM_AGENT_SOCKET, else
	// ~/.beam/agent.sock).
	SocketPath string
	// URL and AppToken reach the agent's loopback app listener (http://127.0.0.1:8640) with an
	// app token, instead of the socket. Only plain http on a loopback host is accepted (the token
	// never leaves the machine), and proxies are never used.
	URL      string
	AppToken string
	// ClientName is name/version (such as acme-notes/1.4.2), sent as Beam-Client for the
	// agent's logs.
	ClientName string
	// Timeout is how long a call waits for its answer: 0 means DefaultTimeout, a negative value
	// no limit. A stream's, download's or room stream's timeout bounds only the wait for it to
	// open. A call that waits on the agent (a long poll, an RPC call's deadline, a state write's
	// wait) gets that wait on top.
	Timeout time.Duration
	// Transport is an HTTP transport to use instead of the socket (another socket kind, tests).
	// It is refused with URL and AppToken: an app token goes only to the loopback listener.
	Transport http.RoundTripper
}

// Client is the client of the local Beam agent's Agent API (local API 14): one method per
// operation of the contract (specs/agent-api/openapi.json), named after its operationId, and the
// helpers Publish, PublishBytes, Listen, History, HistoryPages, Request and
// ConnectWithInvitation. It is safe for concurrent use.
type Client struct {
	socketPath string
	url        string
	appToken   string
	clientName string
	timeout    time.Duration
	base       string
	address    string
	http       *http.Client
	own        *http.Transport
	lookup     func(ctx context.Context, host string) ([]net.IPAddr, error)

	mu           sync.Mutex
	capabilities map[string]bool
	unreadable   bool
}

// New is a client of the local agent. Windows named pipes are not supported: on Windows, use
// the app listener (URL and AppToken).
func New(options Options) (*Client, error) {
	if options.ClientName != "" && !clientNamePattern.MatchString(options.ClientName) {
		return nil, invalid("ClientName is name/version, such as acme-notes/1.4.2")
	}
	c := &Client{clientName: options.ClientName, lookup: net.DefaultResolver.LookupIPAddr}
	switch {
	case options.Timeout == 0:
		c.timeout = DefaultTimeout
	case options.Timeout > 0:
		c.timeout = options.Timeout
	}
	transport := options.Transport
	if options.URL != "" || options.AppToken != "" {
		if options.URL == "" || options.AppToken == "" {
			return nil, invalid("the app listener needs both URL and AppToken")
		}
		if options.SocketPath != "" {
			return nil, invalid("give SocketPath, or URL and AppToken, not both")
		}
		if options.Transport != nil {
			return nil, invalid("an app token goes only to the loopback listener: give no Transport")
		}
		origin, err := LoopbackURL(options.URL)
		if err != nil {
			return nil, err
		}
		if !visibleASCII(options.AppToken) {
			return nil, invalid("AppToken is the token the agent returned, as it is")
		}
		c.url, c.appToken, c.base, c.address = origin, options.AppToken, origin, origin
		c.own = newTransport(c.dialLoopback)
		transport = c.own
	} else {
		c.socketPath = options.SocketPath
		if c.socketPath == "" {
			c.socketPath = DefaultSocketPath()
		}
		c.base, c.address = socketHost, c.socketPath
		if transport == nil {
			if runtime.GOOS == "windows" {
				return nil, invalid("the Go client does not reach the agent's named pipe: on Windows, use the app listener (URL and AppToken)")
			}
			c.own = newTransport(c.dialSocket)
			transport = c.own
		}
	}
	c.http = &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return c, nil
}

// newTransport is an HTTP transport that opens a connection per call (a change is never sent on
// a connection the agent already closed) and never uses a proxy.
func newTransport(dial func(ctx context.Context, network, address string) (net.Conn, error)) *http.Transport {
	return &http.Transport{
		Proxy:              nil,
		DialContext:        dial,
		DisableKeepAlives:  true,
		DisableCompression: true,
		ForceAttemptHTTP2:  false,
	}
}

// String names the client by its socket or app listener (never its token).
func (c *Client) String() string {
	return fmt.Sprintf("agentapi.Client(%s)", c.address)
}

// Close releases the client's idle connections.
func (c *Client) Close() error {
	if c.own != nil {
		c.own.CloseIdleConnections()
	}
	return nil
}

type connKey struct{}

// connHolder receives the connection a call dialed: a room stream half-closes it.
type connHolder struct{ conn net.Conn }

func hold(ctx context.Context, conn net.Conn) {
	if holder, ok := ctx.Value(connKey{}).(*connHolder); ok {
		holder.conn = conn
	}
}

func (c *Client) dialSocket(ctx context.Context, _, _ string) (net.Conn, error) {
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "unix", c.socketPath)
	if err != nil {
		if ctx.Err() != nil {
			return nil, err
		}
		return nil, &LocalAgentUnavailableError{Address: c.socketPath, Err: err}
	}
	hold(ctx, conn)
	return conn, nil
}

// dialLoopback connects to the app listener. localhost must resolve to loopback addresses only,
// checked before each call; each address it resolves to is dialed in turn (::1 may come first
// while the listener is on 127.0.0.1), and only those checked addresses are dialed.
func (c *Client) dialLoopback(ctx context.Context, _, address string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, &LocalAgentUnavailableError{Address: c.url, Err: err}
	}
	targets := []string{address}
	if strings.EqualFold(host, "localhost") {
		addresses, err := c.lookup(ctx, host)
		if err != nil {
			if ctx.Err() != nil {
				return nil, err
			}
			return nil, &LocalAgentUnavailableError{Address: c.url, Err: err,
				message: fmt.Sprintf("localhost does not resolve here (%v): put 127.0.0.1 in the URL", err)}
		}
		loopback := len(addresses) > 0
		for _, resolved := range addresses {
			loopback = loopback && resolved.IP.IsLoopback()
		}
		if !loopback {
			return nil, &LocalAgentUnavailableError{Address: c.url,
				message: "localhost resolves to an address outside loopback here: the app token is not sent there. Put 127.0.0.1 in the URL"}
		}
		targets = targets[:0]
		for _, resolved := range addresses {
			targets = append(targets, net.JoinHostPort(resolved.String(), port))
		}
	}
	var dialer net.Dialer
	var failures []error
	for _, target := range targets {
		conn, err := dialer.DialContext(ctx, "tcp", target)
		if err == nil {
			hold(ctx, conn)
			return conn, nil
		}
		if ctx.Err() != nil {
			return nil, err
		}
		failures = append(failures, err)
	}
	return nil, &LocalAgentUnavailableError{Address: c.url, Err: errors.Join(failures...)}
}

// NewIdempotencyKey is a fresh Idempotency-Key (a random UUID): keep it with a change to send the
// same change again.
func NewIdempotencyKey() string {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		panic(fmt.Sprintf("agentapi: no randomness for an idempotency key: %v", err))
	}
	id[6] = id[6]&0x0f | 0x40
	id[8] = id[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", id[0:4], id[4:6], id[6:8], id[8:10], id[10:16])
}

// CallOption sets the timeout or the idempotency key of one call.
type CallOption func(*callOptions)

type callOptions struct {
	timeout    time.Duration
	hasTimeout bool
	key        string
	hasKey     bool
}

// WithTimeout bounds the call's wait for its answer (above 0), instead of the client's Timeout.
func WithTimeout(timeout time.Duration) CallOption {
	return func(o *callOptions) { o.timeout, o.hasTimeout = timeout, true }
}

// WithIdempotencyKey sends the change under this Idempotency-Key (1 to 255 visible ASCII
// characters) instead of a fresh one: the key of a change to send again. The operations that
// take an Idempotency-Key accept it, and CancelObject (a Studio storage cancel reads it), Request
// and ConnectWithInvitation; any other operation refuses it.
func WithIdempotencyKey(key string) CallOption {
	return func(o *callOptions) { o.key, o.hasKey = key, true }
}

func applyOptions(opts []CallOption) (callOptions, error) {
	var o callOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if o.hasTimeout && o.timeout <= 0 {
		return o, invalid("a timeout is a duration above 0")
	}
	if o.hasKey {
		if err := checkIdempotencyKey(o.key); err != nil {
			return o, err
		}
	}
	return o, nil
}

func checkIdempotencyKey(key string) error {
	if key == "" || len(key) > maxIdempotencyKeyBytes || !visibleASCII(key) {
		return invalid("an idempotency key is 1 to 255 visible ASCII characters")
	}
	return nil
}

// checkHeader refuses a header the transport would not send: a name that is not a token, a value
// with a control character other than a tab. The value is not quoted: it may be a secret.
func checkHeader(name, value string) error {
	if name == "" {
		return invalid("a header needs a name")
	}
	for index := 0; index < len(name); index++ {
		b := name[index]
		token := 'a' <= b && b <= 'z' || 'A' <= b && b <= 'Z' || '0' <= b && b <= '9' || strings.IndexByte("!#$%&'*+-.^_`|~", b) >= 0
		if !token {
			return invalid("the header name %q is not a token", name)
		}
	}
	for index := 0; index < len(value); index++ {
		if b := value[index]; (b < 0x20 && b != '\t') || b == 0x7f {
			return invalid("the value of the header %s holds a control character", name)
		}
	}
	return nil
}

func visibleASCII(text string) bool {
	if text == "" {
		return false
	}
	for index := 0; index < len(text); index++ {
		if text[index] < 0x21 || text[index] > 0x7e {
			return false
		}
	}
	return true
}

// parameter is a query or header parameter an operation's params struct sets.
type parameter struct {
	in, name, value string
}

// request is one call of an operation, as a generated method gives it.
type request struct {
	op     *Operation
	path   []string
	params []parameter
	body   any
	// stream asks an operation that answers JSON by default for its NDJSON stream.
	stream bool
}

// prepared is a request ready to send.
type prepared struct {
	method   string
	target   string
	header   http.Header
	body     []byte
	key      string // the Idempotency-Key sent
	errorKey string // the key a failure names: the header's, or the one the body names
	bound    time.Duration
	requires string // a capability the call needs on top of its operation's
	skip     bool   // nothing to send
}

// segment percent-encodes a path segment: every byte but the unreserved ones.
func segment(value string) string {
	var out strings.Builder
	for index := 0; index < len(value); index++ {
		b := value[index]
		if 'A' <= b && b <= 'Z' || 'a' <= b && b <= 'z' || '0' <= b && b <= '9' || b == '-' || b == '.' || b == '_' || b == '~' {
			out.WriteByte(b)
			continue
		}
		fmt.Fprintf(&out, "%%%02X", b)
	}
	return out.String()
}

// pathValue is one path parameter as its segment. An ID is trimmed and refused when it is not
// one segment; a state key or a method name travels as it is (a / as %2F), only . and .. refused
// (a URL parser would resolve them away).
func pathValue(name, value string) (string, error) {
	if name == "key" || name == "method" {
		if value == "" || value == "." || value == ".." {
			return "", invalid("%s is a non-empty string other than . and ..", name)
		}
		return segment(value), nil
	}
	text := strings.TrimSpace(value)
	if text == "" || strings.Contains(text, "/") || text == "." || text == ".." {
		return "", invalid("%s must be one ID", name)
	}
	return segment(text), nil
}

func (c *Client) headers(accept string) http.Header {
	header := http.Header{}
	header.Set("Beam-Local-API-Min", strconv.Itoa(LocalAPIVersion))
	header.Set("Beam-Local-API-Max", strconv.Itoa(LocalAPIVersion))
	// An error answer is JSON whatever the operation answers.
	if accept != jsonMedia {
		accept += ", " + jsonMedia
	}
	header.Set("Accept", accept)
	if c.clientName != "" {
		header.Set("Beam-Client", c.clientName)
	}
	if c.appToken != "" {
		header.Set("Authorization", "Bearer "+c.appToken)
	}
	return header
}

func millis(value json.RawMessage, fallback time.Duration) time.Duration {
	var number float64
	if value == nil || json.Unmarshal(value, &number) != nil || number < 0 {
		return fallback
	}
	return time.Duration(number * float64(time.Millisecond))
}

func (c *Client) prepare(r *request, o callOptions) (*prepared, error) {
	op := r.op
	p := &prepared{method: op.Method}
	if len(r.path) != len(op.PathParams) {
		return nil, invalid("%s takes %d path parameters", op.Func, len(op.PathParams))
	}
	target := op.Path
	for index, name := range op.PathParams {
		value, err := pathValue(name, r.path[index])
		if err != nil {
			return nil, err
		}
		target = strings.Replace(target, "{"+name+"}", value, 1)
	}

	// Query and header parameters.
	var query []parameter
	extra := http.Header{}
	values := map[string]string{}
	for _, param := range r.params {
		if param.in == "header" {
			extra.Set(param.name, param.value)
			continue
		}
		query = append(query, param)
		values[param.name] = param.value
	}
	if limit, ok := values["limit"]; ok {
		if number, err := strconv.ParseInt(limit, 10, 64); err != nil || number < 1 {
			return nil, invalid("limit is a whole number, at least 1")
		}
	}
	var wait time.Duration
	switch op.ID {
	case "listenMessages":
		retention, backend := values["retention"], values["persistence_backend"]
		switch retention {
		case "", "none":
			if backend != "" {
				return nil, invalid("live-only retention takes no persistence backend")
			}
		case "receiver_local":
			if strings.TrimSpace(backend) == "" {
				query = setParameter(query, "persistence_backend", "local-encrypted")
			}
		default:
			return nil, invalid("unsupported retention %s", retention)
		}
	case "readEventInbox":
		name := strings.TrimSpace(values["consumer"])
		if name == "" || strings.Contains(name, "/") {
			return nil, invalid("ReadEventInbox needs a consumer name")
		}
		query = setParameter(query, "consumer", name)
		if text, ok := values["wait"]; ok {
			duration, err := time.ParseDuration(text)
			if err != nil || duration < 0 || duration > 24*time.Hour {
				return nil, invalid("wait is a duration such as 30s, from 0 to 24h")
			}
			wait = duration
		}
	case "incomingRequests", "appMemberIncomingRequests", "acceptRoomStream":
		name := "wait"
		if op.ID == "acceptRoomStream" {
			name = "wait_seconds"
		}
		wait = 30 * time.Second
		if text, ok := values[name]; ok {
			seconds, err := strconv.ParseInt(text, 10, 64)
			if err != nil || seconds < 0 {
				return nil, invalid("%s is a whole number of seconds, at least 0", name)
			}
			wait = time.Duration(seconds) * time.Second
		}
	case "deleteStateKey":
		wait = StateDefaultWait
		if text, ok := values["wait_ms"]; ok {
			wait = millis(json.RawMessage(text), StateDefaultWait)
		}
	}
	for _, name := range op.requiredQuery {
		if values[name] == "" {
			return nil, invalid("%s needs %s", op.Func, name)
		}
	}
	if op.line != "" && op.Body == "" {
		// The stream variant of an operation that streams on request asks with its query.
		if r.stream {
			query = setParameter(query, "stream", "true")
			wait = 0
		} else if values["stream"] == "true" {
			return nil, invalid("%s with stream: use %sStream", op.Func, op.Func)
		}
	}
	if len(query) > 0 {
		pairs := make([]string, 0, len(query))
		for _, param := range query {
			pairs = append(pairs, url.QueryEscape(param.name)+"="+url.QueryEscape(param.value))
		}
		target += "?" + strings.Join(pairs, "&")
	}
	p.target = target

	// Headers.
	accept := op.Media
	if r.stream {
		accept = ndjsonMedia
	}
	if accept == "" {
		accept = jsonMedia
	}
	p.header = c.headers(accept)
	for name, values := range extra {
		for _, value := range values {
			if err := checkHeader(name, value); err != nil {
				return nil, err
			}
		}
		p.header[name] = values
	}
	if op.Upgrade {
		p.header.Set("Connection", "Upgrade")
		p.header.Set("Upgrade", RoomStreamProtocol)
	}
	switch {
	case op.Idempotent:
		p.key = o.key
		if !o.hasKey {
			p.key = NewIdempotencyKey()
		}
	case op.ID == "cancelObject" && o.hasKey:
		// A Studio storage cancel reads the header; the contract does not list it.
		p.key = o.key
	case o.hasKey:
		return nil, invalid("%s takes no idempotency key", op.Func)
	}
	if p.key != "" {
		p.header.Set("Idempotency-Key", p.key)
	}
	p.errorKey = p.key

	// Body.
	if op.Body != "" {
		data, err := marshalJSON(r.body)
		if err != nil {
			return nil, invalid("%s: the body does not encode: %v", op.Func, err)
		}
		if isNull(data) {
			data = []byte("{}")
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(data, &fields); err != nil {
			return nil, invalid("%s takes a JSON object", op.Func)
		}
		if err := checkExclusive(op.Body, fields); err != nil {
			return nil, err
		}
		if op.ID == "ackEventInbox" {
			var eventID string
			if json.Unmarshal(fields["event_id"], &eventID) != nil || eventID == "" {
				// A batch with no next_ack has nothing to commit.
				p.skip = true
				return p, nil
			}
		}
		if op.line != "" {
			streamed := string(bytes.TrimSpace(fields["stream"])) == "true"
			if r.stream && !streamed {
				fields["stream"] = json.RawMessage("true")
				if data, err = marshalJSON(fields); err != nil {
					return nil, err
				}
			} else if !r.stream && streamed {
				return nil, invalid("%s with stream: use %sStream", op.Func, op.Func)
			}
		}
		var named string
		if json.Unmarshal(fields["idempotency_key"], &named) == nil && named != "" && p.errorKey == "" {
			p.errorKey = named
		}
		if op.ID == "acceptHostedWebhook" {
			if value, ok := fields["exec"]; ok && !isNull(value) {
				p.requires = "btr.webhook.host.exec"
			}
		}
		if !r.stream {
			switch op.ID {
			case "callMethod", "appMemberCallMethod":
				wait = millis(fields["timeout_ms"], RPCDefaultWait)
			case "setStateKey", "writeStateOps":
				wait = millis(fields["wait_ms"], StateDefaultWait)
			case "acquireStateLease":
				wait = millis(fields["wait_ms"], 0)
			case "queryRoomDatabase", "execRoomDatabase":
				wait = millis(fields["timeout_ms"], 0)
			}
		}
		if len(data) > maxRequestBytes {
			return nil, invalid("the request is too large: the agent reads JSON requests of at most 1 MiB (about 768 KiB of binary data in a message)")
		}
		p.body = data
	} else if r.body != nil {
		return nil, invalid("%s takes no body", op.Func)
	}

	base := c.timeout
	if o.hasTimeout {
		base = o.timeout
	}
	if base > 0 {
		p.bound = base + wait
	}
	return p, nil
}

func setParameter(query []parameter, name, value string) []parameter {
	for index := range query {
		if query[index].name == name {
			query[index].value = value
			return query
		}
	}
	return append(query, parameter{"query", name, value})
}

// bounded is ctx with the call's timeout: stop ends the timeout (false when it already ran out),
// cancel ends the context.
func bounded(ctx context.Context, timeout time.Duration) (context.Context, func() bool, context.CancelFunc) {
	ctx, cancelCause := context.WithCancelCause(ctx)
	var timer *time.Timer
	if timeout > 0 {
		timer = time.AfterFunc(timeout, func() { cancelCause(errCallTimeout) })
	}
	stop := func() bool {
		return timer == nil || timer.Stop()
	}
	cancel := func() {
		stop()
		cancelCause(context.Canceled)
	}
	return ctx, stop, cancel
}

// failure is the error of a call that failed: a timeout names the key of the change it carried,
// a broken connection is retryable when the change can be sent again.
func failure(ctx context.Context, err error, key string, repeatable bool) error {
	var local *LocalAgentUnavailableError
	if errors.As(err, &local) {
		return local
	}
	if asAPIError(err) == nil {
		if errors.Is(context.Cause(ctx), errCallTimeout) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return &TimeoutError{IdempotencyKey: key, Err: context.DeadlineExceeded}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, ErrInvalidArgument) {
			return err
		}
		err = &UnavailableError{APIError{
			Message:   "The connection to the local Beam agent broke before its answer arrived: the call may or may not have applied.",
			Retryable: true,
		}}
	}
	var unavailable *UnavailableError
	if errors.As(err, &unavailable) && unavailable.StatusCode == 0 && unavailable.Retryable && key == "" && !repeatable {
		return &UnavailableError{APIError{
			Message:   unavailable.Message + " This change carries no idempotency key: check its effect before sending it again.",
			Retryable: false,
		}}
	}
	if apiErr := asAPIError(err); apiErr != nil {
		apiErr.IdempotencyKey = key
	}
	return err
}

// exchange sends a prepared request: the answer of a success status, unread; an error answer is
// returned as its error.
func (c *Client) exchange(ctx context.Context, p *prepared) (*http.Response, error) {
	var body io.Reader
	if p.body != nil {
		body = bytes.NewReader(p.body)
	}
	req, err := http.NewRequestWithContext(ctx, p.method, c.base+p.target, body)
	if err != nil {
		return nil, invalid("%v", err)
	}
	req.Header = p.header.Clone()
	if p.body != nil {
		req.Header.Set("Content-Type", jsonMedia)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return resp, nil
	case resp.StatusCode == http.StatusSwitchingProtocols:
		if _, ok := resp.Body.(io.ReadWriteCloser); ok {
			return resp, nil
		}
		resp.Body.Close()
		return nil, &APIError{StatusCode: 101, Message: "The local agent switched protocols, but the transport hands over no connection."}
	}
	raw, err := readAnswer(resp)
	if err != nil {
		return nil, err
	}
	// A capability the agent listed may be gone (enrollment, a runtime stopped).
	if resp.StatusCode == 501 || resp.StatusCode == 503 {
		c.forgetCapabilities()
	}
	retryAfter, hasRetryAfter := retryAfterHeader(resp.Header.Get("Retry-After"), time.Now())
	return nil, agentError(resp.StatusCode, raw, retryAfter, hasRetryAfter)
}

func readAnswer(resp *http.Response) ([]byte, error) {
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswerBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxAnswerBytes {
		return nil, &APIError{StatusCode: resp.StatusCode, Message: "The local agent answer is over 64 MiB."}
	}
	return data, nil
}

func offContractError(status int, err error) error {
	return &APIError{StatusCode: status, Message: "The local agent answer does not match the contract: " + strings.TrimPrefix(err.Error(), "the local agent answer does not match the contract: ")}
}

// decodeAnswer checks an answer against the operation's contract and decodes it into out, its
// one-field envelope unwrapped.
func decodeAnswer(op *Operation, status int, raw []byte, out any) error {
	value := bytes.TrimSpace(raw)
	if len(value) == 0 {
		value = []byte("{}")
	}
	if !json.Valid(value) {
		return &APIError{StatusCode: status, Message: "The local agent answer is not JSON."}
	}
	if value[0] != '{' {
		return &APIError{StatusCode: status, Message: "The local agent answer is not a JSON object."}
	}
	if op.Unwrap != "" {
		var envelope map[string]json.RawMessage
		if err := json.Unmarshal(value, &envelope); err != nil {
			return offContractError(status, err)
		}
		inner, ok := envelope[op.Unwrap]
		if !ok {
			return &APIError{StatusCode: status, Message: fmt.Sprintf("The local agent answer does not match the contract: it lacks %s.", op.Unwrap)}
		}
		value = inner
		// The agent writes an empty list as null.
		if isNull(value) && strings.HasPrefix(op.answer, "l:") {
			value = []byte("[]")
		}
	}
	if err := checkValue(value, op.answer, "$", false); err != nil {
		return offContractError(status, err)
	}
	if err := json.Unmarshal(value, out); err != nil {
		return offContractError(status, err)
	}
	return nil
}

// call calls an operation and decodes its answer into out (nil: an answer without a body). It
// reports false when there was nothing to send.
func (c *Client) call(ctx context.Context, r *request, opts []CallOption, out any) (bool, error) {
	o, err := applyOptions(opts)
	if err != nil {
		return false, err
	}
	p, err := c.prepare(r, o)
	if err != nil {
		return false, err
	}
	if p.skip {
		return false, nil
	}
	ctx, _, cancel := bounded(ctx, p.bound)
	defer cancel()
	if err := c.checkCapabilities(ctx, r.op, p.requires); err != nil {
		return false, err
	}
	resp, err := c.exchange(ctx, p)
	if err != nil {
		return false, failure(ctx, err, p.errorKey, r.op.repeatable())
	}
	raw, err := readAnswer(resp)
	if err != nil {
		return false, failure(ctx, err, p.errorKey, r.op.repeatable())
	}
	if out == nil {
		return true, nil
	}
	if err := decodeAnswer(r.op, resp.StatusCode, raw, out); err != nil {
		return false, failure(ctx, err, p.errorKey, r.op.repeatable())
	}
	if status, ok := out.(*Status); ok && r.op == opGetStatus {
		c.setCapabilities(status.Capabilities)
	}
	return true, nil
}

// open sends an operation whose answer is read later (a stream, a download, an upgrade) and
// returns its answer once the agent accepted it: the timeout bounds that wait only.
func (c *Client) open(ctx context.Context, r *request, opts []CallOption) (*http.Response, context.Context, context.CancelFunc, error) {
	o, err := applyOptions(opts)
	if err != nil {
		return nil, nil, nil, err
	}
	p, err := c.prepare(r, o)
	if err != nil {
		return nil, nil, nil, err
	}
	ctx, stop, cancel := bounded(ctx, p.bound)
	if err := c.checkCapabilities(ctx, r.op, p.requires); err != nil {
		cancel()
		return nil, nil, nil, err
	}
	resp, err := c.exchange(ctx, p)
	if err != nil {
		err = failure(ctx, err, p.errorKey, r.op.repeatable())
		cancel()
		return nil, nil, nil, err
	}
	if !stop() {
		resp.Body.Close()
		cancel()
		return nil, nil, nil, &TimeoutError{IdempotencyKey: p.errorKey, Err: context.DeadlineExceeded}
	}
	return resp, ctx, cancel, nil
}

// openStream opens an operation's NDJSON stream.
func openStream[T any](ctx context.Context, c *Client, r *request, opts []CallOption) (*Stream[T], error) {
	resp, streamCtx, cancel, err := c.open(ctx, r, opts)
	if err != nil {
		return nil, err
	}
	code := r.op.answer
	if r.stream {
		code = r.op.line
	}
	return newStream[T](streamCtx, resp, cancel, code, r.op.ID == "streamEvents"), nil
}

// upgrade sends an operation answered by 101 Switching Protocols and hands over the connection,
// now its byte stream; nil for a 204 (nothing came within the wait).
func (c *Client) upgrade(ctx context.Context, r *request, opts []CallOption) (*RoomStream, error) {
	holder := &connHolder{}
	resp, streamCtx, cancel, err := c.open(context.WithValue(ctx, connKey{}, holder), r, opts)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		resp.Body.Close()
		cancel()
		if r.op.allows204() {
			return nil, nil
		}
		return nil, &APIError{StatusCode: resp.StatusCode, Message: "The local agent opened no stream."}
	}
	return newRoomStream(streamCtx, resp, holder.conn, cancel), nil
}

// download opens an operation answered by raw bytes.
func (c *Client) download(ctx context.Context, r *request, opts []CallOption) (*ObjectDownload, error) {
	resp, _, cancel, err := c.open(ctx, r, opts)
	if err != nil {
		return nil, err
	}
	return &ObjectDownload{StatusCode: resp.StatusCode, Header: resp.Header, body: resp.Body, cancel: cancel}, nil
}

func (c *Client) setCapabilities(capabilities []string) {
	set := make(map[string]bool, len(capabilities))
	for _, capability := range capabilities {
		set[capability] = true
	}
	c.mu.Lock()
	c.capabilities, c.unreadable = set, false
	c.mu.Unlock()
}

func (c *Client) forgetCapabilities() {
	c.mu.Lock()
	c.capabilities, c.unreadable = nil, false
	c.mu.Unlock()
}

// Capabilities are the capabilities the agent serves, read once from its status (refresh reads
// them again).
func (c *Client) Capabilities(ctx context.Context, refresh bool, opts ...CallOption) ([]string, error) {
	c.mu.Lock()
	known := c.capabilities != nil
	c.mu.Unlock()
	if refresh || !known {
		if _, err := c.GetStatus(ctx, opts...); err != nil {
			return nil, err
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, 0, len(c.capabilities))
	for capability := range c.capabilities {
		out = append(out, capability)
	}
	sort.Strings(out)
	return out, nil
}

// HasCapability reports whether the agent serves capability (its status read once). An app
// token without status:read gets a *PermissionDeniedError.
func (c *Client) HasCapability(ctx context.Context, capability string, opts ...CallOption) (bool, error) {
	capabilities, err := c.Capabilities(ctx, false, opts...)
	if err != nil {
		return false, err
	}
	for _, served := range capabilities {
		if served == capability {
			return true, nil
		}
	}
	return false, nil
}

// checkCapabilities refuses an experimental operation (or an exec accept) the agent does not
// serve, before anything is sent.
func (c *Client) checkCapabilities(ctx context.Context, op *Operation, requires string) error {
	var needed []string
	if op.experimental() && op.Capability != "" {
		needed = append(needed, op.Capability)
	}
	if requires != "" {
		needed = append(needed, requires)
	}
	for _, capability := range needed {
		served, err := c.serves(ctx, capability)
		if err != nil {
			return err
		}
		if !served {
			return newCapabilityUnavailable(capability, op.Func)
		}
	}
	return nil
}

func (c *Client) serves(ctx context.Context, capability string) (bool, error) {
	c.mu.Lock()
	if c.unreadable || c.capabilities[capability] {
		c.mu.Unlock()
		return true, nil
	}
	c.mu.Unlock()
	if _, err := c.GetStatus(ctx); err != nil {
		var denied *PermissionDeniedError
		if !errors.As(err, &denied) || c.appToken == "" {
			return false, err
		}
		// An app token without status:read cannot read the capabilities: the agent decides.
		c.mu.Lock()
		c.capabilities, c.unreadable = nil, true
		c.mu.Unlock()
		return true, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.capabilities[capability], nil
}
