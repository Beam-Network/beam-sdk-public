package agentapi

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/agentapi/internal/codegen"
)

const contractPath = "../../../specs/agent-api/openapi.json"

var (
	specOnce   sync.Once
	loadedSpec *codegen.Spec
	specErr    error
)

func contract(t *testing.T) *codegen.Spec {
	t.Helper()
	specOnce.Do(func() { loadedSpec, specErr = codegen.ReadSpec(contractPath) })
	if specErr != nil {
		t.Fatalf("read the contract: %v", specErr)
	}
	return loadedSpec
}

// allCapabilities are every capability of the contract, and the exec accept's.
func allCapabilities() []string {
	set := map[string]bool{"btr.webhook.host.exec": true}
	for _, op := range operations {
		if op.Capability != "" {
			set[op.Capability] = true
		}
	}
	out := make([]string, 0, len(set))
	for capability := range set {
		out = append(out, capability)
	}
	sort.Strings(out)
	return out
}

// seen is a request the fake agent received.
type seen struct {
	Method string
	Path   string // as sent, percent-encoding kept
	Query  url.Values
	Header http.Header
	Body   []byte
}

// fakeAgent is an agent on a temporary Unix socket (or a loopback TCP port): it answers
// GET /v1/status with its capabilities and hands every other request to handle.
type fakeAgent struct {
	t            *testing.T
	socket       string
	url          string
	mu           sync.Mutex
	seen         []seen
	capabilities []string
	// handle answers a request; it returns false to let the default answer it (the status, or {}).
	handle func(w http.ResponseWriter, r *http.Request, s seen) bool
}

func newFakeAgent(t *testing.T, capabilities []string, handle func(w http.ResponseWriter, r *http.Request, s seen) bool) *fakeAgent {
	t.Helper()
	// t.TempDir paths can exceed the 104 bytes of a Unix socket path on macOS.
	dir, err := os.MkdirTemp("", "beam-agent-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	f := &fakeAgent{t: t, socket: filepath.Join(dir, "agent.sock"), capabilities: capabilities, handle: handle}
	listener, err := net.Listen("unix", f.socket)
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: http.HandlerFunc(f.serve)}
	go server.Serve(listener)
	t.Cleanup(func() { server.Close() })
	return f
}

func newFakeTCPAgent(t *testing.T, capabilities []string, handle func(w http.ResponseWriter, r *http.Request, s seen) bool) *fakeAgent {
	t.Helper()
	f := &fakeAgent{t: t, capabilities: capabilities, handle: handle}
	server := httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(server.Close)
	f.url = server.URL
	return f
}

func (f *fakeAgent) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	target := r.RequestURI
	path, rawQuery, _ := strings.Cut(target, "?")
	query, _ := url.ParseQuery(rawQuery)
	s := seen{Method: r.Method, Path: path, Query: query, Header: r.Header.Clone(), Body: body}
	f.mu.Lock()
	f.seen = append(f.seen, s)
	f.mu.Unlock()
	if f.handle != nil && f.handle(w, r, s) {
		return
	}
	if r.Method == http.MethodGet && path == "/v1/status" {
		writeJSON(w, 200, statusAnswer(f.capabilities))
		return
	}
	writeJSON(w, 200, map[string]any{})
}

func statusAnswer(capabilities []string) map[string]any {
	return map[string]any{
		"ready": true, "daemon_version": "1.0.0", "protocol_version": 14, "protocol_min_version": 14,
		"capabilities": capabilities,
	}
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, code, message string, extra map[string]any) {
	inner := map[string]any{"code": code, "message": message}
	for key, value := range extra {
		inner[key] = value
	}
	writeJSON(w, status, map[string]any{"error": inner})
}

func (f *fakeAgent) client(t *testing.T, options Options) *Client {
	t.Helper()
	if f.url != "" {
		options.URL = f.url
		if options.AppToken == "" {
			options.AppToken = "app-token-1"
		}
	} else {
		options.SocketPath = f.socket
	}
	client, err := New(options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	return client
}

func (f *fakeAgent) requests() []seen {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]seen(nil), f.seen...)
}

func (f *fakeAgent) last() seen {
	f.t.Helper()
	all := f.requests()
	if len(all) == 0 {
		f.t.Fatal("the agent received nothing")
	}
	return all[len(all)-1]
}

func (f *fakeAgent) reset() {
	f.mu.Lock()
	f.seen = nil
	f.mu.Unlock()
}

// paths are the method and path of each request received.
func (f *fakeAgent) paths() []string {
	var out []string
	for _, s := range f.requests() {
		out = append(out, s.Method+" "+s.Path)
	}
	return out
}

// switchProtocols answers 101 and hands the connection to serve.
func switchProtocols(t *testing.T, w http.ResponseWriter, header map[string]string, serve func(conn net.Conn, rw *bufio.ReadWriter)) {
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		t.Error("the fake agent cannot hijack the connection")
		return
	}
	conn, rw, err := hijacker.Hijack()
	if err != nil {
		t.Error(err)
		return
	}
	fmt.Fprintf(rw, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: %s\r\n", RoomStreamProtocol)
	for name, value := range header {
		fmt.Fprintf(rw, "%s: %s\r\n", name, value)
	}
	rw.WriteString("\r\n")
	rw.Flush()
	go func() {
		defer conn.Close()
		serve(conn, rw)
	}()
}

// sample is a JSON value of a schema of the contract: every field it requires (and, at the top,
// every field it has), each with a value of its type.
func sample(spec *codegen.Spec, schema *codegen.Node, depth int, all bool) any {
	if schema == nil {
		return map[string]any{}
	}
	if ref := schema.Get("$ref"); ref != nil {
		name, err := codegen.RefName(ref.Text())
		if err != nil {
			panic(err)
		}
		return sample(spec, spec.Schemas.Get(name), depth+1, all)
	}
	if value := schema.Get("const"); value != nil {
		return value.Plain()
	}
	if values := schema.Get("enum"); values != nil && len(values.Items) > 0 {
		for _, value := range values.Items {
			if value.Kind != 'z' {
				return value.Plain()
			}
		}
	}
	for _, keyword := range []string{"oneOf", "anyOf"} {
		if branches := schema.Get(keyword); branches != nil && !schema.Has("properties") {
			for _, branch := range branches.Items {
				if branch.Get("type") != nil && branch.Get("type").Text() == "null" {
					continue
				}
				return sample(spec, branch, depth+1, all)
			}
		}
	}
	if parts := schema.Get("allOf"); parts != nil {
		out := map[string]any{}
		for _, part := range parts.Items {
			if object, ok := sample(spec, part, depth+1, all).(map[string]any); ok {
				for key, value := range object {
					out[key] = value
				}
			}
		}
		return out
	}
	kind := ""
	if typ := schema.Get("type"); typ != nil {
		if typ.Kind == 'a' {
			for _, item := range typ.Items {
				if item.Text() != "null" {
					kind = item.Text()
					break
				}
			}
		} else {
			kind = typ.Text()
		}
	}
	if kind == "" && schema.Has("properties") {
		kind = "object"
	}
	switch kind {
	case "object":
		out := map[string]any{}
		properties := schema.Get("properties")
		if properties == nil || depth > 8 {
			return out
		}
		required := map[string]bool{}
		for _, name := range schema.Get("required").Strings() {
			required[name] = true
		}
		// Fields that exclude each other: the first group.
		if branches := schema.Get("oneOf"); branches != nil && len(branches.Items) > 0 {
			for _, name := range branches.Items[0].Get("required").Strings() {
				required[name] = true
			}
		}
		for _, name := range properties.Keys {
			if required[name] || (all && depth == 0 && !excluded(schema, name)) {
				out[name] = sample(spec, properties.Get(name), depth+1, false)
			}
		}
		return out
	case "array":
		if depth > 6 {
			return []any{}
		}
		return []any{sample(spec, schema.Get("items"), depth+1, false)}
	case "string":
		switch schema.Get("format").Text() {
		case "date-time":
			return "2026-12-12T09:30:00Z"
		case "byte":
			return "aGk="
		}
		return "x"
	case "integer", "number":
		return 1
	case "boolean":
		return true
	}
	return map[string]any{}
}

// excluded reports a field of a group other than the first of the schema's oneOf.
func excluded(schema *codegen.Node, name string) bool {
	branches := schema.Get("oneOf")
	if branches == nil {
		return false
	}
	for index, branch := range branches.Items {
		for _, field := range branch.Get("required").Strings() {
			if field == name {
				return index > 0
			}
		}
	}
	return false
}

func background() context.Context {
	return context.Background()
}

func within(t *testing.T, timeout time.Duration, run func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		run()
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		t.Fatalf("still running after %s", timeout)
	}
}

func contextWithCancel() (context.Context, context.CancelFunc) {
	return context.WithCancel(context.Background())
}
