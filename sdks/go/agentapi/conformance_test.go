package agentapi

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/agentapi/internal/codegen"
)

// sampleIDs are the path parameters the conformance calls send.
var sampleIDs = map[string]string{
	"room_id":        "btr_room_r",
	"channel_id":     "btr_channel_c",
	"member_id":      "btr_member_m",
	"invitation_id":  "btr_invitation_i",
	"role_id":        "role a+b?c",
	"grant_id":       "btr_grant_g",
	"publication_id": "btr_pub_p",
	"transfer_id":    "btr_transfer_t",
	"consumer":       "triage",
	"token_id":       "my token#1",
	"request_id":     "req-1",
	"method":         "embed/v1",
	"key":            "notes/a b",
	"listener_id":    "sl_1",
	"name":           "db.main",
	"state":          "notes",
	"lock":           "leader",
	"backfill_id":    "bf_1",
	"group":          "search",
}

// encodedIDs are the segments of the IDs a client must encode: one that skips the encoding, or
// encodes twice, fails.
var encodedIDs = map[string]string{
	"role_id":  "role%20a%2Bb%3Fc",
	"token_id": "my%20token%231",
	"method":   "embed%2Fv1",
	"key":      "notes%2Fa%20b",
}

const since = "2026-12-12T09:30:00Z"

// helperMethods are the Client's methods that are not an operation of the contract.
var helperMethods = []string{
	"Capabilities", "Close", "ConnectWithInvitation", "HasCapability", "History", "HistoryPages",
	"Listen", "Publish", "PublishBytes", "Request", "String",
}

func TestGeneratedFilesAreWhatTheContractGives(t *testing.T) {
	files, err := codegen.Generate(contract(t))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range codegen.Files {
		want, ok := files[name]
		if !ok {
			t.Fatalf("the generator wrote no %s", name)
		}
		got, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("%s is not what the contract gives: run go generate ./agentapi in sdks/go", name)
		}
	}
	if len(files) != len(codegen.Files) {
		t.Errorf("the generator wrote %d files, codegen.Files names %d", len(files), len(codegen.Files))
	}
	generated, _ := filepath.Glob("*_gen*.go")
	for _, name := range generated {
		if _, ok := files[name]; !ok {
			t.Errorf("%s is not a file the generator writes: remove it", name)
		}
	}
}

// jsonFields are a struct's JSON field names, with whether each is omitempty.
func jsonFields(typ reflect.Type) map[string]bool {
	out := map[string]bool{}
	for index := 0; index < typ.NumField(); index++ {
		field := typ.Field(index)
		tag := field.Tag.Get("json")
		if tag == "" || tag == "-" || !field.IsExported() {
			continue
		}
		name, options, _ := strings.Cut(tag, ",")
		out[name] = strings.Contains(options, "omitempty")
	}
	return out
}

func TestEverySchemaHasATypeWithItsFieldsAndRequiredFields(t *testing.T) {
	spec := contract(t)
	raw, err := os.ReadFile(contractPath)
	if err != nil {
		t.Fatal(err)
	}
	root, err := codegen.ParseJSON(raw)
	if err != nil {
		t.Fatal(err)
	}
	named := root.Get("components").Get("schemas").Keys
	for _, name := range named {
		if _, ok := schemaTypes[name]; !ok {
			t.Errorf("schema %s has no Go type", name)
		}
	}
	if len(schemaTypes) != len(spec.Schemas.Keys) {
		t.Errorf("%d Go types for %d schemas", len(schemaTypes), len(spec.Schemas.Keys))
	}
	t.Logf("%d schemas of the contract, %d with the inline objects named: %d Go types", len(named), len(spec.Schemas.Keys), len(schemaTypes))
	for _, name := range spec.Schemas.Keys {
		schema := spec.Schemas.Get(name)
		typ, ok := schemaTypes[name]
		if !ok {
			t.Errorf("schema %s has no Go type", name)
			continue
		}
		properties := schema.Get("properties")
		if properties == nil {
			if typ.Kind() != reflect.String && typ.Kind() != reflect.Map {
				t.Errorf("%s: a schema without properties is a %s", name, typ.Kind())
			}
			continue
		}
		if typ.Kind() != reflect.Struct {
			t.Errorf("%s is a %s, not a struct", name, typ.Kind())
			continue
		}
		fields := jsonFields(typ)
		required := map[string]bool{}
		for _, field := range schema.Get("required").Strings() {
			required[field] = true
		}
		for _, property := range properties.Keys {
			omitempty, ok := fields[property]
			if !ok {
				t.Errorf("%s has no field %s", name, property)
				continue
			}
			_, readOptional := codegen.ReadOptionalFields[property]
			if required[property] && omitempty && !readOptional {
				t.Errorf("%s.%s is required but omitempty", name, property)
			}
			if !required[property] && !omitempty {
				t.Errorf("%s.%s is optional but not omitempty", name, property)
			}
		}
		if len(fields) != len(properties.Keys) {
			t.Errorf("%s has %d JSON fields for %d properties", name, len(fields), len(properties.Keys))
		}
	}
}

func TestAnswersAreReadAlongTheirSchemas(t *testing.T) {
	spec := contract(t)
	for _, name := range spec.Schemas.Keys {
		schema := spec.Schemas.Get(name)
		if !schema.Has("properties") {
			continue
		}
		data, err := json.Marshal(sample(spec, schema, 0, true))
		if err != nil {
			t.Fatal(err)
		}
		if err := checkObject(data, name, "$"); err != nil {
			t.Errorf("%s: a sample of the contract is refused: %v", name, err)
			continue
		}
		value := reflect.New(schemaTypes[name])
		if err := json.Unmarshal(data, value.Interface()); err != nil {
			t.Errorf("%s: %v (%s)", name, err, data)
			continue
		}
		again, err := json.Marshal(value.Interface())
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(again, &fields); err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		for _, field := range schema.Get("required").Strings() {
			if _, ok := fields[field]; !ok {
				t.Errorf("%s: %s is lost when written again", name, field)
			}
		}
		// A required field that is missing is refused.
		for _, field := range schema.Get("required").Strings() {
			var object map[string]json.RawMessage
			json.Unmarshal(data, &object)
			delete(object, field)
			partial, _ := json.Marshal(object)
			if checkObject(partial, name, "$") == nil {
				t.Errorf("%s without %s is accepted", name, field)
			}
			break
		}
	}
}

func TestARequestWhoseFieldsExcludeEachOtherTakesExactlyOne(t *testing.T) {
	both := map[string]json.RawMessage{"literal": json.RawMessage(`"a"`), "payload_base64": json.RawMessage(`"YQ=="`)}
	if err := checkExclusive("PublishRequest", both); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("literal and payload_base64 together: %v", err)
	}
	if err := checkExclusive("WhisperRequest", map[string]json.RawMessage{}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("a whisper of nothing: %v", err)
	}
	if err := checkExclusive("WhisperRequest", map[string]json.RawMessage{"text": json.RawMessage(`"hi"`)}); err != nil {
		t.Errorf("a whisper of text: %v", err)
	}
}

// expectedMethods are the Client methods the contract gives, with the helpers.
func expectedMethods() []string {
	out := append([]string(nil), helperMethods...)
	for _, op := range Operations() {
		out = append(out, op.Func)
		if op.StreamLine != "" {
			out = append(out, op.Func+"Stream")
		}
	}
	sort.Strings(out)
	return out
}

func TestEveryOperationHasAMethodAndNothingElseIsPublicButTheHelpers(t *testing.T) {
	var got []string
	typ := reflect.TypeOf(&Client{})
	for index := 0; index < typ.NumMethod(); index++ {
		got = append(got, typ.Method(index).Name)
	}
	sort.Strings(got)
	want := expectedMethods()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Client methods:\n got %v\nwant %v", got, want)
	}
	if len(operations) != len(contract(t).Operations()) {
		t.Errorf("%d operations in the table, %d in the contract", len(operations), len(contract(t).Operations()))
	}
	contextType := reflect.TypeOf((*context.Context)(nil)).Elem()
	errorType := reflect.TypeOf((*error)(nil)).Elem()
	for _, op := range Operations() {
		method, ok := typ.MethodByName(op.Func)
		if !ok {
			continue
		}
		mt := method.Type
		if mt.NumIn() < 2 || mt.In(1) != contextType || !mt.IsVariadic() {
			t.Errorf("%s takes the context first and CallOptions last", op.Func)
			continue
		}
		if mt.Out(mt.NumOut()-1) != errorType {
			t.Errorf("%s does not return an error last", op.Func)
		}
		index := 2
		for range op.PathParams {
			if mt.In(index).Kind() != reflect.String {
				t.Errorf("%s: path parameter %d is not a string", op.Func, index-1)
			}
			index++
		}
		if op.Body != "" {
			if got := mt.In(index).String(); strings.TrimPrefix(got, "agentapi.") != op.Body {
				t.Errorf("%s takes a %s body, the contract a %s", op.Func, got, op.Body)
			}
			index++
		}
		if params, ok := paramTypes[op.ID]; ok {
			if mt.In(index) != reflect.PointerTo(params) {
				t.Errorf("%s takes %s, not *%s", op.Func, mt.In(index), params.Name())
			}
			index++
		}
		if index != mt.NumIn()-1 {
			t.Errorf("%s takes %d arguments, the contract %d", op.Func, mt.NumIn()-1, index)
		}
	}
}

// paramSample is the value a conformance call gives a query or header parameter.
func paramSample(opID, name string) string {
	switch name {
	case "since":
		return since
	case "wait":
		return "1s"
	case "consumer":
		return "triage"
	case "retention":
		if opID == "listenMessages" {
			return "receiver_local"
		}
	case "persistence_backend":
		return "local-encrypted"
	case "Range":
		return "bytes=0-9"
	case "mentions":
		return "me"
	case "rooms":
		return "btr_room_r,btr_room_s"
	}
	return "v-" + name
}

// callArgs are the arguments of a conformance call of an operation, and the query and header
// parameters it sends.
func callArgs(t *testing.T, op Operation) ([]reflect.Value, map[string]string, map[string]string) {
	args := []reflect.Value{reflect.ValueOf(background())}
	for _, name := range op.PathParams {
		id, ok := sampleIDs[name]
		if !ok {
			t.Errorf("no sample ID for %s", name)
			id = "x-" + name
		}
		args = append(args, reflect.ValueOf(id))
	}
	method := reflect.ValueOf(&Client{}).MethodByName(op.Func)
	if op.Body != "" {
		typ := method.Type().In(len(args))
		body := reflect.New(typ).Elem()
		if typ.Kind() == reflect.Struct {
			for index := 0; index < typ.NumField(); index++ {
				field := typ.Field(index)
				name, options, _ := strings.Cut(field.Tag.Get("json"), ",")
				if !strings.Contains(options, "omitempty") && field.Type.Kind() == reflect.String {
					body.Field(index).SetString("x")
				}
				if s := shapes[op.Body]; s != nil && len(s.exclusive) > 0 && contains(s.exclusive[0], name) {
					body.Field(index).Set(reflect.ValueOf(Ptr("hello")))
				}
			}
		}
		args = append(args, body)
	}
	query, header := map[string]string{}, map[string]string{}
	if typ, ok := paramTypes[op.ID]; ok {
		params := reflect.New(typ)
		for index := 0; index < typ.NumField(); index++ {
			field := typ.Field(index)
			name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
			value := params.Elem().Field(index)
			text := ""
			switch {
			case field.Type.Kind() == reflect.String:
				text = paramSample(op.ID, name)
				value.SetString(text)
			case field.Type == reflect.TypeOf((*int64)(nil)):
				value.Set(reflect.ValueOf(Ptr(int64(1))))
				text = "1"
			case field.Type == reflect.TypeOf((*bool)(nil)):
				value.Set(reflect.ValueOf(Ptr(false)))
				text = "false"
			default:
				t.Errorf("%s: parameter %s is a %s", op.ID, name, field.Type)
			}
			if contains(op.Headers, name) {
				header[name] = text
			} else {
				query[name] = text
			}
		}
		args = append(args, params)
	}
	return args, query, header
}

func expectedPath(op Operation) string {
	path := op.Path
	for _, name := range op.PathParams {
		encoded, ok := encodedIDs[name]
		if !ok {
			encoded = sampleIDs[name]
		}
		path = strings.Replace(path, "{"+name+"}", encoded, 1)
	}
	return path
}

// conformanceAgent answers each operation with a sample of its answer.
type conformanceAgent struct {
	mu     sync.Mutex
	op     Operation
	stream bool
}

func (a *conformanceAgent) set(op Operation, stream bool) {
	a.mu.Lock()
	a.op, a.stream = op, stream
	a.mu.Unlock()
}

func (a *conformanceAgent) handle(t *testing.T, spec *codegen.Spec) func(w http.ResponseWriter, r *http.Request, s seen) bool {
	answers := map[string]codegen.Answer{}
	for _, op := range spec.Operations() {
		answer, err := spec.Answer(op)
		if err != nil {
			t.Fatal(err)
		}
		answers[op.ID] = answer
	}
	return func(w http.ResponseWriter, r *http.Request, s seen) bool {
		a.mu.Lock()
		op, stream := a.op, a.stream
		a.mu.Unlock()
		if s.Method == http.MethodGet && s.Path == "/v1/status" && op.ID != "getStatus" {
			return false
		}
		answer := answers[op.ID]
		status := op.Status[0]
		switch {
		case op.Upgrade:
			switchProtocols(t, w, map[string]string{"Beam-Stream-Id": "7", "Beam-Stream-Member": "btr_member_m"}, func(net.Conn, *bufio.ReadWriter) {})
		case stream || op.Stream:
			schema := answer.Schema
			if stream {
				schema = answer.Lines
			}
			line := sample(spec, schema, 0, true)
			if object, ok := line.(map[string]any); ok && object["type"] == "stream.ended" {
				object["type"] = "message"
			}
			data, _ := json.Marshal(line)
			w.Header().Set("Content-Type", ndjsonMedia)
			w.Header().Set("Beam-Stream-Ready", "true")
			w.WriteHeader(status)
			w.Write(append(data, '\n'))
		case answer.Media != "" && answer.Media != jsonMedia:
			w.Header().Set("Content-Type", answer.Media)
			w.WriteHeader(status)
			w.Write([]byte("0123456789"))
		case answer.Schema == nil:
			w.WriteHeader(status)
		default:
			writeJSON(w, status, sample(spec, answer.Schema, 0, true))
		}
		return true
	}
}

type conformanceCase struct {
	op     Operation
	method string
	stream bool
}

func conformanceCases() []conformanceCase {
	var out []conformanceCase
	for _, op := range Operations() {
		out = append(out, conformanceCase{op, op.Func, false})
		if op.StreamLine != "" {
			out = append(out, conformanceCase{op, op.Func + "Stream", true})
		}
	}
	return out
}

// finish reads what a call returned: a stream's first line, a download's bytes, a room stream
// closed.
func finish(t *testing.T, name string, result reflect.Value) {
	t.Helper()
	switch value := result.Interface().(type) {
	case *RoomStream:
		if value == nil {
			t.Errorf("%s returned no stream", name)
			return
		}
		value.Close()
	case *ObjectDownload:
		data, err := value.Bytes()
		if err != nil || string(data) != "0123456789" {
			t.Errorf("%s read %q, %v", name, data, err)
		}
	default:
		if next := result.MethodByName("Next"); next.IsValid() {
			out := next.Call(nil)
			if err, _ := out[1].Interface().(error); err != nil || out[0].IsNil() {
				t.Errorf("%s: the first line: %v", name, err)
			}
			result.MethodByName("Close").Call(nil)
			return
		}
		if result.Kind() == reflect.Pointer && result.IsNil() {
			t.Errorf("%s returned nil", name)
		}
	}
}

func TestEachOperationSendsWhatTheContractDocuments(t *testing.T) {
	spec := contract(t)
	agent := &conformanceAgent{}
	fake := newFakeAgent(t, allCapabilities(), agent.handle(t, spec))
	client := fake.client(t, Options{ClientName: "conformance/1.0"})
	calls := 0
	for _, c := range conformanceCases() {
		op := c.op
		agent.set(op, c.stream)
		args, query, header := callArgs(t, op)
		fake.reset()
		args[0] = reflect.ValueOf(background())
		out := reflect.ValueOf(client).MethodByName(c.method).Call(args)
		if err, _ := out[len(out)-1].Interface().(error); err != nil {
			t.Errorf("%s: %v", c.method, err)
			continue
		}
		calls++
		if len(out) == 2 {
			finish(t, c.method, out[0])
		}
		var sent *seen
		for _, s := range fake.requests() {
			if op.ID == "getStatus" || s.Path != "/v1/status" {
				s := s
				sent = &s
			}
		}
		if sent == nil {
			t.Errorf("%s sent nothing", c.method)
			continue
		}
		if sent.Method != op.Method || sent.Path != expectedPath(op) {
			t.Errorf("%s sent %s %s, want %s %s", c.method, sent.Method, sent.Path, op.Method, expectedPath(op))
		}
		if c.stream && op.Body == "" {
			query["stream"] = "true"
		}
		if op.ID == "readEventInbox" {
			query["consumer"] = "triage"
		}
		for name, value := range query {
			if got := sent.Query.Get(name); got != value {
				t.Errorf("%s: query %s is %q, want %q", c.method, name, got, value)
			}
		}
		for name := range sent.Query {
			if !contains(op.Query, name) {
				t.Errorf("%s sends query %s the contract does not document", c.method, name)
			}
		}
		for name, value := range header {
			if got := sent.Header.Get(name); got != value {
				t.Errorf("%s: header %s is %q, want %q", c.method, name, got, value)
			}
		}
		if sent.Header.Get("Beam-Local-API-Min") != "14" || sent.Header.Get("Beam-Local-API-Max") != "14" {
			t.Errorf("%s does not negotiate local API 14", c.method)
		}
		if sent.Header.Get("Beam-Client") != "conformance/1.0" {
			t.Errorf("%s sends no Beam-Client", c.method)
		}
		if key := sent.Header.Get("Idempotency-Key"); (key != "") != op.Idempotent {
			t.Errorf("%s: Idempotency-Key %q, the contract gives one: %v", c.method, key, op.Idempotent)
		}
		accept := op.Media
		if c.stream {
			accept = ndjsonMedia
		}
		if accept == "" {
			accept = jsonMedia
		}
		if accept != jsonMedia {
			accept += ", " + jsonMedia
		}
		if got := sent.Header.Get("Accept"); got != accept {
			t.Errorf("%s: Accept %q, want %q", c.method, got, accept)
		}
		if op.Upgrade && (sent.Header.Get("Upgrade") != RoomStreamProtocol || !strings.EqualFold(sent.Header.Get("Connection"), "Upgrade")) {
			t.Errorf("%s does not ask for %s", c.method, RoomStreamProtocol)
		}
		if op.Body == "" {
			if len(sent.Body) != 0 || sent.Header.Get("Content-Type") != "" {
				t.Errorf("%s sends a body the contract does not document", c.method)
			}
			continue
		}
		if sent.Header.Get("Content-Type") != jsonMedia {
			t.Errorf("%s: Content-Type %q", c.method, sent.Header.Get("Content-Type"))
		}
		var body map[string]json.RawMessage
		if err := json.Unmarshal(sent.Body, &body); err != nil {
			t.Errorf("%s: the body is not a JSON object: %s", c.method, sent.Body)
			continue
		}
		if c.stream && string(body["stream"]) != "true" {
			t.Errorf("%s: the body does not ask for the stream: %s", c.method, sent.Body)
		}
		if s := shapes[op.Body]; s != nil {
			for name := range body {
				if _, ok := s.fields[name]; !ok && name != "stream" {
					t.Errorf("%s sends body field %s its schema does not have", c.method, name)
				}
			}
		}
	}
	t.Logf("%d operations, %d calls", len(operations), calls)
}

func TestEachExperimentalOperationIsRefusedWithoutItsCapability(t *testing.T) {
	fake := newFakeAgent(t, []string{}, nil)
	client := fake.client(t, Options{})
	refused := 0
	for _, c := range conformanceCases() {
		if !c.op.experimental() {
			continue
		}
		args, _, _ := callArgs(t, c.op)
		out := reflect.ValueOf(client).MethodByName(c.method).Call(args)
		err, _ := out[len(out)-1].Interface().(error)
		var unavailable *CapabilityUnavailableError
		if !errors.As(err, &unavailable) || unavailable.Capability != c.op.Capability || unavailable.Operation != c.op.Func {
			t.Errorf("%s: %v", c.method, err)
			continue
		}
		var unsupported *UnsupportedError
		if !errors.As(err, &unsupported) || unsupported.Code != "capability_unavailable" {
			t.Errorf("%s: not an UnsupportedError: %v", c.method, err)
		}
		refused++
	}
	for _, path := range fake.paths() {
		if path != "GET /v1/status" {
			t.Errorf("sent %s", path)
		}
	}
	experimental := 0
	for _, op := range operations {
		if op.experimental() {
			experimental++
		}
	}
	t.Logf("%d experimental operations, %d calls refused", experimental, refused)
	if experimental == 0 || refused < experimental {
		t.Errorf("%d calls refused for %d experimental operations", refused, experimental)
	}
}

func TestAnExecAcceptNeedsTheExecCapabilityAndAURLAcceptDoesNot(t *testing.T) {
	var capabilities []string
	for _, capability := range allCapabilities() {
		if capability != "btr.webhook.host.exec" {
			capabilities = append(capabilities, capability)
		}
	}
	fake := newFakeAgent(t, capabilities, func(w http.ResponseWriter, r *http.Request, s seen) bool {
		if strings.HasSuffix(s.Path, "/accept") {
			writeJSON(w, 200, map[string]any{"webhook": sample(contract(t), contract(t).Schemas.Get("HostedWebhook"), 0, false)})
			return true
		}
		return false
	})
	client := fake.client(t, Options{})
	_, err := client.AcceptHostedWebhook(background(), "btr_room_r", "btr_member_m", AcceptWebhookRequest{Exec: &ExecTarget{}})
	var unavailable *CapabilityUnavailableError
	if !errors.As(err, &unavailable) || unavailable.Capability != "btr.webhook.host.exec" {
		t.Fatalf("an exec accept without the capability: %v", err)
	}
	if _, err := client.AcceptHostedWebhook(background(), "btr_room_r", "btr_member_m", AcceptWebhookRequest{URL: Ptr("https://hooks.example/a"), Secret: Ptr("s")}); err != nil {
		t.Fatalf("a URL accept: %v", err)
	}
	if last := fake.last(); last.Path != "/v1/hosted-webhooks/btr_room_r/btr_member_m/accept" {
		t.Errorf("sent %s", last.Path)
	}
}

func TestAnOperationWhoseBodyIsRequiredButHasNoFieldSendsAnEmptyObject(t *testing.T) {
	fake := newFakeAgent(t, allCapabilities(), func(w http.ResponseWriter, r *http.Request, s seen) bool {
		if strings.HasSuffix(s.Path, "/cancel") {
			writeJSON(w, 202, sample(contract(t), contract(t).Schemas.Get("CancelCallResponse"), 0, true))
			return true
		}
		return false
	})
	client := fake.client(t, Options{})
	if _, err := client.CancelCall(background(), "btr_room_r", "req-1", nil); err != nil {
		t.Fatal(err)
	}
	if body := string(fake.last().Body); body != "{}" {
		t.Errorf("sent %q", body)
	}
}

func TestPublishAndWhisperSendARequestOfTheContract(t *testing.T) {
	spec := contract(t)
	fake := newFakeAgent(t, allCapabilities(), func(w http.ResponseWriter, r *http.Request, s seen) bool {
		switch {
		case strings.HasSuffix(s.Path, "/publish"):
			writeJSON(w, 200, sample(spec, spec.Schemas.Get("PublishResult"), 0, false))
		case strings.Contains(s.Path, "/whispers/"):
			writeJSON(w, 200, sample(spec, spec.Schemas.Get("WhisperResult"), 0, false))
		default:
			return false
		}
		return true
	})
	client := fake.client(t, Options{})
	if _, err := client.Publish(background(), "btr_room_r", "btr_channel_c", "hello", nil); err != nil {
		t.Fatal(err)
	}
	var body map[string]any
	json.Unmarshal(fake.last().Body, &body)
	want := map[string]any{"literal": "hello", "content_type": "text/plain", "persistence": map[string]any{"mode": "none"}}
	if !reflect.DeepEqual(body, want) {
		t.Errorf("Publish sent %v", body)
	}
	if _, err := client.PublishBytes(background(), "btr_room_r", "btr_channel_c", []byte{0, 1, 2}, &PublishOptions{Retention: "sender_local"}); err != nil {
		t.Fatal(err)
	}
	body = nil
	json.Unmarshal(fake.last().Body, &body)
	want = map[string]any{"payload_base64": "AAEC", "content_type": "application/octet-stream", "persistence": map[string]any{"mode": "sender_local", "backend_ref": "local-encrypted"}}
	if !reflect.DeepEqual(body, want) {
		t.Errorf("PublishBytes sent %v", body)
	}
	fake.reset()
	_, err := client.PublishMessage(background(), "btr_room_r", "btr_channel_c", PublishRequest{Literal: Ptr("a"), PayloadBase64: Ptr("YQ==")})
	if !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("literal and payload together: %v", err)
	}
	_, err = client.Whisper(background(), "btr_room_r", "btr_member_m", WhisperRequest{})
	if !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("a whisper of nothing: %v", err)
	}
	if _, err := client.Publish(background(), "btr_room_r", "btr_channel_c", "", nil); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("an empty message: %v", err)
	}
	if len(fake.requests()) != 0 {
		t.Errorf("refused requests were sent: %v", fake.paths())
	}
}

func TestAnOptionalArraySentAsNullReadsAsEmptyAndAnEnvelopeNullListAsEmpty(t *testing.T) {
	fake := newFakeAgent(t, allCapabilities(), func(w http.ResponseWriter, r *http.Request, s seen) bool {
		if s.Path == "/v1/rooms" {
			writeJSON(w, 200, map[string]any{"rooms": nil})
			return true
		}
		return false
	})
	client := fake.client(t, Options{})
	rooms, err := client.ListRooms(background())
	if err != nil {
		t.Fatal(err)
	}
	if rooms == nil || len(rooms) != 0 {
		t.Errorf("rooms: %#v", rooms)
	}
}

func TestAUnionAnswerIsTheSchemaWhoseFieldsItCarries(t *testing.T) {
	spec := contract(t)
	storage := map[string]any{"state": "uploading", "progress": 3}
	fake := newFakeAgent(t, allCapabilities(), func(w http.ResponseWriter, r *http.Request, s seen) bool {
		switch {
		case strings.HasSuffix(s.Path, "/btr_pub_s/status"):
			writeJSON(w, 200, map[string]any{"status": storage})
		case strings.HasSuffix(s.Path, "/btr_pub_o/status"):
			writeJSON(w, 200, map[string]any{"status": sample(spec, spec.Schemas.Get("ObjectView"), 0, true)})
		case strings.HasSuffix(s.Path, "/objects/publish"):
			writeJSON(w, 200, map[string]any{"publication_id": "btr_pub_p", "status": storage})
		default:
			return false
		}
		return true
	})
	client := fake.client(t, Options{})
	view, err := client.GetObjectStatus(background(), "btr_room_r", "btr_channel_c", "btr_pub_o")
	if err != nil {
		t.Fatal(err)
	}
	if view.ObjectView == nil || view.StorageObjectStatus != nil {
		t.Errorf("an object status read as %#v", view)
	}
	status, err := client.GetObjectStatus(background(), "btr_room_r", "btr_channel_c", "btr_pub_s")
	if err != nil {
		t.Fatal(err)
	}
	if status.ObjectView != nil || string(status.StorageObjectStatus["state"]) != `"uploading"` {
		t.Errorf("a Studio storage status read as %#v", status)
	}
	published, err := client.PublishObject(background(), "btr_room_r", "btr_channel_c", PublishObjectRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if published.StoragePublishResult == nil || published.ObjectPublishResult != nil {
		t.Errorf("a storage publish read as %#v", published)
	}
}

func TestAnAnswerOffItsUnionOrWithoutItsEnvelopeFieldIsRefused(t *testing.T) {
	answers := map[string]any{
		"/btr_pub_bad/status":  map[string]any{"status": map[string]any{"publisher": "not an object"}},
		"/btr_pub_none/status": map[string]any{"other": 1},
		"/v1/rooms":            map[string]any{},
		"/v1/rooms/btr_room_r": []any{},
	}
	fake := newFakeAgent(t, allCapabilities(), func(w http.ResponseWriter, r *http.Request, s seen) bool {
		for suffix, answer := range answers {
			if strings.HasSuffix(s.Path, suffix) {
				writeJSON(w, 200, answer)
				return true
			}
		}
		return false
	})
	client := fake.client(t, Options{})
	refused := func(what string, err error) {
		var apiErr *APIError
		if !errors.As(err, &apiErr) || apiErr.StatusCode != 200 {
			t.Errorf("%s: %v", what, err)
		}
	}
	for _, publication := range []string{"btr_pub_bad", "btr_pub_none"} {
		_, err := client.GetObjectStatus(background(), "btr_room_r", "btr_channel_c", publication)
		refused(publication, err)
	}
	_, err := client.ListRooms(background())
	refused("a list without its envelope field", err)
	_, err = client.GetRoom(background(), "btr_room_r")
	refused("an answer that is not an object", err)
}

func TestRequestMergesHeadersByNameAndReadsAKeyGivenAsAHeader(t *testing.T) {
	fake := newFakeAgent(t, nil, nil)
	client := fake.client(t, Options{ClientName: "notes/1.0"})
	header := http.Header{}
	header["beam-local-api-min"] = []string{"1"}
	header["x-trace"] = []string{"t-1"}
	header["idempotency-key"] = []string{"key-1"}
	if _, err := client.Request(background(), RawRequest{Method: "POST", Path: "/v1/custom", Header: header, Body: map[string]any{"a": 1}}); err != nil {
		t.Fatal(err)
	}
	sent := fake.last()
	if sent.Header.Get("Beam-Local-API-Min") != "14" || sent.Header.Get("X-Trace") != "t-1" || sent.Header.Get("Idempotency-Key") != "key-1" || sent.Header.Get("Beam-Client") != "notes/1.0" {
		t.Errorf("sent %v", sent.Header)
	}
	if values := sent.Header.Values("Beam-Local-API-Min"); len(values) != 1 {
		t.Errorf("Beam-Local-API-Min sent %d times", len(values))
	}
	if string(sent.Body) != `{"a":1}` {
		t.Errorf("sent %s", sent.Body)
	}
	if _, err := client.Request(background(), RawRequest{Method: "POST", Path: "/v1/custom", Header: header}, WithIdempotencyKey("key-2")); err != nil {
		t.Fatal(err)
	}
	if got := fake.last().Header.Values("Idempotency-Key"); len(got) != 1 || got[0] != "key-2" {
		t.Errorf("Idempotency-Key %v", got)
	}
}

func TestEveryRequiredListOrMapOfARequestIsSentEmptyWhenNil(t *testing.T) {
	spec := contract(t)
	requests, _ := spec.RequestSchemas()
	checked := 0
	for name := range requests {
		schema := spec.Schemas.Get(name)
		typ, ok := schemaTypes[name]
		if !ok || typ.Kind() != reflect.Struct || !schema.Has("properties") {
			continue
		}
		data, err := json.Marshal(reflect.New(typ).Elem().Interface())
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(data, &fields); err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		for index := 0; index < typ.NumField(); index++ {
			field := typ.Field(index)
			jsonName, options, _ := strings.Cut(field.Tag.Get("json"), ",")
			kind := field.Type.Kind()
			if strings.Contains(options, "omitempty") || (kind != reflect.Slice && kind != reflect.Map) || field.Type == reflect.TypeOf(json.RawMessage(nil)) {
				continue
			}
			want := "[]"
			if kind == reflect.Map {
				want = "{}"
			}
			if got := string(fields[jsonName]); got != want {
				t.Errorf("%s.%s left nil is sent as %s, not %s", name, jsonName, got, want)
			}
			checked++
		}
	}
	t.Logf("%d required lists and maps of request schemas", checked)
	if checked == 0 {
		t.Error("no required list or map checked")
	}
}
