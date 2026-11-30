package bot

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
)

var (
	testSecret  = "whsec_" + base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32))
	otherSecret = "whsec_" + base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{9}, 32))
	testNow     = time.Unix(1_800_000_000, 0)
)

func signedCommand(t *testing.T, secret string, at time.Time, command Command) *http.Request {
	t.Helper()
	body, _ := json.Marshal(command)
	request := httptest.NewRequest(http.MethodPost, "/commands", bytes.NewReader(body))
	signature, err := media.SignWebhook(secret, command.ID, at.Unix(), body)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("webhook-id", command.ID)
	request.Header.Set("webhook-timestamp", strconv.FormatInt(at.Unix(), 10))
	request.Header.Set("webhook-signature", signature)
	return request
}

func newTestControl(t *testing.T) (*Control, *int) {
	t.Helper()
	control, err := NewControl(ControlConfig{Secrets: []string{otherSecret, testSecret}, Now: func() time.Time { return testNow }}, nil)
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	control.Router.Handle("ping", func(_ context.Context, command Command) (any, error) {
		calls++
		var args struct {
			Echo string `json:"echo"`
		}
		if err := command.Bind(&args); err != nil {
			return nil, err
		}
		return map[string]string{"echo": args.Echo}, nil
	})
	return control, &calls
}

func serve(handler http.Handler, request *http.Request) (int, Result) {
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	var result Result
	_ = json.Unmarshal(recorder.Body.Bytes(), &result)
	return recorder.Code, result
}

func TestControlCommandSignature(t *testing.T) {
	control, calls := newTestControl(t)
	handler := control.Handler()
	ping := Command{ID: "cmd_1", Name: "ping", Args: json.RawMessage(`{"echo":"hi"}`)}
	status, result := serve(handler, signedCommand(t, testSecret, testNow, ping))
	if status != 200 || !result.OK || result.ID != "cmd_1" || result.Result.(map[string]any)["echo"] != "hi" {
		t.Fatalf("signed command: %d %+v", status, result)
	}
	// The same id again (at-least-once delivery) gets the first answer without running twice.
	if status, result := serve(handler, signedCommand(t, testSecret, testNow, ping)); status != 200 || !result.OK || *calls != 1 {
		t.Fatalf("duplicate: %d %+v, %d calls", status, result, *calls)
	}
	refused := []*http.Request{
		signedCommand(t, "whsec_"+base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{1}, 32)), testNow, Command{ID: "cmd_2", Name: "ping"}),
		signedCommand(t, testSecret, testNow.Add(-6*time.Minute), Command{ID: "cmd_3", Name: "ping"}),
	}
	tampered := signedCommand(t, testSecret, testNow, Command{ID: "cmd_4", Name: "ping"})
	tampered.Body = io.NopCloser(strings.NewReader(`{"id":"cmd_4","command":"leave"}`))
	refused = append(refused, tampered)
	unsigned := httptest.NewRequest(http.MethodPost, "/commands", strings.NewReader(`{"id":"cmd_5","command":"ping"}`))
	refused = append(refused, unsigned)
	for i, request := range refused {
		if status, result := serve(handler, request); status != 401 || result.Error == nil || result.Error.Code != "signature_invalid" {
			t.Fatalf("request %d not refused: %d %+v", i, status, result)
		}
	}
	mismatch := signedCommand(t, testSecret, testNow, Command{ID: "cmd_6", Name: "ping"})
	mismatch.Header.Set("webhook-id", "cmd_other")
	signature, _ := media.SignWebhook(testSecret, "cmd_other", testNow.Unix(), []byte(`{"id":"cmd_6","command":"ping"}`))
	mismatch.Header.Set("webhook-signature", signature)
	if status, _ := serve(handler, mismatch); status != 400 {
		t.Fatalf("id mismatch: %d", status)
	}
	if status, result := serve(handler, signedCommand(t, testSecret, testNow, Command{ID: "cmd_7", Name: "dance"})); status != 404 || result.Error.Code != "unknown_command" {
		t.Fatalf("unknown command: %d %+v", status, result)
	}
	if status, result := serve(handler, signedCommand(t, testSecret, testNow, Command{ID: "cmd_8", Name: "ping", Args: json.RawMessage(`{"nope":1}`)})); status != 400 || result.Error.Code != "invalid_args" {
		t.Fatalf("invalid args: %d %+v", status, result)
	}
	if *calls != 2 { // cmd_1 once, cmd_8 reached its handler and failed on the arguments
		t.Fatalf("%d calls", *calls)
	}
	if _, err := NewControl(ControlConfig{}, nil); err != ErrNoControlSecret {
		t.Fatal("control without secret accepted")
	}
}

// Polling (bots behind NAT): the bot signs its poll, the backend's answer is verified, results
// come back with the next poll.
func TestControlPolling(t *testing.T) {
	control, calls := newTestControl(t)
	control.config.PollURL = "set below"
	var mu sync.Mutex
	var polls []map[string]any
	backend := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body, _ := io.ReadAll(request.Body)
		if err := media.VerifyWebhookSignature(testSecret, request.Header.Get("webhook-id"), request.Header.Get("webhook-timestamp"),
			request.Header.Get("webhook-signature"), body, testNow.Unix()); err != nil {
			http.Error(writer, "unsigned poll", 401)
			return
		}
		var poll map[string]any
		_ = json.Unmarshal(body, &poll)
		mu.Lock()
		polls = append(polls, poll)
		count := len(polls)
		mu.Unlock()
		answer := []byte(`{"commands":[]}`)
		secret := testSecret
		switch count {
		case 1:
			answer = []byte(`{"commands":[{"id":"cmd_p1","command":"ping","args":{"echo":"polled"}}]}`)
		case 3:
			answer, secret = []byte(`{"commands":[{"id":"cmd_evil","command":"ping"}]}`), "whsec_"+base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{3}, 32))
		}
		signature, _ := media.SignWebhook(secret, "msg_1", testNow.Unix(), answer)
		writer.Header().Set("webhook-id", "msg_1")
		writer.Header().Set("webhook-timestamp", strconv.FormatInt(testNow.Unix(), 10))
		writer.Header().Set("webhook-signature", signature)
		_, _ = writer.Write(answer)
	}))
	defer backend.Close()
	control.config.PollURL = backend.URL
	control.config.Secrets = []string{testSecret}
	control.SetSession("msn_1")
	if count, err := control.PollOnce(context.Background()); err != nil || count != 1 || *calls != 1 {
		t.Fatalf("first poll: %d %v", count, err)
	}
	if _, err := control.PollOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	results := polls[1]["results"].([]any)
	if len(results) != 1 || results[0].(map[string]any)["id"] != "cmd_p1" || results[0].(map[string]any)["ok"] != true || polls[1]["session_id"] != "msn_1" {
		t.Fatalf("second poll %+v", polls[1])
	}
	if _, err := control.PollOnce(context.Background()); err == nil || *calls != 1 {
		t.Fatal("an answer signed with another secret was accepted")
	}
}

func TestPlayerCommands(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "song.wav"), EncodeWAV(make([]int16, 100), 48000, 1), 0o644); err != nil {
		t.Fatal(err)
	}
	router := NewRouter()
	player := NewPlayer(NewMixer(48000, 2), "music", InputOptions{Duck: true})
	RegisterPlayer(router, player, PlayerCommandOptions{FileRoot: root, FFmpeg: "/nonexistent/ffmpeg"})
	run := func(name, args string) Result {
		return router.Dispatch(context.Background(), Command{ID: "c-" + name, Name: name, Args: json.RawMessage(args)})
	}
	for _, args := range []string{`{"file":"../../etc/passwd"}`, `{"url":"/etc/passwd"}`, `{}`, `{"url":"https://a","file":"song.wav"}`} {
		if result := run(CommandPlay, args); result.OK {
			t.Fatalf("play %s accepted", args)
		}
	}
	if result := run(CommandVolume, `{"volume":3}`); result.OK || result.Error.Code != "invalid_args" {
		t.Fatalf("volume 3: %+v", result)
	}
	if result := run(CommandVolume, `{"volume":0.5}`); !result.OK || player.State().Volume != 0.5 {
		t.Fatalf("volume: %+v", result)
	}
	if result := run(CommandPause, `{}`); !result.OK || !player.State().Paused {
		t.Fatal("pause")
	}
	if result := run(CommandPause, `{"paused":false}`); !result.OK || player.State().Paused {
		t.Fatal("pause false resumes")
	}
	if result := run(CommandPlay, `{"file":"song.wav","title":"Song"}`); !result.OK {
		t.Fatalf("play file: %+v", result)
	}
	if result := run(CommandSkip, `{}`); !result.OK {
		t.Fatal("skip")
	}
	if result := run(CommandStatus, ``); !result.OK {
		t.Fatal("status")
	}
}

func TestPlayFileOutsideTheFolderIsForbidden(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "music")
	if err := os.MkdirAll(filepath.Join(root, "album"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{filepath.Join(root, "song.wav"), filepath.Join(root, "album", "a.wav"), filepath.Join(base, "x")} {
		if err := os.WriteFile(name, EncodeWAV(make([]int16, 100), 48000, 1), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(filepath.Join(base, "x"), filepath.Join(root, "link.wav")); err != nil {
		t.Fatal(err)
	}
	router := NewRouter()
	player := NewPlayer(NewMixer(48000, 2), "music", InputOptions{Duck: true})
	RegisterPlayer(router, player, PlayerCommandOptions{FileRoot: root, FFmpeg: "/nonexistent/ffmpeg"})
	play := func(file string) Result {
		args, _ := json.Marshal(map[string]string{"file": file})
		return router.Dispatch(context.Background(), Command{ID: "c-" + file, Name: CommandPlay, Args: args})
	}
	for _, file := range []string{"../x", "../../etc/passwd", "album/../../x", filepath.Join(base, "x"), "file://" + filepath.Join(base, "x"), "link.wav", ".", ""} {
		result := play(file)
		if file == "" {
			if result.OK || result.Error.Code != "invalid_args" {
				t.Fatalf("play %q: %+v", file, result)
			}
			continue
		}
		if result.OK || result.Error.Code != "forbidden" || result.Error.Status != http.StatusForbidden {
			t.Fatalf("play %q: %+v, want 403 forbidden", file, result)
		}
	}
	for _, file := range []string{"song.wav", "album/a.wav", "album/../song.wav", filepath.Join(root, "song.wav")} {
		if result := play(file); !result.OK {
			t.Fatalf("play %q refused: %+v", file, result.Error)
		}
	}
}
