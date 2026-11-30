package bot

// Brick control (D-B5): the customer's backend commands the bot over an HTTPS endpoint signed
// like Media API webhooks (Standard Webhooks HMAC, whsec_ secret from the environment), or the
// bot polls the backend when it cannot be reached (NAT). There is no participant-to-participant
// message: apps send commands through their backend.
//
// Push: POST <bot>/commands, body {"id": "cmd_…", "command": "play", "args": {…}} with the
// headers webhook-id (the body's id), webhook-timestamp and webhook-signature. The answer is
// {"id", "ok": true, "result"} (200) or {"id", "ok": false, "error": {"code", "message"}}.
//
// Polling: the bot POSTs {"bot", "session_id", "results": [answers of the previous commands]}
// to the poll URL, signed the same way; the backend answers {"commands": [...]} signed with the
// same secret (or 204 when it has none), and may hold the request up to 25 s.
//
// Commands are deduplicated by id (delivery may repeat): a repeated id gets the first answer.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
	"github.com/Beam-Network/beam-sdk-public/sdks/go/media/participant"
)

// Command names, the same in the Python kit.
const (
	CommandPlay            = "play"
	CommandPause           = "pause"
	CommandResume          = "resume"
	CommandSkip            = "skip"
	CommandVolume          = "volume"
	CommandSay             = "say"
	CommandLeave           = "leave"
	CommandStatus          = "status"
	CommandMuteParticipant = "mute_participant"
	CommandKick            = "kick"
)

// Command is one command from the customer's backend.
type Command struct {
	ID   string          `json:"id"`
	Name string          `json:"command"`
	Args json.RawMessage `json:"args,omitempty"`
}

// Bind decodes the command's arguments into target (strictly: unknown fields are refused).
func (command Command) Bind(target any) error {
	if len(command.Args) == 0 || string(command.Args) == "null" {
		return nil
	}
	decoder := json.NewDecoder(bytes.NewReader(command.Args))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return &CommandError{Code: "invalid_args", Message: err.Error(), Status: http.StatusBadRequest}
	}
	return nil
}

// CommandError is a refused or failed command.
type CommandError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Status  int    `json:"-"`
}

func (err *CommandError) Error() string { return "bot: command " + err.Code + ": " + err.Message }

// Result answers a command.
type Result struct {
	ID     string        `json:"id"`
	OK     bool          `json:"ok"`
	Result any           `json:"result,omitempty"`
	Error  *CommandError `json:"error,omitempty"`
}

func (result Result) status() int {
	if result.OK {
		return http.StatusOK
	}
	if result.Error.Status != 0 {
		return result.Error.Status
	}
	return http.StatusUnprocessableEntity
}

// CommandHandler runs a command and returns its result (JSON-encodable) or an error.
type CommandHandler func(ctx context.Context, command Command) (any, error)

// Router dispatches commands by name.
type Router struct {
	mu       sync.RWMutex
	handlers map[string]CommandHandler
}

// NewRouter returns an empty router.
func NewRouter() *Router { return &Router{handlers: map[string]CommandHandler{}} }

// Handle registers a command (built-in names or custom ones).
func (router *Router) Handle(name string, handler CommandHandler) {
	router.mu.Lock()
	router.handlers[name] = handler
	router.mu.Unlock()
}

// Names lists the registered commands.
func (router *Router) Names() []string {
	router.mu.RLock()
	defer router.mu.RUnlock()
	names := make([]string, 0, len(router.handlers))
	for name := range router.handlers {
		names = append(names, name)
	}
	return names
}

// Dispatch runs a command.
func (router *Router) Dispatch(ctx context.Context, command Command) Result {
	router.mu.RLock()
	handler, ok := router.handlers[command.Name]
	router.mu.RUnlock()
	if !ok {
		return Result{ID: command.ID, Error: &CommandError{Code: "unknown_command", Message: command.Name, Status: http.StatusNotFound}}
	}
	value, err := handler(ctx, command)
	if err != nil {
		var commandErr *CommandError
		if !errors.As(err, &commandErr) {
			commandErr = &CommandError{Code: "command_failed", Message: err.Error()}
			switch {
			case participant.IsForbidden(err):
				commandErr.Code, commandErr.Status = "forbidden", http.StatusForbidden
			case errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
				commandErr.Code, commandErr.Status = "canceled", http.StatusServiceUnavailable
			}
		}
		return Result{ID: command.ID, Error: commandErr}
	}
	return Result{ID: command.ID, OK: true, Result: value}
}

// ---- control endpoint and polling ----

// ControlConfig configures Control.
type ControlConfig struct {
	// Secrets are the whsec_ secrets accepted (several during a rotation); the first signs
	// the bot's poll requests. Required.
	Secrets []string
	// Addr serves POST /commands (empty: no endpoint). TLSCert and TLSKey serve HTTPS; without
	// them the endpoint is plain HTTP for a TLS-terminating proxy in front.
	Addr, TLSCert, TLSKey string
	// PollURL enables polling mode; PollInterval is the pause between empty polls (default 2 s).
	PollURL      string
	PollInterval time.Duration
	// Bot is the bot's name in poll requests.
	Bot        string
	HTTPClient *http.Client
	// Now is the clock (tests).
	Now func() time.Time
}

// ControlFromSettings reads the secret BEAM_BOT_CONTROL_SECRET (space or comma separated),
// BEAM_BOT_CONTROL_ADDR, BEAM_BOT_CONTROL_TLS_CERT, BEAM_BOT_CONTROL_TLS_KEY,
// BEAM_BOT_CONTROL_POLL_URL, BEAM_BOT_CONTROL_POLL_SECONDS and BEAM_BOT_IDENTITY.
func ControlFromSettings(settings Settings) ControlConfig {
	return ControlConfig{Secrets: strings.FieldsFunc(settings.Secret("BEAM_BOT_CONTROL_SECRET"), func(r rune) bool { return r == ' ' || r == ',' }),
		Addr: settings.Get("BEAM_BOT_CONTROL_ADDR", ""), TLSCert: settings.Get("BEAM_BOT_CONTROL_TLS_CERT", ""),
		TLSKey: settings.Get("BEAM_BOT_CONTROL_TLS_KEY", ""), PollURL: settings.Get("BEAM_BOT_CONTROL_POLL_URL", ""),
		PollInterval: settings.Seconds("BEAM_BOT_CONTROL_POLL_SECONDS", 2*time.Second), Bot: settings.Get("BEAM_BOT_IDENTITY", "bot")}
}

// Control receives signed commands and runs them with a Router.
type Control struct {
	Router *Router
	config ControlConfig

	mu      sync.Mutex
	seen    map[string]*seenResult
	pending []Result // poll mode: answers sent with the next poll
	session string
}

type seenResult struct {
	result *Result
	done   chan struct{}
	at     time.Time
}

// dedupWindow keeps answered ids at least as long as a signature is valid.
const dedupWindow = 10 * time.Minute

// ErrNoControlSecret refuses an unsigned control channel.
var ErrNoControlSecret = errors.New("bot: control needs a whsec_ secret (BEAM_BOT_CONTROL_SECRET)")

// NewControl returns a Control with a router (NewRouter when nil).
func NewControl(config ControlConfig, router *Router) (*Control, error) {
	if len(config.Secrets) == 0 {
		return nil, ErrNoControlSecret
	}
	if router == nil {
		router = NewRouter()
	}
	if config.PollInterval <= 0 {
		config.PollInterval = 2 * time.Second
	}
	if config.Now == nil {
		config.Now = time.Now
	}
	return &Control{Router: router, config: config, seen: map[string]*seenResult{}}, nil
}

// Verify checks the Standard Webhooks headers of a signed body.
func (control *Control) Verify(header http.Header, body []byte) error {
	id, timestamp, signature := header.Get("webhook-id"), header.Get("webhook-timestamp"), header.Get("webhook-signature")
	if id == "" || timestamp == "" || signature == "" {
		return media.ErrWebhookHeaders
	}
	var failure error
	for _, secret := range control.config.Secrets {
		err := media.VerifyWebhookSignature(secret, id, timestamp, signature, body, control.config.Now().Unix())
		if err == nil {
			return nil
		}
		if errors.Is(err, media.ErrWebhookTimestamp) {
			return err
		}
		failure = err
	}
	return failure
}

// run dispatches a command once per id: a repeated id waits for and gets the first answer.
func (control *Control) run(ctx context.Context, command Command) Result {
	now := control.config.Now()
	control.mu.Lock()
	for id, entry := range control.seen {
		if now.Sub(entry.at) > dedupWindow {
			delete(control.seen, id)
		}
	}
	if entry, ok := control.seen[command.ID]; ok {
		control.mu.Unlock()
		select {
		case <-entry.done:
			return *entry.result
		case <-ctx.Done():
			return Result{ID: command.ID, Error: &CommandError{Code: "in_progress", Message: "the command is still running",
				Status: http.StatusConflict}}
		}
	}
	entry := &seenResult{at: now, done: make(chan struct{}), result: &Result{}}
	control.seen[command.ID] = entry
	control.mu.Unlock()
	result := control.Router.Dispatch(ctx, command)
	*entry.result = result
	if !result.OK && (ctx.Err() != nil || result.Error.Code == "canceled") {
		// Interrupted, not answered: a retry of this id runs the command again.
		control.mu.Lock()
		if control.seen[command.ID] == entry {
			delete(control.seen, command.ID)
		}
		control.mu.Unlock()
	}
	close(entry.done)
	return result
}

func validCommand(command Command) error {
	if command.ID == "" || len(command.ID) > 128 || command.Name == "" {
		return errors.New("a command has an id (1–128 characters) and a command name")
	}
	return nil
}

// Handler serves POST /commands.
func (control *Control) Handler() http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		answer := func(status int, result Result) {
			writer.Header().Set("Content-Type", "application/json")
			writer.WriteHeader(status)
			_ = json.NewEncoder(writer).Encode(result)
		}
		if request.Method != http.MethodPost {
			answer(http.StatusMethodNotAllowed, Result{Error: &CommandError{Code: "method_not_allowed", Message: "POST only"}})
			return
		}
		body, err := io.ReadAll(io.LimitReader(request.Body, 1<<20))
		if err != nil {
			answer(http.StatusBadRequest, Result{Error: &CommandError{Code: "invalid_command", Message: "cannot read the body"}})
			return
		}
		if err := control.Verify(request.Header, body); err != nil {
			answer(http.StatusUnauthorized, Result{Error: &CommandError{Code: "signature_invalid", Message: err.Error()}})
			return
		}
		var command Command
		if err := json.Unmarshal(body, &command); err != nil || validCommand(command) != nil {
			answer(http.StatusBadRequest, Result{Error: &CommandError{Code: "invalid_command", Message: "body is {id, command, args}"}})
			return
		}
		if command.ID != request.Header.Get("webhook-id") {
			answer(http.StatusBadRequest, Result{ID: command.ID, Error: &CommandError{Code: "invalid_command", Message: "the body id is not the webhook-id header"}})
			return
		}
		result := control.run(request.Context(), command)
		answer(result.status(), result)
	})
}

// Listen binds the command endpoint's address (Start does it before returning, so a busy or
// invalid address fails loudly).
func (control *Control) Listen() (net.Listener, error) {
	listener, err := net.Listen("tcp", control.config.Addr)
	if err != nil {
		return nil, fmt.Errorf("bot: control endpoint %s: %w", control.config.Addr, err)
	}
	return listener, nil
}

// Serve runs the command endpoint on listener until ctx ends.
func (control *Control) Serve(ctx context.Context, listener net.Listener) error {
	mux := http.NewServeMux()
	mux.Handle("/commands", control.Handler())
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 30 * time.Second,
		WriteTimeout: 60 * time.Second, IdleTimeout: 2 * time.Minute}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
	}()
	var err error
	if control.config.TLSCert != "" && control.config.TLSKey != "" {
		err = server.ServeTLS(listener, control.config.TLSCert, control.config.TLSKey)
	} else {
		err = server.Serve(listener)
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// SetSession names the session in poll requests.
func (control *Control) SetSession(sessionID string) {
	control.mu.Lock()
	control.session = sessionID
	control.mu.Unlock()
}

// PollOnce sends the pending answers and runs the commands the backend returns; it reports
// how many commands it ran.
func (control *Control) PollOnce(ctx context.Context) (int, error) {
	control.mu.Lock()
	results := control.pending
	control.pending = nil
	session := control.session
	control.mu.Unlock()
	if results == nil {
		results = []Result{}
	}
	body, err := json.Marshal(map[string]any{"bot": control.config.Bot, "session_id": session, "results": results})
	if err != nil {
		return 0, err
	}
	requeue := func() {
		control.mu.Lock()
		control.pending = append(results, control.pending...)
		control.mu.Unlock()
	}
	header, err := SignedHeaders(control.config.Secrets[0], NewEventID("poll_"), control.config.Now().Unix(), body)
	if err != nil {
		return 0, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, control.config.PollURL, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	request.Header = header
	client := control.config.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 35 * time.Second}
	}
	response, err := client.Do(request)
	if err != nil {
		requeue()
		return 0, err
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusNoContent {
		return 0, nil
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil || response.StatusCode/100 != 2 {
		requeue()
		return 0, fmt.Errorf("bot: poll answered %d", response.StatusCode)
	}
	if err := control.Verify(response.Header, data); err != nil {
		return 0, fmt.Errorf("bot: poll answer refused: %w", err)
	}
	var answer struct {
		Commands []Command `json:"commands"`
	}
	if err := json.Unmarshal(data, &answer); err != nil {
		return 0, fmt.Errorf("bot: poll answer: %w", err)
	}
	for _, command := range answer.Commands {
		var result Result
		if err := validCommand(command); err != nil {
			result = Result{ID: command.ID, Error: &CommandError{Code: "invalid_command", Message: err.Error()}}
		} else {
			result = control.run(ctx, command)
		}
		control.mu.Lock()
		control.pending = append(control.pending, result)
		control.mu.Unlock()
	}
	return len(answer.Commands), nil
}

// Poll polls until ctx ends: at once again after commands, after PollInterval otherwise, and
// backing off up to 30 s on errors.
func (control *Control) Poll(ctx context.Context, log func(msg string, args ...any)) {
	backoff := control.config.PollInterval
	for ctx.Err() == nil {
		count, err := control.PollOnce(ctx)
		wait := control.config.PollInterval
		switch {
		case err != nil:
			if log != nil && ctx.Err() == nil {
				log("bot: control poll failed", "error", err)
			}
			backoff = min(backoff*2, 30*time.Second)
			wait = backoff
		case count > 0:
			backoff, wait = control.config.PollInterval, 0
		default:
			backoff = control.config.PollInterval
		}
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
	}
}

// Start serves the endpoint and/or polls (as configured) while the bot runs.
func (control *Control) Start(bot *Bot) error {
	if control.config.Addr == "" && control.config.PollURL == "" {
		return errors.New("bot: control needs BEAM_BOT_CONTROL_ADDR or BEAM_BOT_CONTROL_POLL_URL")
	}
	if (control.config.TLSCert == "") != (control.config.TLSKey == "") {
		return errors.New("bot: set both BEAM_BOT_CONTROL_TLS_CERT and BEAM_BOT_CONTROL_TLS_KEY")
	}
	var listener net.Listener
	if control.config.Addr != "" {
		var err error
		if listener, err = control.Listen(); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		select {
		case <-bot.Done():
		case <-bot.leave:
		}
		cancel()
	}()
	if p := bot.Participant(); p != nil {
		control.SetSession(p.Join().SessionID)
	}
	if listener != nil {
		go func() {
			if err := control.Serve(ctx, listener); err != nil {
				bot.log.Error("bot: control endpoint failed", "addr", control.config.Addr, "error", err)
			}
		}()
		if control.config.TLSCert == "" {
			bot.log.Warn("bot: control endpoint without TLS: put a TLS-terminating proxy in front", "addr", control.config.Addr)
		}
	}
	if control.config.PollURL != "" {
		go control.Poll(ctx, bot.log.Warn)
	}
	return nil
}

// ---- built-in commands ----

// PlayerCommandOptions limit what play may open.
type PlayerCommandOptions struct {
	// FFmpeg is the ffmpeg binary.
	FFmpeg string
	// FileRoot allows play {"file"} below this directory (empty: no files).
	FileRoot string
	// Hosts checks play {"url"} (server-side request forgery; see sources.go).
	Hosts HostPolicy
}

type playArgs struct {
	URL   string `json:"url,omitempty"`
	File  string `json:"file,omitempty"`
	Title string `json:"title,omitempty"`
	// Now replaces the current item instead of queueing.
	Now  bool    `json:"now,omitempty"`
	Seek float64 `json:"seek_seconds,omitempty"`
}

// RegisterPlayer adds play, pause, resume, skip, volume and status for a player.
//
//	play   {"url": "https://…/song.mp3" | "https://…/live.m3u8" | "rtmp://…", "title"?, "now"?, "seek_seconds"?}
//	       or {"file": "<path below FileRoot>"}
//	pause  {"paused"?: true}   resume {}   skip {}   volume {"volume": 0–2}   status {}
func RegisterPlayer(router *Router, player *Player, options PlayerCommandOptions) {
	router.Handle(CommandPlay, func(ctx context.Context, command Command) (any, error) {
		var args playArgs
		if err := command.Bind(&args); err != nil {
			return nil, err
		}
		source := MediaSource{FFmpeg: options.FFmpeg, Title: args.Title, Seek: time.Duration(args.Seek * float64(time.Second))}
		switch {
		case args.URL != "" && args.File == "":
			if !remoteURL(args.URL) {
				return nil, &CommandError{Code: "invalid_args", Message: "url is http(s), HLS or rtmp(s)", Status: http.StatusBadRequest}
			}
			if err := options.Hosts.Check(ctx, args.URL); err != nil {
				return nil, &CommandError{Code: "forbidden", Message: err.Error(), Status: http.StatusForbidden}
			}
			source.Input = args.URL
		case args.File != "" && args.URL == "":
			path, err := fileBelow(options.FileRoot, args.File)
			if err != nil {
				return nil, err
			}
			source.Input, source.Kind = path, SourceFile
		default:
			return nil, &CommandError{Code: "invalid_args", Message: "play takes url or file", Status: http.StatusBadRequest}
		}
		item := MediaItem(command.ID, source)
		if args.Now {
			player.PlayNow(item)
		} else {
			player.Enqueue(item)
		}
		return playerStatus(player), nil
	})
	router.Handle(CommandPause, func(_ context.Context, command Command) (any, error) {
		args := struct {
			Paused *bool `json:"paused,omitempty"`
		}{}
		if err := command.Bind(&args); err != nil {
			return nil, err
		}
		if args.Paused != nil && !*args.Paused {
			player.Resume()
		} else {
			player.Pause()
		}
		return playerStatus(player), nil
	})
	router.Handle(CommandResume, func(context.Context, Command) (any, error) {
		player.Resume()
		return playerStatus(player), nil
	})
	router.Handle(CommandSkip, func(context.Context, Command) (any, error) {
		player.Skip()
		return playerStatus(player), nil
	})
	router.Handle(CommandVolume, func(_ context.Context, command Command) (any, error) {
		args := struct {
			Volume *float64 `json:"volume"`
		}{}
		if err := command.Bind(&args); err != nil {
			return nil, err
		}
		if args.Volume == nil || *args.Volume < 0 || *args.Volume > 2 {
			return nil, &CommandError{Code: "invalid_args", Message: "volume is 0 to 2 (1 unchanged)", Status: http.StatusBadRequest}
		}
		player.SetVolume(*args.Volume)
		return playerStatus(player), nil
	})
	router.Handle(CommandStatus, func(context.Context, Command) (any, error) { return playerStatus(player), nil })
}

// remoteURL accepts only the schemes play may open: http, https (HLS for .m3u8), rtmp, rtmps.
func remoteURL(input string) bool {
	parsed, err := url.Parse(input)
	if err != nil || parsed.Host == "" {
		return false
	}
	switch strings.ToLower(parsed.Scheme) {
	case "http", "https", "rtmp", "rtmps":
		return true
	}
	return false
}

// fileBelow resolves the file of play {"file"} like the Python kit: name is relative to root
// (or absolute inside it, or a file:// URL); the result, symlinks resolved, must lie below root.
// A name leaving the folder ("../x", an absolute path elsewhere, a symlink out) or naming the
// folder itself is 403 forbidden, never rewritten into the folder.
func fileBelow(root, name string) (string, error) {
	if root == "" {
		return "", &CommandError{Code: "forbidden", Message: "files are not allowed", Status: http.StatusForbidden}
	}
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}
	if realRoot, err := filepath.EvalSymlinks(absRoot); err == nil {
		absRoot = realRoot
	}
	name = strings.TrimPrefix(name, "file://")
	path := name
	if !filepath.IsAbs(path) {
		path = filepath.Join(absRoot, path)
	}
	path = filepath.Clean(path)
	if resolved, err := filepath.EvalSymlinks(path); err == nil {
		path = resolved
	}
	if rel, err := filepath.Rel(absRoot, path); err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", &CommandError{Code: "forbidden", Message: "the file is outside the allowed folder", Status: http.StatusForbidden}
	}
	return path, nil
}

// playerStatus is the answer of player commands.
func playerStatus(player *Player) map[string]any {
	state := player.State()
	queue := make([]map[string]string, 0, len(state.Queue))
	for _, item := range state.Queue {
		queue = append(queue, map[string]string{"id": item.ID, "title": item.Title})
	}
	status := map[string]any{"paused": state.Paused, "volume": state.Volume, "queue": queue, "current": nil}
	if state.Current != nil {
		status["current"] = map[string]string{"id": state.Current.ID, "title": state.Current.Title}
	}
	return status
}

// RegisterSay adds say {"text"}: the TTS speaks it on the bot's voice (ducking music).
func RegisterSay(router *Router, out *AudioOut, tts *TTS) {
	router.Handle(CommandSay, func(_ context.Context, command Command) (any, error) {
		args := struct {
			Text string `json:"text"`
		}{}
		if err := command.Bind(&args); err != nil {
			return nil, err
		}
		if strings.TrimSpace(args.Text) == "" || utf8.RuneCountInString(args.Text) > 4000 {
			return nil, &CommandError{Code: "invalid_args", Message: "text is 1–4000 characters", Status: http.StatusBadRequest}
		}
		out.Voice().Enqueue(tts.SpeechItem(command.ID, args.Text))
		return map[string]any{"queued": true}, nil
	})
}

// RegisterLeave adds leave {}: the bot stops gracefully.
func RegisterLeave(router *Router, bot *Bot) {
	router.Handle(CommandLeave, func(context.Context, Command) (any, error) {
		go func() {
			time.Sleep(100 * time.Millisecond) // let the answer go out first
			bot.Leave(LeaveCommand)
		}()
		return map[string]any{"leaving": true}, nil
	})
}

// ---- moderation ----

// Moderation mutes and kicks participants; the bot's token needs the admin role.
type Moderation struct{ Bot *Bot }

// ErrNotAdmin is returned when the bot's token is not admin.
var ErrNotAdmin = &CommandError{Code: "forbidden", Message: "moderation needs an admin token", Status: http.StatusForbidden}

func (moderation Moderation) target(who string) (*participant.Participant, string, error) {
	p := moderation.Bot.Participant()
	if p == nil {
		return nil, "", errors.New("bot: not joined")
	}
	if !media.RoleIncludes(p.Join().Role, media.RoleAdmin) {
		return nil, "", ErrNotAdmin
	}
	if strings.HasPrefix(who, "p_") {
		return p, who, nil
	}
	member, ok := p.ParticipantByIdentity(who)
	if !ok {
		return nil, "", &CommandError{Code: "not_found", Message: "no participant " + who, Status: http.StatusNotFound}
	}
	return p, member.ParticipantID, nil
}

// Mute mutes a participant's track (trackID nil: all its tracks); who is a participant id or
// an identity.
func (moderation Moderation) Mute(ctx context.Context, who string, trackID *string) error {
	p, id, err := moderation.target(who)
	if err != nil {
		return err
	}
	return p.MuteParticipant(ctx, id, trackID)
}

// Kick removes a participant; Core denies its identity until its token expires.
func (moderation Moderation) Kick(ctx context.Context, who string, reason *string) error {
	p, id, err := moderation.target(who)
	if err != nil {
		return err
	}
	return p.Kick(ctx, id, reason)
}

// RegisterModeration adds mute_participant {"participant": id or identity, "track_id"?} and
// kick {"participant", "reason"?}.
func RegisterModeration(router *Router, bot *Bot) {
	moderation := Moderation{Bot: bot}
	router.Handle(CommandMuteParticipant, func(ctx context.Context, command Command) (any, error) {
		args := struct {
			Participant string  `json:"participant"`
			TrackID     *string `json:"track_id,omitempty"`
		}{}
		if err := command.Bind(&args); err != nil {
			return nil, err
		}
		return map[string]any{"muted": true}, moderation.Mute(ctx, args.Participant, args.TrackID)
	})
	router.Handle(CommandKick, func(ctx context.Context, command Command) (any, error) {
		args := struct {
			Participant string  `json:"participant"`
			Reason      *string `json:"reason,omitempty"`
		}{}
		if err := command.Bind(&args); err != nil {
			return nil, err
		}
		return map[string]any{"kicked": true}, moderation.Kick(ctx, args.Participant, args.Reason)
	})
}
