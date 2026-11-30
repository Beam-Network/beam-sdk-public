package bot

// Brick runtime: settings, token sources, key provider, Bot lifecycle, health endpoint, logs.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
	"github.com/Beam-Network/beam-sdk-public/sdks/go/media/participant"
)

// ---- settings ----

// BaseSettings maps the kit's environment variables to their Beam action config keys
// (camelCase). Bots add their own with LoadSettings.
var BaseSettings = map[string]string{
	"BEAM_MEDIA_DIRECTORY_URL":      "directoryUrl",
	"BEAM_MEDIA_TOKEN":              "token",
	"BEAM_BOT_TOKEN_URL":            "tokenUrl",
	"BEAM_MEDIA_PROJECT_ID":         "projectId",
	"BEAM_MEDIA_KEY_ID":             "keyId",
	"BEAM_MEDIA_SESSION_ID":         "sessionId",
	"BEAM_MEDIA_TOKEN_AUDIENCE":     "audience",
	"BEAM_BOT_IDENTITY":             "identity",
	"BEAM_BOT_NAME":                 "name",
	"BEAM_BOT_ROLE":                 "role",
	"BEAM_BOT_KIND":                 "kind",
	"BEAM_MEDIA_KEY_URL":            "keyUrl",
	"BEAM_BOT_LISTEN":               "listen",
	"BEAM_BOT_MAX_SECONDS":          "maxSeconds",
	"BEAM_BOT_ALONE_SECONDS":        "aloneSeconds",
	"BEAM_BOT_HEALTH_ADDR":          "healthAddr",
	"BEAM_BOT_LOG_FORMAT":           "logFormat",
	"BEAM_BOT_LOG_LEVEL":            "logLevel",
	"BEAM_BOT_CONTROL_ADDR":         "controlAddr",
	"BEAM_BOT_CONTROL_TLS_CERT":     "controlTlsCert",
	"BEAM_BOT_CONTROL_TLS_KEY":      "controlTlsKey",
	"BEAM_BOT_CONTROL_POLL_URL":     "controlPollUrl",
	"BEAM_BOT_CONTROL_POLL_SECONDS": "controlPollSeconds",
	"BEAM_BOT_DELIVERY_URL":         "deliveryUrl",
	"BEAM_BOT_LANGUAGE":             "language",
	"BEAM_BOT_STT_URL":              "sttUrl",
	"BEAM_BOT_STT_MODEL":            "sttModel",
	"BEAM_BOT_LLM_URL":              "llmUrl",
	"BEAM_INFERENCE_URL":            "inferenceUrl",
	"BEAM_BOT_LLM_MODEL":            "llmModel",
	"BEAM_BOT_PROMPT":               "prompt",
	"BEAM_BOT_TTS_URL":              "ttsUrl",
	"BEAM_BOT_TTS_MODEL":            "ttsModel",
	"BEAM_BOT_TTS_VOICE":            "ttsVoice",
	"BEAM_BOT_FFMPEG":               "ffmpeg",
	"BEAM_BOT_SOURCE_ALLOW_HOSTS":   "sourceAllowHosts",
	"BEAM_BOT_SOURCE_DENY_HOSTS":    "sourceDenyHosts",
	"BEAM_BOT_SOURCE_ALLOW_PRIVATE": "sourceAllowPrivate",
}

// BaseSecrets are read from the environment or the action request's secrets, never from config.
var BaseSecrets = []string{
	"BEAM_MEDIA_SIGNING_KEY", "BEAM_BOT_TOKEN_URL_AUTH", "BEAM_BOT_CONTROL_SECRET", "BEAM_BOT_DELIVERY_SECRET",
	"BEAM_BOT_STT_API_KEY", "BEAM_BOT_LLM_API_KEY", "BEAM_BOT_TTS_API_KEY", "BEAM_INFERENCE_API_KEY",
	"BEAM_MEDIA_SEAL_KEY",
}

// Settings are a bot's configuration: plain values by environment variable name, and secrets.
type Settings struct {
	values  map[string]string
	secrets map[string]string
}

// LoadSettings reads BaseSettings and extra (environment variable to action config key) from
// the environment, then the config of a Beam action request over them; BaseSecrets and
// extraSecrets come from the environment or the request's secrets. request may be nil.
func LoadSettings(request map[string]any, extra map[string]string, extraSecrets ...string) Settings {
	keys := map[string]string{}
	for env, key := range BaseSettings {
		keys[env] = key
	}
	for env, key := range extra {
		keys[env] = key
	}
	settings := Settings{values: map[string]string{}, secrets: map[string]string{}}
	for env := range keys {
		if value := os.Getenv(env); value != "" {
			settings.values[env] = value
		}
	}
	secretNames := append(append([]string{}, BaseSecrets...), extraSecrets...)
	for _, env := range secretNames {
		if value := os.Getenv(env); value != "" {
			settings.secrets[env] = value
		}
	}
	if config, ok := request["config"].(map[string]any); ok {
		for env, key := range keys {
			if value, ok := config[key]; ok && value != nil && fmt.Sprint(value) != "" {
				settings.values[env] = fmt.Sprint(value)
			}
		}
	}
	if secrets, ok := request["secrets"].(map[string]any); ok {
		for _, env := range secretNames {
			if value, ok := secrets[env].(string); ok && value != "" {
				settings.secrets[env] = value
			}
		}
	}
	return settings
}

// Get returns a setting or fallback.
func (settings Settings) Get(name, fallback string) string {
	if value := settings.values[name]; value != "" {
		return value
	}
	return fallback
}

// Set overrides a setting (for example an output directory chosen by the action adapter).
func (settings Settings) Set(name, value string) {
	if settings.values != nil {
		settings.values[name] = value
	}
}

// Secret returns a secret or "".
func (settings Settings) Secret(name string) string { return settings.secrets[name] }

// Require returns a setting or an error naming it.
func (settings Settings) Require(name string) (string, error) {
	if value := settings.Get(name, ""); value != "" {
		return value, nil
	}
	return "", fmt.Errorf("bot: missing setting %s", name)
}

// Float returns a numeric setting or fallback.
func (settings Settings) Float(name string, fallback float64) float64 {
	if value, err := strconv.ParseFloat(settings.Get(name, ""), 64); err == nil {
		return value
	}
	return fallback
}

// Seconds returns a setting given in seconds as a duration, or fallback.
func (settings Settings) Seconds(name string, fallback time.Duration) time.Duration {
	if value, err := strconv.ParseFloat(settings.Get(name, ""), 64); err == nil && value >= 0 {
		return time.Duration(value * float64(time.Second))
	}
	return fallback
}

// List returns a comma-separated setting, trimmed, without empty items.
func (settings Settings) List(name string) []string {
	var out []string
	for _, item := range strings.Split(settings.Get(name, ""), ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	return out
}

// ActionWorkspace is where a Beam action finds request.json and writes outputs and result.json.
const ActionWorkspace = "/workspace"

// ReadActionRequest reads <workspace>/request.json; ok is false when the bot does not run as
// a Beam action.
func ReadActionRequest(workspace string) (request map[string]any, ok bool, err error) {
	data, err := os.ReadFile(workspace + "/request.json")
	if err != nil {
		return nil, false, nil
	}
	if err := json.Unmarshal(data, &request); err != nil {
		return nil, true, err
	}
	return request, true, nil
}

// NewLogger returns a structured logger on stderr: format json (default) or text, level debug,
// info (default), warn or error (BEAM_BOT_LOG_FORMAT, BEAM_BOT_LOG_LEVEL).
func NewLogger(format, level string) *slog.Logger {
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(level)); err != nil {
		lvl = slog.LevelInfo
	}
	options := &slog.HandlerOptions{Level: lvl}
	if format == "text" {
		return slog.New(slog.NewTextHandler(os.Stderr, options))
	}
	return slog.New(slog.NewJSONHandler(os.Stderr, options))
}

// ---- token sources ----

// TokenConfig chooses how the bot gets its media token: a static token, the customer's token
// URL, or the project signing key (the kit then mints its own token with kind bot, S63).
type TokenConfig struct {
	Static string
	// URL answers POST {"identity", "name", "kind": "bot"} with {"token"};
	// URLAuthorization is its Authorization header value.
	URL, URLAuthorization string
	// SigningKey (hex seed, base64url seed or PKCS #8 PEM) with ProjectID, KeyID and SessionID.
	SigningKey                  string
	ProjectID, KeyID, SessionID string
	Audience                    string
	Identity, Name, Role        string
	// Kind is the participant kind the kit asks for (S63): bot (default) or human, for
	// deployments whose nodes predate S63 and refuse the kind claim. It is minted as the token
	// claim kind (only for bot: human is the absent claim) and sent to the token URL.
	Kind       string
	TTL        time.Duration
	HTTPClient *http.Client
}

// botKind returns the configured kind (default bot) or an error.
func (config TokenConfig) botKind() (string, error) {
	switch config.Kind {
	case "", media.KindBot:
		return media.KindBot, nil
	case media.KindHuman:
		return media.KindHuman, nil
	}
	return "", fmt.Errorf("bot: BEAM_BOT_KIND is bot or human, not %q", config.Kind)
}

// TokenConfigFromSettings reads BEAM_MEDIA_TOKEN, BEAM_BOT_TOKEN_URL (+ secret
// BEAM_BOT_TOKEN_URL_AUTH), or secret BEAM_MEDIA_SIGNING_KEY with BEAM_MEDIA_PROJECT_ID,
// BEAM_MEDIA_KEY_ID, BEAM_MEDIA_SESSION_ID, BEAM_MEDIA_TOKEN_AUDIENCE, BEAM_BOT_KIND (bot or
// human, default bot), and BEAM_BOT_IDENTITY,
// BEAM_BOT_NAME, BEAM_BOT_ROLE.
func TokenConfigFromSettings(settings Settings) TokenConfig {
	return TokenConfig{
		Static: settings.Get("BEAM_MEDIA_TOKEN", ""),
		URL:    settings.Get("BEAM_BOT_TOKEN_URL", ""), URLAuthorization: settings.Secret("BEAM_BOT_TOKEN_URL_AUTH"),
		SigningKey: settings.Secret("BEAM_MEDIA_SIGNING_KEY"),
		ProjectID:  settings.Get("BEAM_MEDIA_PROJECT_ID", ""), KeyID: settings.Get("BEAM_MEDIA_KEY_ID", ""),
		SessionID: settings.Get("BEAM_MEDIA_SESSION_ID", ""), Audience: settings.Get("BEAM_MEDIA_TOKEN_AUDIENCE", ""),
		Identity: settings.Get("BEAM_BOT_IDENTITY", "bot"), Name: settings.Get("BEAM_BOT_NAME", ""),
		Role: settings.Get("BEAM_BOT_ROLE", media.RolePublish), Kind: settings.Get("BEAM_BOT_KIND", media.KindBot),
	}
}

// NewTokenSource returns the token source of config and the kind of its tokens (Kind when the
// kit mints them, else the kind claim of the static token, or "" until a token URL answered). Minted and
// fetched tokens are cached until a fifth of their lifetime is left: the participant asks for
// a token on every reconnect and publication.
func NewTokenSource(config TokenConfig) (participant.TokenSource, string, error) {
	client := config.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 20 * time.Second}
	}
	kind, err := config.botKind()
	if err != nil {
		return nil, "", err
	}
	switch {
	case config.Static != "":
		return participant.StaticToken(config.Static), TokenKind(config.Static), nil
	case config.URL != "":
		body, _ := json.Marshal(map[string]string{"identity": config.Identity, "name": config.Name, "kind": kind})
		return cachedToken(func(ctx context.Context) (string, error) {
			return fetchToken(ctx, client, config.URL, config.URLAuthorization, body)
		}), "", nil
	case config.SigningKey != "":
		key, err := media.ParseSigningKey(config.SigningKey)
		if err != nil {
			return nil, "", err
		}
		signer, err := media.NewSigner(media.SignerOptions{ProjectID: config.ProjectID, KeyID: config.KeyID, PrivateKey: key,
			Audience: config.Audience})
		if err != nil {
			return nil, "", err
		}
		if config.SessionID == "" {
			return nil, "", errors.New("bot: minting a token needs BEAM_MEDIA_SESSION_ID")
		}
		options := media.MintOptions{Session: config.SessionID, Role: config.Role, Identity: config.Identity, TTL: config.TTL}
		if config.Name != "" {
			options.Name = &config.Name
		}
		if kind == media.KindBot {
			options.Kind = &kind // writers omit kind for a human (S63)
		}
		return cachedToken(func(context.Context) (string, error) {
			token, _, err := signer.Mint(options)
			return token, err
		}), kind, nil
	}
	return nil, "", errors.New("bot: set BEAM_MEDIA_TOKEN, BEAM_BOT_TOKEN_URL or BEAM_MEDIA_SIGNING_KEY")
}

func fetchToken(ctx context.Context, client *http.Client, url, authorization string, body []byte) (string, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(string(body)))
	if err != nil {
		return "", err
	}
	request.Header.Set("Content-Type", "application/json")
	if authorization != "" {
		request.Header.Set("Authorization", authorization)
	}
	response, err := client.Do(request)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	var answer struct {
		Token string `json:"token"`
	}
	if err := json.NewDecoder(response.Body).Decode(&answer); err != nil || answer.Token == "" || response.StatusCode/100 != 2 {
		return "", fmt.Errorf("bot: the token URL answered %d without a token", response.StatusCode)
	}
	return answer.Token, nil
}

// cachedToken reuses a token until a fifth of its lifetime (at least 30 s) is left.
func cachedToken(fetch participant.TokenSource) participant.TokenSource {
	var mu sync.Mutex
	var token string
	var refreshAt time.Time
	return func(ctx context.Context) (string, error) {
		mu.Lock()
		defer mu.Unlock()
		if token != "" && time.Now().Before(refreshAt) {
			return token, nil
		}
		fresh, err := fetch(ctx)
		if err != nil {
			return "", err
		}
		token, refreshAt = fresh, refreshTime(fresh, time.Now())
		return token, nil
	}
}

func refreshTime(token string, now time.Time) time.Time {
	claims := tokenPayload(token)
	iat, _ := claims["iat"].(float64)
	exp, _ := claims["exp"].(float64)
	if exp <= iat {
		return now // unknown lifetime: fetch every time
	}
	margin := time.Duration((exp-iat)/5) * time.Second
	margin = max(margin, 30*time.Second)
	return time.Unix(int64(exp), 0).Add(-margin)
}

// tokenPayload decodes a token's claims without verifying it (diagnostics only).
func tokenPayload(token string) map[string]any {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return nil
	}
	data, err := media.DecodeB64URL(parts[1])
	if err != nil {
		return nil
	}
	var claims map[string]any
	_ = json.Unmarshal(data, &claims)
	return claims
}

// ---- lifecycle ----

// Leave reasons of a Bot.
const (
	LeaveCommand      = "command"
	LeaveAlone        = "alone"
	LeaveMaxDuration  = "max_duration"
	LeaveSignal       = "signal"
	LeaveDisconnected = "disconnected"
)

// Bot states reported by the health endpoint.
const (
	StateStarting = "starting"
	StateReady    = "ready"
	StateLeaving  = "leaving"
	StateStopped  = "stopped"
)

// Codecs are the raw media codecs (participant.Codecs): the optional cgo packages
// .../participant/codec/opus and .../participant/codec/vp8.
type Codecs = participant.Codecs

// Config configures a Bot.
type Config struct {
	DirectoryURL string
	Token        participant.TokenSource
	// TokenKind is the kind claim of the bot's tokens (NewTokenSource returns it; Start reads it
	// from the first token when empty).
	TokenKind   string
	KeyProvider participant.KeyProvider
	Codecs      participant.Codecs
	// Listen is whom the bot receives (audio_in); the zero value receives nothing.
	Listen Listen
	// AudioSlots and VideoSlots override the receive slots (default: SlotsFor(Listen)); audio is
	// cut so that both fit in MaxReceiveSlots (FitSlots).
	AudioSlots, VideoSlots int
	// AloneTimeout leaves the session after this long without another human participant (0: never).
	AloneTimeout time.Duration
	// MaxDuration leaves the session after this long (0: never).
	MaxDuration time.Duration
	// HealthAddr serves GET /healthz (and the Bot's Mux) on this address (empty: no server).
	HealthAddr string
	Logger     *slog.Logger
	HTTPClient *http.Client
	// Handlers are extra participant handlers (bricks add theirs with Bot.Handle).
	Handlers participant.Handlers
}

// ConfigFromSettings reads the directory, token, key provider, listen, alone, max duration and
// health settings, and the logger.
func ConfigFromSettings(settings Settings) (Config, error) {
	directory, err := settings.Require("BEAM_MEDIA_DIRECTORY_URL")
	if err != nil {
		return Config{}, err
	}
	tokens, kind, err := NewTokenSource(TokenConfigFromSettings(settings))
	if err != nil {
		return Config{}, err
	}
	config := Config{DirectoryURL: directory, Token: tokens, TokenKind: kind, Listen: ParseListen(settings.Get("BEAM_BOT_LISTEN", "all")),
		AloneTimeout: settings.Seconds("BEAM_BOT_ALONE_SECONDS", 0), MaxDuration: settings.Seconds("BEAM_BOT_MAX_SECONDS", 0),
		HealthAddr: settings.Get("BEAM_BOT_HEALTH_ADDR", ""),
		Logger:     NewLogger(settings.Get("BEAM_BOT_LOG_FORMAT", "json"), settings.Get("BEAM_BOT_LOG_LEVEL", "info"))}
	url, sealKey := settings.Get("BEAM_MEDIA_KEY_URL", ""), settings.Secret("BEAM_MEDIA_SEAL_KEY")
	switch {
	case url != "" && sealKey != "":
		// Keys sealed for this bot, which the key URL's server cannot read (beam-media-sealed-keys/v1).
		key, err := media.ParseSealKey(sealKey)
		if err != nil {
			return Config{}, fmt.Errorf("BEAM_MEDIA_SEAL_KEY: %w", err)
		}
		config.KeyProvider = participant.SealedKeyURL(url, tokens, key, nil)
	case url != "":
		config.KeyProvider = participant.CustomerKeyURL(url, tokens, nil)
	case sealKey != "":
		return Config{}, errors.New("BEAM_MEDIA_SEAL_KEY needs BEAM_MEDIA_KEY_URL")
	}
	return config, nil
}

// Bot is a running bot: one participant, the bricks attached to it, and its lifecycle.
type Bot struct {
	config   Config
	log      *slog.Logger
	handlers []participant.Handlers
	stops    []func(context.Context)
	readies  []func(context.Context)
	mux      *http.ServeMux

	mu          sync.Mutex
	participant *participant.Participant
	state       string
	reason      string
	startedAt   time.Time
	ready       chan struct{}
	leave       chan struct{}
	leaveOnce   sync.Once
	done        chan struct{}
	alone       aloneTimer
	started     atomic.Bool
	kind        string       // the kind of the bot's token, resolved by Start
	listeners   atomic.Int64 // listener_count: subscribe-only participants, not announced
}

// New returns a Bot; attach bricks, then Start it.
func New(config Config) *Bot {
	if config.Logger == nil {
		config.Logger = slog.Default()
	}
	bot := &Bot{config: config, log: config.Logger, mux: http.NewServeMux(), state: StateStarting,
		ready: make(chan struct{}), leave: make(chan struct{}), done: make(chan struct{}), startedAt: time.Now()}
	bot.alone.timeout = config.AloneTimeout
	bot.handlers = append(bot.handlers, config.Handlers)
	bot.mux.HandleFunc("/healthz", bot.health)
	return bot
}

// Logger is the bot's structured logger.
func (bot *Bot) Logger() *slog.Logger { return bot.log }

// Config is the bot's configuration.
func (bot *Bot) Config() Config { return bot.config }

// Mux is the HTTP mux served on HealthAddr (GET /healthz is registered).
func (bot *Bot) Mux() *http.ServeMux { return bot.mux }

// Handle adds participant handlers; call it before Start (bricks register theirs).
func (bot *Bot) Handle(handlers participant.Handlers) {
	if bot.started.Load() {
		panic("bot: Handle after Start")
	}
	bot.handlers = append(bot.handlers, handlers)
}

// OnStop registers a hook run on a graceful stop, before the participant leaves (last
// registered first): clear activities, flush captures, deliver transcripts.
func (bot *Bot) OnStop(hook func(ctx context.Context)) {
	bot.mu.Lock()
	bot.stops = append(bot.stops, hook)
	bot.mu.Unlock()
}

// OnReady registers a hook run once Start has joined (Participant is set), before Start
// returns: bricks that send commands on the event channel start there.
func (bot *Bot) OnReady(hook func(ctx context.Context)) {
	bot.mu.Lock()
	bot.readies = append(bot.readies, hook)
	bot.mu.Unlock()
}

// Participant is the bot's participant (nil before Start).
func (bot *Bot) Participant() *participant.Participant {
	bot.mu.Lock()
	defer bot.mu.Unlock()
	return bot.participant
}

// StartedAt is the bot's clock origin: utterance and transcript times are milliseconds since it.
func (bot *Bot) StartedAt() time.Time { return bot.startedAt }

// Millis is t in milliseconds since StartedAt.
func (bot *Bot) Millis(t time.Time) int64 { return t.Sub(bot.startedAt).Milliseconds() }

// Ready is closed once the bot has joined and subscribed.
func (bot *Bot) Ready() <-chan struct{} { return bot.ready }

// Done is closed once the bot has left and stopped.
func (bot *Bot) Done() <-chan struct{} { return bot.done }

// Reason is why the bot left ("" while it runs).
func (bot *Bot) Reason() string {
	bot.mu.Lock()
	defer bot.mu.Unlock()
	return bot.reason
}

// State is starting, ready, leaving or stopped.
func (bot *Bot) State() string {
	bot.mu.Lock()
	defer bot.mu.Unlock()
	return bot.state
}

// Leave asks the bot to stop gracefully with a reason (the first reason wins).
func (bot *Bot) Leave(reason string) {
	bot.leaveOnce.Do(func() {
		bot.mu.Lock()
		bot.reason, bot.state = reason, StateLeaving
		bot.mu.Unlock()
		close(bot.leave)
	})
}

// Start joins the session, subscribes as Listen says and serves the health endpoint.
func (bot *Bot) Start(ctx context.Context) error {
	if !bot.started.CompareAndSwap(false, true) {
		return errors.New("bot: already started")
	}
	kind, err := bot.resolveKind(ctx)
	if err != nil {
		bot.mu.Lock()
		bot.state = StateStopped
		bot.mu.Unlock()
		close(bot.done)
		return err
	}
	bot.mu.Lock()
	bot.kind = kind
	bot.mu.Unlock()
	audioSlots, videoSlots := SlotsFor(bot.config.Listen)
	if bot.config.AudioSlots != 0 {
		audioSlots = bot.config.AudioSlots
	}
	if bot.config.VideoSlots != 0 {
		videoSlots = bot.config.VideoSlots
	}
	if fitAudio, fitVideo := FitSlots(audioSlots, videoSlots); fitAudio != audioSlots || fitVideo != videoSlots {
		bot.log.Warn("bot: receive slots cut to the connection's cap (audio and video together)",
			"max", MaxReceiveSlots, "audio", fitAudio, "video", fitVideo)
		audioSlots, videoSlots = fitAudio, fitVideo
	}
	handlers := mergeHandlers(append(bot.handlers, participant.Handlers{
		OnConnected:          func(media.Participant) { bot.checkAlone() },
		OnParticipantJoined:  func(media.Participant) { bot.checkAlone() },
		OnParticipantLeft:    func(media.Participant, string) { bot.checkAlone() },
		OnParticipantUpdated: func(media.Participant) { bot.checkAlone() },
		OnListenerCount: func(listeners int64) {
			bot.listeners.Store(listeners)
			bot.checkAlone()
		},
	})...)
	p, err := participant.Connect(ctx, participant.Config{DirectoryURL: bot.config.DirectoryURL, Token: bot.config.Token,
		AudioSlots: audioSlots, VideoSlots: videoSlots, KeyProvider: bot.config.KeyProvider, Codecs: bot.config.Codecs,
		Handlers: handlers, HTTPClient: bot.config.HTTPClient, Logger: bot.log})
	if err != nil {
		bot.mu.Lock()
		bot.state = StateStopped
		bot.mu.Unlock()
		close(bot.done)
		return err
	}
	bot.mu.Lock()
	bot.participant = p
	bot.state = StateReady
	bot.mu.Unlock()
	bot.config.Listen.subscribe(p)
	if bot.config.HealthAddr != "" {
		listener, err := net.Listen("tcp", bot.config.HealthAddr)
		if err != nil {
			bot.log.Warn("bot: health endpoint unavailable", "addr", bot.config.HealthAddr, "error", err)
		} else {
			server := &http.Server{Handler: bot.mux, ReadHeaderTimeout: 10 * time.Second}
			go func() { _ = server.Serve(listener) }()
			go func() {
				<-bot.done
				_ = server.Close()
			}()
		}
	}
	bot.checkAlone()
	bot.mu.Lock()
	readies := append([]func(context.Context){}, bot.readies...)
	bot.mu.Unlock()
	for _, hook := range readies {
		hook(ctx)
	}
	close(bot.ready)
	bot.log.Info("bot: joined", "session", p.Join().SessionID, "identity", p.Self().Identity, "audio_slots", audioSlots)
	return nil
}

// Wait runs the bot until it leaves: Leave, ctx done (SIGTERM with SignalContext), the alone
// timeout, the max duration, or the participant ending (kicked, session ended). It then runs
// the stop hooks, closes the participant and returns the participant's error when the session
// ended on its own (nil for the other reasons).
func (bot *Bot) Wait(ctx context.Context) error {
	p := bot.Participant()
	if p == nil {
		return errors.New("bot: not started")
	}
	var maxTimer <-chan time.Time
	if bot.config.MaxDuration > 0 {
		timer := time.NewTimer(bot.config.MaxDuration - time.Since(bot.startedAt))
		defer timer.Stop()
		maxTimer = timer.C
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var result error
loop:
	for {
		select {
		case <-bot.leave:
			break loop
		case <-ctx.Done():
			bot.Leave(LeaveSignal)
		case <-maxTimer:
			bot.Leave(LeaveMaxDuration)
		case <-p.Done():
			result = p.Err()
			bot.Leave(LeaveDisconnected)
		case <-ticker.C:
			bot.checkAlone()
		}
	}
	bot.log.Info("bot: leaving", "reason", bot.Reason())
	bot.mu.Lock()
	hooks := append([]func(context.Context){}, bot.stops...)
	bot.mu.Unlock()
	stopCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	for i := len(hooks) - 1; i >= 0; i-- {
		hooks[i](stopCtx)
	}
	cancel()
	_ = p.Close()
	bot.mu.Lock()
	bot.state = StateStopped
	bot.mu.Unlock()
	close(bot.done)
	return result
}

// SignalContext is canceled on SIGINT or SIGTERM (graceful stop).
func SignalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

// Run starts a bot with config, lets setup attach its bricks (before the join) and after
// (once joined), and waits until it leaves; SIGINT and SIGTERM stop it gracefully.
func Run(config Config, setup func(*Bot) error, joined func(context.Context, *Bot) error) error {
	ctx, stop := SignalContext()
	defer stop()
	bot := New(config)
	if setup != nil {
		if err := setup(bot); err != nil {
			return err
		}
	}
	if err := bot.Start(ctx); err != nil {
		return err
	}
	if joined != nil {
		if err := joined(ctx, bot); err != nil {
			bot.Leave("setup_failed")
			_ = bot.Wait(ctx)
			return err
		}
	}
	return bot.Wait(ctx)
}

// resolveKind is the kind of the bot's tokens: Config.TokenKind, else read from the first
// token (a token URL's answer; the source caches it, so Connect reuses it).
func (bot *Bot) resolveKind(ctx context.Context) (string, error) {
	if bot.config.TokenKind != "" || bot.config.Token == nil {
		return bot.config.TokenKind, nil
	}
	token, err := bot.config.Token(ctx)
	if err != nil {
		return "", fmt.Errorf("bot: token: %w", err)
	}
	return TokenKind(token), nil
}

// Kind is the kind of the bot's token (bot or human), known after Start.
func (bot *Bot) Kind() string {
	bot.mu.Lock()
	defer bot.mu.Unlock()
	return bot.kind
}

// OthersPresent counts the other humans: announced participants that are not bots, plus the
// session's listeners (subscribe-only participants are never announced, only counted in
// listener_count), without the bot itself when it is a listener (a subscribe token whose kind
// is not bot; a bot is always announced, S63).
func (bot *Bot) OthersPresent() int {
	p := bot.Participant()
	if p == nil {
		return 0
	}
	self := p.Self().ParticipantID
	humans := 0
	for _, member := range p.Participants() {
		if member.ParticipantID != self && !participant.IsBot(member) {
			humans++
		}
	}
	selfListener := p.Join().Role == media.RoleSubscribe && bot.Kind() != KindBot
	return othersPresent(humans, bot.listeners.Load(), selfListener)
}

func othersPresent(announcedHumans int, listeners int64, selfListener bool) int {
	if selfListener && listeners > 0 {
		listeners--
	}
	return announcedHumans + int(listeners)
}

func (bot *Bot) checkAlone() {
	if bot.alone.timeout <= 0 || bot.Participant() == nil {
		return
	}
	if bot.alone.observe(bot.OthersPresent(), time.Now()) {
		bot.Leave(LeaveAlone)
	}
}

// aloneTimer fires once no other participant has been present for timeout.
type aloneTimer struct {
	mu      sync.Mutex
	timeout time.Duration
	since   time.Time // zero while someone is present
}

func (timer *aloneTimer) observe(others int, now time.Time) bool {
	timer.mu.Lock()
	defer timer.mu.Unlock()
	if others > 0 {
		timer.since = time.Time{}
		return false
	}
	if timer.since.IsZero() {
		timer.since = now
	}
	return now.Sub(timer.since) >= timer.timeout
}

func (bot *Bot) health(writer http.ResponseWriter, _ *http.Request) {
	bot.mu.Lock()
	state, reason, p := bot.state, bot.reason, bot.participant
	bot.mu.Unlock()
	// No session or participant id: the health endpoint may be reachable by more than its owner.
	body := map[string]any{"state": state, "uptime_ms": time.Since(bot.startedAt).Milliseconds(), "participants": 0}
	if reason != "" {
		body["reason"] = reason
	}
	if p != nil {
		body["participants"] = len(p.Participants())
	}
	writer.Header().Set("Content-Type", "application/json")
	if state != StateReady {
		writer.WriteHeader(http.StatusServiceUnavailable)
	}
	_ = json.NewEncoder(writer).Encode(body)
}

// mergeHandlers fans each participant event out to every set of handlers that wants it; a
// handler stays nil when nobody sets it (so audio is decoded only when a brick asks for PCM).
func mergeHandlers(sets ...participant.Handlers) participant.Handlers {
	var out participant.Handlers
	for _, h := range sets {
		h := h
		if f := h.OnConnected; f != nil {
			prev := out.OnConnected
			out.OnConnected = func(self media.Participant) { call1(prev, self); f(self) }
		}
		if f := h.OnParticipantJoined; f != nil {
			prev := out.OnParticipantJoined
			out.OnParticipantJoined = func(m media.Participant) { call1(prev, m); f(m) }
		}
		if f := h.OnParticipantLeft; f != nil {
			prev := out.OnParticipantLeft
			out.OnParticipantLeft = func(m media.Participant, reason string) {
				if prev != nil {
					prev(m, reason)
				}
				f(m, reason)
			}
		}
		if f := h.OnParticipantUpdated; f != nil {
			prev := out.OnParticipantUpdated
			out.OnParticipantUpdated = func(m media.Participant) { call1(prev, m); f(m) }
		}
		if f := h.OnTrackPublished; f != nil {
			prev := out.OnTrackPublished
			out.OnTrackPublished = func(m media.Participant, t media.Track) { call2(prev, m, t); f(m, t) }
		}
		if f := h.OnTrackUnpublished; f != nil {
			prev := out.OnTrackUnpublished
			out.OnTrackUnpublished = func(m media.Participant, t media.Track) { call2(prev, m, t); f(m, t) }
		}
		if f := h.OnTrackMuted; f != nil {
			prev := out.OnTrackMuted
			out.OnTrackMuted = func(m media.Participant, t media.Track, muted bool) {
				if prev != nil {
					prev(m, t, muted)
				}
				f(m, t, muted)
			}
		}
		if f := h.OnTrackState; f != nil {
			prev := out.OnTrackState
			out.OnTrackState = func(m media.Participant, t media.Track) { call2(prev, m, t); f(m, t) }
		}
		if f := h.OnListenerCount; f != nil {
			prev := out.OnListenerCount
			out.OnListenerCount = func(n int64) { call1(prev, n); f(n) }
		}
		if f := h.OnActiveSpeakers; f != nil {
			prev := out.OnActiveSpeakers
			out.OnActiveSpeakers = func(s []participant.ActiveSpeaker, d *media.Participant) {
				if prev != nil {
					prev(s, d)
				}
				f(s, d)
			}
		}
		if f := h.OnLayerChanged; f != nil {
			prev := out.OnLayerChanged
			out.OnLayerChanged = func(t media.Track, l media.Layer, reason string) {
				if prev != nil {
					prev(t, l, reason)
				}
				f(t, l, reason)
			}
		}
		if f := h.OnKicked; f != nil {
			prev := out.OnKicked
			out.OnKicked = func(reason string) { call1(prev, reason); f(reason) }
		}
		if f := h.OnReconnecting; f != nil {
			prev := out.OnReconnecting
			out.OnReconnecting = func(reason string) { call1(prev, reason); f(reason) }
		}
		if f := h.OnDisconnected; f != nil {
			prev := out.OnDisconnected
			out.OnDisconnected = func(err error) { call1(prev, err); f(err) }
		}
		if f := h.OnEncodedFrame; f != nil {
			prev := out.OnEncodedFrame
			out.OnEncodedFrame = func(frame participant.EncodedFrame) { call1(prev, frame); f(frame) }
		}
		if f := h.OnAudioFrame; f != nil {
			prev := out.OnAudioFrame
			out.OnAudioFrame = func(frame participant.AudioFrame) { call1(prev, frame); f(frame) }
		}
		if f := h.OnVideoFrame; f != nil {
			prev := out.OnVideoFrame
			out.OnVideoFrame = func(frame participant.VideoFrame) { call1(prev, frame); f(frame) }
		}
		if f := h.OnSubscriptionFailure; f != nil {
			prev := out.OnSubscriptionFailure
			out.OnSubscriptionFailure = func(t media.Track, err error) { call2(prev, t, err); f(t, err) }
		}
		if f := h.OnPublicationFailed; f != nil {
			prev := out.OnPublicationFailed
			out.OnPublicationFailed = func(pub *participant.Publication, err error) { call2(prev, pub, err); f(pub, err) }
		}
	}
	return out
}

func call1[A any](f func(A), a A) {
	if f != nil {
		f(a)
	}
}

func call2[A, B any](f func(A, B), a A, b B) {
	if f != nil {
		f(a, b)
	}
}
