package bot

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
	"github.com/Beam-Network/beam-sdk-public/sdks/go/media/participant"
)

func TestSettingsFromEnvAndRequest(t *testing.T) {
	t.Setenv("BEAM_MEDIA_DIRECTORY_URL", "https://dir.example")
	t.Setenv("BEAM_BOT_LISTEN", "ann")
	t.Setenv("BEAM_BOT_CONTROL_SECRET", "whsec_env")
	request := map[string]any{
		"config":  map[string]any{"listen": "all", "maxSeconds": 90, "musicUrl": "https://m.example/a.mp3", "BEAM_BOT_CONTROL_SECRET": "nope"},
		"secrets": map[string]any{"BEAM_BOT_LLM_API_KEY": "sk-request"},
	}
	settings := LoadSettings(request, map[string]string{"BEAM_MUSIC_URL": "musicUrl"})
	if settings.Get("BEAM_MEDIA_DIRECTORY_URL", "") != "https://dir.example" || settings.Get("BEAM_BOT_LISTEN", "") != "all" {
		t.Fatalf("config over env: %+v", settings.values)
	}
	if settings.Seconds("BEAM_BOT_MAX_SECONDS", 0) != 90*time.Second || settings.Get("BEAM_MUSIC_URL", "") != "https://m.example/a.mp3" {
		t.Fatalf("extra settings: %+v", settings.values)
	}
	if settings.Secret("BEAM_BOT_CONTROL_SECRET") != "whsec_env" || settings.Secret("BEAM_BOT_LLM_API_KEY") != "sk-request" {
		t.Fatalf("secrets: %+v", settings.secrets)
	}
	if _, err := settings.Require("BEAM_BOT_TTS_URL"); err == nil {
		t.Fatal("missing setting accepted")
	}
}

func TestAloneTimer(t *testing.T) {
	timer := aloneTimer{timeout: 30 * time.Second}
	start := time.Unix(1000, 0)
	if timer.observe(1, start) {
		t.Fatal("left with someone present")
	}
	if timer.observe(0, start.Add(time.Second)) || timer.observe(0, start.Add(30*time.Second)) {
		t.Fatal("left before the timeout")
	}
	if !timer.observe(0, start.Add(31*time.Second)) {
		t.Fatal("did not leave after the timeout")
	}
	if timer.observe(2, start.Add(32*time.Second)) || timer.observe(0, start.Add(40*time.Second)) {
		t.Fatal("someone joining must restart the wait")
	}
}

func TestCachedTokenRefresh(t *testing.T) {
	now := time.Now()
	payload, _ := json.Marshal(map[string]any{"iat": now.Unix(), "exp": now.Add(10 * time.Minute).Unix()})
	token := "bmt1." + media.B64URL(payload) + ".sig"
	refresh := refreshTime(token, now)
	if want := now.Add(8 * time.Minute); refresh.Unix() != want.Unix() {
		t.Fatalf("refresh at %v, want %v", refresh, want)
	}
	calls := 0
	source := cachedToken(func(context.Context) (string, error) { calls++; return token, nil })
	for range 3 {
		if got, _ := source(context.Background()); got != token {
			t.Fatal("token changed")
		}
	}
	if calls != 1 {
		t.Fatalf("fetched %d times, want 1 (the participant asks on every publish)", calls)
	}
}

// Every participant handler is fanned out: a new Handlers field must be added to mergeHandlers.
func TestMergeHandlersCoversEveryField(t *testing.T) {
	counts := map[string]int{}
	build := func() participant.Handlers {
		var handlers participant.Handlers
		value := reflect.ValueOf(&handlers).Elem()
		for i := range value.NumField() {
			name := value.Type().Field(i).Name
			value.Field(i).Set(reflect.MakeFunc(value.Field(i).Type(), func([]reflect.Value) []reflect.Value {
				counts[name]++
				return nil
			}))
		}
		return handlers
	}
	merged := mergeHandlers(build(), participant.Handlers{}, build())
	value := reflect.ValueOf(merged)
	for i := range value.NumField() {
		field := value.Field(i)
		name := value.Type().Field(i).Name
		if field.IsNil() {
			t.Fatalf("%s not merged", name)
		}
		args := make([]reflect.Value, field.Type().NumIn())
		for j := range args {
			args[j] = reflect.Zero(field.Type().In(j))
		}
		field.Call(args)
		if counts[name] != 2 {
			t.Fatalf("%s called %d times, want 2", name, counts[name])
		}
	}
	if empty := mergeHandlers(participant.Handlers{}); empty.OnAudioFrame != nil {
		t.Fatal("an unset handler must stay nil (no decoding without a PCM consumer)")
	}
}

func TestConfigFromSettingsSealKey(t *testing.T) {
	t.Setenv("BEAM_MEDIA_DIRECTORY_URL", "https://dir.example")
	t.Setenv("BEAM_MEDIA_TOKEN", "tok")
	t.Setenv("BEAM_MEDIA_KEY_URL", "https://app.example/keys")
	t.Setenv("BEAM_MEDIA_SEAL_KEY", "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8")
	config, err := ConfigFromSettings(LoadSettings(nil, nil))
	if err != nil || config.KeyProvider == nil {
		t.Fatalf("%v", err)
	}
	// A seal key is a secret: never read from an action's config.
	request := map[string]any{"config": map[string]any{"sealKey": "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8"}}
	t.Setenv("BEAM_MEDIA_SEAL_KEY", "")
	if settings := LoadSettings(request, nil); settings.Secret("BEAM_MEDIA_SEAL_KEY") != "" {
		t.Fatal("seal key read from config")
	}
	t.Setenv("BEAM_MEDIA_SEAL_KEY", "short")
	if _, err := ConfigFromSettings(LoadSettings(nil, nil)); err == nil || !strings.Contains(err.Error(), "BEAM_MEDIA_SEAL_KEY") {
		t.Fatalf("bad seal key: %v", err)
	}
	t.Setenv("BEAM_MEDIA_KEY_URL", "")
	t.Setenv("BEAM_MEDIA_SEAL_KEY", "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8")
	if _, err := ConfigFromSettings(LoadSettings(nil, nil)); err == nil {
		t.Fatal("seal key without key URL accepted")
	}
}
