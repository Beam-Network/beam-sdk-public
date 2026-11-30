package bot

import (
	"context"
	"crypto/ed25519"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
	"github.com/Beam-Network/beam-sdk-public/sdks/go/media/participant"
)

func testSigner(t *testing.T) (*media.Signer, ed25519.PrivateKey) {
	t.Helper()
	key := ed25519.NewKeyFromSeed(make([]byte, 32))
	signer, err := media.NewSigner(media.SignerOptions{ProjectID: "mprj_test", KeyID: "test-k1", PrivateKey: key,
		Now: func() time.Time { return time.Unix(1_798_761_300, 0) }})
	if err != nil {
		t.Fatal(err)
	}
	return signer, key
}

func TestBotTokenKind(t *testing.T) {
	signer, key := testSigner(t)
	name, meta := "Notes", "room-7"
	options := media.MintOptions{Session: "msn_test", Role: media.RolePublish, Identity: "notes", Name: &name, Meta: &meta,
		Nonce: "n0nce-bot-0000000001", Tracks: []string{"microphone", "music"}}
	token, err := MintBotToken(signer, options)
	if err != nil {
		t.Fatal(err)
	}
	payload, _ := media.DecodeB64URL(strings.Split(token, ".")[1])
	if !strings.Contains(string(payload), `"meta":"room-7","kind":"bot","iat":`) {
		t.Fatalf("kind not after meta: %s", payload)
	}
	claims, err := media.VerifyToken(token, media.TokenVerifyContext{Audience: media.DefaultTokenAudience, Project: "mprj_test",
		Session: "msn_test", Now: 1_798_761_400,
		Keys: []media.TokenKey{{KeyID: "test-k1", PublicKey: media.B64URL(key.Public().(ed25519.PublicKey))}}})
	if err != nil || media.ParticipantKindOf(claims) != KindBot {
		t.Fatalf("the contract verifier refuses the bot token: %v", err)
	}
	human, _, _ := signer.Mint(options)
	if TokenKind(token) != KindBot || TokenKind(human) != KindHuman || TokenKind("garbage") != "" {
		t.Fatal("TokenKind")
	}
}

func TestTokenSourceKindSetting(t *testing.T) {
	config := func(kind string) TokenConfig {
		settings := LoadSettings(map[string]any{"config": map[string]any{"projectId": "mprj_test", "keyId": "test-k1", "sessionId": "msn_test",
			"identity": "dj", "kind": kind}, "secrets": map[string]any{"BEAM_MEDIA_SIGNING_KEY": strings.Repeat("00", 32)}}, nil)
		return TokenConfigFromSettings(settings)
	}
	source, kind, err := NewTokenSource(config(""))
	if err != nil || kind != KindBot {
		t.Fatalf("default kind %q, %v", kind, err)
	}
	first, err := source(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	second, _ := source(t.Context())
	if first != second || TokenKind(first) != KindBot {
		t.Fatal("minted token not cached or not a bot token")
	}
	if _, kind, _ := NewTokenSource(TokenConfig{Static: first}); kind != KindBot {
		t.Fatalf("static token kind %q", kind)
	}
	// BEAM_BOT_KIND=human: no kind claim, for nodes that predate S63.
	source, kind, err = NewTokenSource(config("human"))
	if err != nil || kind != KindHuman {
		t.Fatalf("human kind %q, %v", kind, err)
	}
	token, _ := source(t.Context())
	if payload, _ := media.DecodeB64URL(strings.Split(token, ".")[1]); strings.Contains(string(payload), "kind") {
		t.Fatalf("a human token carries kind: %s", payload)
	}
	if _, _, err := NewTokenSource(config("robot")); err == nil {
		t.Fatal("unknown kind accepted")
	}
}

// A set refused rate_limited (S65) is unchanged on the node: the kit sends the latest set
// again after the interval, and paces its own changes.
func TestConsentResendsAfterRateLimit(t *testing.T) {
	saved := setActivitiesInterval
	setActivitiesInterval = 30 * time.Millisecond
	defer func() { setActivitiesInterval = saved }()
	consent := NewConsent(New(Config{}))
	var mu sync.Mutex
	var sent [][]string
	var at []time.Time
	consent.setActivities = func(_ context.Context, activities []string) error {
		mu.Lock()
		defer mu.Unlock()
		sent, at = append(sent, activities), append(at, time.Now())
		if len(sent) == 1 {
			return &participant.CommandError{Code: "rate_limited"}
		}
		return nil
	}
	if err := consent.Start(context.Background(), ActivityRecording); err != nil {
		t.Fatal(err)
	}
	if len(sent) != 2 || strings.Join(sent[1], ",") != "recording" || at[1].Sub(at[0]) < 30*time.Millisecond {
		t.Fatalf("sent %v", sent)
	}
	// The next change waits for the interval after the accepted one.
	if err := consent.Start(context.Background(), ActivityTranscribing); err != nil {
		t.Fatal(err)
	}
	if len(sent) != 3 || at[2].Sub(at[1]) < 30*time.Millisecond {
		t.Fatalf("not paced: %v", at)
	}
	// Forbidden: the set is restored and the error returned (do not start that activity).
	consent.setActivities = func(context.Context, []string) error { return &participant.CommandError{Code: "forbidden"} }
	if err := consent.Start(context.Background(), ActivityAssisting); !participant.IsForbidden(err) ||
		strings.Join(consent.Activities(), ",") != "recording,transcribing" {
		t.Fatalf("forbidden: %v %v", err, consent.Activities())
	}
	// Rate limits never end: the error comes back after a bounded number of resends.
	calls := 0
	consent.setActivities = func(context.Context, []string) error {
		calls++
		return &participant.CommandError{Code: "rate_limited"}
	}
	if err := consent.Stop(context.Background(), ActivityTranscribing); !participant.IsRateLimited(err) || calls != maxRateLimitedRetries+1 {
		t.Fatalf("%v after %d calls", err, calls)
	}
}
