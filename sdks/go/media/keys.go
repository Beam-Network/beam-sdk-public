package media

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

// The customer key provider of beam-sframe-v1 (spec 7.3, 7.6). Base keys derive from a
// 32-byte master secret per session: HKDF-SHA256(salt "beam-sframe-v1 customer key", ikm
// master, info session_id || 0x00 || uint64be(epoch), L 16). Every document takes the next
// value c of a per-session counter: sender_index = c >> 16, sender_slot = c & 0xffff, so no two
// encryptors of a session share a KID. The counter must be atomic and shared by every backend
// instance: implement CounterStore on your database (UPDATE … RETURNING, Redis INCR, …).

// MaxSenderCounter is the last counter value (16 bits of index, 16 bits of slot).
const MaxSenderCounter = 0xffffffff

// ErrCounterExhausted is returned when a session used all 2^32 sender pairs.
var ErrCounterExhausted = errors.New("media: the sender counter of the session is exhausted")

// CounterStore returns the next value of an atomic per-session counter, starting at 0.
type CounterStore interface {
	Next(ctx context.Context, sessionID string) (uint64, error)
}

// EpochSource returns the current key epoch of a session. The backend bumps it when membership
// must change (kick, leave) so removed users lose the new keys.
type EpochSource func(ctx context.Context, sessionID string) (uint64, error)

// MasterSecretSource returns the 32-byte master secret of a session (or of the whole project).
type MasterSecretSource func(ctx context.Context, sessionID string) ([]byte, error)

// MemoryCounterStore keeps counters in process: one backend instance only (demos, tests), and
// its state is lost on restart. KeyIssuer accepts it only with UnsafeInMemory set.
type MemoryCounterStore struct {
	mu       sync.Mutex
	counters map[string]uint64
}

func NewMemoryCounterStore() *MemoryCounterStore {
	return &MemoryCounterStore{counters: map[string]uint64{}}
}

func (store *MemoryCounterStore) Next(_ context.Context, sessionID string) (uint64, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	value := store.counters[sessionID]
	store.counters[sessionID] = value + 1
	return value, nil
}

// MemoryEpochs keeps epochs in process with Bump for membership changes (one instance only;
// lost on restart, so pair it with a counter store that is lost too only in demos).
type MemoryEpochs struct {
	mu      sync.Mutex
	initial uint64
	epochs  map[string]uint64
}

func NewMemoryEpochs(initial uint64) *MemoryEpochs {
	return &MemoryEpochs{initial: initial, epochs: map[string]uint64{}}
}

func (store *MemoryEpochs) Current(_ context.Context, sessionID string) (uint64, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	if value, ok := store.epochs[sessionID]; ok {
		return value, nil
	}
	return store.initial, nil
}

// Bump moves a session to the next epoch and returns it.
func (store *MemoryEpochs) Bump(sessionID string) uint64 {
	store.mu.Lock()
	defer store.mu.Unlock()
	value, ok := store.epochs[sessionID]
	if !ok {
		value = store.initial
	}
	store.epochs[sessionID] = value + 1
	return value + 1
}

// StaticMasterSecret uses one master secret for every session (the session id separates keys).
func StaticMasterSecret(secret []byte) MasterSecretSource {
	copied := append([]byte{}, secret...)
	return func(context.Context, string) ([]byte, error) { return copied, nil }
}

// KeyIssuerOptions configures a KeyIssuer.
type KeyIssuerOptions struct {
	MasterSecret MasterSecretSource
	Epoch        EpochSource
	// Counters is required: an atomic counter shared by every backend instance and kept across
	// restarts. Without it, UnsafeInMemory must be set (one process, demos and tests).
	Counters CounterStore
	// UnsafeInMemory allows a nil Counters (an in-process store). After a restart every session
	// must move to a new epoch (see the package notes above).
	UnsafeInMemory bool
	// PreviousEpochs kept in each document (0–3, default 1).
	PreviousEpochs *int
	// RefreshAfter is when SDKs fetch again (1 s – 1 h, default 30 s).
	RefreshAfter time.Duration
}

// KeyIssuer issues beam-media-keys/v1 documents.
type KeyIssuer struct {
	master   MasterSecretSource
	epoch    EpochSource
	counters CounterStore
	previous int
	refresh  time.Duration
}

func NewKeyIssuer(options KeyIssuerOptions) (*KeyIssuer, error) {
	if options.MasterSecret == nil || options.Epoch == nil {
		return nil, errors.New("media: the key issuer needs MasterSecret and Epoch")
	}
	issuer := &KeyIssuer{master: options.MasterSecret, epoch: options.Epoch, counters: options.Counters,
		previous: 1, refresh: options.RefreshAfter}
	if options.PreviousEpochs != nil {
		issuer.previous = *options.PreviousEpochs
	}
	if issuer.previous < 0 || issuer.previous > 3 {
		return nil, errors.New("media: PreviousEpochs is 0–3")
	}
	if issuer.counters == nil {
		if !options.UnsafeInMemory {
			return nil, errors.New("media: the key issuer needs a shared, durable Counters store (or UnsafeInMemory for one process)")
		}
		issuer.counters = NewMemoryCounterStore()
	}
	if issuer.refresh == 0 {
		issuer.refresh = 30 * time.Second
	}
	if issuer.refresh < time.Second || issuer.refresh > time.Hour {
		return nil, errors.New("media: RefreshAfter is 1 s – 1 h")
	}
	return issuer, nil
}

// Issue returns a new document with a fresh, unique (sender_index, sender_slot) pair.
func (issuer *KeyIssuer) Issue(ctx context.Context, sessionID string) (MediaKeys, error) {
	master, err := issuer.master(ctx, sessionID)
	if err != nil {
		return MediaKeys{}, err
	}
	if len(master) != 32 {
		return MediaKeys{}, errors.New("media: the master secret is 32 bytes")
	}
	epoch, err := issuer.epoch(ctx, sessionID)
	if err != nil {
		return MediaKeys{}, err
	}
	if epoch > 1<<53-1 {
		return MediaKeys{}, fmt.Errorf("media: epoch %d out of range", epoch)
	}
	counter, err := issuer.counters.Next(ctx, sessionID)
	if err != nil {
		return MediaKeys{}, err
	}
	if counter > MaxSenderCounter {
		return MediaKeys{}, ErrCounterExhausted
	}
	document := MediaKeys{SchemaVersion: KeysSchema, SessionID: sessionID, CipherSuite: SFrameCipherSuite,
		SenderIndex: int64(counter >> 16), SenderSlot: int64(counter & 0xffff), CurrentEpoch: int64(epoch),
		RefreshAfterMS: issuer.refresh.Milliseconds()}
	for offset := 0; offset <= issuer.previous && uint64(offset) <= epoch; offset++ {
		value := epoch - uint64(offset)
		document.Keys = append(document.Keys, EpochKey{Epoch: int64(value),
			BaseKey: hex.EncodeToString(DeriveCustomerBaseKey(master, sessionID, value))})
	}
	return document, nil
}

// KeyHandlerOptions configures the key URL of the customer provider.
type KeyHandlerOptions struct {
	Issuer    *KeyIssuer
	ProjectID string
	// Keys are the project's public keys, as registered with the Media API.
	Keys []TokenKey
	// Audience is the project's token audience (default beam-media).
	Audience string
	// Deny lists tokens your backend revoked (optional).
	Deny func(ctx context.Context) (TokenDenyList, error)
	// Authorize is a last check of the caller (optional); return false to refuse with 403.
	Authorize func(ctx context.Context, claims TokenClaims) bool
}

type keyRequest struct {
	SessionID  string `json:"session_id"`
	KnownEpoch *int64 `json:"known_epoch"`
}

func writeMediaError(writer http.ResponseWriter, status int, code string) {
	writer.Header().Set("Content-Type", "application/json")
	writer.Header().Set("Cache-Control", "no-store")
	writer.WriteHeader(status)
	body, _ := MarshalWire(APIError{Error: code})
	_, _ = writer.Write(body)
}

// KeyHandler serves the customer key URL: POST with Authorization: Bearer <media token> and
// {"session_id", "known_epoch"}; the token must be valid for that session (spec 7.6).
func KeyHandler(options KeyHandlerOptions) http.Handler {
	audience := options.Audience
	if audience == "" {
		audience = DefaultTokenAudience
	}
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodPost {
			writeMediaError(writer, http.StatusMethodNotAllowed, "invalid_request")
			return
		}
		scheme, token, ok := strings.Cut(strings.TrimSpace(request.Header.Get("Authorization")), " ")
		token = strings.TrimSpace(token)
		if !ok || !strings.EqualFold(scheme, "Bearer") || token == "" {
			writeMediaError(writer, http.StatusUnauthorized, "token_malformed")
			return
		}
		data, err := io.ReadAll(io.LimitReader(request.Body, 4096))
		var body keyRequest
		if err != nil || json.Unmarshal(data, &body) != nil || body.SessionID == "" {
			writeMediaError(writer, http.StatusBadRequest, "invalid_request")
			return
		}
		deny := TokenDenyList{}
		if options.Deny != nil {
			if deny, err = options.Deny(request.Context()); err != nil {
				writeMediaError(writer, http.StatusServiceUnavailable, "unavailable")
				return
			}
		}
		claims, err := VerifyToken(token, TokenVerifyContext{Audience: audience, Project: options.ProjectID,
			Session: body.SessionID, Keys: options.Keys, Deny: deny, Now: time.Now().Unix()})
		if err != nil {
			status := http.StatusUnauthorized
			if TokenErrorCode(err) == "token_role_forbidden" {
				status = http.StatusForbidden
			}
			writeMediaError(writer, status, TokenErrorCode(err))
			return
		}
		if options.Authorize != nil && !options.Authorize(request.Context(), claims) {
			writeMediaError(writer, http.StatusForbidden, "forbidden")
			return
		}
		document, err := options.Issuer.Issue(request.Context(), body.SessionID)
		if err != nil {
			writeMediaError(writer, http.StatusServiceUnavailable, "unavailable")
			return
		}
		encoded, err := MarshalWire(document)
		if err != nil {
			writeMediaError(writer, http.StatusInternalServerError, "unavailable")
			return
		}
		writer.Header().Set("Content-Type", "application/json")
		writer.Header().Set("Cache-Control", "no-store")
		_, _ = writer.Write(encoded)
	})
}
