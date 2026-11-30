package participant

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"sync"
	"time"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
)

// KeyProvider returns beam-media-keys/v1 documents for an e2ee session (spec 7.6).
type KeyProvider interface {
	FetchKeys(ctx context.Context, sessionID string, knownEpoch *int64) (media.MediaKeys, error)
}

// KeyProviderFunc adapts a function (for example a call into your backend) to KeyProvider.
type KeyProviderFunc func(ctx context.Context, sessionID string, knownEpoch *int64) (media.MediaKeys, error)

func (function KeyProviderFunc) FetchKeys(ctx context.Context, sessionID string, knownEpoch *int64) (media.MediaKeys, error) {
	return function(ctx, sessionID, knownEpoch)
}

// CustomerKeyURL is the customer key provider's transport: POST keyURL with
// Authorization: Bearer <media token> and {"session_id", "known_epoch"}.
func CustomerKeyURL(keyURL string, token TokenSource, client *http.Client) KeyProvider {
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	return KeyProviderFunc(func(ctx context.Context, sessionID string, knownEpoch *int64) (media.MediaKeys, error) {
		bearer, err := token(ctx)
		if err != nil {
			return media.MediaKeys{}, err
		}
		body, err := media.MarshalWire(struct {
			SessionID  string `json:"session_id"`
			KnownEpoch *int64 `json:"known_epoch"`
		}{sessionID, knownEpoch})
		if err != nil {
			return media.MediaKeys{}, err
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, keyURL, bytes.NewReader(body))
		if err != nil {
			return media.MediaKeys{}, err
		}
		request.Header.Set("Authorization", "Bearer "+bearer)
		request.Header.Set("Content-Type", "application/json")
		response, err := client.Do(request)
		if err != nil {
			return media.MediaKeys{}, err
		}
		defer response.Body.Close()
		data, err := io.ReadAll(io.LimitReader(response.Body, 64<<10))
		if err != nil {
			return media.MediaKeys{}, err
		}
		if response.StatusCode != http.StatusOK {
			return media.MediaKeys{}, fmt.Errorf("participant: key URL answered %d: %s", response.StatusCode, bytes.TrimSpace(data))
		}
		var document media.MediaKeys
		if err := media.UnmarshalStrict(data, &document); err != nil {
			return media.MediaKeys{}, fmt.Errorf("participant: invalid key document: %w", err)
		}
		return document, nil
	})
}

// SealedKeysWait is how long SealedKeyURL waits for keys nobody has sealed for the bot yet.
var SealedKeysWait = 60 * time.Second

// SealedKeyURL is the sealed key provider (beam-media-sealed-keys/v1, docs/media-bots.md):
// the session's keys are made where keyURL's server cannot read them, and sealed to this
// bot's X25519 public key; sealKey is its private key (32 bytes), which the server never has.
// It POSTs keyURL like CustomerKeyURL, with "sealed": true, and opens the answer. While nobody
// has sealed keys for the bot yet (409 keys_pending), or the key URL asks to slow down (429),
// it asks again every second, up to SealedKeysWait.
func SealedKeyURL(keyURL string, token TokenSource, sealKey []byte, client *http.Client) KeyProvider {
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	key := append([]byte(nil), sealKey...)
	return KeyProviderFunc(func(ctx context.Context, sessionID string, knownEpoch *int64) (media.MediaKeys, error) {
		if len(key) != 32 {
			return media.MediaKeys{}, errors.New("participant: a seal key is 32 bytes")
		}
		deadline := time.Now().Add(SealedKeysWait)
		for {
			document, pending, err := fetchSealed(ctx, client, keyURL, token, sessionID, knownEpoch)
			if err != nil {
				return media.MediaKeys{}, err
			}
			if !pending {
				return media.OpenSealedKeys(document, key, sessionID, time.Now())
			}
			if time.Now().After(deadline) {
				return media.MediaKeys{}, errors.New("participant: nobody sealed the session's keys for this bot (is a member in the session?)")
			}
			select {
			case <-ctx.Done():
				return media.MediaKeys{}, ctx.Err()
			case <-time.After(time.Second):
			}
		}
	})
}

func fetchSealed(ctx context.Context, client *http.Client, keyURL string, token TokenSource, sessionID string,
	knownEpoch *int64) (media.SealedKeys, bool, error) {
	bearer, err := token(ctx)
	if err != nil {
		return media.SealedKeys{}, false, err
	}
	body, err := media.MarshalWire(struct {
		SessionID  string `json:"session_id"`
		KnownEpoch *int64 `json:"known_epoch"`
		Sealed     bool   `json:"sealed"`
	}{sessionID, knownEpoch, true})
	if err != nil {
		return media.SealedKeys{}, false, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, keyURL, bytes.NewReader(body))
	if err != nil {
		return media.SealedKeys{}, false, err
	}
	request.Header.Set("Authorization", "Bearer "+bearer)
	request.Header.Set("Content-Type", "application/json")
	response, err := client.Do(request)
	if err != nil {
		return media.SealedKeys{}, false, err
	}
	defer response.Body.Close()
	data, err := io.ReadAll(io.LimitReader(response.Body, 64<<10))
	if err != nil {
		return media.SealedKeys{}, false, err
	}
	if response.StatusCode == http.StatusTooManyRequests ||
		(response.StatusCode == http.StatusConflict && bytes.Contains(data, []byte(`"keys_pending"`))) {
		return media.SealedKeys{}, true, nil
	}
	if response.StatusCode != http.StatusOK {
		return media.SealedKeys{}, false, fmt.Errorf("participant: key URL answered %d: %s", response.StatusCode, bytes.TrimSpace(data))
	}
	var document media.SealedKeys
	if err := media.UnmarshalStrict(data, &document); err != nil {
		return media.SealedKeys{}, false, fmt.Errorf("participant: invalid sealed key document: %w", err)
	}
	return document, false, nil
}

var baseKeyPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)

// ValidateKeys checks a key document against spec 7.6 for sessionID.
func ValidateKeys(document media.MediaKeys, sessionID string) error {
	switch {
	case document.SchemaVersion != media.KeysSchema:
		return errors.New("participant: key document schema_version")
	case document.SessionID != sessionID:
		return errors.New("participant: key document for another session")
	case document.CipherSuite != media.SFrameCipherSuite:
		return errors.New("participant: key document cipher_suite")
	case document.SenderIndex < 0 || document.SenderIndex > 0xffff || document.SenderSlot < 0 || document.SenderSlot > 0xffff:
		return errors.New("participant: key document sender pair")
	case len(document.Keys) < 1 || len(document.Keys) > 4:
		return errors.New("participant: key document keys")
	case document.RefreshAfterMS < 1000 || document.RefreshAfterMS > 3_600_000:
		return errors.New("participant: key document refresh_after_ms")
	}
	current := false
	for _, key := range document.Keys {
		if key.Epoch < 0 || !baseKeyPattern.MatchString(key.BaseKey) {
			return errors.New("participant: key document base key")
		}
		current = current || key.Epoch == document.CurrentEpoch
	}
	if !current {
		return errors.New("participant: key document misses current_epoch")
	}
	return nil
}

// instanceStart is the random 24-bit start of this process's encryptor instances (spec 7.3).
var instanceStart = func() uint32 {
	var buffer [4]byte
	_, _ = rand.Read(buffer[:])
	return binary.BigEndian.Uint32(buffer[:]) & 0xffffff
}()

// preferredTrack is the track number of spec 7.3 for the first encryptor of a source
// (camera 0, microphone 1, screen 2, screen_audio 3); other encryptors take 4 upward.
func preferredTrack(source string) (uint32, bool) {
	switch source {
	case "camera":
		return 0, true
	case "microphone":
		return 1, true
	case "screen":
		return 2, true
	case "screen_audio":
		return 3, true
	}
	return 0, false
}

// maxTrackNumbers bounds the encryptors of one sender pair (the 24-bit instance field).
const maxTrackNumbers = 1 << 24

// keyManager holds the SFrame keys of one e2ee session: it installs every epoch on the
// receivers at once, switches senders 1,000 ms after a new epoch and drops older epochs
// 5,000 ms later (spec 7.5). It keeps the sender pair of its first document.
//
// It is the session's key context and owns its receive state (spec 7.5 "Receiver lifetime",
// S40): one bounded receiver per codec (SFrameSessionReceivers), shared by every receive slot
// of every subscriber connection and kept across reconnects, so a frame received before a
// reconnect is refused as a replay after it. Only a new session (a new Participant, hence a new
// key manager) starts fresh receivers.
type keyManager struct {
	provider  KeyProvider
	sessionID string
	log       *slog.Logger

	mu          sync.Mutex
	havePair    bool
	senderIndex uint16
	senderSlot  uint16
	baseKeys    map[uint64][]byte
	receive     *media.SFrameSessionReceivers
	current     uint64
	haveCurrent bool
	sendEpoch   uint64
	haveSend    bool
	refresh     time.Duration
	lastFetch   time.Time
	timers      map[*time.Timer]struct{}
	tracks      map[uint32]bool // track numbers used by this sender pair, never reused
	nextTrack   uint32
	closed      bool
	wake        chan struct{}
}

func newKeyManager(provider KeyProvider, sessionID string, log *slog.Logger) *keyManager {
	return &keyManager{provider: provider, sessionID: sessionID, log: log, baseKeys: map[uint64][]byte{},
		receive: media.NewSFrameSessionReceivers(sessionID, 0, 0), refresh: 30 * time.Second, wake: make(chan struct{}, 1),
		timers: map[*time.Timer]struct{}{}, tracks: map[uint32]bool{}, nextTrack: 4}
}

// fetch gets and applies one document.
func (manager *keyManager) fetch(ctx context.Context) error {
	manager.mu.Lock()
	var known *int64
	if manager.haveCurrent {
		value := int64(manager.current)
		known = &value
	}
	manager.lastFetch = time.Now()
	manager.mu.Unlock()
	document, err := manager.provider.FetchKeys(ctx, manager.sessionID, known)
	if err != nil {
		return err
	}
	if err := ValidateKeys(document, manager.sessionID); err != nil {
		return err
	}
	manager.apply(document)
	return nil
}

func (manager *keyManager) apply(document media.MediaKeys) {
	manager.mu.Lock()
	defer manager.mu.Unlock()
	if manager.closed {
		return
	}
	if !manager.havePair {
		manager.havePair = true
		manager.senderIndex, manager.senderSlot = uint16(document.SenderIndex), uint16(document.SenderSlot)
	}
	manager.refresh = time.Duration(document.RefreshAfterMS) * time.Millisecond
	for _, key := range document.Keys {
		epoch := uint64(key.Epoch)
		baseKey, _ := hex.DecodeString(key.BaseKey)
		if held, ok := manager.baseKeys[epoch]; ok && bytes.Equal(held, baseKey) {
			continue
		}
		if manager.haveCurrent && epoch+1 < manager.current {
			continue // older than the previous epoch: never reinstalled
		}
		manager.baseKeys[epoch] = baseKey
		// A removed epoch is never installed again (a document fetched again after a reconnect).
		manager.receive.SetEpoch(epoch, baseKey)
	}
	epoch := uint64(document.CurrentEpoch)
	if manager.haveCurrent && epoch <= manager.current {
		return
	}
	first := !manager.haveSend
	manager.current, manager.haveCurrent = epoch, true
	if first {
		manager.sendEpoch, manager.haveSend = epoch, true
	} else {
		manager.schedule(media.SFrameSenderSwitchDelayMS*time.Millisecond, func() {
			if manager.current == epoch && manager.sendEpoch < epoch {
				manager.sendEpoch = epoch
			}
		})
	}
	manager.schedule(media.SFramePreviousEpochGraceMS*time.Millisecond, func() {
		for held := range manager.baseKeys {
			if held < epoch && held < manager.sendEpoch {
				delete(manager.baseKeys, held)
				manager.receive.RemoveEpoch(held)
			}
		}
	})
}

// schedule runs fn under the lock after delay; fired timers leave the set. Call it with mu held.
func (manager *keyManager) schedule(delay time.Duration, fn func()) {
	var timer *time.Timer
	timer = time.AfterFunc(delay, func() {
		manager.mu.Lock()
		defer manager.mu.Unlock()
		delete(manager.timers, timer)
		if !manager.closed {
			fn()
		}
	})
	manager.timers[timer] = struct{}{}
}

// receiver is the session's receiver for codec, the same one for every receive slot and every
// subscriber connection (the ones opened after a reconnect included); nil for a codec
// beam-sframe-v1 does not allow. It already holds every installed epoch.
func (manager *keyManager) receiver(codec string) *media.SFrameReceiver {
	return manager.receive.Receiver(codec)
}

// newSender returns an encryptor for one outbound track. Every encryptor of this sender pair
// gets its own track number (never reused), so no two encryptors share a KID: a second track
// of a source, a re-publication or a custom audio and video pair each take a new number. The
// SFrameSender itself is kept across reconnects, with its counters.
func (manager *keyManager) newSender(codec, source string) (*media.SFrameSender, error) {
	manager.mu.Lock()
	defer manager.mu.Unlock()
	if !manager.havePair {
		return nil, errors.New("participant: no key document yet")
	}
	track, ok := preferredTrack(source)
	if !ok || manager.tracks[track] {
		for manager.tracks[manager.nextTrack] {
			manager.nextTrack++
		}
		if manager.nextTrack >= maxTrackNumbers {
			return nil, errors.New("participant: encryptor instances of this sender pair exhausted; connect again for a new key document")
		}
		track = manager.nextTrack
		manager.nextTrack++
	}
	manager.tracks[track] = true
	instance := (instanceStart + track) & 0xffffff
	return media.NewSFrameSender(codec, manager.senderIndex, manager.senderSlot, instance), nil
}

// sendKey is the epoch and base key senders encrypt with now.
func (manager *keyManager) sendKey() (uint64, []byte, bool) {
	manager.mu.Lock()
	defer manager.mu.Unlock()
	if !manager.haveSend {
		return 0, nil, false
	}
	baseKey, ok := manager.baseKeys[manager.sendEpoch]
	return manager.sendEpoch, baseKey, ok
}

// poke asks the refresh loop for an early fetch (participant left, a frame without key).
func (manager *keyManager) poke() {
	select {
	case manager.wake <- struct{}{}:
	default:
	}
}

// run refetches at refresh_after_ms and when poked, until ctx ends.
func (manager *keyManager) run(ctx context.Context) {
	backoff := time.Second
	for {
		manager.mu.Lock()
		wait := manager.refresh
		manager.mu.Unlock()
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		case <-manager.wake:
			timer.Stop()
			manager.mu.Lock()
			recent := time.Since(manager.lastFetch) < 500*time.Millisecond
			manager.mu.Unlock()
			if recent {
				continue
			}
		}
		if err := manager.fetch(ctx); err != nil {
			manager.log.Warn("media keys: fetch failed", "error", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			if backoff < 30*time.Second {
				backoff *= 2
			}
			manager.poke()
			continue
		}
		backoff = time.Second
	}
}

func (manager *keyManager) close() {
	manager.mu.Lock()
	defer manager.mu.Unlock()
	manager.closed = true
	for timer := range manager.timers {
		timer.Stop()
	}
	manager.timers = map[*time.Timer]struct{}{}
}
