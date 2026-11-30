package media

import (
	"crypto/ecdh"
	"encoding/base64"
	"errors"
	"fmt"
	"time"

	mc "github.com/Beam-Network/beam-sdk-public/sdks/go/internal/mediacontracts"
)

// Sealed key documents (beam-media-sealed-keys/v1, docs/media-bots.md): an e2ee session's
// keys made where the key URL's server cannot read them (in the participants' browsers, say),
// sealed for one bot. The bot holds an X25519 private key, its seal key; the participants
// seal to its public key, which they learn from each other, never from the server. The server
// hands out the sealed keys and the bot's sender pair; the bot opens them into an ordinary
// beam-media-keys/v1 document.
//
//	plaintext = {"current_epoch": n, "keys": [{"epoch": n, "base_key": "<32 hex>"}, …],
//	             "sealed_at_ms": <unix ms>}
//	sealed    = base64url(HPKE base mode, DHKEM(X25519, HKDF-SHA256), HKDF-SHA256,
//	            AES-128-GCM (RFC 9180): enc || ciphertext; info = "beam-media-sealed-keys/v1",
//	            aad = session_id)
//
// A document sealed longer ago than SealedKeysMaxAge is refused: a server cannot hand a
// starting bot keys of an epoch the session left long ago.

// SealedKeysSchema is the schema_version of a sealed key document.
const SealedKeysSchema = "beam-media-sealed-keys/v1"

// SealedKeysMaxAge is how old (or how far in the future, clocks differ) sealed keys may be.
var SealedKeysMaxAge = 10 * time.Minute

// SealedKeys is what a key URL answers a sealed key provider.
type SealedKeys struct {
	SchemaVersion  string `json:"schema_version"`
	SessionID      string `json:"session_id"`
	SenderIndex    int64  `json:"sender_index"`
	SenderSlot     int64  `json:"sender_slot"`
	RefreshAfterMS int64  `json:"refresh_after_ms"`
	// Sealed is base64url (no padding) of the HPKE enc (32 bytes) and ciphertext.
	Sealed string `json:"sealed"`
}

// SealedEpochs is the plaintext of SealedKeys.Sealed.
type SealedEpochs struct {
	CurrentEpoch int64      `json:"current_epoch"`
	Keys         []EpochKey `json:"keys"`
	SealedAtMS   int64      `json:"sealed_at_ms"`
}

var sealB64 = base64.RawURLEncoding.Strict()

// ParseSealKey decodes a seal key: an X25519 private key, 32 bytes, base64url without padding.
func ParseSealKey(text string) ([]byte, error) {
	key, err := sealB64.DecodeString(text)
	if err != nil || len(key) != 32 {
		return nil, errors.New("media: a seal key is 32 bytes, base64url without padding")
	}
	return key, nil
}

// SealPublicKey is the X25519 public key participants seal to for the holder of sealKey.
func SealPublicKey(sealKey []byte) ([]byte, error) {
	key, err := ecdh.X25519().NewPrivateKey(sealKey)
	if err != nil {
		return nil, errors.New("media: a seal key is 32 bytes")
	}
	return key.PublicKey().Bytes(), nil
}

// SealKeys seals epochs to a bot's X25519 public key in sessionID. ephemeral is nil (a fresh
// key) except in test vectors.
func SealKeys(publicKey []byte, sessionID string, epochs SealedEpochs, ephemeral []byte) (string, error) {
	plaintext, err := MarshalWire(epochs)
	if err != nil {
		return "", err
	}
	var sealed []byte
	if ephemeral == nil {
		sealed, err = mc.HPKESeal(publicKey, []byte(SealedKeysSchema), []byte(sessionID), plaintext)
	} else {
		sealed, err = mc.HPKESealDeterministic(ephemeral, publicKey, []byte(SealedKeysSchema), []byte(sessionID), plaintext)
	}
	if err != nil {
		return "", fmt.Errorf("media: seal: %w", err)
	}
	return sealB64.EncodeToString(sealed), nil
}

// OpenSealedKeys checks a sealed key document for sessionID, opens it with sealKey and
// returns the beam-media-keys/v1 document it stands for (not yet validated: participants
// check it as any other). now is the time to judge its age by.
func OpenSealedKeys(document SealedKeys, sealKey []byte, sessionID string, now time.Time) (MediaKeys, error) {
	switch {
	case document.SchemaVersion != SealedKeysSchema:
		return MediaKeys{}, errors.New("media: sealed key document schema_version")
	case document.SessionID != sessionID:
		return MediaKeys{}, errors.New("media: sealed key document for another session")
	}
	data, err := sealB64.DecodeString(document.Sealed)
	if err != nil {
		return MediaKeys{}, errors.New("media: sealed key document: sealed is not base64url")
	}
	plaintext, err := mc.HPKEOpen(sealKey, []byte(SealedKeysSchema), []byte(sessionID), data)
	if err != nil {
		return MediaKeys{}, errors.New("media: sealed key document does not open with this seal key")
	}
	var epochs SealedEpochs
	if err := UnmarshalStrict(plaintext, &epochs); err != nil {
		return MediaKeys{}, fmt.Errorf("media: sealed key document plaintext: %w", err)
	}
	age := now.Sub(time.UnixMilli(epochs.SealedAtMS))
	if age > SealedKeysMaxAge || age < -SealedKeysMaxAge {
		return MediaKeys{}, fmt.Errorf("media: sealed key document sealed %s ago (at most %s)", age.Round(time.Second), SealedKeysMaxAge)
	}
	return MediaKeys{SchemaVersion: KeysSchema, SessionID: sessionID, CipherSuite: SFrameCipherSuite,
		SenderIndex: document.SenderIndex, SenderSlot: document.SenderSlot, CurrentEpoch: epochs.CurrentEpoch,
		Keys: epochs.Keys, RefreshAfterMS: document.RefreshAfterMS}, nil
}
