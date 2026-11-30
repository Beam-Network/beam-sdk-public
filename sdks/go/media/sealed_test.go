package media

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"os"
	"reflect"
	"testing"
	"time"
)

type sealedCase struct {
	Name      string       `json:"name"`
	Ephemeral string       `json:"ephemeral"`
	NowMS     int64        `json:"now_ms"`
	Epochs    SealedEpochs `json:"epochs"`
	Document  SealedKeys   `json:"document"`
	Keys      MediaKeys    `json:"keys"`
}

type sealedRefused struct {
	Name      string     `json:"name"`
	SealKey   string     `json:"seal_key"`
	SessionID string     `json:"session_id"`
	NowMS     int64      `json:"now_ms"`
	Document  SealedKeys `json:"document"`
}

type sealedVectors struct {
	Schema    string          `json:"schema"`
	SealKey   string          `json:"seal_key"`
	PublicKey string          `json:"public_key"`
	SessionID string          `json:"session_id"`
	Cases     []sealedCase    `json:"cases"`
	Refused   []sealedRefused `json:"refused"`
}

const vectorsPath = "testdata/sealed-keys-v1.json"

// makeVectors builds the shared vectors (WRITE_SEALED_VECTORS=1 writes them).
func makeVectors(t *testing.T) sealedVectors {
	b64 := base64.RawURLEncoding
	sealKey := make([]byte, 32)
	for i := range sealKey {
		sealKey[i] = byte(i + 1)
	}
	public, err := SealPublicKey(sealKey)
	if err != nil {
		t.Fatal(err)
	}
	const session = "msn_test0000000000000000000000"
	const at = int64(1_798_761_600_000)
	vectors := sealedVectors{Schema: "beam-media-sealed-keys/v1 test vectors (docs/media-bots.md)",
		SealKey: b64.EncodeToString(sealKey), PublicKey: b64.EncodeToString(public), SessionID: session}
	for index, input := range []struct {
		name   string
		epochs SealedEpochs
	}{
		{"two epochs", SealedEpochs{CurrentEpoch: 7, SealedAtMS: at, Keys: []EpochKey{
			{Epoch: 7, BaseKey: "00112233445566778899aabbccddeeff"}, {Epoch: 6, BaseKey: "ffeeddccbbaa99887766554433221100"}}}},
		{"first epoch", SealedEpochs{CurrentEpoch: 1, SealedAtMS: at, Keys: []EpochKey{
			{Epoch: 1, BaseKey: "0123456789abcdef0123456789abcdef"}}}},
	} {
		ephemeral := bytes.Repeat([]byte{byte(0x40 + index)}, 32)
		sealed, err := SealKeys(public, session, input.epochs, ephemeral)
		if err != nil {
			t.Fatal(err)
		}
		document := SealedKeys{SchemaVersion: SealedKeysSchema, SessionID: session, SenderIndex: 1, SenderSlot: 42,
			RefreshAfterMS: 2000, Sealed: sealed}
		keys := MediaKeys{SchemaVersion: KeysSchema, SessionID: session, CipherSuite: SFrameCipherSuite, SenderIndex: 1,
			SenderSlot: 42, CurrentEpoch: input.epochs.CurrentEpoch, Keys: input.epochs.Keys, RefreshAfterMS: 2000}
		vectors.Cases = append(vectors.Cases, sealedCase{Name: input.name, Ephemeral: hex.EncodeToString(ephemeral),
			NowMS: at + 60_000, Epochs: input.epochs, Document: document, Keys: keys})
	}
	good := vectors.Cases[0].Document
	other := bytes.Repeat([]byte{9}, 32)
	tampered := good
	raw, _ := b64.DecodeString(good.Sealed)
	raw[len(raw)-1] ^= 1
	tampered.Sealed = b64.EncodeToString(raw)
	schema := good
	schema.SchemaVersion = KeysSchema
	otherSession := good
	otherSession.SessionID = "msn_test0000000000000000000001"
	vectors.Refused = []sealedRefused{
		{"another seal key", b64.EncodeToString(other), session, at, good},
		{"another session", vectors.SealKey, otherSession.SessionID, at, otherSession},
		{"tampered", vectors.SealKey, session, at, tampered},
		{"schema", vectors.SealKey, session, at, schema},
		{"sealed too long ago", vectors.SealKey, session, at + 11*60_000, good},
		{"sealed in the future", vectors.SealKey, session, at - 11*60_000, good},
	}
	return vectors
}

// The vectors are shared with the Python kit (sdks/python/tests/vectors/sealed-keys-v1.json)
// and beam-media's browsers.
func TestSealedKeysVectors(t *testing.T) {
	made := makeVectors(t)
	if os.Getenv("WRITE_SEALED_VECTORS") == "1" {
		data, _ := json.MarshalIndent(made, "", "  ")
		if err := os.WriteFile(vectorsPath, append(data, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	data, err := os.ReadFile(vectorsPath)
	if err != nil {
		t.Fatal(err)
	}
	var vectors sealedVectors
	if err := json.Unmarshal(data, &vectors); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(vectors, made) {
		t.Fatal("testdata differs from the vectors this code makes")
	}
	key, err := ParseSealKey(vectors.SealKey)
	if err != nil {
		t.Fatal(err)
	}
	for _, vector := range vectors.Cases {
		opened, err := OpenSealedKeys(vector.Document, key, vectors.SessionID, time.UnixMilli(vector.NowMS))
		if err != nil || !reflect.DeepEqual(opened, vector.Keys) {
			t.Fatalf("%s: opened %+v, %v", vector.Name, opened, err)
		}
	}
	for _, vector := range vectors.Refused {
		key, err := ParseSealKey(vector.SealKey)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := OpenSealedKeys(vector.Document, key, vector.SessionID, time.UnixMilli(vector.NowMS)); err == nil {
			t.Fatalf("%s: opened", vector.Name)
		}
	}
}

func TestSealKeysFreshEphemeral(t *testing.T) {
	key := bytes.Repeat([]byte{3}, 32)
	public, _ := SealPublicKey(key)
	epochs := SealedEpochs{CurrentEpoch: 3, SealedAtMS: time.Now().UnixMilli(),
		Keys: []EpochKey{{Epoch: 3, BaseKey: "00112233445566778899aabbccddeeff"}}}
	first, _ := SealKeys(public, "msn_a", epochs, nil)
	second, _ := SealKeys(public, "msn_a", epochs, nil)
	if first == second {
		t.Fatal("two seals with the same ephemeral key")
	}
	document := SealedKeys{SchemaVersion: SealedKeysSchema, SessionID: "msn_a", RefreshAfterMS: 2000, Sealed: first}
	if opened, err := OpenSealedKeys(document, key, "msn_a", time.Now()); err != nil || opened.CurrentEpoch != 3 {
		t.Fatalf("%+v %v", opened, err)
	}
	for _, bad := range []string{"", "AAAA", "x", "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA=", "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyB"} {
		if _, err := ParseSealKey(bad); err == nil {
			t.Fatalf("seal key %q accepted", bad)
		}
	}
}
