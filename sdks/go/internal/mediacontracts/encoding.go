// Package mediacontracts is the Go reference implementation of the Beam media contracts
// frozen in docs/media-delivery.md: beam-media-token/v1, media-topology/v1,
// beam-sframe-v1, the signed media envelopes (beam-media-usage/v1,
// beam-segment-manifest/v1), Standard Webhooks signatures and edge host names.
//
// It uses the Go standard library only, so consuming repositories can vendor the directory as
// is (see packages/media-contracts/MIRRORING.md). Every exported behaviour is pinned by the
// language-neutral vectors in packages/media-contracts/vectors.
package mediacontracts

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"strconv"
)

// B64URL encodes bytes as unpadded base64url (RFC 4648 section 5).
func B64URL(value []byte) string { return base64.RawURLEncoding.EncodeToString(value) }

// DecodeB64URL decodes strict unpadded base64url: no padding, no characters outside the
// alphabet and no non-zero trailing bits (the text must be the canonical encoding).
func DecodeB64URL(value string) ([]byte, error) {
	decoded, err := base64.RawURLEncoding.Strict().DecodeString(value)
	if err != nil {
		return nil, err
	}
	if B64URL(decoded) != value {
		return nil, errors.New("non-canonical base64url")
	}
	return decoded, nil
}

// DecodeHex decodes lowercase hexadecimal only.
func DecodeHex(value string) ([]byte, error) {
	for i := 0; i < len(value); i++ {
		c := value[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return nil, errors.New("hex must be lowercase")
		}
	}
	return hex.DecodeString(value)
}

// marshalCanonical encodes a value with encoding/json without HTML escaping and without the
// trailing newline json.Encoder appends.
func marshalCanonical(value any) ([]byte, error) {
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buffer.Bytes(), []byte("\n")), nil
}

// jsonInteger reads a JSON number the way a JavaScript verifier does: any JSON number form
// is accepted when its value is an integer in [0, 2^53-1].
func jsonInteger(value any) (int64, bool) {
	number, ok := value.(json.Number)
	if !ok {
		return 0, false
	}
	parsed, err := strconv.ParseFloat(string(number), 64)
	if err != nil || math.IsInf(parsed, 0) || math.IsNaN(parsed) || parsed != math.Trunc(parsed) ||
		parsed < 0 || parsed > 9007199254740991 {
		return 0, false
	}
	return int64(parsed), true
}

// decodeObject parses a JSON object keeping numbers as json.Number.
func decodeObject(data []byte) (map[string]any, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	if decoder.More() {
		return nil, errors.New("trailing data after JSON value")
	}
	// A second Decode must hit EOF: no trailing tokens.
	var extra any
	if err := decoder.Decode(&extra); err == nil {
		return nil, errors.New("trailing data after JSON value")
	}
	object, ok := value.(map[string]any)
	if !ok {
		return nil, errors.New("JSON value is not an object")
	}
	return object, nil
}

// topLevelDuplicateKey reports whether a JSON object repeats one of its own keys (nested
// objects are not inspected). JSON parsers keep the last value of a repeated key, so a
// signed payload with duplicates could be read differently by a lenient implementation.
func topLevelDuplicateKey(data []byte) (bool, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return false, errors.New("not an object")
	}
	seen := map[string]bool{}
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return false, err
		}
		key, ok := token.(string)
		if !ok {
			return false, errors.New("bad key")
		}
		if seen[key] {
			return true, nil
		}
		seen[key] = true
		var skip json.RawMessage
		if err := decoder.Decode(&skip); err != nil {
			return false, err
		}
	}
	return false, nil
}
