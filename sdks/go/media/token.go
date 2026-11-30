package media

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"strings"
	"time"
)

// DefaultTokenTTL is the lifetime of tokens minted without TTL: tokens are checked when a
// connection starts, so minutes suffice and revocations expire quickly.
const DefaultTokenTTL = 10 * time.Minute

// SignerOptions configures a Signer.
type SignerOptions struct {
	// ProjectID is the Media API project (mprj_…), the token's project claim.
	ProjectID string
	// KeyID is the kid the public key was registered under.
	KeyID string
	// PrivateKey is the project's Ed25519 key (see ParseSigningKey for text forms).
	PrivateKey ed25519.PrivateKey
	// Audience is the project's token_audience (default beam-media).
	Audience string
	// DefaultTTL applies when a mint gives no TTL (default 10 minutes, at most 24 h).
	DefaultTTL time.Duration
	// Now is the clock (default time.Now).
	Now func() time.Time
}

// MintOptions are the per-user claims of a token.
type MintOptions struct {
	// Session is the media session id (msn_…), or a recording id (mrec_…) for VOD playback.
	Session string
	Role    string
	// Identity is the customer's user id; node:, audit: and member: are reserved.
	Identity string
	Name     *string
	// Tracks restricts published sources (absent: all); never with the subscribe role.
	Tracks []string
	Region *string
	Meta   *string
	// Kind is the participant kind (S63): nil or "human" for people, "bot" for server-side bots
	// (announced even when they only subscribe, may declare recording and transcribing).
	Kind *string
	TTL  time.Duration
	// NotBefore defaults to the issue time.
	NotBefore *time.Time
	// Nonce defaults to 16 random bytes in base64url.
	Nonce string
}

// Signer mints beam-media-token/v1 tokens with one project key. The same claims and key give
// byte-identical tokens in every Beam SDK (canonical claim order, spec 5.3).
type Signer struct {
	projectID  string
	keyID      string
	audience   string
	key        ed25519.PrivateKey
	defaultTTL time.Duration
	now        func() time.Time
}

// NewSigner checks the options and returns a Signer.
func NewSigner(options SignerOptions) (*Signer, error) {
	if len(options.PrivateKey) != ed25519.PrivateKeySize {
		return nil, errors.New("media: the signer needs an Ed25519 private key")
	}
	if options.ProjectID == "" || options.KeyID == "" {
		return nil, errors.New("media: the signer needs ProjectID and KeyID")
	}
	signer := &Signer{projectID: options.ProjectID, keyID: options.KeyID, audience: options.Audience,
		key: options.PrivateKey, defaultTTL: options.DefaultTTL, now: options.Now}
	if signer.audience == "" {
		signer.audience = DefaultTokenAudience
	}
	if signer.defaultTTL == 0 {
		signer.defaultTTL = DefaultTokenTTL
	}
	if signer.defaultTTL < time.Second || signer.defaultTTL > TokenMaxLifetimeSeconds*time.Second {
		return nil, fmt.Errorf("media: DefaultTTL must be between 1 s and %d s", TokenMaxLifetimeSeconds)
	}
	if signer.now == nil {
		signer.now = time.Now
	}
	return signer, nil
}

// PublicKey is the signer's public key in unpadded base64url, as registered with the Media API.
func (signer *Signer) PublicKey() string {
	return B64URL(signer.key.Public().(ed25519.PublicKey))
}

// KeyID is the kid of the signer's key.
func (signer *Signer) KeyID() string { return signer.keyID }

// ProjectID is the project the signer mints for.
func (signer *Signer) ProjectID() string { return signer.projectID }

// Audience is the aud claim the signer writes.
func (signer *Signer) Audience() string { return signer.audience }

// Claims returns the claims a mint of options would sign now (validated by Mint).
func (signer *Signer) Claims(options MintOptions) (TokenClaims, error) {
	ttl := options.TTL
	if ttl == 0 {
		ttl = signer.defaultTTL
	}
	issued := signer.now().Unix()
	nonce := options.Nonce
	if nonce == "" {
		var err error
		if nonce, err = RandomNonce(); err != nil {
			return TokenClaims{}, err
		}
	}
	claims := TokenClaims{Audience: signer.audience, KeyID: signer.keyID, Project: signer.projectID,
		Session: options.Session, Role: options.Role, Identity: options.Identity, Name: options.Name,
		Tracks: options.Tracks, Region: options.Region, Meta: options.Meta, Kind: options.Kind, IssuedAt: issued,
		Expires: issued + int64(ttl/time.Second), Nonce: nonce}
	if options.NotBefore != nil {
		nbf := options.NotBefore.Unix()
		claims.NotBefore = &nbf
	}
	return claims, nil
}

// Mint signs a token; a claim breaking spec 5.2 gives a *TokenError (token_claims_invalid).
func (signer *Signer) Mint(options MintOptions) (string, TokenClaims, error) {
	claims, err := signer.Claims(options)
	if err != nil {
		return "", TokenClaims{}, err
	}
	token, err := MintToken(claims, signer.key)
	return token, claims, err
}

// MintClaims signs complete claims (their kid must be the signer's).
func (signer *Signer) MintClaims(claims TokenClaims) (string, error) {
	if claims.KeyID != signer.keyID {
		return "", errors.New("media: claims name another kid")
	}
	return MintToken(claims, signer.key)
}

// RandomNonce draws a token nonce: 16 random bytes in unpadded base64url.
func RandomNonce() (string, error) {
	buffer := make([]byte, 16)
	if _, err := rand.Read(buffer); err != nil {
		return "", err
	}
	return B64URL(buffer), nil
}

// GenerateSigningKey creates a project key pair; register the base64url public key with
// Client.AddSigningKey and keep the private key in your secret store.
func GenerateSigningKey() (ed25519.PrivateKey, string, error) {
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, "", err
	}
	return private, B64URL(public), nil
}

// ParseSigningKey reads an Ed25519 private key from a 32-byte seed in hex (64 characters) or
// unpadded base64url, or a PKCS #8 PEM block.
func ParseSigningKey(text string) (ed25519.PrivateKey, error) {
	text = strings.TrimSpace(text)
	if strings.HasPrefix(text, "-----BEGIN") {
		block, _ := pem.Decode([]byte(text))
		if block == nil {
			return nil, errors.New("media: invalid PEM")
		}
		parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
		if err != nil {
			return nil, err
		}
		key, ok := parsed.(ed25519.PrivateKey)
		if !ok {
			return nil, errors.New("media: the PEM key is not Ed25519")
		}
		return key, nil
	}
	if len(text) == 64 {
		if seed, err := hex.DecodeString(text); err == nil {
			return ed25519.NewKeyFromSeed(seed), nil
		}
	}
	if seed, err := DecodeB64URL(text); err == nil && len(seed) == ed25519.SeedSize {
		return ed25519.NewKeyFromSeed(seed), nil
	}
	return nil, errors.New("media: the key is neither a PEM, 64 hex characters nor a base64url seed")
}
