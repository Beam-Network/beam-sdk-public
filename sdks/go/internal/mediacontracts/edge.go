package mediacontracts

import (
	"crypto/sha256"
	"encoding/base32"
	"errors"
	"regexp"
	"strings"
)

// Edge host names (docs/media-delivery.md section 13): every browser-facing media Worker is
// reachable as <label>.edge.<BEAM_MEDIA_EDGE_DOMAIN>. The label is the Worker id itself when
// it already is a plain DNS label, else "x-" and the lowercase base32 of the first 20 bytes
// of SHA-256(worker id).

var (
	dnsLabelPattern = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)
	hostnamePattern = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?(\.[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?)+$`)
	ErrEdgeDomain   = errors.New("mediacontracts: invalid edge domain")
)

// EdgeLabel returns the DNS label of a Worker.
func EdgeLabel(workerID string) string {
	if dnsLabelPattern.MatchString(workerID) && !strings.HasPrefix(workerID, "x-") &&
		!(len(workerID) >= 4 && workerID[2:4] == "--") {
		return workerID
	}
	digest := sha256.Sum256([]byte(workerID))
	encoded := base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(digest[:20])
	return "x-" + strings.ToLower(encoded)
}

// ValidHostname reports whether value is a lowercase LDH host name with at least two labels.
func ValidHostname(value string) bool {
	return len(value) <= 253 && hostnamePattern.MatchString(value)
}

// EdgeHostname returns <label>.edge.<domain>.
func EdgeHostname(workerID, domain string) (string, error) {
	if !ValidHostname(domain) {
		return "", ErrEdgeDomain
	}
	host := EdgeLabel(workerID) + ".edge." + domain
	if !ValidHostname(host) {
		return "", ErrEdgeDomain
	}
	return host, nil
}
