package wire

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
)

const (
	maxID    = 249
	maxTopic = maxID - len(".g65535")
)

func every(s string, ok func(c byte) bool) bool {
	for i := range len(s) {
		if !ok(s[i]) {
			return false
		}
	}
	return true
}

func isDigit(c byte) bool    { return '0' <= c && c <= '9' }
func isLowerHex(c byte) bool { return isDigit(c) || 'a' <= c && c <= 'f' }

func validID(s string) bool {
	return len(s) >= 1 && len(s) <= maxID && s != "." && s != ".." && every(s, func(c byte) bool {
		return isDigit(c) || 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || c == '.' || c == '_' || c == '-'
	})
}

func validTopic(s string) bool { return validID(s) && len(s) <= maxTopic }

// validULID accepts 26 digits of Crockford base32 that fit in 128 bits.
func validULID(s string) bool {
	return len(s) == 26 && s[0] <= '7' && every(s, func(c byte) bool {
		return isDigit(c) || 'A' <= c && c <= 'Z' && !strings.ContainsRune("ILOU", rune(c))
	})
}

type UUID [16]byte

func (u UUID) String() string {
	h := hex.EncodeToString(u[:])
	return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}

func parseUUID(s string) (UUID, bool) {
	var u UUID
	digits := strings.ReplaceAll(s, "-", "")
	if len(digits) != 32 || !every(digits, isLowerHex) {
		return u, false
	}
	if _, err := hex.Decode(u[:], []byte(digits)); err != nil {
		return u, false
	}
	return u, u.String() == s && u != UUID{}
}

type Hash [sha256.Size]byte

func Sum(b []byte) Hash { return sha256.Sum256(b) }

func (h Hash) String() string { return hex.EncodeToString(h[:]) }

func parseHash(s string) (Hash, bool) {
	var h Hash
	if len(s) != 2*len(h) || !every(s, isLowerHex) {
		return h, false
	}
	_, err := hex.Decode(h[:], []byte(s))
	return h, err == nil
}

func (h Hash) MarshalText() ([]byte, error) { return []byte(h.String()), nil }

func (h *Hash) UnmarshalText(b []byte) error {
	v, ok := parseHash(string(b))
	if !ok {
		return fmt.Errorf("%q is not a SHA-256", b)
	}
	*h = v
	return nil
}

func (u UUID) MarshalText() ([]byte, error) { return []byte(u.String()), nil }

func (u *UUID) UnmarshalText(b []byte) error {
	v, ok := parseUUID(string(b))
	if !ok {
		return fmt.Errorf("%q is not a UUID", b)
	}
	*u = v
	return nil
}
