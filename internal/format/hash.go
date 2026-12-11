package format

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
)

var ErrInvalidHash = errors.New("format: invalid sha256 hex")

// Hash is a SHA-256 digest. Its text form is 64 lowercase hex digits.
type Hash [sha256.Size]byte

func SumSHA256(b []byte) Hash { return sha256.Sum256(b) }

func (h Hash) String() string { return hex.EncodeToString(h[:]) }

func (h Hash) IsZero() bool { return h == Hash{} }

func ParseHash(s string) (Hash, error) {
	var h Hash
	if len(s) != 2*len(h) {
		return h, fmt.Errorf("%w: length %d", ErrInvalidHash, len(s))
	}
	for i := 0; i < len(s); i++ {
		if c := s[i]; (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return h, fmt.Errorf("%w: %q is not lowercase hex", ErrInvalidHash, c)
		}
	}
	_, err := hex.Decode(h[:], []byte(s))
	return h, err
}

func (h Hash) MarshalText() ([]byte, error) { return []byte(h.String()), nil }

func (h *Hash) UnmarshalText(b []byte) error {
	v, err := ParseHash(string(b))
	if err != nil {
		return err
	}
	*h = v
	return nil
}

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// CRC32C is the Castagnoli CRC used for framing checks inside segments.
func CRC32C(b []byte) uint32 { return crc32.Checksum(b, castagnoli) }
