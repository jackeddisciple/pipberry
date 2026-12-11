package format

import (
	"encoding/hex"
	"errors"
	"fmt"
)

var (
	ErrInvalidID   = errors.New("format: invalid identifier")
	ErrInvalidULID = errors.New("format: invalid ULID")
	ErrInvalidUUID = errors.New("format: invalid UUID")
)

const MaxIDLen = 249

// ValidateID checks cluster, commit group, topic and agent identifiers. They
// appear inside object keys, so the alphabet is kept key-safe.
func ValidateID(s string) error {
	if len(s) == 0 || len(s) > MaxIDLen {
		return fmt.Errorf("%w: length %d not in 1..%d", ErrInvalidID, len(s), MaxIDLen)
	}
	if s == "." || s == ".." {
		return fmt.Errorf("%w: %q", ErrInvalidID, s)
	}
	for i := 0; i < len(s); i++ {
		if !isIDByte(s[i]) {
			return fmt.Errorf("%w: %q has byte %q", ErrInvalidID, s, s[i])
		}
	}
	return nil
}

func isIDByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '_' || c == '-'
}

const crockford = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

// ULIDLen is the length of a ULID string: 48-bit milliseconds plus 80 bits of
// entropy in Crockford base32.
const ULIDLen = 26

// NewULID builds a ULID from a millisecond timestamp and caller-supplied
// entropy, so deterministic environments produce reproducible IDs.
func NewULID(ms uint64, entropy [10]byte) string {
	var b [16]byte
	for i := 5; i >= 0; i-- {
		b[i] = byte(ms)
		ms >>= 8
	}
	copy(b[6:], entropy[:])
	var out [ULIDLen]byte
	// 128 bits in 26 five-bit groups; the first group holds only 3 bits.
	hi := uint64(b[0])<<56 | uint64(b[1])<<48 | uint64(b[2])<<40 | uint64(b[3])<<32 |
		uint64(b[4])<<24 | uint64(b[5])<<16 | uint64(b[6])<<8 | uint64(b[7])
	lo := uint64(b[8])<<56 | uint64(b[9])<<48 | uint64(b[10])<<40 | uint64(b[11])<<32 |
		uint64(b[12])<<24 | uint64(b[13])<<16 | uint64(b[14])<<8 | uint64(b[15])
	for i := ULIDLen - 1; i >= 0; i-- {
		out[i] = crockford[lo&31]
		lo = lo>>5 | hi<<59
		hi >>= 5
	}
	return string(out[:])
}

func ValidateULID(s string) error {
	if len(s) != ULIDLen {
		return fmt.Errorf("%w: length %d", ErrInvalidULID, len(s))
	}
	if s[0] > '7' {
		return fmt.Errorf("%w: overflows 128 bits", ErrInvalidULID)
	}
	for i := 0; i < len(s); i++ {
		if !isCrockford(s[i]) {
			return fmt.Errorf("%w: %q", ErrInvalidULID, s)
		}
	}
	return nil
}

func isCrockford(c byte) bool {
	return c >= '0' && c <= '9' || c >= 'A' && c <= 'Z' && c != 'I' && c != 'L' && c != 'O' && c != 'U'
}

// UUID is a 16-byte identifier, used for producer IDs (UUIDv7, client generated).
// Its text form is lowercase 8-4-4-4-12.
type UUID [16]byte

func (u UUID) String() string {
	var b [36]byte
	hex.Encode(b[0:8], u[0:4])
	b[8] = '-'
	hex.Encode(b[9:13], u[4:6])
	b[13] = '-'
	hex.Encode(b[14:18], u[6:8])
	b[18] = '-'
	hex.Encode(b[19:23], u[8:10])
	b[23] = '-'
	hex.Encode(b[24:36], u[10:16])
	return string(b[:])
}

func ParseUUID(s string) (UUID, error) {
	var u UUID
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return u, fmt.Errorf("%w: %q", ErrInvalidUUID, s)
	}
	digits := s[0:8] + s[9:13] + s[14:18] + s[19:23] + s[24:36]
	for i := 0; i < len(digits); i++ {
		if c := digits[i]; (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return u, fmt.Errorf("%w: %q is not lowercase hex", ErrInvalidUUID, s)
		}
	}
	_, err := hex.Decode(u[:], []byte(digits))
	return u, err
}

func (u UUID) MarshalText() ([]byte, error) { return []byte(u.String()), nil }

func (u *UUID) UnmarshalText(b []byte) error {
	v, err := ParseUUID(string(b))
	if err != nil {
		return err
	}
	*u = v
	return nil
}
