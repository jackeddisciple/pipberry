package store

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"unicode/utf8"
)

// Condition guards a Put. The zero value is IfAbsent, the safe default:
// overwriting needs an explicit Unconditional or IfMatch.
type Condition struct {
	kind condKind
	etag string
}

type condKind uint8

const (
	condIfAbsent condKind = iota
	condIfMatch
	condUnconditional
)

func IfAbsent() Condition { return Condition{} }

func IfMatch(etag string) Condition { return Condition{kind: condIfMatch, etag: etag} }

func Unconditional() Condition { return Condition{kind: condUnconditional} }

func (c Condition) IsIfAbsent() bool { return c.kind == condIfAbsent }

func (c Condition) IsUnconditional() bool { return c.kind == condUnconditional }

func (c Condition) ETag() (string, bool) { return c.etag, c.kind == condIfMatch }

func (c Condition) Validate() error {
	if c.kind == condIfMatch && c.etag == "" {
		return errors.New("store: if-match needs an etag")
	}
	return nil
}

func (c Condition) String() string {
	switch c.kind {
	case condIfMatch:
		return "if-match " + c.etag
	case condUnconditional:
		return "unconditional"
	default:
		return "if-absent"
	}
}

// ByteRange selects Len bytes starting at Off.
type ByteRange struct {
	Off, Len int64
}

func (r ByteRange) Validate() error {
	if r.Off < 0 || r.Len <= 0 || r.Off > math.MaxInt64-r.Len {
		return fmt.Errorf("store: invalid byte range off=%d len=%d", r.Off, r.Len)
	}
	return nil
}

// Header is the HTTP Range header value; the end is inclusive.
func (r ByteRange) Header() string {
	return fmt.Sprintf("bytes=%d-%d", r.Off, r.Off+r.Len-1)
}

// MaxKeyLen is the S3 limit on key length in bytes.
const MaxKeyLen = 1024

// ValidateKey accepts keys that behave identically on every supported
// provider: UTF-8, no control characters, no empty, "." or ".." segments.
func ValidateKey(key string) error {
	if key == "" {
		return errors.New("store: empty key")
	}
	if err := ValidatePrefix(key); err != nil {
		return err
	}
	for seg := range strings.SplitSeq(key, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("store: key %q has an empty, . or .. segment", key)
		}
	}
	return nil
}

// ValidatePrefix checks a List prefix or StartAfter value.
func ValidatePrefix(p string) error {
	if len(p) > MaxKeyLen {
		return fmt.Errorf("store: key of %d bytes exceeds %d", len(p), MaxKeyLen)
	}
	if !utf8.ValidString(p) {
		return fmt.Errorf("store: key %q is not valid UTF-8", p)
	}
	if strings.HasPrefix(p, "/") {
		return fmt.Errorf("store: key %q starts with /", p)
	}
	for i := 0; i < len(p); i++ {
		if c := p[i]; c < 0x20 || c == 0x7f {
			return fmt.Errorf("store: key %q has control byte %#x", p, c)
		}
	}
	return nil
}
