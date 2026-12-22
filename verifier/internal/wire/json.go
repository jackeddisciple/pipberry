// Package wire reads everything Pipberry stores. It is written from
// docs/formats.md and shares no code with the engine, so a mistake in one of
// the two shows up as a disagreement.
package wire

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"unicode/utf16"
	"unicode/utf8"
)

// ErrNotCanonical marks valid JSON that is not in the one form its hash is
// defined over.
var ErrNotCanonical = errors.New("not in canonical form")

type kind uint8

const (
	null kind = iota
	boolean
	integer
	text
	list
	object
)

func (k kind) String() string {
	return [...]string{"null", "a boolean", "an integer", "a string", "an array", "an object"}[k]
}

// value is one JSON value. raw is its bytes in the document, which are
// canonical because the document is.
type value struct {
	kind  kind
	raw   []byte
	truth bool
	neg   bool
	num   uint64
	str   string
	names []string
	items []value
}

// maxDepth is far more than any record nests.
const maxDepth = 32

// parse reads a document that must be canonical: this grammar has no
// whitespace, no second spelling of a string or number, and one key order.
func parse(b []byte) (value, error) {
	s := scanner{b: b}
	v, err := s.value()
	if err == nil && s.i != len(b) {
		err = s.fail("data after the end")
	}
	if err == nil {
		return v, nil
	}
	if json.Valid(b) {
		return value{}, fmt.Errorf("%w: %w", ErrNotCanonical, err)
	}
	return value{}, fmt.Errorf("not JSON: %w", err)
}

type scanner struct {
	b        []byte
	i, depth int
}

func (s *scanner) fail(format string, args ...any) error {
	return fmt.Errorf("byte %d: %s", s.i, fmt.Sprintf(format, args...))
}

func (s *scanner) peek() byte {
	if s.i < len(s.b) {
		return s.b[s.i]
	}
	return 0
}

func (s *scanner) take(c byte) bool {
	if s.i < len(s.b) && s.b[s.i] == c {
		s.i++
		return true
	}
	return false
}

func (s *scanner) word(w string) bool {
	if len(s.b)-s.i >= len(w) && string(s.b[s.i:s.i+len(w)]) == w {
		s.i += len(w)
		return true
	}
	return false
}

func (s *scanner) value() (v value, err error) {
	start := s.i
	switch c := s.peek(); {
	case c == '{':
		v, err = s.object()
	case c == '[':
		v, err = s.list()
	case c == '"':
		v.kind = text
		v.str, err = s.text()
	case c == '-', c >= '0' && c <= '9':
		v, err = s.integer()
	case s.word("true"):
		v = value{kind: boolean, truth: true}
	case s.word("false"):
		v = value{kind: boolean}
	case s.word("null"):
	default:
		err = s.fail("no value here")
	}
	v.raw = s.b[start:s.i:s.i]
	return v, err
}

func (s *scanner) down() error {
	s.i++
	if s.depth++; s.depth > maxDepth {
		return s.fail("nested deeper than %d", maxDepth)
	}
	return nil
}

func (s *scanner) object() (value, error) {
	v := value{kind: object}
	if err := s.down(); err != nil {
		return v, err
	}
	defer func() { s.depth-- }()
	if s.take('}') {
		return v, nil
	}
	for {
		if s.peek() != '"' {
			return v, s.fail("expected a key")
		}
		name, err := s.text()
		if err != nil {
			return v, err
		}
		if n := len(v.names); n > 0 && !before(v.names[n-1], name) {
			return v, s.fail("key %q is repeated or out of order", name)
		}
		if !s.take(':') {
			return v, s.fail("expected ':'")
		}
		item, err := s.value()
		if err != nil {
			return v, err
		}
		v.names, v.items = append(v.names, name), append(v.items, item)
		if s.take('}') {
			return v, nil
		}
		if !s.take(',') {
			return v, s.fail("expected ',' or '}'")
		}
	}
}

func (s *scanner) list() (value, error) {
	v := value{kind: list}
	if err := s.down(); err != nil {
		return v, err
	}
	defer func() { s.depth-- }()
	if s.take(']') {
		return v, nil
	}
	for {
		item, err := s.value()
		if err != nil {
			return v, err
		}
		v.items = append(v.items, item)
		if s.take(']') {
			return v, nil
		}
		if !s.take(',') {
			return v, s.fail("expected ',' or ']'")
		}
	}
}

func (s *scanner) integer() (value, error) {
	v := value{kind: integer, neg: s.take('-')}
	start := s.i
	for c := s.peek(); c >= '0' && c <= '9'; c = s.peek() {
		s.i++
	}
	digits := string(s.b[start:s.i])
	switch c := s.peek(); {
	case digits == "":
		return v, s.fail("expected a digit")
	case digits[0] == '0' && (len(digits) > 1 || v.neg):
		return v, s.fail("%s has a shorter form", digits)
	case c == '.' || c == 'e' || c == 'E':
		return v, s.fail("only integers are allowed")
	}
	n, err := strconv.ParseUint(digits, 10, 64)
	if err != nil || v.neg && n > 1<<63 {
		return v, s.fail("%s does not fit in 64 bits", digits)
	}
	v.num = n
	return v, nil
}

// short maps the characters with a two character escape to its letter.
var short = map[byte]byte{'"': '"', '\\': '\\', 'b': '\b', 'f': '\f', 'n': '\n', 'r': '\r', 't': '\t'}

func (s *scanner) text() (string, error) {
	s.i++
	start := s.i
	var out []byte
	escaped := false
	for s.i < len(s.b) {
		c := s.b[s.i]
		switch {
		case c == '"':
			plain := s.b[start:s.i]
			s.i++
			if escaped {
				plain = append(out, plain...)
			}
			if !utf8.Valid(plain) {
				return "", s.fail("invalid UTF-8")
			}
			return string(plain), nil
		case c < 0x20:
			return "", s.fail("raw control character")
		case c == '\\':
			out, escaped = append(out, s.b[start:s.i]...), true
			s.i++
			r, err := s.escape()
			if err != nil {
				return "", err
			}
			out = append(out, r)
			start = s.i
		default:
			s.i++
		}
	}
	return "", s.fail("unterminated string")
}

// escape reads what follows a backslash. Only control characters, quotes and
// backslashes are ever escaped, each in one way.
func (s *scanner) escape() (byte, error) {
	if c, ok := short[s.peek()]; ok {
		s.i++
		return c, nil
	}
	if !s.word("u00") || len(s.b)-s.i < 2 {
		return 0, s.fail("escape is not in its canonical form")
	}
	hi, lo := s.b[s.i], s.b[s.i+1]
	i := slices.Index([]byte("0123456789abcdef"), lo)
	if hi != '0' && hi != '1' || i < 0 {
		return 0, s.fail("escape is not in its canonical form")
	}
	c := (hi-'0')<<4 | byte(i)
	for _, r := range short {
		if r == c {
			return 0, s.fail("escape has a shorter form")
		}
	}
	s.i += 2
	return c, nil
}

// before orders keys by their UTF-16 code units.
func before(a, b string) bool {
	for i := 0; i < len(a) && i < len(b); i++ {
		if a[i] >= utf8.RuneSelf || b[i] >= utf8.RuneSelf {
			return slices.Compare(utf16.Encode([]rune(a)), utf16.Encode([]rune(b))) < 0
		}
		if a[i] != b[i] {
			return a[i] < b[i]
		}
	}
	return len(a) < len(b)
}
