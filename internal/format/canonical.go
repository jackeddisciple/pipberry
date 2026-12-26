package format

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"unicode/utf16"
	"unicode/utf8"
)

// Canonical JSON is RFC 8785 (JCS) restricted to integers: sorted keys, no
// insignificant whitespace, minimal string escaping, UTF-8, no floats.
// Integers are written exactly; up to 2^53 this is byte-identical to JCS.

var (
	ErrInvalidJSON  = errors.New("format: invalid JSON")
	ErrNotCanonical = errors.New("format: JSON is not in canonical form")
)

const maxJSONDepth = 64

// Canonicalize parses data and returns its canonical encoding.
func Canonicalize(data []byte) ([]byte, error) {
	p := parser{data: data, out: make([]byte, 0, len(data))}
	if err := p.parseDocument(); err != nil {
		return nil, err
	}
	return p.out, nil
}

// CheckCanonical returns nil only if data is valid JSON already in canonical form.
func CheckCanonical(data []byte) error {
	_, err := parseCanonical(data)
	return err
}

// parseCanonical is CheckCanonical, and returns the members of data if it is an
// object.
func parseCanonical(data []byte) ([]member, error) {
	p := parser{data: data, out: make([]byte, 0, len(data))}
	err := p.parseDocument()
	if err == nil && !bytes.Equal(p.out, data) {
		err = ErrNotCanonical
	}
	return p.members, err
}

// MarshalCanonical encodes v with encoding/json and returns the canonical form.
func MarshalCanonical(v any) ([]byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return Canonicalize(raw)
}

// UnmarshalCanonical decodes canonical data into v and requires that v encodes
// back to exactly the same bytes, so the hash of what was read is the hash of
// what was understood.
func UnmarshalCanonical(data []byte, v any) error {
	if err := CheckCanonical(data); err != nil {
		return err
	}
	return unmarshalStrict(data, v)
}

// unmarshalStrict is UnmarshalCanonical for data known to be canonical.
func unmarshalStrict(data []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidJSON, err)
	}
	again, err := MarshalCanonical(v)
	if err != nil {
		return err
	}
	if !bytes.Equal(again, data) {
		return fmt.Errorf("%w: does not round-trip", ErrNotCanonical)
	}
	return nil
}

const hexDigits = "0123456789abcdef"

func appendString(b, s []byte) []byte {
	b = append(b, '"')
	for {
		n := plainLen(s)
		b = append(b, s[:n]...)
		if n == len(s) {
			return append(b, '"')
		}
		switch c := s[n]; c {
		case '"', '\\':
			b = append(b, '\\', c)
		case '\b':
			b = append(b, '\\', 'b')
		case '\f':
			b = append(b, '\\', 'f')
		case '\n':
			b = append(b, '\\', 'n')
		case '\r':
			b = append(b, '\\', 'r')
		case '\t':
			b = append(b, '\\', 't')
		default:
			b = append(b, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0xf])
		}
		s = s[n+1:]
	}
}

// plainLen is how many bytes of s come before the first quote, backslash or
// control character. It looks at eight at a time, as inline blocks are long.
func plainLen(s []byte) int {
	const ones, highs = 0x0101010101010101, 0x8080808080808080
	n := 0
	for ; n+8 <= len(s); n += 8 {
		w := binary.LittleEndian.Uint64(s[n:])
		quote, slash := w^'"'*ones, w^'\\'*ones
		if ((w-' '*ones)&^w|(quote-ones)&^quote|(slash-ones)&^slash)&highs != 0 {
			break
		}
	}
	for n < len(s) && s[n] >= ' ' && s[n] != '"' && s[n] != '\\' {
		n++
	}
	return n
}

// compareUTF16 orders strings by their UTF-16 code units, as RFC 8785
// requires. Bytes of UTF-8 give the same order, except that runes past U+FFFF
// come before those from U+E000 on, being surrogates in UTF-16.
func compareUTF16(a, b []byte) int {
	n := 0
	for n < len(a) && n < len(b) && a[n] == b[n] {
		n++
	}
	switch {
	case n == len(a) || n == len(b):
		return cmp.Compare(len(a), len(b))
	case a[n] >= 0xF0 && b[n]|1 == 0xEF:
		return -1
	case b[n] >= 0xF0 && a[n]|1 == 0xEF:
		return 1
	default:
		return cmp.Compare(a[n], b[n])
	}
}

// parser writes the canonical form of what it reads as it goes.
type parser struct {
	data  []byte
	pos   int
	depth int
	out   []byte
	// members are those of all objects that are open, and in the end those of
	// the document.
	members []member
	moved   []byte
}

// member is what an object has under a key, and where in out that is.
type member struct {
	key        []byte
	start, end int
}

func (p *parser) errorf(format string, args ...any) error {
	return fmt.Errorf("%w at byte %d: %s", ErrInvalidJSON, p.pos, fmt.Sprintf(format, args...))
}

func (p *parser) parseDocument() error {
	if !utf8.Valid(p.data) {
		return p.errorf("invalid UTF-8")
	}
	if err := p.parseValue(); err != nil {
		return err
	}
	p.skipSpace()
	if p.pos != len(p.data) {
		return p.errorf("trailing data")
	}
	return nil
}

func (p *parser) skipSpace() {
	for p.pos < len(p.data) {
		switch p.data[p.pos] {
		case ' ', '\t', '\n', '\r':
			p.pos++
		default:
			return
		}
	}
}

func (p *parser) parseValue() error {
	p.skipSpace()
	if p.pos >= len(p.data) {
		return p.errorf("unexpected end of input")
	}
	switch c := p.data[p.pos]; {
	case c == '{':
		return p.parseObject()
	case c == '[':
		return p.parseArray()
	case c == '"':
		_, err := p.parseString()
		return err
	case c == '-' || (c >= '0' && c <= '9'):
		return p.parseInt()
	case p.keep("null"), p.keep("true"), p.keep("false"):
		return nil
	default:
		return p.errorf("unexpected character %q", c)
	}
}

func (p *parser) consume(lit string) bool {
	if len(p.data)-p.pos >= len(lit) && string(p.data[p.pos:p.pos+len(lit)]) == lit {
		p.pos += len(lit)
		return true
	}
	return false
}

// keep is consume for what looks the same in canonical form.
func (p *parser) keep(lit string) bool {
	ok := p.consume(lit)
	if ok {
		p.out = append(p.out, lit...)
	}
	return ok
}

// open reads what an object or array starts with, and its end if it is empty.
func (p *parser) open(start, end string) (empty bool, err error) {
	if p.depth++; p.depth > maxJSONDepth {
		return false, p.errorf("nesting deeper than %d", maxJSONDepth)
	}
	p.keep(start)
	p.skipSpace()
	return p.keep(end), nil
}

// more reads what comes after a value in there: a comma or the end.
func (p *parser) more(end string) (bool, error) {
	p.skipSpace()
	switch {
	case p.keep(","):
		return true, nil
	case p.keep(end):
		return false, nil
	case p.pos == len(p.data):
		return false, p.errorf("unexpected end of input")
	default:
		return false, p.errorf("expected ',' or '%s'", end)
	}
}

func (p *parser) parseObject() error {
	start, outer := len(p.out), len(p.members)
	empty, err := p.open("{", "}")
	for more := !empty; more && err == nil; {
		if err = p.parseMember(); err == nil {
			more, err = p.more("}")
		}
	}
	if err == nil {
		err = p.sortMembers(p.members[outer:], start+1)
	}
	if p.depth--; p.depth > 0 {
		p.members = p.members[:outer]
	}
	return err
}

func (p *parser) parseMember() error {
	p.skipSpace()
	if p.pos == len(p.data) || p.data[p.pos] != '"' {
		return p.errorf("expected object key")
	}
	start := len(p.out)
	key, err := p.parseString()
	if err != nil {
		return err
	}
	p.skipSpace()
	if !p.keep(":") {
		return p.errorf("expected ':'")
	}
	err = p.parseValue()
	p.members = append(p.members, member{key: key, start: start, end: len(p.out)})
	return err
}

// sortMembers moves the members of the object that was just written, the first
// of them at start, to where they belong.
func (p *parser) sortMembers(members []member, start int) error {
	order := func(a, b member) int { return compareUTF16(a.key, b.key) }
	sorted := true
	for i := 1; i < len(members) && sorted; i++ {
		sorted = order(members[i-1], members[i]) < 0
	}
	if sorted {
		return nil
	}
	slices.SortFunc(members, order)
	p.moved = append(p.moved[:0], p.out[start:]...)
	p.out = p.out[:start]
	for i, m := range members {
		if i > 0 {
			if bytes.Equal(m.key, members[i-1].key) {
				return p.errorf("duplicate key %q", m.key)
			}
			p.out = append(p.out, ',')
		}
		p.out = append(p.out, p.moved[m.start-start:m.end-start]...)
	}
	p.out = append(p.out, '}')
	return nil
}

func (p *parser) parseArray() error {
	empty, err := p.open("[", "]")
	for more := !empty; more && err == nil; {
		if err = p.parseValue(); err == nil {
			more, err = p.more("]")
		}
	}
	p.depth--
	return err
}

func (p *parser) parseInt() error {
	start := p.pos
	if p.data[p.pos] == '-' {
		p.pos++
	}
	digits := p.pos
	for p.pos < len(p.data) && p.data[p.pos] >= '0' && p.data[p.pos] <= '9' {
		p.pos++
	}
	n := p.pos - digits
	if n == 0 {
		return p.errorf("expected digit")
	}
	if n > 1 && p.data[digits] == '0' {
		return p.errorf("leading zero")
	}
	if p.pos < len(p.data) {
		if c := p.data[p.pos]; c == '.' || c == 'e' || c == 'E' {
			return p.errorf("non-integer number")
		}
	}
	lit := p.data[start:p.pos]
	if string(lit) == "-0" {
		lit = lit[1:]
	}
	if lit[0] == '-' {
		if _, err := strconv.ParseInt(string(lit), 10, 64); err != nil {
			return p.errorf("integer %s out of range", lit)
		}
	} else if _, err := strconv.ParseUint(string(lit), 10, 64); err != nil {
		return p.errorf("integer %s out of range", lit)
	}
	p.out = append(p.out, lit...)
	return nil
}

// parseString returns what the string says, which may share memory with data.
func (p *parser) parseString() ([]byte, error) {
	p.pos++
	start := p.pos
	p.pos += plainLen(p.data[p.pos:])
	if p.pos == len(p.data) {
		return nil, p.errorf("unterminated string")
	}
	switch p.data[p.pos] {
	case '"':
		p.pos++
		p.out = append(p.out, p.data[start-1:p.pos]...)
		return p.data[start : p.pos-1], nil
	case '\\':
		s, err := p.parseEscapedString(start)
		if err == nil {
			p.out = appendString(p.out, s)
		}
		return s, err
	default:
		return nil, p.errorf("control character in string")
	}
}

func (p *parser) parseEscapedString(start int) ([]byte, error) {
	buf := append([]byte(nil), p.data[start:p.pos]...)
	for p.pos < len(p.data) {
		c := p.data[p.pos]
		switch {
		case c == '"':
			p.pos++
			return buf, nil
		case c < 0x20:
			return nil, p.errorf("control character in string")
		case c != '\\':
			buf = append(buf, c)
			p.pos++
			continue
		}
		p.pos++
		if p.pos >= len(p.data) {
			break
		}
		e := p.data[p.pos]
		p.pos++
		switch e {
		case '"', '\\', '/':
			buf = append(buf, e)
		case 'b':
			buf = append(buf, '\b')
		case 'f':
			buf = append(buf, '\f')
		case 'n':
			buf = append(buf, '\n')
		case 'r':
			buf = append(buf, '\r')
		case 't':
			buf = append(buf, '\t')
		case 'u':
			r, err := p.parseUnicodeEscape()
			if err != nil {
				return nil, err
			}
			buf = utf8.AppendRune(buf, r)
		default:
			return nil, p.errorf("invalid escape \\%c", e)
		}
	}
	return nil, p.errorf("unterminated string")
}

func (p *parser) parseUnicodeEscape() (rune, error) {
	r, err := p.hex4()
	if err != nil {
		return 0, err
	}
	switch {
	case r >= 0xDC00 && r <= 0xDFFF:
		return 0, p.errorf("unpaired low surrogate")
	case r >= 0xD800 && r <= 0xDBFF:
		if !p.consume(`\u`) {
			return 0, p.errorf("unpaired high surrogate")
		}
		lo, err := p.hex4()
		if err != nil {
			return 0, err
		}
		if lo < 0xDC00 || lo > 0xDFFF {
			return 0, p.errorf("unpaired high surrogate")
		}
		return utf16.DecodeRune(r, lo), nil
	}
	return r, nil
}

func (p *parser) hex4() (rune, error) {
	if p.pos+4 > len(p.data) {
		return 0, p.errorf("short unicode escape")
	}
	var r rune
	for _, c := range p.data[p.pos : p.pos+4] {
		r <<= 4
		switch {
		case c >= '0' && c <= '9':
			r |= rune(c - '0')
		case c >= 'a' && c <= 'f':
			r |= rune(c - 'a' + 10)
		case c >= 'A' && c <= 'F':
			r |= rune(c - 'A' + 10)
		default:
			return 0, p.errorf("invalid unicode escape")
		}
	}
	p.pos += 4
	return r, nil
}
