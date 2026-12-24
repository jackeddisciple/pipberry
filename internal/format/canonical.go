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
	p := parser{data: data}
	v, err := p.parseDocument()
	if err != nil {
		return nil, err
	}
	return v.appendTo(make([]byte, 0, len(data))), nil
}

// CheckCanonical returns nil only if data is valid JSON already in canonical form.
func CheckCanonical(data []byte) error {
	_, err := parseCanonical(data)
	return err
}

func parseCanonical(data []byte) (jsonValue, error) {
	p := parser{data: data}
	v, err := p.parseDocument()
	if err == nil && p.loose {
		err = ErrNotCanonical
	}
	return v, err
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

type jsonKind uint8

const (
	jsonNull jsonKind = iota
	jsonTrue
	jsonFalse
	jsonInt
	jsonString
	jsonArray
	jsonObject
)

// jsonValue shares memory with what it was parsed from.
type jsonValue struct {
	kind  jsonKind
	text  []byte // integer literal or decoded string
	keys  [][]byte
	elems []jsonValue
}

func (v *jsonValue) appendTo(b []byte) []byte {
	switch v.kind {
	case jsonNull:
		return append(b, "null"...)
	case jsonTrue:
		return append(b, "true"...)
	case jsonFalse:
		return append(b, "false"...)
	case jsonInt:
		return append(b, v.text...)
	case jsonString:
		return appendString(b, v.text)
	case jsonArray:
		b = append(b, '[')
		for i := range v.elems {
			if i > 0 {
				b = append(b, ',')
			}
			b = v.elems[i].appendTo(b)
		}
		return append(b, ']')
	default:
		b = append(b, '{')
		for i, k := range v.keys {
			if i > 0 {
				b = append(b, ',')
			}
			b = appendString(b, k)
			b = append(b, ':')
			b = v.elems[i].appendTo(b)
		}
		return append(b, '}')
	}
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

type parser struct {
	data  []byte
	pos   int
	depth int
	// loose: canonical JSON would write something differently.
	loose bool
}

func (p *parser) errorf(format string, args ...any) error {
	return fmt.Errorf("%w at byte %d: %s", ErrInvalidJSON, p.pos, fmt.Sprintf(format, args...))
}

func (p *parser) parseDocument() (jsonValue, error) {
	if !utf8.Valid(p.data) {
		return jsonValue{}, p.errorf("invalid UTF-8")
	}
	p.skipSpace()
	v, err := p.parseValue()
	if err != nil {
		return jsonValue{}, err
	}
	p.skipSpace()
	if p.pos != len(p.data) {
		return jsonValue{}, p.errorf("trailing data")
	}
	return v, nil
}

func (p *parser) skipSpace() {
	for p.pos < len(p.data) {
		switch p.data[p.pos] {
		case ' ', '\t', '\n', '\r':
			p.pos++
			p.loose = true
		default:
			return
		}
	}
}

func (p *parser) parseValue() (jsonValue, error) {
	if p.pos >= len(p.data) {
		return jsonValue{}, p.errorf("unexpected end of input")
	}
	switch c := p.data[p.pos]; {
	case c == '{':
		return p.parseObject()
	case c == '[':
		return p.parseArray()
	case c == '"':
		s, err := p.parseString()
		return jsonValue{kind: jsonString, text: s}, err
	case c == '-' || (c >= '0' && c <= '9'):
		return p.parseInt()
	case p.consume("null"):
		return jsonValue{kind: jsonNull}, nil
	case p.consume("true"):
		return jsonValue{kind: jsonTrue}, nil
	case p.consume("false"):
		return jsonValue{kind: jsonFalse}, nil
	default:
		return jsonValue{}, p.errorf("unexpected character %q", c)
	}
}

func (p *parser) consume(lit string) bool {
	if bytes.HasPrefix(p.data[p.pos:], []byte(lit)) {
		p.pos += len(lit)
		return true
	}
	return false
}

func (p *parser) enter() error {
	p.depth++
	if p.depth > maxJSONDepth {
		return p.errorf("nesting deeper than %d", maxJSONDepth)
	}
	return nil
}

func (p *parser) parseObject() (jsonValue, error) {
	if err := p.enter(); err != nil {
		return jsonValue{}, err
	}
	defer func() { p.depth-- }()
	p.pos++
	v := jsonValue{kind: jsonObject}
	p.skipSpace()
	if p.pos < len(p.data) && p.data[p.pos] == '}' {
		p.pos++
		return v, nil
	}
	for {
		p.skipSpace()
		if p.pos >= len(p.data) || p.data[p.pos] != '"' {
			return jsonValue{}, p.errorf("expected object key")
		}
		k, err := p.parseString()
		if err != nil {
			return jsonValue{}, err
		}
		p.skipSpace()
		if p.pos >= len(p.data) || p.data[p.pos] != ':' {
			return jsonValue{}, p.errorf("expected ':'")
		}
		p.pos++
		p.skipSpace()
		e, err := p.parseValue()
		if err != nil {
			return jsonValue{}, err
		}
		v.keys = append(v.keys, k)
		v.elems = append(v.elems, e)
		p.skipSpace()
		if p.pos >= len(p.data) {
			return jsonValue{}, p.errorf("unterminated object")
		}
		if p.data[p.pos] == ',' {
			p.pos++
			continue
		}
		if p.data[p.pos] != '}' {
			return jsonValue{}, p.errorf("expected ',' or '}'")
		}
		p.pos++
		break
	}
	return v, p.sortMembers(&v)
}

func (p *parser) sortMembers(v *jsonValue) error {
	sorted := true
	for i := 1; i < len(v.keys) && sorted; i++ {
		sorted = compareUTF16(v.keys[i-1], v.keys[i]) < 0
	}
	if sorted {
		return nil
	}
	p.loose = true
	idx := make([]int, len(v.keys))
	for i := range idx {
		idx[i] = i
	}
	slices.SortFunc(idx, func(a, b int) int { return compareUTF16(v.keys[a], v.keys[b]) })
	keys := make([][]byte, len(idx))
	elems := make([]jsonValue, len(idx))
	for i, j := range idx {
		keys[i], elems[i] = v.keys[j], v.elems[j]
		if i > 0 && bytes.Equal(keys[i], keys[i-1]) {
			return p.errorf("duplicate key %q", keys[i])
		}
	}
	v.keys, v.elems = keys, elems
	return nil
}

func (p *parser) parseArray() (jsonValue, error) {
	if err := p.enter(); err != nil {
		return jsonValue{}, err
	}
	defer func() { p.depth-- }()
	p.pos++
	v := jsonValue{kind: jsonArray}
	p.skipSpace()
	if p.pos < len(p.data) && p.data[p.pos] == ']' {
		p.pos++
		return v, nil
	}
	for {
		p.skipSpace()
		e, err := p.parseValue()
		if err != nil {
			return jsonValue{}, err
		}
		v.elems = append(v.elems, e)
		p.skipSpace()
		if p.pos >= len(p.data) {
			return jsonValue{}, p.errorf("unterminated array")
		}
		if p.data[p.pos] == ',' {
			p.pos++
			continue
		}
		if p.data[p.pos] != ']' {
			return jsonValue{}, p.errorf("expected ',' or ']'")
		}
		p.pos++
		return v, nil
	}
}

func (p *parser) parseInt() (jsonValue, error) {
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
		return jsonValue{}, p.errorf("expected digit")
	}
	if n > 1 && p.data[digits] == '0' {
		return jsonValue{}, p.errorf("leading zero")
	}
	if p.pos < len(p.data) {
		if c := p.data[p.pos]; c == '.' || c == 'e' || c == 'E' {
			return jsonValue{}, p.errorf("non-integer number")
		}
	}
	lit := p.data[start:p.pos]
	if string(lit) == "-0" {
		lit, p.loose = lit[1:], true
	}
	if lit[0] == '-' {
		if _, err := strconv.ParseInt(string(lit), 10, 64); err != nil {
			return jsonValue{}, p.errorf("integer %s out of range", lit)
		}
	} else if _, err := strconv.ParseUint(string(lit), 10, 64); err != nil {
		return jsonValue{}, p.errorf("integer %s out of range", lit)
	}
	return jsonValue{kind: jsonInt, text: lit}, nil
}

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
		return p.data[start : p.pos-1], nil
	case '\\':
		s, err := p.parseEscapedString(start)
		if err == nil && !bytes.Equal(appendString(nil, s), p.data[start-1:p.pos]) {
			p.loose = true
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
