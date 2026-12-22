package wire

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
)

const (
	headMagic = "PIPBSEG1"
	tailMagic = "PIPBEND1"

	// TrailerSize is the fixed end of a footer: count, footer length, CRC
	// and magic. It is all that is needed to find the rest.
	TrailerSize = 4 + 4 + 4 + len(tailMagic)
	spanSize    = 8 + 4 + 32
	fixedHeader = 8 + 2 + 2 + 4

	// HeaderGuess covers the header of a segment with a few dozen intents.
	HeaderGuess = 4096
	maxHeader   = 64 << 20
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// ShortError says how many bytes of the header are needed to read it.
type ShortError struct{ Need int }

func (e *ShortError) Error() string { return fmt.Sprintf("the header is %d bytes", e.Need) }

// Slot is one generation of one commit group.
type Slot struct {
	CG  string
	Gen uint64
}

type Header struct {
	Agent   string
	Epoch   uint64
	Length  int64
	Intents []Slot
}

type cursor struct {
	b   []byte
	i   int
	err error
}

func (c *cursor) fail(format string, args ...any) {
	if c.err == nil {
		c.err = fmt.Errorf(format, args...)
	}
}

func (c *cursor) bytes(n uint64) []byte {
	if c.err != nil {
		return nil
	}
	if n > uint64(len(c.b)-c.i) {
		c.fail("byte %d: %d more bytes expected, %d left", c.i, n, len(c.b)-c.i)
		return nil
	}
	c.i += int(n)
	return c.b[c.i-int(n) : c.i]
}

func (c *cursor) fixed(n uint64) uint64 {
	var v uint64
	for _, b := range c.bytes(n) {
		v = v<<8 | uint64(b)
	}
	return v
}

func (c *cursor) name(ok func(string) bool) string {
	s := string(c.bytes(c.fixed(2)))
	if c.err == nil && !ok(s) {
		c.fail("byte %d: name %q is not valid", c.i, s)
	}
	return s
}

func (c *cursor) uvarint() uint64 {
	if c.err != nil {
		return 0
	}
	v, n := binary.Uvarint(c.b[c.i:])
	if n <= 0 || n > 1 && c.b[c.i+n-1] == 0 {
		c.fail("byte %d: not a minimal varint", c.i)
		return 0
	}
	c.i += n
	return v
}

func (c *cursor) varint() int64 {
	u := c.uvarint()
	return int64(u>>1) ^ -int64(u&1)
}

func (c *cursor) end() error {
	if c.err == nil && c.i != len(c.b) {
		c.fail("%d bytes are left over", len(c.b)-c.i)
	}
	return c.err
}

// sealed checks the CRC32C at the end of b and returns what it covers.
func sealed(b []byte, what string) ([]byte, error) {
	n := len(b) - 4
	if n < 0 {
		return nil, fmt.Errorf("%s of %d bytes", what, len(b))
	}
	if got, want := crc32.Checksum(b[:n], castagnoli), binary.BigEndian.Uint32(b[n:]); got != want {
		return nil, fmt.Errorf("%s CRC is %08x, its bytes give %08x", what, want, got)
	}
	return b[:n], nil
}

// DecodeHeader reads the header at the front of b, which may hold more of
// the segment. A ShortError says how much more to read.
func DecodeHeader(b []byte) (*Header, error) {
	if len(b) < fixedHeader {
		return nil, fmt.Errorf("%d bytes are too few for a segment", len(b))
	}
	if string(b[:8]) != headMagic {
		return nil, errors.New("does not start like a segment")
	}
	if v, flags := binary.BigEndian.Uint16(b[8:]), binary.BigEndian.Uint16(b[10:]); v != 1 || flags != 0 {
		return nil, fmt.Errorf("%w: segment format %d with flags %#x", ErrVersion, v, flags)
	}
	n := binary.BigEndian.Uint32(b[12:])
	if n < fixedHeader+4 || n > maxHeader {
		return nil, fmt.Errorf("a header cannot be %d bytes", n)
	}
	if uint64(n) > uint64(len(b)) {
		return nil, &ShortError{Need: int(n)}
	}
	body, err := sealed(b[:n], "header")
	if err != nil {
		return nil, err
	}
	c := cursor{b: body, i: fixedHeader}
	h := &Header{Length: int64(n), Epoch: c.fixed(8)}
	c.fixed(8)
	h.Agent = c.name(validID)
	for range c.fixed(2) {
		s := Slot{CG: c.name(validID), Gen: c.fixed(8)}
		if c.err != nil {
			break
		}
		h.Intents = append(h.Intents, s)
	}
	if err := c.end(); err != nil {
		return nil, fmt.Errorf("header: %w", err)
	}
	return h, nil
}

// Span is where a footer says a block is.
type Span struct {
	Offset uint64
	Length uint32
	SHA256 Hash
}

// FooterLength reads the last TrailerSize bytes of a segment.
func FooterLength(b []byte) (uint32, error) {
	if len(b) != TrailerSize || string(b[12:]) != tailMagic {
		return 0, errors.New("does not end like a segment")
	}
	count, n := binary.BigEndian.Uint32(b), binary.BigEndian.Uint32(b[4:])
	if uint64(n) != uint64(count)*spanSize+uint64(TrailerSize) {
		return 0, fmt.Errorf("a footer of %d blocks cannot be %d bytes", count, n)
	}
	return n, nil
}

// DecodeFooter reads a whole footer, index through magic.
func DecodeFooter(b []byte) ([]Span, error) {
	if len(b) < TrailerSize {
		return nil, fmt.Errorf("footer of %d bytes", len(b))
	}
	n, err := FooterLength(b[len(b)-TrailerSize:])
	if err != nil {
		return nil, err
	}
	if uint64(n) != uint64(len(b)) {
		return nil, fmt.Errorf("footer says it is %d bytes, not %d", n, len(b))
	}
	body, err := sealed(b[:len(b)-len(tailMagic)], "footer")
	if err != nil {
		return nil, err
	}
	c := cursor{b: body}
	spans := make([]Span, 0, (len(b)-TrailerSize)/spanSize)
	for range cap(spans) {
		spans = append(spans, Span{Offset: c.fixed(8), Length: uint32(c.fixed(4)), SHA256: Hash(c.bytes(32))})
	}
	return spans, nil
}

// CheckTiling checks that blocks fill the space between header and footer.
func CheckTiling(start int64, spans []Span, end int64) error {
	if len(spans) == 0 {
		return errors.New("the segment has no blocks")
	}
	at := uint64(start)
	for i, s := range spans {
		if s.Offset != at {
			return fmt.Errorf("block %d starts at %d, not %d", i, s.Offset, at)
		}
		at += uint64(s.Length)
	}
	if at != uint64(end) {
		return fmt.Errorf("blocks end at %d and the footer starts at %d", at, end)
	}
	return nil
}

// Block is a batch as its segment describes it.
type Block struct {
	Partition
	Producer UUID
	Seq      uint64
	Records  uint32
}

// DecodeBlock reads one block and walks every record in it.
func DecodeBlock(b []byte) (*Block, error) {
	if len(b) < 12 {
		return nil, fmt.Errorf("block of %d bytes", len(b))
	}
	if n := binary.BigEndian.Uint32(b); uint64(n) != uint64(len(b)) {
		return nil, fmt.Errorf("block says it is %d bytes, not %d", n, len(b))
	}
	if v, codec := binary.BigEndian.Uint16(b[4:]), binary.BigEndian.Uint16(b[6:]); v != 1 || codec != 0 {
		return nil, fmt.Errorf("%w: block format %d, codec %d", ErrVersion, v, codec)
	}
	body, err := sealed(b, "block")
	if err != nil {
		return nil, err
	}
	c := cursor{b: body, i: 8}
	out := &Block{Partition: Partition{Topic: c.name(validTopic), Index: uint32(c.fixed(4))}}
	copy(out.Producer[:], c.bytes(16))
	out.Seq, out.Records = c.fixed(8), uint32(c.fixed(4))
	if n := c.fixed(4); c.err == nil && n != uint64(len(body)-c.i) {
		c.fail("payload says it is %d bytes, not %d", n, len(body)-c.i)
	}
	if c.err == nil && (out.Records == 0 || out.Producer == UUID{}) {
		c.fail("a block needs a producer and at least one record")
	}
	for i := uint32(0); i < out.Records && c.err == nil; i++ {
		if err := checkRecord(c.bytes(c.uvarint())); err != nil && c.err == nil {
			c.fail("record %d: %w", i, err)
		}
	}
	if err := c.end(); err != nil {
		return nil, fmt.Errorf("block: %w", err)
	}
	return out, nil
}

func checkRecord(b []byte) error {
	c := cursor{b: b}
	if attrs := c.uvarint(); c.err == nil && attrs != 0 {
		c.fail("attributes are %d, not 0", attrs)
	}
	c.varint()
	switch key := c.varint(); {
	case key < -1 || key > math.MaxInt32:
		c.fail("key length %d", key)
	case key > 0:
		c.bytes(uint64(key))
	}
	c.bytes(c.uvarint())
	for n := c.uvarint(); n > 0 && c.err == nil; n-- {
		c.bytes(c.uvarint())
		c.bytes(c.uvarint())
	}
	return c.end()
}
