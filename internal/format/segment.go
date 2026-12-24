package format

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
)

// Segment format v1. All integers are big-endian; see docs/formats.md.

const (
	SegmentMagic    = "PIPBSEG1"
	SegmentEndMagic = "PIPBEND1"
	SegmentFormat   = 1
	BlockFormat     = 1
	CodecNone       = 0

	footerEntrySize   = 8 + 4 + 32
	footerTrailerSize = 4 + 4 + 4 + 8
	blockFixedSize    = 4 + 2 + 2 + 2 + 4 + 16 + 8 + 4 + 4 + 4 // excluding topic and payload
	MaxIntents        = math.MaxUint16
)

var (
	ErrInvalidSegment   = errors.New("format: invalid segment")
	ErrChecksum         = errors.New("format: checksum mismatch")
	ErrBlockHash        = errors.New("format: block sha256 mismatch")
	ErrUnsupportedCodec = errors.New("format: unsupported block codec")
)

type Intent struct {
	CG  string
	Gen uint64
}

type SegmentHeader struct {
	WriterEpoch uint64
	CreatedMs   int64
	WriterAgent string
	Intents     []Intent
}

// Record is one log record. A nil Key is a null key. Decoded slices alias the
// segment bytes they were read from.
type Record struct {
	TimestampDelta int64
	Key            []byte
	Value          []byte
	Headers        []RecordHeader
}

type RecordHeader struct {
	Key   string
	Value []byte
}

// Block is one producer batch for one partition. Segments carry no absolute
// offsets; the commit record that references a block assigns them.
type Block struct {
	Topic     string
	Partition uint32
	Producer  UUID
	Seq       uint64
	Records   []Record
}

// BlockIndexEntry is a footer entry and exactly what a commit's block
// reference must match: byte range and SHA-256 of the whole block.
type BlockIndexEntry struct {
	Offset uint64
	Length uint32
	SHA256 Hash
}

type Segment struct {
	Header SegmentHeader
	Blocks []Block
	Index  []BlockIndexEntry
}

func (h *SegmentHeader) validate() error {
	if h.CreatedMs < 0 {
		return errors.New("created_ms is negative")
	}
	if err := ValidateID(h.WriterAgent); err != nil {
		return fmt.Errorf("writer agent: %w", err)
	}
	if len(h.Intents) == 0 || len(h.Intents) > MaxIntents {
		return fmt.Errorf("intent count %d not in 1..%d", len(h.Intents), MaxIntents)
	}
	seen := make(map[Intent]bool, len(h.Intents))
	for _, in := range h.Intents {
		if err := ValidateID(in.CG); err != nil {
			return fmt.Errorf("intent: %w", err)
		}
		if in.Gen == 0 || seen[in] {
			return fmt.Errorf("intent %s@%d is zero or repeated", in.CG, in.Gen)
		}
		seen[in] = true
	}
	return nil
}

// HasIntent reports whether a commit at (cg, gen) may reference this segment.
func (h *SegmentHeader) HasIntent(cg string, gen uint64) bool {
	for _, in := range h.Intents {
		if in.CG == cg && in.Gen == gen {
			return true
		}
	}
	return false
}

// SegmentWriter builds a segment in memory: header, blocks, then the footer.
type SegmentWriter struct {
	buf   []byte
	index []BlockIndexEntry
	done  bool
}

func NewSegmentWriter(h SegmentHeader) (*SegmentWriter, error) {
	if err := h.validate(); err != nil {
		return nil, fmt.Errorf("%w: header: %w", ErrInvalidSegment, err)
	}
	return &SegmentWriter{buf: appendHeader(nil, &h)}, nil
}

// Grow makes room for this many more blocks of size bytes in all, and for the
// footer after them.
func (w *SegmentWriter) Grow(blocks, size int) {
	w.buf = slices.Grow(w.buf, size+(len(w.index)+blocks)*footerEntrySize+footerTrailerSize)
	w.index = slices.Grow(w.index, blocks)
}

// Size is the number of bytes written so far, without the footer.
func (w *SegmentWriter) Size() int { return len(w.buf) }

// Append adds a block and returns where it landed.
func (w *SegmentWriter) Append(b *Block) (BlockIndexEntry, error) {
	if w.done {
		return BlockIndexEntry{}, fmt.Errorf("%w: writer already finished", ErrInvalidSegment)
	}
	start := len(w.buf)
	buf, err := appendBlock(w.buf, b)
	if err != nil {
		return BlockIndexEntry{}, fmt.Errorf("%w: block %d: %w", ErrInvalidSegment, len(w.index), err)
	}
	w.buf = buf
	e := BlockIndexEntry{Offset: uint64(start), Length: uint32(len(buf) - start), SHA256: SumSHA256(buf[start:])}
	w.index = append(w.index, e)
	return e, nil
}

// AppendEncoded adds blocks that EncodeBlocks encoded, and returns where the
// first of them landed.
func (w *SegmentWriter) AppendEncoded(raw []byte, index []BlockIndexEntry) (uint64, error) {
	if w.done {
		return 0, fmt.Errorf("%w: writer already finished", ErrInvalidSegment)
	}
	next := uint64(0)
	for _, e := range index {
		if e.Offset != next {
			break
		}
		next += uint64(e.Length)
	}
	if len(index) == 0 || next != uint64(len(raw)) {
		return 0, fmt.Errorf("%w: %d encoded blocks do not fill their %d bytes", ErrInvalidSegment, len(index), len(raw))
	}
	at := uint64(len(w.buf))
	w.buf = append(w.buf, raw...)
	for _, e := range index {
		e.Offset += at
		w.index = append(w.index, e)
	}
	return at, nil
}

// Finish appends the footer and returns the segment bytes.
func (w *SegmentWriter) Finish() ([]byte, error) {
	if w.done {
		return nil, fmt.Errorf("%w: writer already finished", ErrInvalidSegment)
	}
	if len(w.index) == 0 {
		return nil, fmt.Errorf("%w: a segment needs at least one block", ErrInvalidSegment)
	}
	w.done = true
	start := len(w.buf)
	b := w.buf
	for _, e := range w.index {
		b = binary.BigEndian.AppendUint64(b, e.Offset)
		b = binary.BigEndian.AppendUint32(b, e.Length)
		b = append(b, e.SHA256[:]...)
	}
	b = binary.BigEndian.AppendUint32(b, uint32(len(w.index)))
	b = binary.BigEndian.AppendUint32(b, uint32(len(w.index)*footerEntrySize+footerTrailerSize))
	b = binary.BigEndian.AppendUint32(b, CRC32C(b[start:]))
	b = append(b, SegmentEndMagic...)
	w.buf = b
	return b, nil
}

// EncodeSegment writes a whole segment in one call.
func EncodeSegment(h SegmentHeader, blocks []Block) ([]byte, []BlockIndexEntry, error) {
	w, err := NewSegmentWriter(h)
	if err != nil {
		return nil, nil, err
	}
	w.Grow(len(blocks), encodedSize(blocks))
	for i := range blocks {
		if _, err := w.Append(&blocks[i]); err != nil {
			return nil, nil, err
		}
	}
	b, err := w.Finish()
	return b, w.index, err
}

func appendHeader(b []byte, h *SegmentHeader) []byte {
	b = append(b, SegmentMagic...)
	b = binary.BigEndian.AppendUint16(b, SegmentFormat)
	b = binary.BigEndian.AppendUint16(b, 0) // flags: bit 0 = compressed blocks present
	lenAt := len(b)
	b = binary.BigEndian.AppendUint32(b, 0)
	b = binary.BigEndian.AppendUint64(b, h.WriterEpoch)
	b = binary.BigEndian.AppendUint64(b, uint64(h.CreatedMs))
	b = appendString16(b, h.WriterAgent)
	b = binary.BigEndian.AppendUint16(b, uint16(len(h.Intents)))
	for _, in := range h.Intents {
		b = appendString16(b, in.CG)
		b = binary.BigEndian.AppendUint64(b, in.Gen)
	}
	binary.BigEndian.PutUint32(b[lenAt:], uint32(len(b)+4))
	return binary.BigEndian.AppendUint32(b, CRC32C(b))
}

func appendString16(b []byte, s string) []byte {
	b = binary.BigEndian.AppendUint16(b, uint16(len(s)))
	return append(b, s...)
}

func appendBlock(b []byte, blk *Block) ([]byte, error) {
	if err := ValidateID(blk.Topic); err != nil {
		return b, err
	}
	if blk.Producer == (UUID{}) {
		return b, errors.New("producer id is the nil UUID")
	}
	if len(blk.Records) == 0 || len(blk.Records) > math.MaxUint32 {
		return b, fmt.Errorf("record count %d", len(blk.Records))
	}
	total := blk.EncodedSize()
	payload := total - blockFixedSize - len(blk.Topic)
	if total > math.MaxUint32 {
		return b, fmt.Errorf("block of %d bytes exceeds 4 GiB", total)
	}
	start := len(b)
	b = binary.BigEndian.AppendUint32(b, uint32(total))
	b = binary.BigEndian.AppendUint16(b, BlockFormat)
	b = binary.BigEndian.AppendUint16(b, CodecNone)
	b = appendString16(b, blk.Topic)
	b = binary.BigEndian.AppendUint32(b, blk.Partition)
	b = append(b, blk.Producer[:]...)
	b = binary.BigEndian.AppendUint64(b, blk.Seq)
	b = binary.BigEndian.AppendUint32(b, uint32(len(blk.Records)))
	b = binary.BigEndian.AppendUint32(b, uint32(payload))
	for i := range blk.Records {
		b = appendRecord(b, &blk.Records[i])
	}
	return binary.BigEndian.AppendUint32(b, CRC32C(b[start:])), nil
}

// EncodedSize is how many bytes the block takes, in a segment or inline.
func (b *Block) EncodedSize() int {
	n := blockFixedSize + len(b.Topic)
	for i := range b.Records {
		size := recordSize(&b.Records[i])
		n += uvarintLen(uint64(size)) + size
	}
	return n
}

func encodedSize(blocks []Block) int {
	n := 0
	for i := range blocks {
		n += blocks[i].EncodedSize()
	}
	return n
}

// EncodeBlocks returns the bytes a segment would hold for blocks, one after
// the other, and where each of them is in there.
func EncodeBlocks(blocks []Block) ([]byte, []BlockIndexEntry, error) {
	raw, index := make([]byte, 0, encodedSize(blocks)), make([]BlockIndexEntry, len(blocks))
	for i := range blocks {
		start := len(raw)
		var err error
		if raw, err = appendBlock(raw, &blocks[i]); err != nil {
			return nil, nil, fmt.Errorf("%w: block %d: %w", ErrInvalidSegment, i, err)
		}
		index[i] = BlockIndexEntry{Offset: uint64(start), Length: uint32(len(raw) - start), SHA256: SumSHA256(raw[start:])}
	}
	return raw, index, nil
}

// EncodeBlock returns the bytes a segment would hold for b, and their hash.
func EncodeBlock(b *Block) ([]byte, Hash, error) {
	raw, err := appendBlock(make([]byte, 0, b.EncodedSize()), b)
	if err != nil {
		return nil, Hash{}, fmt.Errorf("%w: block: %w", ErrInvalidSegment, err)
	}
	return raw, SumSHA256(raw), nil
}

func recordSize(r *Record) int {
	n := uvarintLen(0) + varintLen(r.TimestampDelta)
	if r.Key == nil {
		n += varintLen(-1)
	} else {
		n += varintLen(int64(len(r.Key))) + len(r.Key)
	}
	n += uvarintLen(uint64(len(r.Value))) + len(r.Value) + uvarintLen(uint64(len(r.Headers)))
	for _, h := range r.Headers {
		n += uvarintLen(uint64(len(h.Key))) + len(h.Key) + uvarintLen(uint64(len(h.Value))) + len(h.Value)
	}
	return n
}

func appendRecord(b []byte, r *Record) []byte {
	b = binary.AppendUvarint(b, uint64(recordSize(r)))
	b = binary.AppendUvarint(b, 0) // attributes, reserved
	b = binary.AppendVarint(b, r.TimestampDelta)
	if r.Key == nil {
		b = binary.AppendVarint(b, -1)
	} else {
		b = binary.AppendVarint(b, int64(len(r.Key)))
		b = append(b, r.Key...)
	}
	b = binary.AppendUvarint(b, uint64(len(r.Value)))
	b = append(b, r.Value...)
	b = binary.AppendUvarint(b, uint64(len(r.Headers)))
	for _, h := range r.Headers {
		b = binary.AppendUvarint(b, uint64(len(h.Key)))
		b = append(b, h.Key...)
		b = binary.AppendUvarint(b, uint64(len(h.Value)))
		b = append(b, h.Value...)
	}
	return b
}

func uvarintLen(v uint64) int {
	n := 1
	for v >= 0x80 {
		v >>= 7
		n++
	}
	return n
}

func varintLen(v int64) int {
	ux := uint64(v) << 1
	if v < 0 {
		ux = ^ux
	}
	return uvarintLen(ux)
}

// DecodeSegment parses and fully verifies a segment: header and footer CRCs,
// every block's CRC and SHA-256, and that blocks tile the space between them.
func DecodeSegment(b []byte) (*Segment, error) {
	h, headerLen, err := DecodeSegmentHeader(b)
	if err != nil {
		return nil, err
	}
	index, footerStart, err := DecodeSegmentFooter(b)
	if err != nil {
		return nil, err
	}
	if footerStart < headerLen {
		return nil, fmt.Errorf("%w: footer overlaps header", ErrInvalidSegment)
	}
	seg := &Segment{Header: h, Index: index, Blocks: make([]Block, 0, len(index))}
	pos := uint64(headerLen)
	for i, e := range index {
		if e.Offset != pos || e.Offset+uint64(e.Length) > uint64(footerStart) {
			return nil, fmt.Errorf("%w: block %d at [%d,%d] does not follow %d", ErrInvalidSegment, i, e.Offset, e.Length, pos)
		}
		blk, err := DecodeBlock(b[e.Offset:e.Offset+uint64(e.Length)], e.SHA256)
		if err != nil {
			return nil, fmt.Errorf("block %d: %w", i, err)
		}
		seg.Blocks = append(seg.Blocks, blk)
		pos += uint64(e.Length)
	}
	if pos != uint64(footerStart) {
		return nil, fmt.Errorf("%w: %d unindexed bytes before the footer", ErrInvalidSegment, uint64(footerStart)-pos)
	}
	return seg, nil
}

// SegmentHeaderLen is the length a segment's first bytes say its header has,
// or 0 if they are not the start of one.
func SegmentHeaderLen(b []byte) int {
	r := cursor{b: b}
	magic := r.bytes(len(SegmentMagic))
	version, _, n := r.u16(), r.u16(), r.u32()
	if r.err != nil || !bytes.Equal(magic, []byte(SegmentMagic)) || version != SegmentFormat {
		return 0
	}
	return int(n)
}

// DecodeSegmentHeader parses the header from a prefix of a segment and returns
// its length, so GC can read intents with one small ranged GET.
func DecodeSegmentHeader(b []byte) (SegmentHeader, int, error) {
	var h SegmentHeader
	r := cursor{b: b}
	if !bytes.Equal(r.bytes(len(SegmentMagic)), []byte(SegmentMagic)) {
		return h, 0, r.fail("bad segment magic")
	}
	if v := r.u16(); v != SegmentFormat {
		if r.err != nil {
			return h, 0, r.err
		}
		return h, 0, fmt.Errorf("%w: segment format %d", ErrUnsupportedFormat, v)
	}
	if flags := r.u16(); flags != 0 && r.err == nil {
		return h, 0, r.fail("unsupported header flags %#x", flags)
	}
	declared := r.u32()
	h.WriterEpoch = r.u64()
	h.CreatedMs = int64(r.u64())
	h.WriterAgent = r.string16()
	for range r.u16() {
		if r.err != nil {
			break
		}
		cg := r.string16()
		h.Intents = append(h.Intents, Intent{CG: cg, Gen: r.u64()})
	}
	end := r.off
	crc := r.u32()
	if r.err != nil {
		return SegmentHeader{}, 0, r.err
	}
	if crc != CRC32C(b[:end]) {
		return SegmentHeader{}, 0, fmt.Errorf("%w: segment header", ErrChecksum)
	}
	if int(declared) != r.off {
		return SegmentHeader{}, 0, r.fail("header length %d, parsed %d", declared, r.off)
	}
	if err := h.validate(); err != nil {
		return SegmentHeader{}, 0, fmt.Errorf("%w: header: %w", ErrInvalidSegment, err)
	}
	return h, r.off, nil
}

// DecodeSegmentFooter parses the block index from the end of a segment and
// returns where the footer starts. Truncation shows up as a missing end magic.
func DecodeSegmentFooter(b []byte) ([]BlockIndexEntry, int, error) {
	n := len(b)
	if n < footerTrailerSize || string(b[n-8:]) != SegmentEndMagic {
		return nil, 0, fmt.Errorf("%w: missing end magic (truncated?)", ErrInvalidSegment)
	}
	count := binary.BigEndian.Uint32(b[n-20:])
	footerLen := binary.BigEndian.Uint32(b[n-16:])
	crc := binary.BigEndian.Uint32(b[n-12:])
	if count == 0 || uint64(footerLen) != uint64(count)*footerEntrySize+footerTrailerSize || uint64(footerLen) > uint64(n) {
		return nil, 0, fmt.Errorf("%w: footer of %d bytes for %d blocks", ErrInvalidSegment, footerLen, count)
	}
	start := n - int(footerLen)
	if crc != CRC32C(b[start:n-12]) {
		return nil, 0, fmt.Errorf("%w: segment footer", ErrChecksum)
	}
	index := make([]BlockIndexEntry, count)
	for i := range index {
		p := b[start+i*footerEntrySize:]
		index[i].Offset = binary.BigEndian.Uint64(p)
		index[i].Length = binary.BigEndian.Uint32(p[8:])
		copy(index[i].SHA256[:], p[12:44])
	}
	return index, start, nil
}

// DecodeBlock verifies the block's SHA-256 against want before decoding any
// record, as readers do after a ranged GET.
func DecodeBlock(b []byte, want Hash) (Block, error) {
	if SumSHA256(b) != want {
		return Block{}, ErrBlockHash
	}
	return decodeBlock(b)
}

func decodeBlock(b []byte) (Block, error) {
	var blk Block
	r := cursor{b: b}
	total := r.u32()
	if r.err == nil && int64(total) != int64(len(b)) {
		return blk, r.fail("block length %d, have %d bytes", total, len(b))
	}
	if r.err == nil && len(b) >= 4 && binary.BigEndian.Uint32(b[len(b)-4:]) != CRC32C(b[:len(b)-4]) {
		return blk, fmt.Errorf("%w: block", ErrChecksum)
	}
	if f := r.u16(); f != BlockFormat && r.err == nil {
		return blk, fmt.Errorf("%w: block format %d", ErrUnsupportedFormat, f)
	}
	if c := r.u16(); c != CodecNone && r.err == nil {
		return blk, fmt.Errorf("%w: %d", ErrUnsupportedCodec, c)
	}
	blk.Topic = r.string16()
	blk.Partition = r.u32()
	copy(blk.Producer[:], r.bytes(16))
	blk.Seq = r.u64()
	count := r.u32()
	payloadLen := r.u32()
	payload := r.bytes(int(payloadLen))
	r.u32() // crc, checked above
	if r.err != nil {
		return Block{}, r.err
	}
	if r.off != len(b) {
		return Block{}, r.fail("%d trailing bytes in block", len(b)-r.off)
	}
	if err := ValidateID(blk.Topic); err != nil || blk.Producer == (UUID{}) {
		return Block{}, r.fail("bad topic or nil producer")
	}
	recs, err := decodeRecords(payload, count)
	if err != nil {
		return Block{}, err
	}
	if count == 0 || uint64(len(recs)) != uint64(count) {
		return Block{}, r.fail("record count %d, payload holds %d", count, len(recs))
	}
	blk.Records = recs
	return blk, nil
}

// minRecord is the length of a record with nothing in it.
const minRecord = 6

// decodeRecords expects count records and takes any number.
func decodeRecords(p []byte, count uint32) ([]Record, error) {
	recs := make([]Record, 0, min(int(count), len(p)/minRecord))
	for len(p) > 0 {
		n, k, err := readUvarint(p)
		if err != nil {
			return nil, err
		}
		if n > uint64(len(p)-k) {
			return nil, fmt.Errorf("%w: record of %d bytes overruns payload", ErrInvalidSegment, n)
		}
		rec, err := decodeRecord(p[k : k+int(n)])
		if err != nil {
			return nil, err
		}
		recs = append(recs, rec)
		p = p[k+int(n):]
	}
	return recs, nil
}

func decodeRecord(body []byte) (Record, error) {
	var r Record
	v := varReader{b: body}
	if attrs := v.uvarint(); attrs != 0 && v.err == nil {
		return r, fmt.Errorf("%w: record attributes %#x are reserved", ErrInvalidSegment, attrs)
	}
	r.TimestampDelta = v.varint()
	switch keyLen := v.varint(); {
	case v.err != nil:
	case keyLen == -1:
	case keyLen < -1:
		return r, fmt.Errorf("%w: key length %d", ErrInvalidSegment, keyLen)
	default:
		r.Key = v.bytes(uint64(keyLen))
	}
	r.Value = v.bytes(v.uvarint())
	n := v.count()
	if n > 0 {
		r.Headers = make([]RecordHeader, 0, min(n, 32))
	}
	for range n {
		k := v.bytes(v.uvarint())
		r.Headers = append(r.Headers, RecordHeader{Key: string(k), Value: v.bytes(v.uvarint())})
	}
	if v.err != nil {
		return Record{}, v.err
	}
	if len(v.b) != 0 {
		return Record{}, fmt.Errorf("%w: %d trailing bytes in record", ErrInvalidSegment, len(v.b))
	}
	return r, nil
}

// readUvarint rejects truncated, overflowing and non-minimal encodings, so
// every segment has exactly one byte representation.
func readUvarint(b []byte) (uint64, int, error) {
	v, n := binary.Uvarint(b)
	if n <= 0 {
		return 0, 0, fmt.Errorf("%w: bad varint", ErrInvalidSegment)
	}
	if n > 1 && b[n-1] == 0 {
		return 0, 0, fmt.Errorf("%w: non-minimal varint", ErrInvalidSegment)
	}
	return v, n, nil
}

type varReader struct {
	b   []byte
	err error
}

func (v *varReader) uvarint() uint64 {
	if v.err != nil {
		return 0
	}
	x, n, err := readUvarint(v.b)
	if err != nil {
		v.err = err
		return 0
	}
	v.b = v.b[n:]
	return x
}

func (v *varReader) varint() int64 {
	ux := v.uvarint()
	x := int64(ux >> 1)
	if ux&1 != 0 {
		x = ^x
	}
	return x
}

// count reads a header count, capped by what the remaining bytes could hold.
func (v *varReader) count() uint64 {
	n := v.uvarint()
	if n > uint64(len(v.b)) {
		if v.err == nil {
			v.err = fmt.Errorf("%w: %d headers cannot fit in %d bytes", ErrInvalidSegment, n, len(v.b))
		}
		return 0
	}
	return n
}

func (v *varReader) bytes(n uint64) []byte {
	if v.err != nil {
		return nil
	}
	if n > uint64(len(v.b)) {
		v.err = fmt.Errorf("%w: field of %d bytes overruns record", ErrInvalidSegment, n)
		return nil
	}
	out := v.b[:n:n]
	v.b = v.b[n:]
	return out
}

type cursor struct {
	b   []byte
	off int
	err error
}

func (c *cursor) fail(msg string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidSegment, fmt.Sprintf(msg, args...))
}

func (c *cursor) bytes(n int) []byte {
	if c.err != nil {
		return nil
	}
	if n < 0 || n > len(c.b)-c.off {
		c.err = c.fail("truncated at byte %d", c.off)
		return nil
	}
	out := c.b[c.off : c.off+n : c.off+n]
	c.off += n
	return out
}

func (c *cursor) u16() uint16 {
	if p := c.bytes(2); p != nil {
		return binary.BigEndian.Uint16(p)
	}
	return 0
}

func (c *cursor) u32() uint32 {
	if p := c.bytes(4); p != nil {
		return binary.BigEndian.Uint32(p)
	}
	return 0
}

func (c *cursor) u64() uint64 {
	if p := c.bytes(8); p != nil {
		return binary.BigEndian.Uint64(p)
	}
	return 0
}

func (c *cursor) string16() string { return string(c.bytes(int(c.u16()))) }
