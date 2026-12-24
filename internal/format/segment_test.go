package format

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/google/go-cmp/cmp"
	"pgregory.net/rapid"
)

func sampleHeader() SegmentHeader {
	return SegmentHeader{WriterEpoch: 8, CreatedMs: 1762245304512, WriterAgent: "agent-b",
		Intents: []Intent{{CG: "orders.g03", Gen: 1843}, {CG: "orders.g03", Gen: 1844}}}
}

func sampleBlocks() []Block {
	return []Block{
		{Topic: "orders", Partition: 3, Producer: testProducer, Seq: 42, Records: []Record{
			{TimestampDelta: 0, Key: []byte("order-42"), Value: []byte(`{"qty":1}`)},
			{TimestampDelta: -5, Key: nil, Value: []byte{}, Headers: []RecordHeader{{Key: "trace", Value: []byte("abc")}, {Key: "", Value: []byte{}}}},
			{TimestampDelta: 1 << 40, Key: []byte{}, Value: bytes.Repeat([]byte{0xab}, 300)},
		}},
		{Topic: "orders", Partition: 3, Producer: UUID{0x01, 0x93}, Seq: 0, Records: []Record{{Key: []byte("k"), Value: []byte("v")}}},
	}
}

func encodeSample(t testing.TB) ([]byte, []BlockIndexEntry) {
	t.Helper()
	b, idx, err := EncodeSegment(sampleHeader(), sampleBlocks())
	if err != nil {
		t.Fatal(err)
	}
	return b, idx
}

func TestSegmentRoundTrip(t *testing.T) {
	b, idx := encodeSample(t)
	seg, err := DecodeSegment(b)
	if err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff(sampleHeader(), seg.Header); diff != "" {
		t.Errorf("header (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(sampleBlocks(), seg.Blocks); diff != "" {
		t.Errorf("blocks (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(idx, seg.Index); diff != "" {
		t.Errorf("index (-writer +footer):\n%s", diff)
	}
	if seg.Blocks[0].Records[1].Key != nil || seg.Blocks[0].Records[2].Key == nil {
		t.Error("null and empty keys must stay distinct")
	}
	if !seg.Header.HasIntent("orders.g03", 1844) || seg.Header.HasIntent("orders.g03", 1845) {
		t.Error("HasIntent")
	}
	again, _, err := EncodeSegment(seg.Header, seg.Blocks)
	if err != nil || !bytes.Equal(again, b) {
		t.Fatalf("re-encoding a decoded segment changed bytes (%v)", err)
	}
}

func TestBlocksAreAddressableByTheirIndexEntry(t *testing.T) {
	b, idx := encodeSample(t)
	for i, e := range idx {
		raw := b[e.Offset : e.Offset+uint64(e.Length)]
		if SumSHA256(raw) != e.SHA256 {
			t.Fatalf("block %d: index hash is not the hash of its bytes", i)
		}
		blk, err := DecodeBlock(raw, e.SHA256)
		if err != nil {
			t.Fatalf("block %d: %v", i, err)
		}
		if diff := cmp.Diff(sampleBlocks()[i], blk); diff != "" {
			t.Fatalf("block %d (-want +got):\n%s", i, diff)
		}
		if _, err := DecodeBlock(raw, Hash{}); !errors.Is(err, ErrBlockHash) {
			t.Fatalf("wrong expected hash accepted: %v", err)
		}
	}
	h, n, err := DecodeSegmentHeader(b[:idx[0].Offset])
	if err != nil || uint64(n) != idx[0].Offset || len(h.Intents) != 2 {
		t.Fatalf("header from prefix: %+v %d %v", h, n, err)
	}
}

func TestEveryTruncationIsDetected(t *testing.T) {
	b, _ := encodeSample(t)
	for n := range len(b) {
		if _, err := DecodeSegment(b[:n]); err == nil {
			t.Fatalf("segment truncated to %d of %d bytes decoded", n, len(b))
		}
	}
}

func TestEveryBitFlipIsDetected(t *testing.T) {
	b, _ := encodeSample(t)
	for i := range b {
		for bit := range 8 {
			mut := bytes.Clone(b)
			mut[i] ^= 1 << bit
			if _, err := DecodeSegment(mut); err == nil {
				t.Fatalf("flip of bit %d in byte %d went undetected", bit, i)
			}
		}
	}
}

func TestSegmentWriterRejects(t *testing.T) {
	headers := map[string]func(h *SegmentHeader){
		"no intents":       func(h *SegmentHeader) { h.Intents = nil },
		"bad agent":        func(h *SegmentHeader) { h.WriterAgent = "a/b" },
		"bad intent cg":    func(h *SegmentHeader) { h.Intents[0].CG = "" },
		"zero intent gen":  func(h *SegmentHeader) { h.Intents[0].Gen = 0 },
		"repeated intent":  func(h *SegmentHeader) { h.Intents[1] = h.Intents[0] },
		"negative created": func(h *SegmentHeader) { h.CreatedMs = -1 },
	}
	for name, mutate := range headers {
		h := sampleHeader()
		mutate(&h)
		if _, err := NewSegmentWriter(h); !errors.Is(err, ErrInvalidSegment) {
			t.Errorf("%s: %v", name, err)
		}
	}
	blocks := map[string]func(b *Block){
		"bad topic":    func(b *Block) { b.Topic = "" },
		"nil producer": func(b *Block) { b.Producer = UUID{} },
		"no records":   func(b *Block) { b.Records = nil },
	}
	for name, mutate := range blocks {
		w, _ := NewSegmentWriter(sampleHeader())
		blk := sampleBlocks()[0]
		mutate(&blk)
		if _, err := w.Append(&blk); !errors.Is(err, ErrInvalidSegment) {
			t.Errorf("%s: %v", name, err)
		}
	}
	w, _ := NewSegmentWriter(sampleHeader())
	if _, err := w.Finish(); !errors.Is(err, ErrInvalidSegment) {
		t.Errorf("empty segment: %v", err)
	}
	blk := sampleBlocks()[1]
	if _, err := w.Append(&blk); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Finish(); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Append(&blk); err == nil {
		t.Error("append after finish")
	}
	if _, err := w.Finish(); err == nil {
		t.Error("finish twice")
	}
}

// reseal fixes a block's length-independent CRC after a deliberate edit.
func reseal(blk []byte) []byte {
	binary.BigEndian.PutUint32(blk[len(blk)-4:], CRC32C(blk[:len(blk)-4]))
	return blk
}

func TestDecodeRejectsWellFramedNonsense(t *testing.T) {
	raw, err := appendBlock(nil, &sampleBlocks()[1])
	if err != nil {
		t.Fatal(err)
	}
	patch := func(off int, v ...byte) []byte {
		b := bytes.Clone(raw)
		copy(b[off:], v)
		return reseal(b)
	}
	tests := map[string]struct {
		blk  []byte
		want error
	}{
		"block format": {patch(4, 0, 2), ErrUnsupportedFormat},
		"zstd codec":   {patch(6, 0, 1), ErrUnsupportedCodec},
		"record count": {patch(10+len("orders")+4+16+8, 0, 0, 0, 2), ErrInvalidSegment},
		"zero records": {patch(10+len("orders")+4+16+8, 0, 0, 0, 0), ErrInvalidSegment},
		"length field": {patch(0, 0, 0, 0, 1), ErrInvalidSegment},
		"nil producer": {patch(10+len("orders")+4, make([]byte, 16)...), ErrInvalidSegment},
		"bad crc":      {func() []byte { b := bytes.Clone(raw); b[len(b)-1] ^= 1; return b }(), ErrChecksum},
		"too short":    {raw[:3], ErrInvalidSegment},
	}
	for name, tt := range tests {
		if _, err := decodeBlock(tt.blk); !errors.Is(err, tt.want) {
			t.Errorf("%s: got %v, want %v", name, err, tt.want)
		}
	}

	records := map[string][]byte{
		"non-minimal length": {0x83, 0x00},
		"overrun":            {0x05, 0x00},
		"reserved attrs":     {0x05, 0x01, 0x00, 0x01, 0x00, 0x00},
		"key length -2":      {0x05, 0x00, 0x00, 0x03, 0x00, 0x00},
		"trailing bytes":     {0x06, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00},
		"value overrun":      {0x04, 0x00, 0x00, 0x01, 0x09},
		"header count":       {0x05, 0x00, 0x00, 0x01, 0x00, 0x7f},
		"overflowing varint": bytes.Repeat([]byte{0xff}, 11),
	}
	for name, p := range records {
		if _, err := decodeRecords(p, 1); !errors.Is(err, ErrInvalidSegment) {
			t.Errorf("record %s: %v", name, err)
		}
	}

	seg, _ := encodeSample(t)
	version := bytes.Clone(seg)
	version[9] = 2
	if _, err := DecodeSegment(version); !errors.Is(err, ErrUnsupportedFormat) {
		t.Errorf("segment version 2: %v", err)
	}
}

func genSegment(t *rapid.T) (SegmentHeader, []Block) {
	id := rapid.StringMatching(`[a-z][a-z0-9.-]{0,9}`)
	h := SegmentHeader{
		WriterEpoch: rapid.Uint64().Draw(t, "epoch"), CreatedMs: rapid.Int64Min(0).Draw(t, "created"),
		WriterAgent: id.Draw(t, "agent"),
	}
	cg := id.Draw(t, "cg")
	for _, g := range rapid.SliceOfNDistinct(rapid.Uint64Min(1), 1, 4, rapid.ID[uint64]).Draw(t, "gens") {
		h.Intents = append(h.Intents, Intent{CG: cg, Gen: g})
	}
	blob := rapid.SliceOfN(rapid.Byte(), 0, 64)
	var blocks []Block
	for range rapid.IntRange(1, 5).Draw(t, "blocks") {
		b := Block{Topic: id.Draw(t, "topic"), Partition: rapid.Uint32().Draw(t, "part"), Seq: rapid.Uint64().Draw(t, "seq")}
		copy(b.Producer[:], rapid.SliceOfN(rapid.Byte(), 16, 16).Draw(t, "producer"))
		b.Producer[0] |= 1
		for range rapid.IntRange(1, 6).Draw(t, "records") {
			r := Record{TimestampDelta: rapid.Int64().Draw(t, "ts"), Value: blob.Draw(t, "value")}
			if rapid.Bool().Draw(t, "has key") {
				r.Key = blob.Draw(t, "key")
			}
			for range rapid.IntRange(0, 2).Draw(t, "headers") {
				r.Headers = append(r.Headers, RecordHeader{Key: id.Draw(t, "hk"), Value: blob.Draw(t, "hv")})
			}
			b.Records = append(b.Records, r)
		}
		blocks = append(blocks, b)
	}
	return h, blocks
}

func TestSegmentRoundTripProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		h, blocks := genSegment(t)
		b, idx, err := EncodeSegment(h, blocks)
		if err != nil {
			t.Fatal(err)
		}
		seg, err := DecodeSegment(b)
		if err != nil {
			t.Fatal(err)
		}
		if diff := cmp.Diff(h, seg.Header); diff != "" {
			t.Fatalf("header (-want +got):\n%s", diff)
		}
		if diff := cmp.Diff(blocks, seg.Blocks); diff != "" {
			t.Fatalf("blocks (-want +got):\n%s", diff)
		}
		if diff := cmp.Diff(idx, seg.Index); diff != "" {
			t.Fatalf("index (-want +got):\n%s", diff)
		}
	})
}

// Blocks encoded apart, a run at a time, make the segment that encoding them
// in one go makes.
func TestEncodedRunsMakeTheSameSegment(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		h, blocks := genSegment(t)
		want, index, err := EncodeSegment(h, blocks)
		if err != nil {
			t.Fatal(err)
		}
		w, err := NewSegmentWriter(h)
		if err != nil {
			t.Fatal(err)
		}
		var got []BlockIndexEntry
		for rest := blocks; len(rest) > 0; {
			n := rapid.IntRange(1, len(rest)).Draw(t, "run")
			raw, run, err := EncodeBlocks(rest[:n])
			if err != nil {
				t.Fatal(err)
			}
			at, err := w.AppendEncoded(raw, run)
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range run {
				e.Offset += at
				got = append(got, e)
			}
			rest = rest[n:]
		}
		b, err := w.Finish()
		if err != nil || !bytes.Equal(b, want) {
			t.Fatalf("%v, or other bytes", err)
		}
		if diff := cmp.Diff(index, got); diff != "" {
			t.Fatalf("index (-one go +runs):\n%s", diff)
		}
	})
}

func TestAnEncodedRunMustBeWhole(t *testing.T) {
	raw, index, err := EncodeBlocks(sampleBlocks())
	if err != nil {
		t.Fatal(err)
	}
	shifted := []BlockIndexEntry{index[0], index[1]}
	shifted[1].Offset++
	for name, run := range map[string]struct {
		raw   []byte
		index []BlockIndexEntry
	}{
		"nothing": {}, "no index": {raw: raw}, "bytes no block covers": {raw, index[:1]}, "a block missing": {raw[:index[0].Length], index},
		"a gap": {raw, shifted}, "cut short": {raw[:len(raw)-1], index},
	} {
		w, err := NewSegmentWriter(sampleHeader())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.AppendEncoded(run.raw, run.index); !errors.Is(err, ErrInvalidSegment) {
			t.Errorf("%s: %v", name, err)
		}
	}
	w, _ := NewSegmentWriter(sampleHeader())
	if _, err := w.AppendEncoded(raw, index); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Finish(); err != nil {
		t.Fatal(err)
	}
	if _, err := w.AppendEncoded(raw, index); !errors.Is(err, ErrInvalidSegment) {
		t.Errorf("after the footer: %v", err)
	}
	if _, _, err := EncodeBlocks([]Block{{Topic: "a/b"}}); !errors.Is(err, ErrInvalidSegment) {
		t.Errorf("a bad block: %v", err)
	}
}

func BenchmarkEncodeSegment(b *testing.B) {
	records := make([]Record, 1000)
	for i := range records {
		records[i].Value = bytes.Repeat([]byte{byte(i)}, 1024)
	}
	blocks := []Block{{Topic: "orders", Producer: testProducer, Records: records}, {Topic: "orders", Partition: 1, Producer: testProducer, Records: records}}
	b.SetBytes(2 * 1000 * 1024)
	for b.Loop() {
		if _, _, err := EncodeSegment(sampleHeader(), blocks); err != nil {
			b.Fatal(err)
		}
	}
}

func FuzzDecodeSegment(f *testing.F) {
	b, _ := encodeSample(f)
	f.Add(b)
	f.Fuzz(func(t *testing.T, in []byte) {
		seg, err := DecodeSegment(in)
		if err != nil {
			return
		}
		out, _, err := EncodeSegment(seg.Header, seg.Blocks)
		if err != nil || !bytes.Equal(out, in) {
			t.Fatalf("decoded segment does not re-encode to its input (%v)", err)
		}
	})
}

func FuzzDecodeBlock(f *testing.F) {
	for i := range sampleBlocks() {
		raw, err := appendBlock(nil, &sampleBlocks()[i])
		if err != nil {
			f.Fatal(err)
		}
		f.Add(raw)
	}
	f.Fuzz(func(t *testing.T, in []byte) {
		blk, err := decodeBlock(in)
		if err != nil {
			return
		}
		out, err := appendBlock(nil, &blk)
		if err != nil || !bytes.Equal(out, in) {
			t.Fatalf("decoded block does not re-encode to its input (%v)", err)
		}
	})
}

func FuzzDecodeSegmentHeader(f *testing.F) {
	b, idx := encodeSample(f)
	f.Add(b[:idx[0].Offset])
	f.Fuzz(func(t *testing.T, in []byte) {
		h, n, err := DecodeSegmentHeader(in)
		if err != nil {
			return
		}
		if out := appendHeader(nil, &h); !bytes.Equal(out, in[:n]) {
			t.Fatal("decoded header does not re-encode to its input")
		}
	})
}

// Block CRCs stop most mutations early, so the record parser gets its own target.
func FuzzDecodeRecords(f *testing.F) {
	for i := range sampleBlocks() {
		var p []byte
		for j := range sampleBlocks()[i].Records {
			p = appendRecord(p, &sampleBlocks()[i].Records[j])
		}
		f.Add(p)
	}
	f.Fuzz(func(t *testing.T, in []byte) {
		recs, err := decodeRecords(in, uint32(len(in)))
		if err != nil {
			return
		}
		var out []byte
		for i := range recs {
			out = appendRecord(out, &recs[i])
		}
		if !bytes.Equal(out, in) {
			t.Fatalf("records do not re-encode to their input:\n in %x\nout %x", in, out)
		}
	})
}
