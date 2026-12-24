package format

import (
	"slices"
	"testing"
)

// Recovery decodes every record since the last checkpoint, so what one costs
// decides how long a takeover takes.
func BenchmarkDecodeCommit(b *testing.B) {
	inline := func(size int) *Commit {
		c := sampleAppend()
		c.Format = InlineCommitFormat
		blk := Block{Topic: "orders", Partition: 3, Producer: testProducer, Seq: 42}
		for size > 0 {
			blk.Records = append(blk.Records, Record{Value: make([]byte, min(size, 1000))})
			size -= 1000
		}
		c.Entries = []Entry{{Topic: "orders", Partition: 3, Offsets: OffsetRange{First: 1, Last: uint64(len(blk.Records))}, Blocks: []BlockRef{inlineRef(b, blk)}}}
		return c
	}
	for name, c := range map[string]*Commit{"segment": sampleAppend(), "inline-1KiB": inline(1000), "inline-60KiB": inline(60_000)} {
		raw, err := EncodeCommit(c)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(name, func(b *testing.B) {
			b.SetBytes(int64(len(raw)))
			b.ReportAllocs()
			for b.Loop() {
				if _, err := DecodeCommit(raw); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// Every block that a fetch does not find in the cache is decoded.
func BenchmarkDecodeBlock(b *testing.B) {
	for name, rec := range map[string]Record{
		"tiny": {Value: make([]byte, 10)},
		"1KiB": {Value: make([]byte, 1024)},
		"headers": {Value: make([]byte, 100), Headers: []RecordHeader{
			{Key: "trace", Value: make([]byte, 32)}, {Key: "span", Value: make([]byte, 16)}, {Key: "source", Value: make([]byte, 8)},
		}},
	} {
		blk := Block{Topic: "orders", Producer: testProducer, Records: slices.Repeat([]Record{rec}, 1000)}
		raw, sum, err := EncodeBlock(&blk)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(name, func(b *testing.B) {
			b.SetBytes(int64(len(raw)))
			b.ReportAllocs()
			for b.Loop() {
				if _, err := DecodeBlock(raw, sum); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
