package format

import "testing"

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
