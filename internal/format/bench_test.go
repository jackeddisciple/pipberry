package format

import (
	"fmt"
	"runtime"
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

// busyCheckpoint covers commits of four partitions with two appends each.
func busyCheckpoint(tb testing.TB, commits int) []byte {
	c := &Checkpoint{Format: InlineCheckpointFormat, Cluster: "cluster-a", CG: "clicks.g0", Gen: uint64(commits) + 1, Epoch: 1, Owner: "agent-a", CreatedMs: 1 + int64(commits)*250, SHA256: SumSHA256([]byte("head")), Manifest: Manifest{From: 1}}
	for p := range uint32(4) {
		c.Partitions = append(c.Partitions, CheckpointPartition{Topic: "clicks", Partition: p, Next: uint64(2 * commits)})
	}
	for i := range uint64(commits) {
		m := ManifestCommit{Gen: i + 2, CreatedMs: 1 + int64(i)*250}
		for p := range uint32(4) {
			e := Entry{Topic: "clicks", Partition: p, Offsets: OffsetRange{First: 2 * i, Last: 2*i + 1}}
			for k := range uint64(2) {
				e.Blocks = append(e.Blocks, BlockRef{Inline: 300, SHA256: SumSHA256(fmt.Append(nil, i, p, k)), Records: 1, Producer: ProducerSeq{ID: testProducer, Seq: 2*i + k}})
			}
			m.Entries = append(m.Entries, e)
		}
		c.Manifest.Commits = append(c.Manifest.Commits, m)
	}
	raw, err := EncodeCheckpoint(c)
	if err != nil {
		tb.Fatal(err)
	}
	return raw
}

// An agent reads all checkpoints of a log before it serves reads from it, on
// top of whatever else it does.
func TestReadingACheckpointTakesLittleMemory(t *testing.T) {
	raw := busyCheckpoint(t, 100)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	if _, err := DecodeCheckpoint(raw); err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&after)
	if got := float64(after.TotalAlloc-before.TotalAlloc) / float64(len(raw)); got > 20 {
		t.Errorf("it allocates %.0f times the size of the checkpoint", got)
	}
}

func BenchmarkCheckpoint(b *testing.B) {
	raw := busyCheckpoint(b, 1000)
	c, err := DecodeCheckpoint(raw)
	if err != nil {
		b.Fatal(err)
	}
	for name, f := range map[string]func() error{
		"decode": func() error { _, err := DecodeCheckpoint(raw); return err },
		"encode": func() error { _, err := EncodeCheckpoint(c); return err },
	} {
		b.Run(name, func(b *testing.B) {
			b.SetBytes(int64(len(raw)))
			b.ReportAllocs()
			for b.Loop() {
				if err := f(); err != nil {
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
