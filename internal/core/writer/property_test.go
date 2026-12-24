package writer

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/format"
)

// rounds is how many random runs a property test makes. The race detector
// makes them ten times as slow and finds nothing in a machine that starts no
// goroutines, so it gets a tenth. make test-core runs them all.
func rounds(variable string) int {
	if n, err := strconv.Atoi(os.Getenv(variable)); err == nil && n > 0 {
		return n
	}
	if coretest.Race {
		return 1000
	}
	return 10000
}

func streams() int { return rounds("PIPBERRY_STREAMS") }

// TestRandomStreamsMatchTheReferenceModel sends random produce streams,
// valid and invalid, with random batching, timing and completion order, and
// requires that every record passes the reference model, the writer's state
// equals the model's, and every answer matches the chain exactly.
func TestRandomStreamsMatchTheReferenceModel(t *testing.T) {
	n := streams()
	const shards = 8
	for shard := range shards {
		t.Run(fmt.Sprintf("shard%d", shard), func(t *testing.T) {
			t.Parallel()
			for seed := uint64(shard); seed < uint64(n); seed += shards {
				runStream(t, seed, 0)
				if inline := inlineFor(seed); inline > 0 {
					runStream(t, seed, inline)
				}
				if t.Failed() {
					t.Fatalf("seed %d failed; rerun with that seed to reproduce", seed)
				}
			}
		})
	}
}

type sent struct {
	ref  core.ClientRef
	req  Produce
	want string // accept, unknown, gap, dup, invalid
	n    uint64 // batches accepted for the key before this one
}

func runStream(t *testing.T, seed uint64, inline int) {
	r := rand.New(rand.NewPCG(seed, 0xa11ce))
	parts := []format.PartitionRef{p0, {Topic: "orders", Partition: 1}, {Topic: "audit", Partition: 0}}[:1+r.IntN(3)]
	ids := []format.UUID{prodA, prodB, {0x01, 0x93, 15: 0xc}, {0x01, 0x93, 15: 0xd}}[:1+r.IntN(4)]
	cfg := testConfig()
	cfg.Partitions = parts
	cfg.InlineBytes = inline
	cfg.MaxBatchBytes = 200 + r.IntN(3000)
	cfg.MaxBatchDelay = time.Duration(1+r.IntN(20)) * time.Millisecond

	c := newCluster(t, seed)
	c.d.Shuffle = true
	w := c.add("w", cfg, nil)

	accepted := map[producer.Key]uint64{}
	var log []sent
	var trims []trimmed
	for range 1 + r.IntN(60) {
		switch x := r.IntN(10); {
		case x < 7:
			p := Produce{Topic: "orders", Producer: ids[r.IntN(len(ids))]}
			ref := parts[r.IntN(len(parts))]
			p.Topic, p.Partition = ref.Topic, ref.Partition
			k := producer.Key{Part: ref, ID: p.Producer}
			n := accepted[k]
			s := sent{n: n}
			switch y := r.IntN(20); {
			case y < 14 || n == 0 && y < 17:
				p.Seq, s.want = n, "accept"
			case n == 0:
				p.Seq, s.want = 1+uint64(r.IntN(5)), "unknown"
			case y < 17:
				p.Seq, s.want = uint64(r.IntN(int(n))), "dup"
			default:
				p.Seq, s.want = n+1+uint64(r.IntN(3)), "gap"
			}
			for i := range 1 + r.IntN(4) {
				rec := format.Record{TimestampDelta: int64(i), Value: bytes.Repeat([]byte{byte(r.Uint32())}, r.IntN(120))}
				if r.IntN(3) > 0 {
					rec.Key = fmt.Appendf(nil, "k%d", r.IntN(9))
				}
				if r.IntN(4) == 0 {
					rec.Headers = []format.RecordHeader{{Key: "h", Value: []byte{byte(i)}}}
				}
				p.Records = append(p.Records, rec)
			}
			for p.Size() > cfg.MaxBatchBytes {
				p.Records = p.Records[:len(p.Records)-1]
			}
			if r.IntN(40) == 0 {
				p.Records = append(p.Records, format.Record{Value: make([]byte, cfg.MaxBatchBytes)})
				s.want = "invalid"
			}
			if s.want == "accept" {
				accepted[k]++
			}
			s.req = p
			s.ref = c.d.Call("w", p)
			log = append(log, s)
		case x == 7 && r.IntN(2) == 0:
			ref := parts[r.IntN(len(parts))]
			tr := trimmed{ref: ref, before: uint64(r.IntN(60))}
			ph, _ := w.Phase()
			at, _ := w.State().Partition(ref)
			tr.early, tr.had = ph == "bootstrapping", at.Next
			tr.call = c.d.Call("w", Trim{Topic: ref.Topic, Partition: ref.Partition, Before: tr.before})
			trims = append(trims, tr)
		case x < 9:
			for range r.IntN(6) {
				c.d.Step()
			}
		default:
			c.d.Advance(time.Duration(r.IntN(15)) * time.Millisecond)
		}
	}
	if !c.d.RunUntilIdle(10*time.Minute) || c.d.Outstanding() != 0 {
		t.Errorf("seed %d: %d requests never answered", seed, c.d.Outstanding())
		return
	}

	b := c.bucket()
	final, recs := replay(t, b)
	if diff := cmp.Diff(final, stateOf(w.State())); diff != "" {
		t.Errorf("seed %d: writer state differs from the reference model (-model +writer):\n%s", seed, diff)
		return
	}
	blocks := indexBlocks(recs)
	committed := 0
	for i, s := range log {
		res, _ := c.d.Reply(s.ref)
		got := res.(Result)
		k := producer.Key{Part: s.req.Ref(), ID: s.req.Producer}
		at, inChain := blocks[blockID{k, s.req.Seq}]
		fail := func(msg string) {
			t.Errorf("seed %d request %d (%s, seq %d): %s: got %+v", seed, i, s.want, s.req.Seq, msg, got)
		}
		switch s.want {
		case "accept":
			committed++
			if got.Code != core.Committed || !inChain || got.Offsets != at.offsets {
				fail("want COMMITTED at the block's offsets")
			} else if err := sameRecords(b, at.ref, s.req.Records); err != nil {
				fail(err.Error())
			}
		case "invalid":
			if got.Code != core.InvalidRequest {
				fail("want INVALID_REQUEST")
			}
		case "unknown":
			if got.Code != core.UnknownProducer {
				fail("want UNKNOWN_PRODUCER")
			}
		case "gap":
			if got.Code != core.OutOfOrderSequence {
				fail("want OUT_OF_ORDER_SEQUENCE")
			}
		case "dup":
			switch {
			case got.Code != core.Duplicate || !inChain:
				fail("want DUPLICATE of a committed batch")
			case got.OutOfWindow && s.req.Seq+producer.DefaultWindow >= s.n:
				fail("out of window, yet among the last five accepted")
			case !got.OutOfWindow && got.Offsets != at.offsets:
				fail(fmt.Sprintf("want the original offsets %+v", at.offsets))
			}
		}
	}
	asked := map[format.PartitionRef]uint64{}
	for _, tr := range trims {
		res, _ := c.d.Reply(tr.call)
		got := res.(TrimResult)
		if tr.early && got.Code == core.Unavailable {
			continue
		}
		asked[tr.ref] = max(asked[tr.ref], tr.before)
		if p, _ := w.State().Partition(tr.ref); got.Code != core.OK || got.LogStart < min(tr.before, tr.had) || got.LogStart > p.LogStart {
			t.Errorf("seed %d: trim of %v below %d of %d: %+v, it ends at %+v", seed, tr.ref, tr.before, tr.had, got, p)
		}
	}
	for _, ref := range parts {
		if p, _ := w.State().Partition(ref); p.LogStart > asked[ref] {
			t.Errorf("seed %d: %v starts at %d, nobody asked for more than %d", seed, ref, p.LogStart, asked[ref])
		}
	}
	if committed != len(blocks) {
		t.Errorf("seed %d: %d blocks committed for %d accepted requests", seed, len(blocks), committed)
	}
}

type trimmed struct {
	call   core.ClientRef
	ref    format.PartitionRef
	before uint64
	// had is what the log held when the trim was asked for.
	had uint64
	// early trims came before the group had a genesis.
	early bool
}

type blockID struct {
	key producer.Key
	seq uint64
}

type blockAt struct {
	offsets format.OffsetRange
	ref     format.BlockRef
}

func indexBlocks(recs []*format.Commit) map[blockID]blockAt {
	out := map[blockID]blockAt{}
	for _, c := range recs {
		for _, e := range c.Entries {
			first := e.Offsets.First
			for _, b := range e.Blocks {
				last := first + uint64(b.Records) - 1
				out[blockID{producer.Key{Part: e.Ref(), ID: b.Producer.ID}, b.Producer.Seq}] = blockAt{format.OffsetRange{First: first, Last: last}, b}
				first = last + 1
			}
		}
	}
	return out
}

// sameRecords reads the committed block the way a reader does and compares
// it with what the producer sent.
func sameRecords(b bucket, ref format.BlockRef, want []format.Record) error {
	raw := ref.Data
	if !ref.IsInline() {
		seg := b[ref.Segment]
		end := ref.Range.Offset + uint64(ref.Range.Length)
		if end > uint64(len(seg)) {
			return fmt.Errorf("block range past the end of %s", ref.Segment)
		}
		raw = seg[ref.Range.Offset:end]
	}
	blk, err := format.DecodeBlock(raw, ref.SHA256)
	if err != nil {
		return err
	}
	if len(blk.Records) != len(want) {
		return fmt.Errorf("block holds %d records, sent %d", len(blk.Records), len(want))
	}
	for i := range want {
		g, w := blk.Records[i], want[i]
		if (g.Key == nil) != (w.Key == nil) || !bytes.Equal(g.Key, w.Key) || !bytes.Equal(g.Value, w.Value) || g.TimestampDelta != w.TimestampDelta || len(g.Headers) != len(w.Headers) {
			return fmt.Errorf("record %d differs", i)
		}
		for j := range w.Headers {
			if g.Headers[j].Key != w.Headers[j].Key || !bytes.Equal(g.Headers[j].Value, w.Headers[j].Value) {
				return fmt.Errorf("record %d header %d differs", i, j)
			}
		}
	}
	return nil
}
