package refmodel

import (
	"errors"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/format"
)

const (
	testCluster = "c1"
	testCG      = "orders.g0"
)

var (
	p0    = format.PartitionRef{Topic: "orders", Partition: 0}
	p1    = format.PartitionRef{Topic: "orders", Partition: 1}
	prodA = format.UUID{0x01, 0xa}
	prodB = format.UUID{0x01, 0xb}
)

// tb is the part of testing.TB that *rapid.T also provides.
type tb interface {
	Helper()
	Fatalf(format string, args ...any)
}

// chain builds records linked to the model's current head.
type chain struct {
	t  tb
	m  *Model
	ms int64
}

func newChain(t tb, cfg Config, segs Segments) *chain {
	t.Helper()
	ch := &chain{t: t, m: New(cfg, segs)}
	ch.mustApply(&format.Commit{
		Format: 1, Cluster: testCluster, CG: testCG, Gen: 1, Kind: format.KindGenesis, Epoch: 1,
		Writer:  format.Writer{Agent: "admin", Attempt: attempt(1)},
		Genesis: &format.Genesis{Owner: "agent-a", Partitions: []format.PartitionRef{p0, p1}},
	})
	return ch
}

func attempt(n uint64) string { return format.NewULID(n, [10]byte{}) }

func (ch *chain) next(kind format.Kind, agent string) *format.Commit {
	s := ch.m.State()
	ch.ms += 1000
	return &format.Commit{
		Format: 1, Cluster: testCluster, CG: testCG, Gen: s.Head + 1, Kind: kind, Epoch: s.Epoch,
		Writer:    format.Writer{Agent: agent, Attempt: attempt(s.Head + 1)},
		Prev:      &format.PrevLink{Gen: s.Head, SHA256: s.HeadHash},
		CreatedMs: ch.ms,
	}
}

type blk struct {
	prod format.UUID
	seq  uint64
	n    uint32
}

func segmentFor(gen uint64) string { return format.SegmentKey(0, "agent-a", 1, attempt(gen)) }

func blockRef(gen uint64, i int, b blk) format.BlockRef {
	return format.BlockRef{
		Segment: segmentFor(gen), Range: format.ByteRange{Offset: uint64(64 + 1000*i), Length: 100},
		SHA256: format.SumSHA256([]byte{byte(gen), byte(i)}), Records: b.n,
		Producer: format.ProducerSeq{ID: b.prod, Seq: b.seq},
	}
}

func (ch *chain) entry(gen uint64, part format.PartitionRef, blocks ...blk) format.Entry {
	first := ch.nextOffset(part)
	e := format.Entry{Topic: part.Topic, Partition: part.Partition, Offsets: format.OffsetRange{First: first, Last: first - 1}}
	for i, b := range blocks {
		e.Blocks = append(e.Blocks, blockRef(gen, i, b))
		e.Offsets.Last += uint64(b.n)
	}
	return e
}

func (ch *chain) appendRec(agent string, part format.PartitionRef, blocks ...blk) *format.Commit {
	c := ch.next(format.KindAppend, agent)
	c.Entries = []format.Entry{ch.entry(c.Gen, part, blocks...)}
	return c
}

func (ch *chain) epochChange(agent string) *format.Commit {
	c := ch.next(format.KindEpochChange, agent)
	c.Change = &format.EpochChange{From: c.Epoch, Owner: agent, Reason: format.ReasonTakeover}
	c.Epoch++
	return c
}

func (ch *chain) seal(agent string) *format.Commit {
	c := ch.next(format.KindSeal, agent)
	c.Seal = &format.Seal{}
	return c
}

func (ch *chain) trim(agent string, part format.PartitionRef, logStart uint64) *format.Commit {
	c := ch.next(format.KindTrim, agent)
	c.Trims = []format.Trim{{Topic: part.Topic, Partition: part.Partition, LogStart: logStart}}
	return c
}

func (ch *chain) nextOffset(part format.PartitionRef) uint64 {
	for _, p := range ch.m.State().Partitions {
		if p.Topic == part.Topic && p.Partition == part.Partition {
			return p.NextOffset
		}
	}
	return 0
}

func (ch *chain) mustApply(c *format.Commit) {
	ch.t.Helper()
	if err := ch.m.Apply(c); err != nil {
		ch.t.Fatalf("apply gen %d %s: %v", c.Gen, c.Kind, err)
	}
}

// reject asserts c fails with want and leaves the state untouched.
func (ch *chain) reject(c *format.Commit, want error) {
	ch.t.Helper()
	before := ch.m.State()
	err := ch.m.Apply(c)
	if !errors.Is(err, want) {
		ch.t.Fatalf("apply gen %d %s = %v, want %v", c.Gen, c.Kind, err, want)
	}
	if diff := cmp.Diff(before, ch.m.State()); diff != "" {
		ch.t.Fatalf("rejected record changed state (-before +after):\n%s", diff)
	}
}

func TestGenesis(t *testing.T) {
	ch := newChain(t, Config{}, nil)
	s := ch.m.State()
	if s.Head != 1 || s.Epoch != 1 || s.Owner != "agent-a" || s.Sealed || len(s.Partitions) != 2 || s.HeadHash.IsZero() {
		t.Fatalf("state after genesis: %+v", s)
	}

	second := ch.next(format.KindGenesis, "admin")
	second.Gen, second.Epoch, second.Prev = 1, 1, nil
	second.Genesis = &format.Genesis{Owner: "agent-a", Partitions: []format.PartitionRef{p0}}
	ch.reject(second, ErrNoGenesis)

	empty := New(Config{}, nil)
	c := ch.appendRec("agent-a", p0, blk{prodA, 0, 1})
	if err := empty.Apply(c); !errors.Is(err, ErrNoGenesis) {
		t.Fatalf("append on empty chain: %v", err)
	}
	if err := empty.ApplyBytes([]byte(`{"format":1}`)); !errors.Is(err, ErrMalformed) {
		t.Fatalf("garbage bytes: %v", err)
	}
}

func TestAppend(t *testing.T) {
	ch := newChain(t, Config{}, nil)
	ch.mustApply(ch.appendRec("agent-a", p0, blk{prodA, 0, 3}))
	ch.mustApply(ch.appendRec("agent-a", p0, blk{prodA, 1, 2}, blk{prodB, 0, 4}))

	c := ch.next(format.KindAppend, "agent-a")
	c.Entries = []format.Entry{ch.entry(c.Gen, p0, blk{prodB, 1, 1}), ch.entry(c.Gen, p1, blk{prodA, 0, 5})}
	ch.mustApply(c)

	s := ch.m.State()
	if got := []uint64{s.Partitions[0].NextOffset, s.Partitions[1].NextOffset}; got[0] != 10 || got[1] != 5 {
		t.Fatalf("next offsets = %v, want [10 5]", got)
	}
	if len(s.Producers) != 3 {
		t.Fatalf("producers = %+v", s.Producers)
	}

	tests := []struct {
		name   string
		build  func() *format.Commit
		expect error
	}{
		{"wrong gen", func() *format.Commit {
			c := ch.appendRec("agent-a", p0, blk{prodA, 2, 1})
			c.Gen++
			c.Prev.Gen++
			return c
		}, ErrGeneration},
		{"wrong prev hash", func() *format.Commit {
			c := ch.appendRec("agent-a", p0, blk{prodA, 2, 1})
			c.Prev.SHA256[0] ^= 1
			return c
		}, ErrPrevHash},
		{"stale epoch", func() *format.Commit { c := ch.appendRec("agent-a", p0, blk{prodA, 2, 1}); c.Epoch = 2; return c }, ErrEpoch},
		{"other cluster", func() *format.Commit { c := ch.appendRec("agent-a", p0, blk{prodA, 2, 1}); c.Cluster = "c2"; return c }, ErrWrongGroup},
		{"other group", func() *format.Commit { c := ch.appendRec("agent-a", p0, blk{prodA, 2, 1}); c.CG = "x"; return c }, ErrWrongGroup},
		{"not owner", func() *format.Commit { return ch.appendRec("agent-b", p0, blk{prodA, 2, 1}) }, ErrNotOwner},
		{"unknown partition", func() *format.Commit {
			return ch.appendRec("agent-a", format.PartitionRef{Topic: "orders", Partition: 9}, blk{prodA, 0, 1})
		}, ErrUnknownPartition},
		{"offset gap", func() *format.Commit {
			c := ch.appendRec("agent-a", p0, blk{prodA, 2, 1})
			c.Entries[0].Offsets.First++
			c.Entries[0].Offsets.Last++
			return c
		}, ErrOffsetGap},
		{"offset reuse", func() *format.Commit {
			c := ch.appendRec("agent-a", p0, blk{prodA, 2, 1})
			c.Entries[0].Offsets.First--
			c.Entries[0].Offsets.Last--
			return c
		}, ErrOffsetGap},
		{"record count", func() *format.Commit {
			c := ch.appendRec("agent-a", p0, blk{prodA, 2, 2})
			c.Entries[0].Offsets.Last++
			return c
		}, ErrMalformed},
		{"duplicate sequence", func() *format.Commit { return ch.appendRec("agent-a", p0, blk{prodA, 1, 1}) }, ErrDuplicateSequence},
		{"sequence gap", func() *format.Commit { return ch.appendRec("agent-a", p0, blk{prodA, 3, 1}) }, ErrSequenceGap},
		{"new producer not at zero", func() *format.Commit {
			return ch.appendRec("agent-a", p0, blk{format.UUID{0x01, 0xc}, 4, 1})
		}, ErrUnknownProducer},
		{"duplicate inside one record", func() *format.Commit {
			return ch.appendRec("agent-a", p0, blk{prodA, 2, 1}, blk{prodA, 2, 1})
		}, ErrDuplicateSequence},
		{"same producer other partition is independent but must start at 0", func() *format.Commit {
			return ch.appendRec("agent-a", p1, blk{prodB, 1, 1})
		}, ErrUnknownProducer},
		{"atomic across entries", func() *format.Commit {
			c := ch.next(format.KindAppend, "agent-a")
			c.Entries = []format.Entry{ch.entry(c.Gen, p0, blk{prodA, 2, 1}), ch.entry(c.Gen, p1, blk{prodA, 9, 1})}
			return c
		}, ErrSequenceGap},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ch.t = t
			ch.reject(tt.build(), tt.expect)
		})
	}
	ch.t = t
	ch.mustApply(ch.appendRec("agent-a", p0, blk{prodA, 2, 1}, blk{prodA, 3, 1}))
}

func TestEpochChangeFencesTheOldOwner(t *testing.T) {
	ch := newChain(t, Config{}, nil)
	ch.mustApply(ch.appendRec("agent-a", p0, blk{prodA, 0, 1}))

	stale := ch.appendRec("agent-a", p0, blk{prodA, 1, 1})
	ch.mustApply(ch.epochChange("agent-b"))
	if s := ch.m.State(); s.Epoch != 2 || s.Owner != "agent-b" {
		t.Fatalf("after takeover: %+v", s)
	}

	stale.Gen, stale.Prev = ch.m.State().Head+1, &format.PrevLink{Gen: ch.m.State().Head, SHA256: ch.m.State().HeadHash}
	ch.reject(stale, ErrEpoch)
	ch.reject(ch.appendRec("agent-a", p0, blk{prodA, 1, 1}), ErrNotOwner)
	ch.mustApply(ch.appendRec("agent-b", p0, blk{prodA, 1, 1}))

	wrongFrom := ch.epochChange("agent-c")
	wrongFrom.Change.From, wrongFrom.Epoch = 1, 2
	ch.reject(wrongFrom, ErrEpoch)

	impostor := ch.epochChange("agent-c")
	impostor.Writer.Agent = "agent-d"
	ch.reject(impostor, ErrNotOwner)

	ch.mustApply(ch.epochChange("agent-a"))
	if s := ch.m.State(); s.Epoch != 3 || s.Owner != "agent-a" {
		t.Fatalf("after second takeover: %+v", s)
	}
}

func TestSealOnlyAllowsAnEpochChange(t *testing.T) {
	ch := newChain(t, Config{}, nil)
	ch.mustApply(ch.appendRec("agent-a", p0, blk{prodA, 0, 2}))
	ch.reject(ch.seal("agent-b"), ErrNotOwner)
	ch.mustApply(ch.seal("agent-a"))
	if !ch.m.State().Sealed {
		t.Fatal("not sealed")
	}
	ch.reject(ch.appendRec("agent-a", p0, blk{prodA, 1, 1}), ErrSealed)
	ch.reject(ch.trim("agent-a", p0, 1), ErrSealed)
	ch.reject(ch.seal("agent-a"), ErrSealed)

	handoff := ch.epochChange("agent-b")
	handoff.Change.Reason = format.ReasonHandoff
	ch.mustApply(handoff)
	if s := ch.m.State(); s.Sealed || s.Owner != "agent-b" || s.Epoch != 2 {
		t.Fatalf("after handoff: %+v", s)
	}
	ch.mustApply(ch.appendRec("agent-b", p0, blk{prodA, 1, 1}))
}

func TestTrim(t *testing.T) {
	ch := newChain(t, Config{}, nil)
	ch.mustApply(ch.appendRec("agent-a", p0, blk{prodA, 0, 10}))
	ch.mustApply(ch.trim("agent-a", p0, 5))
	ch.reject(ch.trim("agent-a", p0, 4), ErrTrimBackwards)
	ch.reject(ch.trim("agent-a", p0, 11), ErrTrimPastNext)
	ch.reject(ch.trim("agent-a", format.PartitionRef{Topic: "x", Partition: 0}, 0), ErrUnknownPartition)
	ch.reject(ch.trim("agent-b", p0, 6), ErrNotOwner)
	ch.mustApply(ch.trim("agent-a", p0, 5))
	ch.mustApply(ch.trim("agent-a", p0, 10))
	ch.mustApply(ch.trim("agent-a", p1, 0))

	s := ch.m.State()
	if s.Partitions[0].LogStart != 10 || s.Partitions[0].NextOffset != 10 {
		t.Fatalf("p0 = %+v", s.Partitions[0])
	}
	ch.mustApply(ch.appendRec("agent-a", p0, blk{prodA, 1, 1}))
	if got := ch.m.State().Partitions[0]; got.NextOffset != 11 || got.LogStart != 10 {
		t.Fatalf("append after full trim: %+v", got)
	}
}

type fakeSegments map[string]SegmentInfo

func (f fakeSegments) Segment(key string) (SegmentInfo, bool) {
	s, ok := f[key]
	return s, ok
}

func TestSegmentIntentsAndFooters(t *testing.T) {
	segs := fakeSegments{}
	ch := newChain(t, Config{}, segs)
	register := func(gen uint64, intents ...uint64) {
		info := SegmentInfo{}
		for _, g := range intents {
			info.Intents = append(info.Intents, Slot{CG: testCG, Gen: g})
		}
		b := blockRef(gen, 0, blk{n: 1})
		info.Blocks = []BlockLocation{{Offset: b.Range.Offset, Length: b.Range.Length, SHA256: b.SHA256}}
		segs[segmentFor(gen)] = info
	}

	ch.reject(ch.appendRec("agent-a", p0, blk{prodA, 0, 1}), ErrUnknownSegment)

	register(2, 5)
	ch.reject(ch.appendRec("agent-a", p0, blk{prodA, 0, 1}), ErrIntent)

	register(2, 2)
	badRange := ch.appendRec("agent-a", p0, blk{prodA, 0, 1})
	badRange.Entries[0].Blocks[0].Range.Length++
	ch.reject(badRange, ErrBlockMismatch)
	badHash := ch.appendRec("agent-a", p0, blk{prodA, 0, 1})
	badHash.Entries[0].Blocks[0].SHA256[0] ^= 1
	ch.reject(badHash, ErrBlockMismatch)

	ch.mustApply(ch.appendRec("agent-a", p0, blk{prodA, 0, 1}))
}

// An inline block needs no segment to say it may be in this slot, but it has
// to be the block the record names.
func TestAnInlineBlockIsTheOneItsReferenceNames(t *testing.T) {
	for _, segments := range []Segments{nil, fakeSegments{}} {
		ch := newChain(t, Config{}, segments)
		record := func(change func(*format.BlockRef)) *format.Commit {
			b := format.Block{Topic: p0.Topic, Partition: p0.Partition, Producer: prodA, Records: []format.Record{{Value: []byte("a")}, {Value: []byte("b")}}}
			raw, sum, err := format.EncodeBlock(&b)
			if err != nil {
				t.Fatal(err)
			}
			c := ch.next(format.KindAppend, "agent-a")
			c.Format = format.InlineCommitFormat
			ref := format.BlockRef{Data: raw, SHA256: sum, Records: 2, Producer: format.ProducerSeq{ID: prodA}}
			if change != nil {
				change(&ref)
			}
			c.Entries = []format.Entry{{Topic: p0.Topic, Partition: p0.Partition, Offsets: format.OffsetRange{Last: uint64(ref.Records) - 1}, Blocks: []format.BlockRef{ref}}}
			return c
		}
		for _, change := range []func(*format.BlockRef){
			func(b *format.BlockRef) { b.SHA256[0] ^= 1 },
			func(b *format.BlockRef) { b.Data = b.Data[:len(b.Data)-1] },
			func(b *format.BlockRef) { b.Records = 3 },
			func(b *format.BlockRef) { b.Producer.ID = prodB },
			func(b *format.BlockRef) { b.Producer.Seq = 1 },
		} {
			ch.reject(record(change), ErrMalformed)
		}
		ch.mustApply(record(nil))
		if next := ch.nextOffset(p0); next != 2 {
			t.Fatalf("next offset %d", next)
		}
	}
}

func TestApplyBytesLinksByCanonicalHash(t *testing.T) {
	ch := newChain(t, Config{}, nil)
	c := ch.appendRec("agent-a", p0, blk{prodA, 0, 1})
	raw, err := format.EncodeCommit(c)
	if err != nil {
		t.Fatal(err)
	}
	if err := ch.m.ApplyBytes(raw); err != nil {
		t.Fatal(err)
	}
	if got, want := ch.m.State().HeadHash, format.SumSHA256(raw); got != want {
		t.Fatalf("head hash %s, want sha256 of the stored bytes %s", got, want)
	}
}
