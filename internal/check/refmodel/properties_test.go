package refmodel

import (
	"errors"
	"testing"

	"github.com/google/go-cmp/cmp"
	"pgregory.net/rapid"

	"github.com/jackeddisciple/pipberry/internal/format"
)

var (
	agents    = []string{"agent-a", "agent-b", "agent-c"}
	producers = []format.UUID{prodA, prodB, {0x01, 0xc}}
	parts     = []format.PartitionRef{p0, p1}
)

// shadow is an independent tally of what a valid chain implies.
type shadow struct {
	epoch     uint64
	owner     string
	sealed    bool
	next      map[format.PartitionRef]uint64
	logStart  map[format.PartitionRef]uint64
	committed map[producerKey][]Batch
}

func newShadow() *shadow {
	return &shadow{
		epoch: 1, owner: "agent-a",
		next: map[format.PartitionRef]uint64{}, logStart: map[format.PartitionRef]uint64{},
		committed: map[producerKey][]Batch{},
	}
}

func (s *shadow) nextSeq(k producerKey) uint64 { return uint64(len(s.committed[k])) }

// expectDecision is the producer table derived from the shadow, not the model.
func (s *shadow) expectDecision(k producerKey, seq uint64) Decision {
	batches := s.committed[k]
	n := uint64(len(batches))
	switch {
	case seq == n:
		return Decision{Verdict: Accept}
	case n == 0:
		return Decision{Verdict: UnknownProducer}
	case seq > n:
		return Decision{Verdict: OutOfOrderSequence}
	case seq+DefaultDedupWindow >= n:
		return Decision{Verdict: Duplicate, Original: batches[seq]}
	default:
		return Decision{Verdict: DuplicateOutOfWindow}
	}
}

type mutation struct {
	name  string
	apply func(c *format.Commit)
	want  error
}

func otherAgent(t *rapid.T, not string) string {
	return rapid.SampledFrom(agents).Filter(func(a string) bool { return a != not }).Draw(t, "other")
}

func (s *shadow) genRecord(t *rapid.T, ch *chain) *format.Commit {
	op := "epoch_change"
	if !s.sealed {
		op = rapid.SampledFrom([]string{"append", "append", "append", "append", "epoch_change", "seal", "trim"}).Draw(t, "op")
	}
	switch op {
	case "append":
		c := ch.next(format.KindAppend, s.owner)
		chosen := rapid.SliceOfNDistinct(rapid.SampledFrom(parts), 1, 2, func(p format.PartitionRef) string { return p.Topic + string(rune(p.Partition)) }).Draw(t, "parts")
		used := map[producerKey]uint64{}
		for _, part := range chosen {
			e := format.Entry{Topic: part.Topic, Partition: part.Partition, Offsets: format.OffsetRange{First: s.next[part]}}
			off := s.next[part]
			for i := range rapid.IntRange(1, 3).Draw(t, "blocks") {
				prod := rapid.SampledFrom(producers).Draw(t, "producer")
				k := producerKey{part: part, id: prod}
				seq := s.nextSeq(k) + used[k]
				used[k]++
				n := rapid.Uint32Range(1, 5).Draw(t, "records")
				e.Blocks = append(e.Blocks, blockRef(c.Gen, i, blk{prod, seq, n}))
				off += uint64(n)
			}
			e.Offsets.Last = off - 1
			c.Entries = append(c.Entries, e)
		}
		return c
	case "epoch_change":
		return ch.epochChange(rapid.SampledFrom(agents).Draw(t, "new owner"))
	case "seal":
		return ch.seal(s.owner)
	default:
		part := rapid.SampledFrom(parts).Draw(t, "trim part")
		return ch.trim(s.owner, part, rapid.Uint64Range(s.logStart[part], s.next[part]).Draw(t, "log start"))
	}
}

func (s *shadow) mutations(t *rapid.T, c *format.Commit) []mutation {
	ms := []mutation{
		{"gen", func(c *format.Commit) { c.Gen++; c.Prev.Gen++ }, ErrGeneration},
		{"prev", func(c *format.Commit) { c.Prev.SHA256[rapid.IntRange(0, 31).Draw(t, "byte")] ^= 0x40 }, ErrPrevHash},
		{"cluster", func(c *format.Commit) { c.Cluster = "elsewhere" }, ErrWrongGroup},
	}
	switch c.Kind {
	case format.KindEpochChange:
		ms = append(ms,
			mutation{"from", func(c *format.Commit) { c.Change.From++; c.Epoch++ }, ErrEpoch},
			mutation{"impostor", func(c *format.Commit) { c.Writer.Agent = otherAgent(t, c.Change.Owner) }, ErrNotOwner})
	case format.KindAppend:
		ms = append(ms,
			mutation{"epoch", func(c *format.Commit) { c.Epoch++ }, ErrEpoch},
			mutation{"owner", func(c *format.Commit) { c.Writer.Agent = otherAgent(t, s.owner) }, ErrNotOwner},
			mutation{"offset gap", func(c *format.Commit) { c.Entries[0].Offsets.First++; c.Entries[0].Offsets.Last++ }, ErrOffsetGap})
		b := &c.Entries[0].Blocks[0]
		if b.Producer.Seq == 0 {
			ms = append(ms, mutation{"unknown producer", func(c *format.Commit) { c.Entries[0].Blocks[0].Producer.Seq = 1 }, ErrUnknownProducer})
		} else {
			ms = append(ms,
				mutation{"duplicate seq", func(c *format.Commit) { c.Entries[0].Blocks[0].Producer.Seq-- }, ErrDuplicateSequence},
				mutation{"skip seq", func(c *format.Commit) { c.Entries[0].Blocks[0].Producer.Seq++ }, ErrSequenceGap})
		}
	case format.KindTrim:
		part := c.Trims[0].Ref()
		ms = append(ms,
			mutation{"owner", func(c *format.Commit) { c.Writer.Agent = otherAgent(t, s.owner) }, ErrNotOwner},
			mutation{"past next", func(c *format.Commit) { c.Trims[0].LogStart = s.next[part] + 1 }, ErrTrimPastNext})
		if s.logStart[part] > 0 {
			ms = append(ms, mutation{"backwards", func(c *format.Commit) { c.Trims[0].LogStart = s.logStart[part] - 1 }, ErrTrimBackwards})
		}
	case format.KindSeal:
		ms = append(ms, mutation{"owner", func(c *format.Commit) { c.Writer.Agent = otherAgent(t, s.owner) }, ErrNotOwner})
	case format.KindGenesis:
	}
	return ms
}

func clone(t *rapid.T, c *format.Commit) *format.Commit {
	b, err := format.EncodeCommit(c)
	if err != nil {
		t.Fatalf("generator produced an invalid record: %v", err)
	}
	out, err := format.DecodeCommit(b)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func (s *shadow) record(c *format.Commit) {
	switch c.Kind {
	case format.KindAppend:
		for _, e := range c.Entries {
			first := e.Offsets.First
			for _, b := range e.Blocks {
				k := producerKey{part: e.Ref(), id: b.Producer.ID}
				last := first + uint64(b.Records) - 1
				s.committed[k] = append(s.committed[k], Batch{Seq: b.Producer.Seq, First: first, Last: last})
				first = last + 1
			}
			s.next[e.Ref()] = e.Offsets.Last + 1
		}
	case format.KindEpochChange:
		s.epoch, s.owner, s.sealed = c.Epoch, c.Change.Owner, false
	case format.KindSeal:
		s.sealed = true
	case format.KindTrim:
		for _, tr := range c.Trims {
			s.logStart[tr.Ref()] = tr.LogStart
		}
	case format.KindGenesis:
	}
}

func (s *shadow) check(t *rapid.T, m *Model, records int) {
	st := m.State()
	if st.Head != uint64(records) || st.Epoch != s.epoch || st.Owner != s.owner || st.Sealed != s.sealed {
		t.Fatalf("model %+v disagrees with shadow epoch=%d owner=%s sealed=%v head=%d", st, s.epoch, s.owner, s.sealed, records)
	}
	for _, p := range st.Partitions {
		ref := format.PartitionRef{Topic: p.Topic, Partition: p.Partition}
		if p.NextOffset != s.next[ref] || p.LogStart != s.logStart[ref] || p.LogStart > p.NextOffset {
			t.Fatalf("partition %+v, shadow next=%d logStart=%d", p, s.next[ref], s.logStart[ref])
		}
	}
	for _, part := range parts {
		for _, prod := range producers {
			k := producerKey{part: part, id: prod}
			for _, seq := range []uint64{0, 1, s.nextSeq(k), s.nextSeq(k) + 1} {
				if s.nextSeq(k) > 0 && seq < s.nextSeq(k) && seq >= 1 {
					seq = rapid.Uint64Range(0, s.nextSeq(k)-1).Draw(t, "probe")
				}
				if got, want := m.CheckProducer(part, prod, seq), s.expectDecision(k, seq); got != want {
					t.Fatalf("CheckProducer(%v, %x, %d) = %+v, shadow says %+v", part, prod[:2], seq, got, want)
				}
			}
		}
	}
}

// Random valid chains are accepted, and the model agrees with an independent
// tally: contiguous offsets, epochs that only step by one, monotone trims and
// the producer table. Random single-rule violations are rejected with their
// specific error and change nothing.
func TestChainProperties(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		ch := newChain(t, Config{}, nil)
		s := newShadow()
		var stored [][]byte
		records := 1
		for range rapid.IntRange(1, 60).Draw(t, "steps") {
			c := s.genRecord(t, ch)
			if rapid.Bool().Draw(t, "mutate") {
				ms := s.mutations(t, c)
				mu := rapid.SampledFrom(ms).Draw(t, "mutation")
				bad := clone(t, c)
				mu.apply(bad)
				before := ch.m.State()
				if err := ch.m.Apply(bad); !errors.Is(err, mu.want) {
					t.Fatalf("mutation %q on %s: got %v, want %v", mu.name, c.Kind, err, mu.want)
				}
				if diff := cmp.Diff(before, ch.m.State()); diff != "" {
					t.Fatalf("rejected mutation %q changed state:\n%s", mu.name, diff)
				}
			}
			if s.sealed && rapid.Bool().Draw(t, "poke sealed") {
				poke := ch.next(format.KindSeal, s.owner)
				poke.Seal = &format.Seal{}
				if err := ch.m.Apply(poke); !errors.Is(err, ErrSealed) {
					t.Fatalf("record after seal: %v", err)
				}
			}
			prevEpoch := ch.m.State().Epoch
			raw, err := format.EncodeCommit(c)
			if err != nil {
				t.Fatal(err)
			}
			if err := ch.m.ApplyBytes(raw); err != nil {
				t.Fatalf("valid %s rejected: %v", c.Kind, err)
			}
			stored = append(stored, raw)
			records++
			s.record(c)
			if e := ch.m.State().Epoch; e != prevEpoch && (c.Kind != format.KindEpochChange || e != prevEpoch+1) {
				t.Fatalf("epoch moved %d -> %d on %s", prevEpoch, e, c.Kind)
			}
			s.check(t, ch.m, records)
		}

		// Hash links are checkable from the bytes alone.
		for i := 1; i < len(stored); i++ {
			c, _ := format.DecodeCommit(stored[i])
			if c.Prev.SHA256 != format.SumSHA256(stored[i-1]) {
				t.Fatalf("gen %d does not link to the bytes of gen %d", c.Gen, c.Gen-1)
			}
		}
	})
}

// Replaying the same stored bytes always rebuilds the same state.
func TestReplayIsDeterministic(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		ch := newChain(t, Config{}, nil)
		s := newShadow()
		genesis, err := format.EncodeCommit(&format.Commit{
			Format: 1, Cluster: testCluster, CG: testCG, Gen: 1, Kind: format.KindGenesis, Epoch: 1,
			Writer:  format.Writer{Agent: "admin", Attempt: attempt(1)},
			Genesis: &format.Genesis{Owner: "agent-a", Partitions: []format.PartitionRef{p0, p1}},
		})
		if err != nil {
			t.Fatal(err)
		}
		stored := [][]byte{genesis}
		for range rapid.IntRange(1, 40).Draw(t, "steps") {
			c := s.genRecord(t, ch)
			raw, err := format.EncodeCommit(c)
			if err != nil {
				t.Fatal(err)
			}
			if err := ch.m.ApplyBytes(raw); err != nil {
				t.Fatal(err)
			}
			s.record(c)
			stored = append(stored, raw)
		}
		replay := New(Config{}, nil)
		for _, b := range stored {
			if err := replay.ApplyBytes(b); err != nil {
				t.Fatal(err)
			}
		}
		if diff := cmp.Diff(ch.m.State(), replay.State()); diff != "" {
			t.Fatalf("replay diverged (-live +replay):\n%s", diff)
		}
	})
}
