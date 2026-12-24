package chain

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"pgregory.net/rapid"

	"github.com/jackeddisciple/pipberry/internal/check/refmodel"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/format"
)

// snapshot renders a State in the reference model's shape.
func snapshot(s *State) refmodel.State {
	out := refmodel.State{
		Cluster: s.Cluster(), CG: s.CG(), Head: s.Head(), HeadHash: s.HeadHash(),
		Epoch: s.Epoch(), Owner: s.Owner(), Sealed: s.Sealed(), Successor: s.Successor(),
	}
	for _, ref := range s.Partitions() {
		p, _ := s.Partition(ref)
		out.Partitions = append(out.Partitions, refmodel.PartitionState{Topic: ref.Topic, Partition: ref.Partition, NextOffset: p.Next, LogStart: p.LogStart})
	}
	for _, ps := range s.Producers().Snapshot() {
		st := refmodel.ProducerState{Topic: ps.Part.Topic, Partition: ps.Part.Partition, ID: ps.ID, LastSeq: ps.LastSeq, LastWriteMs: ps.LastWriteMs}
		for _, b := range ps.Recent {
			st.Recent = append(st.Recent, refmodel.Batch{Seq: b.Seq, First: b.First, Last: b.Last})
		}
		out.Producers = append(out.Producers, st)
	}
	if out.Producers == nil {
		out.Producers = []refmodel.ProducerState{}
	}
	return out
}

func TestGoldenSnapshotReplaysLikeTheReferenceModel(t *testing.T) {
	dir := "../../../testdata/formats/snapshot/cg/orders.g0/log"
	var files []string
	if err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			files = append(files, path)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if len(files) != 6 {
		t.Fatalf("found %d golden records", len(files))
	}
	s, m := New(producer.Config{}), refmodel.New(refmodel.Config{}, nil)
	kinds := map[format.Kind]bool{}
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		c, err := s.ApplyBytes(raw)
		if err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		kinds[c.Kind] = true
		if err := m.ApplyBytes(raw); err != nil {
			t.Fatal(err)
		}
	}
	if len(kinds) != 5 {
		t.Fatalf("golden chain covers kinds %v", kinds)
	}
	if diff := cmp.Diff(m.State(), snapshot(s)); diff != "" {
		t.Fatalf("(-refmodel +chain):\n%s", diff)
	}
}

func TestRejectedRecordsLeaveTheStateUnchanged(t *testing.T) {
	s := New(producer.Config{})
	if _, err := s.ApplyBytes([]byte(`{"format":1}`)); !errors.Is(err, ErrMalformed) {
		t.Fatalf("got %v", err)
	}
	g := genesis()
	raw, _ := format.EncodeCommit(g)
	if err := s.Apply(g, raw); err != nil {
		t.Fatal(err)
	}
	before := snapshot(s)
	if err := s.Apply(g, raw); !errors.Is(err, ErrNoGenesis) {
		t.Fatalf("second genesis: %v", err)
	}
	bad := appendAt(s, 2, 0, 0)
	bad.Entries[0].Offsets = format.OffsetRange{First: 5, Last: 5}
	if err := s.Apply(bad, mustEncode(t, bad)); !errors.Is(err, ErrOffsetGap) {
		t.Fatalf("gap: %v", err)
	}
	if diff := cmp.Diff(before, snapshot(s)); diff != "" {
		t.Fatalf("state moved:\n%s", diff)
	}
	clone := s.Clone()
	good := appendAt(s, 2, 0, 0)
	if err := s.Apply(good, mustEncode(t, good)); err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff(before, snapshot(clone)); diff != "" {
		t.Fatalf("applying to the original changed the clone:\n%s", diff)
	}
}

func mustEncode(t *testing.T, c *format.Commit) []byte {
	t.Helper()
	raw, err := format.EncodeCommit(c)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

var (
	agents = []string{"agent-a", "agent-b", "agent-c"}
	parts  = []format.PartitionRef{{Topic: "orders", Partition: 0}, {Topic: "orders", Partition: 1}, {Topic: "audit", Partition: 0}}
	ids    = []format.UUID{{0x01, 15: 1}, {0x01, 15: 2}, {0x01, 15: 3}}
)

func genesis() *format.Commit {
	return &format.Commit{
		Format: 1, Cluster: "c1", CG: "orders.g0", Gen: 1, Kind: format.KindGenesis, Epoch: 1,
		Writer:    format.Writer{Agent: "agent-a", Attempt: format.NewULID(1, [10]byte{1})},
		CreatedMs: 1000,
		Genesis:   &format.Genesis{Owner: "agent-a", Partitions: parts[:2]},
	}
}

func segKey(n uint64) string {
	return format.SegmentKey(1765400000000, "agent-a", 1, format.NewULID(n, [10]byte{byte(n)}))
}

// appendAt builds a valid one-block append for partition 0 from s.
func appendAt(s *State, gen uint64, prod int, seq uint64) *format.Commit {
	p, _ := s.Partition(parts[0])
	return &format.Commit{
		Format: 1, Cluster: "c1", CG: "orders.g0", Gen: gen, Kind: format.KindAppend, Epoch: s.Epoch(),
		Writer:    format.Writer{Agent: s.Owner(), Attempt: format.NewULID(gen, [10]byte{2})},
		Prev:      &format.PrevLink{Gen: gen - 1, SHA256: s.HeadHash()},
		CreatedMs: 2000,
		Entries: []format.Entry{{Topic: parts[0].Topic, Partition: 0, Offsets: format.OffsetRange{First: p.Next, Last: p.Next},
			Blocks: []format.BlockRef{{Segment: segKey(gen), Range: format.ByteRange{Offset: 0, Length: 10}, SHA256: format.SumSHA256([]byte{byte(gen)}), Records: 1, Producer: format.ProducerSeq{ID: ids[prod], Seq: seq}}}}},
	}
}

var errorPairs = []struct{ chain, model error }{
	{ErrMalformed, refmodel.ErrMalformed},
	{ErrNoGenesis, refmodel.ErrNoGenesis},
	{ErrWrongGroup, refmodel.ErrWrongGroup},
	{ErrGeneration, refmodel.ErrGeneration},
	{ErrPrevHash, refmodel.ErrPrevHash},
	{ErrEpoch, refmodel.ErrEpoch},
	{ErrNotOwner, refmodel.ErrNotOwner},
	{ErrSealed, refmodel.ErrSealed},
	{ErrUnknownPartition, refmodel.ErrUnknownPartition},
	{ErrOffsetGap, refmodel.ErrOffsetGap},
	{ErrDuplicateSequence, refmodel.ErrDuplicateSequence},
	{ErrSequenceGap, refmodel.ErrSequenceGap},
	{ErrUnknownProducer, refmodel.ErrUnknownProducer},
	{ErrTrimBackwards, refmodel.ErrTrimBackwards},
	{ErrTrimPastNext, refmodel.ErrTrimPastNext},
}

func errorClass(err error) string {
	if err == nil {
		return "ok"
	}
	for _, p := range errorPairs {
		if errors.Is(err, p.chain) || errors.Is(err, p.model) {
			return strings.TrimPrefix(p.chain.Error(), "chain: ")
		}
	}
	return "unknown: " + err.Error()
}

// gen builds the next record from the current state, sometimes breaking
// one rule on purpose.
type gen struct {
	t     *rapid.T
	s     *State
	ms    int64
	salt  uint64
	wrong func(name string) bool
}

func (g *gen) record(kind format.Kind) *format.Commit {
	g.salt++
	head := g.s.Head()
	c := &format.Commit{
		Format: 1, Cluster: "c1", CG: "orders.g0", Gen: head + 1, Kind: kind, Epoch: g.s.Epoch(),
		Writer:    format.Writer{Agent: g.s.Owner(), Attempt: format.NewULID(g.salt, [10]byte{byte(g.salt), byte(g.salt >> 8)})},
		Prev:      &format.PrevLink{Gen: head, SHA256: g.s.HeadHash()},
		CreatedMs: g.ms,
	}
	if g.wrong("gen") {
		c.Gen += 1 + rapid.Uint64Range(0, 2).Draw(g.t, "gen skew")
		c.Prev.Gen = c.Gen - 1
	}
	if g.wrong("prev") {
		c.Prev.SHA256[0] ^= 1
	}
	if g.wrong("epoch") {
		c.Epoch++
	}
	if g.wrong("writer") {
		c.Writer.Agent = rapid.SampledFrom(agents).Draw(g.t, "writer")
	}
	if g.wrong("group") {
		c.CG = "other.g0"
	}
	return c
}

func (g *gen) nextSeq(k producer.Key, staged map[producer.Key]uint64) uint64 {
	if n, ok := staged[k]; ok {
		return n
	}
	if e := g.s.Producers().Lookup(k, g.ms); e != nil {
		return e.LastSeq + 1
	}
	return 0
}

func (g *gen) append() *format.Commit {
	c := g.record(format.KindAppend)
	inline := rapid.Bool().Draw(g.t, "inline")
	if inline {
		c.Format = format.InlineCommitFormat
	}
	used := map[format.PartitionRef]bool{}
	staged := map[producer.Key]uint64{}
	for range rapid.IntRange(1, 2).Draw(g.t, "entries") {
		ref := rapid.SampledFrom(parts).Draw(g.t, "part")
		if used[ref] {
			continue
		}
		used[ref] = true
		p, _ := g.s.Partition(ref)
		first := p.Next
		if g.wrong("offset") {
			first += rapid.Uint64Range(1, 3).Draw(g.t, "offset skew")
		}
		e := format.Entry{Topic: ref.Topic, Partition: ref.Partition, Offsets: format.OffsetRange{First: first}}
		total := uint64(0)
		for range rapid.IntRange(1, 3).Draw(g.t, "blocks") {
			k := producer.Key{Part: ref, ID: rapid.SampledFrom(ids).Draw(g.t, "producer")}
			seq := g.nextSeq(k, staged)
			if g.wrong("seq") {
				seq = rapid.Uint64Range(0, seq+2).Draw(g.t, "bad seq")
			}
			staged[k] = seq + 1
			n := rapid.Uint32Range(1, 4).Draw(g.t, "records")
			g.salt++
			b := format.BlockRef{Records: n, Producer: format.ProducerSeq{ID: k.ID, Seq: seq}}
			if inline {
				blk := format.Block{Topic: ref.Topic, Partition: ref.Partition, Producer: k.ID, Seq: seq, Records: make([]format.Record, n)}
				raw, sum, err := format.EncodeBlock(&blk)
				if err != nil {
					g.t.Fatal(err)
				}
				b.Data, b.SHA256 = raw, sum
			} else {
				b.Segment, b.Range, b.SHA256 = segKey(g.salt), format.ByteRange{Offset: g.salt, Length: 9}, format.SumSHA256([]byte(fmt.Sprint(g.salt)))
			}
			e.Blocks = append(e.Blocks, b)
			total += uint64(n)
		}
		e.Offsets.Last = first + total - 1
		c.Entries = append(c.Entries, e)
	}
	return c
}

func (g *gen) next() *format.Commit {
	kinds := []format.Kind{format.KindAppend, format.KindAppend, format.KindAppend, format.KindAppend, format.KindEpochChange, format.KindSeal, format.KindTrim}
	kind := rapid.SampledFrom(kinds).Draw(g.t, "kind")
	if g.s.Sealed() && !g.wrong("after seal") {
		kind = format.KindEpochChange
	}
	switch kind {
	case format.KindAppend:
		return g.append()
	case format.KindEpochChange:
		c := g.record(kind)
		owner := rapid.SampledFrom(agents).Draw(g.t, "new owner")
		c.Epoch, c.Writer.Agent = g.s.Epoch()+1, owner
		from := g.s.Epoch()
		if g.wrong("from") {
			from++
			c.Epoch++
		}
		c.Change = &format.EpochChange{From: from, Owner: owner, Reason: format.ReasonTakeover}
		if g.wrong("change owner") {
			c.Writer.Agent = agents[(slicesIndex(agents, owner)+1)%len(agents)]
		}
		return c
	case format.KindSeal:
		c := g.record(kind)
		c.Seal = &format.Seal{Successor: rapid.SampledFrom(append([]string{""}, agents...)).Draw(g.t, "successor")}
		return c
	default:
		c := g.record(kind)
		ref := rapid.SampledFrom(parts).Draw(g.t, "trim part")
		p, _ := g.s.Partition(ref)
		start := rapid.Uint64Range(p.LogStart, p.Next).Draw(g.t, "log start")
		if g.wrong("trim") {
			start = rapid.SampledFrom([]uint64{p.Next + 1, max(p.LogStart, 1) - 1}).Draw(g.t, "bad log start")
		}
		c.Trims = []format.Trim{{Topic: ref.Topic, Partition: ref.Partition, LogStart: start}}
		return c
	}
}

func slicesIndex(s []string, v string) int {
	for i, x := range s {
		if x == v {
			return i
		}
	}
	return -1
}

// TestChainAgreesWithTheReferenceModel replays random chains, some records
// breaking one rule, through both and requires the same verdict for every
// record and the same state after it.
func TestChainAgreesWithTheReferenceModel(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		window := rapid.IntRange(1, 5).Draw(t, "window")
		expiry := rapid.Int64Range(500, 5000).Draw(t, "expiry")
		s := New(producer.Config{Window: window, ExpiryMs: expiry})
		m := refmodel.New(refmodel.Config{DedupWindow: window, ProducerExpiryMs: expiry}, nil)
		g := &gen{t: t, s: s, ms: 1000}
		g.wrong = func(name string) bool { return rapid.IntRange(0, 39).Draw(t, "break "+name) == 0 }
		raw := mustEncodeRapid(t, genesis())
		if _, err := s.ApplyBytes(raw); err != nil {
			t.Fatal(err)
		}
		if err := m.ApplyBytes(raw); err != nil {
			t.Fatal(err)
		}
		accepted := 0
		for range rapid.IntRange(1, 80).Draw(t, "records") {
			g.ms += rapid.SampledFrom([]int64{0, 1, 50, 400, 3000, -200}).Draw(t, "time step")
			c := g.next()
			raw, err := format.EncodeCommit(c)
			if err != nil {
				continue
			}
			_, errChain := s.ApplyBytes(raw)
			errModel := m.ApplyBytes(raw)
			if a, b := errorClass(errChain), errorClass(errModel); a != b {
				t.Fatalf("gen %d %s: chain says %q (%v), model says %q (%v)", c.Gen, c.Kind, a, errChain, b, errModel)
			}
			if errChain == nil {
				accepted++
			}
			if diff := cmp.Diff(m.State(), snapshot(s)); diff != "" {
				t.Fatalf("after gen %d %s (-refmodel +chain):\n%s", c.Gen, c.Kind, diff)
			}
		}
		_ = accepted
	})
}

func mustEncodeRapid(t *rapid.T, c *format.Commit) []byte {
	raw, err := format.EncodeCommit(c)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
