package verifier

import (
	"fmt"
	"slices"
	"testing"

	"github.com/jackeddisciple/pipberry/verifier/internal/wire"
)

const testGroup = "orders.g0"

var (
	p0   = wire.Partition{Topic: "orders", Index: 0}
	p1   = wire.Partition{Topic: "orders", Index: 1}
	prod = wire.UUID{1}
	late = wire.UUID{2}
)

func sumOf(gen uint64) wire.Hash { return wire.Sum(fmt.Append(nil, gen)) }

// history builds a valid chain, which a test then breaks in one place.
type history struct {
	recs  []*wire.Commit
	epoch uint64
	owner string
	next  map[wire.Partition]uint64
	seqs  map[wire.UUID]uint64
	ms    int64
}

func newHistory() *history {
	h := &history{epoch: 1, owner: "a", next: map[wire.Partition]uint64{}, seqs: map[wire.UUID]uint64{}, ms: 1000}
	h.add(&wire.Commit{Kind: wire.Genesis, Owner: "a", Partitions: []wire.Partition{p0, p1}})
	return h
}

func (h *history) add(c *wire.Commit) *wire.Commit {
	c.CG, c.Gen, c.CreatedMs = testGroup, uint64(len(h.recs)+1), h.ms
	if c.Epoch == 0 {
		c.Epoch = h.epoch
	}
	if c.Writer == "" {
		c.Writer = h.owner
	}
	if c.Gen > 1 {
		c.Prev = &wire.Link{Gen: c.Gen - 1, SHA256: sumOf(c.Gen - 1)}
	}
	h.ms += 10
	h.recs = append(h.recs, c)
	return c
}

func (h *history) append(p wire.Partition, id wire.UUID, records uint32) *wire.Commit {
	first := h.next[p]
	c := h.add(&wire.Commit{Kind: wire.Append, Entries: []wire.Entry{{Partition: p, First: first, Last: first + uint64(records) - 1,
		Blocks: []wire.BlockRef{{Segment: fmt.Sprintf("s%d", len(h.recs)), Length: 1, Records: records, Producer: id, Seq: h.seqs[id]}}}}})
	c.EntriesRaw = fmt.Appendf(nil, "entries of %d", c.Gen)
	h.next[p] += uint64(records)
	h.seqs[id]++
	return c
}

func (h *history) change(to string) *wire.Commit {
	h.epoch++
	h.owner = to
	return h.add(&wire.Commit{Kind: wire.EpochChange, From: h.epoch - 1, Owner: to})
}

func (h *history) seal() *wire.Commit { return h.add(&wire.Commit{Kind: wire.Seal}) }

func (h *history) trim(p wire.Partition, to uint64) {
	h.add(&wire.Commit{Kind: wire.Trim, Trims: []wire.TrimTo{{Partition: p, LogStart: to}}})
}

type seen struct {
	code Code
	gen  uint64
}

type run struct {
	*replay
	seen []seen
	said []string
}

func newRun() *run {
	r := &run{}
	r.replay = newReplay(testGroup, func(string) rules { return rules{window: 2, expiryMs: 1000} }, 100, func(code Code, gen uint64, format string, args ...any) {
		r.seen = append(r.seen, seen{code, gen})
		r.said = append(r.said, fmt.Sprintf("%s at %d: %s", code, gen, fmt.Sprintf(format, args...)))
	})
	return r
}

func (r *run) all(recs []*wire.Commit) *run {
	for i, c := range recs {
		r.apply(uint64(i+1), sumOf(uint64(i+1)), c)
	}
	return r
}

func (r *run) expect(t *testing.T, want ...seen) {
	t.Helper()
	if !slices.Equal(r.seen, want) {
		t.Errorf("got %q, want %v", r.said, want)
	}
}

func fullHistory() *history {
	h := newHistory()
	h.append(p0, prod, 3) // 2
	h.append(p1, prod, 1) // 3, sequence 1 is per partition so this one is fixed below
	h.recs[2].Entries[0].Blocks[0].Seq = 0
	h.seqs[prod] = 1
	h.append(p0, prod, 2) // 4
	h.trim(p0, 3)         // 5
	h.seal()              // 6
	h.change("b")         // 7
	h.append(p0, late, 1) // 8
	h.append(p0, prod, 4) // 9
	return h
}

func TestAValidChainReplaysCleanly(t *testing.T) {
	r := newRun().all(fullHistory().recs)
	r.expect(t)
	if r.gen != 9 || r.epoch != 2 || r.owner != "b" || r.sealed || !r.exact {
		t.Errorf("state: %+v", r.replay)
	}
	if p := r.parts[p0]; p.next != 10 || p.logStart != 3 || p.producers[prod].last != 2 || len(p.producers[prod].recent) != 2 {
		t.Errorf("partition 0: %+v", p)
	}
	if len(r.refs) != 5 || r.refs[4].last != 9 || r.refs[4].Seq != 2 {
		t.Errorf("references: %+v", r.refs)
	}
}

func TestEveryChainRuleHasItsCode(t *testing.T) {
	for _, c := range []struct {
		name   string
		breaks func(h *history)
		want   []seen
	}{
		{"generation in the record", func(h *history) { h.recs[3].Gen = 9 }, []seen{{ChainGap, 4}}},
		{"genesis epoch", func(h *history) { h.recs[0].Epoch = 2 }, []seen{{GenesisRecord, 1}}},
		{"genesis writer", func(h *history) { h.recs[0].Writer = "x" }, []seen{{GenesisRecord, 1}}},
		{"genesis with a link", func(h *history) { h.recs[0].Prev = &wire.Link{Gen: 1} }, []seen{{GenesisRecord, 1}}},
		{"genesis partition twice", func(h *history) { h.recs[0].Partitions = append(h.recs[0].Partitions, p1) }, []seen{{GenesisRecord, 1}}},
		{"second genesis", func(h *history) { h.recs[4].Kind = wire.Genesis }, []seen{{GenesisRecord, 5}}},
		{"link hash", func(h *history) { h.recs[3].Prev.SHA256[0]++ }, []seen{{HashLink, 4}}},
		{"link generation", func(h *history) { h.recs[3].Prev.Gen = 2 }, []seen{{HashLink, 4}}},
		{"no link", func(h *history) { h.recs[3].Prev = nil }, []seen{{HashLink, 4}}},
		{"append at an old epoch", func(h *history) { h.recs[7].Epoch = 1 }, []seen{{EpochRule, 8}}},
		{"append at a future epoch", func(h *history) { h.recs[7].Epoch = 3 }, []seen{{EpochRule, 8}}},
		{"append by someone else", func(h *history) { h.recs[7].Writer = "a" }, []seen{{EpochRule, 8}}},
		{"change from the wrong epoch", func(h *history) { h.recs[6].From = 3 }, []seen{{EpochRule, 7}}},
		{"change for someone else", func(h *history) { h.recs[6].Writer = "a" }, []seen{{EpochRule, 7}}},
		{"append after a seal", func(h *history) {
			h.recs[6] = h.recs[7]
			h.recs[6].Gen, h.recs[6].Epoch, h.recs[6].Writer, h.recs[6].Prev = 7, 1, "a", &wire.Link{Gen: 6, SHA256: sumOf(6)}
			h.recs = h.recs[:7]
		}, []seen{{AfterSeal, 7}}},
		{"offset skipped", func(h *history) { e := &h.recs[8].Entries[0]; e.First++; e.Last++ }, []seen{{OffsetGap, 9}}},
		{"offset reused", func(h *history) { e := &h.recs[8].Entries[0]; e.First--; e.Last-- }, []seen{{OffsetGap, 9}}},
		{"range and records differ", func(h *history) { h.recs[8].Entries[0].Last++ }, []seen{{OffsetGap, 9}}},
		{"offsets backwards", func(h *history) { e := &h.recs[8].Entries[0]; e.Last = e.First - 1 }, []seen{{OffsetGap, 9}}},
		{"unknown partition", func(h *history) { h.recs[8].Entries[0].Index = 7 }, []seen{{OffsetGap, 9}}},
		{"partition twice", func(h *history) {
			e := h.recs[8].Entries[0]
			e.First, e.Last = 10, 13
			e.Blocks = []wire.BlockRef{{Segment: "x", Records: 4, Producer: prod, Seq: 3}}
			h.recs[8].Entries = append(h.recs[8].Entries, e)
		}, []seen{{OffsetGap, 9}}},
		{"trim backwards", func(h *history) { h.trim(p0, 2) }, []seen{{TrimRange, 10}}},
		{"trim past the end", func(h *history) { h.trim(p0, 11) }, []seen{{TrimRange, 10}}},
		{"trim of an unknown partition", func(h *history) { h.trim(wire.Partition{Topic: "x"}, 0) }, []seen{{TrimRange, 10}}},
		{"sequence repeated", func(h *history) { h.recs[8].Entries[0].Blocks[0].Seq = 1 }, []seen{{ProducerSequence, 9}}},
		{"sequence skipped", func(h *history) { h.recs[8].Entries[0].Blocks[0].Seq = 3 }, []seen{{ProducerSequence, 9}}},
		{"new producer not at zero", func(h *history) { h.recs[7].Entries[0].Blocks[0].Seq = 1 }, []seen{{ProducerSequence, 8}}},
		{"clock backwards", func(h *history) { h.recs[8].CreatedMs -= 111 }, []seen{{ClockBackwards, 9}}},
		{"clock backwards within the bound", func(h *history) { h.recs[8].CreatedMs -= 110 }, nil},
		{"trim to where it is", func(h *history) { h.trim(p0, 3) }, nil},
		{"trim everything", func(h *history) { h.trim(p0, 10) }, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := fullHistory()
			c.breaks(h)
			newRun().all(h.recs).expect(t, c.want...)
		})
	}
}

// Expiry happens at every record, by that record's clock, even when a later
// record's clock is behind it.
func TestProducersExpireByCommitTime(t *testing.T) {
	h := newHistory()
	h.append(p0, prod, 1)
	h.ms += 1000
	h.append(p0, late, 1)
	h.ms -= 1000
	again := h.append(p0, prod, 1)
	newRun().all(h.recs).expect(t, seen{ProducerSequence, 4}, seen{ClockBackwards, 4})

	again.Entries[0].Blocks[0].Seq = 0
	newRun().all(h.recs).expect(t, seen{ClockBackwards, 4})
}

func checkpointOf(r *run, from uint64) *wire.Checkpoint {
	ck := r.snapshot()
	ck.DigestOK, ck.Timed, ck.From = true, true, from
	for _, a := range r.appends {
		if a.gen > from {
			ck.Commits = append(ck.Commits, wire.ManifestCommit{Gen: a.gen, CreatedMs: a.createdMs, EntriesRaw: fmt.Appendf(nil, "entries of %d", a.gen)})
		}
	}
	return ck
}

func TestCheckpointsAreComparedToReplay(t *testing.T) {
	for _, c := range []struct {
		name   string
		breaks func(ck *wire.Checkpoint)
		want   []seen
	}{
		{"equal", func(*wire.Checkpoint) {}, nil},
		{"digest", func(ck *wire.Checkpoint) { ck.DigestOK = false }, []seen{{CheckpointState, 9}}},
		{"generation", func(ck *wire.Checkpoint) { ck.Gen = 8 }, []seen{{CheckpointState, 9}}},
		{"anchor hash", func(ck *wire.Checkpoint) { ck.SHA256[0]++ }, []seen{{CheckpointState, 9}}},
		{"time", func(ck *wire.Checkpoint) { ck.CreatedMs++ }, []seen{{CheckpointState, 9}}},
		{"epoch", func(ck *wire.Checkpoint) { ck.Epoch++ }, []seen{{CheckpointState, 9}}},
		{"owner", func(ck *wire.Checkpoint) { ck.Owner = "z" }, []seen{{CheckpointState, 9}}},
		{"seal", func(ck *wire.Checkpoint) { ck.Sealed = true }, []seen{{CheckpointState, 9}}},
		{"next offset", func(ck *wire.Checkpoint) { ck.Partitions[0].Next++ }, []seen{{CheckpointState, 9}}},
		{"log start", func(ck *wire.Checkpoint) { ck.Partitions[0].LogStart = 0 }, []seen{{CheckpointState, 9}}},
		{"partition missing", func(ck *wire.Checkpoint) { ck.Partitions = ck.Partitions[:1] }, []seen{{CheckpointState, 9}}},
		{"partitions out of order", func(ck *wire.Checkpoint) { slices.Reverse(ck.Partitions) }, []seen{{CheckpointState, 9}}},
		{"producer missing", func(ck *wire.Checkpoint) { ck.Partitions[0].Producers = ck.Partitions[0].Producers[:1] }, []seen{{CheckpointState, 9}}},
		{"producer sequence", func(ck *wire.Checkpoint) { ck.Partitions[0].Producers[0].LastSeq++ }, []seen{{CheckpointState, 9}}},
		{"producer window", func(ck *wire.Checkpoint) { ck.Partitions[0].Producers[0].Recent[0].First++ }, []seen{{CheckpointState, 9}}},
		{"manifest entry", func(ck *wire.Checkpoint) { ck.Commits[1].EntriesRaw = []byte("x") }, []seen{{CheckpointState, 9}}},
		{"manifest time", func(ck *wire.Checkpoint) { ck.Commits[1].CreatedMs++ }, []seen{{CheckpointState, 9}}},
		{"manifest short", func(ck *wire.Checkpoint) { ck.Commits = ck.Commits[1:] }, []seen{{CheckpointState, 9}}},
		{"manifest from the future", func(ck *wire.Checkpoint) { ck.From, ck.Commits = 9, nil }, []seen{{CheckpointState, 9}}},
		{"link past from", func(ck *wire.Checkpoint) { ck.Prev = &wire.Link{Gen: 5} }, []seen{{CheckpointState, 9}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newRun().all(fullHistory().recs)
			ck := checkpointOf(r, 0)
			c.breaks(ck)
			r.checkpoint(9, sumOf(100), ck)
			r.expect(t, c.want...)
		})
	}
}

func TestCheckpointsLinkToEachOther(t *testing.T) {
	recs := fullHistory().recs
	for _, good := range []bool{true, false} {
		r := newRun().all(recs[:4])
		r.checkpoint(4, sumOf(100), checkpointOf(r, 0))
		for i, c := range recs[4:] {
			r.apply(uint64(i+5), sumOf(uint64(i+5)), c)
		}
		ck := checkpointOf(r, 4)
		ck.Prev = &wire.Link{Gen: 4, SHA256: sumOf(100)}
		if good {
			r.checkpoint(9, sumOf(101), ck)
			r.expect(t)
			continue
		}
		ck.Prev.SHA256[0]++
		r.checkpoint(9, sumOf(101), ck)
		r.expect(t, seen{CheckpointState, 9})
	}
}

// One lost record is one problem, not one for every record after it.
func TestALostRecordDoesNotCascade(t *testing.T) {
	recs := fullHistory().recs
	for lost := 2; lost <= 8; lost++ {
		r := newRun()
		for i, c := range recs {
			if gen := uint64(i + 1); i+1 == lost {
				r.lose(gen, nil)
			} else {
				r.apply(gen, sumOf(gen), c)
			}
		}
		r.expect(t)
		if r.exact {
			t.Errorf("without record %d the state is still called exact", lost)
		}
	}
}

func TestACheckpointRestoresCertainty(t *testing.T) {
	h := fullHistory()
	ck := checkpointOf(newRun().all(h.recs), 0)
	r := newRun()
	r.lose(8, nil)
	r.apply(9, sumOf(9), h.recs[8])
	r.checkpoint(9, sumOf(100), ck)
	bad := h.append(p0, prod, 1)
	bad.Entries[0].Blocks[0].Seq = 7
	r.apply(10, sumOf(10), bad)
	r.expect(t, seen{ProducerSequence, 10})
}

func TestReplayStartsAtAnAnchor(t *testing.T) {
	h := fullHistory()
	full := newRun().all(h.recs[:7])
	r := newRun()
	r.load(checkpointOf(full, 0))
	for i, c := range h.recs[7:] {
		r.apply(uint64(i+8), sumOf(uint64(i+8)), c)
	}
	r.checkpoint(9, sumOf(100), checkpointOf(newRun().all(h.recs), 0))
	r.expect(t)
	if !r.exact || r.parts[p0].next != 10 {
		t.Errorf("state: %+v", r.replay)
	}
}
